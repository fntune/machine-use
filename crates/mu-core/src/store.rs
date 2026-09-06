use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};

use crate::{
    error::{Error, Result},
    model::*,
};

pub const INLINE_ARTIFACT_LIMIT: usize = 16 * 1024 * 1024;

#[derive(Clone)]
pub struct Store {
    pool: SqlitePool,
    artifacts: PathBuf,
}

impl Store {
    pub async fn open(directory: &Path) -> Result<Self> {
        tokio::fs::create_dir_all(directory.join("artifacts")).await?;
        let options = SqliteConnectOptions::new()
            .filename(directory.join("machine-use.sqlite3"))
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(10));
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await?;
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&pool)
            .await?;
        if version > 1 {
            return Err(Error::Invalid(format!(
                "database schema {version} is newer than this controller"
            )));
        }
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS records (kind TEXT NOT NULL, id TEXT NOT NULL, value TEXT NOT NULL CHECK(json_valid(value)), PRIMARY KEY(kind,id));
            CREATE TABLE IF NOT EXISTS events (sequence INTEGER PRIMARY KEY AUTOINCREMENT, timestamp INTEGER NOT NULL, operation TEXT, kind TEXT NOT NULL, data TEXT NOT NULL CHECK(json_valid(data)));
            CREATE INDEX IF NOT EXISTS events_operation ON events(operation,sequence);
            CREATE TABLE IF NOT EXISTS claims (machine TEXT PRIMARY KEY, owner TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS actions (machine TEXT PRIMARY KEY, owner TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS operation_roots ON records(json_extract(value,'$.root')) WHERE kind='operation';
            PRAGMA user_version=1;").execute(&pool).await?;
        Ok(Self {
            pool,
            artifacts: directory.join("artifacts"),
        })
    }

    pub async fn get<T: Record>(&self, id: &str) -> Result<T> {
        let value: Option<String> =
            sqlx::query_scalar("SELECT value FROM records WHERE kind=? AND id=?")
                .bind(T::KIND)
                .bind(id)
                .fetch_optional(&self.pool)
                .await?;
        serde_json::from_str(&value.ok_or_else(|| Error::NotFound(format!("{} {id}", T::KIND)))?)
            .map_err(Into::into)
    }

    pub async fn list<T: Record>(&self, limit: u32) -> Result<Vec<T>> {
        let values: Vec<String> = sqlx::query_scalar("SELECT value FROM records WHERE kind=? ORDER BY json_extract(value,'$.created_at') DESC,id LIMIT ?")
            .bind(T::KIND).bind(limit.min(10000)).fetch_all(&self.pool).await?;
        values
            .into_iter()
            .map(|v| serde_json::from_str(&v).map_err(Into::into))
            .collect()
    }

    pub async fn all<T: Record>(&self) -> Result<Vec<T>> {
        let values: Vec<String> =
            sqlx::query_scalar("SELECT value FROM records WHERE kind=? ORDER BY id")
                .bind(T::KIND)
                .fetch_all(&self.pool)
                .await?;
        values
            .into_iter()
            .map(|value| serde_json::from_str(&value).map_err(Into::into))
            .collect()
    }

    pub async fn family(&self, root: Id) -> Result<Vec<Operation>> {
        let values: Vec<String> = sqlx::query_scalar("SELECT value FROM records WHERE kind='operation' AND json_extract(value,'$.root')=? ORDER BY json_extract(value,'$.created_at'),id")
            .bind(root.to_string()).fetch_all(&self.pool).await?;
        values
            .into_iter()
            .map(|value| serde_json::from_str(&value).map_err(Into::into))
            .collect()
    }

    pub async fn insert<T: Record>(&self, record: &T) -> Result<()> {
        self.write_record(record, false).await
    }

    pub async fn save<T: Record>(&self, record: &T) -> Result<()> {
        self.write_record(record, true).await
    }

    async fn write_record<T: Record>(&self, record: &T, replace: bool) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        let value = serde_json::to_string(record)?;
        let statement = if replace {
            "INSERT INTO records(kind,id,value) VALUES(?,?,?) ON CONFLICT(kind,id) DO UPDATE SET value=excluded.value WHERE records.value<>excluded.value"
        } else {
            "INSERT INTO records(kind,id,value) VALUES(?,?,?) ON CONFLICT DO NOTHING"
        };
        let result = sqlx::query(statement)
            .bind(T::KIND)
            .bind(record.key())
            .bind(&value)
            .execute(&mut *transaction)
            .await?;
        if result.rows_affected() == 0 && !replace {
            return Err(Error::Conflict(format!(
                "{} {} already exists",
                T::KIND,
                record.key()
            )));
        }
        if result.rows_affected() > 0 && T::KIND != "operation" {
            sqlx::query("INSERT INTO events(timestamp,operation,kind,data) VALUES(?,NULL,?,?)")
                .bind(now() as i64)
                .bind(format!(
                    "{}.{}",
                    T::KIND,
                    if replace { "saved" } else { "created" }
                ))
                .bind(&value)
                .execute(&mut *transaction)
                .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn operation(&self, op: &Operation, kind: &str) -> Result<()> {
        let value = serde_json::to_string(op)?;
        let mut transaction = self.pool.begin().await?;
        sqlx::query("INSERT INTO records(kind,id,value) VALUES('operation',?,?) ON CONFLICT(kind,id) DO UPDATE SET value=excluded.value")
            .bind(op.id.to_string()).bind(&value).execute(&mut *transaction).await?;
        sqlx::query("INSERT INTO events(timestamp,operation,kind,data) VALUES(?,?,?,?)")
            .bind(now() as i64)
            .bind(op.id.to_string())
            .bind(kind)
            .bind(value)
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn approval(
        &self,
        approval: &Approval,
        operation: &Operation,
        kind: &str,
    ) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        let operation_value = serde_json::to_string(operation)?;
        let approval_value = serde_json::to_string(approval)?;
        for (record_kind, id, value) in [
            ("approval", approval.id, &approval_value),
            ("operation", operation.id, &operation_value),
        ] {
            sqlx::query("INSERT INTO records(kind,id,value) VALUES(?,?,?) ON CONFLICT(kind,id) DO UPDATE SET value=excluded.value")
                .bind(record_kind).bind(id.to_string()).bind(value).execute(&mut *transaction).await?;
        }
        let approval_kind = if approval.approved.is_none() {
            "approval.created"
        } else {
            "approval.decided"
        };
        for (event_kind, value) in [(kind, &operation_value), (approval_kind, &approval_value)] {
            sqlx::query("INSERT INTO events(timestamp,operation,kind,data) VALUES(?,?,?,?)")
                .bind(now() as i64)
                .bind(operation.id.to_string())
                .bind(event_kind)
                .bind(value)
                .execute(&mut *transaction)
                .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn event(&self, operation: Option<Id>, kind: &str, data: Value) -> Result<Event> {
        let timestamp = now();
        let result =
            sqlx::query("INSERT INTO events(timestamp,operation,kind,data) VALUES(?,?,?,?)")
                .bind(timestamp as i64)
                .bind(operation.map(|id| id.to_string()))
                .bind(kind)
                .bind(serde_json::to_string(&data)?)
                .execute(&self.pool)
                .await?;
        Ok(Event {
            sequence: result.last_insert_rowid() as u64,
            timestamp,
            operation,
            kind: kind.into(),
            data,
        })
    }

    pub async fn events(
        &self,
        operation: Option<Id>,
        since: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        let rows = sqlx::query("SELECT sequence,timestamp,operation,kind,data FROM events WHERE sequence>? AND (? IS NULL OR operation=?) ORDER BY sequence LIMIT ?")
            .bind(since as i64).bind(operation.map(|id| id.to_string())).bind(operation.map(|id| id.to_string()))
            .bind(limit.min(10000)).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok(Event {
                    sequence: row.try_get::<i64, _>("sequence")? as u64,
                    timestamp: row.try_get::<i64, _>("timestamp")? as u64,
                    operation: row
                        .try_get::<Option<String>, _>("operation")?
                        .map(|id| Id::parse_str(&id))
                        .transpose()
                        .map_err(|e| Error::Invalid(e.to_string()))?,
                    kind: row.try_get("kind")?,
                    data: serde_json::from_str(&row.try_get::<String, _>("data")?)?,
                })
            })
            .collect()
    }

    pub async fn claim(&self, machines: &[Id], owner: Id) -> Result<bool> {
        self.claim_table(machines, owner, "claims").await
    }

    pub async fn sequence_block(&self) -> Result<std::ops::Range<u64>> {
        const BLOCK: i64 = 1_000_000;
        let end: i64 = sqlx::query_scalar("INSERT INTO counters(name,value) VALUES('observations',?) ON CONFLICT(name) DO UPDATE SET value=value+excluded.value RETURNING value")
            .bind(BLOCK).fetch_one(&self.pool).await?;
        Ok((end - BLOCK + 1) as u64..(end + 1) as u64)
    }

    pub async fn claim_action(&self, machines: &[Id], owner: Id) -> Result<bool> {
        self.claim_table(machines, owner, "actions").await
    }

    async fn claim_table(&self, machines: &[Id], owner: Id, table: &'static str) -> Result<bool> {
        if machines.is_empty() {
            return Ok(true);
        }
        let mut machines = machines.to_vec();
        machines.sort();
        machines.dedup();
        let mut transaction = self.pool.begin().await?;
        for machine in machines {
            let claimed: Option<String> = sqlx::query_scalar(&format!("INSERT INTO {table}(machine,owner) VALUES(?,?) ON CONFLICT(machine) DO UPDATE SET owner=excluded.owner WHERE {table}.owner=excluded.owner RETURNING owner"))
                .bind(machine.to_string()).bind(owner.to_string()).fetch_optional(&mut *transaction).await?;
            if claimed.is_none() {
                transaction.rollback().await?;
                return Ok(false);
            }
        }
        transaction.commit().await?;
        Ok(true)
    }

    pub async fn release(&self, owner: Id) -> Result<()> {
        sqlx::query("DELETE FROM actions WHERE owner=?")
            .bind(owner.to_string())
            .execute(&self.pool)
            .await?;
        sqlx::query("DELETE FROM claims WHERE owner=?")
            .bind(owner.to_string())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn recover_ownership(&self, operations: &[Operation]) -> Result<()> {
        let roots: BTreeMap<_, _> = operations
            .iter()
            .map(|operation| (operation.id, operation))
            .collect();
        let mut claims = BTreeMap::new();
        let mut actions = BTreeMap::new();
        for operation in operations {
            if !matches!(
                operation.state,
                State::Unknown | State::Acknowledged | State::Paused
            ) {
                continue;
            }
            let root = roots
                .get(&operation.root)
                .ok_or_else(|| Error::Invalid(format!("operation {} has no root", operation.id)))?;
            for machine in &root.machines {
                if claims
                    .insert(*machine, operation.root)
                    .is_some_and(|owner| owner != operation.root)
                {
                    return Err(Error::Conflict(
                        "stored unresolved operations have conflicting machine ownership".into(),
                    ));
                }
            }
            if operation.dispatched && matches!(operation.task, Task::Capability { .. }) {
                for machine in &operation.machines {
                    if actions
                        .insert(*machine, operation.id)
                        .is_some_and(|owner| owner != operation.id)
                    {
                        return Err(Error::Conflict(
                            "stored unresolved actions require ownership reconciliation".into(),
                        ));
                    }
                }
            }
        }
        let mut transaction = self.pool.begin().await?;
        sqlx::query("DELETE FROM actions")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("DELETE FROM claims")
            .execute(&mut *transaction)
            .await?;
        for (table, owners) in [("claims", claims), ("actions", actions)] {
            for (machine, owner) in owners {
                sqlx::query(&format!("INSERT INTO {table}(machine,owner) VALUES(?,?)"))
                    .bind(machine.to_string())
                    .bind(owner.to_string())
                    .execute(&mut *transaction)
                    .await?;
            }
        }
        transaction.commit().await?;
        Ok(())
    }

    pub async fn artifact(
        &self,
        bytes: &[u8],
        mime: String,
        operation: Option<Id>,
        derived_from: Vec<Id>,
        metadata: Value,
    ) -> Result<Artifact> {
        self.validate_artifact(&mime, operation, &derived_from)
            .await?;
        let sha256 = format!("{:x}", Sha256::digest(bytes));
        let temporary = self.artifacts.join(format!("{}.tmp", Id::new_v4()));
        let mut file = tokio::fs::File::create(&temporary).await?;
        file.write_all(bytes).await?;
        file.sync_all().await?;
        drop(file);
        self.retain_artifact(
            &temporary,
            sha256,
            bytes.len(),
            mime,
            operation,
            derived_from,
            metadata,
        )
        .await
    }

    pub async fn artifact_file(
        &self,
        source: &Path,
        mime: String,
        operation: Option<Id>,
        derived_from: Vec<Id>,
        metadata: Value,
    ) -> Result<Artifact> {
        self.validate_artifact(&mime, operation, &derived_from)
            .await?;
        let temporary = self.artifacts.join(format!("{}.tmp", Id::new_v4()));
        let mut input = tokio::fs::File::open(source).await?;
        let mut output = tokio::fs::File::create(&temporary).await?;
        let mut digest = Sha256::new();
        let mut size = 0usize;
        let mut buffer = vec![0; 65536];
        loop {
            let count = input.read(&mut buffer).await?;
            if count == 0 {
                break;
            }
            digest.update(&buffer[..count]);
            output.write_all(&buffer[..count]).await?;
            size = size.checked_add(count).ok_or_else(|| {
                Error::Invalid("artifact size exceeds the host address space".into())
            })?;
        }
        output.sync_all().await?;
        drop(output);
        self.retain_artifact(
            &temporary,
            format!("{:x}", digest.finalize()),
            size,
            mime,
            operation,
            derived_from,
            metadata,
        )
        .await
    }

    async fn validate_artifact(
        &self,
        mime: &str,
        operation: Option<Id>,
        derived_from: &[Id],
    ) -> Result<()> {
        if mime.len() > 255 || !mime.contains('/') || mime.chars().any(char::is_control) {
            return Err(Error::Invalid("artifact requires a valid MIME type".into()));
        }
        if let Some(operation) = operation {
            self.get::<Operation>(&operation.to_string()).await?;
        }
        for source in derived_from {
            self.get::<Artifact>(&source.to_string()).await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn retain_artifact(
        &self,
        temporary: &Path,
        sha256: String,
        size: usize,
        mime: String,
        operation: Option<Id>,
        derived_from: Vec<Id>,
        metadata: Value,
    ) -> Result<Artifact> {
        match tokio::fs::hard_link(&temporary, self.artifacts.join(&sha256)).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => {
                tokio::fs::remove_file(&temporary).await?;
                return Err(error.into());
            }
        }
        tokio::fs::remove_file(&temporary).await?;
        let artifact = Artifact {
            id: Id::new_v4(),
            sha256,
            mime,
            size,
            operation,
            derived_from,
            metadata,
        };
        self.insert(&artifact).await?;
        Ok(artifact)
    }

    pub async fn artifact_path(&self, id: Id) -> Result<(Artifact, PathBuf)> {
        let artifact = self.get::<Artifact>(&id.to_string()).await?;
        validate_digest(&artifact)?;
        let path = self.artifacts.join(&artifact.sha256);
        let mut file = tokio::fs::File::open(&path).await?;
        let mut digest = Sha256::new();
        let mut buffer = vec![0; 65536];
        let mut size = 0usize;
        loop {
            let count = file.read(&mut buffer).await?;
            if count == 0 {
                break;
            }
            digest.update(&buffer[..count]);
            size = size.checked_add(count).ok_or_else(|| {
                Error::Invalid("artifact size exceeds the host address space".into())
            })?;
        }
        if size != artifact.size || format!("{:x}", digest.finalize()) != artifact.sha256 {
            return Err(Error::Invalid("artifact size or digest mismatch".into()));
        }
        Ok((artifact, path))
    }

    pub async fn artifact_bytes(&self, id: Id) -> Result<(Artifact, Vec<u8>)> {
        let artifact = self.get::<Artifact>(&id.to_string()).await?;
        validate_digest(&artifact)?;
        if artifact.size > INLINE_ARTIFACT_LIMIT {
            return Err(Error::Invalid(
                "artifact exceeds the inline limit; use the authenticated artifact stream".into(),
            ));
        }
        let mut bytes = Vec::with_capacity(artifact.size);
        tokio::fs::File::open(self.artifacts.join(&artifact.sha256))
            .await?
            .take(INLINE_ARTIFACT_LIMIT as u64 + 1)
            .read_to_end(&mut bytes)
            .await?;
        if bytes.len() != artifact.size
            || format!("{:x}", Sha256::digest(&bytes)) != artifact.sha256
        {
            return Err(Error::Invalid("artifact size or digest mismatch".into()));
        }
        Ok((artifact, bytes))
    }
}

fn validate_digest(artifact: &Artifact) -> Result<()> {
    if artifact.sha256.len() != 64 || !artifact.sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(Error::Invalid("artifact digest is invalid".into()));
    }
    Ok(())
}
