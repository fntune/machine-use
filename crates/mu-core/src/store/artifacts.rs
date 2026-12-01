//! Content-addressed blobs and their SQLite records share the Store boundary.
use std::path::{Path, PathBuf};

use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::Store;
use crate::{
    error::{Error, Result},
    model::{Artifact, Id, Operation},
};

pub const INLINE_ARTIFACT_LIMIT: usize = 16 * 1024 * 1024;

impl Store {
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
        let input = tokio::fs::File::open(source).await?;
        let mut output = tokio::fs::File::create(&temporary).await?;
        let (size, digest) = copy_and_measure(input, &mut output).await?;
        output.sync_all().await?;
        drop(output);
        self.retain_artifact(
            &temporary,
            digest,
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
        let file = tokio::fs::File::open(&path).await?;
        let (size, digest) = copy_and_measure(file, io::sink()).await?;
        verify_content(&artifact, size, || digest)?;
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
        verify_content(&artifact, bytes.len(), || {
            format!("{:x}", Sha256::digest(&bytes))
        })?;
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

// Stream a blob into a temporary file on ingest or into a sink on verification.
async fn copy_and_measure(
    mut input: impl AsyncRead + Unpin,
    mut output: impl AsyncWrite + Unpin,
) -> Result<(usize, String)> {
    let mut digest = Sha256::new();
    let mut size = 0usize;
    let mut buffer = vec![0; 65536];
    loop {
        let count = input.read(&mut buffer).await?;
        if count == 0 {
            return Ok((size, format!("{:x}", digest.finalize())));
        }
        digest.update(&buffer[..count]);
        output.write_all(&buffer[..count]).await?;
        size = size
            .checked_add(count)
            .ok_or_else(|| Error::Invalid("artifact size exceeds the host address space".into()))?;
    }
}

fn verify_content(artifact: &Artifact, size: usize, digest: impl FnOnce() -> String) -> Result<()> {
    if size != artifact.size || digest() != artifact.sha256 {
        return Err(Error::Invalid("artifact size or digest mismatch".into()));
    }
    Ok(())
}
