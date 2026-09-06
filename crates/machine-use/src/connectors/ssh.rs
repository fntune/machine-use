use std::{collections::BTreeMap, path::PathBuf};

use async_trait::async_trait;
use mu_core::{
    error::{Error, Result},
    interface::*,
    model::*,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;

use super::{capability, string};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SshConfig {
    pub host: String,
    pub user: String,
    pub port: u16,
    pub identity_file: PathBuf,
    pub known_hosts: PathBuf,
    pub compatibility: String,
}

pub struct Ssh {
    config: SshConfig,
    ssh_program: PathBuf,
    sftp_program: PathBuf,
    #[cfg(unix)]
    control: tempfile::TempDir,
}

impl Ssh {
    pub fn new(config: SshConfig) -> Result<Self> {
        Self::with_programs(config, "ssh".into(), "sftp".into())
    }

    /// Use OpenSSH-compatible programs supplied by an embedding host.
    pub fn with_programs(
        config: SshConfig,
        ssh_program: PathBuf,
        sftp_program: PathBuf,
    ) -> Result<Self> {
        if config.host.is_empty()
            || config.host.starts_with('-')
            || config.host.chars().any(char::is_whitespace)
            || config.user.is_empty()
            || config.user.starts_with('-')
            || config.user.contains(['@', '\0'])
            || config.user.chars().any(char::is_whitespace)
            || config.port == 0
            || config.compatibility.is_empty()
        {
            return Err(Error::Invalid("SSH requires a valid host, user, port, key, known_hosts, and compatibility identifier".into()));
        }
        Ok(Self {
            config,
            ssh_program,
            sftp_program,
            #[cfg(unix)]
            control: tempfile::tempdir()?,
        })
    }

    fn command(&self, sftp: bool) -> Command {
        let mut command = Command::new(if sftp {
            &self.sftp_program
        } else {
            &self.ssh_program
        });
        command.kill_on_drop(true);
        #[cfg(unix)]
        command
            .args(["-oControlMaster=auto", "-oControlPersist=60"])
            .arg(format!(
                "-oControlPath={}/ssh",
                self.control.path().display()
            ));
        command
            .args([
                "-oBatchMode=yes",
                "-oStrictHostKeyChecking=yes",
                "-oConnectTimeout=5",
            ])
            .arg(format!(
                "-oUserKnownHostsFile={}",
                self.config.known_hosts.display()
            ))
            .arg("-i")
            .arg(&self.config.identity_file)
            .arg(if sftp { "-P" } else { "-p" })
            .arg(self.config.port.to_string());
        if sftp {
            command.args(["-b", "-"]);
        } else {
            command.arg("-T");
        }
        command.arg(format!("{}@{}", self.config.user, self.config.host));
        command
    }
}

fn sftp_path(path: &str) -> Result<String> {
    if path.contains(['\n', '\r', '\0']) {
        return Err(Error::Invalid(
            "SFTP paths cannot contain line breaks or NUL".into(),
        ));
    }
    Ok(format!(
        "\"{}\"",
        path.replace('\\', "\\\\").replace('"', "\\\"")
    ))
}

#[async_trait]
impl Connector for Ssh {
    fn kind(&self) -> &str {
        "ssh"
    }
    async fn discover(&self) -> Result<Report> {
        let mut command = self.command(false);
        command.arg("exit 0");
        let status = crate::process::run_until(
            command,
            None,
            now() + 10000,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .map_err(|error| Error::Unavailable(format!("SSH identification failed: {error}")))?;
        if status.code != Some(0) {
            return Err(Error::Unavailable(format!(
                "SSH connection failed: {}",
                String::from_utf8_lossy(&status.stderr)
            )));
        }
        Ok(Report {
            identity: BTreeMap::from([("endpoint".into(), self.config.host.clone())]),
            compatibility: self.config.compatibility.clone(),
            capabilities: vec![
                capability(
                    "exec",
                    "Execute an operator-supplied command through the target OS shell. The command can have destructive effects. Output reports the process exit status, not success of its physical effects.",
                    Effect::Destructive,
                    json!({"command":{"type":"string","minLength":1},"stdin":{"type":"string"}}),
                    &["command"],
                ),
                capability(
                    "file_read",
                    "Read a remote file through SFTP into an artifact.",
                    Effect::Observe,
                    json!({"path":{"type":"string","minLength":1}}),
                    &["path"],
                ),
                capability(
                    "file_write",
                    "Write an artifact to a remote file through SFTP. This can overwrite existing data.",
                    Effect::Destructive,
                    json!({"path":{"type":"string","minLength":1},"artifact":{"type":"string","format":"uuid"}}),
                    &["path", "artifact"],
                ),
            ],
        })
    }
    async fn validate(&self, key: &str, input: &Value) -> Result<()> {
        if key.starts_with("file_") {
            sftp_path(string(input, "path")?)?;
        }
        Ok(())
    }
    async fn execute(&self, key: &str, input: Value, context: Context) -> Result<Outcome> {
        let output = if key == "exec" {
            let mut command = self.command(false);
            command.arg(string(&input, "command")?);
            crate::process::run(
                command,
                input["stdin"].as_str().map(|v| v.as_bytes().to_vec()),
                &context,
            )
            .await?
        } else if matches!(key, "file_read" | "file_write") {
            let directory = tempfile::tempdir()?;
            let local = directory.path().join("transfer");
            let local_name = sftp_path(&local.to_string_lossy())?;
            let remote = sftp_path(string(&input, "path")?)?;
            let command = if key == "file_write" {
                let artifact = Id::parse_str(string(&input, "artifact")?)
                    .map_err(|e| Error::Invalid(e.to_string()))?;
                let (_, path) = context.store.artifact_path(artifact).await?;
                tokio::fs::copy(path, &local).await?;
                format!("put {local_name} {remote}\n")
            } else {
                format!("get {remote} {local_name}\n")
            };
            let result =
                crate::process::run(self.command(true), Some(command.into_bytes()), &context)
                    .await?;
            if key == "file_read" && result.code == Some(0) {
                let artifact = context
                    .store
                    .artifact_file(
                        &local,
                        "application/octet-stream".into(),
                        Some(context.operation),
                        vec![],
                        json!({"remote_path":string(&input,"path")?}),
                    )
                    .await?;
                return Ok(Outcome::completed(
                    json!({"artifact":artifact.id,"bytes":artifact.size}),
                ));
            }
            result
        } else {
            return Err(Error::Unsupported(key.into()));
        };
        let stdout = context
            .store
            .artifact(
                &output.stdout,
                "text/plain".into(),
                Some(context.operation),
                vec![],
                json!({"stream":"stdout"}),
            )
            .await?;
        let stderr = context
            .store
            .artifact(
                &output.stderr,
                "text/plain".into(),
                Some(context.operation),
                vec![],
                json!({"stream":"stderr"}),
            )
            .await?;
        let state = if output.code == Some(255)
            || output.code.is_none()
            || (key == "file_write" && output.code != Some(0))
        {
            State::Unknown
        } else if key == "file_read" && output.code != Some(0) {
            State::Failed
        } else {
            State::Completed
        };
        Ok(Outcome {
            state,
            ..Outcome::completed(
                json!({"exit_code":output.code,"stdout":stdout.id,"stderr":stderr.id,"truncated":output.truncated}),
            )
        })
    }
}
