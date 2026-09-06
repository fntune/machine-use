use std::{collections::BTreeMap, path::Path, sync::Arc};

use mu_core::{
    error::{Error, Result},
    model::*,
};
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;

#[derive(Clone)]
pub struct Access {
    pub principal: Principal,
    pub view: Option<Id>,
    pub expires_at: Option<u64>,
}

#[derive(Clone, Default)]
pub struct Auth {
    tokens: Arc<RwLock<BTreeMap<String, Access>>>,
}

fn digest(token: &str) -> String {
    format!("{:x}", Sha256::digest(token.as_bytes()))
}
pub fn secret() -> String {
    format!("{}{}", Id::new_v4().simple(), Id::new_v4().simple())
}

pub fn private_write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

impl Auth {
    pub async fn open(directory: &Path) -> Result<Self> {
        let auth = Self::default();
        for (name, operator) in [("operator", true), ("agent", false)] {
            let path = directory.join(format!("{name}.token"));
            let token = match tokio::fs::read_to_string(&path).await {
                Ok(token) => token.trim().to_owned(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let token = secret();
                    private_write(&path, token.as_bytes())?;
                    token
                }
                Err(error) => return Err(error.into()),
            };
            if token.len() < 32 {
                return Err(Error::Invalid(format!(
                    "{} must contain a strong token",
                    path.display()
                )));
            }
            auth.tokens.write().await.insert(
                digest(&token),
                Access {
                    principal: Principal {
                        actor: name.into(),
                        operator,
                        session: None,
                        execution: None,
                    },
                    view: None,
                    expires_at: None,
                },
            );
        }
        Ok(auth)
    }

    pub async fn issue(&self, access: Access) -> String {
        let token = secret();
        let mut tokens = self.tokens.write().await;
        tokens.retain(|_, access| access.expires_at.is_none_or(|expiry| expiry > now()));
        tokens.insert(digest(&token), access);
        token
    }

    pub async fn verify(&self, token: &str) -> Result<Access> {
        self.tokens
            .read()
            .await
            .get(&digest(token))
            .filter(|access| access.expires_at.is_none_or(|expiry| expiry > now()))
            .cloned()
            .ok_or_else(|| Error::Denied("valid authentication is required".into()))
    }

    pub async fn revoke_session(&self, session: Id) {
        self.tokens
            .write()
            .await
            .retain(|_, access| access.principal.session != Some(session));
    }
}
