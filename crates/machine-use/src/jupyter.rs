use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use base64::Engine;
use futures::{SinkExt, StreamExt};
use mu_core::{
    error::{Error, Result},
    interface::{Context, ExecutionBackend, KernelOutput},
    model::*,
};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    process::{Child, Command},
    sync::Mutex,
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

use crate::auth::{Access, Auth, private_write, secret};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JupyterConfig {
    pub python: PathBuf,
    pub sdk_path: Option<PathBuf>,
    #[serde(default = "kernel_default")]
    pub kernel: String,
    #[serde(default = "kernel_limit")]
    pub max_kernels: usize,
}
fn kernel_limit() -> usize {
    8
}
fn kernel_default() -> String {
    "python3".into()
}

pub struct Jupyter {
    client: Client,
    url: String,
    token: String,
    controller_url: String,
    auth: Auth,
    config: JupyterConfig,
    child: Mutex<Child>,
    sessions: Mutex<BTreeMap<String, (Id, tokio::sync::OwnedSemaphorePermit)>>,
    capacity: Arc<tokio::sync::Semaphore>,
    specs: PathBuf,
    base_spec: tokio::sync::OnceCell<Value>,
}

impl Jupyter {
    pub async fn launch(
        config: JupyterConfig,
        directory: &Path,
        controller_url: String,
        auth: Auth,
    ) -> Result<Arc<Self>> {
        if config.max_kernels == 0 {
            return Err(Error::Invalid("max_kernels must be positive".into()));
        }
        let capacity = Arc::new(tokio::sync::Semaphore::new(config.max_kernels));
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port();
        drop(listener);
        let token = secret();
        tokio::fs::create_dir_all(directory.join("kernels")).await?;
        let specs = directory.join("jupyter-data/kernels");
        tokio::fs::create_dir_all(&specs).await?;
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(directory.join("jupyter.log"))?;
        let mut command = Command::new(&config.python);
        command
            .args([
                "-m",
                "jupyter_server",
                "--ServerApp.ip=127.0.0.1",
                "--ServerApp.open_browser=False",
                "--ServerApp.port_retries=0",
                "--ServerApp.log_level=WARN",
            ])
            .arg(format!("--ServerApp.port={port}"))
            .arg(format!(
                "--ServerApp.root_dir={}",
                directory.join("kernels").display()
            ))
            .env("JUPYTER_TOKEN", &token)
            .env("JUPYTER_PATH", directory.join("jupyter-data"))
            .env("JUPYTER_RUNTIME_DIR", directory.join("jupyter-runtime"))
            .env("JUPYTER_CONFIG_DIR", directory.join("jupyter-config"))
            .env("IPYTHONDIR", directory.join("ipython"))
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log));
        if let Some(sdk) = &config.sdk_path {
            command.env("PYTHONPATH", sdk);
        }
        let child = command.spawn()?;
        let jupyter = Arc::new(Self {
            client: Client::builder()
                .connect_timeout(Duration::from_secs(2))
                .build()
                .map_err(|e| Error::Backend(e.to_string()))?,
            url: format!("http://127.0.0.1:{port}"),
            token,
            controller_url,
            auth,
            config,
            child: Mutex::new(child),
            sessions: Mutex::default(),
            capacity,
            specs,
            base_spec: tokio::sync::OnceCell::new(),
        });
        let deadline = now() + 30000;
        loop {
            if let Some(status) = jupyter.child.lock().await.try_wait()? {
                return Err(Error::Backend(format!(
                    "private Jupyter Server exited with {status}; inspect its private log"
                )));
            }
            if let Ok(response) = jupyter
                .request(reqwest::Method::GET, "/api")
                .timeout(Duration::from_secs(2))
                .send()
                .await
                && response.status().is_success()
            {
                return Ok(jupyter);
            }
            if now() > deadline {
                return Err(Error::Timeout("private Jupyter Server startup".into()));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn request(&self, method: reqwest::Method, route: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{route}", self.url))
            .header("Authorization", format!("token {}", self.token))
    }

    pub async fn shutdown(&self) -> Result<()> {
        let _ = self
            .request(reqwest::Method::POST, "/api/shutdown")
            .timeout(Duration::from_secs(3))
            .send()
            .await;
        let mut child = self.child.lock().await;
        if tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .is_err()
        {
            child.kill().await?;
        }
        Ok(())
    }

    async fn output(&self, message: &Value, context: &Context) -> Result<Value> {
        let mut output = message["content"].clone();
        if let Some(data) = output.get_mut("data").and_then(Value::as_object_mut) {
            for mime in ["image/png", "image/jpeg"] {
                if let Some(encoded) = data.get(mime).and_then(Value::as_str) {
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(encoded)
                        .map_err(|e| Error::Backend(e.to_string()))?;
                    let artifact = context
                        .store
                        .artifact(
                            &bytes,
                            mime.into(),
                            Some(context.operation),
                            vec![],
                            json!({"source":"jupyter"}),
                        )
                        .await?;
                    data.insert(mime.into(), json!({"artifact":artifact.id}));
                }
            }
        }
        context
            .store
            .event(Some(context.operation), "kernel_output", output.clone())
            .await?;
        Ok(output)
    }
}

#[async_trait]
impl ExecutionBackend for Jupyter {
    fn name(&self) -> &str {
        "jupyter-python"
    }

    async fn create(&self, session: Id, actor: &str) -> Result<String> {
        let permit = self.capacity.clone().try_acquire_owned().map_err(|_| {
            Error::Conflict("kernel capacity reached; close an existing session".into())
        })?;
        let base = self
            .base_spec
            .get_or_try_init(|| async {
                let response: Value = self
                    .request(reqwest::Method::GET, "/api/kernelspecs")
                    .timeout(Duration::from_secs(5))
                    .send()
                    .await
                    .map_err(|error| Error::Backend(error.without_url().to_string()))?
                    .error_for_status()
                    .map_err(|error| Error::Backend(error.without_url().to_string()))?
                    .json()
                    .await
                    .map_err(|error| Error::Backend(error.to_string()))?;
                let spec = response["kernelspecs"][&self.config.kernel]["spec"].clone();
                if !spec.is_object()
                    || !spec["argv"]
                        .as_array()
                        .is_some_and(|args| !args.is_empty() && args.iter().all(Value::is_string))
                {
                    return Err(Error::Invalid(format!(
                        "Jupyter kernel specification {} is unavailable",
                        self.config.kernel
                    )));
                }
                Ok(spec)
            })
            .await?;
        let token = self
            .auth
            .issue(Access {
                principal: Principal {
                    actor: actor.into(),
                    operator: false,
                    session: Some(session),
                    execution: None,
                },
                view: None,
                expires_at: None,
            })
            .await;
        let created: Result<String> = async {
            let name = format!("mu-{}", session.simple());
            let mut spec = base.clone();
            if !spec["env"].is_object() {
                spec["env"] = json!({});
            }
            spec["env"]["MACHINE_USE_URL"] = json!(self.controller_url);
            spec["env"]["MACHINE_USE_TOKEN"] = json!(token);
            spec["env"]["MACHINE_USE_SESSION"] = json!(session);
            if self.config.kernel == "python3" {
                spec["argv"][0] = json!(self.config.python);
            }
            tokio::fs::create_dir_all(self.specs.join(&name)).await?;
            private_write(
                &self.specs.join(&name).join("kernel.json"),
                &serde_json::to_vec(&spec)?,
            )?;
            let response = self
                .request(reqwest::Method::POST, "/api/kernels")
                .json(&json!({"name":name,"kernel_id":session}))
                .timeout(Duration::from_secs(30))
                .send()
                .await
                .map_err(|e| Error::Backend(e.without_url().to_string()))?
                .error_for_status()
                .map_err(|e| Error::Backend(e.without_url().to_string()))?;
            let response: Value = response
                .json()
                .await
                .map_err(|e| Error::Backend(e.to_string()))?;
            let kernel = response["id"]
                .as_str()
                .ok_or_else(|| Error::Backend("Jupyter did not return a kernel id".into()))?
                .to_owned();
            Ok(kernel)
        }
        .await;
        match created {
            Ok(kernel) => {
                self.sessions
                    .lock()
                    .await
                    .insert(kernel.clone(), (session, permit));
                Ok(kernel)
            }
            Err(error) => {
                self.auth.revoke_session(session).await;
                if let Err(cleanup) = self
                    .request(reqwest::Method::DELETE, &format!("/api/kernels/{session}"))
                    .timeout(Duration::from_secs(5))
                    .send()
                    .await
                {
                    tracing::warn!(error=%cleanup.without_url(),"kernel creation cleanup failed");
                }
                match tokio::fs::remove_dir_all(self.specs.join(format!("mu-{}", session.simple())))
                    .await
                {
                    Ok(()) => {}
                    Err(cleanup) if cleanup.kind() == std::io::ErrorKind::NotFound => {}
                    Err(cleanup) => tracing::warn!(%cleanup,"kernel specification cleanup failed"),
                }
                Err(error)
            }
        }
    }

    async fn execute(&self, kernel: &str, source: &str, context: Context) -> Result<KernelOutput> {
        let url = format!(
            "{}/api/kernels/{kernel}/channels?session_id={}",
            self.url.replace("http://", "ws://"),
            Id::new_v4()
        );
        let mut request = url
            .into_client_request()
            .map_err(|e| Error::Backend(e.to_string()))?;
        request.headers_mut().insert(
            "Authorization",
            format!("token {}", self.token).parse().map_err(
                |e: tokio_tungstenite::tungstenite::http::header::InvalidHeaderValue| {
                    Error::Backend(e.to_string())
                },
            )?,
        );
        let (mut socket, _) = connect_async(request)
            .await
            .map_err(|e| Error::Backend(e.to_string()))?;
        let id = Id::new_v4().to_string();
        let code = format!(
            "from machine_use.client import Client as _MuClient\nif 'mu' not in globals():\n    mu = _MuClient.from_env()\nmu = mu.in_execution('{}', '{}')\n_mu_result = None\n{source}",
            context.operation, context.root
        );
        let request = json!({"header":{"msg_id":id,"username":"machine-use","session":Id::new_v4().to_string(),"msg_type":"execute_request","version":"5.3"},"parent_header":{},"metadata":{},"channel":"shell","content":{"code":code,"silent":false,"store_history":true,"user_expressions":{"result":"__import__('IPython.display', fromlist=['JSON']).JSON({'value': _mu_result})"},"allow_stdin":false,"stop_on_error":true},"buffers":[]});
        socket
            .send(Message::Text(request.to_string().into()))
            .await
            .map_err(|e| Error::Backend(e.to_string()))?;
        let mut output = KernelOutput::default();
        let mut reply = None;
        let mut idle = false;
        let mut interrupted = false;
        let mut deadline = context.deadline;
        let mut bytes = 0usize;
        loop {
            let message = tokio::select! {
                _ = context.cancellation.cancelled(), if !interrupted => {
                    self.interrupt(kernel).await?; interrupted = true; deadline = now()+3000; continue;
                }
                _ = tokio::time::sleep(Duration::from_millis(deadline.saturating_sub(now()))) => {
                    if interrupted { return Err(Error::Timeout("kernel did not settle after interruption".into())); }
                    self.interrupt(kernel).await?; interrupted = true; deadline = now()+3000; continue;
                }
                message = socket.next() => message,
            };
            let message = message
                .ok_or_else(|| {
                    Error::Backend("kernel connection closed; variables were not replayed".into())
                })?
                .map_err(|e| Error::Backend(e.to_string()))?;
            let Message::Text(text) = message else {
                continue;
            };
            let message: Value = serde_json::from_str(&text)?;
            if message["parent_header"]["msg_id"] != id {
                continue;
            }
            match message["header"]["msg_type"].as_str() {
                Some("execute_reply") => reply = Some(message["content"].clone()),
                Some("status") if message["content"]["execution_state"] == "idle" => idle = true,
                Some("stream" | "display_data" | "execute_result" | "error") => {
                    bytes += text.len();
                    if bytes <= 16 * 1024 * 1024 {
                        output.outputs.push(self.output(&message, &context).await?);
                    } else if !interrupted {
                        self.interrupt(kernel).await?;
                        interrupted = true;
                        deadline = now() + 3000;
                        output.error = Some("kernel output exceeded 16 MiB".into());
                    }
                }
                _ => {}
            }
            if idle && reply.is_some() {
                break;
            }
        }
        if let Some(reply) = reply {
            if reply["status"] == "ok" {
                let expression = &reply["user_expressions"]["result"];
                if expression["status"] == "ok" {
                    output.result = expression["data"]["application/json"].get("value").cloned();
                } else {
                    output.error = Some(format!(
                        "result must be JSON serializable: {}",
                        expression["evalue"]
                    ));
                }
            } else {
                output.error = Some(format!("{}: {}", reply["ename"], reply["evalue"]));
            }
        }
        if interrupted && output.error.is_none() {
            output.error = Some("execution interrupted; physical actions may continue".into());
        }
        let _ = socket.close(None).await;
        Ok(output)
    }

    async fn interrupt(&self, kernel: &str) -> Result<()> {
        self.request(
            reqwest::Method::POST,
            &format!("/api/kernels/{kernel}/interrupt"),
        )
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .map_err(|e| Error::Backend(e.without_url().to_string()))?
        .error_for_status()
        .map_err(|e| Error::Backend(e.without_url().to_string()))?;
        Ok(())
    }

    async fn close(&self, kernel: &str) -> Result<()> {
        let response = self
            .request(reqwest::Method::DELETE, &format!("/api/kernels/{kernel}"))
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .map_err(|e| Error::Backend(e.without_url().to_string()))?;
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response
                .error_for_status()
                .map_err(|e| Error::Backend(e.without_url().to_string()))?;
        }
        if let Some((session, _permit)) = self.sessions.lock().await.remove(kernel) {
            self.auth.revoke_session(session).await;
            tokio::fs::remove_dir_all(self.specs.join(format!("mu-{}", session.simple()))).await?;
        }
        Ok(())
    }
}
