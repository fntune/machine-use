use std::{io::Write, path::PathBuf, sync::Arc};

use clap::{Parser, Subcommand};
use machine_use::{
    auth::{Auth, private_write},
    client::Client,
    config::Config,
    jupyter::Jupyter,
    mcp::Bridge,
    server::{App, bearer_headers},
};
use mu_core::{api::Request, controller::Controller, interface::ExecutionBackend, model::*};
use rmcp::ServiceExt;
use serde::Serialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(version, about = "Headless machine controller and MCP bridge")]
struct Cli {
    #[arg(long, global = true, default_value = "machine-use.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Init {
        #[arg(long, default_value = ".machine-use")]
        state_dir: PathBuf,
    },
    Serve,
    Mcp,
    List,
    Inspect {
        machine: Option<Id>,
    },
    /// Submit any typed API request from a JSON file, or - for stdin.
    Call {
        file: PathBuf,
    },
    Approve {
        id: Id,
        #[arg(long)]
        deny: bool,
        #[arg(long)]
        reason: String,
    },
    Schema {
        method: Option<String>,
    },
    Audit {
        #[arg(long)]
        operation: Option<Id>,
        #[arg(long, default_value_t = 0)]
        since: u64,
    },
    /// Open a view without exposing its short-lived access ticket in output.
    View {
        id: Id,
    },
}

fn output(value: &impl Serialize) -> anyhow::Result<()> {
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer_pretty(&mut stdout, value)?;
    writeln!(stdout)?;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "machine_use=info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    if let Command::Init { state_dir } = &cli.command {
        let config = Config::example(state_dir.clone());
        private_write(&cli.config, toml::to_string_pretty(&config)?.as_bytes())?;
        return output(
            &json!({"config":cli.config,"next":"Start the controller with machine-use serve"}),
        );
    }
    if let Command::Schema { method } = &cli.command {
        return output(&mu_core::api::schema(method.as_deref())?);
    }
    let config = Config::read(&cli.config).await?;
    if matches!(cli.command, Command::Serve) {
        return serve(config).await;
    }
    let endpoint: Value = serde_json::from_str(
        &tokio::fs::read_to_string(config.state_dir.join("endpoint.json")).await?,
    )?;
    let url = endpoint["url"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("endpoint record has no URL"))?;
    let token_file = if matches!(cli.command, Command::Mcp) {
        "agent.token"
    } else {
        "operator.token"
    };
    let token = tokio::fs::read_to_string(config.state_dir.join(token_file)).await?;
    if let Command::View { id } = cli.command {
        let response: Value = reqwest::Client::new()
            .post(format!("{url}/views/{id}/ticket"))
            .headers(bearer_headers(&token)?)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let address = response["url"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("view ticket has no URL"))?;
        #[cfg(target_os = "macos")]
        let mut command = tokio::process::Command::new("open");
        #[cfg(target_os = "linux")]
        let mut command = tokio::process::Command::new("xdg-open");
        #[cfg(target_os = "windows")]
        let mut command = {
            let mut command = tokio::process::Command::new("cmd");
            command.args(["/C", "start", ""]);
            command
        };
        if !command.arg(address).status().await?.success() {
            anyhow::bail!("could not open the view");
        }
        return output(&json!({"view":id,"opened":true}));
    }
    let client = Client::connect(&format!("{url}/mcp"), token.trim().to_owned()).await?;
    if matches!(cli.command, Command::Mcp) {
        Bridge { client }
            .serve(rmcp::transport::stdio())
            .await?
            .waiting()
            .await?;
        return Ok(());
    }
    let request = match cli.command {
        Command::List => Request::Machines {},
        Command::Inspect { machine } => Request::Definitions { machine },
        Command::Call { file } => {
            let bytes = if file.as_os_str() == "-" {
                let mut bytes = Vec::new();
                std::io::Read::read_to_end(&mut std::io::stdin(), &mut bytes)?;
                bytes
            } else {
                tokio::fs::read(file).await?
            };
            serde_json::from_slice(&bytes)?
        }
        Command::Approve { id, deny, reason } => Request::Approve {
            id,
            allow: !deny,
            reason,
        },
        Command::Audit {
            operation,
            mut since,
        } => {
            loop {
                let events: Vec<Event> = client
                    .request(Request::Events {
                        operation,
                        since,
                        limit: 1000,
                    })
                    .await?;
                if events.is_empty() {
                    break;
                }
                let mut stdout = std::io::stdout().lock();
                for event in events {
                    since = event.sequence;
                    serde_json::to_writer(&mut stdout, &event)?;
                    writeln!(stdout)?;
                }
            }
            return Ok(());
        }
        _ => anyhow::bail!("command is not a client operation"),
    };
    output(&client.request::<Value>(request).await?)
}

async fn serve(config: Config) -> anyhow::Result<()> {
    tokio::fs::create_dir_all(&config.state_dir).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(&config.state_dir, std::fs::Permissions::from_mode(0o700))
            .await?;
    }
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(config.state_dir.join("controller.lock"))?;
    lock.try_lock().map_err(|error| {
        anyhow::anyhow!("another controller owns this state directory: {error}")
    })?;
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let mut address = listener.local_addr()?;
    if address.ip().is_unspecified() {
        address.set_ip(if address.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    let url = format!("http://{address}");
    let auth = Auth::open(&config.state_dir).await?;
    let jupyter = match config.jupyter.clone() {
        Some(settings) => {
            Some(Jupyter::launch(settings, &config.state_dir, url.clone(), auth.clone()).await?)
        }
        None => None,
    };
    let backend = jupyter
        .as_ref()
        .map(|backend| backend.clone() as Arc<dyn ExecutionBackend>);
    let controller = Controller::open(
        &config.state_dir,
        backend,
        vec![],
        config.queue_capacity,
        config.observation_capacity,
    )
    .await?;
    config.attach(&controller).await?;
    tokio::fs::write(
        config.state_dir.join("endpoint.json"),
        serde_json::to_vec(&json!({"url":url,"pid":std::process::id()}))?,
    )
    .await?;
    let shutdown = CancellationToken::new();
    let router = App::new(
        controller.clone(),
        auth,
        config.public_url.unwrap_or_else(|| url.clone()),
    )
    .router(config.expose_capabilities, shutdown.clone());
    tracing::info!(%url,"controller is ready");
    let stopping = controller.clone();
    let signal = async move {
        #[cfg(unix)]
        {
            if let Ok(mut terminate) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                tokio::select! { _=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{} }
            } else {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        shutdown.cancel();
        if let Err(error) = stopping.shutdown().await {
            tracing::error!(%error,"controller shutdown failed");
        }
    };
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(signal)
        .await;
    controller.shutdown().await?;
    if let Some(jupyter) = jupyter {
        jupyter.shutdown().await?;
    }
    drop(lock);
    result?;
    Ok(())
}
