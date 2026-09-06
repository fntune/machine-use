use std::process::Stdio;

use mu_core::{
    error::{Error, Result},
    interface::Context,
    model::now,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
};
use tokio_util::sync::CancellationToken;

pub struct Output {
    pub code: Option<i32>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub truncated: bool,
}
const OUTPUT_LIMIT: usize = 16 * 1024 * 1024;

async fn capture(mut input: impl AsyncRead + Unpin) -> std::io::Result<(Vec<u8>, bool)> {
    let mut output = vec![];
    let mut chunk = [0; 16384];
    let mut truncated = false;
    loop {
        let count = input.read(&mut chunk).await?;
        if count == 0 {
            break;
        }
        let retained = count.min(OUTPUT_LIMIT.saturating_sub(output.len()));
        output.extend_from_slice(&chunk[..retained]);
        truncated |= retained < count;
    }
    Ok((output, truncated))
}

pub async fn run(command: Command, stdin: Option<Vec<u8>>, context: &Context) -> Result<Output> {
    run_until(command, stdin, context.deadline, &context.cancellation).await
}

pub async fn run_until(
    mut command: Command,
    stdin: Option<Vec<u8>>,
    deadline: u64,
    cancellation: &CancellationToken,
) -> Result<Output> {
    command
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let mut writer = child
        .stdin
        .take()
        .ok_or_else(|| Error::Backend("missing process stdin".into()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Error::Backend("missing process stdout".into()))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| Error::Backend("missing process stderr".into()))?;
    let writing = async move {
        if let Some(input) = stdin {
            writer.write_all(&input).await?;
        }
        writer.shutdown().await
    };
    let running = async {
        let (status, out, err, _) =
            tokio::try_join!(child.wait(), capture(stdout), capture(stderr), writing)?;
        Ok::<_, Error>(Output {
            code: status.code(),
            stdout: out.0,
            stderr: err.0,
            truncated: out.1 || err.1,
        })
    };
    tokio::select! {
        _ = cancellation.cancelled() => Err(Error::Cancelled),
        _ = tokio::time::sleep(std::time::Duration::from_millis(deadline.saturating_sub(now()))) => Err(Error::Timeout("external process; remote effects may continue".into())),
        result = running => result,
    }
}
