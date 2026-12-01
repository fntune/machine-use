use mu_core::{
    error::{Error, Result},
    store::{INLINE_ARTIFACT_LIMIT, Store},
};
use serde_json::json;
use tempfile::TempDir;

const MIME: &str = "application/octet-stream";

#[tokio::test]
async fn file_and_byte_ingest_share_blobs_but_keep_separate_records() -> Result<()> {
    let directory = TempDir::new()?;
    let store = Store::open(directory.path()).await?;
    let source = directory.path().join("device-log.bin");
    let bytes: Vec<_> = (0..200_000).map(|index| (index % 251) as u8).collect();
    tokio::fs::write(&source, &bytes).await?;
    let streamed = store
        .artifact_file(
            &source,
            MIME.into(),
            None,
            vec![],
            json!({"kind":"device_log"}),
        )
        .await?;
    let inline = store
        .artifact(
            &bytes,
            MIME.into(),
            None,
            vec![streamed.id],
            json!({"kind":"copy"}),
        )
        .await?;
    assert_ne!(streamed.id, inline.id);
    assert_eq!(streamed.sha256, inline.sha256);
    let (saved, path) = store.artifact_path(streamed.id).await?;
    assert_eq!(saved.size, bytes.len());
    assert_eq!(saved.metadata, json!({"kind":"device_log"}));
    assert_eq!(store.artifact_path(inline.id).await?.1, path);
    assert_eq!(tokio::fs::read(&path).await?, bytes);
    let (saved, restored) = store.artifact_bytes(inline.id).await?;
    assert_eq!(saved.derived_from, vec![streamed.id]);
    assert_eq!(saved.metadata, json!({"kind":"copy"}));
    assert_eq!(restored, bytes);

    // Both readers must check the content, not just the recorded size.
    let mut changed = bytes;
    changed[0] = 255;
    let mismatch = |error| matches!(error, Error::Invalid(message) if message == "artifact size or digest mismatch");
    for data in [&changed[..], &changed[..1]] {
        tokio::fs::write(&path, data).await?;
        assert!(store.artifact_path(streamed.id).await.is_err_and(mismatch));
        assert!(store.artifact_bytes(inline.id).await.is_err_and(mismatch));
    }
    Ok(())
}

#[tokio::test]
async fn inline_limit_does_not_limit_verified_file_reads() -> Result<()> {
    let directory = TempDir::new()?;
    let store = Store::open(directory.path()).await?;
    assert_eq!(INLINE_ARTIFACT_LIMIT, 16 * 1024 * 1024);
    let mut bytes = vec![17; INLINE_ARTIFACT_LIMIT];
    let at_limit = store
        .artifact(&bytes, MIME.into(), None, vec![], json!(null))
        .await?;
    assert_eq!(store.artifact_bytes(at_limit.id).await?.1, bytes);

    bytes.push(23);
    let over_limit = store
        .artifact(&bytes, MIME.into(), None, vec![], json!(null))
        .await?;
    assert!(matches!(
        store.artifact_bytes(over_limit.id).await,
        Err(Error::Invalid(message)) if message ==
            "artifact exceeds the inline limit; use the authenticated artifact stream"
    ));
    let (artifact, path) = store.artifact_path(over_limit.id).await?;
    assert_eq!(artifact.size, bytes.len());
    assert_eq!(tokio::fs::read(path).await?, bytes);
    Ok(())
}
