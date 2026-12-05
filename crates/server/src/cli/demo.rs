use super::*;

/// `wyrd demo`: the M0.8 round trip against in-memory backends — the zero-setup
/// "does the walking skeleton work?" smoke check.
pub(super) fn cmd_demo() -> Result<ExitCode, BoxError> {
    let chunk_dir = std::env::temp_dir().join(format!("wyrd-demo-{}", std::process::id()));
    let gateway = Gateway::new(
        RedbMetadataStore::in_memory()?,
        FsChunkStore::open(&chunk_dir)?,
        MemCoordination::new(),
    );

    let result = block_on(async {
        gateway.announce("node-1").await?;
        let key = "demo/hello";
        let data = b"hello, wyrd";
        gateway.put_object(key, data).await?;
        let got = gateway.get_object(key).await?;
        if got.as_deref() != Some(&data[..]) {
            return Err::<(), BoxError>("PUT/GET was not byte-identical".into());
        }
        println!(
            "wyrd: S3 PUT/GET round-trip ok ({} bytes, {} node(s))",
            data.len(),
            gateway.nodes().await?.len()
        );
        Ok(())
    });

    let _ = std::fs::remove_dir_all(&chunk_dir);
    result?;
    Ok(ExitCode::SUCCESS)
}
