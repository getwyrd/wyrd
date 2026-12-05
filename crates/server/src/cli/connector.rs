use super::*;

/// The production [`DServerConnector`]: dials each D-server over gRPC with a connect/request
/// timeout ([`GrpcChunkStore::connect_with_timeout`]) so a paused / partitioned peer fails
/// transiently rather than hanging the reconcile loop. This is the one concrete-transport
/// call [`connect_fleet`] makes; a test injects a fake in its place (no network), which is
/// how the fleet-assembly + start-degraded behaviour is covered headlessly.
pub(super) struct GrpcDServerConnector;

#[async_trait::async_trait]
impl DServerConnector for GrpcDServerConnector {
    async fn connect(
        &self,
        endpoint: &str,
        timeout: Duration,
    ) -> Result<Arc<dyn ChunkStore>, BoxError> {
        let client = GrpcChunkStore::connect_with_timeout(endpoint.to_string(), timeout)
            .await
            .map_err(|e| format!("custodian: cannot connect to D server `{endpoint}`: {e}"))?;
        Ok(Arc::new(client) as Arc<dyn ChunkStore>)
    }
}
