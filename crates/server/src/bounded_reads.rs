//! A bound on each fragment read a GET makes (#1450's review; #1451).
//!
//! The gateway dials its D servers with no request timeout, so a D server that takes a request
//! and never answers holds that request open for good. A GET's reader task waits for every
//! fragment it asked for until `k` have arrived, and it cannot be cut short from outside: what it
//! found out about its other fragments is recorded only once the chunk read is over. So the bound
//! is put on each fragment read. One that outlasts it is an absent fragment to the read, which
//! then ends by itself and records what it found.

use std::time::Duration;

use bytes::Bytes;
use wyrd_traits::{
    ChunkStore, DServerId, FragmentId, Health, PlacementChunkStore, Result, TransientFault,
};

/// How long one fragment read of a GET may take. Longer than the 30 s the S3 layer waits for the
/// first piece of a body, so what the client is told is settled there, and twice the time a D
/// server gives itself for one request by default ([`crate::dserver::DEFAULT_REQUEST_TIMEOUT`]),
/// so one that is slow but alive has answered.
pub(crate) const FRAGMENT_READ_BUDGET: Duration = Duration::from_secs(60);

/// A chunk store whose fragment reads each end within [`FRAGMENT_READ_BUDGET`], with a
/// [`TransientFault`] when the store has not answered by then. Everything else is the store's own.
pub(crate) struct BoundedReads<'a, C>(pub(crate) &'a C);

async fn bounded(
    read: impl std::future::Future<Output = Result<Option<Bytes>>>,
) -> Result<Option<Bytes>> {
    match tokio::time::timeout(FRAGMENT_READ_BUDGET, read).await {
        Ok(answer) => answer,
        Err(_elapsed) => Err(Box::new(TransientFault::new(format!(
            "the fragment read was not answered within {} s",
            FRAGMENT_READ_BUDGET.as_secs()
        )))),
    }
}

#[async_trait::async_trait]
impl<C: PlacementChunkStore> ChunkStore for BoundedReads<'_, C> {
    async fn put_fragment(
        &self,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.0.put_fragment(id, fragment, deadline_millis).await
    }

    async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
        bounded(self.0.get_fragment(id)).await
    }

    async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
        self.0.list_fragments().await
    }

    async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
        self.0.delete_fragment(id).await
    }

    async fn health(&self) -> Result<Health> {
        self.0.health().await
    }
}

#[async_trait::async_trait]
impl<C: PlacementChunkStore> PlacementChunkStore for BoundedReads<'_, C> {
    fn placement(&self, n: u16) -> Vec<DServerId> {
        self.0.placement(n)
    }

    async fn get_fragment_at(&self, dserver: DServerId, id: FragmentId) -> Result<Option<Bytes>> {
        bounded(self.0.get_fragment_at(dserver, id)).await
    }

    async fn put_fragment_at(
        &self,
        dserver: DServerId,
        id: FragmentId,
        fragment: Bytes,
        deadline_millis: Option<u64>,
    ) -> Result<()> {
        self.0
            .put_fragment_at(dserver, id, fragment, deadline_millis)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use futures_util::StreamExt;
    use wyrd_core::metadata::EcScheme;
    use wyrd_core::repair::queued_repairs;
    use wyrd_gateway_core::{
        ByteRange, ContainerGateway, GatewayError, ObjectGateway, ObjectStream, RangeOutcome,
    };

    use super::*;
    use crate::Gateway;

    /// A store that takes writes as any other. Once `silent`, fragment 0 of a chunk reads back
    /// corrupt and every other fragment read is never answered.
    #[derive(Default)]
    struct Silent {
        frags: Mutex<HashMap<FragmentId, Bytes>>,
        silent: AtomicBool,
    }

    #[async_trait::async_trait]
    impl ChunkStore for Silent {
        async fn put_fragment(
            &self,
            id: FragmentId,
            fragment: Bytes,
            _deadline_millis: Option<u64>,
        ) -> Result<()> {
            self.frags.lock().unwrap().insert(id, fragment);
            Ok(())
        }

        async fn get_fragment(&self, id: FragmentId) -> Result<Option<Bytes>> {
            if !self.silent.load(Ordering::SeqCst) {
                return Ok(self.frags.lock().unwrap().get(&id).cloned());
            }
            if id.index == 0 {
                return Ok(Some(Bytes::from_static(b"not a fragment")));
            }
            std::future::pending().await
        }

        async fn list_fragments(&self) -> Result<Vec<FragmentId>> {
            Ok(self.frags.lock().unwrap().keys().copied().collect())
        }

        async fn delete_fragment(&self, id: FragmentId) -> Result<()> {
            self.frags.lock().unwrap().remove(&id);
            Ok(())
        }

        async fn health(&self) -> Result<Health> {
            Ok(Health::Healthy)
        }
    }

    impl PlacementChunkStore for Silent {}

    /// A GET whose D servers never answer ends by itself, and still records the corrupt fragment
    /// it met. The clock is paused, so it moves only once nothing else can: without the bound the
    /// body never ends, and the outer timeout fails the test.
    #[tokio::test(start_paused = true)]
    async fn a_get_from_silent_servers_ends_and_records_what_it_found() {
        for ranged in [false, true] {
            let gateway = Arc::new(
                Gateway::new(
                    wyrd_metadata_redb::RedbMetadataStore::in_memory().unwrap(),
                    Silent::default(),
                    wyrd_coordination_mem::MemCoordination::new(),
                )
                .with_durability(EcScheme::ReedSolomon { k: 2, m: 1 }),
            );
            gateway.create_container("b").await.unwrap();
            gateway.put_object("b/obj", &[7u8; 64]).await.unwrap();
            gateway.chunks.silent.store(true, Ordering::SeqCst);

            let mut body: ObjectStream = if ranged {
                let read = Arc::clone(&gateway)
                    .get_object_range("b/obj", ByteRange::FromTo(0, 9))
                    .await
                    .unwrap()
                    .expect("the object");
                match read.outcome {
                    RangeOutcome::Satisfiable { stream, .. } => stream,
                    RangeOutcome::Unsatisfiable => panic!("the range is inside the object"),
                }
            } else {
                Arc::clone(&gateway)
                    .get_object_streaming("b/obj")
                    .await
                    .unwrap()
                    .expect("the object")
                    .stream
            };

            let started = tokio::time::Instant::now();
            let err = tokio::time::timeout(FRAGMENT_READ_BUDGET * 2, body.next())
                .await
                .expect("the chunk read ends although two D servers never answer")
                .expect("an item")
                .expect_err("one corrupt fragment rebuilds nothing");
            assert!(
                matches!(
                    err.downcast_ref::<GatewayError>(),
                    Some(GatewayError::ObjectUnavailable {
                        have: 0,
                        need: 2,
                        ..
                    })
                ),
                "ranged {ranged}: {err}"
            );
            assert!(started.elapsed() >= FRAGMENT_READ_BUDGET);
            assert_eq!(
                queued_repairs(&*gateway.meta).await.unwrap().len(),
                1,
                "ranged {ranged}: the corrupt fragment's chunk is queued for repair"
            );
        }
    }
}
