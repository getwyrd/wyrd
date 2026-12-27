//! What a rebalance pass does with a drain record (`desired:dserver:<id>`) it cannot read (#1303):
//! it names the record to the operator, holds the server the key names — nothing moves off it and
//! nothing is moved onto it — carries out every drain it can read, and answers
//! [`Reconciled::Blocked`].
//!
//! Every pass runs through [`reconcile_step`], over in-memory redb. Server 2 is the one whose record
//! is damaged throughout, and each case runs for every [`Damage`]. The last case damages several
//! records at once.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::sync::{Arc, Mutex, Once};

use async_trait::async_trait;
use bytes::Bytes;
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::Dispatch;
use tracing_subscriber::layer::Context;
use tracing_subscriber::prelude::*;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::erasure;
use wyrd_core::metadata::{
    self as md, desired_dserver_key, inode_key, ChunkMap, ChunkRef, EcScheme, InodeId, InodeRecord,
    InodeState,
};
use wyrd_core::placement::Topology;
use wyrd_core::write::encode_ec_fragment;
use wyrd_custodian::gc::W_WRITE_MILLIS;
use wyrd_custodian::{reconcile_step, Custodian, FencedZone, RebalanceContext, Reconciled};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_testkit::ManualClock;
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore,
    OversizedValue, Result as StoreResult, ScanPage, ValueCeilingExceeded, WriteBatch,
    MAX_VALUE_BYTES,
};

const NOW: u64 = 10_000_000;
/// The server whose drain record is damaged.
const S: DServerId = 2;

// ─────────────────────────────── the damage ───────────────────────────────

/// Why the record cannot be read.
#[derive(Clone, Copy, Debug)]
enum Damage {
    /// A short value that is no lifecycle.
    Undecodable,
    /// A value that is not UTF-8.
    NotUtf8,
    /// 100,001 bytes, on a store that refuses to return them.
    Refused,
}

const EVERY_DAMAGE: [Damage; 3] = [Damage::Undecodable, Damage::NotUtf8, Damage::Refused];

impl Damage {
    fn value(self) -> Bytes {
        match self {
            Self::Undecodable => Bytes::from_static(b"not-a-lifecycle"),
            Self::NotUtf8 => Bytes::from_static(b"draining\xff"),
            Self::Refused => Bytes::from(vec![b'x'; 100_001]),
        }
    }

    /// What the event's `fault` says is wrong.
    fn fault(self) -> &'static str {
        match self {
            Self::Undecodable => "no known lifecycle",
            Self::NotUtf8 => "not UTF-8",
            Self::Refused => "the store refused the value: 100001 bytes",
        }
    }
}

// ─────────────────────────────── the store ───────────────────────────────

/// In-memory redb that refuses to return a value past the ceiling, as the seam's contract has it:
/// with the typed error, which carries the rows read beside it. redb does so itself (#1282); the
/// wrapper does whatever redb answers.
struct Store(RedbMetadataStore);

fn refuse_oversized(rows: Vec<(Vec<u8>, Bytes)>, next: Option<Vec<u8>>) -> StoreResult<ScanPage> {
    let (oversized, admissible): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .partition(|(_, value)| value.len() > MAX_VALUE_BYTES);
    if oversized.is_empty() {
        return Ok((admissible, next));
    }
    Err(Box::new(ValueCeilingExceeded {
        ceiling: MAX_VALUE_BYTES,
        oversized: oversized
            .into_iter()
            .map(|(key, value)| OversizedValue {
                key,
                bytes: value.len(),
            })
            .collect(),
        admissible,
        next,
    }))
}

#[async_trait]
impl MetadataStore for Store {
    async fn get(&self, key: &[u8]) -> StoreResult<Option<Bytes>> {
        let row = self.0.get(key).await?.map(|value| (key.to_vec(), value));
        let (rows, _) = refuse_oversized(row.into_iter().collect(), None)?;
        Ok(rows.into_iter().next().map(|(_, value)| value))
    }

    async fn get_many(&self, keys: &[&[u8]]) -> StoreResult<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> StoreResult<Vec<(Vec<u8>, Bytes)>> {
        refuse_oversized(self.0.scan(prefix).await?, None).map(|(rows, _)| rows)
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<ScanPage> {
        let (rows, next) = self.0.scan_page(prefix, after, limit).await?;
        refuse_oversized(rows, next)
    }

    async fn commit(&self, batch: WriteBatch) -> StoreResult<CommitOutcome> {
        self.0.commit(batch).await
    }
}

/// One D server, in process.
#[derive(Default)]
struct Disk(Mutex<HashMap<FragmentId, Bytes>>);

#[async_trait]
impl ChunkStore for Disk {
    async fn put_fragment(&self, id: FragmentId, bytes: Bytes, _: Option<u64>) -> StoreResult<()> {
        self.0.lock().unwrap().insert(id, bytes);
        Ok(())
    }

    async fn get_fragment(&self, id: FragmentId) -> StoreResult<Option<Bytes>> {
        Ok(self.0.lock().unwrap().get(&id).cloned())
    }

    async fn list_fragments(&self) -> StoreResult<Vec<FragmentId>> {
        Ok(self.0.lock().unwrap().keys().copied().collect())
    }

    async fn delete_fragment(&self, id: FragmentId) -> StoreResult<()> {
        self.0.lock().unwrap().remove(&id);
        Ok(())
    }

    async fn health(&self) -> StoreResult<Health> {
        Ok(Health::Healthy)
    }
}

// ─────────────────────────────── the audit seam ───────────────────────────────

/// Rebalance's audit seam, and the two names the architecture doc gives an operator to alert on
/// (section 6.3, Rebalance).
const TARGET: &str = "wyrd.custodian.rebalance.audit";
const ACTION: &str = "unreadable-drain-record";
const COUNTER: &str = "monotonic_counter.rebalance_unreadable_drain_records";

/// An event's fields, its text under `message` and its target under `target`.
type Event = BTreeMap<String, String>;

/// Every event of a pass, on an audit target or not: the counter is ticked on its own event.
#[derive(Clone, Default)]
struct Audit(Arc<Mutex<Vec<Event>>>);

struct Fields(Event);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Audit {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let target = event.metadata().target().to_owned();
        let mut fields = Fields(Event::from([("target".to_owned(), target)]));
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

impl Audit {
    fn dispatch(&self) -> Dispatch {
        // An enabled default for the whole process, so no callsite is first met with none and
        // disabled for every later test.
        static ENABLED: Once = Once::new();
        ENABLED.call_once(|| {
            let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        });
        Dispatch::new(tracing_subscriber::registry().with(self.clone()))
    }

    /// The events that name `key`, whichever field does.
    fn naming(&self, key: &str) -> Vec<Event> {
        let events = self.0.lock().unwrap();
        let names = |event: &&Event| event.values().any(|value| value == key);
        events.iter().filter(names).cloned().collect()
    }

    /// What the pass added to the counter of unreadable drain records.
    fn counted(&self) -> usize {
        let events = self.0.lock().unwrap();
        let ticks = events.iter().filter_map(|event| event.get(COUNTER));
        ticks.map(|tick| tick.parse::<usize>().unwrap()).sum()
    }
}

// ─────────────────────────────── the zone ───────────────────────────────

/// A store and a fleet of servers `1..=n`, each in its own failure domain.
struct Zone {
    store: Store,
    disks: BTreeMap<DServerId, Disk>,
}

impl Zone {
    fn of(servers: DServerId) -> Self {
        Self {
            store: Store(RedbMetadataStore::in_memory().unwrap()),
            disks: (1..=servers).map(|id| (id, Disk::default())).collect(),
        }
    }

    async fn commit(&self, batch: WriteBatch) {
        let landed = self.store.commit(batch).await.unwrap();
        assert_eq!(landed, CommitOutcome::Committed);
    }

    async fn put(&self, key: &[u8], value: impl Into<Bytes>) {
        self.commit(WriteBatch::new().put(key.to_vec(), value.into()))
            .await;
    }

    async fn drain(&self, dserver: DServerId) {
        self.put(&desired_dserver_key(dserver), "draining").await;
    }

    /// A committed object of one RS(2,1) chunk on `placement`, its fragments in place.
    async fn object(&self, inode: InodeId, placement: [DServerId; 3]) {
        let data: Vec<u8> = (0..64).collect();
        let chunk = chunk_of(inode);
        let shards = erasure::encode(2, 1, &data).unwrap();
        for (index, dserver) in (0u16..).zip(placement) {
            let bytes = encode_ec_fragment(chunk, index, 2, 1, &shards[usize::from(index)]);
            let id = FragmentId { chunk, index };
            let stored = self.disks[&dserver].put_fragment(id, bytes, None).await;
            stored.unwrap();
        }
        let record = InodeRecord {
            size: 64,
            chunk_map: ChunkMap::Flat(vec![ChunkRef {
                id: chunk,
                scheme: EcScheme::ReedSolomon { k: 2, m: 1 },
                len: 64,
                placement: placement.to_vec(),
            }]),
            state: InodeState::Committed,
            version: 1,
            ..Default::default()
        };
        self.put(&inode_key(inode), md::encode(&record)).await;
    }

    /// Where the object's fragments are placed now; each is on the server its place names.
    async fn placement(&self, inode: InodeId) -> Vec<DServerId> {
        let bytes = self.store.get(&inode_key(inode)).await.unwrap().unwrap();
        let record: InodeRecord = md::decode(&bytes).unwrap();
        let chunk = &record.chunk_map.as_flat().unwrap()[0];
        for (index, dserver) in (0u16..).zip(&chunk.placement) {
            let id = FragmentId {
                chunk: chunk.id,
                index,
            };
            let held = self.disks[dserver].get_fragment(id).await.unwrap();
            assert!(held.is_some(), "server {dserver} holds fragment {index}");
        }
        chunk.placement.clone()
    }

    /// Server `dserver` holds no fragment of the object, referenced or not.
    async fn holds_none_of(&self, dserver: DServerId, inode: InodeId) {
        let held = self.disks[&dserver].list_fragments().await.unwrap();
        assert!(held.iter().all(|id| id.chunk != chunk_of(inode)));
    }

    /// The row's bytes as redb holds them. It returns none past the ceiling, but it compares them:
    /// a commit that requires the ones [`Damage::Refused`] plants, and writes nothing, lands only
    /// over exactly those.
    async fn stored(&self, key: &[u8]) -> Option<Bytes> {
        let fault = match self.store.0.get(key).await {
            Ok(found) => return found,
            Err(fault) => fault,
        };
        assert!(fault.is::<ValueCeilingExceeded>(), "{fault}");
        let planted = Damage::Refused.value();
        let required = WriteBatch::new().require(key.to_vec(), planted.clone());
        let compared = self.store.0.commit(required).await.unwrap();
        assert_eq!(compared, CommitOutcome::Committed, "other bytes: {fault}");
        Some(planted)
    }

    /// One rebalance pass.
    async fn pass(&self) -> (Reconciled, Audit) {
        let coord = MemCoordination::new();
        let custodian = Custodian::elect(&coord, "zone-unreadable-drain")
            .await
            .expect("leader election");
        let mut zone = FencedZone::new();
        zone.install(custodian.leadership());
        let mut topology = Topology::default();
        for id in self.disks.keys() {
            topology.register(*id, format!("domain-{id}").as_str());
        }
        let fleet: Vec<(DServerId, &dyn ChunkStore)> = self
            .disks
            .iter()
            .map(|(id, disk)| (*id, disk as &dyn ChunkStore))
            .collect();
        let ctx = RebalanceContext {
            meta: &self.store,
            fleet: &fleet,
            topology: &topology,
            clock: &ManualClock::new(NOW),
            write_window_millis: W_WRITE_MILLIS,
        };
        let audit = Audit::default();
        let answer = reconcile_step(&zone, &custodian, None, None, None, Some(&ctx), None, NOW)
            .with_subscriber(audit.dispatch())
            .await
            .expect("the pass runs");
        (answer, audit)
    }

    /// One pass over a zone whose unreadable rows are `keys`: it answers `Blocked`, names each of
    /// them once, counts each of them once, and leaves each byte for byte. Returns the event that
    /// names each key, in the order of `keys`.
    async fn blocked_pass(&self, keys: &[impl AsRef<[u8]>]) -> Vec<Event> {
        let mut before = Vec::new();
        for key in keys {
            before.push(self.stored(key.as_ref()).await.expect("the row is there"));
        }
        let (answer, audit) = self.pass().await;
        assert_eq!(answer, Reconciled::Blocked, "{:?}", audit.0);
        let mut named = Vec::new();
        for (key, before) in keys.iter().zip(before) {
            let name = key.as_ref().escape_ascii().to_string();
            let mut events = audit.naming(&name);
            assert_eq!(events.len(), 1, "{name}: {:?}", audit.0);
            assert_eq!(events[0]["target"], TARGET, "{name}");
            assert_eq!(events[0]["action"], ACTION, "{name}");
            named.append(&mut events);
            let after = self.stored(key.as_ref()).await;
            assert_eq!(after, Some(before), "{name} is unchanged");
        }
        assert_eq!(audit.counted(), keys.len(), "{:?}", audit.0);
        named
    }
}

fn chunk_of(inode: InodeId) -> ChunkId {
    0x50 + ChunkId::from(inode)
}

// ─────────────────────────────── the cases ───────────────────────────────

/// (a), (d) The record is the only one: the pass is blocked and names it, whether the server holds
/// fragments or not, and moves nothing. The event says what is wrong and what clears it.
#[tokio::test]
async fn alone_it_blocks_the_pass_and_is_named() {
    for damage in EVERY_DAMAGE {
        for placement in [[1, S, 3], [1, 3, 4]] {
            let zone = Zone::of(5);
            zone.object(1, placement).await;
            zone.put(&desired_dserver_key(S), damage.value()).await;

            let event = &zone.blocked_pass(&[desired_dserver_key(S)]).await[0];
            assert!(event["fault"].contains(damage.fault()), "{event:?}");
            let remedy = "until the record is written again or deleted";
            assert!(event["message"].contains(remedy), "{event:?}");
            assert_eq!(zone.placement(1).await, placement, "{damage:?}");
        }
    }
}

/// (a) A key under the prefix that names no server is reported the same way, whatever its value: a
/// readable lifecycle does not clear it, and the event says that only deleting it does.
#[tokio::test]
async fn a_key_that_names_no_server_blocks_the_pass_until_it_is_deleted() {
    let values = EVERY_DAMAGE.map(Damage::value);
    for value in values.into_iter().chain([Bytes::from_static(b"draining")]) {
        for key in [&b"desired:dserver:x"[..], b"desired:dserver:\xff"] {
            let zone = Zone::of(5);
            zone.object(1, [1, 3, 4]).await;
            zone.put(key, value.clone()).await;
            let event = &zone.blocked_pass(&[key]).await[0];
            assert!(event["fault"].contains("names no D server"), "{event:?}");
            let message = &event["message"];
            assert!(message.contains("until the record is deleted"), "{message}");
            assert!(!message.contains("written again or deleted"), "{message}");

            // Nor does it stop a drain that can be read.
            zone.drain(1).await;
            zone.blocked_pass(&[key]).await;
            assert!(!zone.placement(1).await.contains(&1));

            zone.commit(WriteBatch::new().delete(key.to_vec())).await;
            assert_eq!(zone.pass().await.0, Reconciled::Satisfied);
        }
    }
}

/// (b) Another server's evacuation passes the held server over for a free one.
#[tokio::test]
async fn it_is_not_chosen_as_a_destination() {
    for damage in EVERY_DAMAGE {
        let zone = Zone::of(5);
        zone.object(1, [1, 3, 4]).await;
        zone.drain(1).await;
        zone.put(&desired_dserver_key(S), damage.value()).await;

        zone.blocked_pass(&[desired_dserver_key(S)]).await;
        assert_eq!(zone.placement(1).await, [5, 3, 4], "{damage:?}");
        zone.holds_none_of(S, 1).await;
    }
}

/// (b) With no other failure domain free the fragment stays; (e) once the record is deleted the
/// server may be chosen again.
#[tokio::test]
async fn it_is_not_chosen_even_as_the_only_free_domain_until_its_record_is_deleted() {
    for damage in EVERY_DAMAGE {
        let zone = Zone::of(4);
        zone.object(1, [1, 3, 4]).await;
        zone.drain(1).await;
        zone.put(&desired_dserver_key(S), damage.value()).await;

        zone.blocked_pass(&[desired_dserver_key(S)]).await;
        assert_eq!(zone.placement(1).await, [1, 3, 4], "{damage:?}");
        zone.holds_none_of(S, 1).await;

        zone.commit(WriteBatch::new().delete(desired_dserver_key(S)))
            .await;
        assert_eq!(zone.pass().await.0, Reconciled::Changed);
        assert_eq!(zone.placement(1).await, [S, 3, 4], "{damage:?}");
    }
}

/// (c) The readable drains on both sides of the record are carried out in the same pass; (d) the
/// fragment on the held server stays.
#[tokio::test]
async fn the_readable_drains_on_both_sides_are_carried_out() {
    for damage in EVERY_DAMAGE {
        let zone = Zone::of(5);
        zone.object(1, [1, S, 3]).await;
        zone.drain(1).await;
        zone.put(&desired_dserver_key(S), damage.value()).await;
        zone.drain(3).await;

        zone.blocked_pass(&[desired_dserver_key(S)]).await;
        let placement = zone.placement(1).await;
        assert_eq!(placement[1], S, "{damage:?}: held");
        let mut moved = [placement[0], placement[2]];
        moved.sort_unstable();
        assert_eq!(moved, [4, 5], "{damage:?}: emptied");
    }
}

/// (e) Once the record can be read, the next pass empties the server; once it is deleted instead,
/// the next pass is satisfied.
#[tokio::test]
async fn it_recovers_once_the_record_is_replaced_or_deleted() {
    for damage in EVERY_DAMAGE {
        for replacement in [Some("draining"), Some("decommissioning"), None] {
            let zone = Zone::of(4);
            let key = desired_dserver_key(S);
            zone.object(1, [1, S, 3]).await;
            zone.put(&key, damage.value()).await;
            zone.blocked_pass(&[&key]).await;

            let (answer, placement) = match replacement {
                Some(lifecycle) => {
                    zone.put(&key, lifecycle).await;
                    (Reconciled::Changed, [1, 4, 3])
                }
                None => {
                    zone.commit(WriteBatch::new().delete(key.clone())).await;
                    (Reconciled::Satisfied, [1, S, 3])
                }
            };
            let (answered, audit) = zone.pass().await;
            assert_eq!(answered, answer, "{damage:?} {replacement:?}");
            assert!(audit.naming("desired:dserver:2").is_empty());
            assert_eq!(audit.counted(), 0);
            assert_eq!(zone.placement(1).await, placement);
            assert_eq!(zone.pass().await.0, Reconciled::Satisfied);
        }
    }
}

/// (f) Two rows name one server, one of them readable: the server is emptied and never a
/// destination, and the other row is still named and still blocks the pass.
#[tokio::test]
async fn a_readable_row_for_the_same_server_is_carried_out() {
    let rows: [&[u8]; 2] = [b"desired:dserver:2", b"desired:dserver:02"];
    for damage in EVERY_DAMAGE {
        for [readable, unreadable] in [rows, [rows[1], rows[0]]] {
            let zone = Zone::of(5);
            zone.object(1, [S, 3, 4]).await;
            zone.object(2, [1, 3, 4]).await;
            zone.drain(1).await;
            zone.put(readable, "draining").await;
            zone.put(unreadable, damage.value()).await;

            zone.blocked_pass(&[unreadable]).await;
            assert_eq!(zone.placement(1).await, [5, 3, 4], "{damage:?}");
            assert_eq!(zone.placement(2).await, [5, 3, 4], "{damage:?}");
            zone.holds_none_of(S, 2).await;
            let kept = zone.stored(readable).await;
            assert_eq!(kept.as_deref(), Some(&b"draining"[..]));
        }
    }
}

/// Several rows are unreadable in one pass, for different reasons: each of them is named, and each
/// server they name is held and is no destination. Two of the rows name one server, one names none.
#[tokio::test]
async fn every_unreadable_row_is_named_and_its_server_is_held() {
    let rows: [&[u8]; 4] = [
        b"desired:dserver:02",
        b"desired:dserver:2",
        b"desired:dserver:4",
        b"desired:dserver:x",
    ];
    for first in 0..EVERY_DAMAGE.len() {
        let zone = Zone::of(6);
        zone.object(1, [1, S, 4]).await;
        zone.object(2, [1, 3, 5]).await;
        for (row, damage) in rows.iter().zip(EVERY_DAMAGE.iter().cycle().skip(first)) {
            zone.put(row, damage.value()).await;
        }

        zone.blocked_pass(&rows).await;
        assert_eq!(zone.placement(1).await, [1, S, 4]);
        assert_eq!(zone.placement(2).await, [1, 3, 5]);

        zone.drain(1).await;
        zone.blocked_pass(&rows).await;
        assert_eq!(zone.placement(1).await, [3, S, 4]);
        assert_eq!(zone.placement(2).await, [6, 3, 5]);
        zone.holds_none_of(S, 2).await;
        zone.holds_none_of(4, 2).await;
    }
}
