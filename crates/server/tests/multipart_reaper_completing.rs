//! The multipart reaper's **`Completing` exits** (#1098; proposal 0016 decision 6, the exit table
//! `0016:568-580`, the `Completing` rules `0016:1913-1932` and the pass `0016:2188-2199`), driven
//! through the operator one-shot exactly as `multipart_reaper.rs` drives the `Open` arms.
//!
//! Every leg seeds a real redb store with raw records, drops it (redb holds an exclusive lock), runs
//! the built binary as a bounded subprocess — `wyrd custodian --data-dir <dir>
//! --reap-abandoned-uploads`, the flag last — reopens the store and asserts on what it durably
//! holds: **the session's own records** (`mpu:`, its `part:`/`psum:`/`sidx:`/`slot:` ranges, its
//! two `retire:` ranges, its group's `seg:` range) and `mpuctl`, never a whole-store snapshot. The
//! command is stringly typed and every record is seeded from its JSON spelling, so this file names
//! no symbol #1098 adds and compiles the same on a tree without it. The one-shot runs no fleet,
//! so its retirement leg is record-only.
//!
//! * **D — `Completing` exits, both ways.** A local-clock `Completing@E` session past
//!   `W_completing` from its fence and inside `W_session` ends at `Open@E+1`, its attempt's
//!   `seg:<g>:<E>:` range drained by the obligation the rollback installs. Over-age, it ends at
//!   `Aborting@E+1` — one epoch bump, never a rollback first — whether its fence is stale or still
//!   inside `W_completing`, and is torn down. A later epoch's segments are untouched either way.
//!   Inside both windows it is kept exactly as seeded.
//! * **E — the clock guard.** Foreign-clocked `Completing` sessions, one past `W_completing` and
//!   one past `W_session`, keep every record, and each is held and named on one line, as a foreign
//!   `Open` session is.
//! * **H — the profile guard.** Under a mismatched `mpuctl.profile`, neither a stale nor an
//!   over-age `Completing` session moves.
//! * **F — teardown over the reaper's path is idempotent and waits for GC**, on the drain's own
//!   schedule: the session leg runs before the ledger walk, so the terminal delete lands at the
//!   earliest on the one-shot after the one whose walk drains the last obligation. The count is read
//!   after every one-shot: one lower once the session is gone, and never lower.
//!
//! Each runs plain `#[test]`s with short-lived runtimes of their own: the role `block_on`s its own.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use wyrd_core::metadata::{
    self, decode_orphan_mark, encode_orphan_mark, orphan_key, seg_group_prefix, seg_key,
    seg_range_prefix, ChunkRef, EcScheme, OrphanMark, SegmentGroup, SegmentNonce, SegmentRecord,
};
use wyrd_core::multipart::{
    decode_admission_record, decode_retire_obligation, decode_session_record, mpu_key, part_key,
    part_range, psum_key, psum_range, retire_key, retire_session_range, sidx_key, sidx_range,
    slot_key, slot_range, AdmissionRecord, AttemptId, OwnedEntry, PartNumber, PartRecord,
    PartSummary, RetireMode, RetireToken, SessionRecord, SlotIndex, SlotRecord, StagedPlacement,
    UploadId, MAX_INFLIGHT_PARTS, MAX_PARTS_PER_SESSION, MAX_PART_CHUNKS, MAX_STAGED_CHUNKS,
    MPUCTL_KEY, W_REF,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{ChunkId, CommitOutcome, DServerId, FragmentId, MetadataStore, WriteBatch};

const WYRD: &str = env!("CARGO_BIN_EXE_wyrd");

/// The longest one one-shot may take. It runs one pass over a handful of records; two minutes is
/// generous on a loaded CI host, and a hang past it fails the leg rather than the suite.
const ONE_SHOT_BOUND: Duration = Duration::from_secs(120);

/// How many one-shots a leg allows the store to converge in. The fence and the drain's first
/// steps land in the first; the terminal delete waits for every `retire:` obligation of the
/// session to drain, so it lands in the second or third. Six leaves room without hiding a pass
/// that never converges.
const CONVERGE_RUNS: usize = 6;

const DAY: u64 = 24 * 60 * 60 * 1_000;
const HOUR: u64 = 60 * 60 * 1_000;
const MINUTE: u64 = 60 * 1_000;

/// The `Completing` session's fence epoch every leg seeds: a session that went `Open@0 →
/// Completing@1 → Open@2 → Completing@3`, so its current attempt is its second.
const E: u64 = 3;

/// Complete fences spent: the two attempts above.
const ATTEMPTS: u32 = 2;

/// The deployment wall clock, read once per leg at seeding. The reaper judges every session
/// against the same source (`clock_source: "wall"`), so the fixture's stamps are written relative
/// to it.
// wall-clock exempt: the reaper under test reads the deployment wall clock, so its fixture's
// stamps must come from that same clock (#619).
#[allow(clippy::disallowed_methods)]
fn wall_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_millis() as u64
}

// ───────────────────────────── the store, outside the process ─────────────────────────────

/// A redb store under a temp dir the one-shot is pointed at.
struct Store {
    dir: tempfile::TempDir,
}

impl Store {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().expect("temp dir"),
        }
    }

    fn data_dir(&self) -> &Path {
        self.dir.path()
    }

    /// Run `f` over the store, opened for the call and closed before it returns, in a runtime of
    /// its own.
    fn with<T>(&self, f: impl AsyncFnOnce(&RedbMetadataStore) -> T) -> T {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let meta = RedbMetadataStore::open(self.data_dir().join("meta.redb")).expect("redb");
            f(&meta).await
        })
    }

    /// Put every record, in one batch.
    fn seed(&self, records: Vec<(Vec<u8>, Bytes)>) {
        self.with(async |meta| {
            let batch = records
                .into_iter()
                .fold(WriteBatch::new(), |batch, (key, value)| {
                    batch.put(key, value)
                });
            let outcome = meta.commit(batch).await.expect("seeded");
            assert_eq!(outcome, CommitOutcome::Committed);
        });
    }

    /// Delete `key`, blind — as GC's reclaim deletes a `reclaiming` mark once its fragment is gone.
    fn delete(&self, key: &[u8]) {
        let key = key.to_vec();
        self.with(async move |meta| {
            let outcome = meta
                .commit(WriteBatch::new().delete(key))
                .await
                .expect("deleted");
            assert_eq!(outcome, CommitOutcome::Committed);
        });
    }

    fn value(&self, key: &[u8]) -> Option<Bytes> {
        let key = key.to_vec();
        self.with(async move |meta| meta.get(&key).await.expect("get"))
    }

    fn range(&self, prefix: &[u8]) -> Vec<(Vec<u8>, Bytes)> {
        let prefix = prefix.to_vec();
        self.with(async move |meta| meta.scan(&prefix).await.expect("scan"))
    }

    /// The `mpuctl` count.
    fn counted(&self) -> u64 {
        let ledger = self.value(MPUCTL_KEY).expect("the admission ledger");
        decode_admission_record(&ledger)
            .expect("the ledger decodes")
            .count()
    }

    /// The session record of `id`, decoded, if one stands.
    fn session(&self, id: &UploadId) -> Option<SessionRecord> {
        self.value(&mpu_key(id))
            .map(|value| decode_session_record(&value).expect("the session decodes"))
    }

    /// Every record that belongs to session `id`, whose segment group's nonce is `nonce`: its
    /// `mpu:` record, its `part:`, `psum:`, `sidx:` and `slot:` ranges, its two `retire:` ranges and
    /// every epoch of its group's `seg:` range — and `mpuctl` beside them.
    fn session_records(&self, id: &UploadId, nonce: &str) -> BTreeMap<Vec<u8>, Bytes> {
        let nonce = SegmentNonce::new(nonce).expect("a nonce");
        let mut records = BTreeMap::new();
        for key in [mpu_key(id), MPUCTL_KEY.to_vec()] {
            if let Some(value) = self.value(&key) {
                records.insert(key, value);
            }
        }
        for prefix in [
            part_range(id),
            psum_range(id),
            sidx_range(id),
            slot_range(id),
            retire_session_range(RetireMode::Bytes, id),
            retire_session_range(RetireMode::Records, id),
            seg_group_prefix(&nonce),
        ] {
            records.extend(self.range(&prefix));
        }
        records
    }

    /// One one-shot over this store: its exit status and what it wrote to stderr.
    fn reap_once(&self) -> (ExitStatus, String) {
        reap_once_at(self.data_dir(), &[])
    }

    /// One-shots until `done` holds, at most [`CONVERGE_RUNS`], with `after` called on the store
    /// after every one. The store's convergence is asserted first, then that every one-shot exited
    /// successfully: a leg fails on what the store holds before it fails on a status.
    fn reap_until(&self, done: impl Fn(&Self) -> bool, mut after: impl FnMut(&Self)) {
        let mut failed = Vec::new();
        for run in 0..CONVERGE_RUNS {
            if done(self) {
                break;
            }
            let (status, stderr) = self.reap_once();
            after(self);
            if !status.success() {
                failed.push(format!("one-shot {run} exited {status}:\n{stderr}"));
            }
        }
        assert!(
            done(self),
            "the store did not converge within {CONVERGE_RUNS} one-shots\n{}",
            failed.join("\n")
        );
        assert!(failed.is_empty(), "{}", failed.join("\n"));
    }
}

/// One one-shot pointed at `data_dir`, with `extra` arguments before the one-shot's own flag: its
/// exit status and what it wrote to stderr.
fn reap_once_at(data_dir: &Path, extra: &[&str]) -> (ExitStatus, String) {
    let mut command = Command::new(WYRD);
    command
        .arg("custodian")
        .arg("--data-dir")
        .arg(data_dir)
        .args(extra)
        // Last in argv: on a parser that does not know it as valueless, the command fails at
        // parse and reaps nothing.
        .arg("--reap-abandoned-uploads");
    run_bounded(command)
}

/// Run `command` to its end, within [`ONE_SHOT_BOUND`]: its exit status and what it wrote to
/// stderr.
fn run_bounded(mut command: Command) -> (ExitStatus, String) {
    let mut child = Reaped(
        command
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn wyrd"),
    );
    // Read while the child runs: a child whose stderr fills the pipe must never block on it.
    let mut pipe = child.0.stderr.take().expect("stderr");
    let drained = std::thread::spawn(move || {
        let mut stderr = String::new();
        pipe.read_to_string(&mut stderr).map(|_| stderr)
    });
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.0.try_wait().expect("wait") {
            break status;
        }
        assert!(
            started.elapsed() < ONE_SHOT_BOUND,
            "the command must return after one pass, within {ONE_SHOT_BOUND:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    let stderr = drained
        .join()
        .expect("the stderr reader")
        .expect("stderr is utf-8");
    (status, stderr)
}

/// The child process, killed on every exit path so a hang never outlives the test.
struct Reaped(Child);

impl Drop for Reaped {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// ─────────────────────────────── the records ───────────────────────────────

/// Decode `json` as `T` and re-encode it: the canonical bytes the store's decoders require.
fn canonical<T: serde::Serialize + serde::de::DeserializeOwned>(json: &str) -> Bytes {
    let value: T = metadata::decode(json.as_bytes()).expect("a legal record");
    metadata::encode(&value)
}

fn upload(n: u8) -> UploadId {
    UploadId::new(format!("{n:02x}").repeat(16)).expect("an upload id")
}

/// `id`'s segment nonce: its hex reversed (`d1…` to `1d…`), so never spelled as the upload id.
fn nonce(id: &UploadId) -> String {
    let nonce: String = id.as_str().chars().rev().collect();
    assert_ne!(nonce, id.as_str());
    nonce
}

fn part(n: u32) -> PartNumber {
    PartNumber::new(n).expect("a part number")
}

const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };

/// One RS(2,1) chunk placed on `servers`.
fn chunk(id: ChunkId, servers: [DServerId; 3]) -> ChunkRef {
    ChunkRef {
        id,
        scheme: RS21,
        len: 4_096,
        placement: servers.to_vec(),
    }
}

/// Every fragment position of `chunk`: fragment `i` on `placement[i]`.
fn positions(chunk: &ChunkRef) -> Vec<(DServerId, FragmentId)> {
    chunk
        .placement
        .iter()
        .enumerate()
        .map(|(i, &dserver)| {
            (
                dserver,
                FragmentId {
                    chunk: chunk.id,
                    index: i as u16,
                },
            )
        })
        .collect()
}

/// The shipped budget profile, spelled from its public constants: the one the custodian under
/// test holds as its own.
fn shipped_profile_json(w_ref: u64) -> String {
    format!(
        "{{\"w_ref\":{w_ref},\"max_part_chunks\":{MAX_PART_CHUNKS},\
         \"max_parts_per_session\":{MAX_PARTS_PER_SESSION},\
         \"max_inflight_parts\":{MAX_INFLIGHT_PARTS},\"max_staged_chunks\":{MAX_STAGED_CHUNKS}}}"
    )
}

/// `mpuctl` counting `count` sessions under the profile with `W_ref = w_ref` (and every other
/// number shipped), its `max_sessions` the profile's own derivation.
fn ledger(count: u64, w_ref: u64) -> (Vec<u8>, Bytes) {
    let profile = shipped_profile_json(w_ref);
    let profile_budget: wyrd_core::multipart::Budget =
        metadata::decode(profile.as_bytes()).expect("a legal profile");
    let json = format!(
        "{{\"count\":{count},\"max_sessions\":{},\"profile\":{profile}}}",
        profile_budget.max_sessions()
    );
    (MPUCTL_KEY.to_vec(), canonical::<AdmissionRecord>(&json))
}

/// The session record of `id` (its JSON) created at `created`, stamped under `clock`, at `epoch`,
/// with `ATTEMPTS` Complete fences spent, in `state` — a JSON object.
fn session_json(id: &UploadId, created: u64, clock: &str, epoch: u64, state: &str) -> String {
    format!(
        "{{\"parent\":42,\"object\":\"bucket/object-{id}\",\"created_at_millis\":{created},\
         \"clock_source\":\"{clock}\",\"segment_nonce\":\"{}\",\"epoch\":{epoch},\
         \"attempts\":{ATTEMPTS},\"state\":{state}}}",
        nonce(id)
    )
}

/// `id`'s session at `epoch` in `state`, in the codec's canonical bytes.
fn session_bytes(id: &UploadId, created: u64, clock: &str, epoch: u64, state: &str) -> Bytes {
    canonical::<SessionRecord>(&session_json(id, created, clock, epoch, state))
}

/// A `Completing@E` session of `id`: created at `created`, fenced at `fenced`, under `clock`,
/// its segment cursor at `written`.
fn completing(
    id: &UploadId,
    created: u64,
    fenced: u64,
    clock: &str,
    written: u32,
) -> (Vec<u8>, Bytes) {
    let state = format!(
        "{{\"kind\":\"Completing\",\"fenced_at_millis\":{fenced},\"segments_written\":{written},\
         \"publish_target\":{{\"parent\":42,\"name\":\"bucket/object-{id}\",\"epoch\":{E}}}}}"
    );
    (mpu_key(id), session_bytes(id, created, clock, E, &state))
}

/// An `Open@0` session of `id` created at `created` on the wall clock — a live upload beside the
/// one under test, so a count one lower is never zero.
fn open_session(id: &UploadId, created: u64) -> (Vec<u8>, Bytes) {
    let json = format!(
        "{{\"parent\":42,\"object\":\"bucket/object-{id}\",\"created_at_millis\":{created},\
         \"clock_source\":\"wall\",\"segment_nonce\":\"{}\",\"epoch\":0,\"attempts\":0,\
         \"state\":{{\"kind\":\"Open\"}}}}",
        nonce(id)
    );
    (mpu_key(id), canonical::<SessionRecord>(&json))
}

/// `id`'s segment group at `epoch`.
fn group(id: &UploadId, epoch: u64) -> SegmentGroup {
    SegmentGroup::new(nonce(id), epoch).expect("a group")
}

/// A committed part `n` of `id` over `chunks`, committed at `at` while the session was `Open@2`:
/// its `part:` and `psum:` records.
fn committed_part(id: &UploadId, n: u32, chunks: &[ChunkRef], at: u64) -> Vec<(Vec<u8>, Bytes)> {
    let digest = format!("{n:064x}");
    let len: u64 = chunks.iter().map(|c| c.len).sum();
    let chunks_json = String::from_utf8(metadata::encode(&chunks).to_vec()).unwrap();
    let part_json = format!(
        "{{\"chunks\":{chunks_json},\"len\":{len},\"digest\":\"{digest}\",\
         \"committed_at_millis\":{at},\"session_epoch\":2}}"
    );
    let summary_json = format!(
        "{{\"chunks\":{},\"len\":{len},\"digest\":\"{digest}\",\"committed_at_millis\":{at}}}",
        chunks.len()
    );
    vec![
        (part_key(id, part(n)), canonical::<PartRecord>(&part_json)),
        (
            psum_key(id, part(n)),
            canonical::<PartSummary>(&summary_json),
        ),
    ]
}

/// The `seg:` records of `id`'s attempt at `epoch`: segment `i` over `chunks[i]`, back to back.
fn segments(id: &UploadId, epoch: u64, chunks: &[ChunkRef]) -> Vec<(Vec<u8>, Bytes)> {
    let group = group(id, epoch);
    let mut offset = 0;
    chunks
        .iter()
        .enumerate()
        .map(|(index, chunk)| {
            let record = SegmentRecord::new(vec![chunk.clone()], offset).expect("a segment");
            offset += record.byte_len();
            let key = seg_key(&group, u32::try_from(index).unwrap()).expect("a segment key");
            (key, metadata::encode(&record))
        })
        .collect()
}

/// Slot `index` of `id`, reserved for part `n` at `reserved`, leased to `lease`.
fn slot(id: &UploadId, index: u32, n: u32, reserved: u64, lease: u64) -> (Vec<u8>, Bytes) {
    let json = format!(
        "{{\"part_number\":{n},\"attempt_id\":\"{}\",\"reserved_at_millis\":{reserved},\
         \"lease_expiry_millis\":{lease}}}",
        "ab".repeat(16)
    );
    (
        slot_key(id, SlotIndex::new(index).expect("a slot index")),
        canonical::<SlotRecord>(&json),
    )
}

/// The owned staging entry of `chunk` for part `n` of `id`, leased to `lease`.
fn owned(id: &UploadId, n: u32, chunk: &ChunkRef, lease: u64) -> (Vec<u8>, Bytes) {
    let staged = StagedPlacement::new(chunk.scheme, chunk.placement.clone()).expect("staged");
    let entry = OwnedEntry::new(id.clone(), lease, staged).to_pending();
    (sidx_key(id, part(n), chunk.id), metadata::encode(&entry))
}

/// A `Completing@E` upload `id` with two committed parts over `parts`, the two `seg:` records its
/// attempt wrote over them, the residue of a crashed in-flight part over `residue` (a slot and an
/// owned entry, both lapsed long ago — no part commits outside `Open`), and one `seg:` record of a
/// **later** epoch, `E + 2`, over `later`, which neither of this attempt's exits may touch.
fn completing_upload(
    id: &UploadId,
    created: u64,
    fenced: u64,
    parts: [&ChunkRef; 2],
    residue: &ChunkRef,
    later: &ChunkRef,
) -> Vec<(Vec<u8>, Bytes)> {
    let mut records = vec![
        completing(id, created, fenced, "wall", 2),
        slot(id, 0, 3, created + MINUTE, created + 2 * MINUTE),
        owned(id, 3, residue, created + 2 * MINUTE),
    ];
    for (n, chunk) in (1..).zip(parts) {
        records.extend(committed_part(
            id,
            n,
            std::slice::from_ref(chunk),
            created + MINUTE,
        ));
    }
    records.extend(segments(id, E, &[parts[0].clone(), parts[1].clone()]));
    records.extend(segments(id, E + 2, std::slice::from_ref(later)));
    records
}

/// The reaper tally `name` a one-shot emitted: the number that follows
/// `monotonic_counter.<name>` on its line, however the log format separates the two.
fn tally(stderr: &str, name: &str) -> Option<u64> {
    let line = stderr
        .lines()
        .find_map(|line| line.split(&format!("monotonic_counter.{name}")).nth(1))?;
    let digits: String = line
        .chars()
        .skip_while(|c| !c.is_ascii_digit())
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

/// Whether both of `id`'s `retire:` ranges are empty.
fn owes_nothing(store: &Store, id: &UploadId) -> bool {
    store
        .range(&retire_session_range(RetireMode::Bytes, id))
        .is_empty()
        && store
            .range(&retire_session_range(RetireMode::Records, id))
            .is_empty()
}

/// Assert the whole teardown of `id`: every record gone, both of its `retire:` ranges empty, and
/// its attempt's `seg:<g>:<E>:` range empty.
fn assert_torn_down(store: &Store, id: &UploadId) {
    assert!(store.value(&mpu_key(id)).is_none(), "mpu:{id} deleted");
    for (name, prefix) in [
        ("part:", part_range(id)),
        ("psum:", psum_range(id)),
        ("sidx:", sidx_range(id)),
        ("slot:", slot_range(id)),
        ("retire:bytes:", retire_session_range(RetireMode::Bytes, id)),
        (
            "retire:records:",
            retire_session_range(RetireMode::Records, id),
        ),
        ("seg:<g>:<E>:", seg_range_prefix(&group(id, E))),
    ] {
        assert!(store.range(&prefix).is_empty(), "{name}{id} is empty");
    }
}

/// Assert every position of `chunk` carries a stamped `orphan:` mark (not `reclaiming`): GC's
/// evidence for the bytes a teardown let go.
fn assert_marked(store: &Store, chunk: &ChunkRef) {
    for (dserver, frag) in positions(chunk) {
        let value = store
            .value(&orphan_key(dserver, frag))
            .unwrap_or_else(|| panic!("an orphan: mark on server {dserver}, {frag:?}"));
        let mark = decode_orphan_mark(&value).expect("the mark decodes");
        assert!(!mark.is_reclaiming(), "{frag:?} is stamped, not reclaiming");
    }
}

/// The later epoch's `seg:` records of `id`, which no exit of the attempt at `E` may touch.
fn later_segments(store: &Store, id: &UploadId) -> Vec<(Vec<u8>, Bytes)> {
    store.range(&seg_range_prefix(&group(id, E + 2)))
}

// ─────────────────────────────── D — the exits ───────────────────────────────

/// **D, rollback.** A local-clock `Completing@E` session fenced an hour ago — past `W_completing`,
/// fifteen minutes from the fence — and created two days ago, inside `W_session`. Its completer is
/// gone. One one-shot rolls it back to exactly `Open@E+1`: the fence stamps dropped, the attempts
/// as the fence left them. The obligation the rollback installed in the same commit,
/// `retire:records:{seg:<g>:<E>}`, then drains that attempt's `seg:` records and goes; nothing
/// else of the session moves — its parts, residue and admission slot stay with the reopened
/// upload — and the later epoch's segment is untouched.
#[test]
fn stale_completing_session_rolls_back_to_open_and_its_attempts_segments_drain() {
    let store = Store::new();
    let now = wall_now();
    let id = upload(0xd1);
    let parts = [&chunk(0xd1_0001, [1, 2, 3]), &chunk(0xd1_0002, [4, 5, 6])];
    let (residue, later) = (chunk(0xd1_0003, [1, 2, 3]), chunk(0xd1_0004, [4, 5, 6]));
    let mut records = vec![ledger(1, W_REF)];
    records.extend(completing_upload(
        &id,
        now - 2 * DAY,
        now - HOUR,
        parts,
        &residue,
        &later,
    ));
    store.seed(records);
    let seeded_later = later_segments(&store, &id);
    assert_eq!(seeded_later.len(), 1);
    let kept: Vec<Vec<u8>> = [
        part_range(&id),
        psum_range(&id),
        sidx_range(&id),
        slot_range(&id),
    ]
    .iter()
    .flat_map(|prefix| store.range(prefix))
    .map(|(key, _)| key)
    .collect();
    assert_eq!(
        kept.len(),
        6,
        "two parts, two summaries, a slot and an entry seeded"
    );

    let (status, stderr) = store.reap_once();

    let reopened = session_bytes(&id, now - 2 * DAY, "wall", E + 1, "{\"kind\":\"Open\"}");
    assert_eq!(
        store.value(&mpu_key(&id)),
        Some(reopened.clone()),
        "rolled back to exactly Open@E+1, attempts kept:\n{stderr}"
    );
    assert!(
        status.success(),
        "the one-shot succeeds: {status}\n{stderr}"
    );
    assert_eq!(
        tally(&stderr, "reaper_sessions_rolled_back"),
        Some(1),
        "the pass counts its rollback:\n{stderr}"
    );
    store.reap_until(
        |store| {
            store.range(&seg_range_prefix(&group(&id, E))).is_empty() && owes_nothing(store, &id)
        },
        |_| {},
    );

    assert_eq!(
        store.value(&mpu_key(&id)),
        Some(reopened),
        "the reopened session stays Open@E+1"
    );
    assert_eq!(
        later_segments(&store, &id),
        seeded_later,
        "a later epoch untouched"
    );
    for key in &kept {
        assert!(
            store.value(key).is_some(),
            "{} stays with the reopened upload",
            String::from_utf8_lossy(key)
        );
    }
    assert_eq!(
        store.counted(),
        1,
        "the reopened upload keeps its admission slot"
    );
}

/// **D, over-age with a stale fence.** A `Completing@E` session created forty days ago — past
/// `W_session` — whose fence is an hour old. Residency is judged first (`0016:1919-1927`): one
/// one-shot takes it to exactly `Aborting@E+1` — never `Open@E+1` first, which would leave it at
/// `Aborting@E+2` a pass later — and the teardown then drains it: every record gone, the
/// attempt's `seg:` range empty, every byte it let go marked for GC, the admission slot
/// released, the later epoch's segment untouched.
#[test]
fn over_age_completing_session_goes_straight_to_aborting_and_is_torn_down() {
    over_age_completing_session_is_torn_down(0xd2, HOUR);
}

/// **D, over-age with a recent fence.** The same, but the session began its Complete a minute
/// ago, just before its residency deadline: its fence is still inside `W_completing`. It is not
/// kept for its recent fence: residency is judged before fence age (`0016:2191-2198`).
#[test]
fn over_age_completing_session_with_a_recent_fence_goes_straight_to_aborting() {
    over_age_completing_session_is_torn_down(0xd3, MINUTE);
}

/// The two over-age legs: a `Completing@E` session created forty days ago, fenced `fence_age`
/// ago.
fn over_age_completing_session_is_torn_down(n: u8, fence_age: u64) {
    let store = Store::new();
    let now = wall_now();
    let id = upload(n);
    let base = ChunkId::from(n) << 16;
    let parts = [&chunk(base + 1, [1, 2, 3]), &chunk(base + 2, [4, 5, 6])];
    let (residue, later) = (chunk(base + 3, [1, 2, 3]), chunk(base + 4, [4, 5, 6]));
    let mut records = vec![ledger(1, W_REF)];
    let created = now - 40 * DAY;
    records.extend(completing_upload(
        &id,
        created,
        now - fence_age,
        parts,
        &residue,
        &later,
    ));
    store.seed(records);
    let seeded_later = later_segments(&store, &id);

    let (status, stderr) = store.reap_once();

    let aborting = session_bytes(&id, created, "wall", E + 1, "{\"kind\":\"Aborting\"}");
    assert_eq!(
        store.value(&mpu_key(&id)),
        Some(aborting),
        "straight to Aborting@E+1, one epoch bump, never rolled back first:\n{stderr}"
    );
    assert!(
        status.success(),
        "the one-shot succeeds: {status}\n{stderr}"
    );
    assert_eq!(
        tally(&stderr, "reaper_sessions_rolled_back"),
        Some(0),
        "no rollback:\n{stderr}"
    );
    assert_eq!(
        tally(&stderr, "reaper_sessions_fenced_ceiling"),
        Some(1),
        "the residency ceiling fenced it:\n{stderr}"
    );
    store.reap_until(|store| store.session(&id).is_none(), |_| {});

    assert_torn_down(&store, &id);
    assert_eq!(store.counted(), 0, "the admission slot is released");
    assert_eq!(
        later_segments(&store, &id),
        seeded_later,
        "a later epoch untouched"
    );
    for chunk in [parts[0], parts[1], &residue] {
        assert_marked(&store, chunk);
    }
}

/// **D, kept.** A `Completing@E` session created two days ago whose fence is a minute old: inside
/// both windows, its completer may still be running. Two one-shots leave every record of it as
/// seeded, and the pass counts it judged and kept.
#[test]
fn completing_session_inside_both_windows_is_kept_as_seeded() {
    let store = Store::new();
    let now = wall_now();
    let id = upload(0xd4);
    let parts = [&chunk(0xd4_0001, [1, 2, 3]), &chunk(0xd4_0002, [4, 5, 6])];
    let (residue, later) = (chunk(0xd4_0003, [1, 2, 3]), chunk(0xd4_0004, [4, 5, 6]));
    let mut records = vec![ledger(1, W_REF)];
    records.extend(completing_upload(
        &id,
        now - 2 * DAY,
        now - MINUTE,
        parts,
        &residue,
        &later,
    ));
    store.seed(records);
    let before = store.session_records(&id, &nonce(&id));

    for run in 0..2 {
        let (status, stderr) = store.reap_once();
        assert!(status.success(), "one-shot {run}: {status}\n{stderr}");
        assert_eq!(
            tally(&stderr, "reaper_sessions_kept"),
            Some(1),
            "one-shot {run} judged the session and kept it:\n{stderr}"
        );
        assert_eq!(
            store.session_records(&id, &nonce(&id)),
            before,
            "one-shot {run} left every record of the session as seeded"
        );
    }
}

// ─────────────────────────────── E — the clock guard ───────────────────────────────

/// **E — a foreign-clocked `Completing` session is held and named, never judged.** Two sessions
/// stamped under a clock the reaper does not read: one whose fence is a day old (far past
/// `W_completing` as the reaper's clock reads it) and one forty days old (past `W_session`). Each
/// keeps its state, epoch, `seg:` range and empty `retire:` ranges through two one-shots, and every
/// one-shot names each on one line — `reaper-session-held`, the `foreign-clock` reason and the
/// session's `mpu:` key together, as a foreign `Open` session's hold reads — and exits non-zero:
/// only an operator abort can end it.
#[test]
fn foreign_clocked_completing_sessions_are_held_and_named_never_judged() {
    let store = Store::new();
    let now = wall_now();
    let (stale, over_age) = (upload(0xe4), upload(0xe5));
    let mut records = vec![
        ledger(2, W_REF),
        completing(&stale, now - 2 * DAY, now - DAY, "logical", 2),
        completing(&over_age, now - 40 * DAY, now - DAY, "logical", 2),
    ];
    for (id, base, created) in [
        (&stale, 0xe4_0000, now - 2 * DAY),
        (&over_age, 0xe5_0000, now - 40 * DAY),
    ] {
        let chunks = [chunk(base + 1, [1, 2, 3]), chunk(base + 2, [4, 5, 6])];
        for (n, chunk) in (1..).zip(&chunks) {
            records.extend(committed_part(
                id,
                n,
                std::slice::from_ref(chunk),
                created + MINUTE,
            ));
        }
        records.extend(segments(id, E, &chunks));
    }
    store.seed(records);
    let before: Vec<BTreeMap<Vec<u8>, Bytes>> = [&stale, &over_age]
        .iter()
        .map(|id| store.session_records(id, &nonce(id)))
        .collect();

    for run in 0..2 {
        let (status, stderr) = store.reap_once();

        for (id, before) in [&stale, &over_age].iter().zip(&before) {
            assert_eq!(
                &store.session_records(id, &nonce(id)),
                before,
                "one-shot {run}: {id} kept its state, epoch, seg: range and retire: ranges"
            );
            let key = format!("mpu:{id}");
            assert!(
                stderr
                    .lines()
                    .any(|line| line.contains("reaper-session-held")
                        && line.contains("foreign-clock")
                        && line.contains(&key)),
                "one-shot {run} names {key} held for its clock on one line:\n{stderr}"
            );
        }
        assert!(
            !status.success(),
            "one-shot {run} exits non-zero while a foreign-clocked Completing session waits for an \
             operator: {status}\n{stderr}"
        );
    }
}

// ─────────────────────────────── H — the profile guard ───────────────────────────────

/// **H — a profile mismatch stops the `Completing` arms before they act.** The ledger stores a
/// profile with twice the shipped `W_ref`. A `Completing` session past `W_completing` and one past
/// `W_session` sit beside it. The one-shot refuses before acting and exits non-zero, and neither
/// session's records, nor the ledger, change: no rollback, no fence.
#[test]
fn profile_mismatch_rolls_back_and_fences_no_completing_session() {
    let store = Store::new();
    let now = wall_now();
    let (stale, over_age) = (upload(0x76), upload(0x78));
    let mut records = vec![
        ledger(2, 2 * W_REF),
        completing(&stale, now - 2 * DAY, now - HOUR, "wall", 2),
        completing(&over_age, now - 40 * DAY, now - HOUR, "wall", 2),
    ];
    for (id, base, created) in [
        (&stale, 0x76_0000, now - 2 * DAY),
        (&over_age, 0x78_0000, now - 40 * DAY),
    ] {
        let chunks = [chunk(base + 1, [1, 2, 3]), chunk(base + 2, [4, 5, 6])];
        for (n, chunk) in (1..).zip(&chunks) {
            records.extend(committed_part(
                id,
                n,
                std::slice::from_ref(chunk),
                created + MINUTE,
            ));
        }
        records.extend(segments(id, E, &chunks));
    }
    store.seed(records);
    let before: Vec<BTreeMap<Vec<u8>, Bytes>> = [&stale, &over_age]
        .iter()
        .map(|id| store.session_records(id, &nonce(id)))
        .collect();

    let (status, stderr) = store.reap_once();

    assert!(
        stderr.contains("reaper-profile-mismatch") && stderr.contains("refused before acting"),
        "the operator signal names the mismatch, before acting:\n{stderr}"
    );
    assert!(!status.success(), "a refused pass exits non-zero: {status}");
    for (id, before) in [&stale, &over_age].iter().zip(&before) {
        assert_eq!(
            &store.session_records(id, &nonce(id)),
            before,
            "{id} was neither rolled back nor fenced"
        );
    }
    assert_eq!(store.counted(), 2);
}

// ─────────────────────────────── F — teardown over the reaper's path ───────────────────────────

/// Assert the admission count read after a one-shot: the seeded `seeded` while `id`'s session
/// stands, exactly one lower once it is gone — never lower, so the terminal delete released the
/// slot exactly once.
fn assert_counted_once(store: &Store, id: &UploadId, seeded: u64, context: &str) {
    let expected = if store.session(id).is_some() {
        seeded
    } else {
        seeded - 1
    };
    assert_eq!(store.counted(), expected, "{context}: the admission count");
}

/// **F, idempotence.** An over-age `Completing@E` upload beside a live `Open` one, two admitted.
/// The first one-shot fences it to `Aborting@E+1` with its obligations, and its drain leaves the
/// teardown partly done: the session stands, since its terminal delete comes no earlier than the
/// next one-shot. One-shots then run, on the drain's own schedule, until the session is gone — at
/// most [`CONVERGE_RUNS`] — and the terminal delete is never a same-pass one: the one-shot that
/// deletes the session began with its obligations already drained. One more one-shot changes none
/// of the session's records. The count, read after every one-shot, is two while the session
/// stands and one once it is gone — never lower.
#[test]
fn teardown_of_a_fenced_completing_session_is_idempotent_and_releases_its_slot_once() {
    let store = Store::new();
    let now = wall_now();
    let (id, live) = (upload(0xf1), upload(0xf2));
    let parts = [&chunk(0xf1_0001, [1, 2, 3]), &chunk(0xf1_0002, [4, 5, 6])];
    let (residue, later) = (chunk(0xf1_0003, [1, 2, 3]), chunk(0xf1_0004, [4, 5, 6]));
    let created = now - 40 * DAY;
    let mut records = vec![ledger(2, W_REF), open_session(&live, now - HOUR)];
    records.extend(completing_upload(
        &id,
        created,
        now - HOUR,
        parts,
        &residue,
        &later,
    ));
    store.seed(records);

    let (status, stderr) = store.reap_once();
    assert!(status.success(), "the fencing one-shot: {status}\n{stderr}");
    let aborting = session_bytes(&id, created, "wall", E + 1, "{\"kind\":\"Aborting\"}");
    assert_eq!(
        store.value(&mpu_key(&id)),
        Some(aborting),
        "fenced by the reaper, its teardown not finished in the same pass:\n{stderr}"
    );
    assert_counted_once(&store, &id, 2, "after the fencing one-shot");

    let mut run = 0;
    let mut owed_before = owes_nothing(&store, &id);
    store.reap_until(
        |store| store.session(&id).is_none(),
        |store| {
            run += 1;
            assert_counted_once(store, &id, 2, &format!("after one-shot {run}"));
            if store.session(&id).is_none() {
                assert!(
                    owed_before,
                    "one-shot {run} deleted the session in the pass that drained its last \
                     obligation: the session leg runs before the ledger walk"
                );
            }
            owed_before = owes_nothing(store, &id);
        },
    );
    assert_torn_down(&store, &id);
    let after = store.session_records(&id, &nonce(&id));

    let (status, stderr) = store.reap_once();

    assert!(status.success(), "one more one-shot: {status}\n{stderr}");
    assert_eq!(
        store.session_records(&id, &nonce(&id)),
        after,
        "one more one-shot changed none of the session's records"
    );
    assert_eq!(store.counted(), 1, "released exactly once");
    assert!(
        store.session(&live).is_some(),
        "the live upload is untouched"
    );
}

/// The `{chunks}` obligation a part re-upload's compensation installs for upload `id`, over
/// `chunks` — its key and its token's event. Its positions are named by no record the drain keeps,
/// so a `reclaiming` mark over one is a wait on GC, never a hold (`retirement/marks.rs`, arm (0)).
fn chunks_obligation(id: &UploadId, chunks: &[ChunkRef]) -> (Vec<u8>, Bytes, String) {
    let attempt = AttemptId::new("a7".repeat(16)).expect("an attempt id");
    let token = RetireToken::Session {
        upload_id: id.clone(),
        epoch: 2,
        part: Some((part(1), attempt)),
    };
    let key = retire_key(RetireMode::Bytes, &token);
    let json = format!(
        "{{\"chunks\":{}}}",
        String::from_utf8(metadata::encode(&chunks).to_vec()).unwrap()
    );
    decode_retire_obligation(&key, json.as_bytes()).expect("a valid obligation");
    (key, Bytes::from(json), token.to_string())
}

/// **F, waiting for GC.** An over-age `Completing@E` upload beside a live `Open` one, two admitted.
/// Beside its attempt it owes a `{chunks}` obligation (a re-uploaded part's losing write), whose
/// first position carries a `reclaiming` mark of another event: GC has decided to reclaim that
/// fragment and not yet deleted the key. The first one-shot fences the upload to `Aborting@E+1`.
///
/// 1. The next one-shot leaves the session record, the count, the mark (byte for byte) and the
///    obligation unchanged: the drain waits on GC, and the teardown with it.
/// 2. With the key deleted, as GC's blind delete would, the next one-shot writes a fresh mark at
///    that position in the obligation's own event — the drain's progress.
/// 3. Further one-shots, at most [`CONVERGE_RUNS`], drain the obligation and then delete the
///    session. The count is two until the terminal delete and one after it, never lower.
#[test]
fn teardown_of_a_fenced_completing_session_waits_for_gc_then_converges() {
    let store = Store::new();
    let now = wall_now();
    let (id, live) = (upload(0xf3), upload(0xf4));
    let parts = [&chunk(0xf3_0001, [1, 2, 3]), &chunk(0xf3_0002, [4, 5, 6])];
    let (residue, later) = (chunk(0xf3_0003, [1, 2, 3]), chunk(0xf3_0004, [4, 5, 6]));
    let lost = chunk(0xf3_0005, [7, 8, 9]);
    let (owed_key, owed, event) = chunks_obligation(&id, std::slice::from_ref(&lost));
    let (dserver, frag) = positions(&lost)[0];
    let held = orphan_key(dserver, frag);
    let reclaiming = OrphanMark::structured(now - DAY, "g:77:1")
        .expect("a mark")
        .into_reclaiming();
    let reclaiming = encode_orphan_mark(&reclaiming);
    let created = now - 40 * DAY;
    let mut records = vec![
        ledger(2, W_REF),
        open_session(&live, now - HOUR),
        (owed_key.clone(), owed.clone()),
        (held.clone(), reclaiming.clone()),
    ];
    records.extend(completing_upload(
        &id,
        created,
        now - HOUR,
        parts,
        &residue,
        &later,
    ));
    store.seed(records);

    let (status, stderr) = store.reap_once();
    let aborting = session_bytes(&id, created, "wall", E + 1, "{\"kind\":\"Aborting\"}");
    assert_eq!(
        store.value(&mpu_key(&id)),
        Some(aborting.clone()),
        "fenced by the reaper:\n{stderr}"
    );
    assert!(status.success(), "the fencing one-shot: {status}\n{stderr}");
    assert_counted_once(&store, &id, 2, "after the fencing one-shot");

    // 1. Waiting on GC: nothing of the wait moves.
    let (status, stderr) = store.reap_once();
    assert!(
        status.success(),
        "a wait on GC is no failure: {status}\n{stderr}"
    );
    assert_eq!(
        store.value(&mpu_key(&id)),
        Some(aborting),
        "the session record"
    );
    assert_eq!(store.counted(), 2, "the count");
    assert_eq!(
        store.value(&held),
        Some(reclaiming),
        "the reclaiming mark, byte for byte"
    );
    assert_eq!(store.value(&owed_key), Some(owed), "the obligation");

    // 2. GC's blind delete, then the drain's progress: a fresh mark in the obligation's own event.
    store.delete(&held);
    let (status, stderr) = store.reap_once();
    assert!(status.success(), "the resumed drain: {status}\n{stderr}");
    let fresh = store.value(&held).expect("the position is marked afresh");
    let fresh = decode_orphan_mark(&fresh).expect("the mark decodes");
    assert!(!fresh.is_reclaiming(), "a stamped mark, not reclaiming");
    assert_eq!(
        fresh.event(),
        Some(event.as_str()),
        "in the obligation's own event"
    );
    assert_counted_once(&store, &id, 2, "after the resumed drain");

    // 3. Convergence on the drain's own schedule.
    let mut run = 0;
    store.reap_until(
        |store| store.session(&id).is_none(),
        |store| {
            run += 1;
            assert_counted_once(store, &id, 2, &format!("after converging one-shot {run}"));
        },
    );
    assert!(store.value(&owed_key).is_none(), "the obligation drained");
    assert_torn_down(&store, &id);
    assert_eq!(store.counted(), 1, "released exactly once");
    assert_marked(&store, &lost);
    assert!(
        store.session(&live).is_some(),
        "the live upload is untouched"
    );
}
