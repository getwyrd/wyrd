//! A `Completed` multipart session's **exit**: its tombstone window `W_tombstone`, judged by the
//! multipart reaper per session on its own clock (proposal 0016's terminal predicate
//! `0016:2206-2217`, the tombstone rules `:899-910` and `:965-969`, the foreign-clock rule
//! `:2277`).
//!
//! A `Completed` session's record is the tombstone an identical retry of its Complete is
//! answered from, and it holds one admission slot. It stays for one retry window after its
//! publication stamp, and then — once nothing is owed for it — the custodian's terminal delete
//! ends it and releases the slot. A session stamped under a clock the reaper does not read has
//! no window that clock can judge: it stays, held and named, until an operator expires it,
//! while its residue and obligations still drain.
//!
//! * **G** — the operator one-shot, `wyrd custodian --data-dir <dir> --reap-abandoned-uploads`,
//!   over a real redb store: a local-clock `Completed` session past the window with nothing
//!   owed is deleted and `mpuctl` drops by exactly one; one inside the window keeps its record,
//!   which still answers the identical retry `AlreadyCompleted`; one past the window with
//!   `sidx:` residue has every residue position marked and every entry deleted before its record
//!   goes.
//! * **E** — a foreign-clocked `Completed` session far past the window keeps its record byte
//!   for byte and its admission slot, and every one-shot names it held on one line. Its owned
//!   `sidx:` entries and its `retire:` obligation still drain.
//! * **L** — the deployed run loop, in process: a `Completed` session past the window with
//!   nothing owed is deleted and its slot released.
//!
//! Every leg asserts what the store durably holds. The one-shot legs seed raw records, drop the
//! store (redb holds an exclusive lock), run the built binary as a subprocess with a bound,
//! reopen the store and read it. The command is an argv string and the records are raw JSON, so
//! this file names no symbol the tombstone window adds and compiles the same on a tree without
//! it. The helpers are copied from `multipart_reaper.rs`, `multipart_operator_expire.rs` and
//! `custodian_gc.rs`, not shared.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use wyrd_coordination_mem::MemCoordination;
use wyrd_core::metadata::{self, decode_orphan_mark, orphan_key, ChunkRef, EcScheme};
use wyrd_core::multipart::{
    complete_answer, decode_admission_record, decode_retire_obligation, decode_session_record,
    mpu_key, part_key, psum_key, retire_key, retire_session_range, sidx_key, sidx_range,
    AdmissionRecord, CompleteAnswer, OwnedEntry, PartNumber, PartRecord, PartSummary, RetireMode,
    RetireToken, SessionRecord, SessionState, StagedPlacement, UploadId, MAX_INFLIGHT_PARTS,
    MAX_PARTS_PER_SESSION, MAX_PART_CHUNKS, MAX_STAGED_CHUNKS, MPUCTL_KEY, W_REF,
};
use wyrd_custodian::{Custodian, ExpiredPendingPolicy, FencedZone};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::custodian::{ConfiguredDServer, CustodianService};
use wyrd_telemetry::{DurabilityTelemetry, ExporterConfig};
use wyrd_traits::{
    ChunkId, ChunkStore, CommitOutcome, DServerId, FragmentId, Health, MetadataStore, Result,
    WriteBatch,
};

const WYRD: &str = env!("CARGO_BIN_EXE_wyrd");

/// The longest one one-shot may take. It runs one pass over a handful of records; two minutes
/// is generous on a loaded CI host, and a hang past it fails the leg rather than the suite.
const ONE_SHOT_BOUND: Duration = Duration::from_secs(120);

/// How many one-shots a leg allows the store to converge in. The residue's marks land in the
/// first; the terminal delete waits for the `sidx:` range and the `retire:` obligations to
/// drain, so it lands in the first, second or third. Six leaves room without hiding a pass that
/// never converges.
const CONVERGE_RUNS: usize = 6;

const HOUR: u64 = 60 * 60 * 1_000;

/// How far past its stamp a session is "past the window" here: an hour, thirty times the
/// two-minute window, so the leg holds for any window up to it.
const PAST: u64 = HOUR;

/// The clock the foreign sessions are stamped under: one the reaper does not read.
const FOREIGN_CLOCK: &str = "logical";

/// The deployment wall clock, read once per one-shot leg at seeding. The one-shot's reaper
/// judges every session against the same source (`clock_source: "wall"`), so the fixture's
/// stamps are written relative to it.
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

    /// One one-shot over this store: its exit status and what it wrote to stderr.
    fn reap_once(&self) -> (ExitStatus, String) {
        let mut command = Command::new(WYRD);
        command
            .arg("custodian")
            .arg("--data-dir")
            .arg(self.data_dir())
            // Last in argv: on a parser that does not know it as valueless, the command fails at
            // parse and reaps nothing.
            .arg("--reap-abandoned-uploads");
        run_bounded(command)
    }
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

/// `mpuctl` counting `count` sessions under the shipped profile, spelled from its public
/// constants: the profile the custodian under test holds as its own.
fn ledger(count: u64) -> (Vec<u8>, Bytes) {
    let profile = format!(
        "{{\"w_ref\":{W_REF},\"max_part_chunks\":{MAX_PART_CHUNKS},\
         \"max_parts_per_session\":{MAX_PARTS_PER_SESSION},\
         \"max_inflight_parts\":{MAX_INFLIGHT_PARTS},\"max_staged_chunks\":{MAX_STAGED_CHUNKS}}}"
    );
    let budget: wyrd_core::multipart::Budget =
        metadata::decode(profile.as_bytes()).expect("a legal profile");
    let json = format!(
        "{{\"count\":{count},\"max_sessions\":{},\"profile\":{profile}}}",
        budget.max_sessions()
    );
    (MPUCTL_KEY.to_vec(), canonical::<AdmissionRecord>(&json))
}

/// The fingerprint every fixture Complete recorded, as its hex spells it.
fn fingerprint_hex() -> String {
    "cd".repeat(32)
}

/// The `Completed@4` session record of `id` under `clock`, its publication stamped `stamp`,
/// created an hour before it, in the codec's own spelling — checked by a decode.
fn completed(id: &UploadId, clock: &str, stamp: u64) -> (Vec<u8>, Bytes) {
    let json = format!(
        "{{\"parent\":42,\"object\":\"o\",\"created_at_millis\":{},\"clock_source\":\"{clock}\",\
         \"segment_nonce\":\"{}\",\"epoch\":4,\"attempts\":1,\"state\":{{\"kind\":\"Completed\",\
         \"completion\":{{\"inode\":7,\"version\":1,\"etag\":\"{}-1\",\
         \"completed_at_millis\":{stamp},\"complete_fingerprint\":\"{}\"}}}}}}",
        stamp.saturating_sub(HOUR),
        id.as_str().chars().rev().collect::<String>(),
        "ab".repeat(32),
        fingerprint_hex()
    );
    let value = canonical::<SessionRecord>(&json);
    assert_eq!(
        value.as_ref(),
        json.as_bytes(),
        "fixture: the codec's own spelling"
    );
    (mpu_key(id), value)
}

/// The owned staging entry of `chunk` for part `n` of `id`, its lease lapsed at `lease`: a
/// crashed in-flight part's residue.
fn owned(id: &UploadId, n: u32, chunk: &ChunkRef, lease: u64) -> (Vec<u8>, Bytes) {
    let staged = StagedPlacement::new(chunk.scheme, chunk.placement.clone()).expect("staged");
    let entry = OwnedEntry::new(id.clone(), lease, staged).to_pending();
    (sidx_key(id, part(n), chunk.id), metadata::encode(&entry))
}

/// A committed part `n` of `id` over `chunks`, committed at `at` under the session at `epoch`:
/// its `part:` and `psum:` records.
fn committed_part(
    id: &UploadId,
    n: u32,
    chunks: &[ChunkRef],
    at: u64,
    epoch: u64,
) -> Vec<(Vec<u8>, Bytes)> {
    let digest = format!("{n:064x}");
    let len: u64 = chunks.iter().map(|c| c.len).sum();
    let chunks_json = String::from_utf8(metadata::encode(&chunks).to_vec()).unwrap();
    let part_json = format!(
        "{{\"chunks\":{chunks_json},\"len\":{len},\"digest\":\"{digest}\",\
         \"committed_at_millis\":{at},\"session_epoch\":{epoch}}}"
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

/// `id`'s obligation in `mode` under the session token at `epoch`, owing part `n`: what a root
/// flip at `epoch` installs for a part it left unnamed (`Bytes`).
fn part_obligation(mode: RetireMode, id: &UploadId, epoch: u64, n: u32) -> (Vec<u8>, Bytes) {
    let token = RetireToken::Session {
        upload_id: id.clone(),
        epoch,
        part: None,
    };
    let key = retire_key(mode, &token);
    let value = Bytes::from(format!("{{\"parts\":[[{n},{n}]]}}"));
    decode_retire_obligation(&key, &value).expect("fixture: the obligation decodes at its key");
    (key, value)
}

/// Whether any `retire:` obligation of `id`'s session, of either mode, is left.
fn obligation_left(store: &Store, id: &UploadId) -> bool {
    [RetireMode::Bytes, RetireMode::Records]
        .iter()
        .any(|mode| !store.range(&retire_session_range(*mode, id)).is_empty())
}

/// Whether an `orphan:` mark stands at every position of `chunks`, each stamped (not
/// `reclaiming`).
fn all_marked(store: &Store, chunks: &[&ChunkRef]) -> bool {
    chunks
        .iter()
        .flat_map(|chunk| positions(chunk))
        .all(|(dserver, frag)| {
            store
                .value(&orphan_key(dserver, frag))
                .is_some_and(|value| {
                    !decode_orphan_mark(&value)
                        .expect("the mark decodes")
                        .is_reclaiming()
                })
        })
}

/// How many lines of `stderr` name `id`'s session held for its foreign clock: each carries the
/// hold's action, its reason and the session's key together.
fn foreign_holds(stderr: &str, id: &UploadId) -> usize {
    let key = format!("mpu:{id}");
    stderr
        .lines()
        .filter(|line| {
            line.contains("reaper-session-held")
                && line.contains("foreign-clock")
                && line.contains(&key)
        })
        .count()
}

/// What `CompleteMultipartUpload` answers the identical retry of `id`'s Complete — the request
/// carrying the fingerprint its record holds — from the record the store durably holds.
fn retry_answer(store: &Store, id: &UploadId) -> CompleteAnswer {
    let value = store.value(&mpu_key(id)).expect("the tombstone");
    let record = decode_session_record(&value).expect("the tombstone decodes");
    let SessionState::Completed { completion, .. } = record.state() else {
        panic!("a Completed session, found {:?}", record.state());
    };
    assert_eq!(
        completion.complete_fingerprint,
        wyrd_core::multipart::Digest::from_hex(&fingerprint_hex()).expect("a digest"),
        "fixture: the recorded fingerprint is the one seeded"
    );
    complete_answer(Some(record.state()), Some(&completion.complete_fingerprint))
}

// ─────────────────────────────── G: the one-shot ───────────────────────────────

/// **G — a local tombstone past its window, owing nothing, is deleted, and its slot released.**
/// Two `Completed` sessions under the reaper's own clock, `mpuctl` counting both: X stamped an
/// hour ago, with no obligation and an empty `sidx:` range, and Y stamped at seeding, inside the
/// window. One-shots until X is gone, at most [`CONVERGE_RUNS`]: X's record is deleted, the count
/// drops by exactly one, and Y is byte for byte as seeded. RED with `Tombstone::Retain` as the
/// one-shot's input: X stays, the count stays two.
#[test]
fn g_a_local_tombstone_past_its_window_is_deleted_and_its_slot_released() {
    let store = Store::new();
    let now = wall_now();
    let (x, y) = (upload(0xa1), upload(0xa2));
    let y_seeded = completed(&y, "wall", now);
    store.seed(vec![
        ledger(2),
        completed(&x, "wall", now - PAST),
        y_seeded.clone(),
    ]);
    assert!(store.range(&sidx_range(&x)).is_empty());
    assert!(!obligation_left(&store, &x));

    let mut runs = Vec::new();
    for _ in 0..CONVERGE_RUNS {
        if store.value(&mpu_key(&x)).is_none() {
            break;
        }
        runs.push(store.reap_once());
    }

    let log = || {
        runs.iter()
            .map(|(status, stderr)| format!("{status}:\n{stderr}"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(
        store.value(&mpu_key(&x)),
        None,
        "mpu:{x}, stamped {PAST} ms ago, is deleted within {CONVERGE_RUNS} one-shots\n{}",
        log()
    );
    assert_eq!(store.counted(), 1, "mpuctl drops by exactly one\n{}", log());
    assert_eq!(
        store.value(&y_seeded.0),
        Some(y_seeded.1),
        "Y, inside its window ({} ms after its stamp), is byte for byte as seeded",
        wall_now().saturating_sub(now)
    );
}

/// **G — a local tombstone inside its window keeps its record, and answers the retry.** A
/// `Completed` session under the reaper's own clock, stamped at seeding, owing nothing, `mpuctl`
/// counting it. After [`CONVERGE_RUNS`] one-shots, every one exiting 0, its record is byte for
/// byte as seeded, the count is unchanged, and the identical retry — the fingerprint the record
/// holds — is answered `AlreadyCompleted` from it.
#[test]
fn g_a_local_tombstone_inside_its_window_keeps_its_record_and_answers_the_retry() {
    let store = Store::new();
    let now = wall_now();
    let id = upload(0xb1);
    let seeded = completed(&id, "wall", now);
    store.seed(vec![ledger(1), seeded.clone()]);

    for run in 0..CONVERGE_RUNS {
        let (status, stderr) = store.reap_once();
        assert!(
            status.success(),
            "one-shot {run} exits 0 over a tombstone inside its window:\n{stderr}"
        );
    }

    let elapsed = wall_now().saturating_sub(now);
    assert_eq!(
        store.value(&seeded.0),
        Some(seeded.1),
        "the record is byte for byte as seeded, {elapsed} ms after its stamp"
    );
    assert_eq!(store.counted(), 1, "its admission slot is still counted");
    assert!(
        matches!(
            retry_answer(&store, &id),
            CompleteAnswer::AlreadyCompleted(_)
        ),
        "the identical retry is answered from the tombstone, {elapsed} ms after its stamp"
    );
}

/// **G — a tombstone past its window with `sidx:` residue: the residue first, then the record.**
/// A `Completed` session under the reaper's own clock, stamped an hour ago, owning two staging
/// entries a crashed in-flight part left, and a bystander inside its window; `mpuctl` counts
/// both. One-shots until the record is gone, at most [`CONVERGE_RUNS`]. After every one-shot, if
/// the record is gone, its `sidx:` range is empty and every position of both residue chunks
/// carries a stamped `orphan:` mark — the record never leaves before its residue is walked. At
/// the end: record deleted, residue marked and gone, the count exactly one lower, the bystander
/// byte for byte as seeded.
#[test]
fn g_residue_is_walked_before_a_tombstone_past_its_window_is_deleted() {
    let store = Store::new();
    let now = wall_now();
    let (id, bystander) = (upload(0xc1), upload(0xc2));
    let residue = [chunk(0xc1_0001, [1, 2, 3]), chunk(0xc1_0002, [4, 5, 6])];
    let bystander_seeded = completed(&bystander, "wall", now);
    store.seed(vec![
        ledger(2),
        completed(&id, "wall", now - PAST),
        owned(&id, 2, &residue[0], now - PAST),
        owned(&id, 3, &residue[1], now - PAST),
        bystander_seeded.clone(),
    ]);
    let residue_refs: Vec<&ChunkRef> = residue.iter().collect();
    assert_eq!(store.range(&sidx_range(&id)).len(), 2);
    assert!(!all_marked(&store, &residue_refs));

    let mut deleted_at = None;
    for run in 0..CONVERGE_RUNS {
        let (status, stderr) = store.reap_once();
        if store.value(&mpu_key(&id)).is_some() {
            continue;
        }
        assert!(
            store.range(&sidx_range(&id)).is_empty(),
            "one-shot {run} deleted the record with `sidx:` residue left ({status}):\n{stderr}"
        );
        assert!(
            all_marked(&store, &residue_refs),
            "one-shot {run} deleted the record before every residue position was marked \
             ({status}):\n{stderr}"
        );
        deleted_at = Some(run);
        break;
    }

    assert!(
        deleted_at.is_some(),
        "mpu:{id}, stamped {PAST} ms ago, is deleted within {CONVERGE_RUNS} one-shots of its \
         residue draining"
    );
    assert!(
        store.range(&sidx_range(&id)).is_empty(),
        "the residue is gone"
    );
    assert!(
        all_marked(&store, &residue_refs),
        "every residue position is marked"
    );
    assert_eq!(store.counted(), 1, "mpuctl drops by exactly one");
    assert_eq!(
        store.value(&bystander_seeded.0),
        Some(bystander_seeded.1),
        "the bystander, inside its window, is byte for byte as seeded"
    );
}

// ─────────────────────────────── E: the foreign clock ───────────────────────────────

/// **E — a foreign tombstone far past any window is kept, held and named, on every one-shot.**
/// A `Completed` session stamped under a clock the reaper does not read, at a stamp the reaper's
/// own clock would put decades past the window, owing nothing; `mpuctl` counts it. After each of
/// [`CONVERGE_RUNS`] one-shots: the record is byte for byte as seeded, the count unchanged, and
/// exactly one line of the one-shot's output carries `reaper-session-held`, `foreign-clock` and
/// `mpu:<id>` together. A hold fails the one-shot: it exits non-zero. RED where the session is
/// not named held, and where a foreign stamp is judged on the reaper's clock (the record goes).
#[test]
fn e_a_foreign_tombstone_is_kept_held_and_named_on_every_one_shot() {
    let store = Store::new();
    let id = upload(0xd1);
    let seeded = completed(&id, FOREIGN_CLOCK, 1_000);
    store.seed(vec![ledger(1), seeded.clone()]);

    for run in 0..CONVERGE_RUNS {
        let (status, stderr) = store.reap_once();
        assert_eq!(
            store.value(&seeded.0),
            Some(seeded.1.clone()),
            "one-shot {run}: the record is byte for byte as seeded:\n{stderr}"
        );
        assert_eq!(
            store.counted(),
            1,
            "one-shot {run}: its admission slot is still counted"
        );
        assert_eq!(
            foreign_holds(&stderr, &id),
            1,
            "one-shot {run} names mpu:{id} held for its foreign clock, on one line:\n{stderr}"
        );
        assert!(
            !status.success(),
            "one-shot {run} exits non-zero while it holds a session:\n{stderr}"
        );
    }
}

/// **E — a foreign tombstone's residue and obligations still drain; its record and slot stay.**
/// The same foreign `Completed@4` session, owning two staging entries of a crashed in-flight
/// part, and a `retire:bytes:` obligation its flip at epoch 3 installed for a part it left
/// unnamed (whose `part:` and `psum:` records stand). One-shots until its `sidx:` range is empty
/// and the obligation is gone, at most [`CONVERGE_RUNS`]: every position of the residue and of
/// the unnamed part is marked, and after every one-shot the record is byte for byte as seeded,
/// the count unchanged, and the session named held. Skipping a foreign session wholesale — no
/// `sidx:` walk, no `retire:` drain — turns it red.
#[test]
fn e_a_foreign_tombstones_residue_and_obligation_drain_while_its_record_stays() {
    let store = Store::new();
    let id = upload(0xe1);
    let residue = [chunk(0xe1_0001, [1, 2, 3]), chunk(0xe1_0002, [4, 5, 6])];
    let unnamed = chunk(0xe1_0003, [7, 8, 9]);
    let seeded = completed(&id, FOREIGN_CLOCK, 1_000);
    let mut records = vec![
        ledger(1),
        seeded.clone(),
        owned(&id, 3, &residue[0], 1_001),
        owned(&id, 4, &residue[1], 1_001),
        part_obligation(RetireMode::Bytes, &id, 3, 2),
    ];
    records.extend(committed_part(
        &id,
        2,
        std::slice::from_ref(&unnamed),
        500,
        2,
    ));
    store.seed(records);
    let drained =
        |store: &Store| store.range(&sidx_range(&id)).is_empty() && !obligation_left(store, &id);
    assert!(!drained(&store));

    let mut runs = 0;
    while !drained(&store) && runs < CONVERGE_RUNS {
        let (_, stderr) = store.reap_once();
        assert_eq!(
            store.value(&seeded.0),
            Some(seeded.1.clone()),
            "one-shot {runs}: the record is byte for byte as seeded:\n{stderr}"
        );
        assert_eq!(
            store.counted(),
            1,
            "one-shot {runs}: its admission slot is still counted"
        );
        assert_eq!(
            foreign_holds(&stderr, &id),
            1,
            "one-shot {runs} names mpu:{id} held for its foreign clock, on one line:\n{stderr}"
        );
        runs += 1;
    }

    assert!(
        drained(&store),
        "the residue and the obligation drain within {CONVERGE_RUNS} one-shots"
    );
    assert!(
        all_marked(&store, &[&residue[0], &residue[1], &unnamed]),
        "every position of the residue and of the unnamed part is marked"
    );
    assert_eq!(store.value(&seeded.0), Some(seeded.1), "the record stays");
    assert_eq!(store.counted(), 1, "its admission slot stays counted");
}

// ─────────────────────────────── L: the deployed loop ───────────────────────────────

/// A trivial in-memory metadata store (copied from `custodian_gc.rs`).
#[derive(Default)]
struct MemMeta {
    kv: Mutex<HashMap<Vec<u8>, Bytes>>,
}

#[async_trait]
impl MetadataStore for MemMeta {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.kv.lock().unwrap().get(key).cloned())
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        wyrd_testkit::test_double_get_many(self, keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        Ok(self
            .kv
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    // The required paginated read (#634): a test double needs *a* body, not a backend's — the
    // dev-only testkit helper pages over this store's own `scan`.
    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<wyrd_traits::ScanPage> {
        wyrd_testkit::test_double_scan_page(self, prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        let mut kv = self.kv.lock().unwrap();
        for pre in &batch.preconditions {
            if kv.get(&pre.key).cloned() != pre.expected {
                return Ok(CommitOutcome::Conflict);
            }
        }
        for (k, v) in batch.puts {
            kv.insert(k, v);
        }
        for k in batch.deletes {
            kv.remove(&k);
        }
        Ok(CommitOutcome::Committed)
    }
}

/// One D server's fragment bytes, always reachable (copied from `custodian_gc.rs`, without its
/// reachability toggle and probe count, which this leg does not use).
#[derive(Default)]
struct MemDServer {
    frags: Mutex<HashMap<FragmentId, Bytes>>,
}

#[async_trait]
impl ChunkStore for MemDServer {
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
        Ok(self.frags.lock().unwrap().get(&id).cloned())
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

async fn elect(coord: &MemCoordination) -> (FencedZone, Custodian) {
    let leader = Custodian::elect(coord, "zone-reconstruction")
        .await
        .unwrap();
    let mut zone = FencedZone::new();
    zone.install(leader.leadership());
    (zone, leader)
}

/// Erase a concrete `Arc<S>` store to the owned `Arc<dyn ChunkStore>` the fleet holds.
fn dyn_store<S: ChunkStore + 'static>(store: &Arc<S>) -> Arc<dyn ChunkStore> {
    store.clone()
}

/// The real production fleet-input the role is handed: four configured D servers, each keyed by
/// its operator-supplied stable id and failure domain.
fn four_configured() -> Vec<ConfiguredDServer> {
    (0..4u16)
        .map(|i| ConfiguredDServer {
            id: DServerId::from(i),
            failure_domain: format!("domain-{i}"),
            store: dyn_store(&Arc::new(MemDServer::default())),
        })
        .collect()
}

/// Drive the REAL production run loop over the fleet with a fixed clock, for a short window (a
/// handful of passes), then shut down — the wiring `cli::cmd_custodian` runs with no extra flags
/// (copied from `custodian_gc.rs`).
async fn drive_deployed_loop(meta: &MemMeta, servers: &[ConfiguredDServer], now_millis: u64) {
    drive_deployed_loop_operator(
        meta,
        servers,
        servers.len(),
        ExpiredPendingPolicy::Defer,
        now_millis,
    )
    .await;
}

/// [`drive_deployed_loop`] with the operator-configured fleet size and the expired-pending
/// input passed explicitly, as `cmd_custodian` threads them (copied from `custodian_gc.rs`).
async fn drive_deployed_loop_operator(
    meta: &MemMeta,
    servers: &[ConfiguredDServer],
    operator_fleet_size: usize,
    expired_pending: ExpiredPendingPolicy,
    now_millis: u64,
) {
    let coord = MemCoordination::new();
    let (zone, custodian) = elect(&coord).await;
    let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus).unwrap();
    let service = CustodianService::new(telemetry);
    let shutdown = async { tokio::time::sleep(Duration::from_millis(60)).await };
    service
        .run_reconstruction_until(
            &zone,
            &custodian,
            meta,
            servers,
            Vec::new(),
            operator_fleet_size,
            expired_pending,
            Duration::from_millis(10),
            move || now_millis,
            shutdown,
        )
        .await
        .expect("the deployed run loop survives and exits cleanly at shutdown");
}

/// The deployed loop's clock in leg L: far enough past the epoch for an hour-old stamp.
const LOOP_NOW: u64 = 40 * 24 * HOUR;

/// **L — the deployed loop ends a tombstone past its window.** The run loop `wyrd custodian`
/// runs, in process, over four reachable D servers with its clock fixed at [`LOOP_NOW`]. Two
/// `Completed` sessions under the loop's own clock, `mpuctl` counting both: X stamped an hour
/// before the loop's clock, owing nothing, and Y stamped a second before it. After the loop's
/// passes: X's record is deleted, the count is exactly one lower, and Y is byte for byte as
/// seeded. RED with `Tombstone::Retain` as the deployed loop's tombstone input.
#[tokio::test]
async fn l_the_deployed_loop_ends_a_tombstone_past_its_window() {
    let meta = MemMeta::default();
    let (x, y) = (upload(0xf1), upload(0xf2));
    let y_seeded = completed(&y, "wall", LOOP_NOW - 1_000);
    let mut batch = WriteBatch::new();
    batch.puts.extend([
        ledger(2),
        completed(&x, "wall", LOOP_NOW - PAST),
        y_seeded.clone(),
    ]);
    assert_eq!(meta.commit(batch).await.unwrap(), CommitOutcome::Committed);

    drive_deployed_loop(&meta, &four_configured(), LOOP_NOW).await;

    assert_eq!(
        meta.get(&mpu_key(&x)).await.unwrap(),
        None,
        "mpu:{x}, stamped {PAST} ms before the loop's clock and owing nothing, is deleted"
    );
    let ledger = meta.get(MPUCTL_KEY).await.unwrap().expect("the ledger");
    assert_eq!(
        decode_admission_record(&ledger).unwrap().count(),
        1,
        "mpuctl drops by exactly one"
    );
    assert_eq!(
        meta.get(&y_seeded.0).await.unwrap(),
        Some(y_seeded.1),
        "Y, inside its window, is byte for byte as seeded"
    );
}
