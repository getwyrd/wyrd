//! The operator **expiry** of a `Completed` multipart upload session (FU-6, part 2; proposal 0016
//! decision 6's foreign-clock skip and its operator exit, `0016:1891-1908`, `:1986-1998`; the
//! terminal predicate `0016:2206-2217`; implementation order point 3, `0016:255-262`), driven
//! through the built binary.
//!
//! A `Completed` session stamped under a clock the custodian's reaper does not own has a
//! tombstone window no clock will judge, and abort does not apply to a terminal session: without
//! this verb it keeps its record and its admission slot for good. `wyrd mpu expire --upload-id
//! <ID> --data-dir <DIR>` records the operator's authorization on the session record, and the
//! custodian's ordinary terminal delete — #625's operator one-shot, `wyrd custodian
//! --reap-abandoned-uploads --metadata-backend redb --data-dir <DIR>` — then ends it.
//!
//! Every leg seeds a real redb store with raw records, drops it (redb holds an exclusive lock),
//! runs the commands as subprocesses with a bound, reopens the store and asserts on what it
//! durably holds and on the exit status and stderr. Both commands are argv strings and the
//! records are raw JSON, so this file names no symbol the expiry adds and compiles the same on a
//! tree without it. Every command passes `--metadata-backend redb`, so a `WYRD_METADATA_BACKEND`
//! in the environment cannot point it at another store.
//!
//! * **D1** — the verb authorizes: exit 0, the authorization durable on the session record, the
//!   record still present, nothing else written.
//! * **D2** — the next one-shot ends the authorized session: its `mpu:` and `slot:` records gone,
//!   `mpuctl` exactly one lower. **D3** — an unauthorized foreign-clocked `Completed` session in
//!   the same store is left byte for byte.
//! * **D4** — the delete keeps its preconditions and the drain's order: retained while an owned
//!   entry or an obligation stands and through the pass that clears the last obligation, then
//!   deleted within [`CONVERGE_RUNS`], the count released exactly once.
//! * **D5** — refusals, exit 1, naming the state or clock found, nothing written: `Open`,
//!   `Completing`, `Aborting`, absent, and `Completed` under the reaper's own clock.
//! * **D6** — one session, flags only: a second `--upload-id`, a wildcard, a positional and a
//!   flag the verb does not take are refused before anything is written.
//! * **D7** — re-authorizing exits 0 and changes no byte.
//! * **D8** — the session record round-trips byte for byte through the codec with the field
//!   absent and present, and refuses it as `false`, `null`, out of place or on another state.
//! * **D9** — `wyrd mpu abort` of a `Completed` session still exits 1, and names the expiry.
//! * **D10** — an authorization on a session under the reaper's own clock ends nothing: the
//!   consumer judges foreignness itself.
//! * **D1, D2 from anywhere** — given a relative `--data-dir`, the expiry names the store by its
//!   absolute path, and the one-shot and stop condition it prints, run from another directory,
//!   end that session in that store.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use wyrd_core::metadata::{self, seggrp_key, ChunkRef, EcScheme, SegmentNonce, SEGGRP_MARKER};
use wyrd_core::multipart::{
    decode_admission_record, decode_retire_obligation, decode_session_record, mpu_key, part_key,
    psum_key, retire_key, retire_session_range, sidx_key, sidx_range, slot_key, slot_range,
    AdmissionRecord, OwnedEntry, PartNumber, PartRecord, PartSummary, RetireMode, RetireToken,
    SessionRecord, SlotIndex, SlotRecord, StagedPlacement, UploadId, MAX_INFLIGHT_PARTS,
    MAX_PARTS_PER_SESSION, MAX_PART_CHUNKS, MAX_STAGED_CHUNKS, MPUCTL_KEY, WALL_CLOCK_SOURCE,
    W_REF,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_traits::{ChunkId, CommitOutcome, DServerId, MetadataStore, WriteBatch};

const WYRD: &str = env!("CARGO_BIN_EXE_wyrd");

/// The longest one command may take. Each acts on a handful of records; two minutes is generous
/// on a loaded CI host, and a hang past it fails the leg rather than the suite.
const COMMAND_BOUND: Duration = Duration::from_secs(120);

/// How many one-shots a teardown may take to converge once nothing it waits on is left — the
/// operator abort's bound and rationale (`tests/multipart_operator_abort.rs`): the drain's marks
/// land in the first, the terminal delete waits for the `retire:` obligations to drain, so it
/// lands in the second or third. Six leaves room without hiding a teardown that never converges.
const CONVERGE_RUNS: usize = 6;

/// The clock the foreign sessions are stamped under: one the reaper does not read, so no window
/// of its judges them, and only an operator can end a `Completed` one.
const FOREIGN_CLOCK: &str = "logical";

/// A fixed stamp under [`FOREIGN_CLOCK`]. The reaper never judges a foreign-clocked stamp, and
/// every lease below is far behind any wall clock. Only D10 reads the wall clock ([`wall_now`]).
const STAMP: u64 = 1_000;

/// The deployment wall clock, read once by D10 at seeding: its session is under the clock the
/// one-shot's reaper reads, so its tombstone must be stamped inside that clock's window.
// wall-clock exempt: the reaper under test reads the deployment wall clock, so a stamp it must
// judge inside its window comes from that same clock (#619).
#[allow(clippy::disallowed_methods)]
fn wall_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_millis() as u64
}

/// The authorization, as the record spells it: the last key of the `Completed` state object.
const AUTHORIZED: &str = ",\"operator_expiry_authorized\":true";

// ───────────────────────────── the store, outside the process ─────────────────────────────

/// A redb store in a directory under a temp root, the commands run from that root.
struct Store {
    root: tempfile::TempDir,
    dir: PathBuf,
}

impl Store {
    /// A store whose directory name a shell would split and unquote: a printed command names it
    /// right only if it quotes it.
    fn new() -> Self {
        let root = tempfile::tempdir().expect("temp dir");
        let dir = root.path().join("it's a store");
        std::fs::create_dir(&dir).expect("the store's directory");
        Self { root, dir }
    }

    fn data_dir(&self) -> &Path {
        &self.dir
    }

    fn data_dir_str(&self) -> &str {
        self.dir.to_str().expect("a UTF-8 temp path")
    }

    /// `wyrd <args>`, run from the temp root, with no `RUST_LOG` that could filter out the
    /// audit line.
    fn wyrd(&self, args: &[&str]) -> (ExitStatus, String) {
        let mut command = Command::new(WYRD);
        command
            .current_dir(self.root.path())
            .env_remove("RUST_LOG")
            .args(args);
        run_bounded(command)
    }

    /// Run `f` over the store, opened for the call and closed before it returns.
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

    /// Every key and value the store holds.
    fn snapshot(&self) -> BTreeMap<Vec<u8>, Bytes> {
        self.with(async |meta| {
            meta.scan(b"")
                .await
                .expect("scan")
                .into_iter()
                .collect::<BTreeMap<_, _>>()
        })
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

    /// `wyrd mpu expire --upload-id <id> --metadata-backend redb --data-dir <dir>`: its exit
    /// status and stderr.
    fn expire(&self, id: &str) -> (ExitStatus, String) {
        self.mpu("expire", &["--upload-id", id])
    }

    /// `wyrd mpu <verb> <args> --metadata-backend redb --data-dir <dir>`.
    fn mpu(&self, verb: &str, args: &[&str]) -> (ExitStatus, String) {
        let mut argv = vec!["mpu", verb];
        argv.extend_from_slice(args);
        argv.extend([
            "--metadata-backend",
            "redb",
            "--data-dir",
            self.data_dir_str(),
        ]);
        self.wyrd(&argv)
    }

    /// The one-shot the expiry prints for this store, as a shell would read it: `wyrd custodian
    /// --reap-abandoned-uploads --metadata-backend redb --data-dir '<dir>'`, the directory quoted.
    fn teardown_line(&self) -> String {
        format!(
            "wyrd custodian --reap-abandoned-uploads --metadata-backend redb --data-dir '{}'",
            self.data_dir_str().replace('\'', r"'\''")
        )
    }

    /// One #625 one-shot over this store: [`Self::teardown_line`], as argv.
    fn reap_once(&self) -> (ExitStatus, String) {
        self.wyrd(&[
            "custodian",
            "--reap-abandoned-uploads",
            "--metadata-backend",
            "redb",
            "--data-dir",
            self.data_dir_str(),
        ])
    }
}

/// Run `command` to its end, within [`COMMAND_BOUND`]: its exit status and its stderr. The bound
/// covers the whole of it, the wait for its stderr to close included: a process that inherited
/// the pipe and outlived the child would otherwise hold that read open past any bound. The child
/// is killed and reaped on every way out ([`Killed`]).
fn run_bounded(mut command: Command) -> (ExitStatus, String) {
    // The test's own monotonic clock: it bounds this wait and judges nothing in the store.
    let deadline = Instant::now() + COMMAND_BOUND;
    let mut child = Killed(
        command
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn wyrd"),
    );
    // Read while the child runs: a child whose stderr fills the pipe must never block on it.
    let mut pipe = child.0.stderr.take().expect("stderr");
    let (sender, drained) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut stderr = String::new();
        // The receiver is gone only when the bound has already failed the test.
        let _ = sender.send(pipe.read_to_string(&mut stderr).map(|_| stderr));
    });
    let status = loop {
        if let Some(status) = child.0.try_wait().expect("wait") {
            break status;
        }
        // The same monotonic test clock as the deadline above.
        assert!(
            Instant::now() < deadline,
            "the command must return within {COMMAND_BOUND:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    let stderr = drained
        // The same monotonic test clock as the deadline above.
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .unwrap_or_else(|_| {
            panic!("the command's stderr must close within {COMMAND_BOUND:?} ({status})")
        })
        .expect("stderr is utf-8");
    (status, stderr)
}

/// The child process, killed and reaped on every exit path so a hang never outlives the test.
struct Killed(Child);

impl Drop for Killed {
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

/// `id`'s segment-group nonce: its hex reversed, so never the upload id itself.
fn nonce(id: &UploadId) -> String {
    id.as_str().chars().rev().collect()
}

/// `id`'s nonce as the validated type `seggrp_key` takes.
fn nonce_of(id: &UploadId) -> SegmentNonce {
    SegmentNonce::new(nonce(id)).expect("32 lowercase hex characters")
}

fn part(n: u32) -> PartNumber {
    PartNumber::new(n).expect("a part number")
}

const RS21: EcScheme = EcScheme::ReedSolomon { k: 2, m: 1 };

/// One RS(2,1) chunk placed on `servers` — three for a trusted placement, any other count for
/// one the drain will not mark from.
fn chunk(id: ChunkId, servers: &[DServerId]) -> ChunkRef {
    ChunkRef {
        id,
        scheme: RS21,
        len: 4_096,
        placement: servers.to_vec(),
    }
}

/// `mpuctl` counting `count` sessions under the shipped profile, spelled from its public
/// constants: the profile the one-shot's custodian holds as its own.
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

/// `id`'s session record at `epoch` with `attempts`, in `state` (its JSON), under `clock`,
/// spelled as the codec spells it — raw, never decoded here, so a record this tree's codec does
/// not yet accept can still be seeded and compared.
fn raw_session(id: &UploadId, clock: &str, epoch: u64, attempts: u32, state: &str) -> Bytes {
    Bytes::from(format!(
        "{{\"parent\":42,\"object\":\"o\",\"created_at_millis\":{STAMP},\
         \"clock_source\":\"{clock}\",\"segment_nonce\":\"{}\",\"epoch\":{epoch},\
         \"attempts\":{attempts},\"state\":{state}}}",
        nonce(id)
    ))
}

/// `id`'s session record at `epoch` with `attempts`, in `state` (its JSON), under
/// [`FOREIGN_CLOCK`], in the codec's own spelling — checked by a decode.
fn session(id: &UploadId, epoch: u64, attempts: u32, state: &str) -> Bytes {
    let raw = raw_session(id, FOREIGN_CLOCK, epoch, attempts, state);
    let checked = canonical::<SessionRecord>(std::str::from_utf8(&raw).unwrap());
    assert_eq!(checked, raw, "fixture: the codec's own spelling");
    raw
}

const OPEN: &str = "{\"kind\":\"Open\"}";
const ABORTING: &str = "{\"kind\":\"Aborting\"}";

/// A `Completing` state fenced at `epoch`, `written` segments durable.
fn completing(epoch: u64, written: u32) -> String {
    format!(
        "{{\"kind\":\"Completing\",\"fenced_at_millis\":{STAMP},\"segments_written\":{written},\
         \"publish_target\":{{\"parent\":42,\"name\":\"o\",\"epoch\":{epoch}}}}}"
    )
}

/// A `Completed` state: the tombstone of a published upload.
fn completed() -> String {
    completed_with("")
}

/// The `Completed` state carrying the operator's expiry authorization, in its one position.
fn completed_authorized() -> String {
    completed_with(AUTHORIZED)
}

/// A `Completed` state, `extra` spelled after its `completion`.
fn completed_with(extra: &str) -> String {
    completed_at(STAMP, extra)
}

/// A `Completed` state stamped `stamp`, `extra` spelled after its `completion`.
fn completed_at(stamp: u64, extra: &str) -> String {
    format!(
        "{{\"kind\":\"Completed\",\"completion\":{{\"inode\":7,\"version\":1,\"etag\":\
         \"{}-1\",\"completed_at_millis\":{stamp},\"complete_fingerprint\":\"{}\"}}{extra}}}",
        "ab".repeat(32),
        "cd".repeat(32)
    )
}

/// The `Completed@4` tombstone of `id` under [`FOREIGN_CLOCK`], unauthorized: the session the
/// verb exists for.
fn foreign_completed(id: &UploadId) -> Bytes {
    session(id, 4, 1, &completed())
}

/// The same session with the authorization, spelled raw: what the verb leaves.
fn foreign_authorized(id: &UploadId) -> Bytes {
    raw_session(id, FOREIGN_CLOCK, 4, 1, &completed_authorized())
}

/// Slot `index` of `id`, reserved for part `n`, its lease long lapsed: a part request the
/// Complete overtook, which only the terminal delete removes.
fn slot(id: &UploadId, index: u32, n: u32) -> (Vec<u8>, Bytes) {
    let json = format!(
        "{{\"part_number\":{n},\"attempt_id\":\"{}\",\"reserved_at_millis\":{STAMP},\
         \"lease_expiry_millis\":{}}}",
        "ab".repeat(16),
        STAMP + 1
    );
    (
        slot_key(id, SlotIndex::new(index).expect("a slot index")),
        canonical::<SlotRecord>(&json),
    )
}

/// The owned staging entry of `chunk` for part `n` of `id`: a crashed in-flight part's residue.
fn owned(id: &UploadId, n: u32, chunk: &ChunkRef) -> (Vec<u8>, Bytes) {
    let staged = StagedPlacement::new(chunk.scheme, chunk.placement.clone()).expect("staged");
    let entry = OwnedEntry::new(id.clone(), STAMP + 1, staged).to_pending();
    (sidx_key(id, part(n), chunk.id), metadata::encode(&entry))
}

/// A committed part `n` of `id` over `chunks`, committed under the session at `epoch`: its
/// `part:` and `psum:` records.
fn committed_part(id: &UploadId, n: u32, chunks: &[ChunkRef], epoch: u64) -> Vec<(Vec<u8>, Bytes)> {
    let digest = format!("{n:064x}");
    let len: u64 = chunks.iter().map(|c| c.len).sum();
    let chunks_json = String::from_utf8(metadata::encode(&chunks).to_vec()).unwrap();
    let part_json = format!(
        "{{\"chunks\":{chunks_json},\"len\":{len},\"digest\":\"{digest}\",\
         \"committed_at_millis\":{STAMP},\"session_epoch\":{epoch}}}"
    );
    let summary_json = format!(
        "{{\"chunks\":{},\"len\":{len},\"digest\":\"{digest}\",\"committed_at_millis\":{STAMP}}}",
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
/// flip at `epoch` installs for a part it published (`Records`) or left unnamed (`Bytes`).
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

/// Whether the session record, `slot:` and `sidx:` records of `id` are all gone.
fn session_gone(store: &Store, id: &UploadId) -> bool {
    store.value(&mpu_key(id)).is_none()
        && [sidx_range(id), slot_range(id)]
            .iter()
            .all(|prefix| store.range(prefix).is_empty())
}

/// Whether any `retire:` obligation of `id`'s session, of either mode, is left.
fn obligation_left(store: &Store, id: &UploadId) -> bool {
    [RetireMode::Bytes, RetireMode::Records]
        .iter()
        .any(|mode| !store.range(&retire_session_range(*mode, id)).is_empty())
}

/// The keys at which `after` differs from `before`, either way.
fn changed(before: &BTreeMap<Vec<u8>, Bytes>, after: &BTreeMap<Vec<u8>, Bytes>) -> Vec<String> {
    let mut keys: Vec<Vec<u8>> = before
        .keys()
        .chain(after.keys())
        .filter(|key| before.get(*key) != after.get(*key))
        .cloned()
        .collect();
    keys.sort();
    keys.dedup();
    keys.iter()
        .map(|key| String::from_utf8_lossy(key).into_owned())
        .collect()
}

fn name(key: &[u8]) -> String {
    String::from_utf8_lossy(key).into_owned()
}

/// Whether one line of `stderr` names `id`'s session held for its foreign clock.
fn names_foreign_hold(stderr: &str, id: &UploadId) -> bool {
    let key = format!("mpu:{id}");
    stderr.lines().any(|line| {
        line.contains("reaper-session-held")
            && line.contains("foreign-clock")
            && line.contains(&key)
    })
}

/// What a session's records hold: its `mpu:` value and its `slot:` records.
fn held(store: &Store, id: &UploadId) -> (Option<Bytes>, Vec<(Vec<u8>, Bytes)>) {
    (store.value(&mpu_key(id)), store.range(&slot_range(id)))
}

// ─────────────────────────────── the legs ───────────────────────────────

/// **D1, D2, D3 — the verb authorizes, and the next one-shot ends that session and no other.**
/// Two `Completed@4` tombstones under a clock the reaper does not own, X and Y, each holding
/// `slot:` records a Complete overtook, with `mpuctl` counting both. A one-shot alone leaves both
/// where they are, held and named, and fails: nothing ends such a session. `wyrd mpu expire` of X
/// exits 0, prints the one-shot for this store, audits the authorization, and writes exactly one
/// key: X's record, now carrying the authorization, still present. The next one-shot deletes X's
/// record and its slots and releases exactly one admission slot; Y is byte for byte as seeded,
/// and still held.
#[test]
fn expire_authorizes_and_the_next_one_shot_ends_that_session_alone() {
    let store = Store::new();
    let (x, y) = (upload(0xa1), upload(0xa2));
    let mut records = vec![ledger(2)];
    for id in [&x, &y] {
        records.extend([
            (mpu_key(id), foreign_completed(id)),
            (seggrp_key(&nonce_of(id)), Bytes::from_static(SEGGRP_MARKER)),
            slot(id, 0, 3),
            slot(id, 1, 4),
        ]);
    }
    store.seed(records);
    let y_seeded = held(&store, &y);

    // The defect: a one-shot alone ends neither — no clock of the reaper judges their windows.
    // Each is held and named, so the one-shot fails.
    let (status, stderr) = store.reap_once();
    assert!(!status.success(), "the one-shot holds both:\n{stderr}");
    for id in [&x, &y] {
        assert!(
            names_foreign_hold(&stderr, id),
            "the one-shot names {id} held:\n{stderr}"
        );
    }
    assert_eq!(
        store.value(&mpu_key(&x)),
        Some(foreign_completed(&x)),
        "X is still there"
    );
    assert_eq!(held(&store, &y), y_seeded, "Y is still there");
    assert_eq!(store.counted(), 2, "both slots still counted");
    let before = store.snapshot();

    let (status, stderr) = store.expire(x.as_str());

    // D1: the verb authorizes, durably, and deletes nothing.
    assert_eq!(status.code(), Some(0), "the expiry exits 0:\n{stderr}");
    assert!(
        stderr.contains(&format!("`{}`", store.teardown_line())),
        "the expiry prints the one-shot for this store, quoted:\n{stderr}"
    );
    assert!(
        stderr.contains("\"action\":\"operator-expire-authorized\""),
        "the acknowledged authorization is on the audit seam:\n{stderr}"
    );
    let after = store.snapshot();
    assert_eq!(
        changed(&before, &after),
        vec![name(&mpu_key(&x))],
        "the expiry writes X's session record alone, and deletes nothing"
    );
    assert_eq!(
        after.get(&mpu_key(&x)),
        Some(&foreign_authorized(&x)),
        "X's record, read back, carries the authorization and is still present"
    );
    assert_eq!(store.counted(), 2, "the expiry does not touch the count");

    // D2: the next one-shot performs the ordinary terminal delete. Y, unauthorized, is still held.
    let (status, stderr) = store.reap_once();
    assert!(!status.success(), "the one-shot still holds Y:\n{stderr}");
    assert!(
        names_foreign_hold(&stderr, &y) && !names_foreign_hold(&stderr, &x),
        "the one-shot names Y held, and X no longer:\n{stderr}"
    );
    assert_eq!(store.value(&mpu_key(&x)), None, "mpu:{x} deleted");
    assert!(
        store.range(&slot_range(&x)).is_empty(),
        "X's surviving slot: records are deleted with it"
    );
    assert_eq!(
        store.value(&seggrp_key(&nonce_of(&x))),
        None,
        "X's never-adopted seggrp: marker goes with it"
    );
    assert_eq!(store.counted(), 1, "mpuctl drops by exactly one");

    // D3: only the authorized one.
    assert_eq!(held(&store, &y), y_seeded, "Y is left byte for byte");
    assert_eq!(
        store.value(&seggrp_key(&nonce_of(&y))),
        Some(Bytes::from_static(SEGGRP_MARKER)),
        "Y's marker stays"
    );
}

/// **D4 — the authorized delete waits for the teardown, on the drain's own schedule.** An
/// authorized `Completed@4` session (flipped at epoch 3) still owns a crashed in-flight part's
/// staging entry, and two obligations its flip installed: `retire:records:` for the part it
/// published, which the first one-shot drains, and `retire:bytes:` for one it left unnamed. The
/// staging entry's value and the unnamed part's placement are damaged at first, so a one-shot —
/// record-only, which never retires such a record by chunk id — holds both. They are repaired one
/// at a time, as an operator would. After every one-shot: while an owned entry or an obligation
/// stands at its end the session record and `mpuctl` are exactly as authorized; they are so too
/// after the one-shot whose ledger walk clears the last obligation, since the session leg runs
/// before the ledger walk; the session is then deleted within [`CONVERGE_RUNS`] further one-shots;
/// and the count is released exactly once.
#[test]
fn the_authorized_delete_waits_for_its_teardown_on_the_drains_schedule() {
    let store = Store::new();
    let id = upload(0xb1);
    let published = chunk(0xb1_0001, &[1, 2, 3]);
    let unnamed_damaged = chunk(0xb1_0002, &[4, 5]);
    let unnamed = chunk(0xb1_0002, &[4, 5, 6]);
    let in_flight = chunk(0xb1_0003, &[7, 8, 9]);
    let owned_key = sidx_key(&id, part(3), in_flight.id);
    let mut records = vec![
        ledger(1),
        (mpu_key(&id), foreign_completed(&id)),
        (
            seggrp_key(&nonce_of(&id)),
            Bytes::from_static(SEGGRP_MARKER),
        ),
        slot(&id, 0, 3),
        // An owned entry whose value will not decode: held, never marked, for a Completed session.
        (owned_key.clone(), Bytes::from_static(b"{}")),
        part_obligation(RetireMode::Records, &id, 3, 1),
        part_obligation(RetireMode::Bytes, &id, 3, 2),
    ];
    records.extend(committed_part(&id, 1, std::slice::from_ref(&published), 2));
    // Two servers for an RS(2,1) chunk: a placement the drain will not mark from.
    records.extend(committed_part(
        &id,
        2,
        std::slice::from_ref(&unnamed_damaged),
        2,
    ));
    store.seed(records);

    let (status, stderr) = store.expire(id.as_str());
    assert_eq!(status.code(), Some(0), "the expiry exits 0:\n{stderr}");
    let authorized = foreign_authorized(&id);
    assert_eq!(store.value(&mpu_key(&id)), Some(authorized.clone()));
    let seeded = store.counted();
    assert_eq!(seeded, 1);

    // Before each one-shot (by its index), the repair an operator makes: the staging entry's
    // value, then the unnamed part's placement.
    let repairs: BTreeMap<usize, Vec<(Vec<u8>, Bytes)>> = BTreeMap::from([
        (2, vec![owned(&id, 3, &in_flight)]),
        (3, committed_part(&id, 2, std::slice::from_ref(&unnamed), 2)),
    ]);
    let last_repair = 3;
    let mut owed_before = obligation_left(&store, &id);
    let mut ended_owing_obligation = false;
    let mut ended_owning_entry = false;
    let mut free_since: Option<usize> = None;
    let mut deleted_at: Option<usize> = None;
    let mut run = 0;
    while deleted_at.is_none() {
        assert!(
            free_since.is_none_or(|free| run - free <= CONVERGE_RUNS),
            "the session was not deleted within {CONVERGE_RUNS} one-shots of its teardown ending"
        );
        assert!(
            run <= last_repair + CONVERGE_RUNS,
            "the teardown did not end within {CONVERGE_RUNS} one-shots of the last repair"
        );
        if let Some(repair) = repairs.get(&run) {
            store.seed(repair.clone());
        }
        let (status, stderr) = store.reap_once();
        if run >= last_repair {
            assert!(
                status.success(),
                "one-shot {run}: nothing is held once both repairs are made:\n{stderr}"
            );
        }
        let present = store.value(&mpu_key(&id));
        let count = store.counted();
        let owed = obligation_left(&store, &id);
        let owning = !store.range(&sidx_range(&id)).is_empty();
        let context = format!(
            "one-shot {run} (owes an obligation: {owed}, owns an entry: {owning}):\n{stderr}"
        );
        assert!(
            count >= seeded - 1,
            "the count is never released twice — {context}"
        );
        if owed || owning {
            ended_owing_obligation |= owed;
            ended_owning_entry |= owning;
            assert_eq!(
                present.as_ref(),
                Some(&authorized),
                "retained while its teardown stands — {context}"
            );
            assert_eq!(count, seeded, "the slot stays counted — {context}");
        } else if owed_before {
            // This one-shot's ledger walk cleared the last obligation: its session leg, which ran
            // first, met that obligation and returned.
            assert_eq!(
                present.as_ref(),
                Some(&authorized),
                "retained through the one-shot that clears the last obligation — {context}"
            );
            assert_eq!(count, seeded, "{context}");
        }
        if !owed && !owning {
            free_since.get_or_insert(run);
        }
        match present {
            Some(_) => assert_eq!(count, seeded, "counted while present — {context}"),
            None => {
                assert_eq!(count, seeded - 1, "released exactly once — {context}");
                deleted_at = Some(run);
            }
        }
        owed_before = owed;
        run += 1;
    }
    assert!(
        ended_owing_obligation && ended_owning_entry,
        "a one-shot ended with an obligation standing, and one with an owned entry"
    );

    // Once deleted, it stays deleted and the count stays released.
    let (status, stderr) = store.reap_once();
    assert!(status.success(), "{stderr}");
    assert!(session_gone(&store, &id), "nothing of the session is left");
    assert!(!obligation_left(&store, &id));
    assert_eq!(store.counted(), seeded - 1, "released once, never again");
    assert_eq!(store.value(&seggrp_key(&nonce_of(&id))), None);
}

/// **D5 — the expiry refuses where it does not apply, and says why.** An `Open`, a `Completing`
/// and an `Aborting` session under the foreign clock, an absent session, and a `Completed`
/// session under the clock the reaper owns — whose tombstone window the custodian judges, so
/// authorizing it would be authorizing every tombstone. Each is refused with the handled exit 1,
/// a message naming the state or the clock found, and not a byte written.
#[test]
fn expire_refuses_what_it_does_not_apply_to_and_writes_nothing() {
    let store = Store::new();
    let (open, completing_id, aborting, missing, local) = (
        upload(0xc1),
        upload(0xc2),
        upload(0xc3),
        upload(0xc4),
        upload(0xc5),
    );
    store.seed(vec![
        ledger(4),
        (mpu_key(&open), session(&open, 2, 0, OPEN)),
        (
            mpu_key(&completing_id),
            session(&completing_id, 3, 1, &completing(3, 0)),
        ),
        (mpu_key(&aborting), session(&aborting, 3, 0, ABORTING)),
        (
            mpu_key(&local),
            raw_session(&local, WALL_CLOCK_SOURCE, 4, 1, &completed()),
        ),
    ]);
    let before = store.snapshot();

    let local_clock = format!("\"{WALL_CLOCK_SOURCE}\"");
    for (id, says) in [
        (&open, vec!["Open@2"]),
        (&completing_id, vec!["Completing@3"]),
        (&aborting, vec!["Aborting@3"]),
        (&missing, vec!["absent", "nothing written"]),
        (&local, vec!["Completed@4", local_clock.as_str()]),
    ] {
        let (status, stderr) = store.expire(id.as_str());
        assert_eq!(
            status.code(),
            Some(1),
            "{id} is refused, handled:\n{stderr}"
        );
        for said in says {
            assert!(
                stderr.contains(said),
                "{id}: the refusal names {said}:\n{stderr}"
            );
        }
        assert!(stderr.contains(id.as_str()), "{stderr}");
        assert_eq!(store.snapshot(), before, "{id}: nothing written");
    }
}

/// **D6 — one session per invocation, flags only.** Each invocation is refused, exit 1, before
/// anything is written: a second `--upload-id`, a wildcard, a positional argument, a missing
/// `--upload-id`, and a flag the verb does not take — a clock source among them. The two
/// `Completed` sessions it could have named are left as they were.
#[test]
fn expire_names_exactly_one_session_with_flags_only() {
    let store = Store::new();
    let (one, two) = (upload(0xd1), upload(0xd2));
    store.seed(vec![
        ledger(2),
        (mpu_key(&one), foreign_completed(&one)),
        (mpu_key(&two), foreign_completed(&two)),
    ]);
    let before = store.snapshot();

    for (args, says) in [
        (
            vec!["--upload-id", one.as_str(), "--upload-id", two.as_str()],
            "`--upload-id` is given more than once",
        ),
        (vec!["--upload-id", "*"], "not an upload id"),
        (
            vec![one.as_str(), "--upload-id", two.as_str()],
            "unexpected positional argument",
        ),
        (vec![], "--upload-id ID is required"),
        (
            vec!["--upload-id", one.as_str(), "--clock-source", "logical"],
            "unknown flag `--clock-source`",
        ),
        (
            vec!["--upload-id", one.as_str(), "--all"],
            "unknown flag `--all`",
        ),
    ] {
        let (status, stderr) = store.mpu("expire", &args);
        assert_eq!(status.code(), Some(1), "{args:?} is refused:\n{stderr}");
        assert!(stderr.contains(says), "{args:?}: {stderr}");
        assert_eq!(store.snapshot(), before, "{args:?} wrote nothing");
    }
}

/// **D7 — re-authorizing is idempotent.** The second expiry of an authorized session exits 0,
/// says it found the authorization, and changes no byte of the store.
#[test]
fn re_authorizing_succeeds_and_changes_no_bytes() {
    let store = Store::new();
    let id = upload(0xe1);
    store.seed(vec![ledger(1), (mpu_key(&id), foreign_completed(&id))]);

    let (status, stderr) = store.expire(id.as_str());
    assert_eq!(status.code(), Some(0), "{stderr}");
    let authorized = store.snapshot();
    assert_eq!(
        authorized.get(&mpu_key(&id)),
        Some(&foreign_authorized(&id))
    );

    let (status, stderr) = store.expire(id.as_str());
    assert_eq!(status.code(), Some(0), "re-authorizing succeeds:\n{stderr}");
    assert!(
        stderr.contains("already authorized") && stderr.contains("nothing written"),
        "{stderr}"
    );
    assert!(
        !stderr.contains("\"action\":\"operator-expire-authorized\""),
        "nothing of the second expiry is audited as written:\n{stderr}"
    );
    assert_eq!(store.snapshot(), authorized, "no byte changed");
}

/// **D8 — the session record round-trips with the field absent and present, and has one spelling
/// of it.** Raw JSON decodes through `decode_session_record` and re-encodes through
/// `metadata::encode` byte for byte, both without the field and with it in its one position.
/// `false`, `null`, the field before `completion`, the field on `Open`, `Completing` and
/// `Aborting`, and the field at the record's top level are each a decode error.
#[test]
fn the_authorization_round_trips_and_has_one_spelling() {
    let id = upload(0xf1);
    for clock in [FOREIGN_CLOCK, WALL_CLOCK_SOURCE] {
        for state in [completed(), completed_authorized()] {
            let raw = raw_session(&id, clock, 4, 1, &state);
            let record = decode_session_record(&raw).unwrap_or_else(|fault| {
                panic!("{} decodes: {fault}", String::from_utf8_lossy(&raw))
            });
            assert_eq!(
                metadata::encode(&record),
                raw,
                "decode then encode is byte-identical"
            );
        }
    }

    let completion = format!(
        "\"completion\":{{\"inode\":7,\"version\":1,\"etag\":\"{}-1\",\"completed_at_millis\":\
         {STAMP},\"complete_fingerprint\":\"{}\"}}",
        "ab".repeat(32),
        "cd".repeat(32)
    );
    let refused = [
        completed_with(",\"operator_expiry_authorized\":false"),
        completed_with(",\"operator_expiry_authorized\":null"),
        format!("{{\"kind\":\"Completed\",\"operator_expiry_authorized\":true,{completion}}}"),
        format!("{{\"kind\":\"Open\"{AUTHORIZED}}}"),
        format!("{{\"kind\":\"Aborting\"{AUTHORIZED}}}"),
        format!(
            "{{\"kind\":\"Completing\",\"fenced_at_millis\":{STAMP},\"segments_written\":0,\
             \"publish_target\":{{\"parent\":42,\"name\":\"o\",\"epoch\":3}}{AUTHORIZED}}}"
        ),
    ];
    for state in refused {
        let raw = raw_session(&id, FOREIGN_CLOCK, 3, 1, &state);
        assert!(
            decode_session_record(&raw).is_err(),
            "{} is refused at decode",
            String::from_utf8_lossy(&raw)
        );
    }

    // Nor is the record's own top level a position of it, on a `Completed` session or any other:
    // a record-level field would let a non-`Completed` session carry it.
    for state in [completed(), OPEN.to_owned()] {
        let raw = raw_session(&id, FOREIGN_CLOCK, 4, 1, &state);
        decode_session_record(&raw).expect("the record without the field decodes");
        let text = std::str::from_utf8(&raw).unwrap();
        let top_level = format!("{}{AUTHORIZED}}}", &text[..text.len() - 1]);
        assert!(
            decode_session_record(top_level.as_bytes()).is_err(),
            "{top_level} is refused at decode"
        );
    }
}

/// **D9 — abort still refuses a terminal session, and now names the exit that applies.**
#[test]
fn abort_of_a_completed_session_points_at_expire() {
    let store = Store::new();
    let id = upload(0x91);
    store.seed(vec![ledger(1), (mpu_key(&id), foreign_completed(&id))]);
    let before = store.snapshot();

    let (status, stderr) = store.mpu("abort", &["--upload-id", id.as_str()]);

    assert_eq!(
        status.code(),
        Some(1),
        "abort is refused, handled:\n{stderr}"
    );
    assert!(
        stderr.contains("abort does not apply to a terminal session"),
        "{stderr}"
    );
    assert!(
        stderr.contains(&format!("wyrd mpu expire --upload-id {id}")),
        "the refusal names the expiry of this upload:\n{stderr}"
    );
    assert_eq!(store.snapshot(), before, "nothing written");
}

/// **D10 — the consumer judges `foreign` itself.** A `Completed` session under the clock the
/// one-shot's reaper owns, carrying the authorization — a record the verb refuses to write
/// (D5), but a restore or a hand edit can leave — stamped at seeding, inside `W_tombstone`. Its
/// tombstone window is the custodian's to judge, so the authorization ends nothing: after
/// [`CONVERGE_RUNS`] one-shots its record, its slots and `mpuctl` are byte for byte as seeded.
#[test]
fn an_authorization_under_the_reapers_own_clock_ends_nothing() {
    let store = Store::new();
    let id = upload(0x81);
    let stamped = wall_now();
    let seeded = raw_session(
        &id,
        WALL_CLOCK_SOURCE,
        4,
        1,
        &completed_at(stamped, AUTHORIZED),
    );
    let counted = ledger(1);
    store.seed(vec![
        counted.clone(),
        (mpu_key(&id), seeded.clone()),
        slot(&id, 0, 3),
    ]);
    let slots = store.range(&slot_range(&id));
    assert_eq!(slots.len(), 1);

    for _ in 0..CONVERGE_RUNS {
        // The exit is not this leg's: a tree whose codec refuses the record holds it, exit 1.
        let _ = store.reap_once();
    }

    assert_eq!(
        store.value(&mpu_key(&id)),
        Some(seeded),
        "the record is as seeded, {} ms after its stamp",
        wall_now().saturating_sub(stamped)
    );
    assert_eq!(
        store.range(&slot_range(&id)),
        slots,
        "its slots are as seeded"
    );
    assert_eq!(
        store.value(MPUCTL_KEY),
        Some(counted.1),
        "mpuctl is as seeded"
    );
}

/// **D1, D2 from anywhere — the commands the expiry prints act on the store it acted on.** A
/// foreign-clocked `Completed@4` session X with a `slot:` record, in a store the expiry is
/// pointed at by a **relative** `--data-dir`, its backend chosen by a `WYRD_METADATA_BACKEND`
/// scoped to the expiry's command alone. The expiry of X exits 0, names the store by its absolute
/// path, and prints two commands: the one-shot, and the stop condition — this expiry again, until
/// it answers X absent. Both are run as printed, by `sh`, from another working directory, with
/// `WYRD_METADATA_BACKEND` naming a backend no build has: each works only if it names the store's
/// absolute directory and its backend itself. Once the printed expiry answers X absent, X's
/// records are gone and `mpuctl` is one lower.
#[test]
fn the_printed_commands_end_this_upload_from_anywhere() {
    let store = Store::new();
    let x = upload(0x71);
    store.seed(vec![
        ledger(1),
        (mpu_key(&x), foreign_completed(&x)),
        slot(&x, 0, 3),
    ]);

    let relative = store
        .data_dir()
        .file_name()
        .and_then(|name| name.to_str())
        .expect("the store's directory name");
    let mut expire = Command::new(WYRD);
    expire
        .current_dir(store.root.path())
        .env("WYRD_METADATA_BACKEND", "redb")
        .env_remove("RUST_LOG")
        .args([
            "mpu",
            "expire",
            "--upload-id",
            x.as_str(),
            "--data-dir",
            relative,
        ]);
    let (status, stderr) = run_bounded(expire);
    assert_eq!(status.code(), Some(0), "the expiry exits 0:\n{stderr}");
    assert_eq!(
        store.value(&mpu_key(&x)),
        Some(foreign_authorized(&x)),
        "the relative --data-dir named this store"
    );
    let teardown = backquoted_after(&stderr, "run `");
    let probe = backquoted_after(&stderr, "until `");
    let label = between(&stderr, "[store: redb at ", "]");
    assert!(
        Path::new(&label).is_absolute(),
        "the store is named by its absolute path: {label}"
    );
    assert_eq!(
        std::fs::canonicalize(&label).expect("the named store exists"),
        std::fs::canonicalize(store.data_dir().join("meta.redb")).unwrap(),
        "the store named is the store the relative --data-dir resolved to"
    );
    for printed in [&teardown, &probe] {
        assert!(
            printed.contains("--metadata-backend redb --data-dir '/"),
            "a printed command names the backend and the absolute directory: {printed}"
        );
    }

    // Elsewhere, under a backend variable that would send a command without its own flag astray.
    // Under `exec`, so the shell becomes the command and the bound kills the command itself; a
    // redb line starts with the command's name, which `exec` takes.
    let elsewhere = tempfile::tempdir().expect("another working directory");
    let sh = |line: &str| {
        assert!(
            line.starts_with("wyrd "),
            "a redb line is the bare command: {line}"
        );
        let mut command = Command::new("sh");
        command
            .current_dir(elsewhere.path())
            .env("PATH", path_with_wyrd())
            .env("WYRD_METADATA_BACKEND", "no-such-backend")
            .env_remove("RUST_LOG")
            .args(["-c", &format!("exec {line}")]);
        run_bounded(command)
    };
    // The absent answer's own words: the authorized answer quotes the stop condition, not these.
    let gone = format!("upload {x} is absent: no session record mpu:{x}");
    let mut passes = 0;
    loop {
        let (status, said) = sh(&probe);
        if said.contains(&gone) {
            assert_eq!(
                status.code(),
                Some(1),
                "absent is the handled refusal:\n{said}"
            );
            break;
        }
        assert_eq!(
            status.code(),
            Some(0),
            "the printed expiry, run elsewhere, finds X still authorized:\n{said}"
        );
        assert!(
            said.contains("already authorized") && said.contains("nothing written"),
            "{said}"
        );
        assert!(
            passes < CONVERGE_RUNS,
            "X was not ended within {CONVERGE_RUNS} passes"
        );
        let (status, said) = sh(&teardown);
        passes += 1;
        assert!(
            status.success(),
            "the printed one-shot, run elsewhere, runs:\n{said}"
        );
        assert!(
            said.contains(&format!("[store: redb at {label}]")),
            "the pass ran over the store the expiry acted on:\n{said}"
        );
    }

    assert!(passes >= 1, "the delete took a pass of the one-shot");
    assert!(session_gone(&store, &x), "X's records are gone");
    assert_eq!(store.counted(), 0, "X's admission slot is released");
}

/// The first `` `…` `` span after `marker` in `text`.
fn backquoted_after(text: &str, marker: &str) -> String {
    between(text, marker, "`")
}

/// The text between the first `open` in `text` and the next `close` after it.
fn between(text: &str, open: &str, close: &str) -> String {
    let start = text
        .find(open)
        .unwrap_or_else(|| panic!("`{open}` in:\n{text}"))
        + open.len();
    let len = text[start..]
        .find(close)
        .unwrap_or_else(|| panic!("`{close}` after `{open}` in:\n{text}"));
    text[start..start + len].to_owned()
}

/// `PATH` with the built `wyrd`'s directory first, so a printed `wyrd …` line runs this build.
fn path_with_wyrd() -> std::ffi::OsString {
    let bin = Path::new(WYRD).parent().expect("the binary's directory");
    let rest = std::env::var_os("PATH").unwrap_or_default();
    std::env::join_paths(std::iter::once(bin.to_path_buf()).chain(std::env::split_paths(&rest)))
        .expect("a PATH")
}
