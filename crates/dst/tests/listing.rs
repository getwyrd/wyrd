//! Seeded Tier-0 coverage of the object listing (#1328, ADR-0051) under madsim (ADR-0009): the
//! production `Gateway::list_container`, racing writers.
//!
//! A listing page reads a window of a bucket's names and then those objects' records, in one
//! `MetadataStore::get_many`, pairing the answer with the names by position. Each run keeps a few
//! objects that never change beside a few that their writers put, overwrite and delete, while
//! listers walk the bucket, each walk in pages of one, two or three keys or in one page. Every
//! metadata call sleeps a seeded interval, so a delete lands between a window's names and its
//! read of the records (the name is there and its record is absent from the read), and writes
//! land between the pages of one walk.
//!
//! The property, of the pages of a walk taken together: they are in key order, no key twice, list
//! every object that never changed once, with its own size, and list a churned key either not at
//! all or with the size and ETag of one generation of **that key**. An absent record in the middle
//! of a read never moves another key's record into its place, and no page boundary loses or
//! repeats a key.
//!
//! Two demonstrated-red twins run the same seeds through listers whose store breaks the
//! `get_many` contract (the writers keep a sound one). One answers out of position: the listing
//! reports keys with other keys' metadata, which no check can catch, so the positional clause is
//! load-bearing here. The other leaves absent keys out: the listing is refused on the seeds
//! where a delete landed in the window, and never mispairs.
//!
//! Ids are not issued again in these runs, so this does not reach #1244 (a listing reading by
//! id a record another name now owns).
//!
//! Requires `--cfg madsim` (set by `cargo xtask dst`).

#![forbid(unsafe_code)]
#![cfg(madsim)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rand::{Rng, SeedableRng};
use wyrd_chunkstore_fs::FsChunkStore;
use wyrd_coordination_mem::MemCoordination;
use wyrd_gateway_core::{
    ContainerGateway, ContentHash, ListedObject, ListingEntry, ListingRequest, ObjectGateway,
    ResumePoint,
};
use wyrd_metadata_redb::RedbMetadataStore;
use wyrd_server::Gateway;
use wyrd_traits::{CommitOutcome, MetadataStore, Result, ScanPage, WriteBatch};

const CHUNK: usize = 16;
const BUCKET: &str = "bucket";
/// Objects written once, before the race. They sort between the churned keys.
const STABLE: [&str; 4] = ["b", "d", "f", "h"];
/// Keys whose writers put, overwrite and delete them throughout.
const CHURNED: [&str; 3] = ["a", "e", "g"];
/// Generations each churned key goes through.
const ROUNDS: u64 = 6;
const LISTERS: u64 = 2;
/// The page sizes a walk is made in: more than one page for the first three, all of the bucket in
/// one for the last.
const PAGE_SIZES: [usize; 4] = [1, 2, 3, 1_000];
/// The most one metadata call sleeps, and the most a writer or lister pauses between two
/// steps, in milliseconds.
const JITTER_MS: u64 = 5;
const PAUSE_MS: u64 = 12;
const SEEDS: u64 = 40;

/// The length of stable object `index`: below every churned generation's.
fn stable_size(index: usize) -> u64 {
    index as u64 + 1
}

/// The length of generation `round` of churned key `index`. No two objects of a run share a
/// length, so a listed size names the key and the generation it belongs to.
fn churned_size(index: usize, round: u64) -> u64 {
    20 * (index as u64 + 1) + round
}

/// The key that owns an object of `size`.
fn owner_of(size: u64) -> Option<&'static str> {
    if size < 20 {
        STABLE.get(size.checked_sub(1)? as usize).copied()
    } else {
        CHURNED.get((size / 20).checked_sub(1)? as usize).copied()
    }
}

/// How a lister's store breaks the `get_many` contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Defect {
    /// It does not: the store's own answer.
    None,
    /// The right values, each one place on from its key.
    AnswersOutOfPosition,
    /// The values of the keys that are present only.
    LeavesAbsentKeysOut,
}

/// What one run observed.
#[derive(Debug, Default, Clone)]
struct Tally {
    listings: u64,
    /// Listings refused because the store's answer could not be paired with the names.
    refused: u64,
    /// Listed entries whose size is another key's object: the defect.
    foreign: u64,
    /// Listings that left out an object that never changed: the defect.
    stable_missing: u64,
    churned_listed: u64,
    churned_left_out: u64,
    /// Reads of records that found one absent under a name the page of names had: a delete
    /// landed between a listing's two reads.
    absent_at_the_read: u64,
    /// Puts and deletes that have been answered.
    writes: u64,
    /// Walks that had a put or delete answered between their first page and their last.
    written_between_pages: u64,
    /// Every size a churned key was listed with.
    generations: BTreeSet<u64>,
    /// Every `(key, size, ETag)` listed.
    listed: BTreeSet<(String, u64, Option<String>)>,
    /// The ETag each put answered, by the size it wrote.
    etags: BTreeMap<u64, String>,
}

impl Tally {
    fn add(&mut self, other: &Self) {
        self.listings += other.listings;
        self.refused += other.refused;
        self.foreign += other.foreign;
        self.stable_missing += other.stable_missing;
        self.churned_listed += other.churned_listed;
        self.churned_left_out += other.churned_left_out;
        self.absent_at_the_read += other.absent_at_the_read;
        self.writes += other.writes;
        self.written_between_pages += other.written_between_pages;
        self.generations.extend(&other.generations);
    }
}

type Shared = Arc<Mutex<Tally>>;

/// Redb, with a seeded sleep before every call. Its `get_many` is one wait and then redb's own
/// `get_many`: one cut, as on every store.
struct Jittered {
    inner: Arc<RedbMetadataStore>,
    rng: Mutex<rand_chacha::ChaCha8Rng>,
}

impl Jittered {
    fn new(inner: Arc<RedbMetadataStore>, seed: u64) -> Self {
        Self {
            inner,
            rng: Mutex::new(rand_chacha::ChaCha8Rng::seed_from_u64(seed)),
        }
    }

    async fn jitter(&self) {
        let ms = self.rng.lock().unwrap().next_u64() % (JITTER_MS + 1);
        madsim::time::sleep(Duration::from_millis(ms)).await;
    }
}

#[async_trait::async_trait]
impl MetadataStore for Jittered {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.jitter().await;
        self.inner.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        self.jitter().await;
        self.inner.get_many(keys).await
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.jitter().await;
        self.inner.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.jitter().await;
        self.inner.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.jitter().await;
        self.inner.commit(batch).await
    }
}

/// A lister's store: [`Jittered`], counting the record reads that found a record absent, and
/// breaking the `get_many` contract as `defect` says. The count is taken from the store's own
/// answer, before the defect is applied.
struct Listed {
    store: Jittered,
    defect: Defect,
    tally: Shared,
}

#[async_trait::async_trait]
impl MetadataStore for Listed {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.store.get(key).await
    }

    async fn get_many(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        let mut answer = self.store.get_many(keys).await?;
        if answer.iter().any(Option::is_none) {
            self.tally.lock().unwrap().absent_at_the_read += 1;
        }
        match self.defect {
            Defect::None => {}
            Defect::AnswersOutOfPosition => answer.rotate_right(1),
            Defect::LeavesAbsentKeysOut => answer.retain(Option::is_some),
        }
        Ok(answer)
    }

    async fn scan(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.store.scan(prefix).await
    }

    async fn scan_page(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<ScanPage> {
        self.store.scan_page(prefix, after, limit).await
    }

    async fn commit(&self, batch: WriteBatch) -> Result<CommitOutcome> {
        self.store.commit(batch).await
    }
}

type Writing = Gateway<Jittered, FsChunkStore, MemCoordination>;
type Listing = Gateway<Listed, FsChunkStore, MemCoordination>;

/// Write an object of `size` bytes under `key`, and note the ETag the put answered.
async fn put(gateway: &Writing, key: &str, size: u64, tally: &Shared) {
    let bytes = Bytes::from(vec![b'x'; size as usize]);
    let body = futures_util::stream::iter([Ok(bytes)]);
    let etag = gateway
        .put_object_streaming(
            &format!("{BUCKET}/{key}"),
            body,
            size,
            ContentHash::Unverified,
            None,
        )
        .await
        .unwrap_or_else(|err| panic!("put {key} ({size} bytes): {err}"));
    let mut tally = tally.lock().unwrap();
    tally.etags.insert(size, etag);
    tally.writes += 1;
}

/// The writer of churned key `index`: each round it puts a new generation, then, two rounds in
/// three, deletes it, so the next put is sometimes a create and sometimes an overwrite.
async fn churn(gateway: Arc<Writing>, index: usize, seed: u64, tally: Shared) {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(seed ^ (0x1328 + index as u64));
    let key = CHURNED[index];
    for round in 0..ROUNDS {
        madsim::time::sleep(Duration::from_millis(rng.next_u64() % PAUSE_MS)).await;
        put(&gateway, key, churned_size(index, round), &tally).await;
        madsim::time::sleep(Duration::from_millis(rng.next_u64() % PAUSE_MS)).await;
        if round % 3 != 2 {
            let removed = gateway
                .delete_object(&format!("{BUCKET}/{key}"))
                .await
                .unwrap_or_else(|err| panic!("delete {key}: {err}"));
            assert!(
                removed,
                "{key} was there to delete: only this task writes it"
            );
            tally.lock().unwrap().writes += 1;
        }
    }
}

/// The pages of the bucket at `size` keys each, from the first to the last, each asked for after
/// the last key of the one before: their objects, in the order listed.
async fn walk(gateway: &Listing, size: usize, tally: &Shared) -> Result<Vec<ListedObject>> {
    let mut listed: Vec<ListedObject> = Vec::new();
    let mut written = None;
    loop {
        let after = listed.last().map(|object| object.key.clone());
        let request = ListingRequest {
            after: after.as_deref().map(ResumePoint::Name),
            limit: size,
            ..Default::default()
        };
        let page = gateway.list_container(BUCKET, request).await?;
        let page = page.expect("the bucket exists");
        assert!(
            page.entries.len() == size || (page.entries.len() < size && !page.more),
            "a page is full unless it is the last: {page:?} at {size} keys"
        );
        listed.extend(page.entries.into_iter().map(|entry| match entry {
            ListingEntry::Object(object) => object,
            ListingEntry::Group(name) => panic!("nothing was rolled up, and yet {name}"),
        }));
        let mut tally = tally.lock().unwrap();
        let first = *written.get_or_insert(tally.writes);
        if !page.more {
            tally.written_between_pages += u64::from(tally.writes > first);
            return Ok(listed);
        }
    }
}

/// Judge one listing, the pages of a walk together, against what its keys can hold.
fn judge(listed: &[ListedObject], tally: &mut Tally) {
    tally.listings += 1;
    assert!(
        listed.windows(2).all(|pair| pair[0].key < pair[1].key),
        "a listing is in key order, each key once: {listed:?}"
    );
    for object in listed {
        assert!(
            STABLE.contains(&object.key.as_str()) || CHURNED.contains(&object.key.as_str()),
            "a key nobody wrote: {object:?}"
        );
        if owner_of(object.size) != Some(object.key.as_str()) {
            tally.foreign += 1;
        }
        if CHURNED.contains(&object.key.as_str()) {
            tally.generations.insert(object.size);
        }
        tally
            .listed
            .insert((object.key.clone(), object.size, object.etag.clone()));
    }
    for (index, key) in STABLE.iter().enumerate() {
        let size = listed
            .iter()
            .find(|object| object.key == *key)
            .map(|o| o.size);
        if size != Some(stable_size(index)) {
            tally.stable_missing += 1;
        }
    }
    for key in CHURNED {
        if listed.iter().any(|object| object.key == key) {
            tally.churned_listed += 1;
        } else {
            tally.churned_left_out += 1;
        }
    }
}

/// A lister: walks of the bucket until the writers are done, each at a seeded page size and judged.
async fn list(gateway: Arc<Listing>, salt: u64, seed: u64, tally: Shared, done: Arc<AtomicBool>) {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(seed ^ (0x715 + salt));
    while !done.load(Ordering::SeqCst) {
        madsim::time::sleep(Duration::from_millis(rng.next_u64() % PAUSE_MS)).await;
        let size = PAGE_SIZES[(rng.next_u64() % PAGE_SIZES.len() as u64) as usize];
        match walk(&gateway, size, &tally).await {
            Ok(listed) => judge(&listed, &mut tally.lock().unwrap()),
            // The length check of `metadata::values_at`: the only refusal a listing may meet.
            Err(refused) if refused.to_string().contains("refused rather than paired") => {
                tally.lock().unwrap().refused += 1;
            }
            Err(other) => panic!("a listing failed: {other}"),
        }
    }
}

/// One run at the current seed: the stable objects written, then the writers and the listers
/// together. The listers' store has `defect`; the writers' never does.
async fn run(defect: Defect) -> Tally {
    let seed = madsim::runtime::Handle::current().seed();
    let dir = tempfile::tempdir().expect("temp dir");
    let redb = Arc::new(RedbMetadataStore::in_memory().expect("redb"));
    let tally: Shared = Arc::default();
    let done = Arc::new(AtomicBool::new(false));

    let writing = Arc::new(
        Gateway::new(
            Jittered::new(Arc::clone(&redb), seed),
            FsChunkStore::open(dir.path().join("chunks")).expect("fs store"),
            MemCoordination::new(),
        )
        .with_chunk_size(CHUNK),
    );
    writing
        .create_container(BUCKET)
        .await
        .expect("create the bucket");
    for (index, key) in STABLE.iter().enumerate() {
        put(&writing, key, stable_size(index), &tally).await;
    }

    let mut writers = Vec::new();
    for index in 0..CHURNED.len() {
        writers.push(madsim::task::spawn(churn(
            Arc::clone(&writing),
            index,
            seed,
            Arc::clone(&tally),
        )));
    }
    let mut listers = Vec::new();
    for lister in 0..LISTERS {
        // A second gateway over the same metadata, as a second gateway process is. It only
        // lists, so its chunk store is never read.
        let listing = Arc::new(Gateway::new(
            Listed {
                store: Jittered::new(Arc::clone(&redb), seed ^ (0xD00D + lister)),
                defect,
                tally: Arc::clone(&tally),
            },
            FsChunkStore::open(dir.path().join(format!("lister-{lister}"))).expect("fs store"),
            MemCoordination::new(),
        ));
        listers.push(madsim::task::spawn(list(
            listing,
            lister,
            seed,
            Arc::clone(&tally),
            Arc::clone(&done),
        )));
    }
    for writer in writers {
        writer.await.unwrap();
    }
    done.store(true, Ordering::SeqCst);
    for lister in listers {
        lister.await.unwrap();
    }
    let tally = tally.lock().unwrap().clone();
    tally
}

/// What every run over a sound store must show.
fn assert_each_key_listed_with_its_own_object(tally: &Tally, at: &str) {
    assert_eq!(
        tally.foreign, 0,
        "{at}: a key was listed with another key's object: {tally:?}"
    );
    assert_eq!(
        tally.stable_missing, 0,
        "{at}: an object that never changed was left out or listed wrong: {tally:?}"
    );
    assert_eq!(tally.refused, 0, "{at}: a listing was refused: {tally:?}");
    for (key, size, etag) in &tally.listed {
        assert_eq!(
            etag.as_ref(),
            tally.etags.get(size),
            "{at}: {key} was listed at {size} bytes with an ETag its put did not answer"
        );
    }
}

fn run_at(seed: u64, defect: Defect) -> Tally {
    madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default())
        .block_on(run(defect))
}

/// **The property, seeded** (`cargo xtask dst` sweeps the seeds).
#[madsim::test]
async fn a_listing_racing_writers_lists_each_key_with_its_own_object() {
    let tally = run(Defect::None).await;
    assert_each_key_listed_with_its_own_object(&tally, "this seed");
}

/// **Not vacuous**, over a fixed sweep. The sound runs hold the property on every seed and
/// reach what it is about: a delete landing between a listing's names and its read of their
/// records, writes landing between the pages of a walk, churned keys both listed and left out, and
/// several generations of them. On the same seeds a store answering out of position gets keys
/// listed with other keys' objects, and a store leaving absent keys out gets its listings refused
/// and nothing mispaired.
#[test]
fn the_listing_race_reaches_its_window_and_both_broken_stores_show() {
    let mut sound = Tally::default();
    let mut out_of_position = Tally::default();
    let mut short = Tally::default();
    for seed in 0..SEEDS {
        let run = run_at(seed, Defect::None);
        assert_each_key_listed_with_its_own_object(&run, &format!("seed {seed}"));
        sound.add(&run);
        out_of_position.add(&run_at(seed, Defect::AnswersOutOfPosition));
        let run = run_at(seed, Defect::LeavesAbsentKeysOut);
        assert_eq!(
            (run.foreign, run.stable_missing),
            (0, 0),
            "seed {seed}: a short answer was paired with the names: {run:?}"
        );
        short.add(&run);
    }
    assert!(
        sound.absent_at_the_read > 0,
        "no delete landed between a listing's names and its read of the records in {SEEDS} seeds \
         ({sound:?})"
    );
    assert!(
        sound.written_between_pages > 0,
        "no write landed between the pages of a walk in {SEEDS} seeds ({sound:?})"
    );
    assert!(
        sound.churned_listed > 0 && sound.churned_left_out > 0,
        "the listings must both list the churned keys and leave them out ({sound:?})"
    );
    assert!(
        sound.generations.len() > CHURNED.len(),
        "the listings saw one generation a key at most ({sound:?})"
    );
    assert!(
        out_of_position.foreign > 0,
        "a store answering out of position never got a key listed with another key's object in \
         {SEEDS} seeds: the race does not show the positional clause ({out_of_position:?})"
    );
    assert!(
        short.refused > 0,
        "a store leaving absent keys out never got a listing refused in {SEEDS} seeds \
         ({short:?})"
    );
}
