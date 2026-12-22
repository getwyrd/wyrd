//! Seeded deterministic coverage of the smoke lifecycle (Tier 0, AGENTS.md "Test fidelity": a
//! destructive path lands with seeded deterministic coverage; ADR-0009).
//!
//! The run's PUT and DELETE lifecycle ([`Smoke`]) is driven through its one seam to the endpoint
//! ([`Endpoint`]) by [`Sim`]: an in-memory bucket that answers every request as a conforming
//! endpoint would, except one, chosen by seed, which it answers wrongly, ambiguously, or not at
//! all, and whose effect it may apply, skip, or overdo. Nothing here waits: every answer is
//! ready when asked, so a whole run completes on one poll, with no runtime, no clock and no
//! socket, and a seed replays it exactly. The loopback tests (`tests/smoke_loopback.rs`) run the
//! same lifecycle over the wire against a real gateway; this is the search of the fault space
//! they can only sample.
//!
//! Each seed draws how many sweeps the run asks for, whether a fault is injected, at which
//! request, and which fault that request can take, and runs against two profiles: the one the
//! tool ships, and [`REFUSING`], a test-local one. The run probes only the operations its profile
//! declares unsupported, and the shipped profile declares none since #766 served `CopyObject`, so
//! only a run against [`REFUSING`] covers the probes. The properties, checked on every request
//! and at the end:
//!
//! * **Record before write.** A PUT, and a probe that names a key, is sent only once its key is
//!   in the run's record ([`Endpoint::witness`] shows the endpoint the record before every
//!   request).
//! * **Forget only on proven absence.** A key leaves the record only after the last request that
//!   named it was a `HEAD` answered `404` with no body; and no key the bucket holds under the run
//!   prefix is ever missing from the record, an ambiguous outcome (a write whose answer never
//!   came, or was cut, or lied) included.
//! * **Stop on failure.** A run with a fault never passes: an answer that never came, or was cut
//!   with nothing wrong in what arrived, is INCONCLUSIVE, and every other fault FAIL, as the
//!   binary's own report (`Report::write`) decides it. It stops there: no PUT or DELETE is sent
//!   after the faulted request; an answer its own row already judges (none at all, a 5xx, a
//!   wrong status, byte or tag) is the run's last request; and after one that looks right or was
//!   cut, the last request is a read of a key it named (a GET of a PUT that answered and never
//!   stored, the follow-up `HEAD`s of a delete that answered and did not delete, the `HEAD` of a
//!   key a refused probe created) or, after a probe, the listing of the probe bucket.
//! * **Buckets.** A probe bucket a refused `CreateBucket` created is reported as left in place.
//! * **Touch only what it wrote.** Every request that names a key names one under the run
//!   prefix, and a key outside it is never changed.
//! * **A clean run cleans up.** With no fault, the run passes and leaves nothing: the record is
//!   empty and nothing is under the run prefix.
//!
//! `WYRD_VALIDATE_SIM_SEED=<n>` replays one seed; `WYRD_VALIDATE_SIM_SEEDS=<n>` sweeps `n` seeds
//! from 0 (default [`SEEDS`]). Every failure names its seed.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures_util::FutureExt as _;

use super::{End, Endpoint, ListForm, ProbeBucket, Report, Selected, Smoke, Source};
use crate::matrix::{
    self, Arrived, Body, DeclaredCode, DeleteResult, Expected, Listed, Operation, Profile,
    Response, Row, VersionRange,
};
use crate::payload::Payload;
use crate::s3::{ErrorCode, Probe};
use crate::{EXIT_FAIL, EXIT_INCONCLUSIVE, EXIT_OK};

/// Seeds a default sweep runs.
const SEEDS: u64 = 2000;

/// The run prefix every simulated run writes under.
const PREFIX: &str = "sim-run/";

/// A key outside the run prefix, there before the run, which it must never change.
const OUTSIDE: &str = "elsewhere/keep";

/// The bytes of a key there before the run, under its prefix, which it must never change.
const FOREIGN_BYTES: &[u8] = b"another writer's";

/// The object sizes each sweep writes: the empty object, one byte, and two that take a range.
const SIZES: [u64; 4] = [0, 1, 17, 4096];

/// SplitMix64: a seed's whole stream of draws, with no dependency and no state beyond a word.
struct Draws(u64);

impl Draws {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// What a request was, for the log and the stop property.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Put,
    Get,
    Head,
    Range,
    IfNoneMatch,
    List,
    Probe,
    DeleteOne,
    DeleteMany,
    /// A listing of the probe bucket, after the refused `CreateBucket`.
    ProbeBucket,
}

impl Kind {
    fn writes(self) -> bool {
        matches!(self, Self::Put | Self::DeleteOne | Self::DeleteMany)
    }

    fn reads(self) -> bool {
        matches!(
            self,
            Self::Get | Self::Head | Self::Range | Self::IfNoneMatch
        )
    }
}

/// One request the run sent, and the keys it named.
#[derive(Debug, Clone)]
struct Sent {
    kind: Kind,
    keys: Vec<String>,
}

/// What a faulted request's answer is instead of the right one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Says {
    /// The right answer: the fault, if any, is in the effect.
    Right,
    /// No head arrived.
    Nothing,
    /// `500 InternalError`.
    ServerError,
    /// The head arrived, and then the connection was cut half way through the body.
    Cut,
    /// `404` with no body, to a read of a key that exists.
    NotFound,
    /// One byte of the object's body flipped.
    WrongByte,
    /// `200`, to a `HEAD` of a key that does not exist; a listing, of a bucket that does not.
    Exists,
    /// `200` with no body, to a probe the profile declares refused.
    Accepted,
    /// A PUT answered `200` before its request body had ended.
    Early,
    /// A PUT answered with a weak entity-tag.
    WeakTag,
}

/// What a faulted request does to the bucket instead of what it asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Does {
    /// What it asked: a PUT stores, a delete deletes, a probe changes nothing.
    Asked,
    /// Nothing: a PUT stores nothing, a delete deletes nothing.
    Nothing,
    /// A bulk delete deletes its first key only.
    FirstOnly,
    /// A probe that names a key creates it; a `CreateBucket` probe creates its bucket.
    Creates,
}

type Fault = (Says, Does);

/// The fault injected, where, and the keys its request named.
#[derive(Debug, Clone)]
struct Injected {
    index: usize,
    fault: Fault,
    sent: Sent,
}

#[derive(Default)]
struct State {
    /// The bucket: key to (bytes, entity-tag).
    bucket: BTreeMap<String, (Vec<u8>, String)>,
    /// Whether the probe bucket exists.
    probe_bucket: bool,
    /// A key under the run prefix that was there before the run and that the listing before
    /// any write missed: not the run's, so never in its record.
    foreign: Option<String>,
    tags: u64,
    /// The run's record, as last witnessed.
    record: BTreeSet<String>,
    /// Keys whose last request was a `HEAD` answered `404` with no body.
    headed: BTreeSet<String>,
    /// Keys whose last two requests were such a `HEAD` and then a GET answered `404 NoSuchKey`
    /// with no body: proved gone.
    proved: BTreeSet<String>,
    log: Vec<Sent>,
    /// The index of the request to fault, and the draw that picks its fault.
    fault_at: Option<(usize, u64)>,
    injected: Option<Injected>,
    breaches: Vec<String>,
}

/// An in-memory bucket behind the smoke lifecycle's [`Endpoint`] seam, with one fault by seed.
struct Sim {
    profile: &'static Profile,
    state: RefCell<State>,
}

impl Sim {
    fn new(profile: &'static Profile, fault_at: Option<(usize, u64)>) -> Self {
        let mut state = State {
            fault_at,
            ..State::default()
        };
        state.bucket.insert(
            OUTSIDE.to_owned(),
            (b"not the run's".to_vec(), "\"outside\"".to_owned()),
        );
        Self {
            profile,
            state: RefCell::new(state),
        }
    }

    /// Log a request; the fault's draw if this is the request to fault.
    fn sent(&self, kind: Kind, keys: &[&str]) -> Option<u64> {
        let mut state = self.state.borrow_mut();
        for key in keys {
            if !key.starts_with(PREFIX) {
                state
                    .breaches
                    .push(format!("{kind:?} named {key:?}, outside the run prefix"));
            }
        }
        let sent = Sent {
            kind,
            keys: keys.iter().map(|key| (*key).to_owned()).collect(),
        };
        // A request that names a key ends whatever its last `HEAD` and GET proved.
        for key in keys {
            state.headed.remove(*key);
            state.proved.remove(*key);
        }
        let index = state.log.len();
        state.log.push(sent);
        match state.fault_at {
            Some((at, draw)) if at == index => Some(draw),
            _ => None,
        }
    }

    /// The request that could create `key` was sent: it must already be recorded.
    fn may_create(&self, kind: Kind, key: &str) {
        let mut state = self.state.borrow_mut();
        if !state.record.contains(key) {
            state.breaches.push(format!(
                "{kind:?} of {key:?} sent before the key was recorded"
            ));
        }
    }

    /// Pick the fault from `faults` by `draw`, and note it.
    fn inject(&self, draw: u64, faults: &[Fault]) -> Fault {
        let fault = faults[(draw % faults.len() as u64) as usize];
        let mut state = self.state.borrow_mut();
        let index = state.log.len() - 1;
        let sent = state.log[index].clone();
        state.injected = Some(Injected { index, fault, sent });
        fault
    }

    fn next_tag(&self) -> String {
        let mut state = self.state.borrow_mut();
        state.tags += 1;
        format!("\"sim-{}\"", state.tags)
    }

    fn object(&self, key: &str) -> Option<(Vec<u8>, String)> {
        self.state.borrow().bucket.get(key).cloned()
    }

    /// The object's whole GET, `200`, or `404 NoSuchKey`.
    fn whole(&self, key: &str) -> Response {
        match self.object(key) {
            Some((bytes, tag)) => {
                let mut response = Response::new(200).with_etag(&tag);
                response.content_length = Some(bytes.len() as u64);
                response.body = Body::Bytes(bytes);
                response
            }
            None => error(404, "NoSuchKey"),
        }
    }

    /// The answer a read gives under `draw`'s fault, if it has one.
    fn read(&self, draw: Option<u64>, right: Response) -> matrix::Answer {
        let Some(draw) = draw else {
            return matrix::Answer::Response(right);
        };
        let mut faults = vec![
            (Says::Nothing, Does::Asked),
            (Says::ServerError, Does::Asked),
            (Says::Cut, Does::Asked),
        ];
        if right.status != 404 {
            faults.push((Says::NotFound, Does::Asked));
        }
        if matches!(&right.body, Body::Bytes(bytes) if !bytes.is_empty()) {
            faults.push((Says::WrongByte, Does::Asked));
        }
        let (says, _) = self.inject(draw, &faults);
        answer(says, right)
    }
}

/// An S3 `<Error>` answer with `code`, as the client reports one read whole: the code, and no
/// body beside it (`observe::of_answer`).
fn error(status: u16, code: &str) -> Response {
    Response::new(status).with_error_code(ErrorCode::Code(code.to_owned()))
}

/// `right`, as `says` makes it.
fn answer(says: Says, right: Response) -> matrix::Answer {
    let response = match says {
        Says::Right | Says::Early | Says::WeakTag => right,
        Says::Nothing => {
            return matrix::Answer::NoAnswer {
                why: "simulated: no head before the deadline".to_owned(),
            }
        }
        Says::ServerError => error(500, "InternalError"),
        Says::Cut => {
            let mut response = right;
            let why = "simulated: the connection closed mid-body".to_owned();
            response.body = match response.body {
                Body::Bytes(bytes) => Body::Cut {
                    arrived: Arrived::Bytes(bytes[..bytes.len() / 2].to_vec()),
                    why,
                },
                _ => Body::Cut {
                    arrived: Arrived::Count(0),
                    why,
                },
            };
            response
        }
        Says::NotFound => Response::new(404),
        Says::WrongByte => {
            let mut response = right;
            if let Body::Bytes(bytes) = &mut response.body {
                bytes[0] ^= 0x01;
            }
            response
        }
        Says::Exists => {
            let mut response = Response::new(200).with_etag("\"sim-ghost\"");
            response.content_length = Some(0);
            response
        }
        Says::Accepted => Response::new(200),
    };
    matrix::Answer::Response(response)
}

/// The key a probe names, if it names one.
fn named(probe: &Probe) -> Option<&str> {
    super::probe_key(probe)
}

impl Endpoint for Sim {
    fn witness(&self, record: &BTreeSet<String>) {
        let mut state = self.state.borrow_mut();
        let forgotten: Vec<String> = state.record.difference(record).cloned().collect();
        for key in forgotten {
            if !state.proved.contains(&key) {
                state.breaches.push(format!(
                    "{key:?} left the record with no HEAD and GET proving it gone as its last \
                     requests"
                ));
            }
        }
        let unrecorded: Vec<String> = state
            .bucket
            .keys()
            .filter(|key| {
                key.starts_with(PREFIX)
                    && !record.contains(*key)
                    && state.foreign.as_deref() != Some(key.as_str())
            })
            .cloned()
            .collect();
        for key in unrecorded {
            state.breaches.push(format!(
                "{key:?} is in the bucket and not in the run's record"
            ));
        }
        state.record.clone_from(record);
    }

    async fn put(&self, key: &str, payload: &Payload) -> (matrix::Answer, bool, Option<String>) {
        self.may_create(Kind::Put, key);
        let draw = self.sent(Kind::Put, &[key]);
        let bytes: Vec<u8> = payload.pieces().flatten().collect();
        let tag = self.next_tag();
        let (says, does) = match draw {
            None => (Says::Right, Does::Asked),
            Some(draw) => self.inject(
                draw,
                &[
                    (Says::Nothing, Does::Asked),
                    (Says::Nothing, Does::Nothing),
                    (Says::ServerError, Does::Asked),
                    (Says::ServerError, Does::Nothing),
                    (Says::Cut, Does::Asked),
                    (Says::Right, Does::Nothing),
                    (Says::Early, Does::Asked),
                    (Says::WeakTag, Does::Asked),
                ],
            ),
        };
        if does == Does::Asked {
            self.state
                .borrow_mut()
                .bucket
                .insert(key.to_owned(), (bytes, tag.clone()));
        }
        let tag = if says == Says::WeakTag {
            format!("W/{tag}")
        } else {
            tag
        };
        let right = Response::new(200).with_etag(&tag);
        let etag = right.etag.clone();
        (answer(says, right), says != Says::Early, etag)
    }

    async fn get(&self, key: &str, _most: u64) -> matrix::Answer {
        let headed = self.state.borrow().headed.contains(key);
        let draw = self.sent(Kind::Get, &[key]);
        let right = self.whole(key);
        let answered = match draw {
            // A key that is gone may still be served on this read path: a stale cache, say.
            Some(draw) if right.status == 404 => {
                let faults = [
                    (Says::Nothing, Does::Asked),
                    (Says::ServerError, Does::Asked),
                    (Says::Cut, Does::Asked),
                    (Says::Exists, Does::Asked),
                ];
                let (says, _) = self.inject(draw, &faults);
                answer(says, right)
            }
            _ => self.read(draw, right),
        };
        let gone = matches!(
            &answered,
            matrix::Answer::Response(Response {
                status: 404,
                error_code: Some(ErrorCode::Code(code)),
                body: Body::Empty,
                ..
            }) if code == "NoSuchKey"
        );
        if headed && gone {
            self.state.borrow_mut().proved.insert(key.to_owned());
        }
        answered
    }

    async fn head(&self, key: &str) -> matrix::Answer {
        let draw = self.sent(Kind::Head, &[key]);
        let right = match self.object(key) {
            Some((bytes, tag)) => {
                let mut response = Response::new(200).with_etag(&tag);
                response.content_length = Some(bytes.len() as u64);
                response
            }
            None => Response::new(404),
        };
        let absent = right.status == 404;
        let answered = match draw {
            Some(draw) if absent => {
                let faults = [
                    (Says::Nothing, Does::Asked),
                    (Says::ServerError, Does::Asked),
                    (Says::Cut, Does::Asked),
                    (Says::Exists, Does::Asked),
                ];
                let (says, _) = self.inject(draw, &faults);
                answer(says, right)
            }
            _ => self.read(draw, right),
        };
        let clean_404 = matches!(
            &answered,
            matrix::Answer::Response(Response {
                status: 404,
                body: Body::Empty,
                ..
            })
        );
        if clean_404 {
            self.state.borrow_mut().headed.insert(key.to_owned());
        }
        answered
    }

    async fn get_range(&self, key: &str, first: u64, last: u64) -> matrix::Answer {
        let draw = self.sent(Kind::Range, &[key]);
        let right = match self.object(key) {
            Some((bytes, tag)) => {
                let size = bytes.len() as u64;
                let mut response = Response::new(206).with_etag(&tag);
                response.content_range = Some(format!("bytes {first}-{last}/{size}"));
                response.content_length = Some(last - first + 1);
                response.body = Body::Bytes(bytes[first as usize..=last as usize].to_vec());
                response
            }
            None => error(404, "NoSuchKey"),
        };
        self.read(draw, right)
    }

    async fn get_if_none_match(&self, key: &str, tag: &str, _most: u64) -> matrix::Answer {
        let draw = self.sent(Kind::IfNoneMatch, &[key]);
        let right = match self.object(key) {
            Some((_, held)) if held == tag => Response::new(304).with_etag(&held),
            _ => self.whole(key),
        };
        self.read(draw, right)
    }

    async fn listing(&self, _form: ListForm, prefix: &str, _expected: &[Listed]) -> matrix::Answer {
        let draw = self.sent(Kind::List, &[]);
        let entries: Vec<Listed> = self
            .state
            .borrow()
            .bucket
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, (bytes, _))| Listed {
                key: key.clone(),
                size: bytes.len() as u64,
            })
            .collect();
        let mut right = Response::new(200);
        right.body = Body::Listing(entries.clone());
        let Some(draw) = draw else {
            return matrix::Answer::Response(right);
        };
        // A listing has one fault of its own: a key no one wrote.
        let faults = [
            (Says::Nothing, Does::Asked),
            (Says::ServerError, Does::Asked),
            (Says::Cut, Does::Asked),
            (Says::WrongByte, Does::Asked),
        ];
        match self.inject(draw, &faults) {
            (Says::WrongByte, _) => {
                let mut wrong = entries;
                wrong.push(Listed {
                    key: format!("{prefix}never-written"),
                    size: 1,
                });
                right.body = Body::Listing(wrong);
                matrix::Answer::Response(right)
            }
            (says, _) => answer(says, right),
        }
    }

    async fn probe(&self, probe: &Probe) -> matrix::Answer {
        let key = named(probe);
        if let Some(key) = key {
            self.may_create(Kind::Probe, key);
        }
        let draw = self.sent(Kind::Probe, key.as_slice());
        let operation = super::operation_of(probe);
        let right = match self.profile.row(operation).map(|row| row.expected) {
            Some(Expected::Unsupported {
                status,
                code: DeclaredCode::Code(code),
                ..
            }) => error(status, code),
            Some(Expected::Unsupported { status, .. }) => Response::new(status),
            _ => Response::new(200),
        };
        let Some(draw) = draw else {
            return matrix::Answer::Response(right);
        };
        let mut faults = vec![
            (Says::Nothing, Does::Asked),
            (Says::ServerError, Does::Asked),
            (Says::Cut, Does::Asked),
            (Says::Accepted, Does::Asked),
        ];
        let creates_bucket = matches!(probe, Probe::CreateBucket { .. });
        if key.is_some() || creates_bucket {
            faults.extend([
                (Says::Right, Does::Creates),
                (Says::Nothing, Does::Creates),
                (Says::Accepted, Does::Creates),
            ]);
        }
        let (says, does) = self.inject(draw, &faults);
        if does == Does::Creates {
            if let Some(key) = key {
                let tag = self.next_tag();
                self.state.borrow_mut().bucket.insert(
                    key.to_owned(),
                    (b"created by a refused probe".to_vec(), tag),
                );
            }
            if creates_bucket {
                self.state.borrow_mut().probe_bucket = true;
            }
        }
        answer(says, right)
    }

    async fn probe_bucket(&self, _probe: &str) -> ProbeBucket {
        let draw = self.sent(Kind::ProbeBucket, &[]);
        let exists = self.state.borrow().probe_bucket;
        let right = if exists {
            ProbeBucket::Exists("simulated: a listing of the probe bucket".to_owned())
        } else {
            ProbeBucket::Absent
        };
        let Some(draw) = draw else {
            return right;
        };
        let mut faults = vec![
            (Says::Nothing, Does::Asked),
            (Says::ServerError, Does::Asked),
        ];
        if !exists {
            faults.push((Says::Exists, Does::Asked));
        }
        match self.inject(draw, &faults) {
            (Says::Exists, _) => ProbeBucket::Exists(
                "simulated: a listing of a bucket that does not exist".to_owned(),
            ),
            (Says::Nothing, _) => ProbeBucket::Unproved("simulated: no answer".to_owned()),
            _ => ProbeBucket::Protocol("simulated: 500 InternalError".to_owned()),
        }
    }

    async fn delete_one(&self, key: &str) -> matrix::Answer {
        let draw = self.sent(Kind::DeleteOne, &[key]);
        let (says, does) = match draw {
            None => (Says::Right, Does::Asked),
            Some(draw) => self.inject(
                draw,
                &[
                    (Says::Nothing, Does::Asked),
                    (Says::Nothing, Does::Nothing),
                    (Says::ServerError, Does::Nothing),
                    (Says::Cut, Does::Asked),
                    (Says::Right, Does::Nothing),
                ],
            ),
        };
        if does == Does::Asked {
            self.state.borrow_mut().bucket.remove(key);
        }
        answer(says, Response::new(204))
    }

    async fn delete_many(&self, keys: &[String]) -> matrix::Answer {
        let named: Vec<&str> = keys.iter().map(String::as_str).collect();
        let draw = self.sent(Kind::DeleteMany, &named);
        let mut faults = vec![
            (Says::Nothing, Does::Asked),
            (Says::Nothing, Does::Nothing),
            (Says::ServerError, Does::Nothing),
            (Says::Cut, Does::Asked),
            (Says::Right, Does::Nothing),
        ];
        if keys.len() >= 2 {
            faults.push((Says::Right, Does::FirstOnly));
        }
        let (says, does) = match draw {
            None => (Says::Right, Does::Asked),
            Some(draw) => self.inject(draw, &faults),
        };
        {
            let mut state = self.state.borrow_mut();
            let gone = match does {
                Does::Asked => keys.len(),
                Does::FirstOnly => 1,
                Does::Nothing | Does::Creates => 0,
            };
            for key in &keys[..gone] {
                state.bucket.remove(key);
            }
        }
        let mut right = Response::new(200);
        right.body = Body::DeleteResult(DeleteResult {
            deleted: keys.to_vec(),
            errors: Vec::new(),
        });
        answer(says, right)
    }
}

/// What one simulated run showed.
struct Outcomes {
    sweeps_asked: u64,
    stopped: bool,
    /// The exit status the binary's report gives the run (`Report::write`).
    status: u8,
    /// That report, stdout then stderr.
    report: String,
    left: BTreeSet<String>,
    state: State,
}

/// The profile the tool ships for an untagged build.
fn profile() -> &'static Profile {
    matrix::select_reported(matrix::PROFILES, "0.0.0+git.0123abc").expect("a profile")
}

const REFUSING_ROWS: &[Row] = &[
    Row::required(Operation::PutObject, "test"),
    Row::required(Operation::GetObject, "test"),
    Row::required(Operation::GetObjectRanged, "test"),
    Row::required(Operation::GetObjectIfNoneMatchHit, "test"),
    Row::required(Operation::GetObjectIfNoneMatchMiss, "test"),
    Row::required(Operation::HeadObject, "test"),
    Row::required(Operation::DeleteObject, "test"),
    Row::required(Operation::DeleteObjects, "test"),
    Row::required(Operation::ListObjectsV2, "test"),
    Row::required(Operation::ListObjects, "test"),
    Row::unsupported(
        Operation::CopyObject,
        766,
        501,
        DeclaredCode::Code("NotImplemented"),
        "test",
    ),
    Row::unsupported(
        Operation::CreateBucket,
        511,
        400,
        DeclaredCode::Code("InvalidRequest"),
        "test",
    ),
];

/// A profile that refuses two operations: `CopyObject`, whose probe names a key, and
/// `CreateBucket`, whose probe names a bucket. A run against it sends every kind of request
/// there is.
static REFUSING: Profile = Profile::new(
    "refusing",
    VersionRange {
        from: None,
        below: None,
    },
    REFUSING_ROWS,
);

/// Run up to `sweeps` sweeps of the real lifecycle, judged by `profile`, against a [`Sim`]
/// faulting `fault_at`.
fn simulate(
    profile: &'static Profile,
    seed: u64,
    sweeps: u64,
    fault_at: Option<(usize, u64)>,
) -> Outcomes {
    simulate_with(profile, seed, sweeps, fault_at, None)
}

/// [`simulate`], with `foreign` in the bucket before the run: a key under the run prefix the
/// listing before any write missed.
fn simulate_with(
    profile: &'static Profile,
    seed: u64,
    sweeps: u64,
    fault_at: Option<(usize, u64)>,
    foreign: Option<&str>,
) -> Outcomes {
    let endpoint = Sim::new(profile, fault_at);
    if let Some(key) = foreign {
        let mut state = endpoint.state.borrow_mut();
        state.bucket.insert(
            key.to_owned(),
            (FOREIGN_BYTES.to_vec(), "\"foreign\"".to_owned()),
        );
        state.foreign = Some(key.to_owned());
    }
    let mut smoke = Smoke {
        endpoint,
        seed: format!("sim-{seed}"),
        prefix: PREFIX.to_owned(),
        probe: super::probe_bucket("sim-run"),
        sizes: SIZES.to_vec(),
        profile,
        record: BTreeSet::new(),
        bucket: None,
        witnesses: BTreeMap::new(),
        passes: BTreeMap::new(),
        own: Vec::new(),
        halt: None,
    };
    let mut ran = 0;
    let mut stopped = false;
    while ran < sweeps && !stopped {
        ran += 1;
        stopped = smoke
            .sweep(ran)
            .now_or_never()
            .expect("the simulated endpoint answers without waiting")
            .is_err();
    }
    let state = std::mem::take(&mut *smoke.endpoint.state.borrow_mut());
    let ran = smoke.finish(ran, Duration::from_secs(1), Duration::from_secs(1));
    let left = ran.left.clone();
    // The binary's own report decides the outcome, as it does for a run over the wire.
    let report = Report {
        selected: Some(Selected {
            version: "0.0.0+git.0123abc".to_owned(),
            source: Source::Given,
            profile,
        }),
        end: End::Ran(Box::new(ran)),
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = report.write(&mut out, &mut err);
    out.extend(err);
    Outcomes {
        sweeps_asked: sweeps,
        stopped,
        status,
        report: String::from_utf8_lossy(&out).into_owned(),
        left,
        state,
    }
}

/// Every property a seed's run against `profile` is held to; the first broken, if any, named
/// with its seed.
fn check(profile: &'static Profile, seed: u64) -> Result<(), String> {
    let mut draws = Draws(seed);
    let sweeps = 1 + draws.below(3);
    // One seed in eight runs clean.
    let faulted = draws.below(8) != 0;
    let fault_at = if faulted {
        let clean = simulate(profile, seed, sweeps, None);
        let requests = clean.state.log.len() as u64;
        Some((draws.below(requests) as usize, draws.next()))
    } else {
        None
    };
    let run = simulate(profile, seed, sweeps, fault_at);
    let state = &run.state;
    let say = |what: String| {
        Err(format!(
            "seed {seed} against {} ({} sweeps asked, fault {:?}): {what}\nreport:\n{}\nrequests: {:#?}",
            profile.name(),
            run.sweeps_asked,
            state.injected,
            run.report,
            state.log
        ))
    };
    if let Some(breach) = state.breaches.first() {
        return say(breach.clone());
    }
    let outside = state.bucket.get(OUTSIDE).map(|(bytes, _)| bytes.as_slice());
    if outside != Some(b"not the run's".as_slice()) {
        return say(format!("the key outside the run changed: {outside:?}"));
    }
    let held: BTreeSet<String> = state
        .bucket
        .keys()
        .filter(|key| key.starts_with(PREFIX))
        .cloned()
        .collect();
    if !held.is_subset(&run.left) {
        return say(format!(
            "the bucket holds {held:?} under the run prefix, and the run reports left only {:?}",
            run.left
        ));
    }
    let Some(injected) = &state.injected else {
        if fault_at.is_some() {
            return say("the fault's request was never sent".to_owned());
        }
        if run.stopped || run.status != EXIT_OK || state.probe_bucket {
            return say(format!("a clean run did not pass: exit {}", run.status));
        }
        if !run.left.is_empty() || !held.is_empty() {
            return say(format!(
                "a clean run left {:?} recorded and {held:?} in the bucket",
                run.left
            ));
        }
        return Ok(());
    };
    if !run.stopped {
        return say("the run went on past a fault".to_owned());
    }
    // An answer that never came, or was cut with nothing wrong in what arrived, proves nothing
    // either way: INCONCLUSIVE. Every other fault shows a fact the run can name, a 5xx to the
    // probe-bucket listing included: FAIL.
    let (says, does) = injected.fault;
    let expected = if matches!(says, Says::Nothing | Says::Cut) {
        EXIT_INCONCLUSIVE
    } else {
        EXIT_FAIL
    };
    if run.status != expected {
        return say(format!(
            "the run exited {}, and {says:?} / {does:?} is exit {expected}",
            run.status
        ));
    }
    if state.probe_bucket && !run.report.contains("left in place: bucket") {
        return say("the probe bucket exists, and the report does not say so".to_owned());
    }
    let after = &state.log[injected.index + 1..];
    if let Some(write) = after.iter().find(|sent| sent.kind.writes()) {
        return say(format!("{write:?} was sent after the fault"));
    }
    // Only an answer that settles nothing by itself lets the run look further: one that looks
    // right (the fault is in what the request did) or was cut. Any other the request's own row
    // already judges, so the faulted request is the last.
    if !after.is_empty() && !matches!(says, Says::Right | Says::Cut) {
        return say(format!(
            "{} request(s) followed an answer that already ends the run: {after:?}",
            after.len()
        ));
    }
    if let Some(last) = after.last() {
        // A refused `CreateBucket` that created its bucket is caught by the listing of it after.
        let bucket_check = last.kind == Kind::ProbeBucket && injected.sent.kind == Kind::Probe;
        let reads_named = bucket_check
            || last.kind.reads() && last.keys.iter().all(|key| injected.sent.keys.contains(key));
        if !reads_named {
            return say(format!(
                "the last request, {last:?}, is neither the faulted one nor a read of a key it \
                 named"
            ));
        }
    }
    Ok(())
}

/// The seeds to run: one by `WYRD_VALIDATE_SIM_SEED`, else `0..WYRD_VALIDATE_SIM_SEEDS`.
fn seeds() -> Vec<u64> {
    let read = |name: &str| {
        std::env::var(name).ok().map(|value| {
            value
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("{name}={value}"))
        })
    };
    if let Some(seed) = read("WYRD_VALIDATE_SIM_SEED") {
        return vec![seed];
    }
    (0..read("WYRD_VALIDATE_SIM_SEEDS").unwrap_or(SEEDS)).collect()
}

#[test]
fn every_seeded_fault_keeps_the_record_stops_the_run_and_leaves_only_what_it_reports() {
    // Every request kind a run against the profile sends. The shipped profile's sends neither a
    // probe nor `ProbeBucket`, the listing after a refused `CreateBucket`, since it declares no
    // operation unsupported (`Smoke::probes`). Beside them, how many fault shapes (an answer and
    // an effect) those requests can take between them: four of the sixteen are a probe's alone.
    let shipped = [
        Kind::Put,
        Kind::Get,
        Kind::Head,
        Kind::Range,
        Kind::IfNoneMatch,
        Kind::List,
        Kind::DeleteOne,
        Kind::DeleteMany,
    ];
    let refusing = [&shipped[..], &[Kind::Probe, Kind::ProbeBucket]].concat();
    for (profile, sends, shapes) in [(profile(), &shipped[..], 12), (&REFUSING, &refusing, 16)] {
        let mut kinds = BTreeSet::new();
        let mut faults = BTreeSet::new();
        for seed in seeds() {
            if let Err(why) = check(profile, seed) {
                panic!("{why}\nreplay: WYRD_VALIDATE_SIM_SEED={seed}");
            }
            // What the sweep reached, so a sweep that stops covering a fault shape fails.
            let mut draws = Draws(seed);
            let sweeps = 1 + draws.below(3);
            if draws.below(8) != 0 {
                let requests = simulate(profile, seed, sweeps, None).state.log.len() as u64;
                let at = (draws.below(requests) as usize, draws.next());
                let run = simulate(profile, seed, sweeps, Some(at));
                if let Some(injected) = run.state.injected {
                    kinds.insert(format!("{:?}", injected.sent.kind));
                    faults.insert(format!("{:?}", injected.fault));
                }
            }
        }
        if std::env::var_os("WYRD_VALIDATE_SIM_SEED").is_none() {
            let sent: BTreeSet<String> = sends.iter().map(|kind| format!("{kind:?}")).collect();
            assert_eq!(
                kinds,
                sent,
                "the sweep did not fault exactly the request kinds a run against {} sends",
                profile.name()
            );
            assert!(
                faults.len() >= shapes,
                "the sweep of {} reached only {} fault shapes: {faults:?}",
                profile.name(),
                faults.len()
            );
        }
    }
}

/// One run of one sweep against [`REFUSING`], its request at `at` (picked from a clean run's
/// log) answered as `draw` picks: exit FAIL naming `fatal`, that request the last, and the key
/// the `CopyObject` probe named reported as left in place.
fn probe_faulted(at: fn(&[Sent]) -> Option<usize>, draw: u64, fault: Fault, fatal: &str) {
    let clean = simulate(&REFUSING, 0, 1, None);
    assert_eq!(clean.status, EXIT_OK, "{}", clean.report);
    let at = at(&clean.state.log).expect("a clean run sends the request");
    let run = simulate(&REFUSING, 0, 1, Some((at, draw)));
    let case = format!("{fault:?}\nreport:\n{}", run.report);
    let injected = run.state.injected.as_ref().map(|i| (i.index, i.fault));
    assert_eq!(injected, Some((at, fault)), "{case}");
    assert_eq!(run.status, EXIT_FAIL, "{case}");
    assert!(run.report.contains(&format!("fatal: {fatal}")), "{case}");
    assert!(run.report.contains(&format!("FAIL — {fatal}")), "{case}");
    assert_eq!(
        run.state.log.len(),
        at + 1,
        "{case}: a request was sent after"
    );
    // Recorded before the probe, and never forgotten unproved.
    assert!(run.left.contains(PROBED), "{case}: {:?}", run.left);
}

/// The key a run's first `CopyObject` probe names.
const PROBED: &str = "sim-run/s1/probe-CopyObject";

fn is_copy_probe(sent: &Sent) -> bool {
    sent.kind == Kind::Probe && sent.keys == [PROBED]
}

#[test]
fn a_refused_operation_answered_200_is_unexpected_support() {
    probe_faulted(
        |log| log.iter().position(is_copy_probe),
        3,
        (Says::Accepted, Does::Asked),
        "unexpected-support on CopyObject: answered 200",
    );
}

#[test]
fn a_head_after_a_refused_probe_that_does_not_show_its_key_absent_is_fatal() {
    // The `HEAD` after the probe, not the one before it that claimed the key: found there, the
    // key was written though the run was told it was not; a 5xx is no answer about it.
    let head_after = |log: &[Sent]| {
        let probe = log.iter().position(is_copy_probe)?;
        let after = log[probe..]
            .iter()
            .position(|sent| sent.kind == Kind::Head && sent.keys == [PROBED])?;
        Some(probe + after)
    };
    probe_faulted(
        head_after,
        3,
        (Says::Exists, Does::Asked),
        "oracle on CopyObject: the key the refused CopyObject probe named: ",
    );
    probe_faulted(
        head_after,
        1,
        (Says::ServerError, Does::Asked),
        "protocol on CopyObject: the key the refused CopyObject probe named: ",
    );
}

#[test]
fn the_same_seed_replays_the_same_run() {
    for seed in [0, 1, 7, 1234] {
        let mut draws = Draws(seed);
        let sweeps = 1 + draws.below(3);
        let at = Some((draws.below(40) as usize, draws.next()));
        let run = || simulate(&REFUSING, seed, sweeps, at);
        let (one, two) = (run(), run());
        assert_eq!(
            format!("{:?}{:?}", one.state.log, one.state.injected),
            format!("{:?}{:?}", two.state.log, two.state.injected),
            "seed {seed} did not replay"
        );
        assert_eq!(one.left, two.left, "seed {seed}: what was left differs");
    }
}

// The checks bite: an endpoint shown a record that breaks each property reports it.

#[test]
fn a_put_of_a_key_not_yet_recorded_is_a_breach() {
    let sim = Sim::new(profile(), None);
    sim.witness(&BTreeSet::new());
    let payload = Payload::new("sim", "sim-run/s1/1", 1, 1);
    let _ = sim
        .put("sim-run/s1/1", &payload)
        .now_or_never()
        .expect("ready");
    let state = sim.state.borrow();
    assert!(
        state
            .breaches
            .iter()
            .any(|b| b.contains("before the key was recorded")),
        "{:?}",
        state.breaches
    );
}

#[test]
fn a_key_already_there_that_the_guard_listing_missed_is_never_written_or_deleted() {
    // Each seed puts, before the run, one key the clean run would write (an object's PUT or a
    // probe that names it), as a stale guard listing would hide it. The run proves each key
    // absent by a `HEAD` before it writes it: so it finds this one, writes nothing to it,
    // deletes nothing of it, and never records it as its own. FAIL, `oracle` on `HeadObject`,
    // or on a listing of the run prefix that lists it first.
    let seeds = seeds().len().min(256) as u64;
    for seed in 0..seeds {
        let mut draws = Draws(seed ^ 0xF0E1_D2C3);
        let sweeps = 1 + draws.below(3);
        let clean = simulate(&REFUSING, seed, sweeps, None);
        let creates = |sent: &Sent| matches!(sent.kind, Kind::Put | Kind::Probe);
        let written: Vec<String> = clean
            .state
            .log
            .iter()
            .filter(|sent| creates(sent))
            .flat_map(|sent| sent.keys.iter().cloned())
            .filter(|key| key.starts_with(PREFIX))
            .collect();
        let key = &written[draws.below(written.len() as u64) as usize];
        let run = simulate_with(&REFUSING, seed, sweeps, None, Some(key));
        let state = &run.state;
        let say = |what: &str| {
            format!(
                "seed {seed}, {key:?} there before the run: {what}\nreport:\n{}\nrequests: {:#?}",
                run.report, state.log
            )
        };
        assert!(
            state.breaches.is_empty(),
            "{}",
            say(&format!("{:?}", state.breaches))
        );
        let touched = |sent: &&Sent| {
            matches!(
                sent.kind,
                Kind::Put | Kind::Probe | Kind::DeleteOne | Kind::DeleteMany
            ) && sent.keys.contains(key)
        };
        assert!(
            !state.log.iter().any(|sent| touched(&sent)),
            "{}",
            say("a request that could write or delete it was sent")
        );
        assert_eq!(
            state
                .bucket
                .get(key.as_str())
                .map(|(bytes, _)| bytes.as_slice()),
            Some(FOREIGN_BYTES),
            "{}",
            say("its bytes changed")
        );
        assert_eq!(run.status, EXIT_FAIL, "{}", say("the run did not FAIL"));
        // Found by the `HEAD` before its write, or by a listing of the run prefix before then
        // (a later sweep's key): either is `oracle`, and names it.
        let found = run
            .report
            .contains("fatal: oracle on HeadObject: before the run wrote")
            || run
                .report
                .contains("fatal: oracle on ListObjectsV2: listed")
            || run.report.contains("fatal: oracle on ListObjects: listed");
        assert!(
            found && run.report.contains(&format!("{key:?}")),
            "{}",
            say("the report does not name what found it")
        );
        assert!(
            !run.left.contains(key),
            "{}",
            say("it is reported as the run's")
        );
    }
}

#[test]
fn a_key_forgotten_with_no_head_and_get_proving_it_gone_is_a_breach() {
    let sim = Sim::new(profile(), None);
    let key = "sim-run/s1/1".to_owned();
    sim.witness(&BTreeSet::from([key.clone()]));
    let payload = Payload::new("sim", &key, 1, 1);
    let _ = sim.put(&key, &payload).now_or_never().expect("ready");
    // A delete acknowledged is not proof: forgetting the key on it is the breach.
    let _ = sim.delete_one(&key).now_or_never().expect("ready");
    sim.witness(&BTreeSet::new());
    let breached = |sim: &Sim| {
        sim.state
            .borrow()
            .breaches
            .iter()
            .any(|b| b.contains("no HEAD and GET proving it gone"))
    };
    assert!(breached(&sim), "{:?}", sim.state.borrow().breaches);
    // Nor is a `HEAD` answered 404 alone: the GET that follows must refuse the key too.
    let sim = Sim::new(profile(), None);
    sim.witness(&BTreeSet::from([key.clone()]));
    let _ = sim.put(&key, &payload).now_or_never().expect("ready");
    let _ = sim.delete_one(&key).now_or_never().expect("ready");
    let _ = sim.head(&key).now_or_never().expect("ready");
    sim.witness(&BTreeSet::new());
    assert!(breached(&sim), "{:?}", sim.state.borrow().breaches);
    // Both, in that order, are.
    let sim = Sim::new(profile(), None);
    sim.witness(&BTreeSet::from([key.clone()]));
    let _ = sim.put(&key, &payload).now_or_never().expect("ready");
    let _ = sim.delete_one(&key).now_or_never().expect("ready");
    let _ = sim.head(&key).now_or_never().expect("ready");
    let _ = sim.get(&key, 0).now_or_never().expect("ready");
    sim.witness(&BTreeSet::new());
    assert!(!breached(&sim), "{:?}", sim.state.borrow().breaches);
}

#[test]
fn a_key_in_the_bucket_and_not_recorded_is_a_breach() {
    let sim = Sim::new(profile(), Some((0, 0)));
    let key = "sim-run/s1/1".to_owned();
    sim.witness(&BTreeSet::from([key.clone()]));
    let payload = Payload::new("sim", &key, 1, 1);
    // Draw 0 is the first PUT fault: no answer, and the object stored.
    let (answer, _, _) = sim.put(&key, &payload).now_or_never().expect("ready");
    assert!(matches!(answer, matrix::Answer::NoAnswer { .. }));
    sim.witness(&BTreeSet::new());
    let state = sim.state.borrow();
    assert!(
        state
            .breaches
            .iter()
            .any(|b| b.contains("in the bucket and not in the run's record")),
        "{:?}",
        state.breaches
    );
}

#[test]
fn the_profile_refuses_every_probe_the_simulation_answers() {
    // The simulation's right answer to a probe is its row's declared refusal; a profile whose
    // unsupported rows changed shape would make every clean run fail here first. A `supported,
    // not checked` row's probe is never sent (`Smoke::probes`), so the simulation never answers
    // it: every probed operation of the shipped profile since #766 served `CopyObject`. The two
    // [`REFUSING`] refuses are the ones the simulation does answer.
    let probed = super::probes(PREFIX, "src", &super::probe_bucket("sim-run"));
    let operations = || probed.iter().map(super::operation_of);
    for operation in operations() {
        let row = profile().row(operation).expect("a row");
        assert!(
            matches!(
                row.expected,
                Expected::Unsupported { .. } | Expected::SupportedNotChecked { .. }
            ),
            "{operation:?} is neither unsupported nor supported, not checked in {}",
            profile().name()
        );
    }
    let refused: Vec<Operation> = operations()
        .filter(|&operation| REFUSING.row(operation).is_some())
        .collect();
    assert_eq!(refused, [Operation::CopyObject, Operation::CreateBucket]);
}
