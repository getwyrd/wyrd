use super::*;

// ===========================================================================
// 9. The retirement obligation — the `retire:<mode>:<token>` VALUE (`0016:355-388`)
// ===========================================================================

/// A **range-encoded** part-number set (`0016:382-388`): `[[1, 400]]` for a contiguous run, so
/// the common "every staged part was published" case is a few bytes. Each isolated part number
/// is a run of its own, so the size depends on how far apart the numbers are. Inside S3's
/// part-number range (1 to 10,000) the widest set, every even number, is 58,909 bytes as a
/// `{parts}` obligation value, inside [`MAX_VALUE_BYTES`]. Past that range it need not fit:
/// 10,000 parts at 1, 3, …, 19,999 are 128,901 bytes (#842), which is why a Complete measures the
/// sets its flip installs before it writes anything ([`complete`], #1011).
///
/// The encoding is **canonical**, and that is the whole reason this is a type rather than a
/// `Vec<(u32, u32)>`: the runs are ordered, non-overlapping and **non-adjacent**, so `[[1,4]]`
/// is the *only* spelling of `{1,2,3,4}` and `[[1,2],[3,4]]` is not a second one
/// ([`RecordError::PartNumberRunsNotCoalesced`]). A retirement obligation is installed under
/// `require_absent(retire:<mode>:<token>)` and drained under `require(retire:… == prior)`
/// (`0016:369-373`, `:667`), so two spellings of one set are two records one drain would answer
/// twice and one `require` could never match — the value-side form of the two-spellings-of-one-key
/// hazard the module's key grammar refuses (**C-1**, `docs/principles.md` §5).
///
/// Every endpoint is a [`PartNumber`]: `[1, MAX_PART_NUMBER]`, the **format** bound the
/// `part:`/`psum:`/`sidx:` key grammar can spell, never the live `MAX_PARTS_PER_SESSION` knob
/// (`0016:390-402`). A number past it would name a `part:` record no parser could read back.
/// Those two rules together are also the set's **cardinality** bound, so no separate one is
/// spelled: runs must ascend and never abut, so the most a canonical set can hold is
/// `⌈MAX_PART_NUMBER / 2⌉` of them — an alternating set over the whole key space, the worst case
/// `0016:382-388` sizes the encoding for.
///
/// It is also **non-empty by construction**. A part set naming no part is an obligation that
/// owes nothing — residue a drain would clear having marked nothing — so the emptiness rule lives
/// in the type rather than in each writer's discipline: neither constructor can mint one, which
/// is what keeps a writer (#656–#659) from computing an empty set for the root flip's unnamed
/// staged parts (`0016:662`, `:919-921`) and storing an obligation this decoder then refuses,
/// under a key the session's terminal-delete gate can never see emptied (`0016:673`).
///
/// There is deliberately **no** `Deserialize`: the only decode path is [`RetirePayload`]'s wire
/// shape, which routes through [`Self::from_runs`] so every rejection arrives as its own typed
/// [`RecordError`] rather than as a serde message — the reason [`crate::metadata::SegmentNonce`]
/// carries none either (`metadata.rs:757-760`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct PartNumberSet(Vec<(u32, u32)>);

impl PartNumberSet {
    /// The validating constructor every decode routes through — the one home of the
    /// canonical-spelling and non-emptiness rules (ADR-0045, parse-don't-validate: a
    /// non-canonical or empty set is an error at the boundary, never a value inside the program).
    pub fn from_runs(runs: Vec<(u32, u32)>) -> Result<Self, RecordError> {
        if runs.is_empty() {
            return Err(RecordError::RetireObligationOwesNothing { component: "parts" });
        }
        let mut previous_hi: Option<u32> = None;
        for &(lo, hi) in &runs {
            PartNumber::new(lo)?;
            PartNumber::new(hi)?;
            if lo > hi {
                return Err(RecordError::PartNumberRunReversed { lo, hi });
            }
            if let Some(previous_hi) = previous_hi {
                // `previous_hi + 1` cannot overflow: `PartNumber::new` bounded it by
                // `MAX_PART_NUMBER`, three orders of magnitude below `u32::MAX`.
                if lo <= previous_hi + 1 {
                    return Err(RecordError::PartNumberRunsNotCoalesced { lo, previous_hi });
                }
            }
            previous_hi = Some(hi);
        }
        Ok(Self(runs))
    }

    /// Mint the set from any iterator of part numbers, coalescing contiguous runs — the
    /// writer-side counterpart of [`Self::from_runs`]: it sorts, deduplicates and coalesces, so it
    /// can only produce the canonical encoding its own decode accepts. It exists so that no writer
    /// (#656–#659) has to spell the rule a second time; a hand-built run vector is exactly how a
    /// second spelling of one obligation gets stored.
    ///
    /// `None` for an iterator naming **no** part, because the empty set is not a value this type
    /// has: the writer rows that compute one compute a *possibly*-empty set — the parts a Complete
    /// left unnamed (`0016:662`, `:919-921`) — and the empty case is not an obligation to install
    /// under a smaller payload but an obligation not to install at all, since a stored empty set
    /// is residue no drain can clear (`0016:673`). Answering `None` is what puts that decision in
    /// front of the writer instead of inside a record its own decoder would refuse.
    pub fn from_numbers(numbers: impl IntoIterator<Item = PartNumber>) -> Option<Self> {
        let sorted: std::collections::BTreeSet<u32> =
            numbers.into_iter().map(PartNumber::get).collect();
        let mut runs: Vec<(u32, u32)> = Vec::new();
        for number in sorted {
            match runs.last_mut() {
                // `last.1 + 1` cannot overflow: every input is a [`PartNumber`], so every run
                // endpoint is bounded by `MAX_PART_NUMBER` — the same argument `from_runs` makes.
                Some(last) if last.1 + 1 == number => last.1 = number,
                _ => runs.push((number, number)),
            }
        }
        (!runs.is_empty()).then_some(Self(runs))
    }

    /// The set's runs, `[lo, hi]` inclusive, ascending, non-adjacent and never empty.
    ///
    /// There is deliberately no `len` or `is_empty` beside it: the runs are the stored shape and
    /// emptiness is not a state this type has. A drain pages the members with
    /// [`Self::members_from`].
    pub fn runs(&self) -> &[(u32, u32)] {
        &self.0
    }

    /// The members from the first one at or after `from`, ascending.
    ///
    /// The start is found by **one binary search** over the runs, never a walk from the first
    /// run, so a drain that resumes at its cursor costs `O(log runs)` to find its place however
    /// far into a sparse set it is (#1061; one run per member at worst, 500,000 runs for an
    /// alternating set over the whole key space). From there the members are read off the runs in
    /// order, lazily, so a caller takes as many as its batch holds.
    pub fn members_from(&self, from: u32) -> impl Iterator<Item = u32> + '_ {
        let start = self.0.partition_point(|&(_, hi)| hi < from);
        self.0[start..]
            .iter()
            .enumerate()
            .flat_map(move |(offset, &(lo, hi))| {
                let first = if offset == 0 { lo.max(from) } else { lo };
                first..=hi
            })
    }

    /// Whether `part_number` is a member, by the same binary search as [`Self::members_from`].
    pub fn contains(&self, part_number: u32) -> bool {
        self.members_from(part_number).next() == Some(part_number)
    }
}

/// The literal a [`PartScope::All`] is spelled as.
pub(super) const ALL_PARTS: &str = "all";

/// Which of a session's parts an obligation covers (`0016:355-356`, `:2187` vs `:2193`).
///
/// The two arms are the two things a writer can know at install time, and they are **not** two
/// spellings of one thing: the fence that tears down an `Open` session names no list, because a
/// list frozen by the caller is read *before* its fence lands and a part commit that won the
/// read-then-fence window would be missing from it — the fence makes the session's own bounded
/// `part:<id>:` range immutable, so [`Self::All`] is the instruction to enumerate that range at
/// drain time (`0016:2187`, `:673`). A publication or a `Completing` rollback, by contrast,
/// names the exact part numbers it published or left staged, because *which* parts they are is
/// the whole content of the obligation (`0016:662`, `:919-921`, `:2193`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartScope {
    /// Every part the token's session holds, enumerated from its own bounded ranges at drain
    /// time. Spelled `"all"`, and legal **only** in the `retire:bytes:` session teardown
    /// `{session, all}` that freezes that range (`0016:2187`) — see `ALL_PARTS_COMPONENT` and
    /// [`RecordError::RetireAllPartsWithoutSession`] for the two halves of that rule.
    All,
    /// Exactly these part numbers, frozen under the fence that installed the obligation.
    /// Spelled as the range encoding itself, `[[1,4],[7,9]]` (`0016:382-388`).
    Set(PartNumberSet),
}

impl Serialize for PartScope {
    /// Serialized as the value `0016:382` writes — the range encoding **itself**, not wrapped in
    /// a tag object, so `parts` reads as `[[1, 400]]` there and here alike; the wildcard is the
    /// one string no range encoding can be confused with.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::All => serializer.serialize_str(ALL_PARTS),
            Self::Set(set) => set.serialize(serializer),
        }
    }
}

/// The wire shape of [`PartScope`]: the wildcard string, or the raw range encoding for
/// [`PartNumberSet::from_runs`] to judge — so a non-canonical set is attributed to its own
/// [`RecordError`] variant rather than arriving as a serde message.
enum PartScopeWire {
    All,
    Set(Vec<(u32, u32)>),
}

impl<'de> Deserialize<'de> for PartScopeWire {
    /// Hand-written rather than `#[serde(untagged)]`, for the rejection: an untagged enum
    /// reports only "data did not match any variant of untagged enum PartScopeWire", naming an
    /// internal type and no rule, where the visitor below names the two spellings a `parts`
    /// component may take. A third spelling is a decode error either way — this one an operator
    /// can act on.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ScopeVisitor;

        impl<'de> serde::de::Visitor<'de> for ScopeVisitor {
            type Value = PartScopeWire;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(
                    f,
                    "the wildcard {ALL_PARTS:?} or a range-encoded part-number set"
                )
            }

            fn visit_str<E: DeError>(self, value: &str) -> Result<PartScopeWire, E> {
                if value == ALL_PARTS {
                    Ok(PartScopeWire::All)
                } else {
                    Err(E::invalid_value(serde::de::Unexpected::Str(value), &self))
                }
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                seq: A,
            ) -> Result<PartScopeWire, A::Error> {
                Vec::<(u32, u32)>::deserialize(serde::de::value::SeqAccessDeserializer::new(seq))
                    .map(PartScopeWire::Set)
            }
        }

        deserializer.deserialize_any(ScopeVisitor)
    }
}

impl TryFrom<PartScopeWire> for PartScope {
    type Error = RecordError;

    fn try_from(wire: PartScopeWire) -> Result<Self, RecordError> {
        Ok(match wire {
            PartScopeWire::All => Self::All,
            PartScopeWire::Set(runs) => Self::Set(PartNumberSet::from_runs(runs)?),
        })
    }
}

/// One **present** retirement chunk list, judged: never spelled `[]`, and every chunk's stored
/// `EcScheme` one [`crate::erasure`] can encode/decode. The single home of both rules, shared by
/// the payload's own `chunks` component and a flat generation's inline list, so neither can be
/// given the weaker check (an *absent* list is its caller's question — the component is simply
/// not there):
///
/// * a **present but empty** list is [`RecordError::RetireObligationOwesNothing`] — a component
///   that owes nothing is residue a drain would clear having marked nothing. It is refused
///   *here*, where the list is read, rather than left to the canonical-bytes gate to reject as a
///   re-encode mismatch (the field is skipped when empty, so the two bytes differ): the operator
///   signal then names the empty list rather than "non-canonical bytes", and the two rules stay
///   separately falsifiable — each has its own negation leg in the named test;
/// * every chunk passes [`checked_chunk_scheme`] — an obligation's chunk list is exactly the
///   untrusted stored geometry a drain fans its orphan marks out over, the #285 class made
///   durable (ADR-0045's invariant table, `0045:71-72`). A chunk's `placement` **length** is
///   deliberately not checked: the standing contextual check, liberal on read (ADR-0045
///   `:45-49`, `:72`; `AGENTS.md:146-149`; `0016:416-432`).
fn checked_chunks(
    wire: Vec<ChunkRefWire>,
    component: &'static str,
) -> Result<Vec<ChunkRef>, RecordError> {
    if wire.is_empty() {
        return Err(RecordError::RetireObligationOwesNothing { component });
    }
    let chunks: Vec<ChunkRef> = wire.into_iter().map(ChunkRef::from).collect();
    for chunk in &chunks {
        checked_chunk_scheme(chunk)?;
    }
    Ok(chunks)
}

/// The wire shape of [`RetireGeneration`], closed and reading its chunks through the module's
/// own [`ChunkRefWire`] for the reason that type records. Both reclamation sources are optional
/// here — **which combinations are legal is [`RetireGeneration`]'s rule, not serde's** (an
/// untagged enum would report only "data did not match any variant"), so each rejection arrives
/// as its own [`RecordError`] naming the generation it was found on.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetireGenerationWire {
    inode: InodeId,
    version: u64,
    #[serde(default)]
    chunks: Option<Vec<ChunkRefWire>>,
    #[serde(default)]
    segments: Option<SegmentGroup>,
}

/// Which of the two reclamation sources a retired generation's bytes are named by: its chunks,
/// here in the obligation, or a segment group whose `seg:` records hold them. The arms are those of
/// the committed map ([`crate::metadata::ChunkMap`] is `Flat(Vec<ChunkRef>)` or
/// `Segmented(SegmentedMap)`), and a generation is normally owed by the arm it was published
/// under. The one exception is a flat generation whose chunk list is too long for one obligation:
/// it is owed by a segment group its root never named (#1180). Whichever arm it is, that one names
/// every chunk of the generation, so there is never a second.
///
/// Making that a type rather than a rule over two optional fields is ADR-0045's
/// parse-don't-validate over this child's category: a generation owing both, or neither, is
/// **unrepresentable** once decoded rather than merely refused somewhere (`0045:42-49`).
///
/// Its arms are open, as [`crate::metadata::ChunkMap`]'s are, so the **non-emptiness** of a
/// `Flat` list is not a property of this type but of the decode that reads one (`checked_chunks`
/// — an obligation owing nothing is residue no drain can clear). That is sound here because a
/// [`RetireGeneration`] comes into existence only by decoding or through the one writer-side
/// constructor, `RetireObligation::superseded_generation` (#1008), which refuses an empty flat
/// list as the decode does, so a hand-built `RetiredMap` has nowhere else to go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetiredMap {
    /// A **flat** generation's own chunk list, copied into the obligation because the root that
    /// named it is being overwritten or unlinked in the same batch — after which nothing else
    /// names those fragments (`0016:355`, `:668`).
    Flat(Vec<ChunkRef>),
    /// A **segmented** generation's group, naming its `seg:<group-nonce>:<epoch>:` range. The
    /// segments are named by their **keys**, never by frozen placements: the drain resolves that
    /// bounded range and orphan-marks each record's *current* `ChunkRef.placement`, so a fragment
    /// a reconstruction or rebalance repoint moved before the supersede won its inode CAS is
    /// marked at the position it actually occupies (`0016:2417-2425`).
    ///
    /// Also a **flat** generation whose chunk list is too long for the arm above: the batch that
    /// removes its root writes the list out as `seg:` records under a group of the generation's
    /// own, which this names (`crate::metadata`'s `owed_generation`, #1180).
    Segmented(SegmentGroup),
}

/// A **superseded or deleted object generation** whose bytes a `retire:bytes:` obligation owes
/// (`0016:355`, `:668`, `:2416-2425`): the `(inode, version)` pair exactly one publication
/// produced, and the one [`RetiredMap`] that names its bytes.
///
/// # Exactly one source, and why `0016` looks like it says otherwise
///
/// `0016` spells the row two ways — `{inode, version, chunks, segments?}` at `:355` and
/// `{inode, version, chunks?, segments}` at `:2417`. Those are the **two cases**, not a union:
/// a flat generation retires by its copied `chunks` (`:355`, the supersede of a flat root) and a
/// segmented one by its `segments` group, re-read at drain time (`:2417`, the supersede of a
/// segmented root). A flat one whose chunk list is too long for one obligation retires by a
/// `segments` group too, one its root never named ([`RetiredMap`], #1180): the group's records
/// then hold the list **instead of** the obligation, never beside it. In every case the one source
/// names every chunk of the generation and no writer installs a second, so **both present is a
/// decode error** ([`RecordError::RetireGenerationBothSources`]) and neither present is an
/// obligation owing nothing ([`RecordError::RetireObligationOwesNothing`]). Settled for this
/// record format by the human on 2026-09-11 after the two spellings above had been read as a
/// union; the erratum against `0016`'s `:355` row rides the PR description, and this module does
/// not edit the proposal.
///
/// A shape no writer can install is not a shape the record should be able to hold: accepting it
/// would leave the first drain (#656–#659) to invent a meaning for a value the protocol never
/// produces — orphan-mark the inline list *and* walk a segment range, on a generation only one
/// of them ever described.
///
/// Whichever source it carries is **omitted when absent**, never spelled `[]` or `null`, so the
/// accepted set stays exactly the encoder's image (`AGENTS.md:170-172`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetireGeneration {
    inode: InodeId,
    version: u64,
    map: RetiredMap,
}

impl RetireGeneration {
    /// The inode the retired generation belonged to.
    pub const fn inode(&self) -> InodeId {
        self.inode
    }

    /// The retired generation's version.
    pub const fn version(&self) -> u64 {
        self.version
    }

    /// The one source naming its bytes — the arm the drain dispatches on.
    pub const fn map(&self) -> &RetiredMap {
        &self.map
    }
}

impl Serialize for RetireGeneration {
    /// Written through a closed wire struct, the shape [`crate::metadata::SegmentedMap`]
    /// serializes through (`metadata.rs:983-992`): the arm decides **which** of the two fields
    /// exists, and the absent one is omitted rather than spelled `null`, so decode→encode is the
    /// identity for both cases.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Wire<'a> {
            inode: InodeId,
            version: u64,
            #[serde(skip_serializing_if = "Option::is_none")]
            chunks: Option<&'a [ChunkRef]>,
            #[serde(skip_serializing_if = "Option::is_none")]
            segments: Option<&'a SegmentGroup>,
        }
        let (chunks, segments) = match &self.map {
            RetiredMap::Flat(chunks) => (Some(chunks.as_slice()), None),
            RetiredMap::Segmented(group) => (None, Some(group)),
        };
        Wire {
            inode: self.inode,
            version: self.version,
            chunks,
            segments,
        }
        .serialize(serializer)
    }
}

/// The generation's own rules, the ones knowable from the value alone: it names **exactly one**
/// reclamation source, and the source it names is not empty. Its remaining rules are relations —
/// its chunks' geometry, judged with the payload's own by `checked_chunks`, and its
/// `(inode, version)` against the `g:` token that names it (`RetirePayload::checked_against_key`).
impl TryFrom<RetireGenerationWire> for RetireGeneration {
    type Error = RecordError;

    fn try_from(wire: RetireGenerationWire) -> Result<Self, RecordError> {
        let map = match (wire.chunks, wire.segments) {
            (Some(_), Some(_)) => {
                return Err(RecordError::RetireGenerationBothSources {
                    inode: wire.inode,
                    version: wire.version,
                })
            }
            (Some(chunks), None) => RetiredMap::Flat(checked_chunks(chunks, "generation.chunks")?),
            (None, Some(group)) => RetiredMap::Segmented(group),
            (None, None) => {
                return Err(RecordError::RetireObligationOwesNothing {
                    component: "generation",
                })
            }
        };
        Ok(Self {
            inode: wire.inode,
            version: wire.version,
            map,
        })
    }
}

/// Which token kind a payload component's writer row files it under (`0016:358-366`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokenScope {
    /// The whole session at one epoch — the **suffix-free** `s:<upload-id>:<epoch>` token.
    SessionWide,
    /// One part attempt — `s:<upload-id>:<epoch>:<part-number>:<attempt-id>`.
    PerPart,
    /// One object generation — `g:<inode-id>:<version>`.
    Generation,
}

/// One component of a [`RetirePayload`], with the mode and the token scope **its own writer row
/// fixes**. The six constants below are that writer table, transcribed once: `0016`'s value
/// column (`:355-356`) and the batches that install each obligation (`:659-673`, `:2187`,
/// `:2193`, `:2417`). Every cross-check a decoder can make against a key is a lookup in it, so
/// no rule is spelled twice and no component can be given a weaker check than its siblings.
#[derive(Debug, Clone, Copy)]
struct Component {
    /// The field name, for the rejection that reports which component was found.
    name: &'static str,
    /// The mode this component may live under, or `None` for a component both modes install.
    mode: Option<RetireMode>,
    /// The token kind that names it.
    scope: TokenScope,
}

/// `{session, …}` — the session's **own staged residue**: its owned `sidx:` fragments, orphan-marked
/// and then deleted by this obligation (`0016:355`, "bytes to orphan-mark, then the naming records
/// to delete"; `:2587` states the marking explicitly).
///
/// **Bytes only.** Every writer row that names it installs it under `retire:bytes:` — the abort /
/// reap fence (`0016:664`, `:1001`), the `Completing`→`Aborting` and restore fences (`:665`,
/// `:823`), the reaper's two arms (`:2187`, `:2193`). Under `retire:records:` it would mean
/// *delete those staging records without marking their bytes*, which strands durable fragments
/// with no record naming them and no orphan evidence — outcome (a) (`0016:369-373`). The
/// `retire:records:` row's value column reuses the `{session, parts}` shorthand (`0016:356`), but
/// its own prose and every batch row give that namespace exactly two contents: the **published**
/// parts' records and one rolled-back attempt's segments (`:356`, `:662`, `:663`, `:665`, `:823`,
/// `:2194`). The session's *own* records are the terminal delete's, gated on this obligation
/// already having drained (`:673`) — never an obligation's.
const SESSION_COMPONENT: Component = Component {
    name: "session",
    mode: Some(RetireMode::Bytes),
    scope: TokenScope::SessionWide,
};

/// `{parts: <set>}` — an **explicit** part-number set, under either mode: their **bytes** for the
/// staged parts a Complete did not name (`0016:662`, `:919-921`) and their **records** for the
/// published ones (`0016:662`, `:356`).
const PARTS_COMPONENT: Component = Component {
    name: "parts",
    mode: None,
    scope: TokenScope::SessionWide,
};

/// `{parts: "all"}` — the wildcard, a **different writer row** from an explicit set and therefore
/// its own entry in this table: one shape installs it, a teardown's `retire:bytes:{session, all}`
/// (`0016:2187`; [`SessionRecord::completing_teardown`] too), legal only in that shape. Under
/// `retire:records:` it would tell a drain to delete **every** part record of a live session —
/// including the staged parts whose records are the only thing protecting their bytes and the only
/// source of their placements, the precise deletion `0016:919-921` (iteration-14 finding 3, X104)
/// forbids. The companion rule that it may not appear without `session` is
/// [`RecordError::RetireAllPartsWithoutSession`]: `all` is an instruction to enumerate a range the
/// installing fence has just frozen, and only the session teardown freezes it.
const ALL_PARTS_COMPONENT: Component = Component {
    name: "parts:all",
    mode: Some(RetireMode::Bytes),
    scope: TokenScope::SessionWide,
};

/// `{chunks: […]}` — the **per-part** obligation: a re-uploaded part's superseded chunks, a
/// losing writer's compensation, a post-staging local refusal (`0016:659`, `:672`, `:1620`).
/// Bytes only — its chunks have no naming record left, so they must be orphan-marked.
const CHUNKS_COMPONENT: Component = Component {
    name: "chunks",
    mode: Some(RetireMode::Bytes),
    scope: TokenScope::PerPart,
};

/// `{generation: {…}}` — a superseded or deleted object generation (`0016:355`, `:668`,
/// `:2417`). Bytes only, and the one component a `g:` token names.
const GENERATION_COMPONENT: Component = Component {
    name: "generation",
    mode: Some(RetireMode::Bytes),
    scope: TokenScope::Generation,
};

/// `{seg: {nonce, epoch}}` — one rolled-back `Completing` attempt's dangling segment records
/// (`0016:663`, `:665`, `:823`). **Records only**: those segments' fragments are still protected
/// by the `part:` records, so orphan-marking them would mark live bytes (`0016:2347-2350`).
const SEG_COMPONENT: Component = Component {
    name: "seg",
    mode: Some(RetireMode::Records),
    scope: TokenScope::SessionWide,
};

/// One component of a [`RetirePayload`], as a [`RetireCursor`] names it. The order of the
/// variants is the payload's own order, the order its fields are encoded in and the order a drain
/// works through them: `session`, `parts`, `chunks`, `generation`, `seg`. Each is spelled as the
/// payload field it stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RetireComponent {
    /// `session`: the session's own staged residue.
    Session,
    /// `parts`: a part-number set, or the `all` wildcard.
    Parts,
    /// `chunks`: one part attempt's chunk list.
    Chunks,
    /// `generation`: a superseded or deleted generation.
    Generation,
    /// `seg`: one rolled-back attempt's segment records.
    Seg,
}

impl RetireComponent {
    /// The payload field it stands for, as a rejection names it.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Parts => "parts",
            Self::Chunks => "chunks",
            Self::Generation => "generation",
            Self::Seg => "seg",
        }
    }
}

/// Where the retirement drain stands inside its obligation: the optional `cursor` of a
/// [`RetirePayload`] (#1061).
///
/// # Where it lives, and why there
///
/// Inside the obligation it walks, never in a record of its own (`0016:612-619`): the drain step
/// already preconditions on the obligation's exact bytes (`require(retire:… == prior)`,
/// `0016:668`), so the cursor's advance is part of the one mutation that authorizes the step,
/// and two drainers can never both advance it. Only the drain writes it, in the batch of the step
/// whose work it records; the step that deletes the obligation's last record deletes the
/// obligation, cursor and all. **Absent means "at the start"**, and an absent cursor is omitted
/// from the value, never spelled `null`, so no installer's bytes change.
///
/// # The spelling
///
/// `"cursor":{"component":"parts","entry":17}` — one position in the payload's own ordered work:
///
/// * `component`: the component the drain is in ([`RetireComponent`]). Everything in a
///   component before it is drained.
/// * `entry`: the next entry of that component the drain has not finished. What an entry is
///   depends on the component:
///
///   | Component | `entry` | Bound decode checks |
///   |---|---|---|
///   | `parts` (a set) | the next part number, a member of the set | a member ([`RecordError::RetireCursorOutsideWork`]) |
///   | `parts` (`all`), `session` | the next part number of the session's own range | `[1, MAX_PART_NUMBER]` ([`RecordError::RetireCursorUnaddressable`]) |
///   | `chunks` | the index of the next chunk in the list | below the list's length |
///   | `generation` (flat) | the index of the next chunk in its list | below the list's length |
///   | `generation` (segmented), `seg` | the next segment index | `[0, MAX_SEGMENT_INDEX]` |
///
/// * `item`: the next item inside that entry, for an entry whose marks exceed one batch (a
///   `retire:bytes:` part or segment). It is omitted when zero, and a `retire:records:` cursor
///   never carries one: a records-mode entry has no items
///   ([`RecordError::RetireCursorItemInRecordsMode`]).
///
/// # What decode can and cannot judge
///
/// [`decode_retire_obligation`] judges a cursor against the key and payload it is given, as far
/// as those two can: a cursor in a component the payload does not carry, off a list the payload
/// carries, or past the key grammar's bound, is an error. Work the payload names only by a store
/// range — a `{seg}` group's records, `{parts: "all"}`, a segmented `{generation}` — has no end
/// decode can see (a [`crate::metadata::SegmentGroup`] names a nonce and an epoch, not an
/// extent): the drain finds that end by reading the range, and a `{seg}` component is finished
/// only when a read of the group's whole range, from its start, finds it empty.
///
/// # Its room is reserved
///
/// The widest cursor decode accepts encodes to [`RETIRE_CURSOR_MAX_BYTES`], and every obligation
/// is installed within [`RETIRE_VALUE_CEILING`], [`MAX_VALUE_BYTES`] less that room, but for the
/// one that constant's doc excepts, so the drain can write the cursor back without crossing the
/// store's value ceiling. An obligation installed without the reservation (that one, one of an
/// earlier build, or one planted) is held by the drain when its cursor does not fit, rather than
/// sent to a store that would refuse it for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RetireCursor {
    component: RetireComponent,
    entry: u32,
    #[serde(skip_serializing_if = "is_zero")]
    item: u32,
}

/// Whether an item is zero — the `skip_serializing_if` that keeps a cursor's absent item omitted.
const fn is_zero(item: &u32) -> bool {
    *item == 0
}

impl RetireCursor {
    /// The position `entry`, `item` inside `component`. It means something only against a
    /// payload, which is where it is checked: [`decode_retire_obligation`] for one read from the
    /// store, [`RetirePayload::advanced`] for one a drain is about to write.
    pub const fn new(component: RetireComponent, entry: u32, item: u32) -> Self {
        Self {
            component,
            entry,
            item,
        }
    }

    /// The component the drain is in.
    pub const fn component(&self) -> RetireComponent {
        self.component
    }

    /// The next entry of that component the drain has not finished.
    pub const fn entry(&self) -> u32 {
        self.entry
    }

    /// The next item inside that entry; zero for an entry not yet started.
    pub const fn item(&self) -> u32 {
        self.item
    }
}

/// The wire shape of [`RetireCursor`]: closed, so a field this build does not know is a decode
/// error rather than one dropped on the way in and missing from the re-encode the next step puts.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetireCursorWire {
    component: RetireComponent,
    entry: u32,
    #[serde(default)]
    item: u32,
}

impl From<RetireCursorWire> for RetireCursor {
    fn from(wire: RetireCursorWire) -> Self {
        Self::new(wire.component, wire.entry, wire.item)
    }
}

/// The widest `cursor` field decode accepts, as it sits in an obligation value — the comma that
/// joins it to the payload's last component included — in bytes: 69.
///
/// Spelled out rather than computed from the encoder, so the reservation is a reviewable
/// literal: the longest component name (`generation`), the widest entry any component's bound
/// admits (six digits: [`MAX_PART_NUMBER`] and [`crate::metadata::MAX_SEGMENT_INDEX`] are both
/// 999,999, and a list index is below the list's length, which one value bounds) and the widest
/// item (`u32::MAX`). `crates/core/tests/multipart_retire_cursor.rs` checks that this spelling is
/// the encoder's, byte for byte.
pub const RETIRE_CURSOR_MAX_BYTES: usize =
    r#","cursor":{"component":"generation","entry":999999,"item":4294967295}"#.len();

// The six-digit entry above covers every bound decode applies to an entry.
const _: () = assert!(MAX_PART_NUMBER <= 999_999);
const _: () = assert!(metadata::MAX_SEGMENT_INDEX <= 999_999);
const _: () = assert!(MAX_VALUE_BYTES <= 999_999);

/// The value ceiling a retirement obligation is **installed** within: [`MAX_VALUE_BYTES`]
/// less [`RETIRE_CURSOR_MAX_BYTES`], 99,931 bytes. An obligation installed within it can carry
/// any cursor decode accepts and still fit the store's ceiling, so its drain can always write
/// its progress back. Three installers' values can be long. The first two are held to it, the
/// third is not:
///
/// * a Complete measures the part sets its flip installs against this ([`complete`], #1011,
///   #1061);
/// * a flat `{generation}` repeats the chunk list of a root that may be [`MAX_VALUE_BYTES`] long
///   itself, so it can be past this. The operation that removes the root then writes the list out
///   as `seg:` records and installs an obligation naming their group instead (`crate::metadata`'s
///   `owed_generation`, #1180);
/// * a `{chunks}` list names one part's chunks, at most [`MAX_PART_CHUNKS`], and is **not
///   measured**. It is about half of [`MAX_VALUE_BYTES`] at most for references within
///   [`MAX_CHUNKREF_BYTES`], the RS(6,3) width that cap is derived from. Under a scheme with many
///   more fragments a chunk it can be past this, and the drain then holds it if its cursor does
///   not fit.
///
/// The others are a few fixed fields.
pub const RETIRE_VALUE_CEILING: usize = MAX_VALUE_BYTES - RETIRE_CURSOR_MAX_BYTES;

/// The wire shape of [`RetirePayload`] — **closed** (`deny_unknown_fields`) and reading every
/// nested chunk through this module's own [`ChunkRefWire`], for the reasons that type records: a
/// retirement obligation is installed and drained under exact-bytes preconditions
/// (`0016:369-373`, `:667`), so a field silently dropped or defaulted on the way in is a record
/// nothing can precondition on.
///
/// Each component is optional **on the wire** and load-bearing in combination: `0016`'s writer
/// rows install `{session, parts}` (`:665`, `:2193`) and `{parts}` **and/or** `{seg}` (`:356`)
/// as single values under single keys, so the shape is a set of components rather than a closed
/// list of alternatives.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetirePayloadWire {
    #[serde(default)]
    session: bool,
    #[serde(default)]
    parts: Option<PartScopeWire>,
    #[serde(default)]
    chunks: Option<Vec<ChunkRefWire>>,
    #[serde(default)]
    generation: Option<RetireGenerationWire>,
    #[serde(default)]
    seg: Option<SegmentGroup>,
    #[serde(default)]
    cursor: Option<RetireCursorWire>,
}

/// What one retirement obligation owes — the `retire:bytes:<token>` / `retire:records:<token>`
/// value (`0016:355-356`).
///
/// # Why it is a set of components, not a choice between them
///
/// `0016`'s writer rows install **combined** obligations, and a payload type whose arms made
/// them inexpressible would silently force a writer to install two records where the protocol
/// installs one — two keys where `require_absent` and the session's own emptiness gate expect
/// one (`0016:369-380`). The rows, each a single value under a single key:
///
/// | Key | Payload | Row |
/// |---|---|---|
/// | `retire:bytes:s:<id>:<E>` | `{session}` | the abort/reap fence's own spelling (`0016:664`) — the session's staged residue, no part |
/// | `retire:bytes:s:<id>:<E>` | `{session, all}` | a teardown, that residue **and** every part: the `Open` one, the reaper's (`0016:2187`) and the restore fence's ([`SessionRecord::open_teardown`]), and every `Completing`→`Aborting` fence — the restore fence's, the operator abort's, and the reaper's at the residency ceiling `W_session` (#1098, `crates/custodian/src/reaper.rs`) ([`SessionRecord::completing_teardown`]: no part commits outside `Open`, [`upload_part_answer`], `0016:1030`; and 10,000 sparse part numbers encode to 128,916 bytes, past [`crate::metadata::MAX_VALUE_BYTES`], #842) — the **only** row the `all` wildcard has |
/// | `retire:bytes:s:<id>:<E>` | `{session, parts: <set>}` | `0016`'s spelling of the `Completing`→`Aborting` fence (`0016:665`, `:2193`); no writer installs it: the two that are built install `{session, all}`, above |
/// | `retire:bytes:s:<id>:<E>` | `{parts: <set>}` | the root flip's **unnamed** staged parts (`0016:662`, `:919-921`) |
/// | `retire:bytes:s:<id>:<E>:<n>:<a>` | `{chunks: […]}` | a losing writer / re-upload compensation (`0016:659`, `:672`, `:1620`) |
/// | `retire:bytes:g:<inode>:<version>` | `{generation: {…, chunks}}` | supersede or unlink of a **flat** generation, by the chunk list its root carried (`0016:355`, `:668`) |
/// | `retire:bytes:g:<inode>:<version>` | `{generation: {…, segments}}` | supersede or unlink of a **segmented** one, by the `seg:` range its group names (`0016:2417`), or of a flat one whose chunk list is too long for the row above, by the `seg:` records the same batch writes it out to (#1180) — **exactly one of the two**, never both ([`RetiredMap`]) |
/// | `retire:records:s:<id>:<E>` | `{parts: <set>}` | the root flip's **published** parts (`0016:662`, `:919-921`) |
/// | `retire:records:s:<id>:<E>` | `{seg: {…}}` | a `Completing` rollback's dangling segments (`0016:663`, `:665`): Complete's own release once a segment landed, the reaper's `W_completing` rollback ([`SessionRecord::completing_rollback`], #1098), and every `Completing`→`Aborting` fence ([`SessionRecord::completing_teardown`]) |
/// | `retire:records:s:<id>:<E>` | `{parts: <set>, seg: {…}}` | both, in one payload (`0016:356`, "and/or") |
///
/// The one place the record *is* a choice is one level in, and for the opposite reason: whichever
/// arm of [`RetiredMap`] a generation is owed by names all of its bytes, so its two sources are
/// exclusive where the payload's components are combinable.
///
/// Beside what it owes, a payload may carry how far its drain has got: the optional
/// [`RetireCursor`] (#1061), written only by the drain and omitted until then, so every row above
/// is installed byte-identical to a build without it.
///
/// # Its identity lives partly in its key
///
/// The mode is the key's prefix (`0016:434-441`) and the obligation's identity is its token
/// (`0016:358-380`), so this value is decoded **against** the key that names it —
/// [`decode_retire_obligation`], the only entry point, takes both halves. Every component
/// carries the mode and token scope of its own writer row (the `Component` table above), and a
/// payload that disagrees with its key is a typed error rather than a value: one accepted under the
/// wrong token — or the wrong *scope* of token — reclaims one attempt's data while clearing
/// another's obligation, and the loss is invisible because no record names the bytes any more
/// (`0016:369-373`, outcome (a); ADR-0045 decision 1).
///
/// # No `Deserialize`, and no writer-side constructor
///
/// Every other record class in this module derives `Deserialize`, so the store-wide
/// [`crate::metadata::decode`] can read it from a value alone. **This one deliberately does
/// not.** Most of its rules are relations against its key, so a value-only decode would hand a
/// caller a `RetirePayload` that has never met the token naming it — precisely the value
/// ADR-0045 decision 1 says must not exist, and precisely the value the drain (#656–#659) must
/// never act on. Absence of the impl is what makes that unreachable: a `metadata::decode`
/// turbofished with this type does not compile, so the single decode surface is
/// [`decode_retire_obligation`] and the key-relation checks cannot be skipped by reaching for
/// the store-wide seam the sibling records use. [`Serialize`] stays: encoding an
/// already-validated payload is what the canonical-bytes gate and every future writer need.
///
/// There is no free constructor either: a value built without decode's rules is one a writer
/// could make durable without them. The one writer-side route, [`RetireObligation`], mints a
/// payload **with the key it goes under**, for the restore fence's two rows (`{session, all}` and
/// a `Completing` attempt's `{seg}`), the part commit's per-part `{chunks}` row ([`commit`],
/// #1027), the root flip's three rows ([`complete`], #1008) and the Complete fence release's
/// `{seg}` row, the same row the restore fence installs ([`complete`], #1009); the later store
/// round trips (#659) add their rows there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetirePayload {
    /// Omitted when absent rather than spelled `false` (`AGENTS.md:170-172`), so the accepted
    /// set stays exactly the encoder's image.
    #[serde(skip_serializing_if = "is_absent")]
    session: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    parts: Option<PartScope>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    chunks: Vec<ChunkRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation: Option<RetireGeneration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    seg: Option<SegmentGroup>,
    /// The drain's position (#1061). Encoded **last**, after every component, so its bytes are
    /// one suffix of the value and [`RETIRE_CURSOR_MAX_BYTES`] bounds what it adds.
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<RetireCursor>,
}

/// Whether a presence flag is absent — the `skip_serializing_if` that keeps an absent `session`
/// component **omitted** instead of spelled `false`.
const fn is_absent(present: &bool) -> bool {
    !*present
}

impl RetirePayload {
    /// Whether the obligation owes the session's **own staged residue** — its owned `sidx:`
    /// fragments, orphan-marked and then deleted (`0016:355`, `:2587`) — distinct from the parts
    /// it may also name. Never the `mpu:`/`slot:` records themselves: those are the terminal
    /// delete's, and it is gated on this obligation having already drained (`0016:673`).
    pub const fn session(&self) -> bool {
        self.session
    }

    /// Which of the session's parts it owes, if any.
    pub const fn parts(&self) -> Option<&PartScope> {
        self.parts.as_ref()
    }

    /// The chunk list of a per-part obligation — each chunk's stored geometry already judged by
    /// `checked_chunk_scheme`.
    pub fn chunks(&self) -> &[ChunkRef] {
        &self.chunks
    }

    /// The superseded or deleted generation it owes, if any.
    pub const fn generation(&self) -> Option<&RetireGeneration> {
        self.generation.as_ref()
    }

    /// The rolled-back attempt's segment group it owes, if any.
    pub const fn segments(&self) -> Option<&SegmentGroup> {
        self.seg.as_ref()
    }

    /// How far the drain has got, or `None` at the start ([`RetireCursor`]).
    pub const fn cursor(&self) -> Option<&RetireCursor> {
        self.cursor.as_ref()
    }

    /// The same obligation with its drain moved to `cursor` — what a drain step puts back in the
    /// batch that does the work up to it. `mode` is the obligation's own, read from its key.
    ///
    /// The cursor is checked exactly as [`decode_retire_obligation`] checks a stored one, so a
    /// drain can never write a position its own decode would refuse on the next read; the payload
    /// is otherwise unchanged. Whether the result fits the store is the caller's to measure
    /// ([`RETIRE_VALUE_CEILING`] is what makes it fit for an obligation installed within it).
    pub fn advanced(&self, mode: RetireMode, cursor: RetireCursor) -> Result<Self, RecordError> {
        let advanced = Self {
            cursor: Some(cursor),
            ..self.clone()
        };
        advanced.checked_cursor(mode)?;
        Ok(advanced)
    }

    /// The cursor against the payload it stands in (the table on [`RetireCursor`]): carried
    /// component, entry within what the payload lists or the key grammar can spell, and no item
    /// under `retire:records:`. No cursor is always valid: it means the start.
    fn checked_cursor(&self, mode: RetireMode) -> Result<(), RecordError> {
        let Some(cursor) = self.cursor else {
            return Ok(());
        };
        let component = cursor.component.name();
        let entry = cursor.entry;
        let absent = || RecordError::RetireCursorComponentAbsent { component };
        let outside = || RecordError::RetireCursorOutsideWork { component, entry };
        let past = |max: u32| {
            if entry > max {
                Err(RecordError::RetireCursorUnaddressable {
                    component,
                    entry,
                    max,
                })
            } else {
                Ok(())
            }
        };
        let part_number = || {
            PartNumber::new(entry)
                .map(|_| ())
                .map_err(|_| RecordError::RetireCursorUnaddressable {
                    component,
                    entry,
                    max: MAX_PART_NUMBER,
                })
        };
        let listed = |len: usize| {
            if (entry as usize) < len {
                Ok(())
            } else {
                Err(outside())
            }
        };
        match cursor.component {
            RetireComponent::Session if self.session => part_number()?,
            RetireComponent::Parts => match &self.parts {
                Some(PartScope::Set(set)) if set.contains(entry) => {}
                Some(PartScope::Set(_)) => return Err(outside()),
                Some(PartScope::All) => part_number()?,
                None => return Err(absent()),
            },
            RetireComponent::Chunks if !self.chunks.is_empty() => listed(self.chunks.len())?,
            RetireComponent::Generation => match self.generation.as_ref().map(|g| &g.map) {
                Some(RetiredMap::Flat(chunks)) => listed(chunks.len())?,
                Some(RetiredMap::Segmented(_)) => past(metadata::MAX_SEGMENT_INDEX)?,
                None => return Err(absent()),
            },
            RetireComponent::Seg if self.seg.is_some() => past(metadata::MAX_SEGMENT_INDEX)?,
            RetireComponent::Session | RetireComponent::Chunks | RetireComponent::Seg => {
                return Err(absent())
            }
        }
        if mode == RetireMode::Records && cursor.item != 0 {
            return Err(RecordError::RetireCursorItemInRecordsMode {
                component,
                item: cursor.item,
            });
        }
        Ok(())
    }

    /// The components this payload actually carries, each with the mode and token scope its
    /// writer row fixes. An absent component is silent: it is checked against nothing.
    ///
    /// The two `parts` spellings are **two rows** of that table, not one: an explicit set is
    /// installed under either mode, while the `all` wildcard has exactly one writer row
    /// (`0016:2187`) — so they are looked up as different components and a wildcard can never
    /// inherit an explicit set's permissions.
    fn present_components(&self) -> impl Iterator<Item = Component> + '_ {
        [
            (self.session, SESSION_COMPONENT),
            (
                matches!(self.parts, Some(PartScope::Set(_))),
                PARTS_COMPONENT,
            ),
            (
                matches!(self.parts, Some(PartScope::All)),
                ALL_PARTS_COMPONENT,
            ),
            (!self.chunks.is_empty(), CHUNKS_COMPONENT),
            (self.generation.is_some(), GENERATION_COMPONENT),
            (self.seg.is_some(), SEG_COMPONENT),
        ]
        .into_iter()
        .filter_map(|(present, component)| present.then_some(component))
    }

    /// The one rule that holds wherever the value is decoded, key or no key: the obligation owes
    /// **something**. A payload carrying no component at all is residue nothing drains — a drain
    /// would mark nothing, delete the obligation, and record the work as done.
    ///
    /// Its per-component forms are their own types' rules, already applied by the time a payload
    /// exists, and each names the component it found rather than the whole value: an empty part
    /// set is unrepresentable ([`PartNumberSet`]), a present-but-empty chunk list is refused
    /// where it is read ([`checked_chunks`], which also judges every chunk's geometry there), and
    /// a generation naming neither of its two reclamation sources is refused by
    /// [`RetireGeneration`]'s own decode.
    fn checked_shape(&self) -> Result<(), RecordError> {
        if self.present_components().next().is_none() {
            return Err(RecordError::RetireObligationOwesNothing {
                component: "payload",
            });
        }
        Ok(())
    }

    /// The rules **only a key-taking decode can make** — the payload against the key that names
    /// it:
    ///
    /// * **mode** — each component's mode is its writer row's (`0016:434-441`): `chunks`,
    ///   `generation` and `session` orphan-mark, so they are `retire:bytes:` only; `seg` must
    ///   never orphan anything, so it is `retire:records:` only (`0016:2347-2350`). Two
    ///   components whose modes differ therefore cannot share a payload at all, which is what
    ///   keeps every cross-component combination `0016` does not install unrepresentable rather
    ///   than separately refused;
    /// * **token scope** — a `generation` lives only under a `g:` token and every other
    ///   component only under an `s:` one, and the `s:` token's optional
    ///   `:<part-number>:<attempt-id>` suffix is present for exactly the per-part component
    ///   (`0016:358-366`);
    /// * **generation identity** — a `generation` names the same `(inode, version)` its `g:`
    ///   token does;
    /// * **segment epoch** — a `seg` group's epoch is its token's epoch, exactly;
    /// * **the wildcard's one row** — `parts: "all"` is legal only in the session teardown
    ///   `{session, all}` the reaper's `Open` arm installs (`0016:2187`). The mode half is the
    ///   `ALL_PARTS_COMPONENT` row above; the `session` half is here, because it is a relation
    ///   between two components rather than between one component and the key. `all` is the
    ///   instruction to enumerate the session's own `part:<id>:` range **at drain time**, and
    ///   only a teardown fence makes that range immutable (`0016:664`, `:2187`); without the
    ///   teardown it would name whatever a still-live session happens to hold when the drain
    ///   arrives;
    /// * **the drain cursor** — a [`RetireCursor`] stands in a component the payload carries, at
    ///   an entry the payload lists or the key grammar can spell, and under `retire:records:`
    ///   names no item (#1061). It is judged last, against components already proved to belong
    ///   under this key.
    ///
    /// ## What the segment check does **not** prove
    ///
    /// It binds the **epoch component only**. A segment group's nonce is deliberately
    /// independent of the upload id, because segment records outlive the `mpu:` tombstone that
    /// would otherwise be their only reuse guard (`0016:499-509`), so a *foreign* session's
    /// group carrying the right epoch is **not** detectable at decode — the group's identity is
    /// the installing writer's to establish and the drain's to act on (#656–#659). What this
    /// check does establish is the property `require_absent` needs: **one canonical key per
    /// obligation**. The fence that ends an attempt is the batch that installs the obligation
    /// naming that attempt's segments (`0016:663-665`, `:2357-2362`), and it preconditions on
    /// `require(mpu == Completing@E)`, so `E` is both the token's epoch and the epoch whose
    /// `seg:` keys the payload names. Admitting `E ± 1` as well would give one obligation
    /// several legal keys, and an installer's `require_absent` on one of them cannot see the
    /// others: the same obligation is installed and drained twice (`0016:369-373`).
    fn checked_against_key(
        &self,
        mode: RetireMode,
        token: &RetireToken,
    ) -> Result<(), RecordError> {
        for component in self.present_components() {
            component.checked_mode(mode)?;
            component.checked_scope(token)?;
        }
        if matches!(self.parts, Some(PartScope::All)) && !self.session {
            return Err(RecordError::RetireAllPartsWithoutSession);
        }
        // Both relations below are reached only for a token kind the scope check has already
        // proved, so neither arm can silently skip its rule: a `generation` under anything but a
        // `g:` token, or a `seg` under anything but an `s:` one, has returned above.
        if let (Some(generation), RetireToken::Generation { inode, version }) =
            (&self.generation, token)
        {
            if generation.inode != *inode || generation.version != *version {
                return Err(RecordError::RetireGenerationIdentityMismatch {
                    key_inode: *inode,
                    key_version: *version,
                    payload_inode: generation.inode,
                    payload_version: generation.version,
                });
            }
        }
        if let (Some(group), RetireToken::Session { epoch, .. }) = (&self.seg, token) {
            if group.epoch() != *epoch {
                return Err(RecordError::RetireSegmentEpochMismatch {
                    key_epoch: *epoch,
                    segment_epoch: group.epoch(),
                });
            }
        }
        // Last: the drain's position, judged against components already proved to belong under
        // this key, and against the mode, which decides whether its entries have items.
        self.checked_cursor(mode)
    }
}

impl Component {
    /// The mode half of this component's writer row (`0016:434-441`).
    fn checked_mode(self, mode: RetireMode) -> Result<(), RecordError> {
        match self.mode {
            Some(required) if required != mode => Err(RecordError::RetireModeMismatch {
                key_mode: mode,
                component: self.name,
            }),
            _ => Ok(()),
        }
    }

    /// The token half of this component's writer row (`0016:358-366`) — the kind of token, and
    /// for a session token whether it names a part attempt.
    fn checked_scope(self, token: &RetireToken) -> Result<(), RecordError> {
        let scope_mismatch = |named| {
            Err(RecordError::RetireTokenScopeMismatch {
                token: named,
                component: self.name,
            })
        };
        let suffix_mismatch = |token_names_part| {
            Err(RecordError::RetireTokenSuffixMismatch {
                component: self.name,
                token_names_part,
            })
        };
        match (self.scope, token) {
            (TokenScope::Generation, RetireToken::Session { .. }) => scope_mismatch("s:"),
            (TokenScope::SessionWide | TokenScope::PerPart, RetireToken::Generation { .. }) => {
                scope_mismatch("g:")
            }
            (TokenScope::SessionWide, RetireToken::Session { part: Some(_), .. }) => {
                suffix_mismatch(true)
            }
            (TokenScope::PerPart, RetireToken::Session { part: None, .. }) => {
                suffix_mismatch(false)
            }
            _ => Ok(()),
        }
    }
}

impl TryFrom<RetirePayloadWire> for RetirePayload {
    type Error = RecordError;

    fn try_from(wire: RetirePayloadWire) -> Result<Self, RecordError> {
        let payload = Self {
            session: wire.session,
            parts: wire.parts.map(PartScope::try_from).transpose()?,
            chunks: wire
                .chunks
                .map(|chunks| checked_chunks(chunks, "chunks"))
                .transpose()?
                .unwrap_or_default(),
            generation: wire
                .generation
                .map(RetireGeneration::try_from)
                .transpose()?,
            seg: wire.seg,
            cursor: wire.cursor.map(RetireCursor::from),
        };
        payload.checked_shape()?;
        Ok(payload)
    }
}

/// Decode a retirement obligation from **both halves of the record** — its key ([`retire_key`])
/// and its value — returning everything the pair means: the **mode** and the **token** the key
/// names, beside the payload the value carries.
///
/// The mode is part of the answer, not merely a check made and dropped, because it is what the
/// drain *dispatches* on and the two modes are opposite instructions over the same payload shape
/// (`0016:434-441`): `retire:bytes:{parts}` orphan-marks those parts' fragments and then deletes
/// their records, while `retire:records:{parts}` deletes records whose bytes a published object
/// still protects and must **never** orphan-mark anything. A caller holding only
/// `(token, payload)` would have to re-parse the key to tell them apart — a second spelling of a
/// decision this decode has already made, and the one place a drain could get it backwards.
///
/// The key is a parameter because most of this record class's rules are relations between the
/// two halves, and a decode that cannot see the key can check none of them: the **mode**
/// (`0016:434-441`), the token **scope** and its per-part **suffix** (`0016:358-366`), the
/// generation **identity**, the segment group's **epoch** (`0016:2357-2362`) and the one writer
/// row the `all` wildcard has (`0016:2187`). An obligation's identity lives partly in its token —
/// that is the whole point of `require_absent` on the key (`0016:369-373`) — so a value-only
/// decoder would vouch for a payload it has no way to attribute, which is how a drain comes to
/// reclaim one attempt's data while clearing another's. That is also why [`RetirePayload`] has no
/// `Deserialize`: this is not merely the *recommended* decode surface, it is the only one that
/// exists.
///
/// The value's own rules (an obligation or one component owing nothing, an unsupported nested
/// chunk geometry, a non-canonical part-number set) are each type's own and hold wherever the
/// value is decoded; they are applied **first**, so a torn value is attributed to the rule it
/// broke rather than to the key it happens to sit under — the order
/// [`decode_session_record`]/[`decode_part_record`] apply. It closes with the canonical-bytes
/// gate every decoder in this module closes with (`require_canonical`): every retirement
/// obligation is installed and drained under exact-bytes preconditions (`0016:369-373`, `:667`),
/// so a re-encode that is not the identity is a record nothing can precondition on.
pub fn decode_retire_obligation(
    key: &[u8],
    value: &[u8],
) -> Result<(RetireMode, RetireToken, RetirePayload), RecordError> {
    let (mode, token) = parse_retire_key(key)?;
    let wire: RetirePayloadWire =
        metadata::decode(value).map_err(|err| RecordError::MalformedRecordValue {
            namespace: "retire:",
            detail: err.to_string(),
        })?;
    let payload = RetirePayload::try_from(wire)?;
    payload.checked_against_key(mode, &token)?;
    Ok((mode, token, require_canonical(payload, value, "retire:")?))
}

/// A retirement obligation **as a writer installs it**: key and payload minted by one constructor,
/// so they cannot disagree — the writer-side mirror of [`decode_retire_obligation`]. Its
/// constructors are the teardown fence's rows ([`SessionRecord::open_teardown`], which the
/// restore fence and Abort commit, and [`SessionRecord::completing_teardown`]), the part
/// commit's per-part `{chunks}` row (`RetireObligation::part_chunks`, [`commit`]), the root
/// flip's three rows: the published parts' `{parts}` records, the unnamed parts' `{parts}` bytes
/// and a superseded `{generation}` (`RetireObligation::published_parts`,
/// `RetireObligation::unnamed_parts`, `RetireObligation::superseded_generation`, [`complete`],
/// #1008), and the Complete fence release's `{seg}` row once a segment batch of the attempt
/// landed (`RetireObligation::attempt_segments`, the row `completing_teardown` and the reaper's
/// `W_completing` rollback, [`SessionRecord::completing_rollback`], install too, [`complete`],
/// #1009, #1098). A later writer's row is added as its own constructor, never as a
/// payload handed in beside a key the caller chose. That is what lets [`abort::fence_batch`],
/// the part commit, the flip and the release write only obligations this decoder accepts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetireObligation {
    mode: RetireMode,
    token: RetireToken,
    payload: RetirePayload,
}

impl RetireObligation {
    /// `retire:bytes:s:<upload-id>:<epoch>` owing `{session, parts: "all"}` (`0016:2187`) — a pair
    /// [`decode_retire_obligation`] accepts (pinned by this module's `open_teardown` test).
    pub(super) fn session_teardown(upload_id: &UploadId, epoch: u64) -> Self {
        Self {
            mode: RetireMode::Bytes,
            token: RetireToken::Session {
                upload_id: upload_id.clone(),
                epoch,
                part: None,
            },
            payload: RetirePayload {
                session: true,
                parts: Some(PartScope::All),
                chunks: Vec::new(),
                generation: None,
                seg: None,
                cursor: None,
            },
        }
    }

    /// `retire:records:s:<upload-id>:<E>` owing `{seg: group}` (`0016:665`), the token's epoch the
    /// group's, as [`decode_retire_obligation`] requires.
    pub(super) fn attempt_segments(upload_id: &UploadId, group: SegmentGroup) -> Self {
        Self {
            mode: RetireMode::Records,
            token: RetireToken::Session {
                upload_id: upload_id.clone(),
                epoch: group.epoch(),
                part: None,
            },
            payload: RetirePayload {
                session: false,
                parts: None,
                chunks: Vec::new(),
                generation: None,
                seg: Some(group),
                cursor: None,
            },
        }
    }

    /// `retire:bytes:s:<upload-id>:<epoch>:<part-number>:<attempt-id>` owing `{chunks}`
    /// (`0016:358-373`, `:660`, `:673`): the chunks one part attempt's batch leaves with no naming
    /// record, the prior part's a re-upload replaces or the attempt's own that its compensation
    /// releases. `epoch` is the session epoch that batch requires. Refuses what
    /// [`decode_retire_obligation`] refuses, an empty list included
    /// ([`RecordError::RetireObligationOwesNothing`]), so a caller with nothing to retire installs
    /// no obligation at all.
    pub(crate) fn part_chunks(
        upload_id: &UploadId,
        epoch: u64,
        part_number: PartNumber,
        attempt_id: &AttemptId,
        chunks: &[ChunkRef],
    ) -> Result<Self, RecordError> {
        if chunks.is_empty() {
            return Err(RecordError::RetireObligationOwesNothing {
                component: "chunks",
            });
        }
        for chunk in chunks {
            checked_chunk_scheme(chunk)?;
        }
        Ok(Self {
            mode: RetireMode::Bytes,
            token: RetireToken::Session {
                upload_id: upload_id.clone(),
                epoch,
                part: Some((part_number, attempt_id.clone())),
            },
            payload: RetirePayload {
                session: false,
                parts: None,
                chunks: chunks.to_vec(),
                generation: None,
                seg: None,
                cursor: None,
            },
        })
    }

    /// `retire:records:s:<upload-id>:<epoch>` owing `{parts: published}` (`0016:356`, `:663`,
    /// `:910-925`): the `part:` and `psum:` records of the parts a root flip **published**, whose
    /// bytes the root installed in the same batch now protects. Never a part the Complete left
    /// unnamed: those go to [`Self::unnamed_parts`], so their bytes are marked before their records
    /// are deleted. `epoch` is the `Completing` epoch the flip requires.
    pub(crate) fn published_parts(upload_id: &UploadId, epoch: u64, parts: PartNumberSet) -> Self {
        Self::part_set(RetireMode::Records, upload_id, epoch, parts)
    }

    /// `retire:bytes:s:<upload-id>:<epoch>` owing `{parts: unnamed}` (`0016:663`, `:910-925`): the
    /// staged parts a root flip left unnamed, one obligation that orphan-marks their bytes and then
    /// deletes their `part:` and `psum:` records. `epoch` is the `Completing` epoch the flip
    /// requires.
    pub(crate) fn unnamed_parts(upload_id: &UploadId, epoch: u64, parts: PartNumberSet) -> Self {
        Self::part_set(RetireMode::Bytes, upload_id, epoch, parts)
    }

    /// The two rows above: `{parts: <set>}` under the suffix-free session token, in `mode`.
    fn part_set(mode: RetireMode, upload_id: &UploadId, epoch: u64, parts: PartNumberSet) -> Self {
        Self {
            mode,
            token: RetireToken::Session {
                upload_id: upload_id.clone(),
                epoch,
                part: None,
            },
            payload: RetirePayload {
                session: false,
                parts: Some(PartScope::Set(parts)),
                chunks: Vec::new(),
                generation: None,
                seg: None,
                cursor: None,
            },
        }
    }

    /// `retire:bytes:g:<inode>:<version>` owing `{generation: {inode, version, map}}` (`0016:355`,
    /// `:663`, `:2417`): the generation a commit superseded or deleted, by the one map that names
    /// its bytes. Refuses what [`decode_retire_obligation`] refuses: an empty flat list
    /// ([`RecordError::RetireObligationOwesNothing`]), so a zero-byte prior installs no obligation,
    /// and a chunk whose scheme the coder does not support.
    pub(crate) fn superseded_generation(
        inode: InodeId,
        version: u64,
        map: RetiredMap,
    ) -> Result<Self, RecordError> {
        if let RetiredMap::Flat(chunks) = &map {
            if chunks.is_empty() {
                return Err(RecordError::RetireObligationOwesNothing {
                    component: "generation.chunks",
                });
            }
            for chunk in chunks {
                checked_chunk_scheme(chunk)?;
            }
        }
        Ok(Self {
            mode: RetireMode::Bytes,
            token: RetireToken::Generation { inode, version },
            payload: RetirePayload {
                session: false,
                parts: None,
                chunks: Vec::new(),
                generation: Some(RetireGeneration {
                    inode,
                    version,
                    map,
                }),
                seg: None,
                cursor: None,
            },
        })
    }

    /// The key it is installed under ([`retire_key`]).
    pub fn key(&self) -> Vec<u8> {
        retire_key(self.mode, &self.token)
    }

    /// What it owes: the value, through [`crate::metadata::encode`].
    pub const fn payload(&self) -> &RetirePayload {
        &self.payload
    }

    /// The value it is installed with: [`Self::payload`] through [`crate::metadata::encode`]. The
    /// bytes a writer puts at [`Self::key`], so they are what the installer ceiling
    /// ([`RETIRE_VALUE_CEILING`]) measures: a Complete sizes its flip's part sets by this (#1011,
    /// #1061).
    pub(crate) fn value(&self) -> bytes::Bytes {
        metadata::encode(&self.payload)
    }
}
