use super::*;

// ===========================================================================
// 5. The admission ledger — the `mpuctl` record VALUE (`0016:348`)
// ===========================================================================

/// Half [`SCAN_CAP`] — the cardinality ceiling `0016` states two of this record's rules
/// against: the per-session owned-`sidx:` population (`0016:1471`, `:2098`) and the
/// `MAX_SESSIONS` clamp that keeps the reaper's `scan("mpu:")` inside one complete-or-fail
/// scan (`0016:1470`).
///
/// [`SCAN_CAP`] earns a place at **decode** where a live capacity knob does not: it is a
/// **seam** constant, documented in the trait crate as "a correctness constraint, not a
/// tuning knob" (`crates/traits/src/lib.rs:272-286`) — one number every backend of the trait
/// must agree on, not a number a deployment chooses. Refusing a stored record against it is
/// therefore refusing it against the format's own arithmetic, and no operator action can make
/// a durable ledger unreadable (`0016:390-402`, the boundary
/// [`crate::metadata::MAX_ROOT_SEGMENTS`] draws for the other direction).
pub(super) const SCAN_HALF: u64 = (SCAN_CAP as u64) / 2;

/// The budget **profile** tuple `mpuctl` stores and every admitter and custodian compares
/// whole (`0016:348`): `(W_ref, MAX_PART_CHUNKS, MAX_PARTS_PER_SESSION, MAX_INFLIGHT_PARTS,
/// MAX_STAGED_CHUNKS)`. Stored rather than derived per gateway because equal quotients can
/// hide unequal footprints, so a rolling configuration change cannot leave two gateways
/// enforcing different bounds (`0016:2605`, X76; `0016:2593`, X64).
///
/// The fields are private behind the one fallible conversion every surface funnels through
/// (`TryFrom<BudgetWire>`, the rules `Budget::checked_rules` states), so no `Budget` exists
/// whose own derivations are undefined: [`Budget::u_ref`] and [`Budget::max_sessions`] are
/// total for every value of this type, and a tuple that would make them otherwise is an error
/// at the boundary rather than a value inside the program (ADR-0045, parse-don't-validate). A
/// writer-side constructor is deliberately absent: the first writer, [`create::create_session`],
/// takes the profile it admits against from its caller as a decoded `Budget` and stores it
/// whole, and a knob-range check over an operator's *configuration* is a different boundary,
/// #508's and #655's (`0016:1458-1466`).
///
/// The wire shape is **closed** (`deny_unknown_fields`) for the reason [`AdmissionRecord`]
/// records: this tuple is part of the value CAS compares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "BudgetWire")]
pub struct Budget {
    pub(super) w_ref: u64,
    pub(super) max_part_chunks: u32,
    pub(super) max_parts_per_session: u32,
    pub(super) max_inflight_parts: u32,
    pub(super) max_staged_chunks: u32,
}

impl Budget {
    /// The **shipped** profile — the five constants of section 14 ([`W_REF`],
    /// [`MAX_PART_CHUNKS`], [`MAX_PARTS_PER_SESSION`], [`MAX_INFLIGHT_PARTS`],
    /// [`MAX_STAGED_CHUNKS`]) as one `Budget`. It is the profile a custodian built from this tree
    /// holds as its own and compares the stored `mpuctl` profile against before it acts
    /// (`0016:2063-2072`, the reaper's profile check). Not a writer-side constructor: it builds
    /// no value of a caller's choosing, only the one already held to this type's rules at compile
    /// time.
    pub const fn shipped() -> Self {
        SHIPPED_PROFILE
    }

    /// `W_ref` — the reconcile pass's staged-reference memory budget, in chunk-refs.
    pub const fn w_ref(&self) -> u64 {
        self.w_ref
    }

    /// `MAX_PART_CHUNKS` — chunk-refs one `part:` record may hold.
    pub const fn max_part_chunks(&self) -> u32 {
        self.max_part_chunks
    }

    /// `MAX_PARTS_PER_SESSION` — committed parts one session may hold.
    pub const fn max_parts_per_session(&self) -> u32 {
        self.max_parts_per_session
    }

    /// `MAX_INFLIGHT_PARTS` — the `slot:` key space, hence parts in flight per session.
    pub const fn max_inflight_parts(&self) -> u32 {
        self.max_inflight_parts
    }

    /// `MAX_STAGED_CHUNKS` — chunk-refs a session may hold in committed `part:` records.
    pub const fn max_staged_chunks(&self) -> u32 {
        self.max_staged_chunks
    }

    /// The worst-case **owned `sidx:` population of one session** — `MAX_INFLIGHT_PARTS ×
    /// MAX_PART_CHUNKS`, the quantity `0016` bounds by `SCAN_CAP/2` (`0016:1471`, `:2098`) and
    /// charges twice in [`Budget::u_ref_exact`]'s second term (`0016:1469`).
    ///
    /// **One definition, used by both**, so the rule (G5) and the charge can never disagree
    /// about what "in-flight owned refs" means — the reason `checked_chunk_bytes` exists for
    /// the other cross-checked quantity in this repo (`metadata.rs:1208-1218`). Section 14's
    /// fleet-wide [`MAX_OWNED_FLEET`] is this product times the session limit, for the same
    /// reason.
    ///
    /// This and the derivations below are `const fn` so that section 14's shipped
    /// [`U_REF`] and [`MAX_SESSIONS`] are evaluated **by** them rather than by a second spelling
    /// of the formula. That is also why the widening is `as`: `u128::from` is a trait call,
    /// which a `const fn` cannot make.
    pub(super) const fn inflight_owned_refs(&self) -> u128 {
        self.max_inflight_parts as u128 * self.max_part_chunks as u128
    }

    /// `U_ref` in **exact** integers, verbatim `0016:1469`:
    ///
    /// ```text
    /// U_ref = min( (MAX_PARTS_PER_SESSION + MAX_INFLIGHT_PARTS) x MAX_PART_CHUNKS ,
    ///              MAX_STAGED_CHUNKS + 2 x MAX_INFLIGHT_PARTS x MAX_PART_CHUNKS )
    /// ```
    ///
    /// The first term is the raw part-number space; the second is the enforced staged ceiling
    /// plus the bounded commit overshoot plus the in-flight owned entries — each part charged
    /// its **full** `max_part_chunks`, because a part is not one unit (`0016:1469`). Which
    /// term binds is a property of the profile, not a formality: at maximal parts the raw term
    /// charges far more than Complete would let the session publish, which is why the ceiling
    /// term exists at all.
    ///
    /// **The `u128` width is load-bearing rather than defensive.** A decoder evaluates this
    /// over bytes it has not yet judged (G7 does, on a candidate), so both terms are computed
    /// from values a torn record may set to their field maxima: at `max_staged_chunks =
    /// u32::MAX` the second term leaves `u32`, and at maximal `max_part_chunks` the first
    /// leaves `u64` — while the `min` can make the leaving term irrelevant, so a record that
    /// names it may still be legal and must still decode. Same-width arithmetic answers those
    /// two cases with a panic (debug overflow checks) or a wrapped verdict (release); `u128`
    /// answers both with the mathematical value, and every operand here is at most `2^65`, so
    /// the width itself cannot overflow. ADR-0045 names checked arithmetic for the same reason
    /// on `InodeRecord` version increments and `PendingEntry` lease timestamps
    /// (`docs/design/adr/0045-metadata-validation-boundaries.md:73-74`).
    const fn u_ref_exact(&self) -> u128 {
        let raw = (self.max_parts_per_session as u128 + self.max_inflight_parts as u128)
            * self.max_part_chunks as u128;
        let ceiling = self.max_staged_chunks as u128 + 2 * self.inflight_owned_refs();
        // `raw.min(ceiling)`, which a `const fn` cannot call (`Ord` is not a const trait).
        raw - raw.saturating_sub(ceiling)
    }

    /// `U_ref` — this profile's worst-case per-session staged-reference footprint
    /// (`Budget::u_ref_exact`, `0016:1469`).
    ///
    /// Total, and `u64` rather than the `u128` it is computed in: G7 refuses any tuple whose
    /// `U_ref` exceeds its own `w_ref`, and `w_ref` is a `u64`, so every `Budget` that exists
    /// has a `U_ref` inside the width its budget is stated in. The narrowing therefore states
    /// a type invariant the way [`crate::metadata::encode`] states serialization's
    /// (`metadata.rs:1562-1566`) — not a fallible step with a hidden failure mode.
    pub const fn u_ref(&self) -> u64 {
        let exact = self.u_ref_exact();
        assert!(exact as u64 as u128 == exact, "G7 bounds U_ref by w_ref");
        exact as u64
    }

    /// `MAX_SESSIONS = min( ⌊W_ref / U_ref⌋ , SCAN_CAP/2 )` — **derived, never chosen**
    /// (`0016:1470`).
    ///
    /// Both terms bind. The quotient is the memory bound the reconcile pass is sized for
    /// (`Σ_sessions U_ref ≤ W_ref` by construction); the `SCAN_CAP/2` term is a clamp the
    /// implementation applies rather than an operator range check, because `W_ref` is sized
    /// from host RAM and `U_ref` from the caps — a legal pairing (a large `W_ref` with small
    /// parts) makes the quotient exceed `SCAN_CAP` and break the reaper's `scan("mpu:")`.
    /// The clamp is what makes the two bounds compose.
    ///
    /// Total: G1 ∧ G2 put `U_ref ≥ 1`, so the division always has a divisor.
    ///
    /// **The one spelling.** [`AdmissionRecord`]'s G8 checks a stored `max_sessions` against
    /// it, section 14's [`MAX_SESSIONS`] is it evaluated at the shipped profile, and
    /// [`knob_clamps_hold`] checks a configured value against it: three consumers of one
    /// derivation, because two derivations of one budget are how a session gets admitted
    /// against a number the reconcile host cannot hold (`docs/principles.md` §5 C-1).
    pub const fn max_sessions(&self) -> u64 {
        let quotient = self.w_ref / self.u_ref();
        // `quotient.min(SCAN_HALF)`, which a `const fn` cannot call.
        quotient - quotient.saturating_sub(SCAN_HALF)
    }

    /// The **contention budget** of a create admitting against this profile: how many of its
    /// admission commits may be lost (the `mpuctl` CAS lost, a `Conflict` with nothing moved, or
    /// an outcome the store could not report) before it refuses with
    /// [`Backpressure::AdmissionContention`]. It is this profile's own [`Self::max_sessions`]
    /// (#894).
    ///
    /// A contention refusal is therefore bounded, not ruled out: the create lost or could not
    /// settle its commit this many times. On a store whose `Conflict` means another committed
    /// batch wrote a precondition key (redb, FoundationDB), with no unknown outcomes, each loss
    /// is the ledger moving. On TiKV a locking read that meets another writer's lock also answers
    /// `Conflict` with nothing moved, so lock contention alone can spend it on a ledger with room.
    /// Following the profile in effect rather than the shipped [`MAX_SESSIONS`] is what keeps a
    /// deployment with a larger profile from refusing creates sooner than its own limit. The
    /// cast is exact: `max_sessions ≤ SCAN_CAP/2` by its own clamp.
    pub const fn admission_cas_attempts(&self) -> u32 {
        self.max_sessions() as u32
    }

    /// The profile's whole rule set, in one place and applied wherever a [`Budget`] can come
    /// into existence — the shape `InodeRecord::checked_shape` uses for the other cross-field
    /// record invariant in this repo (`metadata.rs:1458-1474`).
    ///
    /// **These are record rules, not a configuration validator.** Every one relates the
    /// tuple's own stored components to each other or to a constant of the **format** that
    /// cannot move under a stored record — [`MAX_PART_NUMBER`] and `SCAN_CAP/2`. The knob
    /// *ranges* `0016` settles for an operator's choice (the `max_chunkref_bytes`
    /// value-ceiling on `MAX_PART_CHUNKS`, the `B_ops` clamp, the
    /// `MAX_ROOT_SEGMENTS × MAX_SEG_CHUNKS` ceiling on `MAX_STAGED_CHUNKS`) are deliberately
    /// **absent**: [`knob_clamps_hold`] checks them over a whole configuration (section 14,
    /// which applies these rules too), and `0016:1466`/`:1468` enforce them where work is
    /// admitted (`UploadPart`, part commit). A decode that consulted one would make a durable
    /// ledger unreadable the day a deployment moved it — what `0016:390-402` and
    /// [`crate::metadata::MAX_ROOT_SEGMENTS`] both forbid, and this ledger is the record every
    /// teardown path must read to decrement `count`.
    ///
    /// `max_parts_per_session ≥ 1` and `max_inflight_parts ≤ MAX_SLOT_INDEX + 1` are
    /// deliberately **not** rules of their own: G2 ∧ G4 implies the first, and G3 ∧ G4 binds
    /// the second tighter than [`MAX_SLOT_INDEX`] would ([`MAX_PART_NUMBER`] is `999_999`).
    pub(super) fn checked_rules(&self) -> Result<(), RecordError> {
        // G1 (`0016:1466`, `> 0`) — the totality precondition, checked FIRST and before any
        // derivation: at zero, `U_ref` is zero and `MAX_SESSIONS`' quotient has no divisor.
        if self.max_part_chunks == 0 {
            return Err(RecordError::MaxPartChunksZero);
        }
        // G2 (`0016:1471`, the range `[1, …]`) — the second half of that precondition.
        if self.max_inflight_parts == 0 {
            return Err(RecordError::MaxInflightPartsZero);
        }
        // G3 — the `part:` key space, the only bound `0016`'s knob table leaves for this cap.
        if self.max_parts_per_session > MAX_PART_NUMBER {
            return Err(RecordError::PartsPerSessionUnaddressable {
                max_parts_per_session: self.max_parts_per_session,
            });
        }
        // G4 (`0016:1471` clamp 1).
        if self.max_inflight_parts > self.max_parts_per_session {
            return Err(RecordError::InflightPartsExceedParts {
                max_inflight_parts: self.max_inflight_parts,
                max_parts_per_session: self.max_parts_per_session,
            });
        }
        // G5 (`0016:1471`, `:2098`) — the same owned-`sidx:` product `U_ref`'s ceiling term
        // charges, exact in `u128`, so no wrap can defeat the comparison.
        let owned_sidx = self.inflight_owned_refs();
        if owned_sidx > u128::from(SCAN_HALF) {
            return Err(RecordError::StagingRangeUnscannable { owned_sidx });
        }
        // G6 (`0016:1468`, the lower end of the settled range).
        if self.max_staged_chunks < self.max_part_chunks {
            return Err(RecordError::StagedChunksBelowPart {
                max_staged_chunks: self.max_staged_chunks,
                max_part_chunks: self.max_part_chunks,
            });
        }
        // G7 (`0016:1473`, `W_ref`'s range `[U_ref, deployment RAM]`) — against the exact
        // `u128` footprint, so one past `u64` compares as the number it is rather than as a
        // saturated stand-in. It is also what makes [`Budget::u_ref`]'s narrowing total.
        let u_ref = self.u_ref_exact();
        if u128::from(self.w_ref) < u_ref {
            return Err(RecordError::BudgetBelowFootprint {
                w_ref: self.w_ref,
                u_ref,
            });
        }
        Ok(())
    }
}

/// The wire shape of [`Budget`], field order and names exactly as `0016:348` states them.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BudgetWire {
    w_ref: u64,
    max_part_chunks: u32,
    max_parts_per_session: u32,
    max_inflight_parts: u32,
    max_staged_chunks: u32,
}

impl TryFrom<BudgetWire> for Budget {
    type Error = RecordError;

    fn try_from(wire: BudgetWire) -> Result<Self, RecordError> {
        // The candidate is a local value, returned only once every rule holds — so no caller
        // can hold a `Budget` that broke one, and the rules can be stated over the same
        // derivations the type exposes rather than over a parallel copy of them.
        let budget = Self {
            w_ref: wire.w_ref,
            max_part_chunks: wire.max_part_chunks,
            max_parts_per_session: wire.max_parts_per_session,
            max_inflight_parts: wire.max_inflight_parts,
            max_staged_chunks: wire.max_staged_chunks,
        };
        budget.checked_rules()?;
        Ok(budget)
    }
}

/// The **admission ledger** singleton, the value under [`MPUCTL_KEY`]: one record, three
/// fields, CAS'd **whole**, so the count and the limit it was checked against can never be
/// read apart (`0016:348`, decision 6).
///
/// `max_sessions` is checked against `profile` at decode because it is **derived**
/// ([`Budget::max_sessions`], `0016:1470`) and never independently chosen. Admission enforces
/// the **stored** limit — deliberately, so every gateway in the fleet agrees on one number
/// (`0016:2593`, X64) — which is exactly why the stored number may not be free: a torn ledger
/// naming a larger `max_sessions` than its own profile derives would be trusted fleet-wide,
/// and `Σ_sessions U_ref ≤ W_ref`, the bound the whole reconcile pass is sized for, would be
/// exceeded on hosts that never observe the overrun (an OOM landing on the maintenance plane
/// rather than on the gateway that caused it).
///
/// `count` is deliberately **not** checked against `max_sessions`. Occupancy above a lowered
/// cap is legitimate live state, not a torn identity: a profile lowered while sessions are
/// live leaves the ledger over its new cap until the population drains, and admission simply
/// refuses to grow it. Refusing it at decode would make the ledger unreadable exactly when
/// every teardown path needs to read it to decrement `count` — wedging multipart fleet-wide
/// with no path that clears it (`0016:390-402`; the same liberal-on-read boundary
/// [`crate::metadata::MAX_ROOT_SEGMENTS`] draws). The line this record class settles: two
/// stored spellings of **one** quantity (`max_sessions` versus what `profile` derives) are a
/// decode error; one quantity merely being large relative to another (`count` versus
/// `max_sessions`) is not.
///
/// # Serialization identity, stated with its domain
///
/// For bytes **this codec wrote**, decode→encode is byte-identical: every field is required,
/// none is optional, defaulted or skipped, and the wire shape is **closed**
/// (`deny_unknown_fields`), so [`crate::metadata::encode`] re-emits exactly the names, order
/// and numbers it read. That is the property a whole-record CAS needs, and the reason the
/// shape is closed rather than tolerant: a dropped-on-read field would be silent, and the two
/// CAS shapes this repo already contains punish it differently but both durably — the
/// `inode:` commits precondition on the **re-encoded** prior (`metadata.rs:1794`, `:1919`;
/// ADR-0047), where the re-encode would no longer equal the stored bytes and every later CAS
/// would `Conflict` forever, while the `pending:` commits precondition on the **raw bytes they
/// read** (`metadata.rs:2012`), where the CAS succeeds and the put silently writes the record
/// back without the field. `0016:348` does not say which shape `mpuctl` takes (that is
/// #656–#659's), so the closed shape forecloses both — a loud typed decode error at the one
/// place a human can read it (ADR-0045). Its cost is that a future additive field to this
/// record is a versioned format change, exactly as `0016:390-402` says a format maximum is.
///
/// The other half of that identity is byte-level and lives at the decode entry point:
/// [`decode_admission_record`] re-encodes what it decoded and requires the input bytes back
/// (`require_canonical`), so a foreign spelling of the same value — fields reordered,
/// whitespace inserted — is refused as [`RecordError::NoncanonicalRecordValue`] rather than
/// decoded to a value whose re-encoding no longer matches the store. JSON calls those
/// spellings equal; the whole-record CAS does not, and the gate is what frees #656–#659's
/// writer from ever depending on which precondition shape (`metadata.rs:1794` vs `:2012`) it
/// takes against bytes some other writer spelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "AdmissionRecordWire")]
pub struct AdmissionRecord {
    count: u64,
    max_sessions: u64,
    profile: Budget,
}

impl AdmissionRecord {
    /// How many `mpu:` records exist, in any state (`0016:348`).
    pub const fn count(&self) -> u64 {
        self.count
    }

    /// The governing limit those increments were admitted against.
    pub const fn max_sessions(&self) -> u64 {
        self.max_sessions
    }

    /// The budget tuple that establishes [`Self::max_sessions`].
    pub const fn profile(&self) -> &Budget {
        &self.profile
    }

    /// The ledger the **first** admission on a store writes (`0016:348`, `:2003-2010`): one
    /// session counted, the limit `profile` derives, and `profile` itself, so a fresh store
    /// adopts the first admitting gateway's derivation and every later one is checked against
    /// it.
    ///
    /// One of this record's two creation routes, both [`create::create_session`]'s; the other
    /// is [`Self::admit_one`]. Each holds the identity [`decode_admission_record`] enforces by
    /// construction: `max_sessions` is the profile's own derivation (G8), the profile already
    /// passed G1–G7 (it is a [`Budget`]), and every field is required, so the encoding is the
    /// canonical spelling the decoder requires back.
    pub(crate) const fn bootstrap(profile: Budget) -> Self {
        Self {
            count: 1,
            max_sessions: profile.max_sessions(),
            profile,
        }
    }

    /// This ledger with one more session admitted, or `None` when it is at (or, after a lowered
    /// profile, above) its **stored** `max_sessions`: the bound the Create batch's
    /// `require(mpuctl == prior)` enforces (`0016:657`). The increment cannot overflow, because
    /// `count < max_sessions ≤ SCAN_CAP/2` when it happens. `max_sessions` and `profile` are
    /// carried unchanged, so G8 still holds.
    pub(crate) fn admit_one(&self) -> Option<Self> {
        if self.count >= self.max_sessions {
            return None;
        }
        Some(Self {
            count: self.count + 1,
            ..*self
        })
    }

    /// This ledger with one session released, or `None` when it counts none: the value the
    /// **terminal session delete** puts under `require(mpuctl == prior)`, in the batch that deletes
    /// the session record (`0016:674`, the one place the count goes down). A ledger at zero beside
    /// a session record to delete is damage the caller holds for a human, never a count it wraps.
    /// `max_sessions` and `profile` are carried unchanged, so G8 still holds and the encoding is
    /// the canonical one [`decode_admission_record`] requires back.
    pub fn release_one(&self) -> Option<Self> {
        Some(Self {
            count: self.count.checked_sub(1)?,
            ..*self
        })
    }
}

/// The wire shape of [`AdmissionRecord`], field order and names exactly as `0016:348` states
/// them. Its `profile` is the **unvalidated** [`BudgetWire`], deliberately: the profile's own
/// rules are applied by [`Budget`]'s conversion inside this record's conversion, where the
/// typed [`RecordError`] survives — a nested validating `Deserialize` would have been
/// stringified by serde's `custom` funnel before [`decode_admission_record`] could see it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmissionRecordWire {
    count: u64,
    max_sessions: u64,
    profile: BudgetWire,
}

/// The ledger's own rule, over a profile [`Budget`]'s conversion has already judged — the one
/// place an [`AdmissionRecord`] can come into existence:
///
/// * **G8** `max_sessions == profile.max_sessions()` (`0016:1470`).
impl TryFrom<AdmissionRecordWire> for AdmissionRecord {
    type Error = RecordError;

    fn try_from(wire: AdmissionRecordWire) -> Result<Self, RecordError> {
        let profile = Budget::try_from(wire.profile)?;
        let derived = profile.max_sessions();
        let stored = wire.max_sessions;
        if stored != derived {
            return Err(RecordError::MaxSessionsNotDerived { stored, derived });
        }
        Ok(Self {
            count: wire.count,
            max_sessions: stored,
            profile,
        })
    }
}

/// Decode the `mpuctl` value ([`MPUCTL_KEY`]) with its rejection **attributed**: the rule a
/// stored ledger broke comes back as its own [`RecordError`] variant, not as prose.
///
/// The peer of [`crate::metadata`]'s per-record decoders (`decode_segment_record`,
/// `metadata.rs:2536-2547`), and public for the same reason: the store round trips that read
/// `mpuctl` (#656–#659) need the fault typed, because "this ledger is torn" and "the store is
/// failing" are different operator actions and a stringified error is indistinguishable from a
/// backend outage.
///
/// It reaches the wire struct through the store-wide [`crate::metadata::decode`] and then
/// applies the record's rules directly, rather than decoding into [`AdmissionRecord`] and
/// recovering the type afterwards: serde's `Error::custom` funnel turns a domain error into a
/// `serde_json::Error` on the way out, so a `downcast` after the fact cannot see it. Decoding
/// through [`AdmissionRecord`]'s own `Deserialize` — what [`crate::metadata::decode`] does for
/// any consumer holding the type — applies the **same** rules and differs only in that the
/// failure arrives untyped.
pub fn decode_admission_record(value: &[u8]) -> Result<AdmissionRecord, RecordError> {
    let wire: AdmissionRecordWire =
        metadata::decode(value).map_err(|err| RecordError::MalformedRecordValue {
            namespace: "mpuctl",
            detail: err.to_string(),
        })?;
    require_canonical(AdmissionRecord::try_from(wire)?, value, "mpuctl")
}

#[cfg(test)]
mod admission_release {
    use super::*;

    fn profile() -> Budget {
        let json = "{\"w_ref\":16,\"max_part_chunks\":1,\"max_parts_per_session\":1,\
                    \"max_inflight_parts\":1,\"max_staged_chunks\":1}";
        metadata::decode(json.as_bytes()).expect("a legal profile")
    }

    /// The terminal session delete's decrement (#1013): one session fewer, the limit and the
    /// profile carried unchanged, never below zero, and a value decode takes back byte for byte.
    #[test]
    fn release_one_lowers_the_count_by_one_and_never_below_zero() {
        let one = AdmissionRecord::bootstrap(profile());
        let two = one.admit_one().expect("room for a second session");
        assert_eq!(two.release_one(), Some(one));
        let zero = one.release_one().expect("one session to release");
        assert_eq!(zero.count(), 0);
        assert_eq!(zero.max_sessions(), one.max_sessions());
        assert_eq!(zero.profile(), one.profile());
        assert_eq!(
            zero.release_one(),
            None,
            "a ledger at zero is never wrapped"
        );
        let encoded = metadata::encode(&zero);
        assert_eq!(decode_admission_record(&encoded), Ok(zero));
    }
}
