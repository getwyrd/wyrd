use super::*;

// ===========================================================================
// 7. The slot record — the `slot:<upload-id>:<index>` value (`0016:349`)
// ===========================================================================

/// The wire shape of [`SlotRecord`].
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SlotRecordWire {
    part_number: PartNumber,
    attempt_id: AttemptId,
    reserved_at_millis: u64,
    lease_expiry_millis: u64,
}

/// One **in-flight part slot**, the `slot:<upload-id>:<index>` value (`0016:349`): which part
/// number claimed this index, the attempt id that stamped it (so an ambiguous reserve is
/// settled by re-reading rather than re-reserving a different index), and the reservation's
/// lease window.
///
/// Every field is required and the wire shape is closed, so decode→encode is byte-identical —
/// see [`SessionRecord`]'s "Serialization identity" for why that matters to a whole-record CAS.
///
/// No free constructor, for the reason [`SessionRecord`] has none. The writer-side routes are
/// crate-private, in the shape of `SessionRecord::open`: `SlotRecord::reserve` mints the value
/// a reservation puts, and `SlotRecord::with_lease` the one an intent puts over it. Both refuse
/// exactly what [`decode_slot_record`] refuses (a lease that is not after the reservation
/// stamp), so every slot value staging writes is one decode accepts back unchanged ([`stage`],
/// #932).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "SlotRecordWire")]
pub struct SlotRecord {
    part_number: PartNumber,
    attempt_id: AttemptId,
    reserved_at_millis: u64,
    lease_expiry_millis: u64,
}

impl SlotRecord {
    /// The slot a reservation installs (`0016:349`, `:658`): this attempt's id and part number,
    /// stamped `reserved_at_millis`, leased to `lease_expiry_millis`. Refuses a lease that is not
    /// strictly after the stamp ([`RecordError::SlotLeaseAlreadyLapsed`]), the one rule
    /// [`decode_slot_record`] adds to the wire shape, so the value it returns encodes to bytes
    /// that decode back to it.
    pub(crate) fn reserve(
        part_number: PartNumber,
        attempt_id: AttemptId,
        reserved_at_millis: u64,
        lease_expiry_millis: u64,
    ) -> Result<Self, RecordError> {
        Self::try_from(SlotRecordWire {
            part_number,
            attempt_id,
            reserved_at_millis,
            lease_expiry_millis,
        })
    }

    /// This slot with its lease moved to `lease_expiry_millis` and every other field kept: the
    /// value the intent that rewrites the slot beside a new owned entry puts (`0016:659`), and
    /// the one a renewal puts beside every owned entry it renews (`0016:349`). The reservation
    /// stamp is kept because the reaper reads it as a fixed progress instant
    /// (`0016:1831-1832`). Same refusal as [`Self::reserve`].
    pub(crate) fn with_lease(&self, lease_expiry_millis: u64) -> Result<Self, RecordError> {
        Self::reserve(
            self.part_number,
            self.attempt_id.clone(),
            self.reserved_at_millis,
            lease_expiry_millis,
        )
    }

    /// The part number this slot was reserved for.
    pub const fn part_number(&self) -> PartNumber {
        self.part_number
    }

    /// The attempt id that claimed it.
    pub fn attempt_id(&self) -> &AttemptId {
        &self.attempt_id
    }

    /// When the slot was reserved (logical milliseconds).
    pub const fn reserved_at_millis(&self) -> u64 {
        self.reserved_at_millis
    }

    /// When the reservation's lease expires.
    pub const fn lease_expiry_millis(&self) -> u64 {
        self.lease_expiry_millis
    }
}

/// The slot's own rule — the one place a [`SlotRecord`] can come into existence:
///
/// * **1i (slot half)** `lease_expiry_millis > reserved_at_millis`: a slot born already
///   lapsed is reapable the instant it is written (`0016:349`).
impl TryFrom<SlotRecordWire> for SlotRecord {
    type Error = RecordError;

    fn try_from(wire: SlotRecordWire) -> Result<Self, RecordError> {
        if wire.lease_expiry_millis <= wire.reserved_at_millis {
            return Err(RecordError::SlotLeaseAlreadyLapsed {
                reserved_at_millis: wire.reserved_at_millis,
                lease_expiry_millis: wire.lease_expiry_millis,
            });
        }
        Ok(Self {
            part_number: wire.part_number,
            attempt_id: wire.attempt_id,
            reserved_at_millis: wire.reserved_at_millis,
            lease_expiry_millis: wire.lease_expiry_millis,
        })
    }
}

/// Decode the `slot:` value ([`slot_key`]) with its rejection attributed — the peer of
/// [`decode_admission_record`]/[`decode_session_record`] for this record, and necessary for
/// the same reason.
pub fn decode_slot_record(value: &[u8]) -> Result<SlotRecord, RecordError> {
    let wire: SlotRecordWire =
        metadata::decode(value).map_err(|err| RecordError::MalformedRecordValue {
            namespace: "slot:",
            detail: err.to_string(),
        })?;
    require_canonical(SlotRecord::try_from(wire)?, value, "slot:")
}
