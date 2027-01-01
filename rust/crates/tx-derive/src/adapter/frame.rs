#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use prost::Message as _;
use rtdb_storage_encoding::{coord::{LogCut, LogId, Version}, hash::Digest};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use rtdb_submit::submit::BatchOutcome;
use rtdb_submit::submit::{
    AddResult, Evidence, Head, Refusal, RetainedReceipt, WindowSide, Write,
};
use rtdb_tx_contract::proto;
use crate::family::typed;
use crate::model::{FrameOrder, OrderFields};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame_step;

impl OrderFields {
    /// Removing the exact nine order fields also gives the reusable
    /// immutable middle of a split SubmitFrame.
    pub fn take(frame: &mut proto::SubmitFrame) -> Self {
        Self {
            predecessor_position: frame.predecessor_position.take(),
            predecessor_time: frame.predecessor_time.take(),
            position: frame.position.take(),
            time: frame.time.take(),
            observed: frame.observed.take(),
            effective_observed: frame.effective_observed.take(),
            system_time_hint: frame.system_time_hint.take(),
            system_time_lead: frame.system_time_lead.take(),
            ordering_predecessor_time: frame.ordering_predecessor_time.take(),
        }
    }

    pub fn write_head(&self, frame: &mut proto::SubmitFrame) {
        frame.predecessor_position = self.predecessor_position;
        frame.predecessor_time = self.predecessor_time;
        frame.position = self.position;
        frame.time = self.time;
        frame.observed = self.observed;
    }

    pub fn write_tail(&self, frame: &mut proto::SubmitFrame) {
        frame.effective_observed = self.effective_observed;
        frame.system_time_hint = self.system_time_hint;
        frame.system_time_lead = self.system_time_lead;
        frame.ordering_predecessor_time = self.ordering_predecessor_time;
    }
}

/// A durable Submit payload. The log binds its predecessor and payload to the writer's ordered cut.
#[must_use]
#[derive(Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SubmitFrame {
    log: LogId,
    order: FrameOrder,
    principal: Digest,
    retry_key: rtdb_domain::retry_identity::RetryIdentity,
    fingerprint: Digest,
    publication_manifest: Option<Digest>,
    metadata_digest: Option<Digest>,
    outcome: BatchOutcome,
    reclaimed_bounds: Vec<Write>,
}

impl SubmitFrame {
    #[allow(clippy::too_many_arguments)]
    pub fn ordered(
        predecessor: Head, position: Version, time: Timestamp, observed: Timestamp, principal: Digest,
        retry_key: rtdb_domain::retry_identity::RetryIdentity, fingerprint: Digest,
        reclaimed_bounds: Vec<Write>, outcome: BatchOutcome,
    ) -> Self {
        Self {
            log: predecessor.cut.log,
            order: FrameOrder {
                predecessor_position: predecessor.cut.through, predecessor_time: predecessor.time,
                position, time, observed, assignment: None,
            },
            principal, retry_key, fingerprint, publication_manifest: None, metadata_digest: None,
            reclaimed_bounds, outcome,
        }
    }

    pub fn with_publication_manifest(mut self, manifest: Option<Digest>) -> Self {
        self.publication_manifest = manifest;
        self
    }

    pub fn set_metadata_digest(&mut self, digest: Option<Digest>) {
        self.metadata_digest = digest;
    }

    fn needs_empty_order(&self) -> bool {
        let effectless = match &self.outcome {
            BatchOutcome::Writes { writes, adds, erasures, .. } =>
                frame_step::is_effectless(writes.len(), adds.len(), erasures.len()),
            BatchOutcome::Refused(_) => false,
        };
        frame_step::needs_order(effectless, self.publication_manifest.is_some(), self.metadata_digest.is_some())
    }

    pub fn set_time_assignment(&mut self, assigned: crate::model::AssignedTime) -> Result<()> {
        if self.order.time != assigned.time() { return Err(invalid_frame()); }
        self.order.assignment = Some(assigned.grant());
        Ok(())
    }

    pub fn check_metadata_digest(&self, expected: Option<Digest>) -> Result<()> {
        if self.metadata_digest != expected {
            return Err(invalid_frame());
        }
        Ok(())
    }

    /// Records a publication whose selected branch validated without row effects.
    pub fn validated_publication<Work, Replay, S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
        predecessor: Head, position: Version, time: Timestamp, observed: Timestamp,
        submission: &crate::model::AdapterSubmission<Work, Replay, S>,
    ) -> Result<Self> {
        if !frame_step::may_publish(position.0, predecessor.cut.through.0, submission.publication_settlement.is_some()) {
            return Err(invalid_frame());
        }
        let submit = submission.submit.borrow();
        Ok(Self {
            log: predecessor.cut.log,
            order: FrameOrder {
                predecessor_position: position.previous().ok_or_else(invalid_frame)?, predecessor_time: predecessor.time,
                position, time, observed, assignment: None,
            },
            principal: submission.principal, retry_key: submit.retry_key.clone(),
            publication_manifest: submission.publication_manifest,
            metadata_digest: None,
            reclaimed_bounds: Vec::new(),
            fingerprint: super::fingerprint::ordered_fingerprint(submission, submit).map_err(|_| invalid_frame())?,
            outcome: BatchOutcome::Writes {
                writes: Vec::new(), adds: Vec::new(),
                erasures: Vec::new(), rows_owed: 0,
            },
        })
    }

    /// The outcome as its message states it. A refusal that no frame records is refused.
    fn wire_outcome(&self) -> Result<proto::submit_frame::Outcome> {
        use proto::submit_frame::{Outcome, Writes};
        Ok(match &self.outcome {
            BatchOutcome::Writes { writes, adds, erasures, .. } => Outcome::Writes(Writes {
                writes: writes.iter().map(typed::write).collect(),
                adds: adds.iter().map(typed::add_result).collect(),
                erasures: erasures.iter().map(|id| id.to_vec()).collect(),
            }),
            BatchOutcome::Refused(cause) => wire_refusal(cause)?,
        })
    }

    /// Encode the payload for one ordered Submit record: its `rtdb.tx.SubmitFrame` message.
    pub fn encode(&self) -> Result<Vec<u8>> {
        if let BatchOutcome::Writes { writes, adds, erasures, .. } = &self.outcome
            && self.reclaimed_bounds.is_empty()
        {
            return Ok(self.encode_writes_direct(writes, adds, erasures));
        }
        self.encode_via_prost()
    }

    fn encode_via_prost(&self) -> Result<Vec<u8>> {
        let mut frame = proto::SubmitFrame {
            database_id: Some(self.log.bytes().to_vec()),
            principal: Some(self.principal.to_vec()),
            retry_key: Some(self.retry_key().as_bytes().to_vec()),
            fingerprint: Some(self.fingerprint.to_vec()),
            publication_manifest: self.publication_manifest.map(|digest| digest.to_vec()),
            metadata_digest: self.metadata_digest.map(|digest| digest.to_vec()),
            reclaimed_bounds: self.reclaimed_bounds.iter().map(typed::write).collect(),
            outcome: Some(self.wire_outcome()?),
            ..Default::default()
        };
        let fields = self.order.fields();
        fields.write_head(&mut frame);
        fields.write_tail(&mut frame);
        Ok(frame.encode_to_vec())
    }

    /// Streams `proto::SubmitFrame` (with `Outcome::Writes` and no reclaimed bounds) directly
    /// into a single `Vec<u8>` in prost's exact ascending tag order, avoiding intermediate proto structs.
    fn encode_writes_direct(&self, writes: &[Write], adds: &[AddResult], erasures: &[[u8; 16]]) -> Vec<u8> {
        use crate::family::request::recorded::{
            encode_bytes_field, encode_optional_bytes, encode_optional_varint, write_submessage,
        };
        use rtdb_scalar::varint::zigzag;

        let fields = self.order.fields();
        let capacity = 256usize.saturating_add(writes.len().saturating_mul(160))
            .saturating_add(adds.len().saturating_mul(19)).saturating_add(erasures.len().saturating_mul(18));
        let mut out = Vec::with_capacity(capacity);
        // Ascending prost tag order for SubmitFrame:
        // 1 database_id, 2 predecessor_position, 3 predecessor_time, 4 position, 5 time, 6 observed,
        // 7 principal, 8 retry_key, 9 fingerprint, 10 outcome::Writes, 13 publication_manifest,
        // 20 metadata_digest, 21 effective_observed, 22 system_time_hint, 23 system_time_lead,
        // 24 ordering_predecessor_time.
        encode_bytes_field(1, &self.log.bytes(), &mut out);
        encode_optional_varint(2, fields.predecessor_position, &mut out);
        encode_optional_varint(3, fields.predecessor_time.map(zigzag), &mut out);
        encode_optional_varint(4, fields.position, &mut out);
        encode_optional_varint(5, fields.time.map(zigzag), &mut out);
        encode_optional_varint(6, fields.observed.map(zigzag), &mut out);
        encode_bytes_field(7, &self.principal, &mut out);
        encode_bytes_field(8, self.retry_key().as_bytes(), &mut out);
        encode_bytes_field(9, &self.fingerprint, &mut out);
        write_submessage(10, &mut out, |buf| encode_applied(writes, adds, erasures, buf));
        encode_optional_bytes(13, self.publication_manifest.as_ref().map(<[u8; 32]>::as_slice), &mut out);
        encode_optional_bytes(20, self.metadata_digest.as_ref().map(<[u8; 32]>::as_slice), &mut out);
        encode_optional_varint(21, fields.effective_observed.map(zigzag), &mut out);
        encode_optional_varint(22, fields.system_time_hint.map(zigzag), &mut out);
        encode_optional_varint(23, fields.system_time_lead, &mut out);
        encode_optional_varint(24, fields.ordering_predecessor_time.map(zigzag), &mut out);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut frame = proto::SubmitFrame::decode(bytes).map_err(|_| invalid_frame())?;
        let timed_refusal = is_time_refusal(frame.outcome.as_ref());
        let order = OrderFields::take(&mut frame).open(timed_refusal).ok_or_else(invalid_frame)?;
        let retry_key = rtdb_domain::retry_identity::RetryIdentity::decode_ledger_bytes(&present(frame.retry_key)?)
            .map_err(|_| invalid_frame())?;
        let publication_manifest = frame.publication_manifest.map(|manifest| digest(Some(manifest))).transpose()?;
        let metadata_digest = frame.metadata_digest.map(|binding| digest(Some(binding))).transpose()?;
        let log = LogId::from_bytes(digest(frame.database_id)?);
        let outcome = outcome_of(present(frame.outcome)?)?;
        if !frame_step::companions_stand(metadata_digest.is_some(), is_applied(&outcome)) { return Err(invalid_frame()); }
        let reclaimed_bounds = frame.reclaimed_bounds.into_iter().map(typed::write_of).collect::<Result<Vec<_>>>()?;
        if !frame_step::bounds_stand(reclaimed_bounds.len(), denies_bound(&outcome)) { return Err(invalid_frame()); }
        Self {
            log,
            order,
            principal: digest(frame.principal)?,
            retry_key,
            fingerprint: digest(frame.fingerprint)?,
            publication_manifest,
            metadata_digest,
            outcome,
            reclaimed_bounds,
        }.stating_order()
    }

    /// Refuses a frame that does not say why it is ordered, or says so beside an effect that does.
    fn stating_order(self) -> Result<Self> {
        if self.states_order() { Ok(self) } else { Err(invalid_frame()) }
    }

    /// Whether the frame says why it is ordered exactly where it has no effect that says it.
    fn states_order(&self) -> bool {
        !self.needs_empty_order()
    }
}

fn is_time_refusal(outcome: Option<&proto::submit_frame::Outcome>) -> bool {
    matches!(outcome, Some(proto::submit_frame::Outcome::Refused(_)))
}

fn is_applied(outcome: &BatchOutcome) -> bool { matches!(outcome, BatchOutcome::Writes { .. }) }

/// A refusal as its message states it. Only one of the time or of a bound has a place in the order.
fn wire_refusal(cause: &Refusal) -> Result<proto::submit_frame::Outcome> {
    use proto::submit_frame::Outcome;
    if let Some(refusal) = time_refusal(cause) { return Ok(Outcome::Refused(refusal as i32)); }
    if cause.bound_denial().is_none() { return Err(invalid_frame()); }
    Ok(Outcome::CapacityRefused(crate::family::refusal::adapter_refusal(cause)?))
}

fn time_refusal(cause: &Refusal) -> Option<proto::TimeRefusal> {
    match cause {
        Refusal::OutsideWindow(WindowSide::Early) => Some(proto::TimeRefusal::OutsideEarly),
        Refusal::OutsideWindow(WindowSide::Late) => Some(proto::TimeRefusal::OutsideLate),
        Refusal::ClockExhausted => Some(proto::TimeRefusal::ClockExhausted),
        _ => None,
    }
}

fn denies_bound(outcome: &BatchOutcome) -> bool {
    matches!(outcome, BatchOutcome::Refused(cause) if cause.bound_denial().is_some())
}

/// The outcome that a message states, and why its frame is ordered where it has no effect.
fn outcome_of(wire: proto::submit_frame::Outcome) -> Result<BatchOutcome> {
    use proto::submit_frame::Outcome;
    let refused = match wire {
        Outcome::Writes(applied) => {
            return applied_of(applied);
        }
        Outcome::Refused(refusal) => time_refusal_of(refusal)?,
        Outcome::CapacityRefused(refusal) => capacity_refusal_of(refusal)?,
    };
    Ok(BatchOutcome::Refused(refused))
}

fn time_refusal_of(wire: i32) -> Result<Refusal> {
    match proto::TimeRefusal::try_from(wire).map_err(|_| invalid_frame())? {
        proto::TimeRefusal::OutsideEarly => Ok(Refusal::OutsideWindow(WindowSide::Early)),
        proto::TimeRefusal::OutsideLate => Ok(Refusal::OutsideWindow(WindowSide::Late)),
        proto::TimeRefusal::ClockExhausted => Ok(Refusal::ClockExhausted),
        proto::TimeRefusal::Unspecified => Err(invalid_frame()),
    }
}

fn capacity_refusal_of(wire: proto::AdapterRefusal) -> Result<Refusal> {
    let cause = crate::family::refusal::adapter_refusal_of(wire).map_err(|_| invalid_frame())?;
    if cause.bound_denial().is_some() { Ok(cause) } else { Err(invalid_frame()) }
}

/// Each element of a list by `read`. What cannot be read makes the frame invalid.
fn each<W, T>(wire: Vec<W>, read: impl Fn(W) -> Result<T>) -> Result<Vec<T>> {
    wire.into_iter().map(read).collect::<Result<Vec<_>>>().map_err(|_| invalid_frame())
}

/// The applied batch that a message states, whose lists may stand together.
fn applied_of(applied: proto::submit_frame::Writes) -> Result<BatchOutcome> {
    let writes = each(applied.writes, typed::write_of)?;
    let adds = each(applied.adds, typed::add_result_of)?;
    let erasures = each(applied.erasures, |id| <[u8; 16]>::try_from(id).map_err(|_| invalid_frame()))?;
    let puts = writes.iter().filter(|write| matches!(write, Write::Put { .. })).count();
    if !frame_step::applied_lists(
        puts, adds.len(),
        frame_step::rises(&adds, |add| u128::from(add.mutation_ordinal)),
        frame_step::rises(&erasures, |id| u128::from_be_bytes(*id)),
    ) {
        return Err(invalid_frame());
    }
    Ok(BatchOutcome::Writes { writes, adds, erasures, rows_owed: 0 })
}

impl SubmitFrame {
    pub fn matches_order(&self, order: &crate::model::RecordOrder) -> bool {
        self.log == LogId::of(order.head().basis.database) && order.accepts(self.order)
    }

    pub fn predecessor(&self) -> Head {
        Head {
            cut: LogCut { log: self.log, through: self.order.predecessor_position },
            time: self.order.predecessor_time,
        }
    }

    pub fn head(&self) -> Head {
        Head {
            cut: LogCut { log: self.log, through: self.order.position },
            time: Some(self.order.time),
        }
    }

    pub fn time(&self) -> Timestamp {
        self.order.time
    }

    pub fn observed(&self) -> Timestamp {
        self.order.observed
    }

    pub fn fingerprint(&self) -> &Digest {
        &self.fingerprint
    }

    pub fn publication_manifest(&self) -> Option<Digest> { self.publication_manifest }

    pub fn reclaimed_bounds(&self) -> &[Write] { &self.reclaimed_bounds }

    /// The receipt evidence this frame's record carries, its batch named by `frame_digest`.
    pub fn evidence(&self, frame_digest: Digest) -> Evidence {
        match self.outcome() {
            BatchOutcome::Writes { adds, erasures, .. } => Evidence::Applied {
                batch_digest: frame_digest, adds: adds.clone(),
                erasures: erasures.clone(),
                head: self.head(),
            },
            BatchOutcome::Refused(cause) => Evidence::Refused(cause.clone()),
        }
    }

    pub fn principal(&self) -> &Digest {
        &self.principal
    }

    pub fn retry_key(&self) -> &rtdb_domain::retry_identity::RetryIdentity {
        &self.retry_key
    }

    pub fn outcome(&self) -> &BatchOutcome {
        &self.outcome
    }

    /// Reconstruct the receipt at the original applied cut using the verified outer log record's digest.
    pub fn retained_receipt(
        &self,
        applied_head: Head,
        frame_digest: Digest,
    ) -> Result<RetainedReceipt<rtdb_submit::submit::Recorded>> {
        if applied_head != self.head() {
            return Err(invalid_frame());
        }
        let recorded = self.evidence(frame_digest).recorded(applied_head).ok_or_else(invalid_frame)?;
        Ok(RetainedReceipt::Comparable {
            fingerprint: self.fingerprint,
            recorded,
        })
    }
}

/// A field the frame needs, refusing its absence.
fn present<T>(field: Option<T>) -> Result<T> {
    field.ok_or_else(invalid_frame)
}

fn digest(bytes: Option<Vec<u8>>) -> Result<Digest> {
    <[u8; 32]>::try_from(present(bytes)?).map_err(|_| invalid_frame())
}

fn invalid_frame() -> Anomaly {
    Anomaly::from_code(
        crate::errors::INVALID_SUBMIT_FRAME,
        "Invalid durable Submit frame",
    )
}

/// The Writes message in field order, including a zero effective delta for a recorded add.
fn encode_applied(writes: &[Write], adds: &[AddResult], erasures: &[[u8; 16]], out: &mut Vec<u8>) {
    use crate::family::request::recorded::{encode_bytes_field, encode_length_delimited_msg};
    for write in writes { encode_write_entry(write, out); }
    for add in adds { encode_length_delimited_msg(3, &typed::add_result(add), out); }
    for id in erasures { encode_bytes_field(5, id, out); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(out)@.len() >= old(out)@.len() + 2,
        final(out)@.take(old(out)@.len() as int) == old(out)@,
        final(out)@[old(out)@.len()] == 18u8,
))]
fn encode_write_entry(write: &Write, out: &mut Vec<u8>) {
    use crate::family::request::recorded::{
        encode_byte_set, encode_bytes_field, encode_length_delimited_msg, encode_set_global, encode_table,
        encode_valid_time, encode_varint_field, encode_versions, write_submessage,
    };
    use rtdb_submit::submit::DeleteValidTime;

    match write {
        Write::Drop(table) => write_submessage(2, out, |entry| {
            write_submessage(3, entry, |named| encode_table(table, named));
        }),
        Write::Put { table, row } => write_submessage(2, out, |entry| write_submessage(4, entry, |put| {
            write_submessage(1, put, |named| encode_table(table, named));
            write_submessage(2, put, |buf| encode_typed_row(row, buf));
        })),
        Write::Delete { table, key, valid, units } => write_submessage(2, out, |entry| write_submessage(5, entry, |buf| {
            write_submessage(1, buf, |named| encode_table(table, named));
            encode_bytes_field(2, key, buf);
            // Prost places the entire valid oneof at its first tag (4), before units (5).
            match valid {
                DeleteValidTime::Interval(span) => write_submessage(4, buf, |nested| encode_valid_time(*span, nested)),
                DeleteValidTime::All => encode_bytes_field(6, &[], buf),
                DeleteValidTime::FromCommit => encode_bytes_field(7, &[], buf),
            }
            encode_byte_set(5, units, buf);
            encode_varint_field(8, units.len() as u64, buf);
        })),
        Write::Erase { table, key, units, versions, ends_visible, expiries } => write_submessage(2, out, |entry| {
            write_submessage(6, entry, |buf| {
                write_submessage(1, buf, |named| encode_table(table, named));
                encode_bytes_field(2, key, buf);
                encode_byte_set(4, units, buf);
                encode_versions(5, versions, buf);
                encode_varint_field(6, u64::from(*ends_visible), buf);
                encode_packed_expiries(7, expiries, buf);
                encode_varint_field(8, units.len() as u64, buf);
                encode_varint_field(9, versions.len() as u64, buf);
                encode_varint_field(10, expiries.len() as u64, buf);
            });
        }),
        Write::EndExpiries { table, key, expiries } => write_submessage(2, out, |entry| write_submessage(7, entry, |buf| {
            write_submessage(1, buf, |named| encode_table(table, named));
            encode_bytes_field(2, key, buf);
            encode_packed_expiries(3, expiries, buf);
        })),
        Write::SetGlobal { key, value_digest } => write_submessage(2, out, |entry| {
            encode_set_global(9, key, value_digest, entry);
        }),
        Write::InstantSeries(_) | Write::Define { .. } | Write::FoldExpired { .. } => {
            encode_length_delimited_msg(2, &typed::write(write), out);
        }
    }
}

fn encode_packed_expiries(tag: u32, expiries: &std::collections::BTreeSet<i64>, out: &mut Vec<u8>) {
    if expiries.is_empty() { return; }
    crate::family::request::recorded::write_submessage(tag, out, |buf| {
        for &time in expiries { prost::encoding::encode_varint(rtdb_scalar::varint::zigzag(time), buf); }
    });
}

/// Ascending prost tag order for `TypedRow`: 3 units, 4 valid, 5 expires, 6 columns, 7 units_count, 8 primary_key.
fn encode_typed_row(row: &rtdb_schema::model::Row, out: &mut Vec<u8>) {
    use crate::family::request::recorded::{
        encode_byte_set, encode_optional_varint, encode_row_key, encode_typed_field, encode_valid_time,
        encode_varint_field, write_submessage,
    };
    encode_byte_set(3, &row.units, out);
    write_submessage(4, out, |buf| encode_valid_time(row.valid, buf));
    encode_optional_varint(5, row.expires.map(rtdb_scalar::varint::zigzag), out);
    for (name, value) in &row.columns { encode_typed_field(6, name, value, out); }
    encode_varint_field(7, row.units.len() as u64, out);
    encode_row_key(8, &row.key, out);
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_submit::submit::{AddResult, Lineage};
    use rtdb_schema::model::{TableDef, TableName};

    fn counter_put(id: u8) -> Write {
        use rtdb_schema::model::{PrimaryKey, Row, ValidTime, Value};
        Write::Put {
            table: TableName::new("app", "notes").unwrap(),
            row: Row {
                key: PrimaryKey { prefix: b"home".to_vec(), suffix: vec![id] },
                units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
                columns: [("balance".to_owned(), Value::Int64(8))].into(),
            },
        }
    }

    fn valid() -> proto::SubmitFrame {
        proto::SubmitFrame {
            database_id: Some(vec![1; 32]),
            predecessor_position: Some(5),
            predecessor_time: Some(100),
            position: Some(6),
            time: Some(101),
            observed: Some(100),
            principal: Some(vec![2; 32]),
            retry_key: Some(rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap().into_bytes()),
            fingerprint: Some(vec![4; 32]),
            publication_manifest: None,
            metadata_digest: None,
            effective_observed: None,
            system_time_hint: None,
            system_time_lead: None,
            ordering_predecessor_time: None,
            reclaimed_bounds: Vec::new(),
            outcome: Some(proto::submit_frame::Outcome::Refused(proto::TimeRefusal::ClockExhausted as i32)),
        }
    }

    fn applied(writes: Vec<Write>, adds: Vec<AddResult>) -> proto::SubmitFrame {
        proto::SubmitFrame {
            outcome: Some(proto::submit_frame::Outcome::Writes(proto::submit_frame::Writes {
                writes: writes.iter().map(typed::write).collect(),
                adds: adds.iter().map(typed::add_result).collect(),

                erasures: Vec::new(),
            })),
            ..valid()
        }
    }

    #[test]
    fn a_validated_publication_can_record_an_effect_free_applied_receipt() {
        let frame = proto::SubmitFrame {
            publication_manifest: Some(vec![7; 32]),
            ..applied(Vec::new(), Vec::new())
        };
        let opened = SubmitFrame::decode(&frame.encode_to_vec()).unwrap();
        assert_eq!(opened.publication_manifest(), Some([7; 32]));
        assert!(matches!(opened.evidence([8; 32]), Evidence::Applied { adds, .. } if adds.is_empty()));
        assert!(SubmitFrame::decode(&applied(Vec::new(), Vec::new()).encode_to_vec()).is_err());
    }

    #[test]
    fn a_metadata_only_submit_binds_its_companion_edit() {
        let frame = proto::SubmitFrame {
            metadata_digest: Some(vec![7; 32]),
            ..applied(Vec::new(), Vec::new())
        };
        let opened = SubmitFrame::decode(&frame.encode_to_vec()).unwrap();
        opened.check_metadata_digest(Some([7; 32])).unwrap();
        assert!(opened.check_metadata_digest(Some([8; 32])).is_err());
        assert!(opened.check_metadata_digest(None).is_err());
    }

    #[test]
    fn retired_escrow_refusal_tag_cannot_supply_a_submit_outcome() {
        let wire = proto::SubmitFrame { outcome: None, ..valid() };
        let mut bytes = wire.encode_to_vec();
        bytes.extend([0x9a, 0x01, 0x00]);
        assert!(SubmitFrame::decode(&bytes).is_err());
    }

    #[test]
    fn submit_frame_checks_order_time_and_rejects_an_empty_applied_outcome() {
        let invalid = [
            proto::SubmitFrame { position: Some(7), ..valid() },
            proto::SubmitFrame { time: Some(i64::MAX), ..valid() },
            proto::SubmitFrame { time: Some(99), ..valid() },
            proto::SubmitFrame { time: Some(102), ..valid() },
            proto::SubmitFrame { retry_key: Some(vec![3; 15]), ..valid() },
            proto::SubmitFrame { retry_key: Some(vec![3; 16]), ..valid() },
            proto::SubmitFrame { retry_key: Some(vec![0x80; 23]), ..valid() },
            proto::SubmitFrame { database_id: Some(vec![1; 31]), ..valid() },
            proto::SubmitFrame { fingerprint: None, ..valid() },
            proto::SubmitFrame { outcome: None, ..valid() },
            proto::SubmitFrame { outcome: Some(proto::submit_frame::Outcome::Refused(proto::TimeRefusal::Unspecified as i32)), ..valid() },
            applied(Vec::new(), Vec::new()),
        ];
        assert!(SubmitFrame::decode(&valid().encode_to_vec()).is_ok());
        assert!(SubmitFrame::decode(&proto::SubmitFrame { predecessor_time: None, time: Some(100), ..valid() }.encode_to_vec()).is_ok(),
            "the first committed timestamp can follow an untimed predecessor");
        assert!(SubmitFrame::decode(&proto::SubmitFrame { time: Some(100), ..valid() }.encode_to_vec()).is_err());
        assert!(SubmitFrame::decode(&proto::SubmitFrame { time: Some(100), ..applied(vec![counter_put(1)], vec![AddResult { mutation_ordinal: 0, effective_delta: 0 }]) }.encode_to_vec()).is_ok(), "V11: an applied frame may tie too");
        assert_eq!(SubmitFrame::decode(&[0xff, 7]).unwrap_err().code.name, "rtdb.adapter/invalid-submit-frame", "bytes that are no frame");
        for frame in invalid {
            assert_eq!(SubmitFrame::decode(&frame.encode_to_vec()).unwrap_err().code.name, "rtdb.adapter/invalid-submit-frame");
        }
    }

    #[test]
    fn each_add_needs_a_put_even_at_zero_and_ordinals_must_rise() {
        let zero = AddResult { mutation_ordinal: 0, effective_delta: 0 };
        let later = AddResult { mutation_ordinal: 3, effective_delta: 1 };
        let puts = vec![counter_put(1), counter_put(2)];
        let valid = applied(puts.clone(), vec![zero, later]);
        assert!(SubmitFrame::decode(&valid.encode_to_vec()).is_ok());
        for frame in [
            applied(Vec::new(), vec![zero]),
            applied(vec![counter_put(1)], vec![zero, later]),
            applied(puts.clone(), vec![zero, zero]),
            applied(puts, vec![later, zero]),
        ] {
            assert_eq!(SubmitFrame::decode(&frame.encode_to_vec()).unwrap_err().code.name, "rtdb.adapter/invalid-submit-frame");
        }
    }

    #[test]
    fn erasures_rise_in_wire_byte_order() {
        let decode = |ids: [u128; 2]| {
            let mut frame = applied(Vec::new(), Vec::new());
            let Some(proto::submit_frame::Outcome::Writes(body)) = &mut frame.outcome else { unreachable!() };
            body.erasures = ids.into_iter().map(|id| id.to_be_bytes().to_vec()).collect();
            SubmitFrame::decode(&frame.encode_to_vec())
        };
        assert!(decode([255, 256]).is_ok());
        assert!(decode([256, 255]).is_err());
        assert!(decode([255, 255]).is_err());
    }

    #[test]
    fn a_submit_reproduces_its_floored_and_hinted_time_assignments() {
        for (hint, time, outcome) in [(None, 200, valid().outcome), (Some(400), 220, applied(vec![counter_put(1)], vec![AddResult { mutation_ordinal: 0, effective_delta: 0 }]).outcome)] {
            let wire = proto::SubmitFrame {
                time: Some(time), effective_observed: Some(200), system_time_hint: hint,
                system_time_lead: hint.map(|_| 20), ordering_predecessor_time: Some(150), outcome, ..valid()
            };
            let encoded = wire.encode_to_vec();
            let decoded = SubmitFrame::decode(&encoded).unwrap();
            assert_eq!(decoded.encode().unwrap(), encoded);
            let wrong = proto::SubmitFrame { time: Some(time + 1), ..wire };
            assert!(SubmitFrame::decode(&wrong.encode_to_vec()).is_err());
        }
    }

    #[test]
    fn a_checked_receipt_allows_controls_and_preserves_local_predecessor_time() {
        use crate::model::RecordOrder;
        use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut};

        let db = [7; 16];
        let wire = proto::SubmitFrame {
            database_id: Some(LogId::of(DatabaseId(db)).bytes().to_vec()), ..valid()
        };
        let frame = SubmitFrame::decode(&wire.encode_to_vec()).unwrap();
        let cut = |db, version, time| TimedCut { basis: Cut::new(db, version), system_time: Timestamp(time) };
        let receipt = cut(db, 6, 101);
        let checked = |head, position, committed, replayed| {
            RecordOrder::check(head, position, committed, replayed, Timestamp(101), Timestamp(101))
        };
        let earlier = cut(db, 3, 100);
        let local = checked(earlier, 6, receipt, false).unwrap();
        assert!(frame.matches_order(&local));
        for time in [99, 101] {
            let other = checked(cut(db, 3, time), 6, receipt, false).unwrap();
            assert!(!frame.matches_order(&other), "the frame names another predecessor time");
        }
        assert!(checked(cut(db, 3, 102), 6, receipt, false).is_none());
        assert!(checked(cut([8; 16], 3, 100), 6, receipt, false).is_none());
        assert!(checked(earlier, 5, receipt, false).is_none());
        assert!(checked(earlier, 6, receipt, true).is_none());
        let later = checked(earlier, 7, cut(db, 7, 101), false).unwrap();
        assert!(!frame.matches_order(&later));
    }

    #[test]
    fn an_order_rejects_stray_clock_fields_stale_assignments_and_wrapped_positions() {
        for wire in [
            proto::SubmitFrame { ordering_predecessor_time: Some(100), ..valid() },
            proto::SubmitFrame { system_time_hint: Some(101), ..valid() },
            proto::SubmitFrame { system_time_lead: Some(0), ..valid() },
            proto::SubmitFrame { predecessor_position: Some(u64::MAX), position: Some(u64::MAX), ..valid() },
            proto::SubmitFrame { predecessor_position: Some(u64::MAX), position: Some(0), ..valid() },
            proto::SubmitFrame { effective_observed: Some(101), ordering_predecessor_time: Some(99), ..valid() },
            proto::SubmitFrame { effective_observed: Some(101), ordering_predecessor_time: None, ..valid() },
        ] {
            assert!(SubmitFrame::decode(&wire.encode_to_vec()).is_err());
        }
        let wire = proto::SubmitFrame {
            effective_observed: Some(i64::MIN), ordering_predecessor_time: Some(100),
            system_time_lead: Some(u64::MAX), ..valid()
        };
        let encoded = wire.encode_to_vec();
        let decoded = SubmitFrame::decode(&encoded).unwrap();
        assert_eq!(decoded.encode().unwrap(), encoded);
        assert_eq!(decoded.predecessor().time, Some(Timestamp(100)));
        assert_eq!(decoded.head().time, Some(Timestamp(101)));
    }

    #[test]
    fn a_frame_s_writes_and_results_round_trip_and_its_bytes_are_the_batch_digest_s() {
        let notes = TableName::new("app", "notes").unwrap();
        let def = TableDef { table: notes.clone(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: true, primary_key: vec!["_id".into()], partition_by: None };
        let writes = vec![
            Write::Define { def, lineage: Lineage::Evolves { added: [("n".to_owned(), 4)].into(), adds: ["m".to_owned()].into(), staged: Vec::new(), bounds: [("by_label".to_owned(), 3)].into() }, visibility: None, uncovered_fields: Default::default() },
            Write::Delete { table: notes.clone(), key: b"k".to_vec(), valid: rtdb_submit::submit::DeleteValidTime::FromCommit, units: Default::default() },
            counter_put(1),
            Write::Drop(notes),
        ];
        let bytes = applied(writes.clone(), vec![AddResult { mutation_ordinal: 1, effective_delta: 0 }]).encode_to_vec();
        let frame = SubmitFrame::decode(&bytes).unwrap();
        let BatchOutcome::Writes { writes: decoded, .. } = frame.outcome() else { panic!("applied writes") };
        assert_eq!(decoded, &writes);
        assert_eq!(frame.encode().unwrap(), bytes, "a frame has one encoding");
        let Evidence::Applied { batch_digest, .. } = frame.evidence(rtdb_submit::submit::batch_digest(&bytes)) else { panic!("applied") };
        assert_eq!(batch_digest, rtdb_submit::submit::batch_digest(&bytes));
    }

    #[test]
    fn a_submit_with_only_the_retired_staged_outcome_refuses() {
        let mut frame = valid();
        frame.outcome = None;
        let mut bytes = frame.encode_to_vec();
        // Field 12 (Staged), containing field 2 (mutation) with value zero.
        bytes.extend_from_slice(&[0x62, 2, 0x10, 0]);
        assert_eq!(SubmitFrame::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/invalid-submit-frame");
    }

    #[test]
    fn a_stage_frame_round_trips_with_an_applied_receipt() {
        use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, StagedIndex, Value};
        let notes = TableName::new("app", "notes").unwrap();
        let def = TableDef { table: notes, columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None };
        let staged = vec![StagedIndex {
            index: IndexDef { name: "by_n".to_owned(), kind: IndexKind::Ordered { columns: vec!["n".to_owned()] } },
            added_columns: vec![ColumnDef { name: "n".to_owned(), ty: ColumnType::Int64, nullable: false, backfill: Some(Value::Int64(8)) }],
            target_expires: false,
            definition_digest: [1; 32],
            ordinal: 0, declared_position: 3, declared_at_micros: 300,
            seed: Some(7),
        }];
        let writes = vec![Write::Define { def, lineage: Lineage::Evolves { added: Default::default(), adds: Default::default(), staged, bounds: Default::default() }, visibility: None, uncovered_fields: Default::default() }];
        let bytes = applied(writes.clone(), Vec::new()).encode_to_vec();
        let frame = SubmitFrame::decode(&bytes).unwrap();
        assert!(matches!(frame.outcome(), BatchOutcome::Writes { writes: decoded, .. } if decoded == &writes));
        assert_eq!(frame.encode().unwrap(), bytes);
        assert!(matches!(frame.evidence(rtdb_submit::submit::batch_digest(&bytes)), Evidence::Applied { .. }));
    }

    #[test]
    fn direct_removals_keep_valid_fields_before_units_and_pack_expiries() {
        use rtdb_schema::model::ValidTime;
        use rtdb_submit::submit::{DeleteValidTime, VersionAt};
        use std::collections::BTreeSet;

        let table = TableName::new("app", "orders").unwrap();
        let mut writes = Vec::new();
        let units = BTreeSet::from([vec![9; 128], vec![2], vec![2, 0]]);
        for valid in [
            DeleteValidTime::FromCommit, DeleteValidTime::All,
            DeleteValidTime::Interval(ValidTime { from: -5, to: Some(0) }),
            DeleteValidTime::Interval(ValidTime { from: 0, to: None }),
        ] {
            writes.push(Write::Delete { table: table.clone(), key: vec![0, 1, 7], valid, units: units.clone() });
        }
        let expiries: BTreeSet<i64> = (-100..100).chain([i64::MIN, i64::MAX]).collect();
        writes.push(Write::EndExpiries { table: table.clone(), key: vec![0, 1, 8], expiries: expiries.clone() });
        writes.push(Write::Erase {
            table: table.clone(), key: vec![0, 1, 9], units, ends_visible: true, expiries,
            versions: vec![
                VersionAt { system_from: Timestamp(-7), version: 3, ordinal: 8 },
                VersionAt { system_from: Timestamp(0), version: u64::MAX, ordinal: 0 },
            ],
        });
        writes.push(Write::Erase {
            table: table.clone(), key: vec![0, 1, 10], units: BTreeSet::new(), ends_visible: false,
            expiries: BTreeSet::new(), versions: Vec::new(),
        });
        writes.push(Write::Drop(table));
        let expected = applied(writes, vec![]).encode_to_vec();
        let frame = SubmitFrame::decode(&expected).unwrap();
        assert_eq!(frame.encode().unwrap(), expected);
    }

    #[test]
    fn direct_submit_frame_encode_matches_prost_byte_for_byte() {
        use rtdb_schema::model::{F32, F64, PrimaryKey, Row, ValidTime, Value};
        use std::collections::{BTreeMap, BTreeSet};

        let table = TableName::new("app", "orders").unwrap();
        let row1 = Row {
            key: PrimaryKey { prefix: b"tenant\0a".to_vec(), suffix: b"ord\0\xff".to_vec() },
            units: BTreeSet::from([b"u1".to_vec(), b"u2".to_vec()]),
            valid: ValidTime { from: 100, to: Some(250) },
            expires: Some(500),
            columns: BTreeMap::from([
                ("active".into(), Value::Bool(true)),
                ("amount".into(), Value::Int64(-42)),
                ("note".into(), Value::Utf8("hello".into())),
                ("ratio".into(), Value::Float64(F64(1.5))),
                ("raw".into(), Value::Binary(vec![1, 2, 3])),
                ("ts".into(), Value::Timestamp(999)),
                ("empty".into(), Value::Null),
                ("nested".into(), Value::List(vec![Value::Struct(BTreeMap::from([
                    ("balance".into(), Value::Decimal { scale: 3, unscaled: -7 }),
                    ("point".into(), Value::Point { lon: F64(-0.0), lat: F64(0.0) }),
                    ("vector".into(), Value::Vector(vec![F32(2.0), F32(-0.0)])),
                ]))])),
            ]),
        };
        let row2 = Row {
            key: PrimaryKey { prefix: b"home".to_vec(), suffix: b"ord-2".to_vec() },
            units: BTreeSet::new(),
            valid: ValidTime { from: -5, to: None },
            expires: None,
            columns: BTreeMap::from([("id".into(), Value::Id(vec![9, 8]))]),
        };
        let writes = vec![
            Write::Put { table: table.clone(), row: row1 },
            Write::Put { table, row: row2 },
            Write::SetGlobal { key: b"g".to_vec(), value_digest: [7u8; 32] },
        ];
        let mut wire = applied(writes, Vec::new());
        wire.metadata_digest = Some(vec![4; 32]);
        wire.publication_manifest = Some(vec![5; 32]);
        wire.effective_observed = Some(i64::MIN);
        wire.system_time_lead = Some(u64::MAX);
        wire.ordering_predecessor_time = Some(100);
        let expected = wire.encode_to_vec();
        let frame = SubmitFrame::decode(&expected).unwrap();
        assert_eq!(frame.encode().unwrap(), frame.encode_via_prost().unwrap());
        assert_eq!(frame.encode().unwrap(), expected);

        let Some(proto::submit_frame::Outcome::Writes(body)) = wire.outcome.as_mut() else { unreachable!() };
        body.adds = [
            AddResult { mutation_ordinal: 0, effective_delta: 0 },
            AddResult { mutation_ordinal: u32::MAX, effective_delta: i64::MIN },
        ].iter().map(typed::add_result).collect();
        body.erasures = vec![vec![0; 16], vec![1; 16]];
        let expected = wire.encode_to_vec();
        let frame = SubmitFrame::decode(&expected).unwrap();
        assert_eq!(frame.encode().unwrap(), expected);
    }

}
