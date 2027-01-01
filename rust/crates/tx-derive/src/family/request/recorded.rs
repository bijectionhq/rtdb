//! What the log keeps of a request.
//!
//! A record keeps the arm its answer applied and a commitment to every other part. A frame that commits after a member has
//! resolved an erase therefore carries no content its decision did not judge against the closed units: a refused submission
//! never reached that judgment, and an arm that was not selected never does. [`RecordedRequest`] is formed from a request
//! and its answer alone, and its message has no field for a part that was withheld, so no record holds one.
//!
//! A capacity refusal is the one refusal that keeps an arm, which a follower checks the named bound against. The judge
//! reads the closed units of an arm, before it settles the bounds the arm spends from, at the
//! same position.

use prost::Message as _;
use rtdb_bounds::owner_counter::CounterActor;
use rtdb_scalar::varint::zigzag;
use rtdb_submit::submit::BatchOutcome;
use rtdb_submit::submit::{Commitments, Mutation, Part, PartBlinding, SWEEP_PRINCIPAL, Submit};
use {rtdb_storage_encoding::{hash::Digest, id::Place}, rtdb_value::error::Result, rtdb_domain::retry_identity::RetryIdentity};
use sha2::{Digest as _, Sha256};

use super::kept_arm::{self, Answered, SubmissionKind};
use super::{
    CanonicalRequest, bind_place, split_anchor,
};
use crate::errors::invalid_record;
use rtdb_tx_contract::proto;
use crate::family::{array, required, typed};
use rtdb_submit::submit::DatabaseIncarnation;
use crate::model::GuardedWrite;

pub use super::canonical::RecordedRequest;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recorded_step;
use recorded_step::{self as step, precomputed_fields};

const NATIVE_COMMITMENT: &[u8] = b"rtdb.tx/native-request/v1\0";

pub fn commitments(submit: &Submit) -> Commitments {
    commitments_and_arm(submit).0
}

/// Computes `submit`'s per-part commitments and the canonical `proto::RequestArm` bytes for
/// `submit.ops` in a single pass, avoiding both intermediate `proto::Mutation` structs on the
/// hot path and a second encoding pass when constructing [`RecordedRequest`].
pub fn commitments_and_arm(submit: &Submit) -> (Commitments, Vec<u8>) {
    let blinding = |part| submit.blinding.map(|blinding| blinding.of_part(part));
    let mut scratch = Vec::new();
    let premises = (!submit.guards.is_empty()).then(|| {
        let mut hasher = Part::Premises.commit(
            b"rtdb.data.v2/submit/",
            &submit.retry_key,
            blinding(Part::Premises).as_ref(),
        );
        for guard in &submit.guards {
            scratch.clear();
            encode_guard_entry(guard, &mut scratch);
            hasher.update(&scratch);
        }
        hasher.finalize().into()
    });
    let mut arm_bytes = Vec::with_capacity(submit.ops.len().saturating_mul(128));
    for op in &submit.ops {
        encode_mutation_entry(op, &mut arm_bytes);
    }
    let primary = Part::Primary
        .commit(
            b"rtdb.data.v2/submit/",
            &submit.retry_key,
            blinding(Part::Primary).as_ref(),
        )
        .chain_update(&arm_bytes)
        .finalize()
        .into();
    (Commitments { premises, primary }, arm_bytes)
}

fn encode_instant(instant: rtdb_submit::submit::Instant, out: &mut Vec<u8>) {
    match instant {
        rtdb_submit::submit::Instant::At(at) => encode_varint_field(1, zigzag(at), out),
        rtdb_submit::submit::Instant::CommitTime { plus_micros } => {
            encode_varint_field(2, zigzag(plus_micros), out);
        }
    }
}

fn try_encode_put_mutation(table: &rtdb_schema::model::TableName, row: &rtdb_submit::submit::PutRow, out: &mut Vec<u8>) -> bool {
    let saved = out.len();
    let mut ok = true;
    // RequestArm.ops = tag 1 -> Mutation.put = tag 3 -> Put { table = 1, row = 2 }
    write_submessage(1, out, |mut_buf| {
        write_submessage(3, mut_buf, |put_buf| {
            write_submessage(1, put_buf, |tbl_buf| {
                encode_bytes_field(1, table.schema.as_bytes(), tbl_buf);
                encode_bytes_field(2, table.name.as_bytes(), tbl_buf);
            });
            write_submessage(2, put_buf, |row_buf| {
                // Ascending prost tag order for PutRow:
                // scope_keys(3), valid_from(4), valid_to(5), expires(6), columns(7), primary_key(8).
                for unit in &row.units {
                    encode_bytes_field(3, unit, row_buf);
                }
                if let Some(valid_from) = row.valid_from {
                    write_submessage(4, row_buf, |buf| encode_instant(valid_from, buf));
                }
                if let Some(valid_to) = row.valid_to {
                    write_submessage(5, row_buf, |buf| encode_instant(valid_to, buf));
                }
                if let Some(expires) = row.expires {
                    write_submessage(6, row_buf, |buf| encode_instant(expires, buf));
                }
                for (name, term) in &row.columns {
                    write_submessage(7, row_buf, |col_buf| {
                        encode_bytes_field(1, name.as_bytes(), col_buf);
                        write_submessage(2, col_buf, |term_buf| match term {
                            rtdb_submit::submit::Term::Value(val) => {
                                let val_start = term_buf.len();
                                write_submessage(1, term_buf, |val_buf| {
                                    if !encode_scalar_value(val, val_buf) {
                                        ok = false;
                                    }
                                });
                                if !ok {
                                    term_buf.truncate(val_start);
                                }
                            }
                            rtdb_submit::submit::Term::CommitTime { plus_micros } => {
                                encode_varint_field(2, zigzag(*plus_micros), term_buf);
                            }
                            rtdb_submit::submit::Term::CommitPosition => {
                                encode_bytes_field(3, &[], term_buf);
                            }
                        });
                    });
                    if !ok {
                        break;
                    }
                }
                if ok {
                    rtdb_storage_encoding::row_key::with_row_key(&row.key.prefix, &row.key.suffix, |pk| {
                        encode_bytes_field(8, pk, row_buf);
                    });
                }
            });
        });
    });
    if !ok {
        out.truncate(saved);
    }
    ok
}

fn encode_mutation_entry(op: &Mutation, out: &mut Vec<u8>) {
    if let Mutation::Put { table, row } = op && try_encode_put_mutation(table, row, out) {
        return;
    }
    let msg = typed::mutation(op);
    encode_length_delimited_msg(1, &msg, out);
}

fn encode_history_window(window: rtdb_submit::submit::HistoryWindow, out: &mut Vec<u8>) {
    let msg = typed::history_window(window);
    let _ = msg.encode_raw(out);
}

/// The commitment to one arm, from a request or from the record that keeps the arm.
pub(crate) fn arm_commitment(key: &RetryIdentity, blinding: Option<&PartBlinding>, arm: &proto::RequestArm) -> Digest {
    commitment(Part::Primary, key, blinding, arm)
}

fn commit_primary_ops(key: &RetryIdentity, blinding: Option<&PartBlinding>, ops: &[Mutation]) -> Digest {
    let mut hasher = Part::Primary.commit(b"rtdb.data.v2/submit/", key, blinding);
    let mut scratch = Vec::with_capacity(256);
    for op in ops {
        scratch.clear();
        encode_mutation_entry(op, &mut scratch);
        hasher.update(&scratch);
    }
    hasher.finalize().into()
}

fn commitment(part: Part, key: &RetryIdentity, blinding: Option<&PartBlinding>, content: &impl prost::Message) -> Digest {
    let mut buf = Vec::with_capacity(content.encoded_len());
    let _ = content.encode(&mut buf);
    part.commit(b"rtdb.data.v2/submit/", key, blinding).chain_update(&buf).finalize().into()
}

pub(crate) fn encode_length_delimited_msg(tag: u32, msg: &impl prost::Message, out: &mut Vec<u8>) {
    prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, out);
    prost::encoding::encode_varint(msg.encoded_len() as u64, out);
    let _ = msg.encode_raw(out);
}

pub(crate) fn write_submessage(tag: u32, out: &mut Vec<u8>, write: impl FnOnce(&mut Vec<u8>)) {
    let start = out.len();
    write(out);
    let len = out.len() - start;
    // Reserve header bytes at `start` without allocating a second buffer.
    let mut hdr = [0u8; 16];
    let mut hdr_slice: &mut [u8] = &mut hdr;
    let hdr_start_len = hdr_slice.len();
    prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, &mut hdr_slice);
    prost::encoding::encode_varint(len as u64, &mut hdr_slice);
    let hdr_len = hdr_start_len - hdr_slice.len();
    out.resize(out.len() + hdr_len, 0);
    out.copy_within(start..start + len, start + hdr_len);
    if let Some(slot) = out.get_mut(start..start + hdr_len)
        && let Some(src) = hdr.get(..hdr_len)
    {
        slot.copy_from_slice(src);
    }
}

pub(crate) fn encode_bytes_field(tag: u32, bytes: &[u8], out: &mut Vec<u8>) {
    prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, out);
    prost::encoding::encode_varint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}

pub(crate) fn encode_varint_field(tag: u32, value: u64, out: &mut Vec<u8>) {
    prost::encoding::encode_key(tag, prost::encoding::WireType::Varint, out);
    prost::encoding::encode_varint(value, out);
}

/// The proto tag and the bytes of a scalar that is written as its bytes.
fn scalar_bytes(val: &rtdb_schema::model::Value) -> Option<(u32, &[u8])> {
    use rtdb_schema::model::Value as TV;
    match val {
        TV::Null => Some((1, &[])),
        TV::Utf8(s) => Some((5, s.as_bytes())),
        TV::Binary(b) => Some((6, b)),
        TV::Id(b) => Some((8, b)),
        TV::Geometry(b) => Some((14, b)),
        _ => None,
    }
}

pub(crate) fn encode_scalar_value(val: &rtdb_schema::model::Value, out: &mut Vec<u8>) -> bool {
    use rtdb_schema::model::Value as TV;
    if let Some((tag, bytes)) = scalar_bytes(val) {
        encode_bytes_field(tag, bytes, out);
        return true;
    }
    match val {
        TV::Bool(v) => encode_varint_field(2, u64::from(*v), out),
        TV::Int64(v) => encode_varint_field(3, zigzag(*v), out),
        TV::Float64(v) => {
            prost::encoding::encode_key(4, prost::encoding::WireType::SixtyFourBit, out);
            out.extend_from_slice(&v.0.to_bits().to_le_bytes());
        }
        TV::Timestamp(v) => encode_varint_field(7, zigzag(*v), out),
        _ => return false,
    }
    true
}

fn encode_column(col: &rtdb_read::filter::Column, out: &mut Vec<u8>) {
    use prost::encoding::{self, WireType};
    use rtdb_read::filter::Column;
    match col {
        Column::Id => { encoding::encode_key(1, WireType::LengthDelimited, out); encoding::encode_varint(0, out); }
        Column::Units => { encoding::encode_key(2, WireType::LengthDelimited, out); encoding::encode_varint(0, out); }
        Column::ValidFrom => { encoding::encode_key(3, WireType::LengthDelimited, out); encoding::encode_varint(0, out); }
        Column::ValidTo => { encoding::encode_key(4, WireType::LengthDelimited, out); encoding::encode_varint(0, out); }
        Column::Expires => { encoding::encode_key(5, WireType::LengthDelimited, out); encoding::encode_varint(0, out); }
        Column::Field(name) => {
            encoding::encode_key(6, WireType::LengthDelimited, out);
            encoding::encode_varint(name.len() as u64, out);
            out.extend_from_slice(name.as_bytes());
        }
    }
}

fn encode_valid_select(valid: rtdb_read::filter::ValidSelect, out: &mut Vec<u8>) {
    use prost::encoding::{self, WireType};
    use rtdb_read::filter::ValidSelect;
    match valid {
        ValidSelect::All => {
            encoding::encode_key(1, WireType::LengthDelimited, out);
            encoding::encode_varint(0, out);
        }
        ValidSelect::At(t) => {
            encoding::encode_key(2, WireType::Varint, out);
            encoding::encode_varint(zigzag(t), out);
        }
        ValidSelect::Overlaps(vt) => {
            write_submessage(3, out, |buf| {
                encoding::encode_key(1, WireType::Varint, buf);
                encoding::encode_varint(zigzag(vt.from), buf);
                match vt.to {
                    Some(to) => {
                        encoding::encode_key(2, WireType::Varint, buf);
                        encoding::encode_varint(zigzag(to), buf);
                    }
                    None => {
                        encoding::encode_key(3, WireType::LengthDelimited, buf);
                        encoding::encode_varint(0, buf);
                    }
                }
            });
        }
        ValidSelect::Present(t) => {
            encoding::encode_key(4, WireType::Varint, out);
            encoding::encode_varint(zigzag(t), out);
        }
    }
}

/// The proto number of a comparison.
fn compare_code(op: rtdb_read::filter::Compare) -> u64 {
    use rtdb_read::filter::Compare;
    match op {
        Compare::Eq => 1,
        Compare::Ne => 2,
        Compare::Lt => 3,
        Compare::Le => 4,
        Compare::Gt => 5,
        Compare::Ge => 6,
    }
}

fn try_encode_filter(filter: &rtdb_read::filter::Filter, out: &mut Vec<u8>) -> bool {
    use rtdb_read::filter::Filter;
    let Filter::Compare { column, op, value } = filter else { return false };
    let saved = out.len();
    let mut ok = true;
    write_submessage(1, out, |buf| {
        write_submessage(1, buf, |col_buf| encode_column(column, col_buf));
        encode_varint_field(2, compare_code(*op), buf);
        let val_start = buf.len();
        write_submessage(3, buf, |val_buf| {
            ok = encode_scalar_value(value, val_buf);
        });
        if !ok {
            buf.truncate(val_start);
        }
    });
    if !ok {
        out.truncate(saved);
    }
    ok
}

fn encode_predicate_raw(predicate: &rtdb_read::filter::Predicate, out: &mut Vec<u8>) -> bool {
    use prost::encoding::{self, WireType};
    // Match `prost` canonical ascending tag order: table(1), valid(4), filter(5), partition_in(50), partition_prefixes(51).
    write_submessage(1, out, |buf| {
        encoding::encode_key(1, WireType::LengthDelimited, buf);
        encoding::encode_varint(predicate.table.schema.len() as u64, buf);
        buf.extend_from_slice(predicate.table.schema.as_bytes());
        encoding::encode_key(2, WireType::LengthDelimited, buf);
        encoding::encode_varint(predicate.table.name.len() as u64, buf);
        buf.extend_from_slice(predicate.table.name.as_bytes());
    });
    write_submessage(4, out, |buf| encode_valid_select(predicate.valid, buf));
    if let Some(ref filter) = predicate.filter {
        let saved = out.len();
        let mut ok = false;
        write_submessage(5, out, |buf| {
            ok = try_encode_filter(filter, buf);
        });
        if !ok {
            out.truncate(saved);
            return false;
        }
    }
    for place in &predicate.partition_in {
        encoding::encode_key(50, WireType::LengthDelimited, out);
        encoding::encode_varint(place.len() as u64, out);
        out.extend_from_slice(place);
    }
    for prefix in &predicate.partition_prefixes {
        encoding::encode_key(51, WireType::LengthDelimited, out);
        encoding::encode_varint(prefix.len() as u64, out);
        out.extend_from_slice(prefix);
    }
    true
}

/// Encodes one `RequestPremises.guards` repeated element (tag 1) directly into `out`,
/// avoiding intermediate `proto::TypedGuard` / `proto::Predicate` allocations on the hot path.
fn encode_guard_entry(guard: &rtdb_submit::submit::Guard, out: &mut Vec<u8>) {
    use prost::encoding::{self, WireType};
    use rtdb_submit::submit::Guard;
    match guard {
        Guard::Unchanged { predicate, since } => {
            let saved = out.len();
            let mut ok = false;
            write_submessage(1, out, |guard_buf| {
                write_submessage(1, guard_buf, |unchanged_buf| {
                    write_submessage(1, unchanged_buf, |pred_buf| {
                        ok = encode_predicate_raw(predicate, pred_buf);
                    });
                    encoding::encode_key(2, WireType::Varint, unchanged_buf);
                    encoding::encode_varint(*since, unchanged_buf);
                });
            });
            if ok {
                return;
            }
            out.truncate(saved);
        }
        Guard::Absent { predicate } => {
            let saved = out.len();
            let mut ok = false;
            write_submessage(1, out, |guard_buf| {
                write_submessage(2, guard_buf, |pred_buf| {
                    ok = encode_predicate_raw(predicate, pred_buf);
                });
            });
            if ok {
                return;
            }
            out.truncate(saved);
        }
        _ => {}
    }
    let msg = typed::guard(guard);
    encode_length_delimited_msg(1, &msg, out);
}

impl Answered {
    pub fn of(outcome: &BatchOutcome) -> Self {
        match outcome {
            BatchOutcome::Writes { .. } => Self::Applied,
            BatchOutcome::Refused(cause) => cause.bound_denial().map_or(Self::Refused, |_| Self::Full),
        }
    }
}

/// A record's request, opened.
#[derive(Clone, Debug, PartialEq)]
pub struct Recorded {
    pub key: RetryIdentity,
    anchor: Place,
    body: Body,
}

#[derive(Clone, Debug, PartialEq)]
enum Body {
    /// The commitment to an ordinary request. Its effects are the record's own.
    Native(Digest),
    Typed(Box<RecordedSubmission>),
}

/// What a record keeps of a typed submission.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordedSubmission {
    pub principal: [u8; 32],
    pub expected_incarnation: Option<DatabaseIncarnation>,
    pub counter_actor: Option<CounterActor>,
    pub publication_manifest: Option<Digest>,
    pub publication_intent: Option<Digest>,
    pub answered: Answered,
    /// The commitment to its guards, `None` when unguarded.
    premises: Option<Digest>,
    /// The commitment to the mutations, `None` where the record keeps them.
    primary: Option<Digest>,
    /// Blinding for retained mutations, if supplied. It opens no other commitment.
    blinding: Option<PartBlinding>,
    /// The submitted metadata and any retained mutations.
    pub submit: Submit,
}

impl RecordedSubmission {
    pub fn principal(&self) -> &[u8; 32] { &self.principal }

    /// What this record is among the records of typed submissions. Its principal, its manifest and the arm it keeps say it.
    pub fn kind(&self) -> SubmissionKind {
        kept_arm::kind_of(self.answered, self.principal == SWEEP_PRINCIPAL, self.publication_manifest.is_some())
    }

    /// The submission of an applied order of the writer's own, `None` for any other record. Such an order has no guards, so its record keeps it whole.
    pub fn maintenance(&self) -> Option<&Submit> {
        matches!(self.kind(), SubmissionKind::Maintenance).then(|| self.sole()).flatten()
    }

    pub fn applied_ops(&self) -> Option<&[Mutation]> {
        kept_arm::applied(self.answered, &self.submit.ops)
    }

    /// The operations of the arm the record keeps, none where it keeps no arm.
    pub fn kept_ops(&self) -> &[Mutation] { &self.submit.ops }

    pub fn sole(&self) -> Option<&Submit> {
        kept_arm::sole(self.answered, self.premises.is_some(), &self.submit)
    }

    /// The commitment to every part, the kept arm's from the arm itself.
    pub(crate) fn commitments(&self) -> Result<Commitments> {
        let kept = || self.answered.kept()
            .then(|| commit_primary_ops(&self.submit.retry_key, self.blinding.as_ref(), &self.submit.ops));
        Ok(Commitments {
            premises: self.premises,
            primary: self.primary.or_else(kept).ok_or_else(invalid_record)?,
        })
    }

    fn arm(&self) -> proto::RequestArm {
        proto::RequestArm {
            ops: self.submit.ops.iter().map(typed::mutation).collect(),
        }
    }

    fn message(&self) -> proto::RecordedSubmission {
        use proto::recorded_submission::Kept;
        let kept = match self.answered {
            Answered::Applied => Some(Kept::AppliedPrimary(self.arm())),
            Answered::Full => Some(Kept::FullPrimary(self.arm())),
            Answered::Refused => None,
        };
        proto::RecordedSubmission {
            principal: Some(self.principal.to_vec()),
            database_id: Some(self.submit.database_id.to_vec()),
            retry_key: Some(self.submit.retry_key.as_bytes().to_vec()),
            within: self.submit.within.map(typed::history_window),
            counter_actor: self.counter_actor.map(|actor| actor.digest().to_vec()),
            expected_incarnation: self.expected_incarnation.map(|value| value.bytes().to_vec()),
            publication_manifest: self.publication_manifest.map(|digest| digest.to_vec()),
            publication_intent: self.publication_intent.map(|digest| digest.to_vec()),
            premises: self.premises.map(|digest| digest.to_vec()),
            primary: self.primary.map(|digest| digest.to_vec()),
            blinding: self.blinding.map(|blinding| blinding.expose().to_vec()),
            kept,
        }
    }

    fn of_message(message: proto::RecordedSubmission) -> Result<Self> {
        let digest = |bytes: Option<Vec<u8>>| bytes.map(|bytes| array(bytes, "request commitment")).transpose();
        let retry_key = RetryIdentity::decode_ledger_bytes(&required(message.retry_key, "a submission's retry key")?)
            .map_err(|_| invalid_record())?;
        let (answered, arm) = answered_arm(message.kept);
        let submission = Self {
            principal: array(required(message.principal, "a submission's principal")?, "principal")?,
            expected_incarnation: message.expected_incarnation.map(|bytes| array(bytes, "database incarnation").map(DatabaseIncarnation::from_bytes)).transpose()?,
            counter_actor: message.counter_actor.map(|actor| array(actor, "counter actor").map(CounterActor::new)).transpose()?,
            publication_manifest: digest(message.publication_manifest)?,
            publication_intent: digest(message.publication_intent)?,
            answered,
            submit: Submit {
                blinding: None,
                database_id: array(required(message.database_id, "a submission's database")?, "submission database")?,
                retry_key,
                guards: Vec::new(),
                ops: arm.ops.into_iter().map(typed::mutation_of).collect::<Result<_>>()?,
                within: message.within.map(typed::history_window_of).transpose()?,
            },
            premises: digest(message.premises)?,
            primary: digest(message.primary)?,
            blinding: digest(message.blinding)?.map(PartBlinding::new),
        };
        let kept = answered.kept();
        if !crate::model::counter_actor_matches(submission.submit.adds_owner_counters(), submission.counter_actor.is_some())
            || !step::intent_stands(submission.publication_intent.is_some(), submission.publication_manifest.is_some())
            || !step::arm_fields(kept, submission.primary.is_some(), submission.blinding.is_some())
        {
            return Err(invalid_record());
        }
        Ok(submission)
    }
}

/// The answer that a message tells by its kept arm, and that arm. A refusal keeps none.
fn answered_arm(kept: Option<proto::recorded_submission::Kept>) -> (Answered, proto::RequestArm) {
    use proto::recorded_submission::Kept;
    match kept {
        Some(Kept::AppliedPrimary(arm)) => (Answered::Applied, arm),
        Some(Kept::FullPrimary(arm)) => (Answered::Full, arm),
        None => (Answered::Refused, proto::RequestArm::default()),
    }
}

impl Recorded {
    pub fn submission(&self) -> Option<&RecordedSubmission> {
        match &self.body {
            Body::Typed(submission) => Some(submission),
            Body::Native(_) => None,
        }
    }

    pub fn anchor(&self) -> Place { self.anchor }

    pub fn retained_publication_intent(&self) -> Option<Digest> {
        self.submission()?.publication_intent
    }

    /// What a record of `request` keeps under `answered`. An ordinary request keeps no part, whatever its answer: `canonical`
    /// is committed to, and the record holds the effects it had.
    fn of<Work, Replay, S: std::borrow::Borrow<Submit>>(
        request: &GuardedWrite<Work, Replay, S>, canonical: Option<&CanonicalRequest>, answered: Answered,
        precomputed: Option<&Commitments>,
    ) -> Result<Self> {
        Ok(Self {
            key: request.key.clone(), anchor: request.anchor,
            body: Self::body_of(request, canonical, answered, precomputed)?,
        })
    }

    fn body_of<Work, Replay, S: std::borrow::Borrow<Submit>>(
        request: &GuardedWrite<Work, Replay, S>, canonical: Option<&CanonicalRequest>, answered: Answered,
        precomputed: Option<&Commitments>,
    ) -> Result<Body> {
        Ok(match &request.adapter {
            None => {
                let canonical = canonical.ok_or_else(invalid_record)?;
                Body::Native(Sha256::new_with_prefix(NATIVE_COMMITMENT).chain_update(canonical.as_bytes()).finalize().into())
            }
            Some(adapter) => {
                let submit = adapter.submit.borrow();
                let kept = answered.kept();
                let blinding = |part| submit.blinding.map(|blinding| blinding.of_part(part));
                let (premises, primary) = match precomputed {
                    Some(parts) => precomputed_fields(kept, parts.premises, parts.primary),
                    None => (
                        typed::request_premises(submit)
                            .map(|premises| commitment(Part::Premises, &submit.retry_key, blinding(Part::Premises).as_ref(), &premises)),
                        (!kept).then(|| arm_commitment(&submit.retry_key, blinding(Part::Primary).as_ref(), &typed::primary_arm(submit))),
                    ),
                };
                let (ops, primary_blinding) = if kept {
                    (submit.ops.clone(), blinding(Part::Primary))
                } else {
                    (Vec::new(), None)
                };
                Body::Typed(Box::new(RecordedSubmission {
                    principal: adapter.principal,
                    expected_incarnation: adapter.expected_incarnation,
                    counter_actor: kept_actor(adapter.counter_actor, &ops),
                    publication_manifest: adapter.publication_manifest, publication_intent: adapter.publication_intent,
                    answered,
                    premises,
                    primary,
                    blinding: primary_blinding,
                    submit: Submit {
                        blinding: None,
                        database_id: submit.database_id,
                        retry_key: submit.retry_key.clone(),
                        guards: Vec::new(),
                        ops,
                        within: submit.within,
                    },
                }))
            }
        })
    }

    fn encode_with_arm(&self, precomputed_arm: Option<&[u8]>) -> RecordedRequest {
        match &self.body {
            Body::Typed(submission) => {
                let mut payload = Vec::with_capacity(192 + precomputed_arm.map_or(0, <[u8]>::len));
                encode_bytes_field(1, self.key.as_bytes(), &mut payload);
                write_submessage(3, &mut payload, |sub_buf| {
                    // Ascending prost tag order for RecordedSubmission:
                    // 1 principal, 2 database_id, 3 retry_key, 4 within, 5 counter_actor,
                    // 7 expected_incarnation, 8 publication_manifest, 9 publication_intent,
                    // 10 premises, 11 primary, 13/15 kept, 17 blinding.
                    encode_bytes_field(1, &submission.principal, sub_buf);
                    encode_bytes_field(2, &submission.submit.database_id, sub_buf);
                    encode_bytes_field(3, submission.submit.retry_key.as_bytes(), sub_buf);
                    if let Some(within) = submission.submit.within {
                        write_submessage(4, sub_buf, |buf| encode_history_window(within, buf));
                    }
                    if let Some(actor) = submission.counter_actor {
                        encode_bytes_field(5, &actor.digest(), sub_buf);
                    }
                    if let Some(inc) = submission.expected_incarnation {
                        encode_bytes_field(7, &inc.bytes(), sub_buf);
                    }
                    if let Some(manifest) = &submission.publication_manifest {
                        encode_bytes_field(8, manifest, sub_buf);
                    }
                    if let Some(intent) = &submission.publication_intent {
                        encode_bytes_field(9, intent, sub_buf);
                    }
                    if let Some(premises) = &submission.premises {
                        encode_bytes_field(10, premises, sub_buf);
                    }
                    if let Some(primary) = &submission.primary {
                        encode_bytes_field(11, primary, sub_buf);
                    }
                    if let Some(tag) = submission.answered.arm_field() {
                        if let Some(arm_bytes) = precomputed_arm {
                            encode_bytes_field(tag, arm_bytes, sub_buf);
                        } else {
                            write_submessage(tag, sub_buf, |arm_buf| {
                                for op in &submission.submit.ops {
                                    encode_mutation_entry(op, arm_buf);
                                }
                            });
                        }
                    }
                    if let Some(blinding) = &submission.blinding {
                        encode_bytes_field(17, blinding.expose(), sub_buf);
                    }
                });
                RecordedRequest(bind_place(payload, self.anchor))
            }
            Body::Native(commitment) => {
                let mut payload = Vec::with_capacity(self.key.as_bytes().len() + 40);
                encode_bytes_field(1, self.key.as_bytes(), &mut payload);
                encode_bytes_field(2, commitment, &mut payload);
                RecordedRequest(bind_place(payload, self.anchor))
            }
        }
    }

    fn encode(&self) -> RecordedRequest {
        self.encode_with_arm(None)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        use proto::recorded_request::Body as Wire;
        let (anchor, payload) = split_anchor(bytes);
        let message = proto::RecordedRequest::decode(payload).map_err(|_| invalid_record())?;
        let recorded = Self {
            key: RetryIdentity::decode_ledger_bytes(&required(message.key, "a request's key")?).map_err(|_| invalid_record())?,
            anchor,
            body: match required(message.body, "a request's body")? {
                Wire::Native(commitment) => Body::Native(array(commitment, "request commitment")?),
                Wire::Submission(submission) => Body::Typed(Box::new(RecordedSubmission::of_message(submission)?)),
            },
        };
        // A part the message has no field for would be skipped above and is refused here.
        if recorded.encode().as_bytes() != bytes {
            return Err(invalid_record());
        }
        Ok(recorded)
    }
}

/// The actor that a record keeps. The counters of a withheld arm took no add, so only the kept arm's need the actor.
fn kept_actor(actor: Option<CounterActor>, ops: &[Mutation]) -> Option<CounterActor> {
    let counts = ops.iter().any(|op| matches!(op, Mutation::AddOwnerCounter(_)));
    crate::model::counter_actor_for(actor, counts)
}

impl RecordedRequest {
    /// What a record of `request` keeps once it is answered as `answered`.
    pub fn of<Work, Replay, S: std::borrow::Borrow<Submit>>(request: &GuardedWrite<Work, Replay, S>, answered: Answered) -> Result<Self> {
        Self::of_canonical(request, &request.canonical_request()?, answered)
    }

    /// What a record of `request` keeps once it is refused, and what one of an ordinary request always keeps.
    pub fn refused<Work, Replay, S: std::borrow::Borrow<Submit>>(request: &GuardedWrite<Work, Replay, S>) -> Result<Self> { Self::of(request, Answered::Refused) }

    /// [`RecordedRequest::of`] for a caller that holds the canonical encoding.
    pub fn of_canonical<Work, Replay, S: std::borrow::Borrow<Submit>>(request: &GuardedWrite<Work, Replay, S>, canonical: &CanonicalRequest, answered: Answered) -> Result<Self> {
        Ok(Recorded::of(request, Some(canonical), answered, None)?.encode())
    }

    /// [`RecordedRequest::of`] for an adapter submission, which never hashes a native canonical encoding.
    pub fn of_adapter<Work, Replay, S: std::borrow::Borrow<Submit>>(request: &GuardedWrite<Work, Replay, S>, answered: Answered) -> Result<Self> {
        Ok(Recorded::of(request, None, answered, None)?.encode())
    }

    /// [`RecordedRequest::of_adapter`] reusing precomputed [`Commitments`] for the submission.
    pub fn of_adapter_with_commitments<Work, Replay, S: std::borrow::Borrow<Submit>>(
        request: &GuardedWrite<Work, Replay, S>, answered: Answered, commitments: Option<&Commitments>,
    ) -> Result<Self> {
        Ok(Recorded::of(request, None, answered, commitments)?.encode())
    }

    /// As [`Self::of_adapter_with_commitments`], returning both the wire bytes and the constructed [`Recorded`]
    /// so the authoring path can pre-populate its decoded slot without immediately decoding what it just encoded.
    pub fn of_adapter_with_commitments_opened<Work, Replay, S: std::borrow::Borrow<Submit>>(
        request: &GuardedWrite<Work, Replay, S>, answered: Answered, commitments: Option<&Commitments>,
    ) -> Result<(Self, Recorded)> {
        Self::of_adapter_with_commitments_and_arm_opened(request, answered, commitments, None)
    }

    /// As [`Self::of_adapter_with_commitments_opened`], reusing pre-encoded `RequestArm` bytes when available.
    pub fn of_adapter_with_commitments_and_arm_opened<Work, Replay, S: std::borrow::Borrow<Submit>>(
        request: &GuardedWrite<Work, Replay, S>, answered: Answered, commitments: Option<&Commitments>,
        arm_bytes: Option<&[u8]>,
    ) -> Result<(Self, Recorded)> {
        let decoded = Recorded::of(request, None, answered, commitments)?;
        Ok((decoded.encode_with_arm(arm_bytes), decoded))
    }

    /// Encodes the `RecordedRequest` for an adapter submission directly from `&GuardedWrite`
    /// without constructing an intermediate [`RecordedSubmission`] or cloning `submit.ops`.
    /// Returns `(encoded_request, has_premises)`.
    pub fn encode_adapter_direct<Work, Replay, S: std::borrow::Borrow<Submit>>(
        request: &GuardedWrite<Work, Replay, S>,
        answered: Answered,
        precomputed: Option<&Commitments>,
        arm_bytes: Option<&[u8]>,
    ) -> Result<(Self, bool)> {
        let Some(adapter) = &request.adapter else {
            return Err(invalid_record());
        };
        let submit = adapter.submit.borrow();
        let kept = answered.kept();
        let blinding = |part| submit.blinding.map(|blinding| blinding.of_part(part));
        let (premises, primary) = match precomputed {
            Some(parts) => precomputed_fields(kept, parts.premises, parts.primary),
            None => (
                typed::request_premises(submit)
                    .map(|premises| commitment(Part::Premises, &submit.retry_key, blinding(Part::Premises).as_ref(), &premises)),
                (!kept).then(|| arm_commitment(&submit.retry_key, blinding(Part::Primary).as_ref(), &typed::primary_arm(submit))),
            ),
        };
        let kept_ops: &[Mutation] = if kept { &submit.ops } else { &[] };
        let primary_blinding = if kept { blinding(Part::Primary) } else { None };
        let counter_actor = kept_actor(adapter.counter_actor, kept_ops);

        let mut payload = Vec::with_capacity(192 + arm_bytes.map_or(0, <[u8]>::len));
        encode_bytes_field(1, request.key.as_bytes(), &mut payload);
        write_submessage(3, &mut payload, |sub_buf| {
            encode_bytes_field(1, &adapter.principal, sub_buf);
            encode_bytes_field(2, &submit.database_id, sub_buf);
            encode_bytes_field(3, submit.retry_key.as_bytes(), sub_buf);
            if let Some(within) = submit.within {
                write_submessage(4, sub_buf, |buf| encode_history_window(within, buf));
            }
            if let Some(actor) = counter_actor {
                encode_bytes_field(5, &actor.digest(), sub_buf);
            }
            if let Some(inc) = adapter.expected_incarnation {
                encode_bytes_field(7, &inc.bytes(), sub_buf);
            }
            if let Some(manifest) = &adapter.publication_manifest {
                encode_bytes_field(8, manifest, sub_buf);
            }
            if let Some(intent) = &adapter.publication_intent {
                encode_bytes_field(9, intent, sub_buf);
            }
            if let Some(premises) = &premises {
                encode_bytes_field(10, premises, sub_buf);
            }
            if let Some(primary) = &primary {
                encode_bytes_field(11, primary, sub_buf);
            }
            let kept_tag = match answered {
                Answered::Applied => Some(13u32),
                Answered::Full => Some(15u32),
                Answered::Refused => None,
            };
            if let Some(tag) = kept_tag {
                if let Some(arm_bytes) = arm_bytes {
                    encode_bytes_field(tag, arm_bytes, sub_buf);
                } else {
                    write_submessage(tag, sub_buf, |arm_buf| {
                        for op in kept_ops {
                            encode_mutation_entry(op, arm_buf);
                        }
                    });
                }
            }
            if let Some(blinding) = &primary_blinding {
                encode_bytes_field(17, blinding.expose(), sub_buf);
            }
        });
        Ok((RecordedRequest(bind_place(payload, request.anchor)), premises.is_some()))
    }

    /// An order of the database's own, which names its subject and carries nothing a client wrote.
    pub fn order(payload: Vec<u8>) -> Self { Self(payload) }

    /// The place the request anchored its receipt at.
    pub fn anchor(&self) -> Place { split_anchor(&self.0).0 }

    pub fn payload(&self) -> Result<&[u8]> {
        let payload = split_anchor(&self.0).1;
        Ok(payload)
    }

    pub fn decode(&self) -> Result<Recorded> { Recorded::decode(&self.0) }
}

#[cfg(test)]
mod tests {
    use super::*;
    type GuardedWrite = crate::model::GuardedWrite<(), ()>;
    use crate::model::Effects;
    use rtdb_schema::model::TableName;
    use rtdb_submit::submit::{Guard, GlobalRef};
    use rtdb_storage_encoding::coord::Version;

    fn holds(bytes: &[u8], content: &str) -> bool { bytes.windows(content.len()).any(|window| window == content.as_bytes()) }

    fn delete(id: &str) -> Mutation {
        Mutation::Delete {
            table: TableName::new("app", "notes").unwrap(), key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: id.as_bytes().to_vec() }, units: Default::default(),
        }
    }

    fn guarded_delete() -> GuardedWrite {
        let global = |name: &str| Guard::Global {
            record: GlobalRef::Named(name.into()), generation: Version(1),
        };
        let retry_key = RetryIdentity::perpetual([5; 16]).unwrap();
        GuardedWrite::adapter([2; 32], Submit {
            blinding: None, database_id: [1; 32], retry_key, guards: vec![global("guard-word")],
            ops: vec![delete("primary-word")],
            within: None,
        })
    }

    #[test]
    fn streaming_commitments_match_prost_request_premises_and_arm_byte_for_byte() {
        use rtdb_read::filter::{Column, Compare, Filter, Predicate, ValidSelect};
        use rtdb_schema::model::{F64, ValidTime, Value};
        use std::collections::BTreeSet;

        let table = TableName::new("app", "records").unwrap();
        let make_pred = |valid, filter| Predicate {
            table: table.clone(),
            partition_in: BTreeSet::from([b"one".to_vec(), b"two".to_vec()]),
            partition_prefixes: BTreeSet::from([b"pref/".to_vec()]),
            valid,
            filter,
        };
        let guards = vec![
            Guard::Unchanged {
                predicate: make_pred(
                    ValidSelect::All,
                    Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![7, 8]) }),
                ),
                since: 42,
            },
            Guard::Absent {
                predicate: make_pred(
                    ValidSelect::At(-123),
                    Some(Filter::Compare { column: Column::Field("score".into()), op: Compare::Ge, value: Value::Int64(-99) }),
                ),
            },
            Guard::Unchanged {
                predicate: make_pred(
                    ValidSelect::Overlaps(ValidTime { from: 10, to: Some(20) }),
                    Some(Filter::Compare { column: Column::Field("name".into()), op: Compare::Ne, value: Value::Utf8("alice".into()) }),
                ),
                since: 0,
            },
            Guard::Absent {
                predicate: make_pred(
                    ValidSelect::Overlaps(ValidTime { from: -5, to: None }),
                    Some(Filter::Compare { column: Column::Field("ratio".into()), op: Compare::Lt, value: Value::Float64(F64(3.25)) }),
                ),
            },
            Guard::Unchanged {
                predicate: make_pred(ValidSelect::Present(500), None),
                since: u64::MAX,
            },
            Guard::Absent {
                predicate: make_pred(
                    ValidSelect::All,
                    Some(Filter::Compare { column: Column::Units, op: Compare::Eq, value: Value::Null }),
                ),
            },
            Guard::Global {
                record: GlobalRef::Named("g".into()),
                generation: Version(9),
            },
        ];
        let submit = Submit {
            blinding: None,
            database_id: [1; 32],
            retry_key: RetryIdentity::perpetual([9; 16]).unwrap(),
            guards,
            ops: vec![delete("k1"), delete("k2")],
            within: None,
        };
        let streamed = commitments(&submit);
        let expected_premises = typed::request_premises(&submit)
            .map(|p| commitment(Part::Premises, &submit.retry_key, None, &p));
        let expected_primary = arm_commitment(&submit.retry_key, None, &typed::primary_arm(&submit));
        assert_eq!(streamed.premises, expected_premises);
        assert_eq!(streamed.primary, expected_primary);
    }

    #[test]
    fn streaming_put_arm_and_recorded_submission_match_prost_byte_for_byte() {
        use rtdb_schema::model::{F64, PrimaryKey, Value};
        use rtdb_submit::submit::{Blinding, HistoryWindow, Instant, PutRow, Term};
        use std::collections::{BTreeMap, BTreeSet};

        let table = TableName::new("app", "orders").unwrap();
        let put = Mutation::Put {
            table: table.clone(),
            row: PutRow {
                key: PrimaryKey { prefix: b"tenant-a".to_vec(), suffix: b"order-42".to_vec() },
                units: BTreeSet::from([b"u1".to_vec(), b"u2".to_vec()]),
                valid_from: Some(Instant::At(100)),
                valid_to: Some(Instant::CommitTime { plus_micros: 500 }),
                expires: Some(Instant::At(999)),
                columns: BTreeMap::from([
                    ("a_null".into(), Term::Value(Value::Null)),
                    ("b_bool".into(), Term::Value(Value::Bool(true))),
                    ("c_int".into(), Term::Value(Value::Int64(-77))),
                    ("d_f64".into(), Term::Value(Value::Float64(F64(1.5)))),
                    ("e_str".into(), Term::Value(Value::Utf8("hello".into()))),
                    ("f_bin".into(), Term::Value(Value::Binary(vec![1, 2, 3]))),
                    ("g_ts".into(), Term::Value(Value::Timestamp(-12345))),
                    ("h_id".into(), Term::Value(Value::Id(vec![9, 8, 7]))),
                    ("i_time".into(), Term::CommitTime { plus_micros: -42 }),
                    ("j_pos".into(), Term::CommitPosition),
                ]),
            },
        };
        let submit = Submit {
            blinding: Some(Blinding::new([0x5A; 32])),
            database_id: [1; 32],
            retry_key: RetryIdentity::perpetual([3; 16]).unwrap(),
            guards: vec![],
            ops: vec![put, delete("k2")],
            within: Some(HistoryWindow::between(rtdb_value::timestamp::Timestamp(10), rtdb_value::timestamp::Timestamp(20)).unwrap()),
        };
        let (parts, arm_bytes) = commitments_and_arm(&submit);
        let expected_arm = typed::primary_arm(&submit).encode_to_vec();
        assert_eq!(arm_bytes, expected_arm, "streamed RequestArm bytes must match prost byte-for-byte");
        assert_eq!(
            parts.primary,
            arm_commitment(&submit.retry_key, submit.blinding.map(|b| b.of_part(Part::Primary)).as_ref(), &typed::primary_arm(&submit)),
        );

        let mut req = GuardedWrite::adapter([2; 32], submit);
        let adapter = req.adapter.as_mut().unwrap();
        adapter.expected_incarnation = Some(DatabaseIncarnation::from_bytes([0x11; 24]));
        adapter.publication_manifest = Some([0x22; 32]);
        adapter.publication_intent = Some([0x33; 32]);
        for answered in [Answered::Applied, Answered::Full, Answered::Refused] {
            let decoded = Recorded::of(&req, None, answered, Some(&parts)).unwrap();
            let direct = decoded.encode_with_arm(Some(&arm_bytes));
            let direct_no_arm = decoded.encode_with_arm(None);
            let prost_bytes = {
                use proto::recorded_request::Body as Wire;
                let Body::Typed(ref sub) = decoded.body else { unreachable!() };
                let payload = proto::RecordedRequest {
                    key: Some(decoded.key.as_bytes().to_vec()),
                    body: Some(Wire::Submission(sub.message())),
                }.encode_to_vec();
                RecordedRequest(bind_place(payload, decoded.anchor))
            };
            assert_eq!(direct, prost_bytes, "streamed RecordedRequest with precomputed arm must match prost ({answered:?})");
            assert_eq!(direct_no_arm, prost_bytes, "streamed RecordedRequest without precomputed arm must match prost ({answered:?})");
        }
    }

    #[test]
    fn a_record_keeps_the_applied_arm_and_no_other_content() {
        let request = guarded_delete();
        let whole = crate::adapter::ordered_fingerprint(request.adapter.as_ref().unwrap(), &request.adapter.as_ref().unwrap().submit).unwrap();
        for (answered, kept) in [
            (Answered::Applied, Some("primary-word")), (Answered::Full, Some("primary-word")),
            (Answered::Refused, None),
        ] {
            let recorded = RecordedRequest::of(&request, answered).unwrap();
            for word in ["guard-word", "primary-word"] {
                assert_eq!(holds(recorded.as_bytes(), word), kept == Some(word), "{word} under {answered:?}");
            }
            let opened = recorded.decode().unwrap();
            let submission = opened.submission().unwrap();
            assert_eq!(submission.answered, answered);
            assert_eq!(crate::adapter::recorded_fingerprint(submission).unwrap(), whole, "{answered:?}");
            assert_eq!(opened.encode(), recorded);
        }
    }

    #[test]
    fn only_an_unguarded_application_returns_the_whole_submission() {
        let guarded = guarded_delete();
        let mut unguarded = guarded_delete();
        unguarded.adapter.as_mut().unwrap().submit.guards.clear();
        for request in [&guarded, &unguarded] {
            let submit = &request.adapter.as_ref().unwrap().submit;
            let parts = commitments(submit);
            for answered in [Answered::Applied, Answered::Full, Answered::Refused] {
                let expected = (answered == Answered::Applied && submit.guards.is_empty()).then_some(submit);
                for supplied in [None, Some(&parts)] {
                    let record = RecordedRequest::of_adapter_with_commitments(request, answered, supplied).unwrap();
                    let opened = record.decode().unwrap();
                    assert_eq!(opened.submission().unwrap().sole(), expected, "{answered:?}");
                }
            }
        }
    }

    #[test]
    fn a_record_of_a_blinded_submission_holds_its_kept_arm_s_blinding_alone() {
        use rtdb_submit::submit::{Blinding, Part};

        let blinding = Blinding::new([0xB7; 32]);
        let mut request = guarded_delete();
        let plain = crate::adapter::commitments(&request.adapter.as_ref().unwrap().submit);
        request.adapter.as_mut().unwrap().submit.blinding = Some(blinding);
        let submission = request.adapter.as_ref().unwrap();
        let whole = crate::adapter::ordered_fingerprint(submission, &submission.submit).unwrap();
        let blinded = crate::adapter::commitments(&submission.submit);
        assert!(plain.premises != blinded.premises && plain.primary != blinded.primary);
        for (answered, kept) in [
            (Answered::Applied, Some(Part::Primary)), (Answered::Full, Some(Part::Primary)),
            (Answered::Refused, None),
        ] {
            let recorded = RecordedRequest::of(&request, answered).unwrap();
            let has = |value: &[u8]| recorded.as_bytes().windows(value.len()).any(|window| window == value);
            assert!(!has(blinding.expose()), "no record holds the submission's own value");
            for part in [Part::Premises, Part::Primary] {
                assert_eq!(has(blinding.of_part(part).expose()), kept == Some(part), "{part:?} under {answered:?}");
            }
            let opened = recorded.decode().unwrap();
            assert_eq!(crate::adapter::recorded_fingerprint(opened.submission().unwrap()).unwrap(), whole);
        }
        // The writer that decides a forwarded request needs the value.
        let reopened = GuardedWrite::decode_canonical_request(request.canonical_request().unwrap().as_bytes()).unwrap();
        assert_eq!(reopened.adapter_submit().unwrap().1.blinding, Some(blinding));
    }

    #[test]
    fn every_part_a_record_withholds_still_binds_it() {
        let request = guarded_delete();
        let refused = RecordedRequest::refused(&request).unwrap();
        let edits: [fn(&mut Submit); 3] = [
            |submit| submit.blinding = Some(rtdb_submit::submit::Blinding::new([0; 32])),
            |submit| submit.guards.clear(),
            |submit| submit.ops.push(delete("more")),
        ];
        for edit in edits {
            let mut other = request.clone();
            edit(&mut other.adapter.as_mut().unwrap().submit);
            assert_ne!(RecordedRequest::refused(&other).unwrap(), refused);
        }
    }

    #[test]
    fn a_record_with_a_part_its_answer_withholds_does_not_open() {
        let recorded = RecordedRequest::of(&guarded_delete(), Answered::Applied).unwrap();
        let edited = |edit: fn(&mut proto::RecordedSubmission)| {
            let mut message = proto::RecordedRequest::decode(recorded.as_bytes()).unwrap();
            let Some(proto::recorded_request::Body::Submission(submission)) = &mut message.body else { unreachable!("typed") };
            edit(submission);
            RecordedRequest::from_log(message.encode_to_vec()).decode()
        };
        assert!(edited(|_| ()).is_ok());
        assert!(edited(|submission| submission.primary = Some(vec![0; 32])).is_err(), "an arm is kept or committed to, never both");
        assert!(edited(|submission| submission.kept = None).is_err(), "nor neither");
        assert!(edited(|submission| submission.counter_actor = Some(vec![3; 32])).is_err());
        assert!(edited(|submission| submission.blinding = Some(vec![3; 31])).is_err());
        let refused = RecordedRequest::refused(&guarded_delete()).unwrap();
        let mut message = proto::RecordedRequest::decode(refused.as_bytes()).unwrap();
        let Some(proto::recorded_request::Body::Submission(submission)) = &mut message.body else { unreachable!("typed") };
        submission.blinding = Some(vec![3; 32]);
        assert!(RecordedRequest::from_log(message.encode_to_vec()).decode().is_err(), "a record that keeps no arm has no blinding");
        // A whole request, or any field the message does not have, is refused rather than skipped.
        let canonical = guarded_delete().canonical_request().unwrap();
        assert!(RecordedRequest::from_log(canonical.as_bytes().to_vec()).decode().is_err());
        let mut longer = recorded.as_bytes().to_vec();
        longer.extend([0x9a, 0x06, 0x01, 0x00]);
        assert!(RecordedRequest::from_log(longer).decode().is_err());
    }

    #[test]
    fn an_ordinary_request_leaves_its_key_and_its_commitment() {
        use crate::model::{Cell, Row, RowEffect};
        use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};

        let effects = |word: &str| Effects::rows(vec![RowEffect::Put {
            table: TableRef::new("public", "docs"), if_absent: false,
            rows: vec![Row { id: EntityId::String("a".into()), valid: None,
                cells: [("body".to_owned(), Cell::Value(Value::Utf8(word.into())))].into_iter().collect() }],
        }]);
        let mut request = guarded_delete();
        request.adapter = None;
        (request.then, request.otherwise) = (effects("then-word"), effects("otherwise-word"));
        let recorded = RecordedRequest::refused(&request).unwrap();
        assert!(!holds(recorded.as_bytes(), "then-word") && !holds(recorded.as_bytes(), "otherwise-word"));
        assert_eq!(recorded.decode().unwrap().key, request.key);
        request.otherwise = effects("another-word");
        assert_ne!(RecordedRequest::refused(&request).unwrap(), recorded);
    }

    #[test]
    fn a_record_tells_a_callers_append_from_every_other_record() {
        let kind = |request: &GuardedWrite, answered| {
            RecordedRequest::of(request, answered).unwrap().decode().unwrap().submission().unwrap().kind()
        };
        let caller = guarded_delete();
        let mut writer = guarded_delete();
        writer.adapter.as_mut().unwrap().principal = SWEEP_PRINCIPAL;
        let mut published = guarded_delete();
        published.adapter.as_mut().unwrap().publication_manifest = Some([6; 32]);
        assert_eq!(kind(&caller, Answered::Applied), SubmissionKind::Append);
        assert_eq!(kind(&writer, Answered::Applied), SubmissionKind::Maintenance);
        assert_eq!(kind(&published, Answered::Applied), SubmissionKind::Publication);
        for request in [&caller, &writer, &published] {
            assert_eq!(kind(request, Answered::Full), SubmissionKind::Full);
            assert_eq!(kind(request, Answered::Refused), SubmissionKind::Refusal);
        }
    }
}
