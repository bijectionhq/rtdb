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
    let primary = {
        let mut hasher = Part::Primary.commit(
            b"rtdb.data.v2/submit/",
            &submit.retry_key,
            blinding(Part::Primary).as_ref(),
        );
        for op in &submit.ops {
            let msg = typed::mutation(op);
            scratch.clear();
            encode_length_delimited_msg(1, &msg, &mut scratch);
            hasher.update(&scratch);
        }
        hasher.finalize().into()
    };
    Commitments { premises, primary }
}

/// The commitment to one arm, from a request or from the record that keeps the arm.
pub(crate) fn arm_commitment(key: &RetryIdentity, blinding: Option<&PartBlinding>, arm: &proto::RequestArm) -> Digest {
    commitment(Part::Primary, key, blinding, arm)
}

fn commitment(part: Part, key: &RetryIdentity, blinding: Option<&PartBlinding>, content: &impl prost::Message) -> Digest {
    let mut buf = Vec::with_capacity(content.encoded_len());
    let _ = content.encode(&mut buf);
    part.commit(b"rtdb.data.v2/submit/", key, blinding).chain_update(&buf).finalize().into()
}

fn encode_length_delimited_msg(tag: u32, msg: &impl prost::Message, out: &mut Vec<u8>) {
    prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, out);
    prost::encoding::encode_varint(msg.encoded_len() as u64, out);
    let _ = msg.encode_raw(out);
}

fn write_submessage(tag: u32, out: &mut Vec<u8>, write: impl FnOnce(&mut Vec<u8>)) {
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

fn encode_scalar_value(val: &rtdb_schema::model::Value, out: &mut Vec<u8>) -> bool {
    use prost::encoding::{self, WireType};
    use rtdb_schema::model::Value as TV;
    match val {
        TV::Null => {
            encoding::encode_key(1, WireType::LengthDelimited, out);
            encoding::encode_varint(0, out);
        }
        TV::Bool(v) => {
            encoding::encode_key(2, WireType::Varint, out);
            encoding::encode_varint(u64::from(*v), out);
        }
        TV::Int64(v) => {
            encoding::encode_key(3, WireType::Varint, out);
            encoding::encode_varint(((*v << 1) ^ (*v >> 63)) as u64, out);
        }
        TV::Float64(v) => {
            encoding::encode_key(4, WireType::SixtyFourBit, out);
            out.extend_from_slice(&v.0.to_bits().to_le_bytes());
        }
        TV::Utf8(s) => {
            encoding::encode_key(5, WireType::LengthDelimited, out);
            encoding::encode_varint(s.len() as u64, out);
            out.extend_from_slice(s.as_bytes());
        }
        TV::Binary(b) => {
            encoding::encode_key(6, WireType::LengthDelimited, out);
            encoding::encode_varint(b.len() as u64, out);
            out.extend_from_slice(b);
        }
        TV::Timestamp(v) => {
            encoding::encode_key(7, WireType::Varint, out);
            encoding::encode_varint(((*v << 1) ^ (*v >> 63)) as u64, out);
        }
        TV::Id(b) => {
            encoding::encode_key(8, WireType::LengthDelimited, out);
            encoding::encode_varint(b.len() as u64, out);
            out.extend_from_slice(b);
        }
        TV::Geometry(b) => {
            encoding::encode_key(14, WireType::LengthDelimited, out);
            encoding::encode_varint(b.len() as u64, out);
            out.extend_from_slice(b);
        }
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
            encoding::encode_varint(((t << 1) ^ (t >> 63)) as u64, out);
        }
        ValidSelect::Overlaps(vt) => {
            write_submessage(3, out, |buf| {
                encoding::encode_key(1, WireType::Varint, buf);
                encoding::encode_varint(((vt.from << 1) ^ (vt.from >> 63)) as u64, buf);
                match vt.to {
                    Some(to) => {
                        encoding::encode_key(2, WireType::Varint, buf);
                        encoding::encode_varint(((to << 1) ^ (to >> 63)) as u64, buf);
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
            encoding::encode_varint(((t << 1) ^ (t >> 63)) as u64, out);
        }
    }
}

fn try_encode_filter(filter: &rtdb_read::filter::Filter, out: &mut Vec<u8>) -> bool {
    use prost::encoding::{self, WireType};
    use rtdb_read::filter::{Compare, Filter};
    let Filter::Compare { column, op, value } = filter else { return false };
    let op_code: i32 = match op {
        Compare::Eq => 1,
        Compare::Ne => 2,
        Compare::Lt => 3,
        Compare::Le => 4,
        Compare::Gt => 5,
        Compare::Ge => 6,
    };
    let saved = out.len();
    let mut ok = true;
    write_submessage(1, out, |buf| {
        write_submessage(1, buf, |col_buf| encode_column(column, col_buf));
        encoding::encode_key(2, WireType::Varint, buf);
        encoding::encode_varint(op_code as u64, buf);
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
            .then(|| arm_commitment(&self.submit.retry_key, self.blinding.as_ref(), &self.arm()));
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
    fn of<Work, Replay>(
        request: &GuardedWrite<Work, Replay>, canonical: Option<&CanonicalRequest>, answered: Answered,
        precomputed: Option<&Commitments>,
    ) -> Result<Self> {
        Ok(Self {
            key: request.key.clone(), anchor: request.anchor,
            body: Self::body_of(request, canonical, answered, precomputed)?,
        })
    }

    fn body_of<Work, Replay>(
        request: &GuardedWrite<Work, Replay>, canonical: Option<&CanonicalRequest>, answered: Answered,
        precomputed: Option<&Commitments>,
    ) -> Result<Body> {
        Ok(match &request.adapter {
            None => {
                let canonical = canonical.ok_or_else(invalid_record)?;
                Body::Native(Sha256::new_with_prefix(NATIVE_COMMITMENT).chain_update(canonical.as_bytes()).finalize().into())
            }
            Some(adapter) => {
                let submit = &adapter.submit;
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

    fn encode(&self) -> RecordedRequest {
        use proto::recorded_request::Body as Wire;
        let payload = proto::RecordedRequest {
            key: Some(self.key.as_bytes().to_vec()),
            body: Some(match &self.body {
                Body::Native(commitment) => Wire::Native(commitment.to_vec()),
                Body::Typed(submission) => Wire::Submission(submission.message()),
            }),
        }.encode_to_vec();
        RecordedRequest(bind_place(payload, self.anchor))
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
    pub fn of<Work, Replay>(request: &GuardedWrite<Work, Replay>, answered: Answered) -> Result<Self> {
        Self::of_canonical(request, &request.canonical_request()?, answered)
    }

    /// What a record of `request` keeps once it is refused, and what one of an ordinary request always keeps.
    pub fn refused<Work, Replay>(request: &GuardedWrite<Work, Replay>) -> Result<Self> { Self::of(request, Answered::Refused) }

    /// [`RecordedRequest::of`] for a caller that holds the canonical encoding.
    pub fn of_canonical<Work, Replay>(request: &GuardedWrite<Work, Replay>, canonical: &CanonicalRequest, answered: Answered) -> Result<Self> {
        Ok(Recorded::of(request, Some(canonical), answered, None)?.encode())
    }

    /// [`RecordedRequest::of`] for an adapter submission, which never hashes a native canonical encoding.
    pub fn of_adapter<Work, Replay>(request: &GuardedWrite<Work, Replay>, answered: Answered) -> Result<Self> {
        Ok(Recorded::of(request, None, answered, None)?.encode())
    }

    /// [`RecordedRequest::of_adapter`] reusing precomputed [`Commitments`] for the submission.
    pub fn of_adapter_with_commitments<Work, Replay>(
        request: &GuardedWrite<Work, Replay>, answered: Answered, commitments: Option<&Commitments>,
    ) -> Result<Self> {
        Ok(Recorded::of(request, None, answered, commitments)?.encode())
    }

    /// As [`Self::of_adapter_with_commitments`], returning both the wire bytes and the constructed [`Recorded`]
    /// so the authoring path can pre-populate its decoded slot without immediately decoding what it just encoded.
    pub fn of_adapter_with_commitments_opened<Work, Replay>(
        request: &GuardedWrite<Work, Replay>, answered: Answered, commitments: Option<&Commitments>,
    ) -> Result<(Self, Recorded)> {
        let decoded = Recorded::of(request, None, answered, commitments)?;
        Ok((decoded.encode(), decoded))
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
