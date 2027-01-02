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
use crate::family::words;
use crate::model::{AdapterSubmission, GuardedWrite};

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
    let mut arm_bytes = if submit.ops.len() <= 1 {
        Vec::new()
    } else {
        let cap: usize = submit.ops.iter().map(|op| match op {
            Mutation::Put { table, row } => {
                let put_len = len_delimited(1, table_encoded_len(table)) + len_delimited(2, put_row_encoded_len(row));
                len_delimited(1, len_delimited(3, put_len))
            }
            Mutation::Delete { table, key, units } => {
                let del_len = len_delimited(1, table_encoded_len(table))
                    + units.iter().map(|u| len_delimited(4, u.len())).sum::<usize>()
                    + len_delimited(5, row_key_payload_len(key));
                len_delimited(1, len_delimited(4, del_len))
            }
            Mutation::SetGlobal { key, value_digest } => {
                let g_len = len_delimited(1, key.len()) + len_delimited(2, value_digest.len());
                len_delimited(1, len_delimited(17, g_len))
            }
            Mutation::Erase(erase) => {
                let e_len: usize = erase.scope_keys.iter().map(|u| len_delimited(1, u.len())).sum();
                len_delimited(1, len_delimited(6, e_len))
            }
            _ => 128,
        }).sum();
        Vec::with_capacity(cap)
    };
    for op in &submit.ops {
        encode_mutation_entry(op, &mut arm_bytes);
    }
    let blinding = submit.blinding.map(|blinding| blinding.of_part(Part::Primary));
    let primary = Part::Primary
        .commit(b"rtdb.data.v2/submit/", &submit.retry_key, blinding.as_ref())
        .chain_update(&arm_bytes)
        .finalize()
        .into();
    (Commitments { premises: streamed_premises(submit), primary }, arm_bytes)
}

/// The commitment to the guards of `submit`, none where it has none. Each guard is hashed as it is written.
fn streamed_premises(submit: &Submit) -> Option<Digest> {
    if submit.guards.is_empty() { return None; }
    let blinding = submit.blinding.map(|blinding| blinding.of_part(Part::Premises));
    let mut hasher = Part::Premises.commit(b"rtdb.data.v2/submit/", &submit.retry_key, blinding.as_ref());
    let mut scratch = Vec::with_capacity(128);
    for guard in &submit.guards {
        scratch.clear();
        encode_guard_entry(guard, &mut scratch);
        hasher.update(&scratch);
    }
    Some(hasher.finalize().into())
}

#[inline]
fn len_delimited(tag: u32, payload_len: usize) -> usize {
    prost::encoding::key_len(tag) + prost::encoding::encoded_len_varint(payload_len as u64) + payload_len
}

#[inline]
fn varint_field_len(tag: u32, value: u64) -> usize {
    prost::encoding::key_len(tag) + prost::encoding::encoded_len_varint(value)
}

#[inline]
fn fixed64_field_len(tag: u32) -> usize {
    prost::encoding::key_len(tag) + 8
}

#[inline]
fn write_sized_submessage(tag: u32, payload_len: usize, out: &mut Vec<u8>) {
    prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, out);
    prost::encoding::encode_varint(payload_len as u64, out);
}

#[inline]
fn table_encoded_len(table: &rtdb_schema::model::TableName) -> usize {
    len_delimited(1, table.schema.len()) + len_delimited(2, table.name.len())
}

#[inline]
fn instant_encoded_len(instant: rtdb_submit::submit::Instant) -> usize {
    match instant {
        rtdb_submit::submit::Instant::At(at) => varint_field_len(1, zigzag(at)),
        rtdb_submit::submit::Instant::CommitTime { plus_micros } => varint_field_len(2, zigzag(plus_micros)),
    }
}

#[inline]
fn row_key_payload_len(key: &rtdb_schema::model::PrimaryKey) -> usize {
    key.prefix.len() + key.prefix.iter().filter(|&&b| b == 0).count() + 2 + key.suffix.len()
}

fn typed_field_encoded_len(tag: u32, name: &str, value: &rtdb_schema::model::Value) -> usize {
    len_delimited(tag, len_delimited(1, name.len()) + len_delimited(2, typed_value_encoded_len(value)))
}

fn typed_value_encoded_len(value: &rtdb_schema::model::Value) -> usize {
    use rtdb_schema::model::Value;
    use step::{TypedValueKind, typed_value_field};
    match value {
        Value::Null => len_delimited(typed_value_field(TypedValueKind::Null), 0),
        Value::Bool(v) => varint_field_len(typed_value_field(TypedValueKind::Bool), u64::from(*v)),
        Value::Int64(v) => varint_field_len(typed_value_field(TypedValueKind::Int64), zigzag(*v)),
        Value::Float64(_) => fixed64_field_len(typed_value_field(TypedValueKind::Float64)),
        Value::Utf8(text) => len_delimited(typed_value_field(TypedValueKind::Utf8), text.len()),
        Value::Binary(bytes) => len_delimited(typed_value_field(TypedValueKind::Binary), bytes.len()),
        Value::Timestamp(v) => varint_field_len(typed_value_field(TypedValueKind::Timestamp), zigzag(*v)),
        Value::Id(id) => len_delimited(typed_value_field(TypedValueKind::Id), id.len()),
        Value::Vector(values) => {
            let inner = if values.is_empty() { 0 } else { len_delimited(1, values.len().saturating_mul(std::mem::size_of::<u32>())) };
            len_delimited(typed_value_field(TypedValueKind::Vector), inner)
        }
        Value::Point { .. } => len_delimited(typed_value_field(TypedValueKind::Point), fixed64_field_len(1) + fixed64_field_len(2)),
        Value::List(items) => {
            let inner: usize = items.iter().map(|item| len_delimited(1, typed_value_encoded_len(item))).sum();
            len_delimited(typed_value_field(TypedValueKind::List), inner)
        }
        Value::Struct(fields) => {
            let inner: usize = fields.iter().map(|(name, value)| typed_field_encoded_len(1, name, value)).sum();
            len_delimited(typed_value_field(TypedValueKind::Struct), inner)
        }
        Value::Decimal { scale, .. } => {
            let inner = len_delimited(1, 16) + varint_field_len(2, u64::from(*scale));
            len_delimited(typed_value_field(TypedValueKind::Decimal), inner)
        }
        Value::Geometry(wkb) => len_delimited(typed_value_field(TypedValueKind::Geometry), wkb.len()),
    }
}

fn term_encoded_len(term: &rtdb_submit::submit::Term) -> usize {
    use rtdb_submit::submit::Term;
    match term {
        Term::Value(value) => len_delimited(1, typed_value_encoded_len(value)),
        Term::CommitTime { plus_micros } => varint_field_len(2, zigzag(*plus_micros)),
        Term::CommitPosition => len_delimited(3, 0),
    }
}

fn put_row_encoded_len(row: &rtdb_submit::submit::PutRow) -> usize {
    let mut len = 0usize;
    for unit in &row.units { len += len_delimited(3, unit.len()); }
    if let Some(instant) = row.valid_from { len += len_delimited(4, instant_encoded_len(instant)); }
    if let Some(instant) = row.valid_to { len += len_delimited(5, instant_encoded_len(instant)); }
    if let Some(instant) = row.expires { len += len_delimited(6, instant_encoded_len(instant)); }
    for (name, term) in &row.columns {
        len += len_delimited(7, len_delimited(1, name.len()) + len_delimited(2, term_encoded_len(term)));
    }
    len + len_delimited(8, row_key_payload_len(&row.key))
}

fn encode_instant(instant: rtdb_submit::submit::Instant, out: &mut Vec<u8>) {
    match instant {
        rtdb_submit::submit::Instant::At(at) => encode_varint_field(1, zigzag(at), out),
        rtdb_submit::submit::Instant::CommitTime { plus_micros } => {
            encode_varint_field(2, zigzag(plus_micros), out);
        }
    }
}

fn encode_optional_instant(tag: u32, instant: Option<rtdb_submit::submit::Instant>, out: &mut Vec<u8>) {
    if let Some(instant) = instant {
        write_sized_submessage(tag, instant_encoded_len(instant), out);
        encode_instant(instant, out);
    }
}

/// A RequestArm operation whose mutation starts with its table.
fn encode_named_mutation(
    tag: u32, table: &rtdb_schema::model::TableName, out: &mut Vec<u8>, body: impl FnOnce(&mut Vec<u8>),
) {
    write_submessage(1, out, |op| write_submessage(tag, op, |buf| {
        write_sized_submessage(1, table_encoded_len(table), buf);
        encode_table(table, buf);
        body(buf);
    }))
}

pub(crate) fn encode_byte_set(tag: u32, keys: &std::collections::BTreeSet<Vec<u8>>, out: &mut Vec<u8>) {
    for key in keys { encode_bytes_field(tag, key, out); }
}

pub(crate) fn encode_versions(tag: u32, versions: &[rtdb_submit::submit::VersionAt], out: &mut Vec<u8>) {
    for version in versions { encode_length_delimited_msg(tag, &words::version_at(version), out); }
}

pub(crate) fn encode_set_global(tag: u32, key: &[u8], digest: &Digest, out: &mut Vec<u8>) {
    write_submessage(tag, out, |global| {
        encode_bytes_field(1, key, global);
        encode_bytes_field(2, digest, global);
    });
}

/// Ascending prost tag order for `PutRow`: scope_keys(3), valid_from(4), valid_to(5), expires(6), columns(7), primary_key(8).
fn encode_put_row(row: &rtdb_submit::submit::PutRow, out: &mut Vec<u8>) {
    encode_byte_set(3, &row.units, out);
    encode_optional_instant(4, row.valid_from, out);
    encode_optional_instant(5, row.valid_to, out);
    encode_optional_instant(6, row.expires, out);
    for (name, term) in &row.columns {
        let term_len = term_encoded_len(term);
        let col_len = len_delimited(1, name.len()) + len_delimited(2, term_len);
        write_sized_submessage(7, col_len, out);
        encode_bytes_field(1, name.as_bytes(), out);
        write_sized_submessage(2, term_len, out);
        encode_term(term, out);
    }
    encode_row_key(8, &row.key, out);
}

fn encode_term(term: &rtdb_submit::submit::Term, out: &mut Vec<u8>) {
    use rtdb_submit::submit::Term;
    match term {
        Term::Value(value) => {
            write_sized_submessage(1, typed_value_encoded_len(value), out);
            encode_typed_value(value, out);
        }
        Term::CommitTime { plus_micros } => encode_varint_field(2, zigzag(*plus_micros), out),
        Term::CommitPosition => encode_bytes_field(3, &[], out),
    }
}

pub(crate) fn encode_table(table: &rtdb_schema::model::TableName, out: &mut Vec<u8>) {
    encode_bytes_field(1, table.schema.as_bytes(), out);
    encode_bytes_field(2, table.name.as_bytes(), out);
}

/// Write the ordered place and opaque suffix directly into the key's byte field.
pub(crate) fn encode_row_key(tag: u32, key: &rtdb_schema::model::PrimaryKey, out: &mut Vec<u8>) {
    write_sized_submessage(tag, row_key_payload_len(key), out);
    rtdb_storage_encoding::index_key::ordered_bytes(&key.prefix, out);
    out.extend_from_slice(&key.suffix);
}

/// A `TypedValidTime`: from(1), then to(2) or unbounded(3).
pub(crate) fn encode_valid_time(valid: rtdb_schema::model::ValidTime, out: &mut Vec<u8>) {
    encode_varint_field(1, zigzag(valid.from), out);
    match valid.to {
        Some(to) => encode_varint_field(2, zigzag(to), out),
        None => encode_bytes_field(3, &[], out),
    }
}

fn encode_mutation_entry(op: &Mutation, out: &mut Vec<u8>) {
    use crate::family::kept_fields::bound_message;

    match op {
        Mutation::Put { table, row } => {
            let table_len = table_encoded_len(table);
            let row_len = put_row_encoded_len(row);
            let put_len = len_delimited(1, table_len) + len_delimited(2, row_len);
            let op_len = len_delimited(3, put_len);
            out.reserve(len_delimited(1, op_len));
            write_sized_submessage(1, op_len, out);
            write_sized_submessage(3, put_len, out);
            write_sized_submessage(1, table_len, out);
            encode_table(table, out);
            write_sized_submessage(2, row_len, out);
            encode_put_row(row, out);
        }
        Mutation::Delete { table, key, units } => {
            let table_len = table_encoded_len(table);
            let del_len = len_delimited(1, table_len)
                + units.iter().map(|u| len_delimited(4, u.len())).sum::<usize>()
                + len_delimited(5, row_key_payload_len(key));
            let op_len = len_delimited(4, del_len);
            out.reserve(len_delimited(1, op_len));
            write_sized_submessage(1, op_len, out);
            write_sized_submessage(4, del_len, out);
            write_sized_submessage(1, table_len, out);
            encode_table(table, out);
            encode_byte_set(4, units, out);
            encode_row_key(5, key, out);
        }
        Mutation::Retract { table, key, from, to, units } => encode_named_mutation(9, table, out, |retracted| {
            encode_byte_set(6, units, retracted);
            encode_length_delimited_msg(7, &bound_message(*from), retracted);
            encode_length_delimited_msg(8, &bound_message(*to), retracted);
            encode_row_key(9, key, retracted);
        }),
        Mutation::AtomicAdd(delta) => {
            let table_len = table_encoded_len(&delta.table);
            let add_len = len_delimited(1, table_len)
                + len_delimited(4, delta.column.len())
                + varint_field_len(5, zigzag(delta.delta))
                + delta.min.map_or(0, |v| varint_field_len(6, zigzag(v)))
                + delta.max.map_or(0, |v| varint_field_len(7, zigzag(v)))
                + len_delimited(13, row_key_payload_len(&delta.key));
            let op_len = len_delimited(28, add_len);
            out.reserve(len_delimited(1, op_len));
            write_sized_submessage(1, op_len, out);
            write_sized_submessage(28, add_len, out);
            write_sized_submessage(1, table_len, out);
            encode_table(&delta.table, out);
            encode_bytes_field(4, delta.column.as_bytes(), out);
            encode_varint_field(5, zigzag(delta.delta), out);
            encode_optional_varint(6, delta.min.map(zigzag), out);
            encode_optional_varint(7, delta.max.map(zigzag), out);
            encode_row_key(13, &delta.key, out);
        }
        Mutation::RequireUnique(condition) => encode_named_mutation(12, &condition.table, out, |unique| {
            encode_bytes_field(2, condition.index.as_bytes(), unique);
            for value in &condition.values { write_submessage(4, unique, |buf| encode_typed_value(value, buf)); }
            encode_bytes_field(5, &condition.partition_key, unique);
        }),
        Mutation::SetGlobal { key, value_digest } => {
            let g_len = len_delimited(1, key.len()) + len_delimited(2, value_digest.len());
            let op_len = len_delimited(17, g_len);
            out.reserve(len_delimited(1, op_len));
            write_sized_submessage(1, op_len, out);
            write_sized_submessage(17, g_len, out);
            encode_bytes_field(1, key, out);
            encode_bytes_field(2, value_digest, out);
        }
        Mutation::Erase(erase) => {
            let e_len: usize = erase.scope_keys.iter().map(|u| len_delimited(1, u.len())).sum();
            let op_len = len_delimited(6, e_len);
            out.reserve(len_delimited(1, op_len));
            write_sized_submessage(1, op_len, out);
            write_sized_submessage(6, e_len, out);
            encode_byte_set(1, &erase.scope_keys, out);
        }
        Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
        | Mutation::ActivateIndexStage(_) | Mutation::DropTable { .. } | Mutation::InstantSeries(_)
        | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_)
        | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) => {
            encode_length_delimited_msg(1, &typed::mutation(op), out);
        }
    }
}

fn encode_history_window(window: rtdb_submit::submit::HistoryWindow, out: &mut Vec<u8>) {
    typed::history_window(window).encode_raw(out);
}

/// The commitment to one arm, from a request or from the record that keeps the arm.
pub(crate) fn arm_commitment(key: &RetryIdentity, blinding: Option<&PartBlinding>, arm: &proto::RequestArm) -> Digest {
    commitment(Part::Primary, key, blinding, arm)
}

fn commit_primary_ops(key: &RetryIdentity, blinding: Option<&PartBlinding>, ops: &[Mutation]) -> Digest {
    let mut hasher = Part::Primary.commit(b"rtdb.data.v2/submit/", key, blinding);
    let mut scratch = if ops.is_empty() { Vec::new() } else { Vec::with_capacity(256) };
    for op in ops {
        scratch.clear();
        encode_mutation_entry(op, &mut scratch);
        hasher.update(&scratch);
    }
    hasher.finalize().into()
}

fn commitment(part: Part, key: &RetryIdentity, blinding: Option<&PartBlinding>, content: &impl prost::Message) -> Digest {
    let mut buf = Vec::with_capacity(content.encoded_len());
    content.encode_raw(&mut buf);
    part.commit(b"rtdb.data.v2/submit/", key, blinding).chain_update(&buf).finalize().into()
}

pub(crate) fn encode_length_delimited_msg(tag: u32, msg: &impl prost::Message, out: &mut Vec<u8>) {
    prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, out);
    prost::encoding::encode_varint(msg.encoded_len() as u64, out);
    msg.encode_raw(out);
}

/// Write the key and leave one byte for the length. Only a body of 128 bytes or more needs moving.
pub(crate) fn write_submessage(tag: u32, out: &mut Vec<u8>, write: impl FnOnce(&mut Vec<u8>)) {
    prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, out);
    let length = out.len();
    out.push(0);
    let start = out.len();
    write(out);
    let end = out.len();
    let len = (end - start) as u64;
    let extra = prost::encoding::encoded_len_varint(len) - 1;
    if extra != 0 {
        out.resize(end + extra, 0);
        out.copy_within(start..end, start + extra);
    }
    let (_, mut slot) = out.split_at_mut(length);
    prost::encoding::encode_varint(len, &mut slot);
}

/// Writes a submessage whole, or takes back every byte of it where `write` says that it did not write all.
fn try_write_submessage(tag: u32, out: &mut Vec<u8>, write: impl FnOnce(&mut Vec<u8>) -> bool) -> bool {
    let start = out.len();
    let mut complete = false;
    write_submessage(tag, out, |buf| complete = write(buf));
    out.truncate(step::written_end(start, out.len(), complete));
    complete
}

pub(crate) fn encode_optional_bytes(tag: u32, bytes: Option<&[u8]>, out: &mut Vec<u8>) {
    if let Some(bytes) = bytes {
        encode_bytes_field(tag, bytes, out);
    }
}

pub(crate) fn encode_optional_varint(tag: u32, value: Option<u64>, out: &mut Vec<u8>) {
    if let Some(value) = value {
        encode_varint_field(tag, value, out);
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

/// The same TypedValue for a mutation, a guard operand and the corresponding applied row.
fn encode_typed_value(value: &rtdb_schema::model::Value, out: &mut Vec<u8>) {
    use rtdb_schema::model::Value;
    use step::{TypedValueKind, typed_value_field};
    match value {
        Value::Null => encode_bytes_field(typed_value_field(TypedValueKind::Null), &[], out),
        Value::Bool(v) => encode_varint_field(typed_value_field(TypedValueKind::Bool), u64::from(*v), out),
        Value::Int64(v) => encode_varint_field(typed_value_field(TypedValueKind::Int64), zigzag(*v), out),
        Value::Float64(v) => prost::encoding::fixed64::encode(typed_value_field(TypedValueKind::Float64), &v.bits(), out),
        Value::Utf8(text) => encode_bytes_field(typed_value_field(TypedValueKind::Utf8), text.as_bytes(), out),
        Value::Binary(bytes) => encode_bytes_field(typed_value_field(TypedValueKind::Binary), bytes, out),
        Value::Timestamp(v) => encode_varint_field(typed_value_field(TypedValueKind::Timestamp), zigzag(*v), out),
        Value::Id(id) => encode_bytes_field(typed_value_field(TypedValueKind::Id), id, out),
        Value::Vector(values) => write_submessage(typed_value_field(TypedValueKind::Vector), out, |buf| {
            if values.is_empty() { return; }
            let bytes = values.len().saturating_mul(std::mem::size_of::<u32>());
            prost::encoding::encode_key(1, prost::encoding::WireType::LengthDelimited, buf);
            prost::encoding::encode_varint(bytes as u64, buf);
            buf.reserve(bytes);
            for item in values { buf.extend_from_slice(&item.bits().to_le_bytes()); }
        }),
        Value::Point { lon, lat } => write_submessage(typed_value_field(TypedValueKind::Point), out, |buf| {
            prost::encoding::fixed64::encode(1, &lon.bits(), buf);
            prost::encoding::fixed64::encode(2, &lat.bits(), buf);
        }),
        Value::List(items) => write_submessage(typed_value_field(TypedValueKind::List), out, |buf| {
            for item in items { write_submessage(1, buf, |nested| encode_typed_value(item, nested)); }
        }),
        Value::Struct(fields) => write_submessage(typed_value_field(TypedValueKind::Struct), out, |buf| {
            for (name, value) in fields { encode_typed_field(1, name, value, buf); }
        }),
        Value::Decimal { scale, unscaled } => write_submessage(typed_value_field(TypedValueKind::Decimal), out, |buf| {
            encode_bytes_field(1, &unscaled.to_be_bytes(), buf);
            encode_varint_field(2, u64::from(*scale), buf);
        }),
        Value::Geometry(wkb) => encode_bytes_field(typed_value_field(TypedValueKind::Geometry), wkb, out),
    }
}

pub(crate) fn encode_typed_field(tag: u32, name: &str, value: &rtdb_schema::model::Value, out: &mut Vec<u8>) {
    write_submessage(tag, out, |field| {
        encode_bytes_field(1, name.as_bytes(), field);
        write_submessage(2, field, |buf| encode_typed_value(value, buf));
    });
}

fn encode_column(col: &rtdb_read::filter::Column, out: &mut Vec<u8>) {
    use rtdb_read::filter::Column;
    let (tag, name): (u32, &[u8]) = match col {
        Column::Id => (1, &[]),
        Column::Units => (2, &[]),
        Column::ValidFrom => (3, &[]),
        Column::ValidTo => (4, &[]),
        Column::Expires => (5, &[]),
        Column::Field(name) => (6, name.as_bytes()),
    };
    encode_bytes_field(tag, name, out);
}

fn encode_valid_select(valid: rtdb_read::filter::ValidSelect, out: &mut Vec<u8>) {
    use rtdb_read::filter::ValidSelect;
    match valid {
        ValidSelect::All => encode_bytes_field(1, &[], out),
        ValidSelect::At(at) => encode_varint_field(2, zigzag(at), out),
        ValidSelect::Overlaps(valid) => write_submessage(3, out, |buf| encode_valid_time(valid, buf)),
        ValidSelect::Present(at) => encode_varint_field(4, zigzag(at), out),
    }
}

fn encode_filter_operand(
    tag: u32, column: &rtdb_read::filter::Column, values: &[rtdb_schema::model::Value], out: &mut Vec<u8>,
) {
    write_submessage(tag, out, |buf| {
        write_submessage(1, buf, |named| encode_column(column, named));
        encode_operands(2, values, buf);
    });
}

fn encode_operands(tag: u32, values: &[rtdb_schema::model::Value], out: &mut Vec<u8>) {
    for value in values { write_submessage(tag, out, |operand| encode_typed_value(value, operand)); }
}

fn encode_membership_bounds(
    lower: Option<&[rtdb_schema::model::Value]>, upper: Option<&[rtdb_schema::model::Value]>, out: &mut Vec<u8>,
) {
    if let Some(lower) = lower { write_submessage(1, out, |tuple| encode_operands(1, lower, tuple)); }
    if let Some(upper) = upper { write_submessage(2, out, |tuple| encode_operands(1, upper, tuple)); }
}

fn encode_membership_scan(
    registry: &rtdb_read::filter::MembershipRegistry, selector: Option<&rtdb_read::filter::MembershipSelector>, out: &mut Vec<u8>,
) {
    use rtdb_read::filter::MembershipSelector;
    write_submessage(1, out, |table| encode_table(&registry.table, table));
    encode_bytes_field(2, registry.index.as_bytes(), out);
    encode_bytes_field(3, &registry.partition_key, out);
    if let Some(MembershipSelector::Group(values)) = selector { encode_operands(4, values, out); }
    if let Some(valid) = registry.valid { write_submessage(6, out, |buf| encode_valid_select(valid, buf)); }
    match selector {
        Some(MembershipSelector::Prefix(values)) => write_submessage(7, out, |tuple| encode_operands(1, values, tuple)),
        Some(MembershipSelector::Range { lower, upper }) => write_submessage(8, out, |range| {
            encode_membership_bounds(lower.as_deref(), upper.as_deref(), range);
        }),
        Some(MembershipSelector::Group(_)) | None => {}
    }
    encode_bytes_field(9, registry.member_column.as_bytes(), out);
}

/// A literal is a oneof and keeps an empty byte string. An output prefix is an ordinary bytes field.
fn encode_membership_input(source: &rtdb_read::filter::KeySource, out: &mut Vec<u8>) {
    use rtdb_read::filter::KeySource;
    match source {
        KeySource::Literal(key) => encode_bytes_field(1, key, out),
        KeySource::Indexed { output_prefix, membership } => write_submessage(2, out, |scan| {
            write_submessage(1, scan, |buf| encode_membership_scan(&membership.registry, Some(&membership.selector), buf));
            if !output_prefix.is_empty() { encode_bytes_field(2, output_prefix, scan); }
        }),
        KeySource::IndexedIntervals { registry, intervals } => write_submessage(3, out, |ranges| {
            write_submessage(1, ranges, |buf| encode_membership_scan(registry, None, buf));
            for interval in intervals.iter() {
                write_submessage(2, ranges, |item| {
                    if !interval.output_prefix.is_empty() { encode_bytes_field(1, &interval.output_prefix, item); }
                    write_submessage(2, item, |bounds| {
                        encode_membership_bounds(interval.lower.as_deref(), interval.upper.as_deref(), bounds);
                    });
                });
            }
        }),
    }
}

fn try_encode_filter(filter: &rtdb_read::filter::Filter, out: &mut Vec<u8>) -> bool {
    use rtdb_read::filter::Filter;
    use std::slice::from_ref;

    match filter {
        Filter::Compare { column, op, value } => write_submessage(1, out, |buf| {
            write_submessage(1, buf, |named| encode_column(column, named));
            encode_varint_field(2, words::compare(*op) as u64, buf);
            write_submessage(3, buf, |operand| encode_typed_value(value, operand));
        }),
        Filter::In { column, values } => encode_filter_operand(2, column, values, out),
        Filter::Prefix { column, prefix } => encode_filter_operand(3, column, from_ref(prefix), out),
        Filter::IsNull(column) => write_submessage(4, out, |buf| encode_column(column, buf)),
        Filter::Contains { column, value } => encode_filter_operand(5, column, from_ref(value), out),
        Filter::Keyset { order, key, side } => write_submessage(6, out, |buf| {
            for item in order {
                write_submessage(1, buf, |ordered| {
                    write_submessage(1, ordered, |named| encode_column(&item.column, named));
                    encode_varint_field(2, u64::from(item.descending), ordered);
                });
            }
            encode_operands(2, &key.0, buf);
            encode_varint_field(3, words::side(*side) as u64, buf);
        }),
        Filter::And(filters) | Filter::Or(filters) => {
            let tag = if matches!(filter, Filter::And(_)) { 7 } else { 8 };
            return try_write_submessage(tag, out, |buf| {
                filters.iter().all(|term| try_write_submessage(1, buf, |nested| try_encode_filter(term, nested)))
            });
        }
        Filter::Not(term) => return try_write_submessage(9, out, |buf| try_encode_filter(term, buf)),
        Filter::KeyIn { union, residual } => return try_write_submessage(14, out, |buf| {
            for source in union.selectors() {
                write_submessage(1, buf, |input| encode_membership_input(source, input));
            }
            residual.as_deref().is_none_or(|term| try_write_submessage(2, buf, |nested| try_encode_filter(term, nested)))
        }),
        Filter::Spatial { .. } => return false,
    }
    true
}

/// Writes in the ascending tag order of `prost`: table(1), valid(4), filter(5), partition_in(50), partition_prefixes(51).
fn encode_predicate_raw(predicate: &rtdb_read::filter::Predicate, out: &mut Vec<u8>) -> bool {
    write_submessage(1, out, |buf| encode_table(&predicate.table, buf));
    write_submessage(4, out, |buf| encode_valid_select(predicate.valid, buf));
    if let Some(filter) = &predicate.filter && !try_write_submessage(5, out, |buf| try_encode_filter(filter, buf)) {
        return false;
    }
    encode_byte_set(50, &predicate.partition_in, out);
    encode_byte_set(51, &predicate.partition_prefixes, out);
    true
}

/// Encodes one `RequestPremises.guards` repeated element (tag 1) directly into `out`,
/// avoiding intermediate `proto::TypedGuard` / `proto::Predicate` allocations on the hot path.
fn encode_guard_entry(guard: &rtdb_submit::submit::Guard, out: &mut Vec<u8>) {
    use rtdb_submit::submit::{GlobalRef, Guard};
    // The scratch buffer is reused for the whole guard list. Most point guards fit in 64 bytes.
    out.reserve(64);
    let streamed = try_write_submessage(1, out, |kind| match guard {
        Guard::Unchanged { predicate, since } => try_write_submessage(1, kind, |unchanged| {
            let complete = try_write_submessage(1, unchanged, |buf| encode_predicate_raw(predicate, buf));
            encode_varint_field(2, *since, unchanged);
            complete
        }),
        Guard::Absent { predicate } => try_write_submessage(2, kind, |buf| encode_predicate_raw(predicate, buf)),
        Guard::Witnessed { sealed } => {
            encode_bytes_field(3, sealed, kind);
            true
        }
        Guard::Global { record, generation } => {
            write_submessage(6, kind, |global| {
                match record {
                    GlobalRef::Definition(table) => write_submessage(1, global, |name| encode_table(table, name)),
                    GlobalRef::Named(key) => encode_bytes_field(2, key, global),
                }
                encode_varint_field(3, generation.0, global);
            });
            true
        }
        Guard::Query(witness) => {
            write_submessage(7, kind, |query| {
                encode_bytes_field(1, &witness.sealed, query);
                encode_bytes_field(2, &witness.recipe, query);
            });
            true
        }
    });
    if !streamed {
        encode_length_delimited_msg(1, &typed::guard(guard), out);
    }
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
        if submission.parts_stand() { Ok(submission) } else { Err(invalid_record()) }
    }

    /// Whether the parts that the record names may stand together.
    fn parts_stand(&self) -> bool {
        crate::model::counter_actor_matches(self.submit.adds_owner_counters(), self.counter_actor.is_some())
            && step::intent_stands(self.publication_intent.is_some(), self.publication_manifest.is_some())
            && step::arm_fields(self.answered.kept(), self.primary.is_some(), self.blinding.is_some())
    }

    /// What a record keeps of the submission of `adapter` once it is answered as `answered`.
    fn of_adapter<Work, Replay, S: std::borrow::Borrow<Submit>>(
        adapter: &AdapterSubmission<Work, Replay, S>, answered: Answered, precomputed: Option<&Commitments>,
    ) -> Self {
        let submit = adapter.submit.borrow();
        let KeptParts { premises, primary, blinding, ops } = KeptParts::of(submit, answered, precomputed);
        Self {
            principal: adapter.principal,
            expected_incarnation: adapter.expected_incarnation,
            counter_actor: kept_actor(adapter.counter_actor, ops),
            publication_manifest: adapter.publication_manifest,
            publication_intent: adapter.publication_intent,
            answered,
            premises,
            primary,
            blinding,
            submit: Submit {
                blinding: None,
                database_id: submit.database_id,
                retry_key: submit.retry_key.clone(),
                guards: Vec::new(),
                ops: ops.to_vec(),
                within: submit.within,
            },
        }
    }

    fn fields(&self) -> SubmissionFields<'_> {
        SubmissionFields {
            principal: &self.principal,
            database_id: &self.submit.database_id,
            retry_key: &self.submit.retry_key,
            within: self.submit.within,
            counter_actor: self.counter_actor,
            expected_incarnation: self.expected_incarnation,
            publication_manifest: self.publication_manifest.as_ref(),
            publication_intent: self.publication_intent.as_ref(),
            premises: self.premises.as_ref(),
            primary: self.primary.as_ref(),
            answered: self.answered,
            ops: &self.submit.ops,
            blinding: self.blinding.as_ref(),
        }
    }
}

/// What a record keeps of the parts of a submission under its answer: the commitments to those it withholds, and the
/// mutations of a kept arm with their blinding.
struct KeptParts<'a> {
    premises: Option<Digest>,
    primary: Option<Digest>,
    blinding: Option<PartBlinding>,
    ops: &'a [Mutation],
}

impl<'a> KeptParts<'a> {
    fn of(submit: &'a Submit, answered: Answered, precomputed: Option<&Commitments>) -> Self {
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
        Self {
            premises, primary,
            blinding: step::kept_part(kept, blinding(Part::Primary)),
            ops: if kept { &submit.ops } else { &[] },
        }
    }
}

/// The fields of a `RecordedSubmission` message, borrowed from the request or from the record that holds them.
struct SubmissionFields<'a> {
    principal: &'a [u8; 32],
    database_id: &'a [u8; 32],
    retry_key: &'a RetryIdentity,
    within: Option<rtdb_submit::submit::HistoryWindow>,
    counter_actor: Option<CounterActor>,
    expected_incarnation: Option<DatabaseIncarnation>,
    publication_manifest: Option<&'a Digest>,
    publication_intent: Option<&'a Digest>,
    premises: Option<&'a Digest>,
    primary: Option<&'a Digest>,
    answered: Answered,
    ops: &'a [Mutation],
    blinding: Option<&'a PartBlinding>,
}

impl SubmissionFields<'_> {
    /// Writes in the ascending tag order of `prost`: 1 principal, 2 database_id, 3 retry_key, 4 within, 5 counter_actor,
    /// 7 expected_incarnation, 8 publication_manifest, 9 publication_intent, 10 premises, 11 primary, 13/15 kept, 17 blinding.
    fn write(&self, arm: Option<&[u8]>, out: &mut Vec<u8>) {
        encode_bytes_field(1, self.principal, out);
        encode_bytes_field(2, self.database_id, out);
        encode_bytes_field(3, self.retry_key.as_bytes(), out);
        if let Some(within) = self.within {
            write_submessage(4, out, |buf| encode_history_window(within, buf));
        }
        encode_optional_bytes(5, self.counter_actor.map(CounterActor::digest).as_ref().map(<[u8; 32]>::as_slice), out);
        encode_optional_bytes(7, self.expected_incarnation.map(|value| value.bytes()).as_ref().map(<[u8; 24]>::as_slice), out);
        encode_optional_bytes(8, self.publication_manifest.map(<[u8; 32]>::as_slice), out);
        encode_optional_bytes(9, self.publication_intent.map(<[u8; 32]>::as_slice), out);
        encode_optional_bytes(10, self.premises.map(<[u8; 32]>::as_slice), out);
        encode_optional_bytes(11, self.primary.map(<[u8; 32]>::as_slice), out);
        if let Some(tag) = self.answered.arm_field() {
            self.write_arm(tag, arm, out);
        }
        encode_optional_bytes(17, self.blinding.map(|blinding| blinding.expose().as_slice()), out);
    }

    /// The kept arm, from its encoded bytes where the caller holds them.
    fn write_arm(&self, tag: u32, arm: Option<&[u8]>, out: &mut Vec<u8>) {
        match arm {
            Some(bytes) => encode_bytes_field(tag, bytes, out),
            None => write_submessage(tag, out, |buf| {
                for op in self.ops {
                    encode_mutation_entry(op, buf);
                }
            }),
        }
    }

    fn record(&self, key: &RetryIdentity, anchor: Place, arm: Option<&[u8]>) -> RecordedRequest {
        let kept = if self.answered.kept() { arm.map_or(0, <[u8]>::len) } else { 0 };
        let mut payload = Vec::with_capacity(192usize.saturating_add(kept));
        encode_bytes_field(1, key.as_bytes(), &mut payload);
        write_submessage(3, &mut payload, |out| self.write(arm, out));
        RecordedRequest(bind_place(payload, anchor))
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

/// A new record owns its selected body. Checking an opened record borrows that body.
/// Both write the request's retry identity straight into the envelope.
struct RecordFields<'key, B> {
    key: &'key RetryIdentity,
    anchor: Place,
    body: B,
}

impl<B: std::borrow::Borrow<Body>> RecordFields<'_, B> {
    fn encode_with_arm(&self, precomputed_arm: Option<&[u8]>) -> RecordedRequest {
        match self.body.borrow() {
            Body::Typed(submission) => submission.fields().record(&self.key, self.anchor, precomputed_arm),
            Body::Native(commitment) => {
                let mut payload = Vec::with_capacity(self.key.as_bytes().len() + 40);
                encode_bytes_field(1, self.key.as_bytes(), &mut payload);
                encode_bytes_field(2, commitment, &mut payload);
                RecordedRequest(bind_place(payload, self.anchor))
            }
        }
    }

    fn encode(&self) -> RecordedRequest { self.encode_with_arm(None) }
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
    fn of<'key, Work, Replay, S: std::borrow::Borrow<Submit>>(
        request: &'key GuardedWrite<Work, Replay, S>, canonical: Option<&CanonicalRequest>, answered: Answered,
        precomputed: Option<&Commitments>,
    ) -> Result<RecordFields<'key, Body>> {
        Ok(RecordFields {
            key: &request.key, anchor: request.anchor,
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
            Some(adapter) => Body::Typed(Box::new(RecordedSubmission::of_adapter(adapter, answered, precomputed))),
        })
    }

    fn encode(&self) -> RecordedRequest {
        RecordFields { key: &self.key, anchor: self.anchor, body: &self.body }.encode()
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

    /// Encodes the `RecordedRequest` for an adapter submission directly from `&GuardedWrite`
    /// without constructing an intermediate [`RecordedSubmission`] or cloning `submit.ops`.
    /// Returns `(encoded_request, has_premises)`.
    pub fn encode_adapter_direct<Work, Replay, S: std::borrow::Borrow<Submit>>(
        request: &GuardedWrite<Work, Replay, S>,
        answered: Answered,
        precomputed: Option<&Commitments>,
        arm_bytes: Option<&[u8]>,
    ) -> Result<(Self, bool)> {
        let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
        let submit = adapter.submit.borrow();
        let KeptParts { premises, primary, blinding, ops } = KeptParts::of(submit, answered, precomputed);
        let fields = SubmissionFields {
            principal: &adapter.principal,
            database_id: &submit.database_id,
            retry_key: &submit.retry_key,
            within: submit.within,
            counter_actor: kept_actor(adapter.counter_actor, ops),
            expected_incarnation: adapter.expected_incarnation,
            publication_manifest: adapter.publication_manifest.as_ref(),
            publication_intent: adapter.publication_intent.as_ref(),
            premises: premises.as_ref(),
            primary: primary.as_ref(),
            answered,
            ops,
            blinding: blinding.as_ref(),
        };
        Ok((fields.record(&request.key, request.anchor, arm_bytes), premises.is_some()))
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
    fn short_messages_start_at_their_final_offset_and_long_lengths_expand_canonically() {
        for size in [0, 1, 126, 127, 128, 16_383, 16_384] {
            for tag in [1, 15, 16, 51, 2048] {
                let body = vec![0xac; size];
                let prefix = [0x12, 0x00];
                let mut expected = prefix.to_vec();
                encode_bytes_field(tag, &body, &mut expected);
                let mut out = Vec::with_capacity(expected.len());
                out.extend_from_slice(&prefix);
                write_submessage(tag, &mut out, |buf| {
                    if size < 128 { assert_eq!(buf.len() + size, expected.len()); }
                    buf.extend_from_slice(&body);
                });
                assert_eq!(out, expected);
                assert!(!try_write_submessage(tag, &mut out, |buf| {
                    write_submessage(1, buf, |nested| nested.extend_from_slice(&body));
                    false
                }));
                assert_eq!(out, expected);
            }
        }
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
    fn borrowed_guards_match_prost_across_nested_filters_and_witness_lengths() {
        use rtdb_read::filter::{Column, Filter, KeyInputs, KeySource, Keyset, KeysetSide, OrderKey, Predicate, ValidSelect};
        use rtdb_read::{query::SpatialArea, query_witness::QueryWitness};
        use rtdb_schema::model::{F64, Value};

        let table = TableName::new("app", "records").unwrap();
        let predicate = |filter| Predicate {
            table: table.clone(),
            partition_in: [vec![0, 3], vec![3]].into(),
            partition_prefixes: [vec![]].into(),
            valid: ValidSelect::Present(i64::MIN),
            filter: Some(filter),
        };
        let equal = |guard| {
            let mut actual = vec![0x42, 0];
            let mut expected = actual.clone();
            encode_length_delimited_msg(1, &typed::guard(&guard), &mut expected);
            encode_guard_entry(&guard, &mut actual);
            assert_eq!(actual, expected);
        };
        for side in [KeysetSide::After, KeysetSide::Through] {
            let filter = Filter::And(vec![
                Filter::In { column: Column::Id, values: vec![] },
                Filter::Prefix { column: Column::Id, prefix: Value::Id(vec![0, 2]) },
                Filter::Or(vec![
                    Filter::Contains { column: Column::Units, value: Value::Binary(vec![1; 255]) },
                    Filter::Not(Box::new(Filter::IsNull(Column::Expires))),
                    Filter::In { column: Column::Field("n".into()), values: vec![Value::Null, Value::Int64(0)] },
                ]),
                Filter::KeyIn {
                    union: KeyInputs::new([vec![], vec![7; 128]].map(KeySource::Literal)).unwrap(),
                    residual: Some(Box::new(Filter::Keyset {
                        order: vec![
                            OrderKey { column: Column::ValidFrom, descending: false },
                            OrderKey { column: Column::ValidTo, descending: true },
                        ],
                        key: Keyset(vec![Value::Timestamp(-1), Value::Null, Value::Id(vec![4])]),
                        side,
                    })),
                },
            ]);
            assert!(try_encode_filter(&filter, &mut Vec::new()));
            equal(Guard::Unchanged { predicate: predicate(filter), since: 0 });
        }
        let spatial = Filter::Or(vec![
            Filter::IsNull(Column::Expires),
            Filter::Spatial { column: "pt".into(), area: SpatialArea::Knn { lon: F64(-0.0), lat: F64(1.0) } },
        ]);
        let mut scratch = vec![0x42, 0];
        assert!(!try_encode_filter(&spatial, &mut scratch));
        assert_eq!(scratch, [0x42, 0]);
        equal(Guard::Absent { predicate: predicate(spatial) });
        equal(Guard::Global { record: GlobalRef::Definition(table), generation: Version(0) });
        equal(Guard::Global { record: GlobalRef::Named(vec![]), generation: Version(u64::MAX) });
        for len in [0, 1, 126, 128, 16_384] {
            equal(Guard::Witnessed { sealed: vec![1; len] });
            equal(Guard::Query(QueryWitness { sealed: vec![2; len], recipe: vec![3; len] }));
        }
    }

    #[test]
    fn indexed_guards_keep_empty_literals_optional_bounds_and_every_interval_in_wire_order() {
        use rtdb_read::filter::{
            Column, Filter, IndexedMembership, KeyInputs, KeySource, MembershipInterval, MembershipIntervalSet,
            MembershipRegistry, MembershipSelector, Predicate, ValidSelect,
        };
        use rtdb_schema::model::Value;
        let registry = |valid| MembershipRegistry {
            table: TableName::new("app", "registry").unwrap(), index: "by_rank".into(),
            partition_key: Vec::new(), valid, member_column: "destination".into(),
        };
        let scan = |output_prefix, selector| KeySource::Indexed {
            output_prefix, membership: IndexedMembership { registry: registry(Some(ValidSelect::At(0))), selector },
        };
        let intervals = MembershipIntervalSet::new(vec![
            MembershipInterval { output_prefix: Vec::new(), lower: None, upper: Some(vec![Value::Int64(3)]) },
            MembershipInterval { output_prefix: vec![0, 7], lower: Some(vec![Value::Int64(4)]), upper: None },
        ]).unwrap();
        let union = KeyInputs::new([
            scan(Vec::new(), MembershipSelector::Group(vec![Value::Null, Value::Binary(vec![4; 512])])),
            scan(vec![1, 0], MembershipSelector::Prefix(vec![Value::Int64(-4)])),
            KeySource::Literal(Vec::new()),
            scan(Vec::new(), MembershipSelector::Range { lower: Some(vec![]), upper: Some(vec![Value::Int64(9)]) }),
            KeySource::IndexedIntervals { registry: registry(None), intervals },
        ]).unwrap();
        let filter = Filter::KeyIn { union, residual: Some(Box::new(Filter::IsNull(Column::Expires))) };
        assert!(try_encode_filter(&filter, &mut Vec::new()));
        let guard = Guard::Unchanged {
            predicate: Predicate {
                table: TableName::new("app", "records").unwrap(), partition_in: Default::default(),
                partition_prefixes: Default::default(), valid: ValidSelect::All, filter: Some(filter),
            },
            since: 128,
        };
        let mut actual = vec![0x42];
        let mut expected = actual.clone();
        encode_length_delimited_msg(1, &typed::guard(&guard), &mut expected);
        encode_guard_entry(&guard, &mut actual);
        assert_eq!(actual, expected);
    }

    #[test]
    fn packed_vectors_cross_each_length_boundary_without_changing_their_bits() {
        use rtdb_schema::model::{F32, Value};

        for count in [0, 1, 31, 32, 4095, 4096] {
            let components = [F32(-0.0), F32::of_bits(0x7fc0_0001), F32(1.5)];
            let value = Value::Vector(components.into_iter().cycle().take(count).collect());
            let mut bytes = vec![0x42];
            encode_typed_value(&value, &mut bytes);
            let mut expected = vec![0x42];
            typed::value(&value).encode_raw(&mut expected);
            assert_eq!(bytes, expected, "{count} components");
        }
    }

    #[test]
    fn streamed_mutations_preserve_bounds_scope_order_and_optional_zeroes() {
        use rtdb_schema::model::{PrimaryKey, Value};
        use rtdb_submit::submit::{AtomicAdd, Blinding, EraseScope, Instant, UniqueCondition};
        use std::collections::BTreeSet;

        let table = TableName::new("app", "orders").unwrap();
        let key = PrimaryKey { prefix: vec![1, 0, 0, 2], suffix: vec![0, 255] };
        let units = BTreeSet::from([vec![7; 128], vec![7], vec![1, 0]]);
        let submit = Submit {
            blinding: Some(Blinding::new([0xab; 32])),
            database_id: [1; 32],
            retry_key: RetryIdentity::perpetual([9; 16]).unwrap(),
            guards: vec![],
            ops: vec![
                Mutation::Delete { table: table.clone(), key: key.clone(), units: units.clone() },
                Mutation::Retract {
                    table: table.clone(), key: key.clone(), units: units.clone(),
                    from: Some(Instant::At(i64::MIN)), to: Some(Instant::CommitTime { plus_micros: 0 }),
                },
                Mutation::Retract {
                    table: table.clone(), key: key.clone(), units: BTreeSet::new(), from: None, to: None,
                },
                Mutation::AtomicAdd(AtomicAdd {
                    table: table.clone(), key: key.clone(), column: "n".into(), delta: 0, min: Some(0), max: None,
                }),
                Mutation::AtomicAdd(AtomicAdd {
                    table: table.clone(), key, column: "n".into(), delta: i64::MIN, min: None, max: Some(i64::MAX),
                }),
                Mutation::RequireUnique(UniqueCondition {
                    table, index: "by_pair".into(), partition_key: vec![4, 0],
                    values: vec![Value::Null, Value::List(vec![Value::Bool(false), Value::Int64(3)])],
                }),
                Mutation::SetGlobal { key: vec![2; 255], value_digest: [0; 32] },
                Mutation::Erase(EraseScope { scope_keys: units }),
            ],
            within: None,
        };
        let (parts, bytes) = commitments_and_arm(&submit);
        let expected = typed::primary_arm(&submit);
        let blinding = submit.blinding.map(|blinding| blinding.of_part(Part::Primary));
        assert_eq!(bytes, expected.encode_to_vec());
        assert_eq!(parts.primary, arm_commitment(&submit.retry_key, blinding.as_ref(), &expected));
        assert_eq!(parts.primary, commit_primary_ops(&submit.retry_key, blinding.as_ref(), &submit.ops));
    }

    #[test]
    fn streaming_put_arm_and_recorded_submission_match_prost_byte_for_byte() {
        use rtdb_schema::model::{F32, F64, PrimaryKey, Value};
        use rtdb_submit::submit::{Blinding, HistoryWindow, Instant, PutRow, Term};
        use std::collections::{BTreeMap, BTreeSet};

        let table = TableName::new("app", "orders").unwrap();
        let put = Mutation::Put {
            table: table.clone(),
            row: PutRow {
                key: PrimaryKey { prefix: b"tenant\0a".to_vec(), suffix: b"order\0\xff".to_vec() },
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
                    ("k_data".into(), Term::Value(Value::Struct(BTreeMap::from([
                        ("items".into(), Value::List(vec![
                            Value::Point { lon: F64(-0.0), lat: F64(0.0) },
                            Value::Decimal { scale: 0, unscaled: -129 },
                            Value::Vector(vec![F32(-0.0), F32::of_bits(0x7fc0_0001)]),
                        ])),
                        ("empty".into(), Value::Vector(Vec::new())),
                        ("geometry".into(), Value::Geometry(vec![0, 0xff])),
                    ])))),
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
            let fields = Recorded::of(&req, None, answered, Some(&parts)).unwrap();
            assert!(std::ptr::eq(fields.key, &req.key));
            let direct = RecordedRequest::encode_adapter_direct(&req, answered, Some(&parts), Some(&arm_bytes)).unwrap().0;
            assert_eq!(fields.encode_with_arm(Some(&arm_bytes)), direct);
            let direct_no_arm = fields.encode();
            let prost_bytes = {
                use proto::recorded_request::Body as Wire;
                let Body::Typed(ref sub) = fields.body else { unreachable!() };
                let payload = proto::RecordedRequest {
                    key: Some(fields.key.as_bytes().to_vec()),
                    body: Some(Wire::Submission(sub.message())),
                }.encode_to_vec();
                RecordedRequest(bind_place(payload, fields.anchor))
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
        for anchor in [Place::Home, Place::At([1, 2, 3, 4])] {
            request.anchor = anchor;
            let canonical = request.canonical_request().unwrap();
            let fields = Recorded::of(&request, Some(&canonical), Answered::Refused, None).unwrap();
            assert!(std::ptr::eq(fields.key, &request.key));
            let digest = Sha256::new_with_prefix(NATIVE_COMMITMENT).chain_update(canonical.as_bytes()).finalize();
            let message = proto::RecordedRequest {
                key: Some(request.key.as_bytes().to_vec()),
                body: Some(proto::recorded_request::Body::Native(digest.to_vec())),
            };
            let encoded = fields.encode();
            assert_eq!(encoded, RecordedRequest(bind_place(message.encode_to_vec(), anchor)));
            assert_eq!(encoded.decode().unwrap().encode(), encoded);
        }
        request.anchor = Place::Home;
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

    #[test]
    fn exact_length_put_encoding_matches_prost_across_values_and_large_rows() {
        use rtdb_schema::model::{PrimaryKey, TableName, Value};
        use rtdb_submit::submit::{Instant, PutRow, Term};
        use std::collections::{BTreeMap, BTreeSet};

        let mut columns = BTreeMap::new();
        columns.insert("a_null".into(), Term::Value(Value::Null));
        columns.insert("b_bool".into(), Term::Value(Value::Bool(true)));
        columns.insert("c_int".into(), Term::Value(Value::Int64(-999_999)));
        columns.insert("d_text".into(), Term::Value(Value::Utf8("x".repeat(220))));
        columns.insert("e_bin".into(), Term::Value(Value::Binary([0u8, 1, 2, 0, 255].repeat(40))));
        columns.insert("f_ts".into(), Term::Value(Value::Timestamp(1_700_000_000_000)));
        columns.insert("g_id".into(), Term::Value(Value::Id(b"entity-1".to_vec())));
        columns.insert("h_dec".into(), Term::Value(Value::Decimal { scale: 4, unscaled: -123_456 }));
        columns.insert("i_list".into(), Term::Value(Value::List(vec![Value::Int64(1), Value::Utf8("hello".into())])));
        columns.insert("j_struct".into(), Term::Value(Value::Struct(BTreeMap::from([("k".into(), Value::Bool(false))]))));
        columns.insert("k_geom".into(), Term::Value(Value::Geometry(vec![1, 2, 3, 4])));
        columns.insert("l_commit_time".into(), Term::CommitTime { plus_micros: -42 });
        columns.insert("m_commit_pos".into(), Term::CommitPosition);

        let op = Mutation::Put {
            table: TableName::new("app", "records").unwrap(),
            row: PutRow {
                key: PrimaryKey { prefix: vec![0, 7, 0, 9], suffix: b"row-key-suffix".to_vec() },
                units: BTreeSet::from([b"unit-a".to_vec(), b"unit-b".to_vec()]),
                valid_from: Some(Instant::At(100)),
                valid_to: Some(Instant::CommitTime { plus_micros: 500 }),
                expires: Some(Instant::CommitTime { plus_micros: 1000 }),
                columns,
            },
        };

        let mut fast = Vec::new();
        encode_mutation_entry(&op, &mut fast);
        let mut expected = Vec::new();
        encode_length_delimited_msg(1, &typed::mutation(&op), &mut expected);
        assert_eq!(fast, expected);
    }
}
