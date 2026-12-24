//! Which bytes of a decision its commitment hashes, and in which order.
//!
//! Every function here states the exact bytes it appends. The `*_layout` functions are those of Lean
//! `RTDB.Transaction.DecisionEncoding`, which proves that no two decisions share a string, and the link area
//! `decision_encoding` compares the two. The Verus area is `decision_encoding`.
//!
//! Every part is taken apart by a pattern that names all its fields, never with `..`, so a field added to one does not
//! compile until it is written here and in the grammar.

#![allow(unexpected_cfgs)]

use crate::fence::{FenceId, FenceKey, FenceLineage, FenceNamespace, FenceState, FenceValue};
use crate::model::TableName;
use crate::submit::{
    AddResult, BoundGroup, Branch, DeadlineMinimumArm, Evidence, Key, RowDeadlineAddress, RowDeadlineCancelled, RowDeadlineEdited, TypedValue,
};
use rtdb_history::row_deadline::Armed;
use rtdb_value::{coord::{DatabaseId, Version}, framing::Framing, hash::Digest, hashing::Hashing, id::TableRef};
use super::leaf;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::hashing::sha256;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::framing::{
    all, count_layout, each, each_push, framed_layout, half, half_binds, joined_layout, joined_push, many_layout, option_layout,
    tagged_layout, word,
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// The kind of a recorded refusal. The commitment binds the kind. The details a refusal's reason adds to it, such as the
/// bound a capacity refusal names, are not bound.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
pub enum RefusalClass {
    OutsideEarly,
    OutsideLate,
    ClockExhausted,
    Capacity,
    Fence,
    SourcesRetired,
}

/// A recorded outcome, as its commitment binds it. The frame header beside the commitment signs the cut and its time.
pub enum Outcome<'a> {
    /// `Evidence::Applied` with the encoded write admission the decision committed.
    Applied { evidence: &'a Evidence, admission: Option<&'a [u8]> },
    Refused(RefusalClass),
}

/// What the commitment binds besides the receipt key and the outcome.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Eq, PartialEq))]
pub struct Binding {
    /// Drawn at random by the writer. Whoever knows it can test guesses of an erased outcome.
    pub salt: [u8; 32],
    /// The digest of the wire request that was decided. The caller computes the same digest of what it sent
    /// (`rtdb_adapter_api::evidence::request`).
    pub request: Digest,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
/// The first byte of a value, which says what follows it.
// lean-link: decision_encoding
pub enum ValueKind {
    Null, Bool, Int64, Float64, Utf8, Binary, Timestamp, Id, Vector, Point, List, Struct, Decimal, Geometry,
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.Leaf.tag
pub open spec fn kind_layout(kind: ValueKind) -> u8 {
    match kind {
        ValueKind::Null => 0u8,
        ValueKind::Bool => 1u8,
        ValueKind::Int64 => 2u8,
        ValueKind::Float64 => 3u8,
        ValueKind::Utf8 => 4u8,
        ValueKind::Binary => 5u8,
        ValueKind::Timestamp => 6u8,
        ValueKind::Id => 7u8,
        ValueKind::Vector => 8u8,
        ValueKind::Point => 9u8,
        ValueKind::List => 10u8,
        ValueKind::Struct => 11u8,
        ValueKind::Decimal => 12u8,
        ValueKind::Geometry => 13u8,
    }
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.Fields.enc
pub open spec fn field_layout(name: Seq<u8>, value: Seq<u8>) -> Seq<u8> {
    framed_layout(name) + value
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.address
pub open spec fn address_layout(schema: Seq<u8>, table: Seq<u8>, key: Seq<u8>, role: Seq<u8>) -> Seq<u8> {
    framed_layout(schema) + framed_layout(table) + framed_layout(key) + framed_layout(role)
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.group
pub open spec fn group_layout(schema: Seq<u8>, table: Seq<u8>, index: Seq<u8>, scope: Seq<Seq<u8>>) -> Seq<u8> {
    framed_layout(schema) + framed_layout(table) + framed_layout(index) + many_layout(scope)
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.deadline
pub open spec fn deadline_layout(ordinal: Seq<u8>, address: Seq<u8>, armed: Option<Seq<u8>>, minimum: u8) -> Seq<u8> {
    ordinal + address + option_layout(armed) + seq![minimum]
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.cancelled
pub open spec fn cancelled_layout(ordinal: Seq<u8>, address: Seq<u8>, armed: Seq<u8>) -> Seq<u8> {
    ordinal + address + armed
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.applied
pub open spec fn applied_layout(
    batch: Seq<u8>, adds: Seq<Seq<u8>>, condition_adds: Seq<Seq<u8>>, row_deadlines: Seq<Seq<u8>>, cancelled: Seq<Seq<u8>>,
    erasures: Seq<Seq<u8>>, fit_denials: Seq<Seq<u8>>, fences: Seq<Seq<u8>>, admission: Option<Seq<u8>>,
) -> Seq<u8> {
    tagged_layout(1u8, batch + many_layout(adds) + many_layout(condition_adds) + many_layout(row_deadlines)
        + many_layout(cancelled) + many_layout(erasures) + many_layout(fit_denials) + many_layout(fences)
        + option_layout(admission))
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.outcome
pub open spec fn refused_layout(class: u8) -> Seq<u8> {
    tagged_layout(2u8, seq![class])
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.statement
pub open spec fn statement_layout(binding: Seq<u8>, key: Seq<u8>, outcome: Seq<u8>) -> Seq<u8> {
    binding + framed_layout(key) + outcome
}

// What each part of the production types contributes to the layouts above.

pub open spec fn class_code(class: RefusalClass) -> u8 {
    match class {
        RefusalClass::OutsideEarly => 1u8,
        RefusalClass::OutsideLate => 2u8,
        RefusalClass::ClockExhausted => 3u8,
        RefusalClass::Capacity => 4u8,
        RefusalClass::Fence => 5u8,
        RefusalClass::SourcesRetired => 6u8,
    }
}

pub open spec fn branch_code(branch: Branch) -> u8 {
    match branch { Branch::Primary => 0u8, Branch::Alternative => 1u8 }
}

pub open spec fn minimum_code(minimum: Option<DeadlineMinimumArm>) -> u8 {
    match minimum {
        None => 0u8,
        Some(DeadlineMinimumArm::Absolute) => 1u8,
        Some(DeadlineMinimumArm::CommitRelative) => 2u8,
    }
}

pub open spec fn add_bytes() -> spec_fn(AddResult) -> Seq<u8> {
    |add: AddResult| half(add.mutation_ordinal) + word(add.effective_delta as u64)
}

pub open spec fn address_bytes(address: RowDeadlineAddress) -> Seq<u8> {
    address_layout(
        leaf::text_bytes(address.key.table.schema), leaf::text_bytes(address.key.table.table), leaf::row_key_bytes(address.key.bytes),
        leaf::text_bytes(address.role),
    )
}

pub open spec fn armed_bytes(armed: Armed) -> Seq<u8> {
    word(armed.at_micros as u64) + leaf::event_bytes(armed.event_id)
}

pub open spec fn edited_bytes() -> spec_fn(RowDeadlineEdited) -> Seq<u8> {
    |edited: RowDeadlineEdited| deadline_layout(
        half(edited.mutation_ordinal), address_bytes(edited.address),
        match edited.armed { None => None, Some(armed) => Some(armed_bytes(armed)) }, minimum_code(edited.minimum_arm),
    )
}

pub open spec fn cancelled_bytes() -> spec_fn(RowDeadlineCancelled) -> Seq<u8> {
    |ended: RowDeadlineCancelled| cancelled_layout(half(ended.mutation_ordinal), address_bytes(ended.address), armed_bytes(ended.armed))
}

pub open spec fn erasure_bytes() -> spec_fn([u8; 16]) -> Seq<u8> {
    |erasure: [u8; 16]| erasure@
}

pub open spec fn fence_value(value: FenceValue) -> u64 {
    match value { FenceValue::At(at) => leaf::raised_value(at), FenceValue::Sealed => 0u64 }
}

/// A fence key's 32 bytes, those of `FenceKey::bytes`. Their number is fixed, so no length goes before them.
pub open spec fn fence_key_bytes(key: FenceKey) -> Seq<u8> {
    key.lineage.ledger.0@ + word(key.lineage.marker) + half(key.lineage.epoch) + half(key.slot)
}

pub open spec fn fence_bytes() -> spec_fn(FenceState) -> Seq<u8> {
    |state: FenceState| state.fence.namespace.0@ + fence_key_bytes(state.fence.key) + word(fence_value(state.value))
        + word(state.raised_at.0)
}

pub open spec fn single_bytes() -> spec_fn(leaf::Single) -> Seq<u8> {
    |value: leaf::Single| half(leaf::single_bits(value))
}

pub open spec fn kind_of(value: TypedValue) -> ValueKind {
    match value {
        TypedValue::Null => ValueKind::Null,
        TypedValue::Bool(_) => ValueKind::Bool,
        TypedValue::Int64(_) => ValueKind::Int64,
        TypedValue::Float64(_) => ValueKind::Float64,
        TypedValue::Utf8(_) => ValueKind::Utf8,
        TypedValue::Binary(_) => ValueKind::Binary,
        TypedValue::Timestamp(_) => ValueKind::Timestamp,
        TypedValue::Id(_) => ValueKind::Id,
        TypedValue::Vector(_) => ValueKind::Vector,
        TypedValue::Point { .. } => ValueKind::Point,
        TypedValue::List(_) => ValueKind::List,
        TypedValue::Struct(_) => ValueKind::Struct,
        TypedValue::Decimal { .. } => ValueKind::Decimal,
        TypedValue::Geometry(_) => ValueKind::Geometry,
    }
}

/// A value's bytes after its kind.
pub open spec fn payload(value: TypedValue) -> Seq<u8>
    decreases value, 0nat,
{
    match value {
        TypedValue::Null => Seq::empty(),
        TypedValue::Bool(value) => seq![if value { 1u8 } else { 0u8 }],
        TypedValue::Int64(value) => word(value as u64),
        TypedValue::Float64(value) => word(leaf::double_bits(value)),
        TypedValue::Utf8(value) => framed_layout(leaf::text_bytes(value)),
        TypedValue::Binary(value) => framed_layout(value@),
        TypedValue::Timestamp(value) => word(value as u64),
        TypedValue::Id(value) => framed_layout(value@),
        TypedValue::Vector(values) => many_layout(all(values@, single_bytes())),
        TypedValue::Point { lon, lat } => word(leaf::double_bits(lon)) + word(leaf::double_bits(lat)),
        TypedValue::List(items) => many_layout(items_bytes(items, items@.len())),
        TypedValue::Struct(fields) => many_layout(fields_bytes(fields, leaf::field_count(fields))),
        TypedValue::Decimal { scale, unscaled } =>
            seq![scale] + word(((unscaled as u128) >> 64u128) as u64) + word(unscaled as u64),
        TypedValue::Geometry(value) => framed_layout(value@),
    }
}

/// The first `n` values of a list.
pub open spec fn items_bytes(items: Vec<TypedValue>, n: nat) -> Seq<Seq<u8>>
    decreases items, n,
{
    if n == 0 || n > items@.len() {
        Seq::empty()
    } else {
        items_bytes(items, (n - 1) as nat).push(value_bytes(items@[n - 1]))
    }
}

/// The first `n` fields of a record, in the order of their names.
pub open spec fn fields_bytes(fields: leaf::Fields, n: nat) -> Seq<Seq<u8>>
    decreases fields, n,
{
    if n == 0 || n > leaf::field_count(fields) {
        Seq::empty()
    } else {
        fields_bytes(fields, (n - 1) as nat).push(
            field_layout(leaf::text_bytes(leaf::field_name(fields, n - 1)), value_bytes(leaf::field_value(fields, n - 1))),
        )
    }
}

/// A value's kind, then the rest.
pub open spec fn value_bytes(value: TypedValue) -> Seq<u8>
    decreases value, 1nat,
{
    tagged_layout(kind_layout(kind_of(value)), payload(value))
}

pub open spec fn group_bytes() -> spec_fn(BoundGroup) -> Seq<u8> {
    |group: BoundGroup| group_layout(
        leaf::text_bytes(group.table.schema), leaf::text_bytes(group.table.name), leaf::text_bytes(group.index),
        items_bytes(group.scope, group.scope@.len()),
    )
}

/// Whether the evidence is an applied batch's, the only evidence a commitment names.
pub open spec fn is_recorded(outcome: Outcome<'_>) -> bool {
    match outcome { Outcome::Applied { evidence, .. } => *evidence is Applied, Outcome::Refused(_) => true }
}

pub open spec fn outcome_bytes(outcome: Outcome<'_>) -> Seq<u8> {
    match outcome {
        Outcome::Applied { evidence, admission } => match *evidence {
            Evidence::Applied {
                head: _, branch, batch_digest, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, fences,
            } => applied_layout(
                seq![branch_code(branch)] + batch_digest@, all(adds@, add_bytes()), all(condition_adds@, add_bytes()),
                all(row_deadlines@, edited_bytes()), all(cancelled@, cancelled_bytes()), all(erasures@, erasure_bytes()),
                all(fit_denials@, group_bytes()), all(fences@, fence_bytes()),
                match admission { None => None, Some(admission) => Some(framed_layout(admission@)) },
            ),
            _ => Seq::empty(),
        },
        Outcome::Refused(class) => refused_layout(class_code(class)),
    }
}

pub open spec fn statement(binding: Binding, key: Seq<u8>, outcome: Outcome<'_>) -> Seq<u8> {
    statement_layout(binding.salt@ + binding.request@, key, outcome_bytes(outcome))
}

proof fn seq_assoc<T>(a: Seq<T>, b: Seq<T>, c: Seq<T>)
    ensures (a + b) + c == a + (b + c),
{
    assert((a + b) + c =~= a + (b + c));
}

/// Two fence keys of one encoding are one key, whatever follows them.
pub proof fn fence_key_binds(a: FenceKey, b: FenceKey, x: Seq<u8>, y: Seq<u8>)
    requires fence_key_bytes(a) + x == fence_key_bytes(b) + y,
    ensures
        a.lineage.ledger.0@ == b.lineage.ledger.0@, a.lineage.marker == b.lineage.marker,
        a.lineage.epoch == b.lineage.epoch, a.slot == b.slot, x == y, fence_key_bytes(a).len() == 32,
{
    let left = fence_key_bytes(a) + x;
    let right = fence_key_bytes(b) + y;
    assert(left.take(16) =~= a.lineage.ledger.0@ && right.take(16) =~= b.lineage.ledger.0@);
    assert(left.subrange(16, 24) =~= word(a.lineage.marker) && right.subrange(16, 24) =~= word(b.lineage.marker));
    rtdb_value::big_endian::value_bytes(a.lineage.marker);
    rtdb_value::big_endian::value_bytes(b.lineage.marker);
    assert(left.subrange(24, 28) =~= half(a.lineage.epoch) && right.subrange(24, 28) =~= half(b.lineage.epoch));
    half_binds(a.lineage.epoch, b.lineage.epoch);
    assert(left.subrange(28, 32) =~= half(a.slot) && right.subrange(28, 32) =~= half(b.slot));
    half_binds(a.slot, b.slot);
    assert(left.skip(32) =~= x && right.skip(32) =~= y);
}

proof fn items_len(items: Vec<TypedValue>, n: nat)
    requires n <= items@.len(),
    ensures items_bytes(items, n).len() == n,
    decreases n,
{
    if n > 0 { items_len(items, (n - 1) as nat); }
}

proof fn fields_len(fields: leaf::Fields, n: nat)
    requires n <= leaf::field_count(fields),
    ensures fields_bytes(fields, n).len() == n,
    decreases n,
{
    if n > 0 { fields_len(fields, (n - 1) as nat); }
}
}

impl RefusalClass {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == class_code(self)))]
    fn code(self) -> u8 {
        match self {
            Self::OutsideEarly => 1,
            Self::OutsideLate => 2,
            Self::ClockExhausted => 3,
            Self::Capacity => 4,
            Self::Fence => 5,
            Self::SourcesRetired => 6,
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, add_bytes()))))]
fn put_adds(to: &mut Framing, items: &[AddResult]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, add_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, add_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        let AddResult { mutation_ordinal, effective_delta } = &items[i];
        to.half(*mutation_ordinal);
        to.word(*effective_delta as u64);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            each_push(items@, add_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, add_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, add_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + address_bytes(*address)))]
fn put_address(to: &mut Framing, address: &RowDeadlineAddress) {
    let RowDeadlineAddress { key: Key { table: TableRef { schema, table }, bytes }, role } = address;
    to.bytes(leaf::text(schema));
    to.bytes(leaf::text(table));
    to.bytes(leaf::row_key(bytes));
    to.bytes(leaf::text(role));
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + address_bytes(*address)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + armed_bytes(*armed)))]
fn put_armed(to: &mut Framing, armed: &Armed) {
    let Armed { at_micros, event_id } = armed;
    to.word(*at_micros as u64);
    to.fixed(leaf::event(event_id));
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + armed_bytes(*armed)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + edited_bytes()(*edited)))]
fn put_edited(to: &mut Framing, edited: &RowDeadlineEdited) {
    let RowDeadlineEdited { mutation_ordinal, address, armed, minimum_arm } = edited;
    to.half(*mutation_ordinal);
    put_address(to, address);
    match armed {
        None => to.tag(0),
        Some(armed) => {
            to.tag(1);
            put_armed(to, armed);
        }
    }
    to.tag(match minimum_arm {
        None => 0,
        Some(DeadlineMinimumArm::Absolute) => 1,
        Some(DeadlineMinimumArm::CommitRelative) => 2,
    });
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + edited_bytes()(*edited)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, edited_bytes()))))]
fn put_deadlines(to: &mut Framing, items: &[RowDeadlineEdited]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, edited_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, edited_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        put_edited(to, &items[i]);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            each_push(items@, edited_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, edited_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, edited_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, cancelled_bytes()))))]
fn put_cancelled(to: &mut Framing, items: &[RowDeadlineCancelled]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, cancelled_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, cancelled_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        let RowDeadlineCancelled { mutation_ordinal, address, armed } = &items[i];
        to.half(*mutation_ordinal);
        put_address(to, address);
        put_armed(to, armed);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            each_push(items@, cancelled_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, cancelled_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, cancelled_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, erasure_bytes()))))]
fn put_erasures(to: &mut Framing, items: &[[u8; 16]]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, erasure_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, erasure_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        to.fixed(&items[i]);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            each_push(items@, erasure_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, erasure_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, erasure_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, group_bytes()))))]
fn put_groups(to: &mut Framing, items: &[BoundGroup]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, group_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, group_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        let BoundGroup { table: TableName { schema, name }, index, scope } = &items[i];
        to.bytes(leaf::text(schema));
        to.bytes(leaf::text(name));
        to.bytes(leaf::text(index));
        put_values(to, scope);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            each_push(items@, group_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, group_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, group_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, fence_bytes()))))]
fn put_fences(to: &mut Framing, items: &[FenceState]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, fence_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, fence_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        let FenceState { fence, value, raised_at: Version(raised_at) } = &items[i];
        let FenceId { namespace: FenceNamespace(namespace), key: FenceKey { lineage, slot } } = fence;
        let FenceLineage { ledger: DatabaseId(ledger), marker, epoch } = lineage;
        to.fixed(namespace);
        to.fixed(ledger);
        to.word(*marker);
        to.half(*epoch);
        to.half(*slot);
        to.word(match value { FenceValue::At(at) => leaf::raised(at), FenceValue::Sealed => 0 });
        to.word(*raised_at);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            each_push(items@, fence_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, fence_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, fence_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, single_bytes()))))]
fn put_singles(to: &mut Framing, items: &[leaf::Single]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, single_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, single_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        to.half(leaf::single(&items[i]));
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            each_push(items@, single_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, single_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, single_bytes()))); }
}

// The contract speaks of the vector, whose items are smaller than the vector itself.
#[allow(clippy::ptr_arg)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    ensures final(to)@ == old(to)@ + many_layout(items_bytes(*items, items@.len())),
    decreases *items, 1nat,
))]
fn put_values(to: &mut Framing, items: &Vec<TypedValue>) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(items_bytes(*items, 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(items_bytes(*items, i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        put_value(to, &items[i]);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            joined_push(items_bytes(*items, i as nat), value_bytes(items@[i as int]));
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(items_bytes(*items, i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        items_len(*items, items@.len());
        assert(to@ =~= old(to)@ + many_layout(items_bytes(*items, items@.len())));
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    ensures final(to)@ == old(to)@ + many_layout(fields_bytes(*fields, leaf::field_count(*fields))),
    decreases *fields, 1nat,
))]
fn put_fields(to: &mut Framing, fields: &leaf::Fields) {
    let entries = leaf::entries(fields);
    to.count(entries.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(entries@.len()) + joined_layout(fields_bytes(*fields, 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= entries@.len(),
            entries@.len() == leaf::field_count(*fields),
            forall|j: int| 0 <= j < entries@.len() ==> *(#[trigger] entries@[j]).0 == leaf::field_name(*fields, j)
                && *entries@[j].1 == leaf::field_value(*fields, j),
            to@ == old(to)@ + count_layout(entries@.len()) + joined_layout(fields_bytes(*fields, i as nat)),
        decreases entries@.len() - i,
    ))]
    while i < entries.len() {
        let entry = &entries[i];
        to.bytes(leaf::text(entry.0));
        put_value(to, entry.1);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            joined_push(
                fields_bytes(*fields, i as nat),
                field_layout(leaf::text_bytes(leaf::field_name(*fields, i as int)), value_bytes(leaf::field_value(*fields, i as int))),
            );
            assert(to@ =~= old(to)@ + count_layout(entries@.len()) + joined_layout(fields_bytes(*fields, i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        fields_len(*fields, leaf::field_count(*fields));
        assert(to@ =~= old(to)@ + many_layout(fields_bytes(*fields, leaf::field_count(*fields))));
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    ensures final(to)@ == old(to)@ + value_bytes(*value),
    decreases *value, 0nat,
))]
fn put_value(to: &mut Framing, value: &TypedValue) {
    match value {
        TypedValue::Null => to.tag(0),
        TypedValue::Bool(value) => {
            to.tag(1);
            to.tag(if *value { 1 } else { 0 });
        }
        TypedValue::Int64(value) => {
            to.tag(2);
            to.word(*value as u64);
        }
        TypedValue::Float64(value) => {
            to.tag(3);
            to.word(leaf::double(value));
        }
        TypedValue::Utf8(value) => {
            to.tag(4);
            to.bytes(leaf::text(value));
        }
        TypedValue::Binary(value) => {
            to.tag(5);
            to.bytes(value.as_slice());
        }
        TypedValue::Timestamp(value) => {
            to.tag(6);
            to.word(*value as u64);
        }
        TypedValue::Id(value) => {
            to.tag(7);
            to.bytes(value.as_slice());
        }
        TypedValue::Vector(values) => {
            to.tag(8);
            put_singles(to, values.as_slice());
        }
        TypedValue::Point { lon, lat } => {
            to.tag(9);
            to.word(leaf::double(lon));
            to.word(leaf::double(lat));
        }
        TypedValue::List(values) => {
            to.tag(10);
            put_values(to, values);
        }
        TypedValue::Struct(fields) => {
            to.tag(11);
            put_fields(to, fields);
        }
        TypedValue::Decimal { scale, unscaled } => {
            to.tag(12);
            to.tag(*scale);
            to.word(((*unscaled as u128) >> 64u128) as u64);
            to.word(*unscaled as u64);
        }
        TypedValue::Geometry(value) => {
            to.tag(13);
            to.bytes(value.as_slice());
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + value_bytes(*value)); }
}

/// The commitment itself. `None` where the evidence is not an applied batch's.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out is Some == is_recorded(*outcome),
        out matches Some(digest) ==> digest@ == sha256(domain@ + statement(*binding, key@, *outcome)),
))]
pub(super) fn commitment(domain: &[u8], binding: &Binding, key: &[u8], outcome: &Outcome<'_>) -> Option<Digest> {
    match encoding(domain, binding, key, outcome) {
        Some(bytes) => Some(Hashing::new(bytes.as_slice()).finish()),
        None => None,
    }
}

/// What the commitment hashes. `None` where the evidence is not an applied batch's.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out is Some == is_recorded(*outcome),
        out matches Some(bytes) ==> bytes@ == domain@ + statement(*binding, key@, *outcome),
))]
fn encoding(domain: &[u8], binding: &Binding, key: &[u8], outcome: &Outcome<'_>) -> Option<Vec<u8>> {
    let mut to = Framing::new(domain);
    let Binding { salt, request } = binding;
    to.fixed(salt);
    to.fixed(request);
    to.bytes(key);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost bind_bytes = binding.salt@ + binding.request@;
        let ghost key_bytes = framed_layout(key@);
        let ghost header = to@;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        seq_assoc(domain@, binding.salt@, binding.request@);
        seq_assoc(domain@, bind_bytes, key_bytes);
        assert(header == domain@ + (bind_bytes + key_bytes));
    }
    match outcome {
        Outcome::Applied { evidence, admission } => match *evidence {
            Evidence::Applied {
                head: _, branch, batch_digest, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, fences,
            } => {
                to.tag(1);
                to.tag(match branch { Branch::Primary => 0, Branch::Alternative => 1 });
                to.fixed(batch_digest);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! {
                    let ghost tag_prefix = header + seq![1u8];
                    let ghost mut body = seq![branch_code(*branch)] + batch_digest@;
                }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    seq_assoc(tag_prefix, seq![branch_code(*branch)], batch_digest@);
                    assert(to@ == tag_prefix + body);
                }
                put_adds(&mut to, adds.as_slice());
                put_adds(&mut to, condition_adds.as_slice());
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let p1 = many_layout(all(adds@, add_bytes()));
                    seq_assoc(tag_prefix, body, p1);
                    body = body + p1;
                    let p2 = many_layout(all(condition_adds@, add_bytes()));
                    seq_assoc(tag_prefix, body, p2);
                    body = body + p2;
                    assert(to@ == tag_prefix + body);
                }
                put_deadlines(&mut to, row_deadlines.as_slice());
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let part = many_layout(all(row_deadlines@, edited_bytes()));
                    seq_assoc(tag_prefix, body, part);
                    body = body + part;
                    assert(to@ == tag_prefix + body);
                }
                put_cancelled(&mut to, cancelled.as_slice());
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let part = many_layout(all(cancelled@, cancelled_bytes()));
                    seq_assoc(tag_prefix, body, part);
                    body = body + part;
                    assert(to@ == tag_prefix + body);
                }
                put_erasures(&mut to, erasures.as_slice());
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let part = many_layout(all(erasures@, erasure_bytes()));
                    seq_assoc(tag_prefix, body, part);
                    body = body + part;
                    assert(to@ == tag_prefix + body);
                }
                put_groups(&mut to, fit_denials.as_slice());
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let part = many_layout(all(fit_denials@, group_bytes()));
                    seq_assoc(tag_prefix, body, part);
                    body = body + part;
                    assert(to@ == tag_prefix + body);
                }
                put_fences(&mut to, fences.as_slice());
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let part = many_layout(all(fences@, fence_bytes()));
                    seq_assoc(tag_prefix, body, part);
                    body = body + part;
                    assert(to@ == tag_prefix + body);
                }
                match *admission {
                    None => {
                        to.tag(0);
                        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                        proof! { assert(option_layout(None) =~= seq![0u8]); }
                    }
                    Some(admission) => {
                        to.tag(1);
                        to.bytes(admission);
                        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                        proof! {
                            seq_assoc(tag_prefix + body, seq![1u8], framed_layout(admission@));
                            assert(option_layout(Some(framed_layout(admission@))) == seq![1u8] + framed_layout(admission@));
                        }
                    }
                }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let adm = match *admission { None => None, Some(admission) => Some(framed_layout(admission@)) };
                    let part = option_layout(adm);
                    seq_assoc(tag_prefix, body, part);
                    body = body + part;
                    seq_assoc(header, seq![1u8], body);
                    assert(to@ == header + outcome_bytes(*outcome));
                }
            }
            _ => return None,
        },
        Outcome::Refused(class) => {
            to.tag(2);
            to.tag(class.code());
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                seq_assoc(header, seq![2u8], seq![class_code(*class)]);
                assert(to@ == header + outcome_bytes(*outcome));
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        seq_assoc(domain@, bind_bytes + key_bytes, outcome_bytes(*outcome));
        assert(to@ == domain@ + statement(*binding, key@, *outcome));
    }
    Some(to.into_bytes())
}
