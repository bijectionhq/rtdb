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
use crate::submit::{
    AddResult, Evidence,
};
use rtdb_value::{coord::{DatabaseId, Version}, framing::Framing, hash::Digest, hashing::Hashing};
use super::leaf;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_value::hashing::sha256;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_value::framing::{
    all, count_layout, each, each_push, framed_layout, half, half_binds, joined_layout, many_layout, option_layout, tagged_layout,
    word,
};
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

/// The kind of a recorded refusal. The commitment binds the kind. The details a refusal's reason adds to it, such as the
/// bound a capacity refusal names, are not bound.
#[derive(Clone, Copy)]
#[cfg_attr(not(typed_area), derive(Debug, Eq, PartialEq))]
pub enum RefusalClass {
    OutsideEarly,
    OutsideLate,
    ClockExhausted,
    Capacity,
    Fence,
}

/// A recorded outcome, as its commitment binds it. The frame header beside the commitment signs the cut and its time.
pub enum Outcome<'a> {
    /// `Evidence::Applied` with the encoded write admission the decision committed.
    Applied { evidence: &'a Evidence, admission: Option<&'a [u8]> },
    Refused(RefusalClass),
}

/// What the commitment binds besides the receipt key and the outcome.
#[derive(Clone, Copy)]
#[cfg_attr(not(typed_area), derive(Eq, PartialEq))]
pub struct Binding {
    /// Drawn at random by the writer. Whoever knows it can test guesses of an erased outcome.
    pub salt: [u8; 32],
    /// The digest of the wire request that was decided. The caller computes the same digest of what it sent
    /// (`rtdb_adapter_api::evidence::request`).
    pub request: Digest,
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.applied
pub open spec fn applied_layout(
    batch: Seq<u8>, adds: Seq<Seq<u8>>,
    erasures: Seq<Seq<u8>>, fences: Seq<Seq<u8>>, admission: Option<Seq<u8>>,
) -> Seq<u8> {
    tagged_layout(1u8, batch + many_layout(adds)
        + many_layout(erasures) + many_layout(fences)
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
    }
}

pub open spec fn add_bytes() -> spec_fn(AddResult) -> Seq<u8> {
    |add: AddResult| half(add.mutation_ordinal) + word(add.effective_delta as u64)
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

/// Whether the evidence is an applied batch's, the only evidence a commitment names.
pub open spec fn is_recorded(outcome: Outcome<'_>) -> bool {
    match outcome { Outcome::Applied { evidence, .. } => *evidence is Applied, Outcome::Refused(_) => true }
}

pub open spec fn outcome_bytes(outcome: Outcome<'_>) -> Seq<u8> {
    match outcome {
        Outcome::Applied { evidence, admission } => match *evidence {
            Evidence::Applied {
                head: _, batch_digest, adds, erasures, fences,
            } => applied_layout(
                batch_digest@, all(adds@, add_bytes()),
                all(erasures@, erasure_bytes()),
                all(fences@, fence_bytes()),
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
}

impl RefusalClass {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == class_code(self)))]
    fn code(self) -> u8 {
        match self {
            Self::OutsideEarly => 1,
            Self::OutsideLate => 2,
            Self::ClockExhausted => 3,
            Self::Capacity => 4,
            Self::Fence => 5,
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, add_bytes()))))]
fn put_adds(to: &mut Framing, items: &[AddResult]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, add_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, add_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        let AddResult { mutation_ordinal, effective_delta } = &items[i];
        to.half(*mutation_ordinal);
        to.word(*effective_delta as u64);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            each_push(items@, add_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, add_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, add_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, erasure_bytes()))))]
fn put_erasures(to: &mut Framing, items: &[[u8; 16]]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, erasure_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, erasure_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        to.fixed(&items[i]);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            each_push(items@, erasure_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, erasure_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, erasure_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, fence_bytes()))))]
fn put_fences(to: &mut Framing, items: &[FenceState]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, fence_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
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
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            each_push(items@, fence_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, fence_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, fence_bytes()))); }
}

/// The commitment itself. `None` where the evidence is not an applied batch's.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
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
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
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
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_decl! {
        let ghost bind_bytes = binding.salt@ + binding.request@;
        let ghost key_bytes = framed_layout(key@);
        let ghost header = to@;
    }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        seq_assoc(domain@, binding.salt@, binding.request@);
        seq_assoc(domain@, bind_bytes, key_bytes);
        assert(header == domain@ + (bind_bytes + key_bytes));
    }
    match outcome {
        Outcome::Applied { evidence, admission } => match *evidence {
            Evidence::Applied {
                head: _, batch_digest, adds, erasures, fences,
            } => {
                to.tag(1);
                to.fixed(batch_digest);
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof_decl! {
                    let ghost tag_prefix = header + seq![1u8];
                    let ghost mut body = batch_digest@;
                }
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! {
                    assert(to@ == tag_prefix + body);
                }
                put_adds(&mut to, adds.as_slice());
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! {
                    let p1 = many_layout(all(adds@, add_bytes()));
                    seq_assoc(tag_prefix, body, p1);
                    body = body + p1;
                    assert(to@ == tag_prefix + body);
                }
                put_erasures(&mut to, erasures.as_slice());
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! {
                    let part = many_layout(all(erasures@, erasure_bytes()));
                    seq_assoc(tag_prefix, body, part);
                    body = body + part;
                    assert(to@ == tag_prefix + body);
                }
                put_fences(&mut to, fences.as_slice());
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! {
                    let part = many_layout(all(fences@, fence_bytes()));
                    seq_assoc(tag_prefix, body, part);
                    body = body + part;
                    assert(to@ == tag_prefix + body);
                }
                match *admission {
                    None => {
                        to.tag(0);
                        #[cfg(all(verus_keep_ghost, typed_area))]
                        proof! { assert(option_layout(None) =~= seq![0u8]); }
                    }
                    Some(admission) => {
                        to.tag(1);
                        to.bytes(admission);
                        #[cfg(all(verus_keep_ghost, typed_area))]
                        proof! {
                            seq_assoc(tag_prefix + body, seq![1u8], framed_layout(admission@));
                            assert(option_layout(Some(framed_layout(admission@))) == seq![1u8] + framed_layout(admission@));
                        }
                    }
                }
                #[cfg(all(verus_keep_ghost, typed_area))]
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
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                seq_assoc(header, seq![2u8], seq![class_code(*class)]);
                assert(to@ == header + outcome_bytes(*outcome));
            }
        }
    }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        seq_assoc(domain@, bind_bytes + key_bytes, outcome_bytes(*outcome));
        assert(to@ == domain@ + statement(*binding, key@, *outcome));
    }
    Some(to.into_bytes())
}
