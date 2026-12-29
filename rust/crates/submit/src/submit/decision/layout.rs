//! Which bytes of a decision its commitment hashes, and in which order.
//!
//! Every function here states the exact bytes it appends. The `*_layout` functions are those of Lean
//! `RTDB.Transaction.DecisionEncoding`, which proves that no two decisions share a string, and the link area
//! `decision_encoding` compares the two. The Verus area is `decision_encoding`.
//!
//! Every part is taken apart by a pattern that names all its fields, never with `..`, so a field added to one does not
//! compile until it is written here and in the grammar.

#![allow(unexpected_cfgs)]

use crate::submit::{
    AddResult, Evidence,
};
use rtdb_storage_encoding::{hash::Digest, hashing::Hashing};
use rtdb_value::framing::Framing;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_storage_encoding::hashing::sha256;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_value::framing::{
    all, count_layout, each, each_push, framed_layout, half, joined_layout, many_layout, option_layout, tagged_layout,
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
}

/// A recorded outcome, as its commitment binds it. The frame header beside the commitment signs the cut and its time.
pub enum Outcome<'a> {
    Applied { evidence: &'a Evidence },
    Refused(RefusalClass),
}

/// What the commitment binds besides the receipt key and the outcome.
#[derive(Clone, Copy)]
#[cfg_attr(not(typed_area), derive(Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    erasures: Seq<Seq<u8>>,
) -> Seq<u8> {
    tagged_layout(1u8, batch + many_layout(adds)
        + many_layout(erasures))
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
    }
}

pub open spec fn add_bytes() -> spec_fn(AddResult) -> Seq<u8> {
    |add: AddResult| half(add.mutation_ordinal) + word(add.effective_delta as u64)
}

pub open spec fn erasure_bytes() -> spec_fn([u8; 16]) -> Seq<u8> {
    |erasure: [u8; 16]| erasure@
}

/// Whether the evidence is an applied batch's, the only evidence a commitment names.
pub open spec fn is_recorded(outcome: Outcome<'_>) -> bool {
    match outcome { Outcome::Applied { evidence, .. } => *evidence is Applied, Outcome::Refused(_) => true }
}

pub open spec fn outcome_bytes(outcome: Outcome<'_>) -> Seq<u8> {
    match outcome {
        Outcome::Applied { evidence } => match *evidence {
            Evidence::Applied {
                head: _, batch_digest, adds, erasures,
            } => applied_layout(
                batch_digest@, all(adds@, add_bytes()),
                all(erasures@, erasure_bytes()),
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

}

impl RefusalClass {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == class_code(self)))]
    fn code(self) -> u8 {
        match self {
            Self::OutsideEarly => 1,
            Self::OutsideLate => 2,
            Self::ClockExhausted => 3,
            Self::Capacity => 4,
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, add_bytes()))))]
fn put_adds(to: &mut Framing, items: &[AddResult]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, add_bytes(), 0))) by { reveal(joined_layout); }
    }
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
    proof! {
        assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, erasure_bytes(), 0))) by { reveal(joined_layout); }
    }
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
        Outcome::Applied { evidence } => match *evidence {
            Evidence::Applied {
                head: _, batch_digest, adds, erasures,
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
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! {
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
