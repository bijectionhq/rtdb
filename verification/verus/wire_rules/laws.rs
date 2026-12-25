//! Laws for the pure wire rules of `rtdb-wire`: field memory estimation, schema traversal bounds,
//! admission proof-level requirements, fixed-width byte extraction, and sole pool-target header cardinality.

use crate::admission_rule::{authority_admits, is_proved_wire, proof_wire_number, ActorProof, AuthorityArm, PROOF_NAMED, PROOF_PROVED};
use crate::fields_rule::{charge_bytes, charge_each, count_step, descend_depth, field_kind_of, memory_of, WireFieldKind};
use crate::pool_rule::{check_sole_header, SoleHeaderFault};
use vstd::prelude::*;

verus! {

/// Unspecified proof (0) is refused for every authority arm.
pub proof fn unspecified_proof_is_always_refused(arm: AuthorityArm, is_local: bool)
    ensures !crate::admission_rule::authority_admits_spec(arm, 0, is_local),
{
}

/// Configured and capability origins always require `PROOF_PROVED`, and development rules require `PROOF_NAMED` + local identity.
fn admission_proof_separation(is_local: bool)
{
    assert(authority_admits(AuthorityArm::ConfiguredGrant, proof_wire_number(ActorProof::Proved), is_local));
    assert(!authority_admits(AuthorityArm::ConfiguredGrant, proof_wire_number(ActorProof::Named), is_local));
    assert(authority_admits(AuthorityArm::ChainMember, proof_wire_number(ActorProof::Proved), is_local));
    assert(!authority_admits(AuthorityArm::ChainMember, proof_wire_number(ActorProof::Named), is_local));
    assert(authority_admits(AuthorityArm::DevelopmentRule, proof_wire_number(ActorProof::Named), true));
    assert(!authority_admits(AuthorityArm::DevelopmentRule, proof_wire_number(ActorProof::Named), false));
    assert(!authority_admits(AuthorityArm::DevelopmentRule, proof_wire_number(ActorProof::Proved), true));
    assert(is_proved_wire(PROOF_PROVED) && !is_proved_wire(PROOF_NAMED) && !is_proved_wire(0));
}

/// Depth 0 refuses further descent, and a positive depth strictly decreases.
fn depth_zero_refuses_and_positive_decreases(depth: usize)
{
    let next = descend_depth(depth);
    if depth == 0 {
        assert(next is None);
    } else {
        assert(next == Some((depth - 1) as usize));
    }
}

/// Saturation charges never decrease the running memory bound.
fn charges_are_monotone(memory: usize, each: usize, per_byte: usize, consumed: usize)
{
    let after_each = charge_each(memory, each);
    assert(after_each >= memory);
    let after_bytes = charge_bytes(after_each, per_byte, consumed);
    assert(after_bytes >= after_each);
}

/// Repeated-field occurrence limits flag overflow once the counter passes `most`.
fn count_step_detects_limit(prior: usize, most: usize)
    requires prior == most, prior < usize::MAX,
{
    let (next, over) = count_step(prior, most);
    assert(next == prior + 1 && over);
}

/// A message field is classified as Map iff its descriptor type is 11 and `map` is true.
fn message_type_distinguishes_map(repeated: bool, size: usize, s: usize, b: usize)
{
    let as_map = field_kind_of(11, true);
    let as_msg = field_kind_of(11, false);
    assert(as_map is Map && as_msg is Message);
    let m = memory_of(as_msg, repeated, size, s, b);
    assert(m.each >= size && m.per_byte == 0);
}

/// Sole header check accepts iff exactly one header value is present.
fn sole_header_requires_exactly_one(has_first: bool, has_second: bool)
{
    let res = check_sole_header(has_first, has_second);
    assert(res is Ok <==> (has_first && !has_second));
    assert((res matches Err(SoleHeaderFault::Missing)) <==> !has_first);
    assert((res matches Err(SoleHeaderFault::Duplicate)) <==> (has_first && has_second));
}

}
