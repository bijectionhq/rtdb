//! What a reader of the embedded log gets back of the kind that its writer named.

use crate::{decision_kind::DecisionKind, record_step::{admitted, entry, kind_byte, tag}};
use vstd::prelude::*;

verus! {

/// No two kinds share a byte, and a marker is no kind.
proof fn a_byte_names_one_kind(one: Option<DecisionKind>, other: Option<DecisionKind>)
    requires kind_byte(one) == kind_byte(other),
    ensures one == other,
{
}

/// What was written for a kind is read as that kind.
fn a_written_kind_reads_back(kind: Option<DecisionKind>, stands: bool, empty: bool) -> (read: Option<Option<DecisionKind>>)
    requires admitted(kind, stands, empty),
    ensures read == Some(kind),
{
    let read = entry(tag(kind), stands, empty);
    proof {
        assert(read is Some);
        a_byte_names_one_kind(read->0, kind);
    }
    read
}

}
