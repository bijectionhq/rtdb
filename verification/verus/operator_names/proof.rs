#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/domain/src/names_step.rs"]
mod names_step;
#[path = "../../../rust/crates/domain/src/name_validation_step.rs"]
mod name_validation_step;
#[path = "../../../rust/crates/domain/src/names/syntax.rs"]
mod syntax;

use vstd::prelude::*;

verus! {

/// Both external identifiers fit the operator alphabet, but their widths are disjoint.
proof fn external_identifiers_are_distinct_segments(bytes: Seq<u8>)
    requires syntax::full_commit(bytes) || syntax::account_id(bytes),
    ensures syntax::segment(bytes), syntax::full_commit(bytes) != syntax::account_id(bytes),
{
    assert forall|i: int| 0 <= i < bytes.len() implies syntax::segment_byte(#[trigger] bytes[i]) by {
        if syntax::full_commit(bytes) {
            assert(syntax::hex(bytes[i]));
        } else {
            assert(syntax::digit(bytes[i]));
        }
    }
}

/// A root can keep any admitted segment byte and length.
proof fn a_segment_also_fits_a_root(bytes: Seq<u8>)
    requires syntax::segment(bytes),
    ensures syntax::root_id(bytes),
{
    assert forall|i: int| 0 <= i < bytes.len() implies syntax::root_byte(#[trigger] bytes[i]) by {
        assert(syntax::segment_byte(bytes[i]));
    }
}

}

fn main() {}
