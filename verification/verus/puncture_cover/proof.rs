#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/keys/src/keyrings/ggm/apart.rs"]
mod production;
#[path = "../../../rust/crates/keys/src/keyrings/ggm/path.rs"]
mod path;
#[path = "../../../rust/crates/keys/src/keyrings/ggm/cut.rs"]
mod cut;
mod laws;

use production::Leaves;
use vstd::prelude::*;

verus! {

/// No node of an accepted cover derives a leaf inside a recorded puncture.
fn an_accepted_cover_derives_no_punctured_leaf(cover: &[Leaves], gone: &[Leaves], node: usize, puncture: usize, leaf: u64)
    requires
        node < cover@.len(),
        puncture < gone@.len(),
        gone@[puncture as int].start <= leaf < gone@[puncture as int].end,
{
    if production::apart(cover, gone) {
        assert(production::disjoint(cover@[node as int], gone@[puncture as int]));
        assert(!(cover@[node as int].start <= leaf < cover@[node as int].end));
    }
}

}

fn main() {}
