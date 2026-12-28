#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/members.rs"]
pub mod members;
pub mod algebra { pub use crate::members; }

#[path = "../../../rust/crates/typed-model/src/reservation/named.rs"]
mod named;

use vstd::prelude::*;

verus! {

/// Whether a commit changes something that `one` depends on. `touched` is a commit that changes a row of the table or the
/// table as a whole, and `posted` one that writes an entry of the section.
spec fn reached(one: named::Held<'_, u64, u64>, touched: spec_fn(u64) -> bool, posted: spec_fn(u64) -> bool) -> bool {
    ||| touched(*one.table)
    ||| exists|j: int| 0 <= j < one.sections@.len() && reached_section(#[trigger] one.sections@[j], touched, posted)
}

spec fn reached_section(section: (&u64, Option<u64>), touched: spec_fn(u64) -> bool, posted: spec_fn(u64) -> bool) -> bool {
    ||| posted(*section.0)
    ||| (section.1 matches Some(own) && touched(own))
}

/// `RTDB.Writer.WidenedTurn.a_widened_footprint_covers_the_original` over the production step: a commit that reaches one
/// guard of the original touches a table or posts to a section that the widened footprint names. A widened guard holds every
/// row and every entry of what it names, so such a commit changes it.
fn a_commit_that_reaches_a_guard_reaches_the_widened_turn(
    held: &[named::Held<'_, u64, u64>], Ghost(at): Ghost<int>,
    Ghost(touched): Ghost<spec_fn(u64) -> bool>, Ghost(posted): Ghost<spec_fn(u64) -> bool>,
)
    requires 0 <= at < held@.len(), reached(held@[at], touched, posted),
{
    let (tables, sections) = named::named(held);
    proof {
        let one = held@[at];
        assert(named::holds(tables@, sections@, one));
        if touched(*one.table) {
            let i = choose|i: int| 0 <= i < tables@.len() && tables@[i] == one.table;
            assert(touched(*tables@[i]));
        } else {
            let j = choose|j: int| 0 <= j < one.sections@.len() && reached_section(#[trigger] one.sections@[j], touched, posted);
            let section = one.sections@[j];
            assert(named::holds_section(tables@, sections@, one.table, section));
            if posted(*section.0) {
                let i = choose|i: int| 0 <= i < sections@.len() && sections@[i] == (section.0, one.table);
                assert(posted(*sections@[i].0));
            } else {
                let own = section.1->0;
                let i = choose|i: int| 0 <= i < tables@.len() && tables@[i] == &own;
                assert(touched(*tables@[i]));
            }
        }
    }
    assert((exists|i: int| 0 <= i < tables@.len() && touched(*#[trigger] tables@[i]))
        || (exists|i: int| 0 <= i < sections@.len() && posted(*(#[trigger] sections@[i]).0)));
}

}

fn main() {}
