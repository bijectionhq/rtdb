#![feature(proc_macro_hygiene)]

#[vstd::prelude::verus_verify]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Db(pub u128);

#[path = "../../../rust/crates/cell-registers/src/records/rebuildable.rs"]
mod rebuildable;

use vstd::prelude::*;

verus! {

fn a_copied_source_names_the_recorded_database(db: Db, record: Option<u64>) {
    let source = rebuildable::recorded(db, record);
    if let Some(selected) = &source {
        let copied = *selected;
        let named = copied.db();
        assert(named == db);
        assert(record is Some);
    } else {
        assert(record is None);
    }
}

}

fn main() {}
