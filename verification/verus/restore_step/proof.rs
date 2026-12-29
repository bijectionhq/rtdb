#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-registers/src/standing/restore_step.rs"]
mod restore_step;

use restore_step::{Ground, Stand, admit_restore};
use vstd::prelude::*;

verus! {

fn a_copied_operator_admission_covers_only_the_seen_commit(
    database: u128, seen: u64, parked_database: u128, suspended: bool, parked_commit: u64,
) {
    let ground = Ground::Operator { last_commit: seen };
    let stand = Stand::Serving { last_commit: seen };
    let result = admit_restore(database, database, ground, stand);
    assert(result is Ok);
    if let Ok(admitted) = &result {
        let copied = *admitted;
        let covered = copied.covers(parked_database, suspended, parked_commit);
        assert(covered <==> (parked_database == database && !suspended && parked_commit == seen));
    }
}

}

fn main() {}
