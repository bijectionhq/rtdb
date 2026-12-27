//! A repeated media move deletes nothing, and a listing names the generation that an artefact states.

use crate::catalog_relation_w45_step::{defined_by, newer, shown};
use crate::domain_media_w45_step::{MoveStep, planned};
use vstd::prelude::*;

verus! {

/// Only a record of the old media alone is deleted, and it is the record that was read.
proof fn only_the_old_record_is_released<T>(moved: bool, old: bool, record: T)
    ensures
        planned(Some((moved, old, record))) is Release <==> old && !moved,
        planned(Some((false, true, record))) == MoveStep::Release(record),
        !(planned::<T>(None) is Release),
{
}

/// A call that finds the new media bound is complete, whatever the old ones were.
proof fn a_finished_move_stays_finished<T>(old: bool, record: T)
    ensures planned(Some((true, old, record))) is Complete,
{
}

/// The generation in the listing of indexes joins an artefact to its declaration, but for the capped largest value.
proof fn a_shown_generation_joins_its_artefact(generation: u64, version: i64)
    ensures
        defined_by(true, generation, version) ==> shown(generation) == version as int,
        shown(generation) == version as int && version < i64::MAX ==> defined_by(true, generation, version),
{
}

/// No two declarations take each other's place, so the newest stays whatever the order they are read in.
proof fn the_newest_declaration_stays(a: u64, b: u64, c: u64)
    ensures
        !(newer(a, b) && newer(b, a)),
        newer(a, b) && newer(b, c) ==> newer(a, c),
        newer(a, b) || newer(b, a) || a == b,
        newer(a, b) ==> shown(a) <= shown(b),
{
}

}
