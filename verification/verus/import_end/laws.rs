//! What is left of an import that stopped is told or ended.

use crate::import_end_step::*;
use vstd::prelude::*;

verus! {

/// **No import is forgotten.** Whatever stands of the replacement, its timer ends only once the database is published or has
/// ended. Until then it waits, fences an id that nothing was born under, or tells an operator.
fn no_import_is_forgotten(stands: Stands, images_ended: bool) -> (out: Watch)
    ensures unfinished(stands) ==> !(out is Over),
{
    watch(stands, images_ended)
}

/// **A database that was born and serves nobody is told**, once no repeat can finish it. It is never fenced as unborn.
fn an_unpublished_import_is_told(recorded: bool) -> (out: Watch)
    ensures out is Tell,
{
    watch(if recorded { Stands::Unpublished } else { Stands::Unrecorded }, true)
}

/// **An import that a repeat can finish is left alone.**
fn a_running_import_is_left_alone(stands: Stands) -> (out: Watch)
    requires unfinished(stands),
    ensures out is Wait,
{
    watch(stands, false)
}

}
