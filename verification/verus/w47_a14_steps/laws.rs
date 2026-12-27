//! Canonical patch suffixes round trip, and a cut covering both projections stays sufficient as it advances.

use crate::patch_w47_step::{PatchKind, recognized, suffix};
use crate::values_w47_step::{covers_block, covers_history};
use vstd::prelude::*;

verus! {

proof fn patch_kind_round_trips(kind: PatchKind)
    ensures recognized(suffix(kind)) == Some(kind),
{
    reveal_strlit("pages");
    reveal_strlit("meta");
    assert("pages"@.len() != "meta"@.len());
    match kind {
        PatchKind::Pages => {},
        PatchKind::Metadata => {},
    }
}

proof fn accepted_suffix_is_canonical(name: Seq<char>, kind: PatchKind)
    requires recognized(name) == Some(kind),
    ensures suffix(kind) == name,
{
}

proof fn checkpoint_cut_advances(floor: u64, latest: Option<u64>, change: u64, cut: u64, next: u64)
    requires covers_history(floor, latest, cut), covers_block(change, cut), cut <= next,
    ensures covers_history(floor, latest, next), covers_block(change, next),
{
    match latest {
        Some(_) => {},
        None => {},
    }
}

proof fn latest_change_at_cut_is_included(floor: u64, cut: u64)
    requires floor <= cut,
    ensures covers_history(floor, Some(cut), cut), covers_block(cut, cut),
{
}

}
