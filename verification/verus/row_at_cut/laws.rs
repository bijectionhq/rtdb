//! A rebuild at a cut takes each selected version that stood there, once, and no other.

use crate::row_at_cut::{Answer, Place, answer, placed, signed, stood};
use vstd::prelude::*;

verus! {

/// One version as one source gives it. `id` tells the versions of the table apart.
pub struct Read {
    pub ghost id: nat,
    pub from: i64,
    pub transaction: Option<i64>,
    pub selected: bool,
    pub filed: bool,
    pub live: bool,
}

pub(crate) open spec fn at_cut(read: Read, time: i64, position: u64) -> bool {
    stood(read.from as int, signed(read.transaction), time as int, position as int)
}

pub(crate) open spec fn taken(read: Read, time: i64, position: u64) -> bool {
    at_cut(read, time, position) && read.selected && !(read.filed && read.live)
}

/// The two production steps on one version. A damaged one refuses the rebuild, whatever else is said of it.
pub(crate) fn a_version_is_judged(read: &Read, time: i64, position: u64) -> (out: Option<bool>)
    ensures
        out is None <==> read.transaction is Some && read.transaction->0 < 0,
        out is Some ==> out->0 == taken(*read, time, position),
{
    match placed(read.from, read.transaction, time, position) {
        Place::Damaged => None,
        Place::Above => Some(false),
        Place::Within => Some(match answer(read.selected, read.filed, read.live) {
            Answer::Taken => true,
            Answer::Unselected | Answer::Live => false,
        }),
    }
}

#[verifier::opaque]
pub(crate) open spec fn has_live(reads: Seq<Read>, id: nat) -> bool {
    exists|j: int| 0 <= j < reads.len() && !(#[trigger] reads[j]).filed && reads[j].id == id
}

#[verifier::opaque]
pub(crate) open spec fn copies_agree(reads: Seq<Read>) -> bool {
    forall|i: int, j: int| 0 <= i < reads.len() && 0 <= j < reads.len()
        && (#[trigger] reads[i]).id == (#[trigger] reads[j]).id ==> {
            &&& reads[i].from == reads[j].from
            &&& reads[i].transaction == reads[j].transaction
            &&& reads[i].selected == reads[j].selected
        }
}

/// What the sources of one head give: a version is at most once live and at most once in a file, both copies say the same of
/// it, and `live` says whether there is a live one.
pub(crate) open spec fn one_head(reads: Seq<Read>) -> bool {
    &&& forall|i: int, j: int| 0 <= i < reads.len() && 0 <= j < reads.len() && i != j
        && (#[trigger] reads[i]).id == (#[trigger] reads[j]).id ==> reads[i].filed != reads[j].filed
    &&& copies_agree(reads)
    &&& forall|i: int| 0 <= i < reads.len() && (#[trigger] reads[i]).live ==> has_live(reads, reads[i].id)
}

/// ROWS-AT-CUT-1: each selected version that stood at the cut is taken, from one source. No selection resumes here, so none
/// lies behind a resume point.
pub(crate) proof fn each_version_at_the_cut_is_taken_once(reads: Seq<Read>, time: i64, position: u64)
    requires
        one_head(reads),
        forall|i: int, j: int| 0 <= i < reads.len() && 0 <= j < reads.len() && !(#[trigger] reads[j]).filed
            && (#[trigger] reads[i]).id == reads[j].id ==> reads[i].live,
    ensures
        forall|i: int| 0 <= i < reads.len() && at_cut(#[trigger] reads[i], time, position) && reads[i].selected ==>
            exists|j: int| 0 <= j < reads.len() && (#[trigger] reads[j]).id == reads[i].id && taken(reads[j], time, position),
        forall|i: int, j: int| 0 <= i < reads.len() && 0 <= j < reads.len()
            && (#[trigger] reads[i]).id == (#[trigger] reads[j]).id
            && taken(reads[i], time, position) && taken(reads[j], time, position) ==> i == j,
{
    assert forall|i: int| 0 <= i < reads.len() && at_cut(#[trigger] reads[i], time, position) && reads[i].selected implies
        exists|j: int| 0 <= j < reads.len() && (#[trigger] reads[j]).id == reads[i].id && taken(reads[j], time, position) by {
        if reads[i].filed && reads[i].live {
            reveal(has_live);
            reveal(copies_agree);
            assert(has_live(reads, reads[i].id));
            let j = choose|j: int| 0 <= j < reads.len() && !(#[trigger] reads[j]).filed && reads[j].id == reads[i].id;
            assert(reads[i].id == reads[j].id);
            assert(taken(reads[j], time, position));
        } else {
            assert(taken(reads[i], time, position));
        }
    }
    assert forall|i: int, j: int| 0 <= i < reads.len() && 0 <= j < reads.len()
        && (#[trigger] reads[i]).id == (#[trigger] reads[j]).id
        && taken(reads[i], time, position) && taken(reads[j], time, position) implies i == j by {
        if i != j {
            assert(reads[i].filed != reads[j].filed);
            assert(reads[i].live && reads[j].live);
        }
    }
}

}
