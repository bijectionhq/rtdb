// What the end of an answer tells its reader. The link area `woken_reader` ties `first_end` to Lean `RTDB.Read.Visibility`.

use crate::woken::{ends, first_end, Image};
use vstd::prelude::*;

verus! {

/// A commit of the history ended or put `image`, and the reader may see it.
pub open spec fn shows(history: Seq<Image>, image: Image) -> bool { image.read && history.contains(image) }

proof fn an_image_of_both_ends_both(left: Seq<Image>, right: Seq<Image>, since: u64, one: Option<u64>, other: Option<u64>)
    requires
        forall|image: Image| #[trigger] shows(left, image) ==> shows(right, image),
        first_end(left, left.len() as int, since, one),
        first_end(right, right.len() as int, since, other),
    ensures one matches Some(at) ==> (other matches Some(found) && found <= at),
{
    if let Some(at) = one {
        let i = choose|i: int| 0 <= i < left.len() && ends(#[trigger] left[i], since) && left[i].at == at;
        assert(left.contains(left[i]));
        assert(shows(left, left[i]));
        assert(shows(right, left[i]));
        let j = choose|j: int| 0 <= j < right.len() && right[j] == left[i];
        assert(ends(right[j], since));
    }
}

/// Two histories that show a reader the same images end its answer at the same commit, or both leave it. Rows that are
/// hidden from the reader, their number and their commits, have no part in it.
pub proof fn hidden_images_tell_nothing(left: Seq<Image>, right: Seq<Image>, since: u64, one: Option<u64>, other: Option<u64>)
    requires
        forall|image: Image| #[trigger] shows(left, image) <==> shows(right, image),
        first_end(left, left.len() as int, since, one),
        first_end(right, right.len() as int, since, other),
    ensures one == other,
{
    an_image_of_both_ends_both(left, right, since, one, other);
    an_image_of_both_ends_both(right, left, since, other, one);
}

/// No commit is passed over: an answer that stands saw no image of a row that it asked for and that its reader may see.
pub proof fn a_standing_answer_saw_nothing(history: Seq<Image>, since: u64, image: Image)
    requires
        first_end(history, history.len() as int, since, None),
        shows(history, image), image.asked,
    ensures image.at <= since,
{
    let i = choose|i: int| 0 <= i < history.len() && history[i] == image;
    assert(!ends(history[i], since));
}

}
