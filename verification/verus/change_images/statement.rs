//! What the change images of a guard cover, in the terms of `RTDB.Transaction.UnchangedAnswer`.

#[allow(unused_imports)]
use vstd::prelude::*;

verus! {

/// A slice shown at only one of two cuts is among the images.
// lean-link: unchanged_guard = RTDB.Transaction.UnchangedAnswer.OnlyImagesMoved
pub open spec fn only_images_moved<S>(before: spec_fn(S) -> bool, after: spec_fn(S) -> bool, image: spec_fn(S) -> bool) -> bool {
    &&& forall|slice: S| #[trigger] before(slice) && !after(slice) ==> image(slice)
    &&& forall|slice: S| #[trigger] after(slice) && !before(slice) ==> image(slice)
}

}
