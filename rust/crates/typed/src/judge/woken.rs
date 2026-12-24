//! Which commits end an answer for its reader.
//!
//! A commit ends or puts images of rows. One that the reader may not see must not end the reader's answer, because the end
//! would tell of a row that is hidden. The hosted and the embedded judge of a witness both decide here.
//! The Verus area is `woken_reader`. Its link area ties `first_end` to Lean `RTDB.Read.Visibility.WokenAt` over the projection of
//! the images, where `hidden_payload_noninterference` is the law.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One image of a row that a commit ended or put.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: woken_reader
pub struct Image {
    /// The position of the commit.
    pub at: u64,
    /// The answer asked for rows such as this one.
    pub asked: bool,
    /// The label of the image is one that the reader may see.
    pub read: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The image ends an answer that was read at `since`.
// lean-link: woken_reader
pub open spec fn ends(image: Image, since: u64) -> bool { since < image.at && image.asked && image.read }

/// `out` is the first commit among the images before `upto` that ends the answer.
// lean-link: woken_reader = RTDB.Read.Visibility.WokenAt
pub open spec fn first_end(images: Seq<Image>, upto: int, since: u64, out: Option<u64>) -> bool {
    match out {
        None => forall|i: int| 0 <= i < upto ==> !ends(#[trigger] images[i], since),
        Some(at) => {
            &&& exists|i: int| 0 <= i < upto && ends(#[trigger] images[i], since) && images[i].at == at
            &&& forall|i: int| 0 <= i < upto && ends(#[trigger] images[i], since) ==> at <= images[i].at
        },
    }
}

}

/// The first commit after `since` that ends the answer for its reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures first_end(images@, images@.len() as int, since, out)))]
pub fn first_woken(images: &[Image], since: u64) -> Option<u64> {
    let mut first: Option<u64> = None;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= images@.len(), first_end(images@, next as int, since, first),
        decreases images@.len() - next,
    ))]
    while next < images.len() {
        let image = images[next];
        if since < image.at && image.asked && image.read {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ends(images@[next as int], since)); }
            first = match first {
                Some(held) => if held <= image.at { Some(held) } else { Some(image.at) },
                None => Some(image.at),
            };
        }
        next += 1;
    }
    first
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hidden_an_unasked_and_an_earlier_image_end_no_answer() {
        let image = |at, asked, read| Image { at, asked, read };
        let others = [image(4, true, false), image(5, false, true), image(3, true, true)];
        assert_eq!(first_woken(&others, 3), None);
        let mut all = others.to_vec();
        all.extend([image(9, true, true), image(7, true, true), image(8, true, true)]);
        assert_eq!(first_woken(&all, 3), Some(7));
    }
}
