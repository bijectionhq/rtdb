//! Compare a decoded import with the image actually selected by replay.
//! Position one is the sole point at which a birth may demand an image.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_history::lineage::Imported;

#[derive(Clone, Copy)]
pub(super) struct Image {
    pub(super) at: u64,
    pub(super) digest: Option<[u8; 32]>,
    pub(super) child: [u8; 16],
    pub(super) lost: Option<[u8; 16]>,
    pub(super) version: u64,
    pub(super) time: i64,
}

pub(super) enum Refusal {
    MissingImage,
    MissingDigest,
    MissingPredecessor,
    Mismatch,
}

/// A nonzero frontier at physical zero is the selected imported image.
/// Only position one can require a read of the selected image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at == 1 ==> read.requires(()),
    ensures
        if at != 1 { out == Ok(()) } else {
            exists |snapshot: Option<Image>| #[trigger] read.ensures((), snapshot)
                && out == match snapshot {
                    Some(image) if image.at == 0 && image.version > 0 =>
                        if image.digest is None { Err(Refusal::MissingDigest) }
                        else if image.lost is None { Err(Refusal::MissingPredecessor) }
                        else if origin matches Some(cut) && cut.identity() ==
                            (image.digest->Some_0@, image.child@, image.lost->Some_0@, image.version, image.time) { Ok(()) }
                        else { Err(Refusal::Mismatch) },
                    _ => if origin is None { Ok(()) } else { Err(Refusal::MissingImage) },
                }
        },
))]
pub(super) fn check<F: Fn() -> Option<Image>>(at: u64, origin: Option<&Imported>, read: F) -> Result<(), Refusal> {
    if at != 1 { return Ok(()); }
    let snapshot = read();
    #[cfg(verus_keep_ghost)]
    proof! { assert(read.ensures((), snapshot)); }
    let image = match snapshot {
        Some(image) if image.at == 0 && image.version > 0 => image,
        _ => return match origin {
            None => Ok(()),
            _ => Err(Refusal::MissingImage),
        },
    };
    let Some(expected) = image.digest else { return Err(Refusal::MissingDigest); };
    let Some(previous) = image.lost else { return Err(Refusal::MissingPredecessor); };
    if let Some(cut) = origin {
        if cut.agrees(expected, image.child, previous, image.version, image.time) { return Ok(()); }
    }
    Err(Refusal::Mismatch)
}

/// The birth root a log opens from. Only [`opening`] makes one, so a log is never opened as new for want of an object.
pub(super) struct Opening<T>(T);

pub(super) enum Unopened {
    Missing,
    Foreign,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T> Opening<T> {
    pub(super) closed spec fn stored(&self) -> T { self.0 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Opening<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.stored()))]
    pub(super) fn root(&self) -> &T { &self.0 }
}

/// `stored` as the root its log opens from, where `begins` says that it begins a log of its own at the first position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires stored matches Some(root) ==> call_requires(begins, (&root,)),
    ensures match out {
        Ok(opened) => stored == Some(opened.stored()) && call_ensures(begins, (&opened.stored(),), true),
        Err(Unopened::Missing) => stored is None,
        Err(Unopened::Foreign) => stored matches Some(root) && call_ensures(begins, (&root,), false),
    },
))]
pub(super) fn opening<T, F: FnOnce(&T) -> bool>(stored: Option<T>, begins: F) -> Result<Opening<T>, Unopened> {
    match stored {
        None => Err(Unopened::Missing),
        Some(root) => if begins(&root) { Ok(Opening(root)) } else { Err(Unopened::Foreign) },
    }
}
