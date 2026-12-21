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
    with Ghost(snapshot): Ghost<Option<Image>>
    requires
        at == 1 ==> read.requires(()),
        at == 1 ==> forall |v: Option<Image>| #[trigger] read.ensures((), v) ==> v == snapshot,
    ensures
        out == if at != 1 { Ok(()) }
            else { match snapshot {
                Some(image) if image.at == 0 && image.version > 0 =>
                    if image.digest is None { Err(Refusal::MissingDigest) }
                    else if image.lost is None { Err(Refusal::MissingPredecessor) }
                    else if origin matches Some(cut) && cut.identity() ==
                        (image.digest->Some_0@, image.child@, image.lost->Some_0@, image.version, image.time) { Ok(()) }
                    else { Err(Refusal::Mismatch) },
                _ => if origin is None { Ok(()) } else { Err(Refusal::MissingImage) },
            }},
))]
pub(super) fn check<F: Fn() -> Option<Image>>(at: u64, origin: Option<&Imported>, read: F) -> Result<(), Refusal> {
    if at != 1 { return Ok(()); }
    let image = match read() {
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
