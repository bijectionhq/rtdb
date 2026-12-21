//! Compare a decoded import with the image actually selected by replay.
//! Position one is the sole point at which a birth may demand an image.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Origin {
    Absent,
    Malformed,
    Imported {
        digest: [u8; 32],
        child: [u8; 16],
        lost: [u8; 16],
        source: [u8; 16],
        version: u64,
        time: i64,
    },
}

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

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn agrees(origin: Origin, image: Image) -> bool {
    match origin {
        Origin::Imported { digest, child, lost, source, version, time } =>
            image.digest is Some && image.digest->Some_0@ == digest@ && image.child@ == child@ &&
            image.lost is Some && image.lost->Some_0@ == lost@ && image.lost->Some_0@ == source@ &&
            image.version == version && image.time == time,
        _ => false,
    }
}
}

/// A nonzero frontier at physical zero is the selected imported image.
/// Read the head and the recorded birth only at the first position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(snapshot): Ghost<(Origin, Option<Image>)>
    requires
        at == 1 ==> read.requires(()),
        at == 1 ==> forall |v: (Origin, Option<Image>)| #[trigger] read.ensures((), v) ==> v == snapshot,
    ensures
        out == if at != 1 { Ok(()) }
            else { match snapshot.1 {
                Some(image) if image.at == 0 && image.version > 0 =>
                    if image.digest is None { Err(Refusal::MissingDigest) }
                    else if image.lost is None { Err(Refusal::MissingPredecessor) }
                    else if agrees(snapshot.0, image) { Ok(()) }
                    else { Err(Refusal::Mismatch) },
                _ => if snapshot.0 is Absent { Ok(()) } else { Err(Refusal::MissingImage) },
            }},
))]
pub(super) fn check<F: Fn() -> (Origin, Option<Image>)>(at: u64, read: F) -> Result<(), Refusal> {
    if at != 1 { return Ok(()); }
    let (origin, image) = read();
    let image = match image {
        Some(image) if image.at == 0 && image.version > 0 => image,
        _ => return match origin {
            Origin::Absent => Ok(()),
            _ => Err(Refusal::MissingImage),
        },
    };
    let Some(expected) = image.digest else { return Err(Refusal::MissingDigest); };
    let Some(previous) = image.lost else { return Err(Refusal::MissingPredecessor); };
    if let Origin::Imported { digest, child, lost, source, version, time } = origin {
        if digest == expected && child == image.child && lost == previous && source == previous
            && version == image.version && time == image.time
        {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(digest@ =~= expected@);
                assert(child@ =~= image.child@);
                assert(lost@ =~= previous@);
                assert(source@ =~= previous@);
            }
            return Ok(());
        }
    }
    Err(Refusal::Mismatch)
}
