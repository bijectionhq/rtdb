#![allow(unexpected_cfgs)]

//! The retained publication scan. The latest eligible image and the exact
//! admission basis are independent. An unusable image masks the current answer
//! without necessarily making the basis irrelevant to a later publication.

use super::replay_order;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct Announcement<T> {
    pub(super) through: u64,
    pub(super) at: u64,
    pub(super) root: T,
}

pub(super) struct Image<T> {
    pub(super) anchor: u64,
    pub(super) before_publish: bool,
    pub(super) root: T,
}

pub(super) enum Scan<T> {
    Empty,
    Gap(Option<T>),
    Exact(Image<T>),
    Later(Image<T>, Option<T>),
}

/// Where one retained publication places the scan. The anchor is the position at
/// which the image becomes usable and the flag records a publication still in
/// the future of the read target.
pub(super) enum Placement {
    Skip,
    Gap,
    Exact(u64, bool),
    Later(u64, bool),
}

/// The per-announcement decision, linked to `RTDB.Recovery.Cover.Opening.place`.
/// A cut above the target is ignored, a cut below the physical predecessor is a
/// gap, and otherwise the image is exact at the predecessor or later than it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if target < through {
        Placement::Skip
    } else if through < predecessor {
        Placement::Gap
    } else if through == predecessor {
        Placement::Exact(if target < announced { through } else { announced }, target < announced)
    } else {
        Placement::Later(if target < announced { through } else { announced }, target < announced)
    },
))]
pub(super) fn placement(predecessor: u64, target: u64, through: u64, announced: u64) -> Placement {
    if through > target {
        return Placement::Skip;
    }
    if !replay_order::admits_checkpoint(predecessor, through) {
        return Placement::Gap;
    }
    let before_publish = announced > target;
    let anchor = if before_publish { through } else { announced };
    if through == predecessor {
        Placement::Exact(anchor, before_publish)
    } else {
        Placement::Later(anchor, before_publish)
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Projection<F, T, E> = spec_fn(F) -> Result<Option<Announcement<T>>, E>;

pub(super) open spec fn basis<T>(state: Scan<T>) -> Option<T> {
    match state {
        Scan::Empty => None,
        Scan::Gap(saved) => saved,
        Scan::Exact(image) => Some(image.root),
        Scan::Later(_, saved) => saved,
    }
}

// Two independent backwards searches. In particular, selection never
// searches past a stale image to find a different one that clears the floor.
pub(super) open spec fn last<F, T, E>(
    frames: Seq<F>, project: Projection<F, T, E>, n: int, target: u64, exact: Option<u64>,
) -> Option<Announcement<T>>
    decreases n,
{
    if n <= 0 {
        None
    } else {
        match project(frames[n - 1]) {
            Ok(Some(b)) if b.through <= target && (exact is None || exact == Some(b.through))
                => Some(b),
            _ => last(frames, project, n - 1, target, exact),
        }
    }
}

pub(super) open spec fn read_prefix<F, T, E>(
    frames: Seq<F>, project: Projection<F, T, E>, n: int,
) -> bool {
    forall |i: int| 0 <= i < n ==> (#[trigger] project(frames[i])) is Ok
}

pub(super) open spec fn agrees<F, T, E>(
    frames: Seq<F>, project: Projection<F, T, E>, n: int, predecessor: u64, target: u64, state: Scan<T>,
) -> bool {
    let prior = match last(frames, project, n, target, Some(predecessor)) {
        Some(b) => Some(b.root),
        None => None,
    };
    &&& (predecessor < target ==> basis(state) == prior)
    &&& match last(frames, project, n, target, None) {
        None => state == Scan::<T>::Empty,
        Some(Announcement { through, at, root }) => {
            let image = Image { anchor: if at > target { through } else { at }, before_publish: at > target, root };
            if through < predecessor {
                state == Scan::Gap(if predecessor < target { prior } else { None })
            } else if through == predecessor {
                state == Scan::Exact(image)
            } else {
                state == Scan::Later(image, prior)
            }
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == basis(state)))]
fn into_basis<T>(state: Scan<T>) -> Option<T> {
    match state {
        Scan::Empty => None,
        Scan::Gap(saved) => saved,
        Scan::Exact(image) => Some(image.root),
        Scan::Later(_, saved) => saved,
    }
}

/// Visit even ineligible publications so that the first decoder error has
/// priority over selection and floor refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(project): Ghost<Projection<F, T, E>>
    requires
        forall |frame: &F| #[trigger] decode.requires((frame,)),
        forall |frame: &F, found: Result<Option<Announcement<T>>, E>|
            #[trigger] decode.ensures((frame,), found) ==> found == project(*frame),
    ensures match out {
        Ok(state) => read_prefix(frames@, project, frames@.len() as int)
            && agrees(frames@, project, frames@.len() as int, predecessor, target, state),
        Err(error) => exists |i: int| 0 <= i < frames@.len() && read_prefix(frames@, project, i)
            && #[trigger] project(frames@[i]) == Err(error),
    },
))]
pub(super) fn select<F, T, E, D>(
    frames: &[F], predecessor: u64, target: u64, decode: D,
) -> Result<Scan<T>, E>
where
    D: Fn(&F) -> Result<Option<Announcement<T>>, E>,
{
    let mut state = Scan::Empty;
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! { reveal(last); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= frames@.len(),
            read_prefix(frames@, project, i as int),
            agrees(frames@, project, i as int, predecessor, target, state),
            forall |frame: &F| #[trigger] decode.requires((frame,)),
            forall |frame: &F, found: Result<Option<Announcement<T>>, E>|
                #[trigger] decode.ensures((frame,), found) ==> found == project(*frame),
        decreases frames@.len() - i,
    ))]
    while i < frames.len() {
        let frame = &frames[i];
        let decoded = decode(frame);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(decode.ensures((frame,), decoded));
            assert(project(frames@[i as int]) == decoded);
            reveal(last);
        }
        match decoded {
            Err(error) => return Err(error),
            Ok(Some(Announcement { through, at, root })) => {
                state = match placement(predecessor, target, through, at) {
                    Placement::Skip => state,
                    Placement::Gap => Scan::Gap(if predecessor < target { into_basis(state) } else { None }),
                    Placement::Exact(anchor, before_publish) => Scan::Exact(Image { anchor, before_publish, root }),
                    Placement::Later(anchor, before_publish) =>
                        Scan::Later(Image { anchor, before_publish, root }, into_basis(state)),
                };
            }
            Ok(None) => {}
        }
        i += 1;
    }
    Ok(state)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn scan(rows: &[Result<(u64, u64, u8), u8>], target: u64) -> Result<Scan<u8>, u8> {
        select(rows, 24, target, |row| {
            let (through, at, root) = (*row)?;
            Ok(Some(Announcement { through, at, root }))
        })
    }

    #[test]
    fn a_gap_masks_selection_but_only_drops_an_unusable_basis() {
        let rows = [Ok((24, 25, 1)), Ok((23, 26, 2)), Ok((25, 28, 3)), Ok((28, 29, 4))];
        assert!(matches!(scan(&rows[..2], 24), Ok(Scan::Gap(None))));
        assert!(matches!(scan(&rows[..2], 27), Ok(Scan::Gap(Some(1)))));
        assert!(matches!(scan(&rows, 27), Ok(Scan::Later(
            Image { anchor: 25, before_publish: true, root: 3 }, Some(1),
        ))));
    }

    #[test]
    fn a_later_exact_basis_replaces_both_slots() {
        let rows = [Ok((24, 25, 1)), Ok((25, 26, 2)), Ok((24, 27, 3))];
        assert!(matches!(scan(&rows, 27), Ok(Scan::Exact(
            Image { anchor: 27, before_publish: false, root: 3 },
        ))));
    }

    #[test]
    fn placement_separates_a_stale_cut_from_a_future_publication() {
        assert!(matches!(placement(24, 27, 23, 26), Placement::Gap));
        assert!(matches!(placement(24, 27, 28, 29), Placement::Skip));
        assert!(matches!(placement(24, 27, 24, 28), Placement::Exact(24, true)));
        assert!(matches!(placement(24, 27, 25, 27), Placement::Later(27, false)));
    }

    #[test]
    fn a_gap_cannot_conceal_a_later_decoder_failure() {
        let rows = [Ok((23, 26, 1)), Err(2), Err(3)];
        assert!(matches!(scan(&rows, 27), Err(2)));
    }
}
