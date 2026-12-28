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

// lean-link: checkpoint_readback
pub(super) struct Image<T> {
    pub(super) anchor: u64,
    pub(super) before_publish: bool,
    pub(super) root: T,
}

// lean-link: checkpoint_readback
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

/// Selection can read announcements after the requested cut. Only
/// records through that cut may enter replay. An unsupported frame
/// interrupts the read exactly when it is the next one still owed.
pub(super) enum Extent {
    Complete(u64),
    Interrupted,
    Gap,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == {
        let last = predecessor + count;
        if target < predecessor || last > u64::MAX {
            Extent::Gap
        } else {
            match extension {
                Some(at) => if at != last + 1 { Extent::Gap }
                    else if at <= target { Extent::Interrupted }
                    else { Extent::Complete((target - predecessor) as u64) },
                None => if last < target { Extent::Gap }
                    else { Extent::Complete((target - predecessor) as u64) },
            }
        }
    },
))]
// lean-link: checkpoint_readback = RTDB.Recovery.Tail.extent
pub(super) fn extent(predecessor: u64, target: u64, count: u64, extension: Option<u64>) -> Extent {
    let Some(last) = predecessor.checked_add(count) else { return Extent::Gap; };
    let Some(needed) = target.checked_sub(predecessor) else { return Extent::Gap; };
    if let Some(at) = extension {
        if replay_order::following(last) != Some(at) { return Extent::Gap; }
        if at <= target { return Extent::Interrupted; }
    }
    if count < needed { return Extent::Gap; }
    Extent::Complete(needed)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn clipped<T>(
    original: Seq<T>, retained: Seq<T>, predecessor: u64, target: u64, extension: Option<u64>, out: Extent,
) -> bool {
    &&& (out is Gap) <==> (
        target < predecessor || predecessor + original.len() > u64::MAX
        || match extension {
            Some(at) => at != predecessor + original.len() + 1,
            None => predecessor + original.len() < target,
        }
    )
    &&& out matches Extent::Complete(n) ==> (
        n <= original.len() && predecessor + n == target
        && retained == original.take(n as int)
        && (extension matches Some(at) ==> at > target)
    )
    &&& !(out is Complete) ==> retained == original
    &&& out is Interrupted ==> (
        extension is Some && extension.unwrap() <= target
        && extension.unwrap() == predecessor + original.len() + 1
    )
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    clipped(old(frames)@, final(frames)@, predecessor, target, extension, out),
))]
pub(super) fn clip<T>(frames: &mut Vec<T>, predecessor: u64, target: u64, extension: Option<u64>) -> Extent {
    let result = extent(predecessor, target, frames.len() as u64, extension);
    if let Extent::Complete(n) = result {
        frames.truncate(n as usize);
    }
    result
}

/// A state returned with an unsupported frame must already name the
/// selected root and stop exactly at the frame's predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (applied + 1 == at && at <= target && match anchor {
        None => true,
        Some(publication) => publication <= applied,
    }),
))]
// lean-link: checkpoint_readback = RTDB.Recovery.Tail.resumable
pub(super) fn resumable(applied: u64, at: u64, target: u64, anchor: Option<u64>) -> bool {
    if at > target || replay_order::following(applied) != Some(at) { return false; }
    match anchor {
        None => true,
        Some(publication) => applied >= publication,
    }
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
// lean-link: checkpoint_readback = RTDB.Recovery.Cover.Opening.place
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

pub(super) open spec fn decodes_as<F, T, E, D: Fn(&F) -> Result<Option<Announcement<T>>, E>>(
    decode: D, project: Projection<F, T, E>,
) -> bool {
    forall |frame: &F, found: Result<Option<Announcement<T>>, E>|
        #[trigger] decode.ensures((frame,), found) ==> found == project(*frame)
}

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

/// What one retained frame announces: the publication its sections decode to, at the frame's own position. A frame with
/// no publication announces nothing. One that is not an exact publication of an earlier cut of its stream fails the scan,
/// so the scan never passes over it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires published matches Some(root) ==>
        call_requires(through, (&root,)) && call_requires(exact, (&root,)) && call_requires(refused, ()),
    ensures match out {
        Ok(None) => published is None,
        Ok(Some(found)) => found.at == at && published == Some(found.root)
            && call_ensures(through, (&found.root,), found.through) && call_ensures(exact, (&found.root,), Ok(true)),
        Err(error) => published matches Some(root)
            && (call_ensures(exact, (&root,), Err(error))
                || call_ensures(exact, (&root,), Ok(false)) && call_ensures(refused, (), error)),
    },
))]
pub(super) fn announced<T, E, Through, Exact, Refusal>(
    at: u64, published: Option<T>, through: Through, exact: Exact, refused: Refusal,
) -> Result<Option<Announcement<T>>, E>
where
    Through: Fn(&T) -> u64, Exact: Fn(&T) -> Result<bool, E>, Refusal: Fn() -> E,
{
    let Some(root) = published else { return Ok(None); };
    match exact(&root) {
        Ok(true) => {
            let through = through(&root);
            Ok(Some(Announcement { through, at, root }))
        }
        Ok(false) => Err(refused()),
        Err(error) => Err(error),
    }
}

/// Visit even ineligible publications so that the first decoder error has
/// priority over selection and floor refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall |frame: &F| #[trigger] decode.requires((frame,)),
        exists |project: Projection<F, T, E>| #[trigger] decodes_as(decode, project),
    ensures forall |project: Projection<F, T, E>| #[trigger] decodes_as(decode, project) ==> match out {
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
            forall |frame: &F| #[trigger] decode.requires((frame,)),
            forall |project: Projection<F, T, E>| #[trigger] decodes_as(decode, project) ==>
                read_prefix(frames@, project, i as int)
                && agrees(frames@, project, i as int, predecessor, target, state),
        decreases frames@.len() - i,
    ))]
    while i < frames.len() {
        let frame = &frames[i];
        let decoded = decode(frame);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(decode.ensures((frame,), decoded));
            assert forall |project: Projection<F, T, E>| #[trigger] decodes_as(decode, project) implies
                project(frames@[i as int]) == decoded by {}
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

/// Open the full retained range before discarding lookahead. Both the
/// last eligible image and its independent admission basis are selected
/// from the original frames. A decoder error leaves the vector intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall |frame: &F| #[trigger] decode.requires((frame,)),
        exists |project: Projection<F, T, E>| #[trigger] decodes_as(decode, project),
    ensures forall |project: Projection<F, T, E>| #[trigger] decodes_as(decode, project) ==> match out {
        Ok((scan, extent)) =>
            read_prefix(old(frames)@, project, old(frames)@.len() as int)
            && agrees(old(frames)@, project, old(frames)@.len() as int, predecessor, target, scan)
            && clipped(old(frames)@, final(frames)@, predecessor, target, extension, extent),
        Err(error) => final(frames)@ == old(frames)@
            && exists |i: int| 0 <= i < old(frames)@.len() && read_prefix(old(frames)@, project, i)
                && #[trigger] project(old(frames)@[i]) == Err(error),
    },
))]
pub(super) fn prepare<F, T, E, D>(
    frames: &mut Vec<F>, predecessor: u64, target: u64, extension: Option<u64>, decode: D,
) -> Result<(Scan<T>, Extent), E>
where
    D: Fn(&F) -> Result<Option<Announcement<T>>, E>,
{
    let scan = select(frames.as_slice(), predecessor, target, decode)?;
    let replay = clip(frames, predecessor, target, extension);
    Ok((scan, replay))
}

/// Why an opening refuses its prepared scan: the selected image's admission basis lies below the retained log, or the
/// retained frames do not reach the target.
// lean-link: checkpoint_readback
pub(super) enum Refused {
    NoBasis,
    Unavailable,
}

/// What the asynchronous open installs from a prepared scan: the image to read, the admission basis of a later
/// image, and whether replay stops at an unsupported frame still owed.
// lean-link: checkpoint_readback
pub(super) struct Opened<T> {
    pub(super) image: Option<Image<T>>,
    pub(super) basis: Option<T>,
    pub(super) interrupted: bool,
}

/// The caller's decision on a prepared scan, in the order `Committed::open` takes it: a gap refuses for want of a
/// basis before an incomplete extent refuses for want of frames.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match scan {
        Scan::Gap(_) => Err(Refused::NoBasis),
        _ => match extent {
            Extent::Gap => Err(Refused::Unavailable),
            _ => Ok(Opened {
                image: match scan {
                    Scan::Exact(image) => Some(image),
                    Scan::Later(image, _) => Some(image),
                    _ => None,
                },
                basis: match scan {
                    Scan::Later(_, basis) => basis,
                    _ => None,
                },
                interrupted: extent is Interrupted,
            }),
        },
    },
))]
// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.opening
pub(super) fn opening<T>(scan: Scan<T>, extent: Extent) -> Result<Opened<T>, Refused> {
    let (image, basis) = match scan {
        Scan::Gap(_) => return Err(Refused::NoBasis),
        Scan::Empty => (None, None),
        Scan::Exact(image) => (Some(image), None),
        Scan::Later(image, basis) => (Some(image), basis),
    };
    let interrupted = match extent {
        Extent::Gap => return Err(Refused::Unavailable),
        Extent::Complete(_) => false,
        Extent::Interrupted => true,
    };
    Ok(Opened { image, basis, interrupted })
}

#[cfg(verus_keep_ghost)]
verus! {

/// Where replay starts over an image, before the end of the position range.
// lean-link: replay_start = RTDB.System.Multi.PartialDrop.firstReplayed
pub(super) open spec fn replayed_from(floor: nat, image: nat, checked: bool) -> Option<nat> {
    if floor > image + 1 {
        None
    } else if checked {
        Some(floor)
    } else {
        Some(image + 1)
    }
}

} // verus!

/// The first position to replay in a log that begins at `floor`, over an image that holds every record through `image`.
/// The records under the image are checked from the root at their predecessor. A drop that stopped partway can leave the
/// log to begin where no root is kept. Replay then starts right above the image, and leaves out only what the image holds.
/// `None` where the log begins above the position after the image: neither holds the records between the two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if floor > image + 1 { None }
        else if checked { Some(floor) }
        else if image < u64::MAX { Some((image + 1) as u64) }
        else { None },
    out matches Some(first) ==> floor <= first <= image + 1 && replayed_from(floor as nat, image as nat, checked) == Some(first as nat),
    out is None ==> replayed_from(floor as nat, image as nat, checked) is None || image == u64::MAX && !checked,
))]
pub(super) fn first_replayed(floor: u64, image: u64, checked: bool) -> Option<u64> {
    match replay_order::following(image) {
        Some(above) => if floor > above { None } else if checked { Some(floor) } else { Some(above) },
        None => if checked { Some(floor) } else { None },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_log_that_begins_at_no_kept_root_replays_from_its_image() {
        assert_eq!(first_replayed(4, 9, true), Some(4));
        assert_eq!(first_replayed(4, 9, false), Some(10));
        assert_eq!(first_replayed(4, u64::MAX, false), None);
        assert_eq!([true, false].map(|checked| first_replayed(10, 9, checked)), [Some(10); 2]);
        assert_eq!([true, false].map(|checked| first_replayed(11, 9, checked)), [None; 2], "nothing holds record 10");
    }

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

    #[test]
    fn select_before_clipping_keeps_a_future_publication_out_of_replay() {
        let mut frames: Vec<Result<(u64, u64, u8), u8>> =
            vec![Ok((2, 4, 1)), Ok((4, 5, 2)), Ok((5, 6, 3))];
        let selected = prepare(&mut frames, 3, 4, Some(7), |row| {
            let (through, at, root) = (*row)?;
            Ok::<_, u8>(Some(Announcement { through, at, root }))
        });
        assert!(matches!(selected, Ok((
            Scan::Later(Image { anchor: 4, before_publish: true, root: 2 }, None),
            Extent::Complete(1),
        ))));
        assert_eq!(frames, [Ok((2, 4, 1))]);
    }

    #[test]
    fn a_decoder_error_past_the_cut_precedes_clipping_and_preserves_input() {
        let mut frames: Vec<Result<(u64, u64), u8>> = vec![Ok((2, 4)), Err(7), Err(8)];
        let calls = std::cell::Cell::new(0);
        let selected = prepare(&mut frames, 3, 4, None, |row| {
            calls.set(calls.get() + 1);
            let (through, at) = (*row)?;
            Ok::<_, u8>(Some(Announcement { through, at, root: () }))
        });
        assert!(matches!(selected, Err(7)));
        assert_eq!(calls.get(), 2);
        assert_eq!(frames, [Ok((2, 4)), Err(7), Err(8)]);
    }

    #[test]
    fn an_interrupted_replay_releases_only_at_the_first_unread_frame_after_the_anchor() {
        let mut frames = vec![11, 12];
        assert!(matches!(clip(&mut frames, 10, 13, None), Extent::Gap));
        assert!(matches!(clip(&mut frames, 10, 13, Some(14)), Extent::Gap));
        assert!(matches!(clip(&mut frames, 10, 13, Some(13)), Extent::Interrupted));
        assert_eq!(frames, [11, 12]);
        assert!(resumable(12, 13, 13, Some(12)));
        assert!(!resumable(12, 13, 13, Some(13)));
        assert!(!resumable(11, 13, 13, Some(10)));
        assert!(!resumable(12, 13, 12, None));
        assert!(matches!(extent(u64::MAX, u64::MAX, 0, None), Extent::Complete(0)));
        assert!(matches!(extent(u64::MAX, u64::MAX, 1, None), Extent::Gap));
        assert!(!resumable(u64::MAX, 0, u64::MAX, None));
    }
}
