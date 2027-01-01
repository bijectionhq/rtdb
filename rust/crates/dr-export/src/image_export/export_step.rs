//! Replay bounds and evidence accumulated for an exported cut.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A readable older image takes precedence over damage to a newer root.
/// With no image, preserve the difference between damage and absence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match image { Some(base) => Ok(base), None => Err(damaged) },
))]
pub(super) fn replay_base_step<T, E>(image: Option<T>, damaged: Option<E>) -> Result<T, Option<E>> {
    match image {
        Some(base) => Ok(base),
        None => Err(damaged),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> requested <= committed))]
pub(super) fn is_committed(committed: u64, requested: u64) -> bool {
    requested <= committed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cut <= root))]
fn is_in_root(root: u64, cut: u64) -> bool {
    cut <= root
}

/// Even a cut at the root needs its own record to witness the writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= cut,
        root < cut ==> out == root + 1,
        root >= cut ==> out == cut,
))]
pub(super) fn scan_from(root: u64, cut: u64) -> u64 {
    if is_in_root(root, cut) { cut } else { root + 1 }
}

/// Poll only while the cursor still names a position in the inclusive scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match cursor {
        Some(lsn) => if lsn <= through { Some(lsn) } else { None },
        None => None,
    },
))]
pub(super) fn expected_position(cursor: Option<u64>, through: u64) -> Option<u64> {
    match cursor {
        Some(lsn) if lsn <= through => Some(lsn),
        _ => None,
    }
}

/// A missing or out-of-order frame is a gap. Only an exact frame advances the cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match observed {
        Some((at, frame)) => if at == expected {
            Some((frame, if at == u64::MAX { None } else { Some((at + 1) as u64) }))
        } else { None },
        None => None,
    },
))]
pub(super) fn accept_frame<T>(expected: u64, observed: Option<(u64, T)>) -> Option<(T, Option<u64>)> {
    match observed {
        Some((at, frame)) if at == expected => Some((frame, at.checked_add(1))),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match recorded { Some(time) => time, None => prior },
))]
pub(super) fn time_after<T>(prior: T, recorded: Option<T>) -> T {
    match recorded { Some(time) => time, None => prior }
}

/// An empty suffix leaves the root's position and time together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match last { Some(pair) => pair, None => base },
))]
pub(super) fn reaches<T>(base: (u64, T), last: Option<(u64, T)>) -> (u64, T) {
    match last { Some(pair) => pair, None => base }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if at_cut { Some(epoch) } else { prior },
))]
pub(super) fn tenure_of<T>(prior: Option<T>, at_cut: bool, epoch: T) -> Option<T> {
    if at_cut { Some(epoch) } else { prior }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: export_checkpoint = RTDB.Writer.ExportCheckpoint.receiptStatus
pub(super) open spec fn receipt_status_spec<T, E>(lookup: Result<Option<T>, E>) -> Result<bool, E> {
    match lookup {
        Err(reason) => Err(reason),
        Ok(record) => match record {
            None => Ok(false),
            Some(_) => Ok(true),
        },
    }
}
}

/// Only a published receipt settles the erase. A failed read cannot answer either way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == receipt_status_spec(lookup)))]
pub(super) fn receipt_status<T, E>(lookup: Result<Option<T>, E>) -> Result<bool, E> {
    match lookup {
        Ok(Some(_)) => Ok(true),
        Ok(None) => Ok(false),
        Err(error) => Err(error),
    }
}


/// A root frame can witness the cut epoch without contributing a suffix record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if at_cut { Some(epoch) } else { prior }),
        out.1 == (if in_suffix { Some(frame) } else { None }),
))]
pub(super) fn frame_step<E, F>(
    prior: Option<E>, at_cut: bool, epoch: E, in_suffix: bool, frame: F,
) -> (Option<E>, Option<F>) {
    let witness = tenure_of(prior, at_cut, epoch);
    (witness, if in_suffix { Some(frame) } else { None })
}

/// Only an exhausted walk closes the set. A failed page or file invalidates the image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match item {
        None => out == Ok(None),
        Some(Ok(object)) => out == Ok(Some(object)),
        Some(Err(error)) => out == Err(error),
    },
))]
pub(super) fn next_object<T, E>(item: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match item {
        None => Ok(None),
        Some(Ok(object)) => Ok(Some(object)),
        Some(Err(error)) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (family@ == catalog@),
))]
pub(super) fn catalog_section(family: &str, catalog: &str) -> bool {
    family == catalog
}

#[cfg(test)]
#[test]
fn export_distinguishes_witnesses_publications_and_failed_walks() {
    assert_eq!(frame_step(None, true, 5, false, 1), (Some(5), None));
    assert_eq!(frame_step(Some(5), false, 6, true, 2), (Some(5), Some(2)));
    assert_eq!(next_object::<u8, u8>(None), Ok(None));
    assert_eq!(next_object::<u8, u8>(Some(Err(7))), Err(7));
    assert_eq!(next_object::<u8, u8>(Some(Ok(3))), Ok(Some(3)));
    assert!(catalog_section("catalog", "catalog"));
    assert!(!catalog_section("catalog_extra", "catalog"));
}
