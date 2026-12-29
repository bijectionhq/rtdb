//! A checkpoint cut must include the retained history and the last change of every block.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn covers_history(floor: u64, latest: Option<u64>, through: u64) -> bool {
    floor <= through && match latest {
        Some(at) => at <= through,
        None => true,
    }
}

pub(super) open spec fn covers_block(last_change: u64, through: u64) -> bool {
    last_change <= through
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covers_history(floor, latest, through)))]
pub(super) fn history_fits(floor: u64, latest: Option<u64>, through: u64) -> bool {
    if floor > through { return false; }
    match latest {
        Some(at) => at <= through,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covers_block(last_change, through)))]
pub(super) fn block_fits(last_change: u64, through: u64) -> bool {
    through >= last_change
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fresh is None ==> call_requires(previous, ()),
    ensures
        fresh is Some ==> out == fresh,
        fresh is None ==> call_ensures(previous, (), out),
))]
pub(super) fn projected_image<T, F: FnOnce() -> Option<T>>(fresh: Option<T>, previous: F) -> Option<T> {
    match fresh {
        Some(image) => Some(image),
        None => previous(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> present, out matches Some(value) ==> value == batch,
))]
pub(super) fn projected_batch<T>(present: bool, batch: T) -> Option<T> {
    if present { Some(batch) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_missing_images_consult_the_prior_checkpoint() {
        assert_eq!(projected_image(Some(2), || unreachable!()), Some(2));
        assert_eq!(projected_image(None, || Some(1)), Some(1));
        assert_eq!(projected_batch(false, 1), None);
        assert_eq!(projected_batch(true, 1), Some(1));
    }
}
