//! Pure Verus-verified successor-chain bounds and leased-read refresh decisions for `catalog/successors.rs`.
//!
//! `verification/verus/w9_we_steps` and `verification/verus/w50_a01_steps` mount this file and
//! `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replacement_data_spec(previous, patch),
))]
pub(super) fn replacement_data<T>(previous: Option<T>, patch: Option<T>) -> Option<T> {
    match patch { Some(data) => Some(data), None => previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures seal is None ==> out == Ok(None),
        seal matches Some(key) ==> out == match name { Some(n) => Ok(Some((n, key))), None => Err(()) },
))]
pub(super) fn sealed_name<N, S>(name: Option<N>, seal: Option<S>) -> Result<Option<(N, S)>, ()> {
    match (name, seal) {
        (_, None) => Ok(None),
        (None, Some(_)) => Err(()),
        (Some(n), Some(key)) => Ok(Some((n, key))),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (owner_matches matches Some(same) && same),
))]
// lean-link: erase_review = RTDB.Erase.Review.KeepArtefact
pub(super) fn keep_artefact(owner_matches: Option<bool>) -> bool {
    match owner_matches { Some(same) => same, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if changed { (None, None, None) } else { (cold, pair, directory) },
))]
pub(super) fn data_binding<C, P, D>(
    changed: bool, cold: Option<C>, pair: Option<P>, directory: Option<D>,
) -> (Option<C>, Option<P>, Option<D>) {
    if changed { (None, None, None) } else { (cold, pair, directory) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match missing { Some(absent) => absent, None => punctured },
))]
pub(super) fn puncture_error<E>(punctured: E, missing: Option<E>) -> E {
    match missing { Some(absent) => absent, None => punctured }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_review = RTDB.Erase.Review.replacementData
pub(super) closed spec fn replacement_data_spec<T>(previous: Option<T>, patch: Option<T>) -> Option<T> {
    match patch { Some(replacement) => Some(replacement), None => previous }
}

// lean-link: erase_review = RTDB.Erase.Review.overlayAfter
pub(super) closed spec fn overlay_after_spec<T>(previous: Option<T>, patch: Option<T>, writes_data: bool) -> Option<T> {
    if writes_data { None } else {
        match patch { Some(current) => Some(current), None => previous }
    }
}

}

/// An explicitly empty overlay ends the search without installing a page view.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (pages > 0)))]
// lean-link: erase_review = RTDB.Erase.Review.AttachOverlay
pub(super) fn attach_overlay(pages: usize) -> bool {
    pages != 0
}

/// A new data object starts its own chain, even if its metadata also supplies an overlay.
/// A metadata-only patch can replace the overlay with an explicitly empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == overlay_after_spec(previous, patch, writes_data)))]
pub(super) fn overlay_after<T>(previous: Option<T>, patch: Option<T>, writes_data: bool) -> Option<T> {
    if writes_data { return None; }
    match patch {
        Some(overlay) => Some(overlay),
        None => previous,
    }
}

/// Whether a metadata successor walk exceeded the maximum chain length `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(exceeded =>
    ensures
        exceeded == (links > limit),
))]
pub fn successor_chain_exceeded(links: usize, limit: usize) -> bool {
    links > limit
}

/// Whether a page-overlay successor hop reached the chain length bound `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(exhausted =>
    ensures
        exhausted == (hop >= limit),
))]
pub fn successor_hop_exhausted(hop: usize, limit: usize) -> bool {
    hop >= limit
}

/// Whether `LineageSuccessors::follow` must re-resolve fresh after observing a successor on a leased read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (followed_some && is_leased)))]
// lean-link: erase_review = RTDB.Erase.Review.RefreshView
pub fn should_reread_fresh(followed_some: bool, is_leased: bool) -> bool {
    followed_some && is_leased
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_data_replacement_severs_every_earlier_page_link() {
        let held = overlay_after(None, Some(vec![7]), false);
        let held = overlay_after(held, None, false);
        assert_eq!(held, Some(vec![7]));
        assert!(attach_overlay(held.as_ref().unwrap().len()));
        let empty = overlay_after(held, Some(Vec::new()), false);
        assert_eq!(empty, Some(Vec::new()));
        assert!(!attach_overlay(empty.as_ref().unwrap().len()));
        let fresh = overlay_after(empty, Some(vec![9]), true);
        assert_eq!(fresh, None);
        assert_eq!(overlay_after(fresh, None, false), None);
    }
}
