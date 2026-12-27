//! Move settlement, control selection and exact successor evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Settlement {
    Landed,
    Moved,
    Reprepare,
    Resend,
    Stale,
    Superseded,
}

pub enum Review {
    Control,
    Another,
    Unclear,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn review(read: Settlement) -> Review {
    match read {
        Settlement::Landed => Review::Control,
        Settlement::Moved | Settlement::Reprepare => Review::Another,
        Settlement::Resend | Settlement::Stale | Settlement::Superseded => Review::Unclear,
    }
}

pub open spec fn selected_by(digest: Option<bool>) -> bool {
    digest == Some(true)
}

pub open spec fn following(cut: u64) -> Option<u64> {
    if cut == u64::MAX { None } else { Some((cut + 1) as u64) }
}

pub open spec fn exact(next: Option<u64>, observed: u64) -> bool {
    next == Some(observed)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == version, out.1 == recorded, out.2 == epoch,
))]
pub(crate) fn sealed_cut(version: u64, recorded: u64, epoch: u64) -> (u64, u64, u64) {
    (version, recorded, epoch)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == review(read),
))]
pub(crate) fn settlement(read: Settlement) -> Review {
    match read {
        Settlement::Landed => Review::Control,
        Settlement::Moved | Settlement::Reprepare => Review::Another,
        Settlement::Resend | Settlement::Stale | Settlement::Superseded => Review::Unclear,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match opened { Some((control, true)) => Some(control), _ => None },
))]
pub(crate) fn candidate<T>(opened: Option<(T, bool)>) -> Option<T> {
    match opened {
        Some((control, true)) => Some(control),
        Some((_, false)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same { Some(control) } else { None },
))]
pub(crate) fn matching_control<T>(control: T, same: bool) -> Option<T> {
    if same { Some(control) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (forall|j: int| 0 <= j < 32 ==> #[trigger] left@[j] == right@[j]),
))]
pub(crate) fn same_digest(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 32,
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected_by(digest),
))]
pub(crate) fn selected(digest: Option<bool>) -> bool {
    match digest { Some(equal) => equal, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == following(cut),
))]
pub(crate) fn successor(cut: u64) -> Option<u64> {
    if cut == u64::MAX { None } else { Some(cut + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exact(next, observed),
))]
pub(crate) fn exact_version(next: Option<u64>, observed: u64) -> bool {
    match next { Some(version) => version == observed, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (selected_by(digest), exact(following(cut), observed)),
))]
pub(crate) fn seal_evidence(cut: u64, observed: u64, digest: Option<bool>) -> (bool, bool) {
    (selected(digest), exact_version(successor(cut), observed))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match open { Some(roots) => Ok(roots), None => Err(()) },
))]
pub(crate) fn deadline_roots<T>(open: Option<T>) -> Result<T, ()> {
    match open { Some(roots) => Ok(roots), None => Err(()) }
}

/// A failed observation proves nothing. An empty slot or a different move proves release.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selected == Some(None) || selected == Some(Some(false))),
))]
pub(crate) fn move_gone(selected: Option<Option<bool>>) -> bool {
    match selected {
        Some(None) | Some(Some(false)) => true,
        None | Some(Some(true)) => false,
    }
}
