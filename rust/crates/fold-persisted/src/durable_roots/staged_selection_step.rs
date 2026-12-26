//! Pair a sealed birth selection with its own child's key and preserve any failure to destroy it.
#![allow(unexpected_cfgs)]

use super::root_evidence;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn selected<T>(child: u128, image: Option<(u128, usize, T)>) -> Option<T> {
    match image {
        Some((owner, bytes, payload)) => if owner == child && bytes > 0 { Some(payload) } else { None },
        None => None,
    }
}

pub(super) open spec fn ending<E>(reply: Result<(), E>, unreadable: bool) -> Result<(), E> {
    match reply {
        Ok(()) => Ok(()),
        Err(error) => if unreadable { Ok(()) } else { Err(error) },
    }
}
}

/// Ask the same image gate as a birth read, without copying any ciphertext.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> size > 0))]
pub(super) fn keeps_selection(size: usize) -> bool {
    root_evidence::staged_image(Some((size, ()))).is_some()
}

/// This birth supplies its own parent. Its filtered catalog may still belong to a lost predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owner == child))]
pub(super) fn owns_filter(parent: u128, child: u128, owner: u128) -> bool {
    root_evidence::filtered_birth(parent, parent, child, Some((owner, ()))).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owner == child && size != 0))]
pub(super) fn eligible(parent: u128, child: u128, owner: u128, size: usize) -> bool {
    owns_filter(parent, child, owner) && keeps_selection(size)
}

/// Return the exact sealed bytes or no filter at all, including for a whole birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == selected(child, image)))]
pub(super) fn owned_filter<T>(parent: u128, child: u128, image: Option<(u128, usize, T)>) -> Option<T> {
    match image {
        Some((owner, size, bytes)) if eligible(parent, child, owner, size) => Some(bytes),
        _ => None,
    }
}

/// Keep the key's child and ciphertext together when looking up lineage after this decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match selected(child, image) {
        Some(bytes) => Some((child, bytes)),
        None => None,
    },
))]
pub(super) fn selection<T>(parent: u128, child: u128, image: Option<(u128, usize, T)>) -> Option<(u128, T)> {
    match owned_filter(parent, child, image) {
        Some(bytes) => Some((child, bytes)),
        None => None,
    }
}

/// Bind the unreadable-unit comparison to the exact failure that produced it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(unreadable, (&error,)),
    ensures out.1 == error, call_ensures(unreadable, (&error,), out.0),
))]
pub(super) fn destroyed<E, F: FnOnce(&E) -> bool>(error: E, unreadable: F) -> (bool, E) {
    (unreadable(&error), error)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(unreadable, (&error,)),
    ensures
        call_ensures(unreadable, (&error,), out is Ok),
        out == ending(Err(error), out is Ok),
))]
pub(super) fn failed_puncture<E, F: FnOnce(&E) -> bool>(error: E, unreadable: F) -> Result<(), E> {
    root_evidence::staged_puncture(Err(destroyed(error, unreadable)))
}

/// A successful puncture is final. A failed one is final only if the unit was already unreadable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires reply matches Err(error) ==> call_requires(unreadable, (&error,)),
    ensures
        reply matches Err(error) ==> call_ensures(unreadable, (&error,), out is Ok),
        out == ending(reply, out is Ok),
))]
pub(super) fn punctured<E, F: FnOnce(&E) -> bool>(reply: Result<(), E>, unreadable: F) -> Result<(), E> {
    match reply {
        Ok(()) => Ok(()),
        Err(error) => failed_puncture(error, unreadable),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_blob::error::{UNIT_KEY_MISSING, UNIT_UNREADABLE};

    #[test]
    fn only_a_nonempty_image_of_the_requested_child_carries_a_key() {
        let image = Some((11, 3, b"abc"));
        assert_eq!(selection(2, 11, image), Some((11, b"abc")));
        assert_eq!(selection(2, 12, image), None);
        assert_eq!(selection(2, 11, Some((11, 0, b""))), None);
        assert_eq!(selection::<&[u8]>(2, 11, None), None);
    }

    #[test]
    fn a_missing_key_is_not_a_punctured_unit() {
        assert_eq!(punctured(Err(UNIT_UNREADABLE), |code| *code == UNIT_UNREADABLE), Ok(()));
        assert_eq!(punctured(Err(UNIT_KEY_MISSING), |code| *code == UNIT_UNREADABLE), Err(UNIT_KEY_MISSING));
        assert_eq!(punctured::<u8, _>(Ok(()), |_| panic!("no failure to classify")), Ok(()));
    }
}
