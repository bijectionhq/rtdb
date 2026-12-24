//! An edit of a record that carries the number of its last edit. The caller names the number that it saw.
//! Verus area `numbered_edit`.

#![allow(unexpected_cfgs)]

use super::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The number that stands. A place without a record is at zero.
pub open spec fn number_of(held: Option<u64>) -> u64 {
    match held { Some(at) => at, None => 0 }
}

/// The record says what the edit asks for, at the number that the caller saw or at the one that this edit gives.
pub open spec fn repeats(held: Option<u64>, same: bool, seen: u64) -> bool {
    held matches Some(at) && same && (at == seen || at as int == seen + 1)
}

}

/// Judges an edit by a caller that saw the number `seen`. `same` says that the held record has the content of the edit.
///
/// Another edit since then refuses it, and so does the end of the numbers. The edit itself, repeated after a lost answer,
/// finds its own record and writes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => repeats(held, same, seen),
    Ruling::Write(next) => !repeats(held, same, seen) && number_of(held) == seen && next as int == seen + 1,
    Ruling::Refuse(_) => !repeats(held, same, seen) && (number_of(held) != seen || seen == u64::MAX),
}))]
pub(super) fn numbering(held: Option<u64>, same: bool, seen: u64) -> Ruling<u64, ()> {
    let (at, recorded) = match held {
        Some(at) => (at, same && (at == seen || (at > 0 && at - 1 == seen))),
        None => (0, false),
    };
    if recorded {
        Ruling::Keep
    } else if at == seen && seen < u64::MAX {
        Ruling::Write(seen + 1)
    } else {
        Ruling::Refuse(())
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_edit_writes_once_and_only_over_the_number_that_its_caller_saw() {
        assert_eq!(numbering(None, false, 0), Ruling::Write(1));
        assert_eq!(numbering(Some(1), true, 0), Ruling::Keep, "the repeat of a write whose answer was lost");
        assert_eq!(numbering(Some(1), false, 0), Ruling::Refuse(()));
        assert_eq!(numbering(Some(1), true, 1), Ruling::Keep);
        assert_eq!(numbering(Some(3), true, 1), Ruling::Refuse(()), "the same content of a later edit");
        assert_eq!(numbering(Some(u64::MAX), false, u64::MAX), Ruling::Refuse(()));
    }
}
