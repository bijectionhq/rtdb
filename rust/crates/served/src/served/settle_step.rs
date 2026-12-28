//! How far one pass walks back for the end of a served segment, and what the open claims of an ended node still wait for.
//!
//! `verification/verus/served_break` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The steps that the pass has done after one more, or none if it stops here. The next pass goes on at the same place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> steps + 1 < limit,
        out matches Some(done) ==> done == steps + 1,
))]
pub(super) fn walks_on(steps: usize, limit: usize) -> Option<usize> {
    if limit > 0 && steps < limit - 1 { Some(steps + 1) } else { None }
}

/// A pass reports its last refusal. The append comes after all walks, so its refusal takes precedence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if next is Err { next } else { prior },
))]
pub(super) fn pass_after<E>(prior: Result<(), E>, next: Result<(), E>) -> Result<(), E> {
    match next {
        Ok(()) => prior,
        Err(refusal) => Err(refusal),
    }
}

/// The claims of a node after its settlements.
pub enum Open {
    Settled,
    /// Every open claim is on a segment that its database's head still names, so nothing decides it yet.
    Waiting,
    Undecided,
}

/// `unended` counts the open claims whose checked head still names their segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires unended <= open_count,
    ensures
        out is Settled <==> open_count == 0,
        out is Waiting <==> open_count > 0 && unended == open_count,
))]
pub fn open(open_count: usize, unended: usize) -> Open {
    if open_count == 0 {
        Open::Settled
    } else if unended >= open_count {
        Open::Waiting
    } else {
        Open::Undecided
    }
}

#[cfg(test)]
mod tests {
    use super::pass_after;

    #[test]
    fn a_pass_returns_the_last_walk_refusal_unless_the_append_fails() {
        let started = pass_after::<u8>(Ok(()), Ok(()));
        assert_eq!(started, Ok(()));
        let first = pass_after(started, Err(1));
        assert_eq!(first, Err(1));
        let walks = pass_after(pass_after(first, Err(2)), Ok(()));
        assert_eq!(pass_after(walks, Ok(())), Err(2));
        assert_eq!(pass_after(walks, Err(3)), Err(3));
    }
}
