//! What a pool answers to another one that asks it to arm dues of a database that it holds.
//!
//! A node may write only its own pool's queue, so a due that follows a database into another pool is asked for there. The
//! pool that is asked decides from its own records. The request carries no result, no permission and no time, so a pool
//! with wrong or stolen credentials can at worst cause a run that finds nothing to do, and [`take`] bounds how many.
//!
//! `verification/verus/due_asked` mounts this file. `RTDB.Erase.AskedDues` states what the queue keeps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the records of the pool that is asked say about the database that the request is made for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Asker {
    /// The request is made for the very database whose dues it names. `departed`: its route left the asking pool in a
    /// published move. `ended`: it has no route, and its head is an End here.
    Itself { departed: bool, ended: bool },
    /// It is made for another database. `held`: that one's head is in the asking pool. `family`: both are of one fork family.
    Relative { held: bool, family: bool },
}

/// How many pieces of work one asking pool may have armed in one window.
pub const WINDOW_WORKS: u32 = 16_384;

/// The length of a window.
pub const WINDOW_MILLIS: u64 = 60_000;

/// What one pool asked for since `since`, in the milliseconds of the node's monotonic clock.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Window {
    pub since: u64,
    pub works: u32,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The four callers: the pool that a database left, a fork's writer, a fork's birth (which asks as the parent) and the
    /// issuer of a hold.
    pub open spec fn entitled(asker: Asker) -> bool {
        match asker {
            Asker::Itself { departed, ended } => departed || ended,
            Asker::Relative { held, family } => held && family,
        }
    }

    /// What `window` counts at `now`.
    pub open spec fn spent(window: Option<Window>, now: u64) -> nat {
        match window {
            Some(window) if now - window.since < 60_000 => window.works as nat,
            _ => 0,
        }
    }
}

/// Whether the pool that asks may ask. A certificate of a pool alone is no reason.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == entitled(asker)))]
pub fn may_ask(asker: Asker) -> bool {
    match asker {
        Asker::Itself { departed, ended } => departed || ended,
        Asker::Relative { held, family } => held && family,
    }
}

/// Whether the close of a hold is armed: only while the family's slot holds an instance that the database issued.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (entitled(asker) && stands)))]
pub fn closes_hold(asker: Asker, stands: bool) -> bool { may_ask(asker) && stands }

/// The window after `works` more, or `None` when they do not fit. A window counts all of a request or none of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (spent(window, now) + works <= 16_384),
        out.is_some() ==> out.unwrap().works == spent(window, now) + works,
        out.is_some() && spent(window, now) > 0 ==> out.unwrap().since == window.unwrap().since,
))]
pub fn take(window: Option<Window>, now: u64, works: u32) -> Option<Window> {
    let open = match window {
        Some(window) => if now < window.since || now - window.since < WINDOW_MILLIS { window } else { Window { since: now, works: 0 } },
        None => Window { since: now, works: 0 },
    };
    if works > WINDOW_WORKS || open.works > WINDOW_WORKS - works { return None; }
    Some(Window { since: open.since, works: open.works + works })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_window_counts_each_request_whole_and_opens_again_after_its_length() {
        let first = take(None, 5, WINDOW_WORKS - 1).unwrap();
        assert_eq!(first, Window { since: 5, works: WINDOW_WORKS - 1 });
        assert_eq!(take(Some(first), 6, 2), None);
        let full = take(Some(first), 6, 1).unwrap();
        assert_eq!(full, Window { since: 5, works: WINDOW_WORKS });
        assert_eq!(take(Some(full), 5 + WINDOW_MILLIS - 1, 1), None);
        assert_eq!(take(Some(full), 5 + WINDOW_MILLIS, 1), Some(Window { since: 5 + WINDOW_MILLIS, works: 1 }));
        assert_eq!(take(None, 0, u32::MAX), None);
    }

    #[test]
    fn a_pool_asks_only_for_what_it_left_or_for_the_family_of_what_it_holds() {
        assert!(may_ask(Asker::Itself { departed: true, ended: false }));
        assert!(may_ask(Asker::Itself { departed: false, ended: true }));
        assert!(!may_ask(Asker::Itself { departed: false, ended: false }));
        assert!(may_ask(Asker::Relative { held: true, family: true }));
        assert!(!may_ask(Asker::Relative { held: true, family: false }));
        assert!(!may_ask(Asker::Relative { held: false, family: true }));
        assert!(!closes_hold(Asker::Relative { held: true, family: true }, false));
    }
}
