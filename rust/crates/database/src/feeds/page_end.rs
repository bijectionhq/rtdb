//! How a page of a change feed ends where an erase or a drop stops the feed.
//!
//! Such a page gives what came before the stop and says that there is more. The read that resumes there has nothing before
//! the stop and is refused, so no follower takes a feed that lost rows for a whole one.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first position at which something ends the feed. No page holds it or what follows it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FeedStop {
    pub at: u64,
    /// A drop of a table ends it, which the reader may be told by name.
    pub dropped: bool,
}

/// What the reader of a page gets.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageEnd {
    /// The groups of the page. `more`: they are not all that was asked for.
    Answers { more: bool },
    /// The refusal of an expired cursor, which names no erase.
    Expired,
    /// The refusal that names the dropped table.
    Dropped,
}

/// The first of an erase and a drop. A drop at the position of an erase is told as the drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> erase is None && drop is None,
    out matches Some(stop) ==> (if stop.dropped { drop == Some(stop.at) } else { erase == Some(stop.at) })
        && (erase matches Some(at) ==> stop.at <= at)
        && (drop matches Some(at) ==> stop.at <= at && (stop.at == at ==> stop.dropped)),
))]
pub fn first_stop(erase: Option<u64>, drop: Option<u64>) -> Option<FeedStop> {
    match (erase, drop) {
        (Some(erase), Some(drop)) => {
            if erase < drop { Some(FeedStop { at: erase, dropped: false }) } else { Some(FeedStop { at: drop, dropped: true }) }
        }
        (Some(erase), None) => Some(FeedStop { at: erase, dropped: false }),
        (None, Some(drop)) => Some(FeedStop { at: drop, dropped: true }),
        (None, None) => None,
    }
}

/// `full`: the page left a group out because it had as many as were asked for. `empty`: it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stop is None ==> out == (PageEnd::Answers { more: full }),
    stop is Some && (full || !empty) ==> out == (PageEnd::Answers { more: true }),
    stop matches Some(stop) ==> (!full && empty ==> out == (if stop.dropped { PageEnd::Dropped } else { PageEnd::Expired })),
))]
pub fn page_end(stop: Option<FeedStop>, full: bool, empty: bool) -> PageEnd {
    match stop {
        Some(stop) if !full && empty => if stop.dropped { PageEnd::Dropped } else { PageEnd::Expired },
        Some(_) => PageEnd::Answers { more: true },
        None => PageEnd::Answers { more: full },
    }
}

#[cfg(test)]
#[test]
fn a_page_before_a_stop_says_that_there_is_more_and_the_next_one_is_refused() {
    let erase = first_stop(Some(4), Some(9));
    assert_eq!(erase, Some(FeedStop { at: 4, dropped: false }));
    assert_eq!(page_end(erase, false, false), PageEnd::Answers { more: true });
    assert_eq!(page_end(erase, false, true), PageEnd::Expired);
    let drop = first_stop(Some(9), Some(9));
    assert_eq!(page_end(drop, true, false), PageEnd::Answers { more: true });
    assert_eq!(page_end(drop, false, true), PageEnd::Dropped);
    assert_eq!(page_end(first_stop(None, None), false, true), PageEnd::Answers { more: false });
}
