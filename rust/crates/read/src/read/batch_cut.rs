//! The one cut that the cursors of a batch name, and whether an exact read stands at it.
//!
//! The Verus area is `batch_cut`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{Cut, Version};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A coordinate named by a continuation carrier.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CursorCut {
    Section(Cut),
    Ranked(Cut),
}

/// What an exact read at a version means for the cursors of its batch.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stands {
    /// The read is at the cut that the cursors name, or none names one.
    AtCut,
    /// The read has left the cut of a ranked page, which ends the page.
    PageEnded,
    /// The request contradicts itself.
    Disagrees,
}

#[cfg(verus_keep_ghost)]
verus! {
impl CursorCut {
    pub open spec fn names(self) -> Cut {
        match self { CursorCut::Section(cut) | CursorCut::Ranked(cut) => cut }
    }
}

pub open spec fn requested(next: CursorCut, database: Option<&[u8]>) -> bool {
    match database {
        None => true,
        Some(asked) => asked@ == next.names().database.0@,
    }
}

pub open spec fn has_ranked(seen: Seq<CursorCut>) -> bool { exists|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]) is Ranked }

/// `held` stands for the cursors of `seen`: they name one cut, and it is known whether one of them is ranked. Nothing else of
/// their order or number is kept.
pub open spec fn stands_for(held: Option<CursorCut>, seen: Seq<CursorCut>) -> bool {
    match held {
        None => seen.len() == 0,
        Some(one) => {
            &&& seen.len() > 0
            &&& forall|i: int| 0 <= i < seen.len() ==> (#[trigger] seen[i]).names() == one.names()
            &&& (one is Ranked) == has_ranked(seen)
        },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CursorCut {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.names()))]
    pub fn cut(self) -> Cut {
        match self {
            Self::Section(cut) | Self::Ranked(cut) => cut,
        }
    }
}

/// A named database must match the complete identifier, including its length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == requested(next, database)))]
fn names_database(next: CursorCut, database: Option<&[u8]>) -> bool {
    let Some(asked) = database else { return true; };
    let id = next.cut().database_id();
    matches!(rtdb_scalar::lex::compare(asked, id.as_slice()), std::cmp::Ordering::Equal)
}

/// Takes a further cursor into the batch only if it agrees with the request and all preceding cursors.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some ==> requested(next, database),
    forall|seen: Seq<CursorCut>| #[trigger] stands_for(held, seen) ==> match out {
        Some(_) => requested(next, database) && stands_for(out, seen.push(next)),
        None => !requested(next, database) || exists|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).names() != next.names(),
    },
))]
pub(super) fn joined(held: Option<CursorCut>, next: CursorCut, database: Option<&[u8]>) -> Option<CursorCut> {
    if !names_database(next, database) { return None; }
    let out = match held {
        None => next,
        Some(one) => {
            let (had, asked) = (one.cut(), next.cut());
            if had.version.0 != asked.version.0 || !had.database.same(asked.database) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|seen: Seq<CursorCut>| #[trigger] stands_for(held, seen) implies
                        exists|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]).names() != next.names() by {
                        assert(seen[0].names() == one.names());
                    }
                }
                return None;
            }
            // A ranked cursor stays, because only its page can be told that it has ended.
            match one {
                CursorCut::Ranked(_) => one,
                CursorCut::Section(_) => next,
            }
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|seen: Seq<CursorCut>| #[trigger] stands_for(held, seen) implies stands_for(Some(out), seen.push(next)) by {
            let all = seen.push(next);
            assert(all[seen.len() as int] == next);
            assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).names() == out.names() by {
                if i < seen.len() { assert(all[i] == seen[i]); }
            }
            if has_ranked(seen) {
                let i = choose|i: int| 0 <= i < seen.len() && (#[trigger] seen[i]) is Ranked;
                assert(all[i] is Ranked);
            }
            if has_ranked(all) {
                let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]) is Ranked;
                if i < seen.len() { assert(seen[i] is Ranked); }
            }
        }
    }
    Some(out)
}

/// Whether a read at exactly `position` continues the batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|seen: Seq<CursorCut>| #[trigger] stands_for(held, seen) ==> match out {
        Stands::AtCut => forall|i: int| 0 <= i < seen.len() ==> (#[trigger] seen[i]).names().version == position,
        Stands::PageEnded => has_ranked(seen) && seen[0].names().version != position,
        Stands::Disagrees => !has_ranked(seen) && seen.len() > 0 && seen[0].names().version != position,
    },
))]
pub(super) fn stands_at(held: Option<CursorCut>, position: Version) -> Stands {
    let Some(one) = held else { return Stands::AtCut };
    if one.cut().version.0 == position.0 { return Stands::AtCut; }
    match one {
        CursorCut::Ranked(_) => Stands::PageEnded,
        CursorCut::Section(_) => Stands::Disagrees,
    }
}
