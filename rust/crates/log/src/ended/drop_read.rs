//! Whether a head shows that its database was dropped, and when that needs the terminal register.
//!
//! An ordinary drop shows itself. The head of a `seal_terminal` decision or of a split shows none, until the terminal
//! register records the drop of that same decision. `verification/verus/drop_read` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum EndKind {
    Dropped,
    Unborn,
    UnsealedFork,
}

/// Where an ended log stops.
#[derive(Clone, Copy)]
pub struct EndCut {
    pub end: u64,
    pub last_masking: u64,
}

/// What a head says by itself.
#[derive(Clone, Copy)]
pub enum Shown {
    /// The terminal seal. `decided` when its memo names a decision. A drop's memo is empty.
    Terminal { decided: bool, cut: EndCut },
    /// The end of a split, which is always a decision's.
    Split { cut: EndCut },
    /// A log that goes on, or was declared lost.
    Neither,
}

#[derive(Clone, Copy)]
pub struct HeadShown {
    /// Every database that the head names as its own is the one asked about.
    pub own: bool,
    pub shown: Shown,
}

/// Asks for the drop that the terminal register of `database` records.
pub struct TerminalDrop {
    pub database: u128,
}

/// A recorded drop.
pub struct Recorded<T> {
    /// It is the drop of the decision that ended the head at hand.
    pub this_head: bool,
    pub retain_until: Option<T>,
}

/// A proven drop.
pub struct Dropped<T> {
    pub cut: EndCut,
    pub retain_until: Option<T>,
}

#[derive(Clone, Copy)]
pub enum NotDropped {
    OtherDatabase,
    /// The log goes on, or a declared loss ended it.
    NoDropEnd,
    /// A decision ended it, and no drop of the database is recorded.
    NotRecorded,
    /// The recorded drop belongs to another decision, or the head names none.
    OtherDecision,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The head shows a drop without any record.
pub open spec fn plain(shown: Shown) -> bool {
    shown matches Shown::Terminal { decided, .. } && !decided
}

/// `head` and `record` together show the drop `dropped`.
pub open spec fn shows<T>(head: HeadShown, record: Option<Recorded<T>>, dropped: Dropped<T>) -> bool {
    &&& head.own
    &&& match head.shown {
        Shown::Terminal { cut, .. } => dropped.cut == cut,
        Shown::Split { cut } => dropped.cut == cut,
        Shown::Neither => false,
    }
    &&& match record {
        None => plain(head.shown) && dropped.retain_until is None,
        Some(record) => !plain(head.shown) && record.this_head && dropped.retain_until == record.retain_until,
    }
}

/// The terminal register of `database` said `record`, compared with the head at hand. It has no definition, so whatever is
/// proved holds for every register.
pub uninterp spec fn on_record<T>(database: u128, record: Option<Recorded<T>>) -> bool;

/// `record` is what the decision may rest on: nothing for a head that needs no record, or what the register said.
pub open spec fn known<T>(database: u128, head: HeadShown, record: Option<Recorded<T>>) -> bool {
    if plain(head.shown) || head.shown is Neither { record is None } else { on_record(database, record) }
}

impl<T> Law<TerminalDrop, Option<Recorded<T>>, Result<Dropped<T>, NotDropped>> for DropRead {
    type Goal = DropRead;

    open spec fn goal(&self) -> DropRead { *self }

    open spec fn awaits(&self, request: TerminalDrop) -> bool {
        request.database == self.database && !plain(self.head.shown) && !(self.head.shown is Neither)
    }

    open spec fn answers(request: TerminalDrop, answer: Option<Recorded<T>>) -> bool { on_record(request.database, answer) }

    open spec fn meets(goal: DropRead, end: Result<Dropped<T>, NotDropped>) -> bool {
        exists|record: Option<Recorded<T>>| #[trigger] known(goal.database, goal.head, record) && match end {
            Ok(dropped) => shows(goal.head, record, dropped),
            Err(_) => forall|dropped: Dropped<T>| !shows(goal.head, record, dropped),
        }
    }

    open spec fn left(&self) -> (nat, nat) { (0, 0) }
}

}

/// Judges `head` with the drop on record, when one is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(dropped) => shows(head, record, dropped),
        Err(_) => forall|dropped: Dropped<T>| !shows(head, record, dropped),
    },
))]
pub fn judged<T>(head: HeadShown, record: Option<Recorded<T>>) -> Result<Dropped<T>, NotDropped> {
    if !head.own { return Err(NotDropped::OtherDatabase); }
    let (decided, cut) = match head.shown {
        Shown::Terminal { decided, cut } => (decided, cut),
        Shown::Split { cut } => (true, cut),
        Shown::Neither => return Err(NotDropped::NoDropEnd),
    };
    match record {
        None => if decided { Err(NotDropped::NotRecorded) } else { Ok(Dropped { cut, retain_until: None }) },
        Some(record) => if decided && record.this_head {
            Ok(Dropped { cut, retain_until: record.retain_until })
        } else {
            Err(NotDropped::OtherDecision)
        },
    }
}

/// Waits for the terminal register of a head that shows no drop by itself.
#[derive(Clone, Copy)]
pub struct DropRead {
    pub database: u128,
    pub head: HeadShown,
}

/// Starts the check of `database`'s `head`. Only the head of a decision or of a split asks the register.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<TerminalDrop, Option<Recorded<T>>, Result<Dropped<T>, NotDropped>, DropRead>(out, DropRead { database, head }),
        out is Ask <==> !plain(head.shown) && !(head.shown is Neither),
))]
pub fn begin<T>(database: u128, head: HeadShown) -> Next<TerminalDrop, DropRead, Result<Dropped<T>, NotDropped>> {
    match head.shown {
        Shown::Terminal { decided: true, .. } | Shown::Split { .. } =>
            Next::Ask(TerminalDrop { database }, DropRead { database, head }),
        Shown::Terminal { decided: false, .. } | Shown::Neither => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(known(database, head, None::<Recorded<T>>)); }
            Next::Done(judged(head, None))
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Plan<TerminalDrop, Option<Recorded<T>>, Result<Dropped<T>, NotDropped>> for DropRead {
    fn step(self, answer: Option<Recorded<T>>) -> Next<TerminalDrop, Self, Result<Dropped<T>, NotDropped>> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(on_record(self.database, answer) && !plain(self.head.shown) && !(self.head.shown is Neither)
                ==> known(self.database, self.head, answer));
        }
        Next::Done(judged(self.head, answer))
    }
}
