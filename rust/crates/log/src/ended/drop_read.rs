//! Whether a head shows that its database was dropped, and when that needs the terminal register.
//!
//! An ordinary drop shows itself. The head of a `seal_terminal` decision or of a split shows none, until the terminal
//! register records the drop of that same decision. `verification/verus/drop_read` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// `end` is what `head` and `record` together show.
pub open spec fn told<T>(head: HeadShown, record: Option<Recorded<T>>, end: Result<Dropped<T>, NotDropped>) -> bool {
    match end {
        Ok(dropped) => shows(head, record, dropped),
        Err(_) => forall|dropped: Dropped<T>| !(#[trigger] shows(head, record, dropped)),
    }
}

/// The head of a decision or of a split, which only a record can explain.
pub open spec fn needs_record(shown: Shown) -> bool { !plain(shown) && !(shown is Neither) }

/// The terminal register of `database` said `record`, compared with the head at hand. It has no definition, so whatever is
/// proved holds for every register.
pub uninterp spec fn on_record<T>(database: u128, record: Option<Recorded<T>>) -> bool;

impl<T> Law<TerminalDrop, Option<Recorded<T>>, Result<Dropped<T>, NotDropped>> for DropRead {
    type Goal = DropRead;

    open spec fn goal(&self) -> DropRead { *self }

    open spec fn awaits(&self, request: TerminalDrop) -> bool {
        request.database == self.database && needs_record(self.head.shown)
    }

    open spec fn answers(request: TerminalDrop, answer: Option<Recorded<T>>) -> bool { on_record(request.database, answer) }

    open spec fn meets(goal: DropRead, end: Result<Dropped<T>, NotDropped>) -> bool {
        if needs_record(goal.head.shown) {
            exists|record: Option<Recorded<T>>| #[trigger] on_record(goal.database, record) && told(goal.head, record, end)
        } else {
            told(goal.head, None, end)
        }
    }

    open spec fn left(&self) -> (nat, nat) { (0, 0) }
}

}

/// Judges `head` with the drop on record, when one is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        told(head, record, out),
        out matches Err(NotDropped::OtherDatabase) <==> !head.own,
        out matches Err(NotDropped::NoDropEnd) <==> head.own && head.shown is Neither,
        out matches Err(NotDropped::NotRecorded) <==> head.own && needs_record(head.shown) && record is None,
        out matches Err(NotDropped::OtherDecision) <==> head.own && !(head.shown is Neither)
            && (record matches Some(item) && (plain(head.shown) || !item.this_head)),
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
        out is Ask <==> needs_record(head.shown),
))]
pub fn begin<T>(database: u128, head: HeadShown) -> Next<TerminalDrop, DropRead, Result<Dropped<T>, NotDropped>> {
    match head.shown {
        Shown::Terminal { decided: true, .. } | Shown::Split { .. } =>
            Next::Ask(TerminalDrop { database }, DropRead { database, head }),
        Shown::Terminal { decided: false, .. } | Shown::Neither => Next::Done(judged(head, None)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Plan<TerminalDrop, Option<Recorded<T>>, Result<Dropped<T>, NotDropped>> for DropRead {
    fn step(self, answer: Option<Recorded<T>>) -> Next<TerminalDrop, Self, Result<Dropped<T>, NotDropped>> {
        Next::Done(judged(self.head, answer))
    }
}

/// Whether every database that an ended head names as its own is `db`: that of its last segment and that of the checkpoint
/// it stands on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((last matches Some(named) ==> named == db) && (checkpoint matches Some(named) ==> named == db)),
))]
pub(super) fn names_only(db: u128, last: Option<u128>, checkpoint: Option<u128>) -> bool {
    let own_last = match last { Some(named) => named == db, None => true };
    let own_checkpoint = match checkpoint { Some(named) => named == db, None => true };
    own_last && own_checkpoint
}

/// Whether a terminal record keeps a deadline exactly where its sealed decision asked for one. `retain_for` is the time that
/// the decision keeps the database, if the record has a sealed one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_deadline <==> (retain_for matches Some(time) && time > 0)),
))]
pub(crate) fn keeps_its_deadline(retain_for: Option<u64>, has_deadline: bool) -> bool {
    let asked = match retain_for { Some(time) => time > 0, None => false };
    asked == has_deadline
}

/// What the head of a terminal seal says. Only a decision leaves a memo, and a plain drop leaves none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Shown::Terminal { cut: ended, .. } && ended == cut,
        plain(out) <==> memo == 0,
))]
pub fn terminal(memo: usize, cut: EndCut) -> Shown { Shown::Terminal { decided: memo != 0, cut } }
