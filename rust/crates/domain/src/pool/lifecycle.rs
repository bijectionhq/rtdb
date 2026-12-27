//! Pool lifecycle decisions given a roster row and observations from the
//! database. The caller must authorize the order and identify its pool
//! generation first. A plan to ask for retirement is never a receipt.
#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a pool is in its admitted life.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PoolState {
    Admitting,
    Open,
    Closed,
}

/// The charter row of an ordered pool.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Row {
    /// It names exactly the pool of the order.
    pub same_pool: bool,
    pub state: PoolState,
}

/// A step of an admission.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AdmitStep {
    /// Write the row.
    Admit,
    /// Read the pool's envelope and report it.
    Probe,
    /// Open the row.
    Open,
}

/// What follows a step of an admission.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AdmitTurn {
    Next(AdmitStep),
    Admitted,
    /// The nodes of the pool do not answer yet.
    Unanswered,
    Refused,
}

/// What a Close does with the row that it finds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CloseTurn {
    /// This pool still serves the Cell's route lookups.
    Routes,
    Malformed,
    /// Rebuild the closed row from RTDB. No new drain is needed.
    Reconcile,
    Drain,
}

/// Whether RTDB is asked to retire the pool.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RetireTurn {
    Ask,
    Malformed,
    Refused,
}

/// The report that a followed pool owes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Report {
    /// Native standing is ahead of the charter.
    Reconcile,
    /// Whether it is empty.
    Drain,
    Envelope,
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn rank(step: AdmitStep) -> int {
    match step {
        AdmitStep::Admit => 0,
        AdmitStep::Probe => 1,
        AdmitStep::Open => 2,
    }
}

pub open spec fn close_turn_spec(row: Option<Row>, marked: bool, routes: bool) -> CloseTurn {
    if row is Some && !row->0.same_pool {
        CloseTurn::Malformed
    } else if marked {
        CloseTurn::Reconcile
    } else if routes {
        CloseTurn::Routes
    } else {
        CloseTurn::Drain
    }
}

pub open spec fn retire_turn_spec(row: Option<Row>) -> RetireTurn {
    if row is None {
        RetireTurn::Ask
    } else if !row->0.same_pool {
        RetireTurn::Malformed
    } else if row->0.state is Closed {
        RetireTurn::Ask
    } else {
        RetireTurn::Refused
    }
}

pub open spec fn report_spec(state: PoolState, marked: bool, reported_empty: bool) -> Report {
    if state is Open && !marked {
        Report::Envelope
    } else if marked && !(state is Closed) {
        Report::Reconcile
    } else if state is Closed && marked && !reported_empty {
        Report::Drain
    } else {
        Report::Nothing
    }
}

} // verus!

/// Whether a page of a listing stands at the cut of the pages before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (at is None || at->0 == through),
))]
pub fn page_keeps_cut(at: Option<u64>, through: u64) -> bool {
    match at {
        Some(at) => at == through,
        None => true,
    }
}

/// Whether a followed page did not go back behind the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (cut <= through),
))]
pub fn page_follows(cut: u64, through: u64) -> bool {
    through >= cut
}

/// Whether Control already has this version of the envelope, or a newer one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (reported is Some && version <= reported->0),
    reported is None ==> !out,
))]
pub fn envelope_reported(reported: Option<u64>, version: u64) -> bool {
    match reported {
        Some(reported) => reported >= version,
        None => false,
    }
}

/// The later of a held version or cut and an offered one, so that neither ever goes back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= held,
    out >= offered,
    out == held || out == offered,
))]
pub fn later_of(held: u64, offered: u64) -> u64 {
    if offered > held { offered } else { held }
}

/// What follows `step` of an admission, which `took` or did not. The row opens only after the
/// probe answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Admitted <==> took && step is Open,
    out is Unanswered <==> !took && step is Probe,
    out is Refused <==> !took && !(step is Probe),
    out matches AdmitTurn::Next(next) ==> rank(next) == rank(step) + 1,
))]
pub fn after_admit(step: AdmitStep, took: bool) -> AdmitTurn {
    match step {
        AdmitStep::Admit => if took { AdmitTurn::Next(AdmitStep::Probe) } else { AdmitTurn::Refused },
        AdmitStep::Probe => if took { AdmitTurn::Next(AdmitStep::Open) } else { AdmitTurn::Unanswered },
        AdmitStep::Open => if took { AdmitTurn::Admitted } else { AdmitTurn::Refused },
    }
}

/// Only for a signed Close of a reserved generation. Its charter can be
/// lost before or after RTDB records the drain. A mark needs only repair.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == close_turn_spec(row, marked, routes),
    out is Drain ==> (row is None || row->0.same_pool) && !marked && !routes,
    row is None && !marked && !routes ==> out is Drain,
    row is None && marked ==> out is Reconcile,
    out is Reconcile ==> marked,
))]
pub fn close_turn(row: Option<Row>, marked: bool, routes: bool) -> CloseTurn {
    if let Some(row) = row {
        if !row.same_pool { return CloseTurn::Malformed; }
    }
    if marked { return CloseTurn::Reconcile; }
    if routes { CloseTurn::Routes } else { CloseTurn::Drain }
}

/// Whether RTDB is asked to retire the pool: its row is closed, or gone already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == retire_turn_spec(row),
    out is Ask && row is Some ==> row->0.same_pool && row->0.state is Closed,
))]
pub fn retire_turn(row: Option<Row>) -> RetireTurn {
    match row {
        None => RetireTurn::Ask,
        Some(row) => {
            if !row.same_pool {
                return RetireTurn::Malformed;
            }
            match row.state {
                PoolState::Closed => RetireTurn::Ask,
                PoolState::Admitting | PoolState::Open => RetireTurn::Refused,
            }
        },
    }
}

/// A charter row and the native register must agree before the Cell advertises
/// capacity or asks Control to try retirement. Either permanent mark fences admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == report_spec(state, marked, reported_empty),
    out is Envelope ==> state is Open && !marked,
    out is Drain ==> state is Closed && marked && !reported_empty,
    out is Reconcile ==> marked && !(state is Closed),
))]
pub fn report(state: PoolState, marked: bool, reported_empty: bool) -> Report {
    match state {
        PoolState::Admitting if marked => Report::Reconcile,
        PoolState::Open if marked => Report::Reconcile,
        PoolState::Open => Report::Envelope,
        PoolState::Closed if marked => if reported_empty { Report::Nothing } else { Report::Drain },
        PoolState::Admitting | PoolState::Closed => Report::Nothing,
    }
}

/// Keep retrying a permanent observation until the charter and Control catch up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (state is Closed || marked || unreported),
))]
pub fn reconciles(state: PoolState, marked: bool, unreported: bool) -> bool {
    match state {
        PoolState::Closed => true,
        PoolState::Admitting | PoolState::Open => unreported || marked,
    }
}

/// Whether the envelope is reported again after a while.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (state is Open),
))]
pub fn repeats(state: PoolState) -> bool {
    match state {
        PoolState::Open => true,
        PoolState::Admitting | PoolState::Closed => false,
    }
}

/// Whether the departure of a database can have emptied a pool that waits for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (state is Closed),
))]
pub fn heeds_departure(state: PoolState) -> bool {
    match state {
        PoolState::Closed => true,
        PoolState::Admitting | PoolState::Open => false,
    }
}

/// Whether a page of changes makes a report due. `departed`: a database left the pool in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (state is Open || state is Closed && departed),
))]
pub fn changes_report(state: PoolState, departed: bool) -> bool {
    match state {
        PoolState::Open => true,
        PoolState::Closed => departed,
        PoolState::Admitting => false,
    }
}

/// Whether the followers of the roster are told now. A page that the budget cut is not the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (complete && changed),
))]
pub fn roster_told(complete: bool, changed: bool) -> bool {
    complete && changed
}

/// A fresh atomic retirement request requires an empty observation or an
/// existing closure. The caller separately determines whether its live
/// obligations allow losing this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (released && (closed || drained)),
))]
pub fn may_retire(closed: bool, drained: bool, released: bool) -> bool {
    released && (closed || drained)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Progress {
    Reconcile,
    Retire,
    Wait,
}

/// A marked pool is never allowed to advertise capacity again. Reconcile
/// either direction of a restore before requesting retirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Reconcile <==> !closed || charter_behind,
    out is Retire <==> closed && !charter_behind && empty && may_request,
))]
pub fn progress(closed: bool, charter_behind: bool, empty: bool, may_request: bool) -> Progress {
    if !closed || charter_behind { Progress::Reconcile }
    else if empty && may_request { Progress::Retire }
    else { Progress::Wait }
}

/// What the charter says of a pool name.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CharterEntry {
    /// A row stands, and `serves` databases of the asked class or does not.
    Live { serves: bool },
    /// The charter deleted the row.
    Removed,
    /// The charter never named the pool.
    Unlisted,
}

/// Which of two pools a Create names first.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BirthOrder {
    First,
    Second,
    Tie,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn stage_serves_spec(stage: PoolState) -> bool {
    match stage {
        PoolState::Open | PoolState::Closed => true,
        PoolState::Admitting => false,
    }
}

pub(super) open spec fn roster_serves_spec(charter: CharterEntry, commissioned: bool) -> bool {
    match charter {
        CharterEntry::Live { serves } => serves,
        CharterEntry::Removed => false,
        CharterEntry::Unlisted => commissioned,
    }
}

pub(super) open spec fn birth_order_spec(
    left_open: bool, left_sequence: u64, right_open: bool, right_sequence: u64,
) -> BirthOrder {
    if left_open != right_open {
        if left_open { BirthOrder::First } else { BirthOrder::Second }
    } else if left_sequence > right_sequence {
        BirthOrder::First
    } else if left_sequence < right_sequence {
        BirthOrder::Second
    } else {
        BirthOrder::Tie
    }
}

}

/// Whether a pool serves the databases that it has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == stage_serves_spec(stage),
    !out <==> stage == PoolState::Admitting,
))]
pub fn stage_serves(stage: PoolState) -> bool {
    match stage {
        PoolState::Open | PoolState::Closed => true,
        PoolState::Admitting => false,
    }
}

/// Whether a pool takes a new database of the asked class. Such a pool also serves it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_class && stage == PoolState::Open),
    out ==> stage_serves_spec(stage),
))]
pub fn pool_places(same_class: bool, stage: PoolState) -> bool {
    match stage {
        PoolState::Open => same_class,
        PoolState::Admitting | PoolState::Closed => false,
    }
}

/// Whether a charter row is a pool of the asked class that serves databases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_class && stage_serves_spec(stage)),
    stage == PoolState::Admitting ==> !out,
))]
pub(super) fn charter_serves(same_class: bool, stage: PoolState) -> bool {
    same_class && stage_serves(stage)
}

/// Whether a commissioned pool still stands: any charter entry of its name replaces it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_class && !chartered),
    chartered ==> !out,
))]
pub(super) fn commissioned_stands(same_class: bool, chartered: bool) -> bool {
    same_class && !chartered
}

/// Whether the roster serves a pool. The charter decides when it names the pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == roster_serves_spec(charter, commissioned),
    charter == CharterEntry::Removed ==> !out,
))]
pub(super) fn roster_serves(charter: CharterEntry, commissioned: bool) -> bool {
    match charter {
        CharterEntry::Live { serves } => serves,
        CharterEntry::Removed => false,
        CharterEntry::Unlisted => commissioned,
    }
}

/// Whether an applied row changed the roster. `same` compares it with the entry that it
/// replaced, if there was one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same != Some(true)),
    same is None ==> out,
))]
pub(super) fn roster_changed(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => true,
    }
}

/// Which of two pools a Create names first: an open one, then the newer one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == birth_order_spec(left_open, left_sequence, right_open, right_sequence),
    left_open && !right_open ==> out == BirthOrder::First,
    out == BirthOrder::Tie <==> left_open == right_open && left_sequence == right_sequence,
))]
pub(super) fn birth_order(
    left_open: bool, left_sequence: u64, right_open: bool, right_sequence: u64,
) -> BirthOrder {
    if left_open != right_open {
        if left_open { BirthOrder::First } else { BirthOrder::Second }
    } else if left_sequence > right_sequence {
        BirthOrder::First
    } else if left_sequence < right_sequence {
        BirthOrder::Second
    } else {
        BirthOrder::Tie
    }
}

