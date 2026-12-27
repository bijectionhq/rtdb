//! One journal row orders live admission, retries, terminal disposal,
//! withdrawal and settlement for a single fenced segment.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
// lean-link: segment_drop_journal
pub enum SegmentRetirementState<D> {
    /// Recovery found work with no prepared sender.
    Pending,
    /// Only the sender for this generation can withdraw on a definite Needed refusal.
    First(u128),
    /// A competing live send may have taken effect.
    Shared,
    /// Readmission requires preparation and the next generation.
    Withdrawn(u128),
    /// A terminal operation can reconcile a key but confers no live authority.
    Terminal,
    /// The regional acknowledgement and recovery retirement are durable.
    Settled(D),
}

use SegmentRetirementState::*;

/// The physical span is immutable. Unknown ancestry can be refined by an
/// authenticated beginning or by one authenticated local predecessor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
// lean-link: segment_drop_journal
pub struct SegmentExtent {
    pub base: u64,
    pub end: u64,
    pub begins_log: bool,
    pub predecessor: Option<u128>,
}

pub(super) const SEGMENT_RETIREMENT_FORMAT: u8 = 5;

/// One CAS publishes both the authority to retry and its exact extent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Row<D> {
    pub(super) format: u8,
    pub extent: SegmentExtent,
    pub state: SegmentRetirementState<D>,
}

pub(super) struct InvalidExtent;

#[derive(Clone, Copy)]
// lean-link: segment_drop_journal
pub(super) enum Live {
    Prepared,
    Retry,
}

#[derive(Clone, Copy)]
// lean-link: segment_drop_journal
pub(super) enum Edit<D> {
    Observe(SegmentExtent),
    Send(SegmentExtent, Live),
    End(SegmentExtent),
    Withdraw(u128),
    Settle(SegmentExtent, D),
}

impl<D: Copy> SegmentRetirementState<D> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self is First || self is Shared),
    ))]
    pub fn prepared(self) -> bool {
        matches!(self, First(_) | Shared)
    }

    /// Pending work stays in the retry window even when a live send is barred.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (!(self is Withdrawn) && !(self is Settled)),
    ))]
    pub fn pending(self) -> bool {
        matches!(self, Pending | First(_) | Shared | Terminal)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match self {
            Settled(until) => out == Some(until),
            _ => out is None,
        },
    ))]
    pub fn deadline(self) -> Option<D> {
        match self {
            Settled(until) => Some(until),
            _ => None,
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn valid(span: SegmentExtent) -> bool {
    &&& 1 <= span.base <= span.end + 1
    &&& span.begins_log ==> span.predecessor is None
}

pub(super) open spec fn refines(new: SegmentExtent, old: SegmentExtent) -> bool {
    &&& new.base == old.base && new.end == old.end
    &&& old.begins_log ==> new.begins_log
    &&& old.predecessor is Some ==> new.predecessor == old.predecessor
}

pub(super) open spec fn evidence<D>(edit: Edit<D>) -> Option<SegmentExtent> {
    match edit {
        Edit::Observe(span) | Edit::Send(span, _) | Edit::End(span) | Edit::Settle(span, _) => Some(span),
        Edit::Withdraw(_) => None,
    }
}

pub(super) open spec fn phase<D>(old: Option<Row<D>>) -> Option<SegmentRetirementState<D>> {
    match old {
        Some(row) => Some(row.state),
        None => None,
    }
}

pub(super) open spec fn sound<D>(row: Row<D>) -> bool {
    row.format == SEGMENT_RETIREMENT_FORMAT && valid(row.extent)
}

pub(super) open spec fn reconcile<D>(
    old: Option<Row<D>>, edit: Edit<D>,
) -> Option<SegmentExtent> {
    match (old, evidence(edit)) {
        (None, offered) => offered,
        (Some(row), None) => Some(row.extent),
        (Some(row), Some(span)) => {
            if refines(span, row.extent) { Some(span) }
            else if !(edit is Send) && refines(row.extent, span) { Some(row.extent) }
            else { None }
        },
    }
}

pub(super) open spec fn result<D>(
    old: Option<Row<D>>, edit: Edit<D>,
) -> Result<Option<Row<D>>, InvalidExtent> {
    if (old matches Some(row) && !sound(row)) || (evidence(edit) matches Some(span) && !valid(span)) {
        Err(InvalidExtent)
    } else {
        match (next(phase(old), edit), reconcile(old, edit)) {
            (None, _) => Ok(None),
            (Some(state), Some(extent)) => Ok(Some(Row { format: SEGMENT_RETIREMENT_FORMAT, extent, state })),
            _ => Err(InvalidExtent),
        }
    }
}

// lean-link: segment_drop_journal = RTDB.Reclaim.SegmentDropJournal.step
pub(super) open spec fn edit_phase<D>(
    before: SegmentRetirementState<D>, edit: Edit<D>,
) -> Option<SegmentRetirementState<D>> {
    match edit {
        Edit::Observe(_) => Some(before),
        Edit::Send(_, request) => match before {
            SegmentRetirementState::Pending => match request {
                Live::Prepared => Some(SegmentRetirementState::First(0)),
                Live::Retry => Some(before),
            },
            SegmentRetirementState::Withdrawn(last) => match request {
                Live::Retry => Some(before),
                Live::Prepared => if last < u128::MAX {
                    Some(SegmentRetirementState::First((last + 1) as u128))
                } else {
                    None
                },
            },
            SegmentRetirementState::First(_) => Some(SegmentRetirementState::Shared),
            SegmentRetirementState::Shared => Some(SegmentRetirementState::Shared),
            _ => Some(before),
        },
        Edit::End(_) => match before {
            SegmentRetirementState::Settled(_) => Some(before),
            _ => Some(SegmentRetirementState::Terminal),
        },
        Edit::Withdraw(id) => match before {
            SegmentRetirementState::First(held) => if held == id {
                Some(SegmentRetirementState::Withdrawn(id))
            } else {
                Some(before)
            },
            _ => Some(before),
        },
        Edit::Settle(_, until) => match before {
            SegmentRetirementState::Withdrawn(_) => None,
            SegmentRetirementState::Settled(_) => Some(before),
            _ => Some(SegmentRetirementState::Settled(until)),
        },
    }
}

// lean-link: segment_drop_journal = RTDB.Reclaim.SegmentDropJournal.transition
pub(super) open spec fn next<D>(
    previous: Option<SegmentRetirementState<D>>, edit: Edit<D>,
) -> Option<SegmentRetirementState<D>> {
    match previous {
        Some(state) => edit_phase(state, edit),
        None => match edit {
            Edit::Observe(_) => Some(SegmentRetirementState::Pending),
            Edit::Send(_, Live::Prepared) => Some(SegmentRetirementState::First(0)),
            Edit::End(_) => Some(SegmentRetirementState::Terminal),
            _ => None,
        },
    }
}

}

/// Retry authority must survive until this very edit. Never recreate it
/// from a caller's earlier observation or a terminal key operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == next(previous, edit),
))]
fn transition<D: Copy>(
    previous: Option<SegmentRetirementState<D>>, edit: Edit<D>,
) -> Option<SegmentRetirementState<D>> {
    let before = match previous {
        Some(state) => state,
        None => match edit {
            Edit::Withdraw(_) | Edit::Settle(_, _) | Edit::Send(_, Live::Retry) => return None,
            _ => Pending,
        },
    };
    Some(match (before, edit) {
        (Settled(_), _) | (_, Edit::Observe(_)) => before,
        (_, Edit::End(_)) => Terminal,
        (Withdrawn(_), Edit::Settle(_, _)) => return None,
        (_, Edit::Settle(_, until)) => Settled(until),
        (First(held), Edit::Withdraw(id)) if held == id => Withdrawn(held),
        (_, Edit::Withdraw(_)) => before,
        (First(_) | Shared, Edit::Send(_, _)) => Shared,
        (Terminal, Edit::Send(_, _)) => Terminal,
        (Pending, Edit::Send(_, Live::Prepared)) => First(0),
        (Withdrawn(last), Edit::Send(_, Live::Prepared)) => {
            // An exhausted row cannot reuse an earlier withdrawal identity.
            if last == u128::MAX {
                return None;
            }
            First(last + 1)
        }
        (_, Edit::Send(_, Live::Retry)) => before,
    })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid(span),
))]
fn valid_extent(span: SegmentExtent) -> bool {
    span.base > 0 && span.base - 1 <= span.end && (!span.begins_log || span.predecessor.is_none())
}

/// Whether a live pre-barrier sweep settles the journalled drop of `extent` once its keys are swept: the row is not
/// settled yet, the extent lies wholly below the barrier's first position, and it ends at or below `drop_limit`, the
/// newest position the covering checkpoint holds. An extent reaching the barrier or the limit is left to a later pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(state is Settled) && extent.base < barrier_base && extent.end < barrier_base
        && extent.end <= drop_limit),
))]
pub fn settles_before_barrier<D: Copy>(
    state: SegmentRetirementState<D>, extent: SegmentExtent, barrier_base: u64, drop_limit: u64,
) -> bool {
    !matches!(state, Settled(_)) && extent.base < barrier_base && extent.end < barrier_base && extent.end <= drop_limit
}

/// What one page of a live pre-barrier key sweep leaves its cursor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SweepStep {
    /// Save the cursor at the page's next key. `saw_work` carries a dirty round to the end of the key space; `again`
    /// says whether the pass sweeps another page now.
    Save { saw_work: bool, again: bool },
    /// One whole round of the key space found nothing to do and reconciliation is complete: settle the pre-barrier
    /// drops and clear the cursor.
    Settle,
}

/// The cursor decision after one page. `saved_saw_work` is the saved round's flag, `reconciled` whether the page's
/// reconciliation completed, `more_keys` whether the page stopped before the end of the key space, `more_remaining`
/// whether deletions were left for a later page, and `advanced` whether the page moved the cursor. Only a round that
/// reached the end of the key space clean, with nothing left, settles; a dirty round reaching the end starts a clean
/// one, and runs again at once only when it stalled with work left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Settle) == (!more_keys && !saved_saw_work && reconciled && !more_remaining),
        out matches SweepStep::Save { saw_work, again } ==>
            saw_work == (more_keys && (saved_saw_work || !reconciled))
                && again == (more_keys || (!advanced && more_remaining)),
))]
pub fn sweep_step(saved_saw_work: bool, reconciled: bool, more_keys: bool, more_remaining: bool, advanced: bool) -> SweepStep {
    let dirty = saved_saw_work || !reconciled;
    if more_keys || dirty || more_remaining {
        SweepStep::Save { saw_work: more_keys && dirty, again: more_keys || (!advanced && more_remaining) }
    } else {
        SweepStep::Settle
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sound(row),
))]
pub(super) fn well_formed<D: Copy>(row: Row<D>) -> bool {
    row.format == SEGMENT_RETIREMENT_FORMAT && valid_extent(row.extent)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (valid(stored) && valid(expected) && refines(expected, stored)),
))]
pub(super) fn extent_matches(stored: SegmentExtent, expected: SegmentExtent) -> bool {
    valid_extent(stored) && valid_extent(expected)
        && stored.base == expected.base
        && stored.end == expected.end
        && (!stored.begins_log || expected.begins_log)
        && match (stored.predecessor, expected.predecessor) {
            (None, _) => true,
            (Some(a), Some(b)) => a == b,
            _ => false,
        }
}

/// Whether a segment is still owed a drop. Its journal row decides where one stands, `row` saying whether it is settled:
/// a drop stores its row before the installed record forgets the segment. Without a row, a standing name owes one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match row { Some(settled) => !settled, None => standing }),
))]
pub(super) fn owes_a_drop(standing: bool, row: Option<bool>) -> bool {
    match row {
        Some(settled) => !settled,
        None => standing,
    }
}

pub(super) struct MissingReceipt;

/// The installed row may retain stronger ancestry than the offered extent.
/// A settled row needs no further drop, even if a receipt was obtained concurrently.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ok(None) => row.state is Settled,
    Ok(Some((extent, kept))) => !(row.state is Settled) && extent == row.extent && receipt == Some(kept),
    Err(_) => !(row.state is Settled) && receipt is None,
}))]
pub(super) fn terminal_drop_step<D, R>(
    row: Row<D>, receipt: Option<R>,
) -> Result<Option<(SegmentExtent, R)>, MissingReceipt> {
    if matches!(row.state, Settled(_)) { return Ok(None); }
    match receipt {
        Some(kept) => Ok(Some((row.extent, kept))),
        None => Err(MissingReceipt),
    }
}

/// Recompute both permission and evidence against the row just observed.
/// A send must supply all known evidence. Terminal work and settlement
/// may keep stronger ancestry from the row, always on the same span.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == result(old, edit),
))]
pub(super) fn decide<D: Copy>(
    old: Option<Row<D>>, edit: Edit<D>,
) -> Result<Option<Row<D>>, InvalidExtent> {
    let mut previous = None;
    if let Some(row) = old {
        if !well_formed(row) {
            return Err(InvalidExtent);
        }
        previous = Some(row.state);
    }
    let offered = match edit {
        Edit::Observe(span) | Edit::Send(span, _) | Edit::End(span) | Edit::Settle(span, _) => {
            if !valid_extent(span) {
                return Err(InvalidExtent);
            }
            Some(span)
        }
        Edit::Withdraw(_) => None,
    };
    let Some(state) = transition(previous, edit) else {
        return Ok(None);
    };
    let extent = match old {
        None => match offered {
            Some(span) => span,
            None => return Err(InvalidExtent),
        },
        Some(row) => match offered {
            None => row.extent,
            Some(span) if extent_matches(row.extent, span) => span,
            Some(span) if !matches!(edit, Edit::Send(_, _)) && extent_matches(span, row.extent) => row.extent,
            _ => return Err(InvalidExtent),
        },
    };
    Ok(Some(Row { format: SEGMENT_RETIREMENT_FORMAT, extent, state }))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_pending_row_with_a_receipt_supplies_a_terminal_drop() {
        let extent = SegmentExtent { base: 2, end: 4, begins_log: false, predecessor: Some(1) };
        let row = |state| Row { format: SEGMENT_RETIREMENT_FORMAT, extent, state };
        assert!(matches!(terminal_drop_step(row(Settled(9)), Some(7)), Ok(None)));
        assert!(matches!(terminal_drop_step(row(Settled(9)), None::<u8>), Ok(None)));
        assert!(matches!(terminal_drop_step(row(Terminal), None::<u8>), Err(MissingReceipt)));
        assert!(matches!(terminal_drop_step(row(Terminal), Some(7)), Ok(Some((span, 7))) if span == extent));
    }
}
