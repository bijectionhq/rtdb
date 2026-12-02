use std::{borrow::Cow, collections::BTreeMap};

use rtdb_types::{TableRef, kernel::Time};

use crate::{Incarnation, Owner, Position, Reason, Refusal, State};

/// Both lookups use the same authenticated, applied prefix of the named incarnation.
pub trait FeedHoldHistory {
    /// The last assigned time at or before `head`, if known.
    fn time_through(&self, database: Incarnation, head: Position) -> Option<Time>;
    /// The recorded deadline of a feed hold at `head`, if known and applicable.
    fn feed_hold_until(&self, database: Incarnation, id: u128, head: Position) -> Option<Time>;
}

/// Projects feed expiration at the applied head for reachability and read classification.
/// A feed expires when the applied time reaches its deadline.
/// Missing time or deadlines preserve the roots.
/// Callers use the returned state for the whole decision against this prefix.
pub fn expire_feed_holds<'a>(state: &'a State, history: &dyn FeedHoldHistory) -> Cow<'a, State> {
    let database = state.database();
    let head = state.head();
    let Some(time) = history.time_through(database, head) else {
        return Cow::Borrowed(state);
    };
    let mut projected = Cow::Borrowed(state);
    for root in state.roots.values() {
        let Owner::Hold(id) = root.owner else {
            continue;
        };
        if state.ended.contains_key(&root.owner) {
            continue;
        }
        if history
            .feed_hold_until(database, id, head)
            .is_some_and(|until| crate::decision::feed_hold_due(until.0, time.0))
        {
            projected
                .to_mut()
                .ended
                .entry(root.owner)
                .or_insert(Reason::HoldExpired);
        }
    }
    projected
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryFloor {
    pub position: Position,
    pub system_time: Time,
}

/// Checks every table the read can touch against its floors in the same applied database.
/// An unavailable map returns `UnknownHistoryFloor` when the read touches tables.
/// Within a complete map, an absent table has no floor.
/// An absent cap leaves only the cut restriction.
/// `BelowFloor` identifies the greatest violated floor position.
pub fn check_history_floor<'a>(
    floors: Option<&BTreeMap<TableRef, HistoryFloor>>,
    tables: impl IntoIterator<Item = &'a TableRef>,
    cut: Position,
    cap: Option<Time>,
) -> Result<(), Refusal> {
    let mut tables = tables.into_iter();
    let Some(floors) = floors else {
        return if tables.next().is_none() {
            Ok(())
        } else {
            Err(Refusal::UnknownHistoryFloor)
        };
    };
    let retired = tables
        .filter_map(|table| floors.get(table))
        .filter(|floor| {
            crate::decision::below_history_floor(
                cut,
                floor.position,
                cap.map(|time| time.0),
                floor.system_time.0,
            )
        })
        .map(|floor| floor.position)
        .max();
    if let Some(floor) = retired {
        return Err(Refusal::BelowFloor { floor });
    }
    Ok(())
}
