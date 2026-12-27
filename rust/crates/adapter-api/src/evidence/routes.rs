//! Admission for one pool's route feed. Positions are local to the reporting
//! pool. A snapshot can include routes written after its resume position.
//! A consumer replacing its hints must keep the previous view on any error.

use rtdb_domain::names::PoolName;
use rtdb_frame_evidence::certificate::Invalid;
use rtdb_value::error::Result;

use crate::{peer::directory::v1 as wire, operator::v1 as operator};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod routes_w29_step;
use routes_w29_step::{self as feed, MoveStep, PoolMark, Told};

#[derive(Debug)]
pub struct Route {
    pub database: [u8; 16],
    pub generation: u64,
    pub position: u64,
}

/// The pool at the snapshot position. Only the first page reports this
/// fact. Later pages leave it unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Draining(u64),
    Closed(u64),
}

/// A page suitable for replacing a pool's table once all pages have arrived.
#[derive(Debug)]
pub struct Snapshot {
    pub position: u64,
    pub routes: Vec<Route>,
    pub standing: Option<Standing>,
    pub next: Option<bytes::Bytes>,
}

fn identity(raw: &[u8]) -> Result<[u8; 16]> {
    let database = <[u8; 16]>::try_from(raw).map_err(|_| Invalid::Identity.anomaly())?;
    if !feed::names_database(u128::from_be_bytes(database)) { return Err(Invalid::Identity.anomaly()); }
    Ok(database)
}

impl wire::RouteSnapshotPage {
    /// Require every entry readable. A partial-list consumer must instead
    /// retain unknown entries and cannot use this replacement operation.
    pub fn replacement(mut self, pool: &str, cursor: Option<(u64, &[u8])>) -> Result<Snapshot> {
        self.check_page(pool, cursor)?;
        let next = following_page(self.remainder.take(), cursor.map(|(_, token)| token))?;
        let standing = self.pool_standing(pool, cursor.is_none())?;
        let routes = self.routes.into_iter().map(|route| listed_route(route, pool)).collect::<Result<_>>()?;
        Ok(Snapshot { position: self.position, routes, next, standing })
    }

    fn check_page(&self, pool: &str, cursor: Option<(u64, &[u8])>) -> Result<()> {
        self.whole().map_err(|_| Invalid::Malformed.anomaly())?;
        let resumed = feed::resumes_listing(cursor.map(|(start, token)| (start, token.is_empty())), self.position);
        if !feed::replaces(PoolName::accepts(pool), self.pool == pool, step::snapshot_whole(self.unread.len()), resumed) {
            return Err(Invalid::ScanWindow.anomaly());
        }
        Ok(())
    }

    fn pool_standing(&self, pool: &str, first: bool) -> Result<Option<Standing>> {
        let marked = |mark: &wire::ClosedRoutePool| {
            if !step::pool_mark(mark.pool == pool, mark.position, self.position) {
                return Err(Invalid::ScanWindow.anomaly());
            }
            Ok(mark.position)
        };
        match feed::pool_mark_of(self.closed_pools.len(), self.draining_pools.len(), first) {
            Some(PoolMark::Unmarked) => Ok(None),
            Some(PoolMark::Closed) => Ok(self.closed_pools.first().map(marked).transpose()?.map(Standing::Closed)),
            Some(PoolMark::Draining) => Ok(self.draining_pools.first().map(marked).transpose()?.map(Standing::Draining)),
            None => Err(Invalid::ScanWindow.anomaly()),
        }
    }
}

/// The token of the page after this one, or none at the end of the listing. `asked` is the token that this page answers.
fn following_page(
    remainder: Option<wire::route_snapshot_page::Remainder>, asked: Option<&[u8]>,
) -> Result<Option<bytes::Bytes>> {
    use wire::route_snapshot_page::Remainder;
    match remainder.ok_or_else(|| Invalid::Malformed.anomaly())? {
        Remainder::Complete(_) => Ok(None),
        Remainder::Continuation(next) => {
            if !step::continuation_moves(next.is_empty(), asked == Some(next.as_ref())) {
                return Err(Invalid::ScanWindow.anomaly());
            }
            Ok(Some(next))
        }
    }
}

fn listed_route(route: wire::RoutedDatabase, pool: &str) -> Result<Route> {
    if !step::route_listed(route.pool == pool, route.position, route.route_generation) {
        return Err(Invalid::Identity.anomaly());
    }
    Ok(Route {
        database: identity(&route.database_id)?, generation: route.route_generation, position: route.position,
    })
}

/// Each variant fixes which side of a movement may report it.
#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Closed,
    Draining,
    BirthReserved,
    Claimed { database: [u8; 16] },
    Gone { database: [u8; 16], generation: u64, from: String },
    Moved(Move),
    Reserved(Move),
    Admitted(Move),
    Cancelled(Move),
    Aborted(Move),
}

#[derive(Debug, PartialEq, Eq)]
pub struct Move {
    pub database: [u8; 16],
    pub generation: u64,
    pub from: String,
    pub to: String,
}

fn movement(database: [u8; 16], generation: u64, from: String, to: String, pool: &str, told: MoveStep) -> Result<Move> {
    let here = step::journal_side(feed::told_by_destination(told), to == pool, from == pool);
    if !step::movement_valid(from != to, PoolName::accepts(&from), PoolName::accepts(&to), here) {
        return Err(Invalid::Identity.anomaly());
    }
    Ok(Move { database, generation, from, to })
}

impl wire::RouteChange {
    fn event(mut self, pool: &str) -> Result<Event> {
        let change = self.change.take().ok_or_else(|| Invalid::Malformed.anomaly())?;
        if step::route_assigned(self.route_generation) {
            self.route_event(change, pool)
        } else {
            self.unassigned_event(change, pool)
        }
    }

    fn unassigned_event(&self, change: wire::route_change::Change, pool: &str) -> Result<Event> {
        use wire::route_change::Change;
        match change {
            Change::PoolClosed(m) => self.pool_event(&m.pool, pool, Event::Closed),
            Change::PoolDraining(m) => self.pool_event(&m.pool, pool, Event::Draining),
            Change::BirthReserved(m) => self.pool_event(&m.pool, pool, Event::BirthReserved),
            Change::Claimed(_) => Err(Invalid::Identity.anomaly()),
            Change::Gone(m) => self.gone(m.from_pool),
            Change::Moved(_) | Change::MoveReserved(_) | Change::MoveAdmitted(_)
            | Change::MoveCancelled(_) | Change::MoveAborted(_) => Err(Invalid::Malformed.anomaly()),
        }
    }

    fn pool_event(&self, named: &str, pool: &str, event: Event) -> Result<Event> {
        if !step::pool_event(self.database_id.is_empty(), self.route_generation, named == pool) {
            return Err(Invalid::Identity.anomaly());
        }
        Ok(event)
    }

    fn claimed(&self, to: &str, pool: &str) -> Result<Event> {
        if !step::claim_valid(self.route_generation, to == pool) { return Err(Invalid::Identity.anomaly()); }
        Ok(Event::Claimed { database: identity(&self.database_id)? })
    }

    fn gone(&self, from: String) -> Result<Event> {
        // A replacement may announce the old route in the admitting pool.
        if !PoolName::accepts(&from) { return Err(Invalid::Identity.anomaly()); }
        if !step::route_assigned(self.route_generation) { return Err(Invalid::Malformed.anomaly()); }
        Ok(Event::Gone { database: identity(&self.database_id)?, generation: self.route_generation, from })
    }

    fn moved(&self, from: String, to: String, pool: &str) -> Result<Event> {
        if !step::move_generation(self.route_generation) { return Err(Invalid::Malformed.anomaly()); }
        movement(identity(&self.database_id)?, self.route_generation, from, to, pool, MoveStep::Moved).map(Event::Moved)
    }

    fn route_event(&self, change: wire::route_change::Change, pool: &str) -> Result<Event> {
        use wire::route_change::Change;
        let moved = |from, to, told| movement(identity(&self.database_id)?, self.route_generation, from, to, pool, told);
        match change {
            Change::PoolClosed(_) | Change::PoolDraining(_) | Change::BirthReserved(_) => Err(Invalid::Identity.anomaly()),
            Change::Claimed(m) => self.claimed(&m.to_pool, pool),
            Change::Gone(m) => self.gone(m.from_pool),
            Change::Moved(m) => self.moved(m.from_pool, m.to_pool, pool),
            Change::MoveReserved(m) => moved(m.from_pool, m.to_pool, MoveStep::Reserved).map(Event::Reserved),
            Change::MoveAdmitted(m) => moved(m.from_pool, m.to_pool, MoveStep::Admitted).map(Event::Admitted),
            Change::MoveCancelled(m) => moved(m.from_pool, m.to_pool, MoveStep::Cancelled).map(Event::Cancelled),
            Change::MoveAborted(m) => moved(m.from_pool, m.to_pool, MoveStep::Aborted).map(Event::Aborted),
        }
    }
}

#[derive(Debug)]
pub struct Journal {
    pub events: Vec<(u64, Event)>,
    pub position: u64,
}

impl wire::RouteChangesPage {
    /// Admit the entire page before exposing any event or advancing the cursor.
    pub fn following(self, pool: &str, after: u64) -> Result<Journal> {
        if !PoolName::accepts(pool) || self.pool != pool { return Err(Invalid::Identity.anomaly()); }
        let mut position = after;
        let mut events = Vec::with_capacity(self.changes.len());
        for entry in self.changes {
            if !step::position_follows(position, entry.position) { return Err(Invalid::Feed.anomaly()); }
            position = entry.position;
            events.push((position, entry.event(pool)?));
        }
        Ok(Journal { events, position })
    }
}

impl wire::RouteCursorExpired {
    pub fn below_retention(self, pool: &str, after: u64) -> Result<()> {
        if !PoolName::accepts(pool) || !step::expiry_valid(self.pool == pool, after, self.floor) {
            return Err(Invalid::Feed.anomaly());
        }
        Ok(())
    }
}

impl operator::RetirePoolReply {
    /// BeginDrain can discover a permanent closure. Draining alone never proves retirement.
    pub fn receipt(self, pool: &str, mode: operator::PoolRetirementMode) -> Result<operator::retire_pool_reply::Outcome> {
        use operator::{PoolRetirementMode, retire_pool_reply::Outcome};
        if !PoolName::accepts(pool) || mode == PoolRetirementMode::Unspecified {
            return Err(Invalid::Identity.anomaly());
        }
        let outcome = self.outcome.ok_or_else(|| Invalid::Malformed.anomaly())?;
        let (told, own) = match &outcome {
            Outcome::Refusal(_) => (Told::Refusal, false),
            Outcome::Retired(m) => (Told::Retired, step::receipt_valid(m.pool == pool, m.position)),
            Outcome::Draining(m) => (Told::Draining, step::receipt_valid(m.pool == pool, m.position)),
        };
        if !feed::answers_order(told, mode == PoolRetirementMode::BeginDrain, own) { return Err(Invalid::Identity.anomaly()); }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests;
