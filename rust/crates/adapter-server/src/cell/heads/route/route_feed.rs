//! Pool-scoped journal reads on any node of the cell, under Read on the whole cell.

use prost::Message;
use crate::protocol::decode::cell::{DecodedRouteChanges, DecodedRouteSnapshot};
use rtdb_cell_records::records::{RouteChange, RouteChanges, RouteEntry, RouteEvent, RoutePosition, RouteRecord, Undecoded, UnreadRoute};
use rtdb_value::page::Cursor;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route_feed_step;
use route_feed_step::{JournalGate, Remainder, SnapshotStart};

impl BoundHeads {
    /// Read on the cell: a capability chain of this cell whose coverage is the whole cell and whose rights there
    /// include Read. The journal names every database of the cell, so nothing narrower reads it.
    fn reads_the_cell(&self) -> Reply<()> {
        match route_feed_step::journal_gate(self.principal.capability(), self.heads.pool_watch.as_ref()) {
            JournalGate::Unauthorized => Err(Reason::Unauthorized(Default::default())),
            JournalGate::Unavailable => Err(Reason::Unavailable(Empty {})),
            JournalGate::Judge(capability, watch) => {
                let reads = capability.rights_on(AccessTarget::Cell, watch.wall.now()).is_ok_and(|rights| rights.contains(Right::Read));
                self.heads.reaches_cell(CellRead::Journal, Some(capability), reads)
            }
        }
    }

    async fn journal_release(&self) -> Reply<AnswerRelease> {
        let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        watch.release_directory(&self.heads, self.renewed().await?, DirectoryRead::Journal)
    }

    /// The route changes after the request's exclusive cursor, or the floor a cursor below retention resumes from.
    pub async fn route_changes(&self, request: DecodedRouteChanges) -> Reply<(proto::route_changes_reply::Outcome, AnswerRelease)> {
        use proto::route_changes_reply::Outcome;
        self.reads_the_cell()?;
        let pool = request.pool;
        let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let changes = self.heads.access.route_changes(&pool, request.after, request.limit, watch.monotonic.as_ref(), request.wait)
            .await.map_err(|error| refusal(&error))?;
        self.reads_the_cell()?;
        let outcome = match changes {
            RouteChanges::Page(changes) => Outcome::Page(proto::RouteChangesPage {
                changes: changes.iter().map(wire_change).collect(), pool: pool.to_string(),
            }),
            RouteChanges::Expired { floor } => Outcome::CursorExpired(proto::RouteCursorExpired {
                floor: floor.0, pool: pool.to_string(),
            }),
            RouteChanges::Ahead { .. } =>
                return Err(refusal(&crate::protocol::errors::unusable_cursor("The cursor is ahead of the route journal of the pool"))),
        };
        Ok((outcome, self.journal_release().await?))
    }

    /// One page of the route register; the first page reports the settled journal position to follow the feed from.
    pub async fn route_snapshot(&self, request: DecodedRouteSnapshot) -> Reply<(proto::RouteSnapshotPage, AnswerRelease)> {
        self.reads_the_cell()?;
        let cell = self.heads.access.cell();
        let pool = request.pool;
        let start = snapshot_start(cell, &pool, request.continuation.as_deref())?;
        let page = self.heads.access.route_snapshot(&pool, start, request.limit).await.map_err(|error| refusal(&error))?;
        let remainder = match route_feed_step::remainder(page.after) {
            Remainder::Continues(after) => proto::route_snapshot_page::Remainder::Continuation(
                proto::RouteSnapshotCursor {
                    cell: cell.to_owned(), position: page.position.0, after, pool: pool.to_string(),
                }.encode_to_vec().into(),
            ),
            Remainder::Complete => proto::route_snapshot_page::Remainder::Complete(Empty {}),
        };
        let answer = proto::RouteSnapshotPage {
            position: page.position.0,
            pool: pool.to_string(),
            routes: page.routes.iter().map(wire_route).collect(),
            unread: page.unread.iter().map(wire_unread).collect(),
            closed_pools: page.closed_pools.into_iter().map(|closed| proto::ClosedRoutePool {
                pool: closed.pool.to_string(), position: closed.position.0,
            }).collect(),
            draining_pools: page.draining_pools.into_iter().map(|closed| proto::ClosedRoutePool {
                pool: closed.pool.to_string(), position: closed.position.0,
            }).collect(),
            remainder: Some(remainder),
            listed: None,
        }.counted();
        Ok((answer, self.journal_release().await?))
    }
}

/// Where a listing goes on: behind the last row of the page that its cursor continues, or `None` for its first page.
fn snapshot_start(cell: &str, pool: &Pool, continuation: Option<&[u8]>) -> Reply<Option<(RoutePosition, String)>> {
    let opened = continuation.and_then(|bytes| {
        let cursor = proto::RouteSnapshotCursor::decode(bytes).ok()?;
        Cursor {
            question: (cursor.cell.as_str(), cursor.pool.as_str()), after: (RoutePosition(cursor.position), cursor.after),
        }.open(&(cell, pool.as_str())).filter(|(_, after)| route_feed_step::names_row(after.len()))
    });
    match route_feed_step::snapshot_start(continuation.is_some(), opened) {
        SnapshotStart::First => Ok(None),
        SnapshotStart::After(start) => Ok(Some(start)),
        SnapshotStart::Refused => Err(Reason::InvalidRequest(Default::default())),
    }
}

fn wire_change(entry: &RouteEntry) -> proto::RouteChange {
    use proto::route_change::Change;
    let (routed, change) = match &entry.event {
        RouteEvent::Route { database, generation, change, .. } => (Some((database.0.as_bytes(), generation.0)), wire_move(change)),
        RouteEvent::PoolClosed { pool } => (None, Change::PoolClosed(proto::RoutePoolClosed { pool: pool.to_string() })),
        RouteEvent::PoolDraining { pool } => (None, Change::PoolDraining(proto::RoutePoolDraining { pool: pool.to_string() })),
        RouteEvent::BirthReserved { pool } => (None, Change::BirthReserved(proto::RouteBirthReserved { pool: pool.to_string() })),
    };
    proto::RouteChange {
        position: entry.position.0,
        database_id: route_feed_step::event_database(routed.map(|(database, _)| database)).into(),
        route_generation: route_feed_step::event_generation(routed.map(|(_, generation)| generation)),
        change: Some(change),
    }
}

fn wire_move(change: &RouteChange) -> proto::route_change::Change {
    use proto::route_change::Change;
    let named = |pool: &Pool| pool.to_string();
    match change {
        RouteChange::Claimed { pool } => Change::Claimed(proto::RouteClaimed { to_pool: named(pool) }),
        RouteChange::Moved { from, to } => Change::Moved(proto::RouteMoved { from_pool: named(from), to_pool: named(to) }),
        RouteChange::Gone { pool } => Change::Gone(proto::RouteGone { from_pool: named(pool) }),
        RouteChange::MoveReserved { from, to } => Change::MoveReserved(proto::RouteMoveReserved { from_pool: named(from), to_pool: named(to) }),
        RouteChange::MoveAdmitted { from, to } => Change::MoveAdmitted(proto::RouteMoveAdmitted { from_pool: named(from), to_pool: named(to) }),
        RouteChange::MoveCancelled { from, to } => Change::MoveCancelled(proto::RouteMoveCancelled { from_pool: named(from), to_pool: named(to) }),
        RouteChange::MoveAborted { from, to } => Change::MoveAborted(proto::RouteMoveAborted { from_pool: named(from), to_pool: named(to) }),
    }
}

fn wire_unread(unread: &UnreadRoute) -> proto::UnreadRoute {
    let reason = match unread.why {
        Undecoded::Damaged => proto::UnreadRouteReason::Damaged,
        Undecoded::OtherFormat => proto::UnreadRouteReason::OtherFormat,
    };
    proto::UnreadRoute { database_id: Bytes::copy_from_slice(unread.database.0.as_bytes()), reason: reason.into() }
}

fn wire_route(route: &RouteRecord) -> proto::RoutedDatabase {
    proto::RoutedDatabase {
        database_id: Bytes::copy_from_slice(route.database.0.as_bytes()),
        pool: route.pool.to_string(),
        route_generation: route.generation.0,
        position: route.position.0,
    }
}
