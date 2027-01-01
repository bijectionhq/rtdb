//! Pool-scoped journal reads on any node of the cell, under Read on the whole cell.

use prost::Message;
use crate::protocol::decode::cell::{DecodedRouteChanges, DecodedRouteSnapshot};
use rtdb_cell_registers::records::{RouteChange, RouteChanges, RouteEntry, RouteEvent, RoutePosition, RouteRecord, Undecoded, UnreadRoute};
use rtdb_storage_encoding::page::Cursor;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route_feed_step;
use route_feed_step::{JournalGate, Remainder, SnapshotStart};

impl BoundHeads {
    /// Read on the cell: a capability chain of this cell whose coverage is the whole cell and whose rights there
    /// include Read. The journal names every database of the cell, so nothing narrower reads it.
    fn reads_the_cell(&self) -> Reply<()> {
        match route_feed_step::journal_gate(self.principal.role_session(), self.heads.pool_watch.as_ref()) {
            JournalGate::Unauthorized => Err(Reason::Unauthorized(Default::default())),
            JournalGate::Unavailable => Err(Reason::Unavailable(Empty {})),
            JournalGate::Judge(capability, watch) => {
                let reads = capability.rights_on(AccessTarget::Cell, watch.wall.now()).is_ok_and(|rights| rights.contains(Right::Read));
                self.heads.reaches_cell(CellRead::Journal, Some(capability), reads)
            }
        }
    }

    async fn journal_release(&self) -> Reply<()> {
        let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        watch.release_directory(&self.heads, self.renewed().await?, DirectoryRead::Journal)
    }

    /// The route changes after the request's exclusive cursor, or the floor a cursor below retention resumes from.
    pub async fn route_changes(&self, request: DecodedRouteChanges) -> Reply<proto::route_changes_reply::Outcome> {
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
        self.journal_release().await?;
        Ok(outcome)
    }

    /// One page of the route register; the first page reports the settled journal position to follow the feed from.
    pub async fn route_snapshot(&self, request: DecodedRouteSnapshot) -> Reply<proto::RouteSnapshotPage> {
        self.reads_the_cell()?;
        let cell = self.heads.access.cell();
        let pool = request.pool;
        let start = snapshot_start(cell, &pool, request.continuation.as_deref())?;
        let page = self.heads.access.route_snapshot(&pool, start, request.limit).await.map_err(|error| refusal(&error))?;
        let remainder = match route_feed_step::remainder(page.after) {
            Remainder::Continues(after) => {
                let (cell, position, after, pool) = route_feed_step::cursor_fields(
                    (cell.to_owned(), pool.to_string()), (page.position.0, after),
                );
                let cursor = proto::RouteSnapshotCursor { cell, position, after, pool };
                proto::route_snapshot_page::Remainder::Continuation(cursor.encode_to_vec().into())
            }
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
        self.journal_release().await?;
        Ok(answer)
    }
}

/// Where a listing goes on: behind the last row of the page that its cursor continues, or `None` for its first page.
fn snapshot_start(cell: &str, pool: &Pool, continuation: Option<&[u8]>) -> Reply<Option<(RoutePosition, String)>> {
    let opened = continuation.and_then(|bytes| {
        let cursor = route_feed_step::decoded_cursor(proto::RouteSnapshotCursor::decode(bytes))?;
        let (question, after) = route_feed_step::cursor_binding((
            cursor.cell.as_str(), cursor.position, cursor.after, cursor.pool.as_str(),
        ));
        Cursor { question, after }.open(&(cell, pool.as_str()))
            .filter(|(_, key)| route_feed_step::names_row(key.len()))
            .map(|(position, key)| (RoutePosition(position), key))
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
    let (database_id, route_generation) = route_feed_step::event_identity(routed);
    proto::RouteChange {
        position: entry.position.0,
        database_id: database_id.into(),
        route_generation,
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
        RouteChange::MoveReserved { from, to } | RouteChange::MoveAdmitted { from, to }
        | RouteChange::MoveCancelled { from, to } | RouteChange::MoveAborted { from, to } =>
            wire_phase(move_phase(change), named(from), named(to)),
    }
}

fn move_phase(change: &RouteChange) -> route_feed_step::Phase {
    route_feed_step::move_phase(
        matches!(change, RouteChange::MoveReserved { .. }), matches!(change, RouteChange::MoveAdmitted { .. }),
        matches!(change, RouteChange::MoveCancelled { .. }),
    )
}

fn wire_phase(phase: route_feed_step::Phase, from_pool: String, to_pool: String) -> proto::route_change::Change {
    use route_feed_step::Phase;
    use proto::route_change::Change;
    match phase {
        Phase::Reserved => Change::MoveReserved(proto::RouteMoveReserved { from_pool, to_pool }),
        Phase::Admitted => Change::MoveAdmitted(proto::RouteMoveAdmitted { from_pool, to_pool }),
        Phase::Cancelled => Change::MoveCancelled(proto::RouteMoveCancelled { from_pool, to_pool }),
        Phase::Aborted => Change::MoveAborted(proto::RouteMoveAborted { from_pool, to_pool }),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_cursor_opens_only_for_its_question_and_keeps_its_tip() {
        let pool = Pool::new("source");
        for tip in [0, u64::MAX] {
            let (cell, position, after, named_pool) = route_feed_step::cursor_fields(
                (String::from("cell"), pool.to_string()), (tip, String::from("row/π")),
            );
            let cursor = proto::RouteSnapshotCursor { cell, position, after, pool: named_pool };
            let wire = cursor.encode_to_vec();
            assert_eq!(snapshot_start("cell", &pool, Some(&wire)), Ok(Some((RoutePosition(tip), String::from("row/π")))));
            assert!(matches!(snapshot_start("other", &pool, Some(&wire)), Err(Reason::InvalidRequest(_))));
            assert!(matches!(snapshot_start("cell", &Pool::new("other"), Some(&wire)), Err(Reason::InvalidRequest(_))));
        }
    }

    #[test]
    fn an_absent_cursor_is_the_only_way_to_start_over() {
        let pool = Pool::new("source");
        let empty = proto::RouteSnapshotCursor {
            cell: String::from("cell"), position: 42, after: String::new(), pool: pool.to_string(),
        }.encode_to_vec();
        assert_eq!(snapshot_start("cell", &pool, None), Ok(None));
        assert!(matches!(snapshot_start("cell", &pool, Some(&empty)), Err(Reason::InvalidRequest(_))));
        assert!(matches!(snapshot_start("cell", &pool, Some(&[0xff])), Err(Reason::InvalidRequest(_))));
    }

    #[test]
    fn pool_events_never_carry_a_route_identity() {
        assert_eq!(route_feed_step::event_identity(None), (Vec::new(), 0));
        let database = [0; 16];
        assert_eq!(route_feed_step::event_identity(Some((&database, 0))), (database.to_vec(), 0));
        assert_eq!(route_feed_step::event_identity(Some((&database, u64::MAX))), (database.to_vec(), u64::MAX));
    }
}
