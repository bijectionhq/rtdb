//! Pool-scoped journal reads on any node of the cell, under Read on the whole cell.

use prost::Message;
use rtdb_cell::head_access::Pool;
use rtdb_cell::records::{RouteChange, RouteChanges, RouteEntry, RouteEvent, RoutePosition, RouteRecord};

use super::*;

/// The page size a request of zero selects.
const DEFAULT_LIMIT: usize = 256;

impl BoundHeads {
    /// Read on the cell: a capability chain of this cell whose coverage is the whole cell and whose rights there
    /// include Read. The journal names every database of the cell, so nothing narrower reads it.
    fn reads_the_cell(&self) -> Reply<()> {
        let capability = self.principal.capability().ok_or(Reason::Unauthorized(Default::default()))?;
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        if capability.cell().as_str() != self.heads.access.cell() {
            return Err(Reason::Unauthorized(Default::default()));
        }
        if !capability.rights_on(AccessTarget::Cell, watch.wall.now()).is_ok_and(|rights| rights.contains(Right::Read)) {
            return Err(Reason::Unauthorized(Default::default()));
        }
        Ok(())
    }

    /// The route changes after the request's exclusive cursor, or the floor a cursor below retention resumes from.
    pub async fn route_changes(&self, request: proto::RouteChangesRequest) -> Reply<proto::route_changes_reply::Outcome> {
        use proto::route_changes_reply::Outcome;
        self.reads_the_cell()?;
        let pool = selected_pool(request.pool.as_deref())?;
        let limit = if request.limit == 0 { DEFAULT_LIMIT } else { request.limit as usize };
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        let wait = std::time::Duration::from_millis(u64::from(request.wait_millis))
            .min(crate::protocol::verbs::MAX_READ_WAIT);
        let changes = self.heads.access.route_changes(&pool, RoutePosition(request.after), limit, watch.monotonic.as_ref(), wait)
            .await.map_err(|error| refusal(&error))?;
        self.reads_the_cell()?;
        match changes {
            RouteChanges::Page(changes) => Ok(Outcome::Page(proto::RouteChangesPage {
                changes: changes.iter().map(wire_change).collect(), pool: pool.to_string(),
            })),
            RouteChanges::Expired { floor } => Ok(Outcome::CursorExpired(proto::RouteCursorExpired {
                floor: floor.0, pool: pool.to_string(),
            })),
            RouteChanges::Ahead { .. } => Err(Reason::InvalidRequest(Empty {})),
        }
    }

    /// One page of the route register; the first page reports the settled journal position to follow the feed from.
    pub async fn route_snapshot(&self, request: proto::RouteSnapshotRequest) -> Reply<proto::RouteSnapshotPage> {
        self.reads_the_cell()?;
        let cell = self.heads.access.cell();
        let pool = selected_pool(request.pool.as_deref())?;
        let start = match request.continuation.as_deref() {
            Some(bytes) => {
                let cursor = proto::RouteSnapshotCursor::decode(bytes).map_err(|_| Reason::InvalidRequest(Empty {}))?;
                if cursor.cell != cell || cursor.pool != pool.as_str() || cursor.after.is_empty() {
                    return Err(Reason::InvalidRequest(Empty {}));
                }
                Some((RoutePosition(cursor.position), cursor.after))
            }
            None => None,
        };
        let limit = if request.limit == 0 { DEFAULT_LIMIT } else { request.limit as usize };
        let page = self.heads.access.route_snapshot(&pool, start, limit).await.map_err(|error| refusal(&error))?;
        let remainder = match page.after {
            Some(after) => proto::route_snapshot_page::Remainder::Continuation(
                proto::RouteSnapshotCursor {
                    cell: cell.to_owned(), position: page.position.0, after, pool: pool.to_string(),
                }.encode_to_vec().into(),
            ),
            None => proto::route_snapshot_page::Remainder::Complete(Empty {}),
        };
        Ok(proto::RouteSnapshotPage {
            position: page.position.0,
            pool: pool.to_string(),
            routes: page.routes.iter().map(wire_route).collect(),
            closed_pools: page.closed_pools.into_iter().map(|closed| proto::ClosedRoutePool {
                pool: closed.pool.to_string(), position: closed.position.0,
            }).collect(),
            draining_pools: page.draining_pools.into_iter().map(|closed| proto::ClosedRoutePool {
                pool: closed.pool.to_string(), position: closed.position.0,
            }).collect(),
            remainder: Some(remainder),
        })
    }
}

fn selected_pool(pool: Option<&str>) -> Reply<Pool> {
    let invalid = || Reason::InvalidRequest(Empty {});
    rtdb_cell::peer::data_pool(pool.ok_or_else(invalid)?).map_err(|_| invalid())
}

fn wire_change(entry: &RouteEntry) -> proto::RouteChange {
    use proto::route_change::Change;
    let (database_id, route_generation, change) = match &entry.event {
        RouteEvent::Route { database, generation, change, .. } => {
            let change = match change {
                RouteChange::Claimed { pool } => Change::Claimed(proto::RouteClaimed { to_pool: pool.to_string() }),
                RouteChange::Moved { from, to } => Change::Moved(proto::RouteMoved {
                    from_pool: from.to_string(), to_pool: to.to_string(),
                }),
                RouteChange::Gone { pool } => {
                    Change::Gone(proto::RouteGone { from_pool: pool.to_string() })
                }
                RouteChange::MoveReserved { from, to } => Change::MoveReserved(proto::RouteMoveReserved {
                    from_pool: from.to_string(), to_pool: to.to_string(),
                }),
                RouteChange::MoveAdmitted { from, to } => Change::MoveAdmitted(proto::RouteMoveAdmitted {
                    from_pool: from.to_string(), to_pool: to.to_string(),
                }),
                RouteChange::MoveCancelled { from, to } => Change::MoveCancelled(proto::RouteMoveCancelled {
                    from_pool: from.to_string(), to_pool: to.to_string(),
                }),
                RouteChange::MoveAborted { from, to } => Change::MoveAborted(proto::RouteMoveAborted {
                    from_pool: from.to_string(), to_pool: to.to_string(),
                }),
            };
            (Bytes::copy_from_slice(database.0.as_bytes()), generation.0, change)
        }
        RouteEvent::PoolClosed { pool } => {
            (Bytes::new(), 0, Change::PoolClosed(proto::RoutePoolClosed { pool: pool.to_string() }))
        }
        RouteEvent::PoolDraining { pool } => {
            (Bytes::new(), 0, Change::PoolDraining(proto::RoutePoolDraining { pool: pool.to_string() }))
        }
        RouteEvent::BirthReserved { pool } => {
            (Bytes::new(), 0, Change::BirthReserved(proto::RouteBirthReserved { pool: pool.to_string() }))
        }
    };
    proto::RouteChange { position: entry.position.0, database_id, route_generation, change: Some(change) }
}

fn wire_route(route: &RouteRecord) -> proto::RoutedDatabase {
    proto::RoutedDatabase {
        database_id: Bytes::copy_from_slice(route.database.0.as_bytes()),
        pool: route.pool.to_string(),
        route_generation: route.generation.0,
        position: route.position.0,
    }
}
