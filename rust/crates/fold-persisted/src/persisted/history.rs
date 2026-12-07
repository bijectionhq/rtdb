//! Resolve fork and restore cuts from retained batch times and history floors.

use std::sync::Arc;

use rtdb_unit_store::cache::BufferPool;
use crate::snapshot::ReadBasis;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};

use super::{batch_time, first_batch_time_from};

/// Where a fork cuts its parent's history: at its head, as of a system time, or through a committed position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkFrom {
    Head,
    AsOf(Timestamp),
    Position(u64),
    Exact { position: u64, time: Timestamp },
}

/// The system times a database can be forked or restored at, `from` its history floor `through` its head.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RestorableRange {
    pub from: Timestamp,
    pub through: Timestamp,
}

pub fn basis_retired() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/basis-retired", "No retained root covers the requested position")
}

/// A fork or restore cut below `floor`, the oldest system time the database's files still hold every version from.
pub fn before_history(floor: Timestamp) -> Anomaly {
    Anomaly::incorrect("rtdb/history-window",
        format!("The cut is before the database's retained history; the earliest system time it can be cut at is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}

/// The retained history runs from the later of the catalog floor and the first batch at or above the Store floor.
pub async fn restorable_range(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, read_floor: Timestamp, store_floor: u64,
) -> Result<RestorableRange> {
    let through = head.cut().system_time;
    let store_from = first_batch_time_from(head, storage, store_floor).await?.unwrap_or(through);
    Ok(RestorableRange { from: read_floor.max(store_from), through })
}

/// The parent system time a fork reads as of, when its cut precedes the retained head.
pub async fn fork_cap(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, from: ForkFrom, read_floor: Timestamp, store_floor: u64,
) -> Result<Option<Timestamp>> {
    let time = match from {
        ForkFrom::Head => return Ok(None),
        ForkFrom::AsOf(time) => time,
        ForkFrom::Exact { position, time } => {
            head.check_not_undone(position)?;
            time
        }
        ForkFrom::Position(position) => {
            head.check_not_undone(position)?;
            if position >= head.cut().basis.position() { return Ok(None); }
            batch_time(head, storage, position).await?
        }
    };
    let range = restorable_range(head, storage, read_floor, store_floor).await?;
    if time < range.from {
        return Err(before_history(range.from));
    }
    Ok((time < range.through).then_some(time))
}
