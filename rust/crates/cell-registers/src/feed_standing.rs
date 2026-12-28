//! The lifecycle view shared by head reads and keeper subscriptions.

use crate::{records::ControlRecords, standing::{Service, Standing, TerminalDecision}};
use rtdb_domain::placement::DbRef;
use rtdb_log::{RtdbLog, State, StorageRefusal};
use rtdb_pool_feed::{FeedChange, HeadEnd, classify_head};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_store::register::{Cell, Db};
use rtdb_pool_feed::FeedStanding;
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

fn standing_feed_input(standing: &Standing) -> step::StandingFeedInput {
    match standing {
        Standing::Ended(_) => step::StandingFeedInput::Ended,
        Standing::Live { quarantine: Some(_), .. } => step::StandingFeedInput::Quarantined,
        Standing::Live { service, quarantine: None, .. } => match service {
            Service::Serving { .. } => step::StandingFeedInput::Serving,
            Service::Suspending { .. } | Service::Suspended { .. } => step::StandingFeedInput::SuspendingOrSuspended,
            Service::Resuming { .. } => step::StandingFeedInput::Resuming,
        },
    }
}

fn disagreement() -> Anomaly {
    Anomaly::from_code(crate::errors::STANDING_STEP, "The database standing does not cover this log position")
}

/// Where a database ended, and how its feed says so.
fn ended(terminal: &TerminalDecision) -> Option<(u64, HeadEnd)> {
    Some(match terminal {
        // No log is under the id, so no position of one belongs to it.
        TerminalDecision::Unborn => return None,
        TerminalDecision::Dropped { end_position } => (*end_position, HeadEnd::Dropped),
        TerminalDecision::Sealed { successor, capture_digest, end_position, .. } => (*end_position,
            HeadEnd::Decided { successor: DatabaseId(successor.into_bytes()), capture_digest: *capture_digest }),
        TerminalDecision::Lost { successor, end_position } => (*end_position,
            HeadEnd::Lost { successor: Some(DatabaseId(successor.into_bytes())) }),
    })
}

fn project(standing: &Standing, through: Lsn) -> Result<FeedStanding> {
    if let Standing::Ended(terminal) = standing {
        let (position, end) = ended(terminal).ok_or_else(disagreement)?;
        if !step::ends_at(position, through.0) { return Err(disagreement()); }
        return Ok(FeedStanding::Ended(end));
    }
    Ok(match step::feed_standing_kind(standing_feed_input(standing)).ok_or_else(disagreement)? {
        step::FeedStandingTag::Quarantined => FeedStanding::Quarantined,
        step::FeedStandingTag::Serving => FeedStanding::Serving,
        step::FeedStandingTag::Suspended => FeedStanding::Suspended,
        step::FeedStandingTag::Resuming => FeedStanding::Resuming,
    })
}

/// The end of the log whose state was read as `state`. An open log is read again, so that the end belongs to that state.
async fn sampled(log: &dyn RtdbLog, id: DatabaseId, state: &State) -> Result<Lsn> {
    match state {
        State::Writing(_) => {
            let at = log.tip(id).await.map_err(StorageRefusal::anomaly)?;
            if log.state(id).await.map_err(StorageRefusal::anomaly)?.as_ref() != Some(state) {
                return Err(StorageRefusal::Changed.anomaly());
            }
            Ok(at)
        }
        State::Parked { through, .. } | State::Closed { through } | State::Lost { through } => Ok(*through),
    }
}

/// Bracket the fresh log sample with the same standing revision.
/// A commit hint only names work. It never authenticates the resulting position.
pub async fn read_feed_change(
    records: &ControlRecords, log: &dyn RtdbLog, db: DbRef, feed_key: bytes::Bytes, hint: Option<Lsn>,
) -> Result<Option<FeedChange>> {
    let cell = Cell::new(db.cell.as_str());
    let id = DatabaseId(db.db.into_bytes());
    let observed = records.read_standing(&cell, Db(db.db)).await?.ok_or_else(disagreement)?;
    let Some(state) = log.state(id).await.map_err(StorageRefusal::anomaly)? else { return Ok(None) };
    let through = sampled(log, id, &state).await?;
    if !step::reaches_hint(matches!(state, State::Lost { .. }), hint.map(|at| at.0), through.0) {
        return Err(StorageRefusal::Transient.anomaly());
    }
    let current = records.read_standing(&cell, Db(db.db)).await?.ok_or_else(disagreement)?;
    if observed.tag != current.tag { return Err(StorageRefusal::Changed.anomaly()); }
    let standing = project(&observed.value.standing()?, through)?;
    let kind = classify_head(&state, &standing)?;
    Ok(Some(FeedChange {
        birth: observed.value.birth().map(bytes::Bytes::copy_from_slice),
        db, feed_key, head_version: observed.value.revision(), writer_epoch: observed.value.last_epoch(),
        state, through, kind, source_id: 0, source_seq: 0,
    }))
}
