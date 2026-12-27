//! The lifecycle view shared by head reads and keeper subscriptions.

use crate::standing::{Service, Standing};
use rtdb_pool_feed::FeedStanding;
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_standing_w49_step;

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

/// Opens the control section of a head without an End and supplies the lifecycle state the pool feed needs. How a database
/// ended comes from the End of its head alone ([`rtdb_log::ended::feed_end`]).
pub fn decode_feed_standing(bytes: &[u8]) -> Result<FeedStanding> {
    let input = standing_feed_input(&Standing::decode(bytes)?);
    let Some(tag) = step::feed_standing_kind(input) else {
        return Err(Anomaly::from_code(
            crate::errors::STANDING_STEP, "A head without an End states that its database ended",
        ));
    };
    Ok(match tag {
        step::FeedStandingTag::Quarantined => FeedStanding::Quarantined,
        step::FeedStandingTag::Serving => FeedStanding::Serving,
        step::FeedStandingTag::Suspended => FeedStanding::Suspended,
        step::FeedStandingTag::Resuming => FeedStanding::Resuming,
    })
}

use std::sync::Arc;
use rtdb_log::{DatabaseLog, head_annex::{HeadAnnex, ControlKind}, log_error as keeper_refusal, refusal::is_retired_unborn, physical::{Head, Cause, Versioned}};
use rtdb_pool_feed::FeedChange;
use rtdb_log::scoped_head::HeadObservation;

fn feed_head_standing(head: &Versioned<Head>, annex: &HeadAnnex) -> Result<FeedStanding> {
    match &head.value {
        Head::Ended { .. } => rtdb_log::ended::feed_end(head)?
            .map(FeedStanding::Ended)
            .ok_or_else(|| keeper_refusal(Cause::Corrupted)),
        Head::Open { .. } | Head::Sealed { .. } =>
            decode_feed_standing(&annex.control_body(ControlKind::Standing).map_err(keeper_refusal)?),
    }
}

async fn observe_feed_head(log: &DatabaseLog) -> Result<Option<HeadObservation>> {
    match log.observe_head().await {
        Ok(observed) => Ok(log.holds_pool(&observed.head).then_some(observed)),
        Err(error) if feed_standing_w49_step::absent(matches!(error, Cause::NotFound), is_retired_unborn(&error)) =>
            Ok(None),
        Err(error) => Err(keeper_refusal(error)),
    }
}

/// What a pool feed tells of the database of `log`, born under `feed_key`: its head, read from its register, and the last
/// batch that a quorum of its open segment's keepers holds committed. `None` when the pool of `log` no longer holds it.
pub async fn read_feed_change(log: &DatabaseLog, feed_key: bytes::Bytes) -> Result<Option<FeedChange>> {
    let Some(observed) = observe_feed_head(log).await? else { return Ok(None) };
    let head = &observed.head;
    let seal = match &head.value {
        Head::Open { genesis, .. } =>
            log.latest_seal_from(&observed).await.map_err(keeper_refusal)?.map(|seal| (Arc::new(genesis.clone()), seal)),
        Head::Sealed { .. } | Head::Ended { .. } => None,
    };
    let annex = HeadAnnex::decode(&head.annex).ok_or_else(|| keeper_refusal(Cause::Corrupted))?;
    let standing = feed_head_standing(head, &annex)?;
    // An unreadable birth refuses the read. Left out, a fork would be told as a database that was never forked.
    let birth = observed.birth(&log.db).map_err(keeper_refusal)?
        .map(|birth| birth.encode()).transpose()?.map(bytes::Bytes::from);
    Ok(Some(FeedChange {
        db: log.db.clone(),
        feed_key,
        head_version: head.version.0,
        kind: rtdb_pool_feed::classify_head(&head.value, &annex, &standing)?,
        head: head.value.clone(),
        source_id: 0,
        source_seq: 0,
        seal,
        birth,
    }))
}
