//! The lifecycle view shared by head reads and keeper subscriptions.

use crate::standing::{Service, Standing};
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
