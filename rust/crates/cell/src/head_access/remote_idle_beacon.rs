//! Requests an idle Beacon from the pool member writing the observed Home.

use std::{sync::Arc, time::Duration};

use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::{error::{Anomaly, Kind, Result, UnavailableKind}, timestamp::Timestamp};
use rtdb_writer::writer::IdleMark;

use super::{IdleBeacon, head_access_step::{self, IdleReply}};
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::HomeWriter};
use crate::{peer::{Dialer, idle_owner::{IdleOwnerTransport, HOME_UNREACHABLE, UNKNOWN_CALL}}, pool_reads::HomeRoute};

const HOME_ATTEMPTS: usize = 5;

/// The base owner-time client. A reconnect resolves the Home route again.
pub struct RemoteIdleBeacon {
    route: Arc<HomeRoute>,
    dialer: Dialer,
    transport: Arc<dyn IdleOwnerTransport>,
}

impl RemoteIdleBeacon {
    pub fn new(route: Arc<HomeRoute>, dialer: Dialer, transport: Arc<dyn IdleOwnerTransport>) -> Self {
        Self { route, dialer, transport }
    }

    async fn attempt(&self, database: DatabaseId, through: Version, budget: &DispatchBudget) -> Result<Option<IdleMark>> {
        let HomeWriter::Live(member) = self.route.peer_of(database, budget).await? else {
            return Err(Anomaly::from_code(HOME_UNREACHABLE, "No node advertises the home of the database"));
        };
        let stream = self.dialer.open_idle_owner(&member, database, budget).await?;
        let (position, time) = self.transport.mark(stream, through).await?;
        mark_of(position, time)
    }
}

#[async_trait::async_trait]
impl IdleBeacon for RemoteIdleBeacon {
    async fn request(&self, database: DatabaseId, through: Version) -> Result<Option<IdleMark>> {
        let budget = &DispatchBudget::standard(self.dialer.monotonic());
        let expired = || Anomaly::from_code(HOME_UNREACHABLE, "The idle-owner request reached its deadline");
        let mut tried = 1;
        loop {
            let answer = budget.run(self.attempt(database, through, budget)).await.ok_or_else(expired)?;
            let peer_io = answer.as_ref().is_err_and(|error| matches!(error.kind, Kind::Unavailable(UnavailableKind::PeerIo)));
            let Some(next) = head_access_step::idle_retry(peer_io, tried, HOME_ATTEMPTS) else { return answer };
            tried = next;
            if !budget.retry_after(Duration::from_millis(10u64 << tried.min(6))).await {
                return Err(expired());
            }
        }
    }
}

/// The mark that the peer tells of. A mark says its position and its time, and an answer with neither says that there is none.
fn mark_of(position: u64, time: Option<i64>) -> Result<Option<IdleMark>> {
    match head_access_step::idle_reply(position, time.ok_or("missing mark.time_micros")) {
        IdleReply::Empty => Ok(None),
        IdleReply::MissingPosition => Err(Anomaly::from_code(UNKNOWN_CALL, "A shard peer told the time of a mark without its position")),
        IdleReply::MissingTime(refused) => Err(Anomaly::from_code(UNKNOWN_CALL, format!("A shard peer told no whole mark: {refused}"))),
        IdleReply::Mark(position, time) => Ok(Some(IdleMark { at: Version(position), time: Timestamp(time) })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_live_archive_with_a_gap_can_use_a_new_remote_mark() {
        assert!(head_access_step::idle_request(false, 4, 4, 7, 8));
        assert!(head_access_step::idle_request(false, 4, 7, 7, 8));
        assert!(!head_access_step::idle_request(true, 4, 7, 7, 8));
        assert!(!head_access_step::idle_request(false, 4, 3, 7, 8));
        assert!(!head_access_step::idle_request(false, 4, 8, 7, 9));
        assert!(!head_access_step::idle_request(false, 4, 7, 7, 7));
        assert!(!head_access_step::idle_advance(7, None));
        assert!(!head_access_step::idle_advance(7, Some(7)));
        assert!(head_access_step::idle_advance(7, Some(8)));
    }

    #[test]
    fn only_peer_io_retries_and_the_first_call_spends_one_attempt() {
        assert_eq!(head_access_step::idle_retry(false, 1, HOME_ATTEMPTS), None);
        assert_eq!(head_access_step::idle_retry(true, 1, HOME_ATTEMPTS), Some(2));
        assert_eq!(head_access_step::idle_retry(true, 4, HOME_ATTEMPTS), Some(5));
        assert_eq!(head_access_step::idle_retry(true, 5, HOME_ATTEMPTS), None);
        assert_eq!(head_access_step::idle_retry(true, usize::MAX, usize::MAX), None);
    }

    #[test]
    fn a_mark_without_its_time_or_its_position_is_refused() {
        assert!(mark_of(0, None).unwrap().is_none());
        let mark = mark_of(7, Some(0)).unwrap().unwrap();
        assert_eq!((mark.at, mark.time), (Version(7), Timestamp(0)));
        assert_eq!(mark_of(7, None).err().unwrap().code, UNKNOWN_CALL);
        assert_eq!(mark_of(0, Some(3)).err().unwrap().code, UNKNOWN_CALL);
    }
}
