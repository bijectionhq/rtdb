//! Requests an idle Beacon from the pool member writing the observed Home.

use std::{io, sync::Arc, time::Duration};

use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, Code, ForbiddenKind, Kind, Result, UnavailableKind, UnsupportedKind},
    timestamp::Timestamp,
};
use rtdb_wire::{error_codec::decode_anomaly, idle_owner::{IDLE_OWNER_TIME_PATH, v1::{MarkReply, MarkRequest}}, told::field::present};
use tonic::{Request, Status, transport::{Channel, Endpoint}};
use rtdb_writer::writer::IdleMark;

use super::{IdleBeacon, head_access_step::{self, IdleReply}};
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::HomeWriter};
use crate::{peer::{Dialer, idle_owner::MAX_MESSAGE_BYTES, mark_codec::MarkCodec}, pool_reads::HomeRoute};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod call_step;

const HOME_ATTEMPTS: usize = 5;
const HOME_UNREACHABLE: Code = Code::new("rtdb.shard/home-unreachable", Kind::Unavailable(UnavailableKind::PeerIo));
const FORBIDDEN: Code = Code::new("rtdb.shard-api/forbidden", Kind::Forbidden(ForbiddenKind::PermissionDenied));
const UNKNOWN_CALL: Code = Code::new("rtdb.shard-api/unknown-call", Kind::Unsupported(UnsupportedKind::Unsupported));

/// The base owner-time client. A reconnect resolves the Home route again.
pub struct RemoteIdleBeacon {
    route: Arc<HomeRoute>,
    dialer: Dialer,
}

impl RemoteIdleBeacon {
    pub fn new(route: Arc<HomeRoute>, dialer: Dialer) -> Self { Self { route, dialer } }

    fn channel(&self, database: DatabaseId, budget: &DispatchBudget) -> Channel {
        let route = Arc::clone(&self.route);
        let dialer = self.dialer.clone();
        let budget = budget.clone();
        let connector = tower::service_fn(move |_: http::Uri| {
            let budget = budget.clone();
            let route = Arc::clone(&route);
            let dialer = dialer.clone();
            async move {
                let HomeWriter::Live(member) = route.peer_of(database, &budget).await.map_err(|error| io::Error::other(error.to_string()))? else {
                    return Err(io::Error::other("No node advertises the home of the database"));
                };
                dialer.open_idle_owner(&member, database, &budget).await
                    .map(hyper_util::rt::TokioIo::new).map_err(io::Error::other)
            }
        });
        Endpoint::from_static("http://home.shard.rtdb").connect_with_connector_lazy(connector)
    }
}

#[async_trait::async_trait]
impl IdleBeacon for RemoteIdleBeacon {
    async fn request(&self, database: DatabaseId, through: Version) -> Result<Option<IdleMark>> {
        let budget = &DispatchBudget::standard(self.dialer.monotonic());
        let channel = self.channel(database, budget);
        let expired = || Anomaly::from_code(HOME_UNREACHABLE, "The idle-owner request reached its deadline");
        let mut tried = 1;
        loop {
            let answer = budget.run(idle_owner_time(channel.clone(), through)).await.ok_or_else(expired)?;
            let peer_io = answer.as_ref().is_err_and(|error| matches!(error.kind, Kind::Unavailable(UnavailableKind::PeerIo)));
            let Some(next) = head_access_step::idle_retry(peer_io, tried, HOME_ATTEMPTS) else { return answer };
            tried = next;
            if !budget.retry_after(Duration::from_millis(10u64 << tried.min(6))).await {
                return Err(expired());
            }
        }
    }
}

async fn idle_owner_time(channel: Channel, through: Version) -> Result<Option<IdleMark>> {
    let mut grpc = tonic::client::Grpc::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    grpc.ready().await.map_err(|error| {
        Anomaly::from_code(HOME_UNREACHABLE, format!("A shard peer connection is not ready: {error}"))
    })?;
    let request = MarkRequest { through: through.0 };
    let reply: MarkReply = grpc.unary(Request::new(request), http::uri::PathAndQuery::from_static(IDLE_OWNER_TIME_PATH), MarkCodec::default())
        .await.map_err(call_error)?.into_inner();
    match reply.error {
        Some(error) => Err(decode_anomaly(&error)),
        None => mark_of(&reply),
    }
}

/// The mark that the peer tells of. A mark says its position and its time, and an answer with neither says that there is none.
fn mark_of(reply: &MarkReply) -> Result<Option<IdleMark>> {
    match head_access_step::idle_reply(reply.w, present("mark.time_micros", reply.time_micros)) {
        IdleReply::Empty => Ok(None),
        IdleReply::MissingPosition => Err(Anomaly::from_code(UNKNOWN_CALL, "A shard peer told the time of a mark without its position")),
        IdleReply::MissingTime(refused) => Err(Anomaly::from_code(UNKNOWN_CALL, format!("A shard peer told no whole mark: {refused}"))),
        IdleReply::Mark(position, time) => Ok(Some(IdleMark { at: Version(position), time: Timestamp(time) })),
    }
}

fn call_error(status: Status) -> Anomaly {
    match call_step::call_fault(status.code() as i32) {
        call_step::CallFault::Forbidden => Anomaly::from_code(FORBIDDEN, status.message().to_owned()),
        call_step::CallFault::Unknown => Anomaly::from_code(UNKNOWN_CALL, status.message().to_owned()),
        call_step::CallFault::Lost => Anomaly::from_code(HOME_UNREACHABLE, format!("A shard peer call was lost: {status}")),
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
        let reply = |w, time_micros| MarkReply { w, time_micros, error: None };
        assert!(mark_of(&reply(0, None)).unwrap().is_none());
        let mark = mark_of(&reply(7, Some(0))).unwrap().unwrap();
        assert_eq!((mark.at, mark.time), (Version(7), Timestamp(0)));
        assert_eq!(mark_of(&reply(7, None)).err().unwrap().code, UNKNOWN_CALL);
        assert_eq!(mark_of(&reply(0, Some(3))).err().unwrap().code, UNKNOWN_CALL);
    }

    #[test]
    fn a_status_is_told_by_what_asking_again_can_change() {
        let told = |code| call_error(Status::new(code, "refused")).code;
        assert_eq!(told(tonic::Code::PermissionDenied), FORBIDDEN);
        assert_eq!(told(tonic::Code::Unimplemented), UNKNOWN_CALL);
        assert_eq!(told(tonic::Code::InvalidArgument), UNKNOWN_CALL);
        for lost in [tonic::Code::Unavailable, tonic::Code::DeadlineExceeded, tonic::Code::Internal, tonic::Code::Unknown] {
            assert_eq!(told(lost), HOME_UNREACHABLE);
        }
    }
}
