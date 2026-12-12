//! What every reply of `rtdb.shard.v1` has in common: an error field that carries home's refusal in-band.

use rtdb_wire::{error::v1::Error, shard::v1 as pb};

pub trait Wire: prost::Message + Default + Send + Sync + 'static {
    /// The reply that says home refused the call.
    fn refused(error: Error) -> Self;
    /// Home's refusal, when it gave one.
    fn error(&self) -> Option<&Error>;
}

macro_rules! wire {
    ($($reply:ty),* $(,)?) => {$(
        impl Wire for $reply {
            fn refused(error: Error) -> Self { Self { error: Some(error), ..Self::default() } }
            fn error(&self) -> Option<&Error> { self.error.as_ref() }
        }
    )*};
}

wire!(
    pb::Done, pb::EraseTurnReply, pb::GrantReply, pb::GrantBatchReply, pb::SubmitBatchReply, pb::XactEndReply, pb::ForwardedReply, pb::StreamRoundReply, pb::CompletenessReply,
    pb::MarkReply, pb::RegisterReply, pb::HomeEpochReply, pb::AckHoldsReply, pb::OwedReply, pb::MailReply,
    pb::CensusFenceReply, pb::PushedReply, pb::PublishShardRootReply,
    pb::HandoffTrimReply, pb::ReadLeaseReply, pb::ReadFloorReply, pb::CutTimeReply, pb::CertifyCutReply, pb::CustodyFiringReply,
    pb::ReserveReply, pb::CheckTurnReply, pb::StagingWorkReply, pb::ScopeWorkReply, pb::FlushWorkReply, pb::FloorWorkReply,
);
