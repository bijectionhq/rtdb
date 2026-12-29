//! Cell Control decides which operator requests require write authority.

pub use rtdb_cell_registers::admin::{
    AdvertisedMember, AdvertisedRole, AdvertisedStanding, DisposedUnread, NamedErase, OwedErase, PoolPopulation,
    PublishedPoolSigner, QuarantineIncident, Reply, Request, UnreadableProof, UnreadableRange,
};
pub use rtdb_domain::cell_account::{CellAccount, CellAccountState};
pub use rtdb_domain::revision::RevisionSet;

#[path = "admin_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admin_step;
use admin_step::Effect;

pub(crate) fn mutates(request: &Request) -> bool { admin_step::mutates(effect(request)) }

fn effect(request: &Request) -> Effect {
    match request {
        Request::RestorePoints { .. } | Request::Resolve { .. } | Request::ReadQuarantine { .. } | Request::PoolSigner { .. }
        | Request::ReadStaleWorkBound { .. } | Request::Members { .. } | Request::ReadLostErases { .. }
        | Request::ReadPoolKek { .. } | Request::ReadStoreAdmission {} | Request::ListAccounts { .. } => Effect::Observes,
        Request::Create { .. } | Request::Drop { .. } | Request::Fork { .. }
        | Request::Restore { .. } | Request::Move { .. } | Request::DeclareLoss { .. } | Request::Route { .. }
        | Request::SetHistoryWindow { .. } | Request::AcceptQuarantine { .. }
        | Request::RotateFounderTrust { .. } | Request::RaiseStaleWorkBound { .. } | Request::SettleMember { .. }
        | Request::RotatePoolKek { .. } | Request::SetStoreAdmission { .. } | Request::SetAccount { .. } => Effect::Decides,
    }
}
