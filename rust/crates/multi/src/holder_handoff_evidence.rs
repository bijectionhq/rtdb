//! The exact placement scope retained by an application writer release.

use ring::digest::{Context, SHA256};
use rtdb_directory::{
    DeploymentRecord, MemberId, MemberRecord, MemberState, WriterAssignment, WriterHandoffPin,
    now_ms,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::admin::HolderObservation;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldingMove {
    pub operation: Uuid,
    pub installation: Uuid,
    pub incarnation: u64,
    pub source: MemberId,
    pub source_epoch: u64,
    pub target: MemberId,
}

impl HoldingMove {
    pub(crate) fn new(
        operation: Uuid,
        original: &HolderObservation,
        target: &MemberId,
    ) -> Result<Self> {
        if operation.is_nil()
            || original.authority.is_nil()
            || original.incarnation == 0
            || original.epoch == 0
            || &original.holder == target
            || original.epoch.checked_add(2).is_none()
        {
            return Err(conflict());
        }
        Ok(Self {
            operation,
            installation: original.authority,
            incarnation: original.incarnation,
            source: original.holder.clone(),
            source_epoch: original.epoch,
            target: target.clone(),
        })
    }

    pub(crate) fn hold(&self) -> [u8; 16] {
        let mut digest = Context::new(&SHA256);
        digest.update(b"rtdb.multi.source-handoff-hold.v1\0");
        digest.update(&serde_json::to_vec(self).expect("a holding move scope serializes"));
        digest.finish().as_ref()[..16]
            .try_into()
            .expect("16 bytes of SHA-256")
    }

    pub(crate) fn pin(&self) -> Result<WriterHandoffPin> {
        let target_epoch = self.source_epoch.checked_add(2).ok_or_else(conflict)?;
        Ok(WriterHandoffPin {
            operation: self.operation,
            source: self.source.clone(),
            source_epoch: self.source_epoch,
            target: self.target.clone(),
            target_epoch,
            hold: self.hold(),
        })
    }

    pub(crate) fn owns_installation(&self, current: &DeploymentRecord) -> bool {
        current.id == self.installation.to_string() && current.slot_generation == self.incarnation
    }

    pub(crate) fn authorizes_park(&self, current: &DeploymentRecord) -> bool {
        self.owns_installation(current)
            && current.epoch == self.source_epoch
            && current.holder.as_ref() == Some(&self.source)
            && self.reserves_target(current)
    }

    pub(crate) fn authorizes_resume(&self, current: &DeploymentRecord) -> bool {
        self.owns_installation(current)
            && self.source_epoch.checked_add(1) == Some(current.epoch)
            && current.holder.is_none()
            && current.placement_move.as_ref().is_some_and(|intent| {
                intent.request == self.operation && intent.target == self.target
            })
    }

    fn reserves_target(&self, current: &DeploymentRecord) -> bool {
        current
            .active_move(now_ms())
            .is_some_and(|intent| intent.request == self.operation && intent.target == self.target)
    }

    pub(crate) fn confirms_target(&self, current: &DeploymentRecord) -> bool {
        self.owns_installation(current)
            && self.source_epoch.checked_add(2) == Some(current.epoch)
            && current.holder.as_ref() == Some(&self.target)
    }
}

pub(crate) fn same_writer_owner(left: &WriterAssignment, right: &WriterAssignment) -> bool {
    left.authority == right.authority
        && left.control_connection_sha256 == right.control_connection_sha256
        && left.cell == right.cell
        && left.service_arn == right.service_arn
        && left.owner_configuration == right.owner_configuration
}

pub(crate) fn same_pool(source: &MemberRecord, target: &MemberRecord) -> bool {
    let (Some(source_writer), Some(target_writer)) =
        (&source.assigned_writer, &target.assigned_writer)
    else {
        return false;
    };
    let (left, right) = (&source_writer.assignment, &target_writer.assignment);
    same_writer_owner(left, right)
        && left.slot != right.slot
        && left.task_arn != right.task_arn
        && target.state == MemberState::Eligible
}

pub(crate) fn repair_confirmation_message(challenge: Uuid, pin: &WriterHandoffPin) -> Vec<u8> {
    let mut message = b"rtdb.multi/holding-repair-confirmation/v1\0".to_vec();
    serde_json::to_writer(&mut message, &(challenge, pin)).expect("the holding repair serializes");
    message
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HoldingHandoffRequest {
    pub operation: Uuid,
    pub original: HolderObservation,
    pub target: MemberId,
}

pub(crate) fn confirmation_message(
    holding: &HoldingMove,
    challenge: Uuid,
    released: &rtdb_db::ReleasedHolding,
) -> Vec<u8> {
    let mut message = b"rtdb.multi/holding-handoff-confirmation/v1\0".to_vec();
    serde_json::to_writer(&mut message, &(holding, challenge, released))
        .expect("the holding confirmation serializes");
    message
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct HoldingHandoff {
    pub holding: HoldingMove,
    pub release: rtdb_db::ReleasedHolding,
    pub successor: HolderObservation,
}

pub(crate) fn conflict() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.multi/holding-handoff-proof",
        "The original writer release or the exact successor holding could not be confirmed",
    )
}

pub(crate) fn pinned() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.multi/holding-handoff-pinned",
        "The exact successor still holds a provisioned retirement continuation",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certified_handoff_can_resume_the_exact_persisted_park_after_reservation_expiry() {
        let holding = HoldingMove {
            operation: Uuid::new_v4(),
            installation: Uuid::new_v4(),
            incarnation: 1,
            source: MemberId("source".into()),
            source_epoch: 7,
            target: MemberId("target".into()),
        };
        let mut current = DeploymentRecord::new("tenant", "owner", now_ms());
        current.id = holding.installation.to_string();
        current.slot_generation = holding.incarnation;
        current.epoch = holding.source_epoch + 1;
        current.placement_move = Some(rtdb_directory::PlacementMove {
            request: holding.operation,
            target: holding.target.clone(),
            expires_at_ms: 0,
        });
        assert!(current.active_move(now_ms()).is_none());
        assert!(holding.authorizes_resume(&current));
        current.placement_move.as_mut().unwrap().request = Uuid::new_v4();
        assert!(!holding.authorizes_resume(&current));
    }
}
