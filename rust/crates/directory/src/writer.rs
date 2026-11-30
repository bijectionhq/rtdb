use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{DeploymentRecord, MemberId, MemberRecord, MemberRole, MemberState, now_ms};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterAssignment {
    pub authority: Uuid,
    pub control_connection_sha256: [u8; 32],
    pub cell: Uuid,
    pub service_arn: String,
    pub owner_configuration: [u8; 32],
    pub slot: Uuid,
    pub attempt: Uuid,
    pub task_arn: String,
    pub zone: String,
}

/// Keeps the replayed successor in place until the signed retirement releases custody.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterHandoffPin {
    pub operation: Uuid,
    pub source: MemberId,
    pub source_epoch: u64,
    pub target: MemberId,
    pub target_epoch: u64,
    pub hold: [u8; 16],
}

impl WriterHandoffPin {
    pub(crate) fn valid(&self) -> bool {
        !self.operation.is_nil()
            && self.source != self.target
            && self.source_epoch != 0
            && self.source_epoch.checked_add(2).is_some_and(|first| self.target_epoch >= first)
            && self.hold != [0; 16]
    }

    pub(crate) fn holds(&self, deployment: &DeploymentRecord) -> bool {
        deployment.holder.as_ref() == Some(&self.target) && deployment.epoch == self.target_epoch
    }

    pub(crate) fn advances(&self, previous: &Self) -> bool {
        self.valid() && self.operation == previous.operation && self.source == previous.source
            && self.source_epoch == previous.source_epoch && self.hold == previous.hold
            && self.target != previous.target && self.target_epoch > previous.target_epoch
    }
}

impl WriterAssignment {
    pub fn validate(&self) -> Result<()> {
        let service_fields: Vec<_> = self.service_arn.splitn(6, ':').collect();
        let ["arn", partition, "ecs", region, account, service] = service_fields.as_slice() else {
            return Err(invalid());
        };
        let resource: Vec<_> = service.split('/').collect();
        let ["service", cluster, "rtdb-node"] = resource.as_slice() else {
            return Err(invalid());
        };
        let task_prefix = format!("arn:{partition}:ecs:{region}:{account}:task/{cluster}/");
        let valid_task = self.task_arn.strip_prefix(&task_prefix).is_some_and(|id| {
            id.len() == 32
                && id
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        });
        if partition.is_empty()
            || region.is_empty()
            || account.is_empty()
            || cluster.is_empty()
            || !valid_task
            || self.authority.is_nil()
            || self.cell.is_nil()
            || self.slot.is_nil()
            || self.attempt.is_nil()
            || self.owner_configuration == [0; 32]
            || self.control_connection_sha256 == [0; 32]
            || self.zone.is_empty()
            || self.zone.trim() != self.zone
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn member(&self) -> MemberId {
        MemberId(self.attempt.to_string())
    }

    pub(crate) fn require_claim(&self, deployment: &DeploymentRecord, member: Option<&MemberRecord>) -> Result<()> {
        if member.is_some_and(|member| {
            deployment.holder.as_ref() == Some(&member.id)
                && member.may_receive_placements(now_ms())
                && member.assigned_writer.as_ref().is_some_and(|writer| {
                    writer.assignment == *self && writer.admission == WriterAdmission::Used
                })
        }) {
            return Ok(());
        }
        Err(claim_closed())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssignedWriter {
    pub assignment: WriterAssignment,
    pub admission: WriterAdmission,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum WriterAdmission {
    Unused,
    Used,
    Closing {
        operation: Uuid,
        reservation: Uuid,
        membership_revision: u64,
    },
    Sealed {
        operation: Uuid,
        reservation: Uuid,
        membership_revision: u64,
    },
}

impl WriterAdmission {
    pub(crate) fn previous(self) -> Option<Self> {
        match self {
            Self::Unused => None,
            Self::Used | Self::Sealed { .. } => Some(Self::Unused),
            Self::Closing { .. } => Some(Self::Used),
        }
    }

    #[cfg(feature = "dynamodb")]
    pub(crate) fn projected(&self) -> String {
        match self {
            Self::Unused => "unused".to_owned(),
            Self::Used => "used".to_owned(),
            Self::Closing { operation, reservation, membership_revision } => {
                format!("closing:{operation}:{reservation}:{membership_revision}")
            }
            Self::Sealed {
                operation,
                reservation,
                membership_revision,
            } => format!("sealed:{operation}:{reservation}:{membership_revision}"),
        }
    }
}

impl MemberRecord {
    pub(crate) fn validate_writer_record(&self) -> Result<()> {
        let Some(writer) = &self.assigned_writer else {
            return Ok(());
        };
        writer.assignment.validate()?;
        if self.role != MemberRole::Node
            || self.id != writer.assignment.member()
            || self.availability_zone != writer.assignment.zone
            || self.control_address.is_none()
        {
            return Err(invalid());
        }
        if let WriterAdmission::Sealed {
            operation,
            reservation,
            membership_revision,
        } | WriterAdmission::Closing {
            operation,
            reservation,
            membership_revision,
        } = writer.admission
            && (operation.is_nil()
                || reservation.is_nil()
                || membership_revision == 0
                || matches!(self.state, MemberState::Joining | MemberState::Eligible))
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn validate_writer_registration(&self) -> Result<()> {
        self.validate_writer_record()?;
        if self
            .assigned_writer
            .as_ref()
            .is_some_and(|writer| writer.admission != WriterAdmission::Unused)
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn validate_writer_replacement(&self, current: &Self) -> Result<()> {
        self.validate_writer_record()?;
        match (&current.assigned_writer, &self.assigned_writer) {
            (None, None) => Ok(()),
            (Some(current_writer), Some(writer))
                if current_writer.assignment == writer.assignment
                    && (current_writer.admission == writer.admission
                        || writer.admission.previous() == Some(current_writer.admission)) =>
            {
                Ok(())
            }
            _ => Err(invalid()),
        }
    }
}

pub(crate) fn claim_closed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.directory/writer-claim-closed",
        "The exact writer incarnation is no longer admitting placements")
}

pub(crate) fn invalid() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.directory/writer-assignment",
        "The exact writer assignment or its admission state differs",
    )
}
