//! The exact owned writer's admission fence and stable Directory census.

use std::time::Duration;

use rtdb_directory::{
    Directory, MemberId, MemberRecord, MemberState, WriterAdmission, WriterAssignment, now_ms,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    admin::HolderObservation,
    control::{self, ControlKey, Request, Response},
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnedWriterClose {
    pub assignment: WriterAssignment,
    pub operation: Uuid,
    pub reservation: Uuid,
    pub membership_revision: u64,
    pub successor: MemberId,
}

impl OwnedWriterClose {
    pub(crate) fn matches(&self, member: &MemberRecord, now: i64) -> bool {
        !self.operation.is_nil()
            && !self.reservation.is_nil()
            && self.membership_revision != 0
            && member.id == self.assignment.member()
            && member.state == MemberState::Draining
            && member.is_live(now)
            && member.assigned_writer.as_ref().is_some_and(|writer| {
                writer.assignment == self.assignment
                    && writer.admission
                        == (WriterAdmission::Closing {
                            operation: self.operation,
                            reservation: self.reservation,
                            membership_revision: self.membership_revision,
                        })
            })
    }

    pub(crate) async fn closing_member(&self, directory: &dyn Directory) -> Result<MemberRecord> {
        self.assignment.validate()?;
        directory
            .member(&self.assignment.member())
            .await?
            .filter(|member| self.matches(member, now_ms()))
            .ok_or_else(refused)
    }

    pub(crate) async fn require_successor(
        &self,
        directory: &dyn Directory,
        source: &MemberRecord,
    ) -> Result<()> {
        let target = directory
            .member(&self.successor)
            .await?
            .filter(|target| {
                target.is_live(now_ms())
                    && crate::holder_handoff_evidence::same_pool(source, target)
            })
            .ok_or_else(refused)?;
        if target.engine_version != source.engine_version {
            return Err(refused());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuiescedWriter {
    pub request: OwnedWriterClose,
    pub holdings: Vec<HolderObservation>,
}

impl QuiescedWriter {
    pub(crate) fn confirmation_message(&self, challenge: Uuid) -> Vec<u8> {
        let mut bytes = b"rtdb.multi/owned-writer-census/v1\0".to_vec();
        serde_json::to_writer(&mut bytes, &(challenge, self))
            .expect("the owned writer census serializes");
        bytes
    }
}

/// Quiesce the actual recipient after the owning authority has ordered its
/// exact Closing marker. The returned census must be retained before moving.
pub async fn quiesce_owned_writer(
    directory: &dyn Directory,
    request: &OwnedWriterClose,
    control_key: &ControlKey,
) -> Result<QuiescedWriter> {
    let secret = control_key.0.as_ref().ok_or_else(refused)?;
    let member = request.closing_member(directory).await?;
    request.require_successor(directory, &member).await?;
    let address = member.control_address.ok_or_else(refused)?;
    let challenge = Uuid::new_v4();
    let reply = control::call(
        &address,
        &Request::QuiesceOwnedWriter {
            request: request.clone(),
            challenge,
        },
        Duration::from_secs(30),
        control_key,
    )
    .await?;
    let Response::OwnedWriterQuiesced { census, proof } = reply else {
        return Err(refused());
    };
    if &census.request != request
        || !secret.verify_route(&census.confirmation_message(challenge), &proof)
    {
        return Err(refused());
    }
    request.closing_member(directory).await?;
    Ok(census)
}

pub(crate) fn refused() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.multi/owned-writer-close",
        "The exact closing writer operation or its quiesced census could not be confirmed",
    )
}
