//! The durable empty-placement fence of an owned writer incarnation.

use ring::digest::{SHA256, digest};
use rtdb_directory::{Cas, Directory, MemberState, WriterAdmission, WriterAssignment, now_ms};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EmptyWriterRequest {
    pub assignment: WriterAssignment,
    pub operation: Uuid,
    pub reservation: Uuid,
    pub membership_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct EmptyWriterSeal {
    pub request: EmptyWriterRequest,
    pub decision_prefix: [u8; 32],
    pub data_prefix: [u8; 32],
    pub duties: [u8; 32],
}

/// The claim gate and this fence use the same member CAS. A writer from
/// which any claim was attempted requires ordinary certified handoff.
pub async fn seal_unused_writer(
    directory: &dyn Directory,
    request: EmptyWriterRequest,
) -> Result<EmptyWriterSeal> {
    request.assignment.validate()?;
    if request.operation.is_nil()
        || request.reservation.is_nil()
        || request.membership_revision == 0
    {
        return Err(refused());
    }
    let member = request.assignment.member();
    let seal = WriterAdmission::Sealed {
        operation: request.operation,
        reservation: request.reservation,
        membership_revision: request.membership_revision,
    };
    for _ in 0..8 {
        let mut current = directory.member(&member).await?.ok_or_else(refused)?;
        let writer = current
            .assigned_writer
            .as_mut()
            .filter(|writer| writer.assignment == request.assignment)
            .ok_or_else(refused)?;
        match writer.admission {
            existing if existing == seal => return Ok(empty(request)),
            WriterAdmission::Unused
                if current.state == MemberState::Eligible
                    && current.lease_expires_at_ms > now_ms() =>
            {
                writer.admission = seal;
                current.state = MemberState::Draining;
            }
            _ => return Err(refused()),
        }
        let version = current.version;
        if let Cas::Applied(_) = directory.replace_member(current, version).await? {
            return Ok(empty(request));
        }
    }
    Err(refused())
}

fn empty(request: EmptyWriterRequest) -> EmptyWriterSeal {
    let manifest = |empty: &[u8]| {
        digest(&SHA256, empty)
            .as_ref()
            .try_into()
            .expect("SHA-256 contains 32 bytes")
    };
    EmptyWriterSeal {
        request,
        decision_prefix: manifest(b"rtdb.writer-placement.decisions.v1\0[]"),
        data_prefix: manifest(b"rtdb.writer-placement.data.v1\0[]"),
        duties: manifest(b"rtdb.writer-placement.duties.v1\0[]"),
    }
}

fn refused() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.multi/no-empty-writer-fence",
        "The exact writer cannot certify an unused placement lifetime for this reservation",
    )
}

#[cfg(test)]
mod tests {

    use rtdb_directory::{MemberPool, MemberRole, MemoryDirectory};

    use super::*;
    use crate::lease::{LeaseOptions, MemberLease, Registration};

    fn request() -> EmptyWriterRequest {
        EmptyWriterRequest {
            assignment: WriterAssignment {
                authority: Uuid::new_v4(),
                control_connection_sha256: [1; 32],
                cell: Uuid::new_v4(),
                service_arn: "arn:aws:ecs:eu-north-1:123456789012:service/cell/rtdb-node".into(),
                owner_configuration: [2; 32],
                slot: Uuid::new_v4(),
                attempt: Uuid::new_v4(),
                task_arn:
                    "arn:aws:ecs:eu-north-1:123456789012:task/cell/00000000000000000000000000000001"
                        .into(),
                zone: "eu-north-1a".into(),
            },
            operation: Uuid::new_v4(),
            reservation: Uuid::new_v4(),
            membership_revision: 3,
        }
    }

    fn registration(assignment: &WriterAssignment) -> Registration {
        Registration {
            writer_assignment: Some(assignment.clone()),
            role: MemberRole::Node,
            address: "127.0.0.1:42".into(),
            control_address: Some("127.0.0.1:43".into()),
            availability_zone: assignment.zone.clone(),
            engine_version: "0".into(),
            pool: MemberPool::General,
            storage_namespaces: None,
        }
    }

    #[tokio::test]
    async fn empty_writer_seal_closes_original_launch_and_replays_exactly() {
        let directory = MemoryDirectory::new();
        let request = request();
        let lease = MemberLease::register(
            directory.clone(),
            registration(&request.assignment),
            LeaseOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(lease.id(), request.assignment.member());
        assert!(
            MemberLease::register(
                directory.clone(),
                registration(&request.assignment),
                LeaseOptions::default()
            )
            .await
            .is_err()
        );
        let first = seal_unused_writer(directory.as_ref(), request.clone())
            .await
            .unwrap();
        assert_ne!(first.decision_prefix, first.duties);
        assert!(lease.admit_writer_claim().await.is_err());
        assert_eq!(
            directory.member(&lease.id()).await.unwrap().unwrap().state,
            MemberState::Draining
        );
        lease.retire().await.unwrap();
        assert_eq!(
            first,
            seal_unused_writer(directory.as_ref(), request.clone())
                .await
                .unwrap()
        );
        let mut changed = request;
        changed.membership_revision += 1;
        assert!(
            seal_unused_writer(directory.as_ref(), changed)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn empty_writer_seal_and_first_claim_exclude_each_other() {
        let directory = MemoryDirectory::new();
        let request = request();
        let lease = MemberLease::register(
            directory.clone(),
            registration(&request.assignment),
            LeaseOptions::default(),
        )
        .await
        .unwrap();
        let (claim, seal) = tokio::join!(
            lease.admit_writer_claim(),
            seal_unused_writer(directory.as_ref(), request)
        );
        assert_ne!(claim.is_ok(), seal.is_ok());
        let mut current = directory.member(&lease.id()).await.unwrap().unwrap();
        current.assigned_writer.as_mut().unwrap().admission = WriterAdmission::Unused;
        let version = current.version;
        assert!(directory.replace_member(current, version).await.is_err());
    }

    #[tokio::test]
    async fn empty_writer_seal_refuses_a_mismatched_task_and_any_prior_claim() {
        let directory = MemoryDirectory::new();
        let request = request();
        let lease = MemberLease::register(
            directory.clone(),
            registration(&request.assignment),
            LeaseOptions::default(),
        )
        .await
        .unwrap();
        let mut changed = request.clone();
        changed
            .assignment
            .task_arn
            .replace_range(changed.assignment.task_arn.len() - 1.., "2");
        assert!(
            seal_unused_writer(directory.as_ref(), changed)
                .await
                .is_err()
        );
        lease.admit_writer_claim().await.unwrap();
        assert!(
            seal_unused_writer(directory.as_ref(), request)
                .await
                .is_err()
        );
    }
}
