use std::sync::Arc;

use bytes::Bytes;
use prost::Message;
use rtdb_session::auth::VerifiedWorkloadGrant;
use rtdb_session::node_runtime::Database;
use rtdb_session::{WorkloadAction, WorkloadReply, WorkloadRequest};
use rtdb_types::transaction_api::workload::{
    Applied, Authority, Evidence, Family, Fence, Placement, Predecessor, PredecessorEvidence, Previous, Writer, denied as workload_denied,
};
use sha2::{Digest, Sha256};
use tonic::Status;

use super::{Call, Service, proto};
use rtdb_native_api::{action::decode_action_body, error, transact::{self, check_key}};

impl Service {
    pub(super) async fn require_workload_root_read(
        &self,
        call: &Call,
    ) -> Result<Arc<Database>, Status> {
        self.workload_root_cut(call)
            .await
            .map(|(database, _)| database)
    }

    pub(super) async fn workload_root_cut(
        &self,
        call: &Call,
    ) -> Result<(Arc<Database>, rtdb_session::WorkloadReadCut), Status> {
        let (database, grant) = self.managed_workload_attachment(call)?;
        let driver = database.serving_driver();
        let (authority, point, expires_at) = grant
            .assignment(&call.database, driver.database_id(), self.0.node.now())
            .map_err(error::anomaly)?;
        let cut = super::workload_root(driver)?.read_workload_cut(
            point, grant.receipt_namespace(), expires_at, authority, &call.cancellation,
        ).await.map_err(error::anomaly)?;
        self.check_attachment(call, &database)?;
        grant
            .assignment(&call.database, driver.database_id(), self.0.node.now())
            .map_err(error::anomaly)?;
        Ok((database, cut))
    }

    pub(super) async fn managed_workload_action(
        &self,
        call: &Call,
        body: Bytes,
    ) -> Result<Vec<u8>, Status> {
        let (database, grant) = self.managed_workload_attachment(call)?;
        let driver = database.serving_driver();
        let (authority, point, expires_at) = grant
            .assignment(&call.database, driver.database_id(), self.0.node.now())
            .map_err(error::anomaly)?;
        let digest = attempt_digest(&body);
        let proto::ManagedWorkloadRequest { key, operation } = decode_action_body(body)?;
        let (requested, transaction) = decode_authority(operation, &key, digest)?;
        let action = WorkloadAction::authorize(requested, authority).map_err(error::anomaly)?;
        let transaction = transaction.map(|request| {
            check_key(&key)?;
            if request.key != key {
                return Err(denied());
            }
            transact::request(request, call.memory())
        }).transpose()?;
        let request = action.request(
            point, grant.receipt_namespace(), expires_at, key, transaction, digest, call.request_reservation(),
        ).map_err(error::anomaly)?;
        let namespace = request.namespace();
        let reply = super::workload_root(driver)?.execute(request, &call.cancellation).await.map_err(error::anomaly)?;
        self.check_attachment(call, &database)?;
        grant
            .assignment(&call.database, driver.database_id(), self.0.node.now())
            .map_err(error::anomaly)?;
        Ok(response(reply, namespace)?.encode_to_vec())
    }

    pub(super) async fn managed_workload_status(
        &self,
        call: &Call,
        key: Vec<u8>,
    ) -> Result<Vec<u8>, Status> {
        let (database, grant) = self.managed_workload_attachment(call)?;
        let driver = database.serving_driver();
        let (authority, point, expires_at) = grant
            .assignment(&call.database, driver.database_id(), self.0.node.now())
            .map_err(error::anomaly)?;
        let request = WorkloadRequest::receipt_status(point, expires_at, authority, key).map_err(error::anomaly)?;
        let reply = super::workload_root(driver)?.execute(request, &call.cancellation).await.map_err(error::anomaly)?;
        self.check_attachment(call, &database)?;
        grant
            .assignment(&call.database, driver.database_id(), self.0.node.now())
            .map_err(error::anomaly)?;
        let WorkloadReply::Receipt(receipt) = reply else {
            return Err(denied());
        };
        Ok(transact::receipt(receipt).encode_to_vec())
    }

    fn managed_workload_attachment<'a>(
        &self,
        call: &'a Call,
    ) -> Result<(Arc<Database>, &'a VerifiedWorkloadGrant), Status> {
        let grant = call
            .session
            .caller
            .principal
            .workload_grant()
            .ok_or_else(denied)?;
        if !call.session.caller.verified_credential
            || self.follower_only()
            || call.session.fresh_replica
        {
            return Err(denied());
        }
        let database = self
            .0
            .node
            .catalog()
            .database(&call.database)
            .map_err(error::anomaly)?;
        self.check_attachment(call, &database)?;
        Ok((database, grant))
    }
}

fn decode_authority(
    operation: Option<proto::managed_workload_request::Operation>, key: &[u8], digest: [u8; 32],
) -> Result<(Authority, Option<proto::TransactRequest>), Status> {
    use proto::managed_workload_request::Operation as Wire;
    let (authority, transaction) = match required(operation)? {
        Wire::AdvancePlacement(value) => {
            use proto::workload_advance_placement::Previous as WirePrevious;
            let previous = match required(value.previous)? {
                WirePrevious::Empty(_) => Previous::Empty,
                WirePrevious::Vacant(value) => Previous::Vacant {
                    fence: fence(value)?,
                },
                WirePrevious::Closed(value) => Previous::Closed {
                    predecessor: predecessor(value)?,
                },
            };
            (
                Authority::AdvancePlacement {
                    installation_intent: fixed(value.installation_intent)?,
                    previous,
                    next: placement(required(value.next)?)?,
                },
                None,
            )
        }
        Wire::ClaimWriter(value) => (
            Authority::ClaimWriter {
                fence: fence(required(value.fence)?)?,
            },
            None,
        ),
        Wire::Write(value) => (
            Authority::Write {
                fence: fence(required(value.fence)?)?,
                writer: applied(required(value.writer)?)?,
            },
            Some(required(value.transaction)?),
        ),
        Wire::CustodyWrite(value) => (
            Authority::CustodyWrite {
                fence: fence(required(value.fence)?)?,
                writer: applied(required(value.writer)?)?,
                request_digest: digest,
            },
            Some(required(value.transaction)?),
        ),
        Wire::ProvisionBranch(_) => return Err(error::anomaly(rtdb_types::transaction_api::branches_retired())),
        Wire::CloseWriter(value) => {
            let fence = fence(required(value.fence)?)?;
            let writer = applied(required(value.writer)?)?;
            let closure = fixed(value.closure)?;
            let authority = if value.guarded.is_some() {
                Authority::CloseWriterGuarded {
                    fence,
                    writer,
                    closure,
                    request_digest: digest,
                }
            } else {
                Authority::CloseWriter {
                    fence,
                    writer,
                    closure,
                }
            };
            (authority, value.guarded)
        }
        Wire::CloseEmptyAssignment(value) => (
            Authority::CloseEmptyAssignment {
                fence: fence(required(value.fence)?)?,
                closure: fixed(value.closure)?,
                vacant_epoch: value.vacant_epoch,
            },
            None,
        ),
        Wire::ObservePlacement(value) => (
            Authority::ObservePlacement {
                fence: fence(required(value.fence)?)?,
            },
            None,
        ),
        Wire::PredecessorEvidence(value) => (
            Authority::PredecessorEvidence {
                predecessor: predecessor(value)?,
            },
            None,
        ),
        Wire::SettleAttempt(value) => (
            Authority::AttemptSettlement {
                original_namespace: fixed(value.original_namespace)?,
                family: family(value.family)?,
                key: key.to_vec(),
                request_digest: fixed(value.request_digest)?,
            },
            None,
        ),
    };
    Ok((authority, transaction))
}

fn required<T>(value: Option<T>) -> Result<T, Status> {
    value.ok_or_else(|| error::incorrect("Managed workload evidence is incomplete"))
}

fn fixed<const N: usize>(bytes: Vec<u8>) -> Result<[u8; N], Status> {
    bytes
        .try_into()
        .map_err(|_| error::incorrect("Invalid managed workload identifier length"))
}

fn placement(value: proto::WorkloadPlacement) -> Result<Placement, Status> {
    let assignment = value
        .assignment
        .map(|value| -> Result<Writer, Status> {
            Ok(Writer {
                assignment_id: fixed(value.assignment_id)?,
                db_writer: value.db_writer,
            })
        })
        .transpose()?;
    Ok(Placement {
        epoch: value.epoch,
        assignment,
    })
}

fn applied(value: proto::WorkloadApplied) -> Result<Applied, Status> {
    check_key(&value.key)?;
    Ok(Applied {
        namespace: fixed(value.namespace)?,
        key: value.key,
        basis: fixed(required(value.basis)?.value)?,
        system_time_micros: value.system_time_micros,
    })
}

fn fence(value: proto::WorkloadFence) -> Result<Fence, Status> {
    Ok(Fence {
        placement: placement(required(value.placement)?)?,
        applied: applied(required(value.applied)?)?,
    })
}

fn predecessor(value: proto::WorkloadPredecessor) -> Result<Predecessor, Status> {
    Ok(Predecessor {
        fence: fence(required(value.fence)?)?,
        writer: applied(required(value.writer)?)?,
        close: applied(required(value.close)?)?,
        closure: fixed(value.closure)?,
    })
}

fn family(value: i32) -> Result<Family, Status> {
    match proto::WorkloadFamily::try_from(value) {
        Ok(proto::WorkloadFamily::AdvancePlacement) => Ok(Family::AdvancePlacement),
        Ok(proto::WorkloadFamily::ClaimWriter) => Ok(Family::ClaimWriter),
        Ok(proto::WorkloadFamily::Write) => Ok(Family::Write),
        Ok(proto::WorkloadFamily::CloseWriter) => Ok(Family::CloseWriter),
        Ok(proto::WorkloadFamily::CustodyWrite) => Ok(Family::CustodyWrite),
        Ok(proto::WorkloadFamily::CloseEmptyAssignment) => Ok(Family::CloseEmptyAssignment),
        Ok(proto::WorkloadFamily::ProvisionBranch) => Err(error::anomaly(rtdb_types::transaction_api::branches_retired())),
        _ => Err(error::incorrect(
            "Invalid managed workload operation family",
        )),
    }
}

fn evidence(value: Evidence) -> proto::WorkloadEvidence {
    let Applied {
        namespace,
        key,
        basis,
        system_time_micros,
    } = value.applied;
    proto::WorkloadEvidence {
        applied: Some(proto::WorkloadApplied {
            namespace: namespace.to_vec(),
            key,
            basis: Some(proto::Basis {
                value: basis.to_vec(),
            }),
            system_time_micros,
        }),
        placement: Some(proto::WorkloadPlacement {
            epoch: value.placement.epoch,
            assignment: value
                .placement
                .assignment
                .map(|assignment| proto::WorkloadWriter {
                    assignment_id: assignment.assignment_id.to_vec(),
                    db_writer: assignment.db_writer,
                }),
        }),
        writer: value.writer,
        predecessor_retirement_basis: value.predecessor_retirement_basis.map(|basis| {
            proto::Basis {
                value: basis.to_bytes().to_vec(),
            }
        }),
    }
}

fn response(
    reply: WorkloadReply,
    namespace: [u8; 32],
) -> Result<proto::ManagedWorkloadResponse, Status> {
    use proto::managed_workload_response::Result as Wire;
    let (result, receipt_namespace) = match reply {
        WorkloadReply::ReadCut => return Err(denied()),
        WorkloadReply::Receipt(receipt) => (
            Wire::Receipt(transact::receipt(receipt)),
            namespace.to_vec(),
        ),
        WorkloadReply::Placement(placement) => (Wire::Placement(evidence(placement)), Vec::new()),
        WorkloadReply::Predecessor(predecessor) => {
            let PredecessorEvidence {
                fence,
                writer,
                close,
            } = *predecessor;
            (
                Wire::Predecessor(proto::WorkloadPredecessorEvidence {
                    fence: Some(evidence(fence)),
                    writer: Some(evidence(writer)),
                    close: Some(evidence(close)),
                }),
                Vec::new(),
            )
        }
    };
    Ok(proto::ManagedWorkloadResponse {
        result: Some(result),
        receipt_namespace,
    })
}

fn attempt_digest(body: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.v1/managed-workload-attempt\0");
    hash.update(body);
    hash.finalize().into()
}

fn denied() -> Status {
    error::anomaly(workload_denied())
}
