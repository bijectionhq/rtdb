use bytes::Bytes;
use prost::Message;
use rtdb_auth::{Principal, WorkloadOperation};
use rtdb_types::{Anomaly, Timestamp, rtdb_v1::Basis};
use tonic::Status;
use uuid::Uuid;

use crate::{
    rtdb::{admin::v1 as proto, v1 as data},
    service::{Call, Service},
    v1::error,
};

pub(crate) const EXPORT: &str = "rtdb.admin.v1.ExportCheckpoint";
pub(crate) const RESTORE: &str = "rtdb.admin.v1.RestoreDeployment";
pub(crate) const FORK: &str = "rtdb.admin.v1.ForkDeployment";
pub(crate) use crate::v1::MANAGED_CREATE as CREATE;
pub(crate) const DELETE: &str = "rtdb.admin.v1.DeleteDeployment";
pub(crate) const RECLAIM_KEYS: &str = "rtdb.admin.v1.ReclaimKeys";
pub(crate) const ACTIONS: [&str; 6] = [CREATE, DELETE, FORK, EXPORT, RESTORE, RECLAIM_KEYS];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeploymentAdminAction<'a> {
    Create {
        deployment: &'a str,
    },
    Delete {
        deployment: &'a str,
    },
    Export {
        deployment: &'a str,
    },
    Restore {
        source: &'a str,
        destination: &'a str,
    },
    Fork {
        source: &'a str,
        destination: &'a str,
    },
    ReclaimKeys {
        deployment: &'a str,
    },
}

/// Deployment authorization supplied by the host that binds the Flight listener.
pub trait DeploymentAdminAuthority: std::fmt::Debug + Send + Sync {
    fn authorize(
        &self,
        principal: &Principal,
        action: DeploymentAdminAction<'_>,
    ) -> rtdb_types::Result<()>;
}

impl Service {
    pub(crate) fn supports_admin_action(&self, call: &Call, name: &str) -> bool {
        if !self.has_admin_route(call) {
            return false;
        }
        let catalog = self.0.node.catalog();
        match name {
            CREATE | DELETE => catalog.is_managed(),
            EXPORT | RESTORE | FORK if catalog.is_managed() => false,
            RESTORE | FORK if catalog.is_durable_default() => {
                self.0.config.default_checkpoint_restore_directory.is_some()
            }
            _ => true,
        }
    }

    pub(crate) fn has_admin_route(&self, call: &Call) -> bool {
        let principal = &call.session.caller.principal;
        self.0.config.deployment_admin.is_some()
            && call.session.caller.verified_credential
            && principal.user_id().is_some()
            && principal.label_scope().is_none()
            && principal.workload_grant().is_none()
            && !call.session.fresh_replica
    }

    pub(crate) async fn admin_action(
        &self,
        call: &Call,
        name: &str,
        body: Bytes,
    ) -> Result<Vec<u8>, Status> {
        let principal = &call.session.caller.principal;
        let catalog = self.0.node.catalog();
        if let Some(grant) = principal.workload_grant() {
            if name != CREATE
                || !catalog.is_managed()
                || !call.session.caller.verified_credential
                || call.session.fresh_replica
            {
                return Err(Status::permission_denied("The session cannot create a managed deployment"));
            }
            let request: proto::CreateDeploymentRequest = decode(body)?;
            let incarnation = request.incarnation.as_deref().ok_or_else(|| {
                error::incorrect("An explicit deployment incarnation is required for this grant")
            }).and_then(deployment_incarnation)?;
            grant.admit(
                WorkloadOperation::CreateDeployment,
                &request.deployment,
                *incarnation.as_bytes(),
                self.0.node.now(),
            ).map_err(error::anomaly)?;
            return self.create_deployment(request.deployment, Some(incarnation)).await;
        }
        let authority = self
            .0
            .config
            .deployment_admin
            .as_ref()
            .ok_or_else(|| error::unsupported("admin"))?;
        if !self.has_admin_route(call) {
            return Err(Status::permission_denied(
                "The session cannot administer deployments",
            ));
        }
        if matches!(name, RESTORE | FORK) && catalog.is_managed() {
            return Err(error::anomaly(Anomaly::unsupported(
                "rtdb.admin/managed-restore", "A managed deployment is restored or forked through its lifecycle's RestoreAt and Fork requests",
            )));
        }
        match name {
            CREATE => {
                let request: proto::CreateDeploymentRequest = decode(body)?;
                authority
                    .authorize(
                        principal,
                        DeploymentAdminAction::Create {
                            deployment: &request.deployment,
                        },
                    )
                    .map_err(error::anomaly)?;
                let expected = request.incarnation.as_deref().map(deployment_incarnation).transpose()?;
                self.create_deployment(request.deployment, expected).await
            }
            DELETE => {
                let request: proto::DeleteDeploymentRequest = decode(body)?;
                authority
                    .authorize(
                        principal,
                        DeploymentAdminAction::Delete {
                            deployment: &request.deployment,
                        },
                    )
                    .map_err(error::anomaly)?;
                let (proof, unreadable_by) = self
                    .0
                    .node
                    .erase_managed_deployment(&request.deployment)
                    .await
                    .map_err(error::anomaly)?;
                Ok(proto::ErasureProof {
                    deployment: request.deployment,
                    proof,
                    unreadable_by_micros: unreadable_by.0,
                }
                .encode_to_vec())
            }
            EXPORT => {
                let request: proto::ExportCheckpointRequest = decode(body)?;
                authority
                    .authorize(
                        principal,
                        DeploymentAdminAction::Export {
                            deployment: &request.deployment,
                        },
                    )
                    .map_err(error::anomaly)?;
                let basis = basis(request.basis)?;
                let pin = pin(&request.pin)?;
                let retain_until = request.retain_until_micros.map(Timestamp);
                let checkpoint = if catalog.is_durable_default() {
                    self.0
                        .node
                        .export_default_checkpoint(
                            &request.deployment,
                            pin,
                            basis,
                            retain_until,
                            &call.cancellation,
                        )
                        .await
                } else {
                    catalog
                        .export_deployment_checkpoint(
                            &request.deployment,
                            pin,
                            basis,
                            retain_until,
                            &call.cancellation,
                        )
                        .await
                }
                .map_err(error::anomaly)?;
                Ok(proto::CheckpointExport {
                    checkpoint,
                    basis: Some(basis_wire(basis)),
                }
                .encode_to_vec())
            }
            RESTORE => {
                let request: proto::RestoreDeploymentRequest = decode(body)?;
                authority
                    .authorize(
                        principal,
                        DeploymentAdminAction::Restore {
                            source: &request.from,
                            destination: &request.deployment,
                        },
                    )
                    .map_err(error::anomaly)?;
                let basis = if catalog.is_durable_default() {
                    let parent = self.default_restore_directory()?;
                    self.0
                        .node
                        .restore_default_checkpoint(
                            &request.from,
                            &request.deployment,
                            &request.checkpoint,
                            parent,
                            &call.cancellation,
                        )
                        .await
                } else {
                    catalog
                        .restore_deployment_checkpoint(
                            &request.from,
                            &request.deployment,
                            request.checkpoint,
                            &call.cancellation,
                        )
                        .await
                }
                .map_err(error::anomaly)?;
                Ok(proto::Deployment {
                    deployment: request.deployment,
                    basis: Some(basis_wire(basis)),
                    incarnation: basis.incarnation().to_vec(),
                }
                .encode_to_vec())
            }
            FORK => {
                let request: proto::ForkDeploymentRequest = decode(body)?;
                authority
                    .authorize(
                        principal,
                        DeploymentAdminAction::Fork {
                            source: &request.from,
                            destination: &request.deployment,
                        },
                    )
                    .map_err(error::anomaly)?;
                let pin = pin(&request.pin)?;
                let basis = basis(request.basis)?;
                let retain_until = request.retain_until_micros.map(Timestamp);
                let basis = if catalog.is_durable_default() {
                    let parent = self.default_restore_directory()?;
                    if request.from == request.deployment || request.deployment == "xtdb" {
                        return Err(error::incorrect(
                            "Fork needs a distinct Default destination",
                        ));
                    }
                    let checkpoint = self
                        .0
                        .node
                        .export_default_checkpoint(
                            &request.from,
                            pin,
                            basis,
                            retain_until,
                            &call.cancellation,
                        )
                        .await
                        .map_err(error::anomaly)?;
                    self.0
                        .node
                        .restore_default_checkpoint(
                            &request.from,
                            &request.deployment,
                            &checkpoint,
                            parent,
                            &call.cancellation,
                        )
                        .await
                } else {
                    catalog
                        .fork_deployment_checkpoint(
                            &request.from,
                            &request.deployment,
                            pin,
                            basis,
                            retain_until,
                            &call.cancellation,
                        )
                        .await
                }
                .map_err(error::anomaly)?;
                Ok(proto::Deployment {
                    deployment: request.deployment,
                    basis: Some(basis_wire(basis)),
                    incarnation: basis.incarnation().to_vec(),
                }
                .encode_to_vec())
            }
            RECLAIM_KEYS => {
                let request: proto::ReclaimKeysRequest = decode(body)?;
                authority
                    .authorize(
                        principal,
                        DeploymentAdminAction::ReclaimKeys {
                            deployment: &request.deployment,
                        },
                    )
                    .map_err(error::anomaly)?;
                let database = catalog.database(&request.deployment).map_err(error::anomaly)?;
                let reclaimed = database.reclaim_keys(&call.cancellation).await.map_err(error::anomaly)?;
                Ok(reclaimed_keys(request.deployment, reclaimed).encode_to_vec())
            }
            _ => Err(error::unsupported("admin")),
        }
    }

    async fn create_deployment(&self, deployment: String, expected: Option<Uuid>) -> Result<Vec<u8>, Status> {
        let incarnation = self.0.node.create_managed_deployment(deployment.clone(), expected)
            .await.map_err(error::anomaly)?;
        Ok(proto::Deployment {
            deployment,
            basis: None,
            incarnation: incarnation.as_bytes().to_vec(),
        }.encode_to_vec())
    }

    fn default_restore_directory(&self) -> Result<&std::path::Path, Status> {
        self.0
            .config
            .default_checkpoint_restore_directory
            .as_deref()
            .ok_or_else(|| error::unsupported("default-checkpoint-restore"))
    }
}

fn reclaimed_keys(deployment: String, reclaimed: rtdb_node::ReclaimedKeys) -> proto::ReclaimedKeys {
    proto::ReclaimedKeys {
        deployment,
        custody_groups: reclaimed.custody_groups.into_iter().map(Vec::from).collect(),
        retired_generation: reclaimed.retired_generation,
        forced_unreadable: reclaimed.forced_unreadable.into_iter().map(|inc| inc.as_bytes().to_vec()).collect(),
    }
}

fn decode<M: Message + Default>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|_| error::incorrect("Invalid deployment administration request"))
}

fn basis(basis: Option<data::Basis>) -> Result<Basis, Status> {
    let basis = basis.ok_or_else(|| error::incorrect("An exact source basis is required"))?;
    Basis::from_bytes(&basis.value).map_err(error::anomaly)
}

fn basis_wire(basis: Basis) -> data::Basis {
    data::Basis {
        value: basis.to_bytes().to_vec(),
    }
}

fn pin(bytes: &[u8]) -> Result<Uuid, Status> {
    Uuid::from_slice(bytes)
        .ok()
        .filter(|pin| !pin.is_nil())
        .ok_or_else(|| error::incorrect("A nonzero checkpoint pin ID is required"))
}

fn deployment_incarnation(bytes: &[u8]) -> Result<Uuid, Status> {
    Uuid::from_slice(bytes)
        .ok()
        .filter(|incarnation| !incarnation.is_nil())
        .ok_or_else(|| error::incorrect("A nonzero deployment incarnation UUID is required"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reclaim_keys_reply_lists_each_forced_unreadable_incarnation_as_16_bytes() {
        let (child, parent) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let reclaimed = rtdb_node::ReclaimedKeys {
            custody_groups: vec![[7; 16]],
            retired_generation: Some(3),
            forced_unreadable: vec![child, parent],
        };
        let reply = proto::ReclaimedKeys::decode(reclaimed_keys("xtdb".into(), reclaimed).encode_to_vec().as_slice()).unwrap();
        assert_eq!(reply, proto::ReclaimedKeys {
            deployment: "xtdb".into(),
            custody_groups: vec![vec![7; 16]],
            retired_generation: Some(3),
            forced_unreadable: vec![child.as_bytes().to_vec(), parent.as_bytes().to_vec()],
        });
    }
}
