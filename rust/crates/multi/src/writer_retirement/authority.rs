use std::{path::Path, sync::Arc, time::Duration};

use futures::{StreamExt, stream};
use rtdb_directory::{Directory, MemberId, MemberRecord, MemberState, WriterAdmission, now_ms};
use rtdb_server::{config::JournalFile, multi::activation::WriterRetirementStream};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::Deserialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    control::{self, ControlKey},
    gateway,
};

use super::{
    EmptyWriterRequest, WriterLookup, WriterOwnerBinding,
    journal::{Commission, Record, RetirementJournal, refused},
    protocol::{Decision, Fence, Handoff, Node, Receipt, Selection, Survivor, valid_binding},
    resolve_writer_assignment, seal_unused_writer, socket,
};

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Establishes the owner once in the activation profile's signed role stream.
pub async fn commission(
    owner: WriterOwnerBinding,
    profile: &Path,
    application: &JournalFile,
) -> Result<()> {
    let (records, commission) = open_records(owner, profile, application, true).await?;
    records.write(Record::Commissioned { commission }).await
}

pub async fn serve(
    owner: WriterOwnerBinding,
    profile: &Path,
    application: &JournalFile,
    directory: Arc<dyn Directory>,
    control: ControlKey,
    path: &Path,
    cancellation: CancellationToken,
) -> Result<()> {
    if control.0.is_none() {
        return Err(config_error());
    }
    let (records, commission) = open_records(owner, profile, application, false).await?;
    let authority = Authority {
        owner: commission.owner,
        records,
        directory,
        control,
    };
    authority
        .records
        .read(|state| {
            state
                .is_commissioned()
                .then_some(())
                .ok_or_else(config_error)
        })
        .await?;
    socket::serve(path, Arc::new(authority), cancellation).await
}

async fn open_records(
    owner: WriterOwnerBinding,
    profile: &Path,
    application: &JournalFile,
    initialize: bool,
) -> Result<(RetirementJournal, Commission)> {
    if !valid_binding(&owner) {
        return Err(config_error());
    }
    let stream = WriterRetirementStream::connect(
        profile,
        application,
        owner.authority,
        owner.control_connection_sha256,
        owner.cell,
        initialize,
    )
    .await?;
    let commission = Commission {
        owner,
        application_journal: application.anchor.journal().0,
        application_root: Uuid::from_u128(application.root.0),
    };
    Ok((
        RetirementJournal::new(stream, commission.clone()),
        commission,
    ))
}

fn config_error() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.multi/writer-retirement-config",
        "Writer retirement requires a commissioned cell owner, its activation profile and authenticated cell control",
    )
}

pub(super) struct Authority {
    owner: WriterOwnerBinding,
    records: RetirementJournal,
    directory: Arc<dyn Directory>,
    control: ControlKey,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    authority: Uuid,
    operation: Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Certify {
    selection: Selection,
    fence: Fence,
}

impl Authority {
    pub async fn dispatch(&self, method: &str, body: &[u8]) -> Result<Value> {
        fn decode<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T> {
            serde_json::from_slice(body).map_err(|_| {
                Anomaly::incorrect(
                    "rtdb.multi/writer-retirement-request",
                    "Invalid writer owner request",
                )
            })
        }
        let response = match method {
            "verify-owner" => {
                let owner: WriterOwnerBinding = decode(body)?;
                if owner != self.owner {
                    return Err(refused());
                }
                self.records
                    .read(|state| {
                        state
                            .is_commissioned()
                            .then_some(())
                            .ok_or_else(config_error)
                    })
                    .await?;
                serde_json::to_value(owner)
            }
            "resolve-task" => {
                let lookup: WriterLookup = decode(body)?;
                if lookup.binding != self.owner {
                    return Err(refused());
                }
                let member = resolve_writer_assignment(self.directory.as_ref(), &lookup).await?;
                serde_json::to_value(Node::from(
                    &member.assigned_writer.ok_or_else(refused)?.assignment,
                ))
            }
            "load-decision" => {
                let request: Operation = decode(body)?;
                if request.authority != self.owner.authority || request.operation.is_nil() {
                    return Err(refused());
                }
                serde_json::to_value(
                    self.records
                        .read(|state| Ok(state.decision(request.operation)))
                        .await?,
                )
            }
            "fence-victim" => serde_json::to_value(self.fence(decode(body)?).await?),
            "certify-successor" => {
                let request: Certify = decode(body)?;
                serde_json::to_value(self.certify(&request.selection, &request.fence).await?)
            }
            "record-decision" => {
                let decision: Decision = decode(body)?;
                self.record(&decision).await?;
                serde_json::to_value(decision)
            }
            "authorize-retirement" => {
                let decision: Decision = decode(body)?;
                self.authorize(&decision).await?;
                serde_json::to_value(decision)
            }
            "complete-retirement" => {
                let receipt: Receipt = decode(body)?;
                self.records
                    .write(Record::Completed {
                        receipt: receipt.clone(),
                    })
                    .await?;
                serde_json::to_value(receipt)
            }
            _ => {
                return Err(Anomaly::new(
                    AnomalyCategory::NotFound,
                    "rtdb.multi/writer-retirement-method",
                    "Unknown writer owner method",
                ));
            }
        };
        response.map_err(|_| {
            Anomaly::fault(
                "rtdb.multi/writer-retirement-response",
                "Cannot encode the writer owner response",
            )
        })
    }

    async fn fence(&self, selection: Selection) -> Result<Fence> {
        if !selection.valid(&self.owner) {
            return Err(refused());
        }
        if let Some(decision) = self
            .records
            .read(|state| Ok(state.decision(selection.request.operation)))
            .await?
        {
            if decision.selection != selection {
                return Err(refused());
            }
            return Ok(decision.handoff.fence);
        }
        let victim = self.exact_member(&selection.request.victim).await?;
        let assigned = victim.assigned_writer.as_ref().ok_or_else(refused)?;
        let expected = seal(&selection);
        match assigned.admission {
            WriterAdmission::Unused if victim.may_receive_placements(now_ms()) => {
                // Refuse an unavailable continuation before closing the original launch.
                self.check_capacity(&selection, self.survivors(&victim).await?)
                    .await?;
            }
            existing if existing == expected => (),
            _ => {
                return Err(Anomaly::new(
                    AnomalyCategory::Conflict,
                    "rtdb.multi/writer-retirement-used",
                    "The writer requires certified per-holding handoff before retirement",
                ));
            }
        }
        self.records
            .write(Record::Reserved {
                selection: selection.clone(),
            })
            .await?;
        let empty = seal_unused_writer(
            self.directory.as_ref(),
            EmptyWriterRequest {
                assignment: assigned.assignment.clone(),
                operation: selection.request.operation,
                reservation: selection.id,
                membership_revision: selection.membership_revision,
            },
        )
        .await?;
        let fence = Fence::from(empty);
        self.records
            .write(Record::Fenced {
                fence: fence.clone(),
            })
            .await?;
        Ok(fence)
    }

    async fn certify(&self, selection: &Selection, fence: &Fence) -> Result<Handoff> {
        self.records
            .read(|state| {
                (state.pending(selection)?.fence.as_ref() == Some(fence))
                    .then_some(())
                    .ok_or_else(refused)
            })
            .await?;
        let victim = self.sealed_victim(selection).await?;
        let survivors = self
            .check_capacity(selection, self.survivors(&victim).await?)
            .await?;
        let handoff = Handoff {
            fence: fence.clone(),
            installed_by: selection.request.successor.clone(),
            membership_revision: selection.membership_revision,
            survivors,
        };
        handoff
            .binds(selection)
            .then_some(handoff)
            .ok_or_else(refused)
    }

    async fn record(&self, decision: &Decision) -> Result<()> {
        if let Some(previous) = self
            .records
            .read(|state| Ok(state.decision(decision.selection.request.operation)))
            .await?
        {
            return (previous == *decision).then_some(()).ok_or_else(refused);
        }
        let selection = &decision.selection;
        self.records
            .read(|state| {
                (state.pending(selection)?.fence.as_ref() == Some(&decision.handoff.fence))
                    .then_some(())
                    .ok_or_else(refused)
            })
            .await?;
        self.recheck(decision).await?;
        self.records
            .write(Record::Decided {
                decision: decision.clone(),
            })
            .await
    }

    async fn authorize(&self, decision: &Decision) -> Result<()> {
        let selection = &decision.selection;
        self.records
            .read(|state| {
                (state.pending(selection)?.decision.as_ref() == Some(decision))
                    .then_some(())
                    .ok_or_else(refused)
            })
            .await?;
        self.recheck(decision).await?;
        self.records
            .write(Record::Delivering {
                operation: selection.request.operation,
            })
            .await?;
        // The signed delivery excludes a second retirement through the exact
        // provider receipt. Independent failures remain inside the zone budget.
        self.recheck(decision).await
    }

    async fn recheck(&self, decision: &Decision) -> Result<()> {
        let selection = &decision.selection;
        if !decision.handoff.binds(selection) {
            return Err(refused());
        }
        let victim = self.sealed_victim(selection).await?;
        let candidates = self.survivors(&victim).await?;
        let mut continuations = Vec::with_capacity(decision.handoff.survivors.len());
        for survivor in &decision.handoff.survivors {
            let member = candidates
                .iter()
                .find(|(_, candidate)| candidate == survivor)
                .ok_or_else(refused)?;
            continuations.push(member.clone());
        }
        if self.check_capacity(selection, continuations).await?.len()
            != decision.handoff.survivors.len()
        {
            return Err(refused());
        }
        Ok(())
    }

    async fn exact_member(&self, node: &Node) -> Result<MemberRecord> {
        let member = self
            .directory
            .member(&MemberId(node.incarnation.to_string()))
            .await?
            .ok_or_else(refused)?;
        let assignment = &member
            .assigned_writer
            .as_ref()
            .ok_or_else(refused)?
            .assignment;
        assignment.validate()?;
        if !self.owner.matches(assignment)
            || node != &Node::from(assignment)
            || member.id != assignment.member()
            || member.availability_zone != assignment.zone
            || member.storage_namespaces.is_none()
        {
            return Err(refused());
        }
        Ok(member)
    }

    async fn sealed_victim(&self, selection: &Selection) -> Result<MemberRecord> {
        let victim = self.exact_member(&selection.request.victim).await?;
        if victim
            .assigned_writer
            .as_ref()
            .ok_or_else(refused)?
            .admission
            != seal(selection)
            || matches!(victim.state, MemberState::Joining | MemberState::Eligible)
            || self
                .directory
                .deployments()
                .await?
                .iter()
                .any(|deployment| {
                    deployment.holder.as_ref() == Some(&victim.id)
                        || deployment
                            .placement_move
                            .as_ref()
                            .is_some_and(|movement| movement.target == victim.id)
                })
        {
            return Err(refused());
        }
        Ok(victim)
    }

    async fn survivors(&self, victim: &MemberRecord) -> Result<Vec<(MemberRecord, Survivor)>> {
        let eligible_at = now_ms();
        let victim_assignment = &victim
            .assigned_writer
            .as_ref()
            .ok_or_else(refused)?
            .assignment;
        Ok(self
            .directory
            .members()
            .await?
            .into_iter()
            .filter_map(|member| {
                let assigned = member.assigned_writer.as_ref()?;
                let assignment = &assigned.assignment;
                if !self.owner.matches(assignment)
                    || !member.may_receive_placements(eligible_at)
                    || matches!(assigned.admission, WriterAdmission::Sealed { .. })
                    || assignment.slot == victim_assignment.slot
                    || member.storage_namespaces != victim.storage_namespaces
                    || member.pool != victim.pool
                    || member.engine_version != victim.engine_version
                    || member.availability_zone != assignment.zone
                    || assignment.validate().is_err()
                {
                    return None;
                }
                let survivor = Survivor {
                    node: Node::from(assignment),
                    zone_id: assignment.zone.clone(),
                };
                Some((member, survivor))
            })
            .collect())
    }

    async fn check_capacity(
        &self,
        selection: &Selection,
        candidates: Vec<(MemberRecord, Survivor)>,
    ) -> Result<Vec<Survivor>> {
        if candidates.len() >= selection.desired_before {
            return Err(refused());
        }
        // A live Directory lease by itself does not establish a serving path.
        let mut survivors = stream::iter(candidates)
            .map(|(member, survivor)| async move {
                let address = member.control_address.as_deref()?;
                control::ping(address, PROBE_TIMEOUT, &self.control)
                    .await
                    .ok()??;
                if !gateway::probe_pgwire(&member.address, PROBE_TIMEOUT, true).await {
                    return None;
                }
                let current = self.directory.member(&member.id).await.ok()??;
                let stable = current.assigned_writer == member.assigned_writer
                    || current
                        .assigned_writer
                        .as_ref()
                        .zip(member.assigned_writer.as_ref())
                        .is_some_and(|(current, observed)| {
                            current.assignment == observed.assignment
                                && current.admission == WriterAdmission::Used
                        });
                (stable
                    && current.may_receive_placements(now_ms())
                    && current.address == member.address
                    && current.control_address == member.control_address
                    && current.pool == member.pool
                    && current.storage_namespaces == member.storage_namespaces
                    && current.engine_version == member.engine_version)
                    .then_some(survivor)
            })
            .buffer_unordered(8)
            .filter_map(std::future::ready)
            .collect::<Vec<_>>()
            .await;
        survivors.sort_by_key(|survivor| survivor.node.node);
        let zones = survivors
            .iter()
            .map(|survivor| &survivor.zone_id)
            .collect::<std::collections::BTreeSet<_>>();
        if survivors.len() < selection.minimum_serving_nodes
            || zones.len() <= selection.tolerated_zone_losses
            || !survivors
                .iter()
                .any(|survivor| survivor.node == selection.request.successor)
        {
            return Err(refused());
        }
        Ok(survivors)
    }
}

fn seal(selection: &Selection) -> WriterAdmission {
    WriterAdmission::Sealed {
        operation: selection.request.operation,
        reservation: selection.id,
        membership_revision: selection.membership_revision,
    }
}

#[cfg(test)]
mod tests;
