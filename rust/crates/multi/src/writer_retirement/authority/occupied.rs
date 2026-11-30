use futures::{StreamExt, TryStreamExt, stream};
use rtdb_directory::{Cas, WriterAssignment};

use crate::{
    admin::{confirm_repaired_holding, move_observed_holder, move_owned_holding, observe_holder},
    control::{self, Request, Response},
    holder_handoff_evidence::HoldingHandoffRequest,
    writer_quiescence::{OwnedWriterClose, quiesce_owned_writer},
};

use super::{
    Authority, Duration, Fence, MemberId, MemberState, Node, Record, Result, Selection,
    WriterAdmission, now_ms, refused,
};
use crate::writer_retirement::census::{CensusOrder, CompletedHolding};

pub(super) fn closing(selection: &Selection) -> WriterAdmission {
    WriterAdmission::Closing {
        operation: selection.request.operation,
        reservation: selection.id,
        membership_revision: selection.membership_revision,
    }
}

impl Authority {
    pub(super) async fn fence_occupied(
        &self,
        selection: &Selection,
        assignment: &WriterAssignment,
    ) -> Result<Fence> {
        self.close_used_assignment(selection, assignment).await?;
        let retained = self
            .records
            .read(|state| {
                Ok(state
                    .pending(selection)?
                    .occupied
                    .as_ref()
                    .is_some_and(|census| census.complete().is_ok()))
            })
            .await?;
        if !retained {
            let request = OwnedWriterClose {
                assignment: assignment.clone(),
                operation: selection.request.operation,
                reservation: selection.id,
                membership_revision: selection.membership_revision,
                successor: MemberId(selection.request.successor.incarnation.to_string()),
            };
            let mut quiesced =
                quiesce_owned_writer(self.directory.as_ref(), &request, &self.control).await?;
            quiesced.holdings.sort_by_key(|holding| holding.authority);
            let order = CensusOrder::from_holdings(selection.request.operation, &quiesced.holdings);
            self.records
                .write(Record::CensusOrdered {
                    order: order.clone(),
                })
                .await?;
            for page in order.pages(&quiesced.holdings) {
                self.records.write(Record::CensusPaged { page }).await?;
            }
        }

        let holdings = self
            .records
            .read(|state| {
                let census = state
                    .pending(selection)?
                    .occupied
                    .as_ref()
                    .ok_or_else(refused)?;
                Ok(census
                    .complete()?
                    .iter()
                    .filter(|holding| census.moved(holding.authority).is_none())
                    .cloned()
                    .collect::<Vec<_>>())
            })
            .await?;
        for original in holdings {
            let result = move_owned_holding(
                self.directory.as_ref(),
                &HoldingHandoffRequest {
                    operation: selection.request.operation,
                    original: original.clone(),
                    target: MemberId(selection.request.successor.incarnation.to_string()),
                },
                &self.control,
            )
            .await?;
            let proof = CompletedHolding::from_handoff(selection, &original, result)?;
            self.require_live_pin(&proof).await?;
            self.records.write(Record::HoldingMoved { proof }).await?;
        }
        self.records
            .read(|state| {
                state
                    .pending(selection)?
                    .occupied
                    .as_ref()
                    .ok_or_else(refused)?
                    .fence(selection)
            })
            .await
    }

    pub(super) async fn check_occupied(
        &self,
        selection: &Selection,
        successor: &Node,
    ) -> Result<()> {
        let holdings = self
            .records
            .read(|state| {
                let Some(occupied) = &state.pending(selection)?.occupied else {
                    return Ok(Vec::new());
                };
                let census = occupied.complete()?;
                let mut holdings = Vec::with_capacity(census.len());
                for original in census {
                    let proof = occupied.current(original.authority).ok_or_else(refused)?;
                    if proof.pin.target != MemberId(successor.incarnation.to_string()) {
                        return Err(refused());
                    }
                    holdings.push((original.clone(), proof.clone()));
                }
                Ok(holdings)
            })
            .await?;
        stream::iter(holdings)
            .map(|(original, expected)| async move {
                self.require_live_pin(&expected).await?;
                if expected.pin.target != expected.placement.target {
                    let repair = self
                        .records
                        .repair_proof(selection, successor, original.authority)
                        .await?;
                    let confirmed = confirm_repaired_holding(
                        self.directory.as_ref(),
                        original.authority,
                        &expected.pin.target,
                        expected.pin.target_epoch,
                        &repair,
                        &self.control,
                    )
                    .await?;
                    if confirmed != expected.pin {
                        return Err(refused());
                    }
                    return self.require_live_pin(&expected).await;
                }
                let result = move_owned_holding(
                    self.directory.as_ref(),
                    &HoldingHandoffRequest {
                        operation: selection.request.operation,
                        original: original.clone(),
                        target: expected.placement.target.clone(),
                    },
                    &self.control,
                )
                .await?;
                let current = CompletedHolding::from_handoff(selection, &original, result)?;
                if current != expected {
                    return Err(refused());
                }
                self.require_live_pin(&current).await
            })
            .buffer_unordered(8)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }

    pub(super) async fn recover_occupied(
        &self,
        selection: &Selection,
        successor: &Node,
    ) -> Result<()> {
        let target = MemberId(successor.incarnation.to_string());
        let holdings = self
            .records
            .read(|state| {
                let Some(occupied) = &state.pending(selection)?.occupied else {
                    return Ok(Vec::new());
                };
                Ok(occupied
                    .proofs()
                    .map(|(_, proof)| proof)
                    .filter(|proof| proof.pin.target != target)
                    .cloned()
                    .collect::<Vec<_>>())
            })
            .await?;
        for mut proof in holdings {
            let installation = proof.placement.installation;
            let repair = self
                .records
                .repair_proof(selection, successor, installation)
                .await?;
            let placement = self.move_to_repaired_successor(&proof, successor).await?;
            let confirmed = confirm_repaired_holding(
                self.directory.as_ref(),
                installation,
                &target,
                placement,
                &repair,
                &self.control,
            )
            .await?;
            proof.pin = confirmed;
            self.require_live_pin(&proof).await?;
            self.records
                .write(Record::HoldingRecovered {
                    replacement: successor.incarnation,
                    proof,
                })
                .await?;
        }
        Ok(())
    }

    async fn move_to_repaired_successor(
        &self,
        proof: &CompletedHolding,
        successor: &Node,
    ) -> Result<u64> {
        let installation = proof.placement.installation;
        let incarnation = proof.placement.incarnation;
        let candidate = self.exact_member(successor).await?;
        if !candidate.may_receive_placements(now_ms()) {
            return Err(refused());
        }
        let current = self
            .directory
            .deployment(&installation.to_string())
            .await?
            .filter(|record| proof.placement.owns_installation(record))
            .ok_or_else(refused)?;
        let previous = current.writer_handoff_pin.as_ref().ok_or_else(refused)?;
        if previous.operation != proof.pin.operation
            || previous.source != proof.pin.source
            || previous.source_epoch != proof.pin.source_epoch
            || previous.hold != proof.pin.hold
        {
            return Err(refused());
        }
        let already_placed = current.holder.as_ref() == Some(&candidate.id);
        if !already_placed || current.is_resident_idle() {
            let active_interim = match &current.holder {
                Some(holder) if holder != &candidate.id => self
                    .directory
                    .member(holder)
                    .await?
                    .is_some_and(|member| member.may_hold(now_ms())),
                _ => false,
            };
            if active_interim {
                let observed =
                    observe_holder(self.directory.as_ref(), installation, incarnation).await?;
                if Some(&observed.holder) != current.holder.as_ref()
                    || observed.epoch != current.epoch
                {
                    return Err(refused());
                }
                move_observed_holder(
                    self.directory.as_ref(),
                    &observed,
                    &candidate.id,
                    &self.control,
                )
                .await?;
            } else {
                let address = candidate.control_address.as_deref().ok_or_else(refused)?;
                let response = control::call(
                    address,
                    &Request::Activate { name: current.name },
                    Duration::from_secs(30),
                    &self.control,
                )
                .await?;
                if !matches!(response, Response::Held { .. }) {
                    return Err(refused());
                }
            }
        }
        let observed = observe_holder(self.directory.as_ref(), installation, incarnation).await?;
        if observed.holder != candidate.id || observed.epoch <= proof.pin.target_epoch {
            return Err(refused());
        }
        Ok(observed.epoch)
    }

    async fn require_live_pin(&self, proof: &CompletedHolding) -> Result<()> {
        let movement = &proof.placement;
        let pin = &proof.pin;
        let current = self
            .directory
            .deployment(&movement.installation.to_string())
            .await?
            .ok_or_else(refused)?;
        if !movement.owns_installation(&current)
            || current.holder.as_ref() != Some(&pin.target)
            || current.epoch != pin.target_epoch
            || current.writer_handoff_pin.as_ref() != Some(pin)
        {
            return Err(refused());
        }
        Ok(())
    }

    async fn close_used_assignment(
        &self,
        selection: &Selection,
        assignment: &WriterAssignment,
    ) -> Result<()> {
        let admission = closing(selection);
        for _ in 0..8 {
            let mut victim = self.exact_member(&selection.request.victim).await?;
            let eligible = victim.may_receive_placements(now_ms());
            let writer = victim
                .assigned_writer
                .as_mut()
                .filter(|writer| writer.assignment == *assignment)
                .ok_or_else(refused)?;
            if writer.admission == admission {
                return Ok(());
            }
            if writer.admission != WriterAdmission::Used || !eligible {
                return Err(refused());
            }
            writer.admission = admission;
            victim.state = MemberState::Draining;
            let version = victim.version;
            if let Cas::Applied(_) = self.directory.replace_member(victim, version).await? {
                return Ok(());
            }
        }
        Err(refused())
    }
}
