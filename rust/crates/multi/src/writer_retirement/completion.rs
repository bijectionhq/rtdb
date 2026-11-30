use rtdb_directory::MemberId;
use rtdb_server::multi::activation::ActivationAuthority;
use rtdb_types::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub(crate) use super::census::CompletedHolding;
use super::journal::{Record, refused};

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CertifiedRoleRecord {
    pub record: Vec<u8>,
    pub inclusion: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HoldingCompletionProof {
    pub(crate) moved: CertifiedRoleRecord,
    pub(crate) completed: CertifiedRoleRecord,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HoldingRepairProof {
    pub(crate) moved: CertifiedRoleRecord,
    pub(crate) completed: CertifiedRoleRecord,
}

pub(crate) struct RepairedHolding {
    pub original: CompletedHolding,
    pub failed: MemberId,
    pub replacement: MemberId,
    pub slot: Uuid,
}

pub(crate) async fn verify(
    authority: &ActivationAuthority,
    proof: &HoldingCompletionProof,
) -> Result<CompletedHolding> {
    authority
        .verify_writer_retirement_records(
            (&proof.moved.record, &proof.moved.inclusion),
            (&proof.completed.record, &proof.completed.inclusion),
        )
        .await?;
    let holding = match serde_json::from_slice(&proof.moved.record).map_err(|_| refused())? {
        Record::HoldingMoved { proof } | Record::HoldingRecovered { proof, .. } => proof,
        _ => return Err(refused()),
    };
    let Record::Completed { receipt } =
        serde_json::from_slice(&proof.completed.record).map_err(|_| refused())?
    else {
        return Err(refused());
    };
    if holding.placement.operation != receipt.operation
        || holding.placement.source != MemberId(receipt.removed.incarnation.to_string())
        || !holding.scope_matches()
    {
        return Err(refused());
    }
    Ok(holding)
}

pub(crate) async fn verify_repair(
    authority: &ActivationAuthority,
    proof: &HoldingRepairProof,
) -> Result<RepairedHolding> {
    authority
        .verify_writer_retirement_records(
            (&proof.moved.record, &proof.moved.inclusion),
            (&proof.completed.record, &proof.completed.inclusion),
        )
        .await?;
    let Record::HoldingMoved { proof: original } =
        serde_json::from_slice(&proof.moved.record).map_err(|_| refused())?
    else {
        return Err(refused());
    };
    let Record::RepairCompleted { replacement } =
        serde_json::from_slice(&proof.completed.record).map_err(|_| refused())?
    else {
        return Err(refused());
    };
    let selection = &replacement.repair.check.decision.selection;
    let successor = &selection.request.successor;
    if !original.scope_matches()
        || original.placement.operation != selection.request.operation
        || original.placement.source != MemberId(selection.request.victim.incarnation.to_string())
        || original.placement.target != MemberId(successor.incarnation.to_string())
        || replacement.repair.failed.node != successor.node
        || replacement.replacement.node != successor.node
    {
        return Err(refused());
    }
    Ok(RepairedHolding {
        original,
        failed: MemberId(replacement.repair.failed.incarnation.to_string()),
        replacement: MemberId(replacement.replacement.incarnation.to_string()),
        slot: successor.node,
    })
}
