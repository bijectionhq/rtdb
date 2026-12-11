use rtdb_adapter_api::{status::invalid_request_status, typed::fences};
use rtdb_cell::fences::{FenceLineageProposal, FenceLineageSwap};
use rtdb_typed::fence::FenceNamespace;
use tonic::Status;

use super::proto;

pub(crate) fn proposal(request: &proto::SwapFenceLineageRequest) -> Result<FenceLineageProposal, Status> {
    Ok(FenceLineageProposal {
        next: fences::lineage(&request.next)?,
        sealed_ids: fences::ledger_ids(&request.sealed_ids)?,
        sealed_below: fences::lineage(&request.sealed_below)?,
    })
}

pub(crate) fn operator_namespace(request: &proto::SwapFenceLineageRequest) -> Result<FenceNamespace, Status> {
    if !request.force {
        return Err(invalid_request_status("The control listener only serves forced lineage swaps"));
    }
    let namespace = request.namespace.as_deref().and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| invalid_request_status("A forced lineage swap requires a 32-byte namespace"))?;
    Ok(FenceNamespace(namespace))
}

pub(crate) fn reply(swap: FenceLineageSwap) -> proto::SwapFenceLineageReply {
    use proto::swap_fence_lineage_reply::Outcome;

    match swap {
        FenceLineageSwap::Swapped(stamp) => proto::SwapFenceLineageReply {
            outcome: Some(Outcome::Swapped(stamp.issuer().generation.get())),
            stamp: Some(fences::stamp_to_wire(&stamp, true)),
        },
        FenceLineageSwap::Current(issuer) => proto::SwapFenceLineageReply {
            outcome: Some(Outcome::Current(fences::issuer_to_wire(issuer))),
            stamp: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_force_swap_requires_an_explicit_operator_namespace() {
        let mut request = proto::SwapFenceLineageRequest::default();
        assert!(operator_namespace(&request).is_err());
        request.force = true;
        assert!(operator_namespace(&request).is_err());
        request.namespace = Some(vec![9; 32].into());
        assert_eq!(operator_namespace(&request).unwrap(), FenceNamespace([9; 32]));
    }
}
