#[allow(clippy::indexing_slicing, reason = "The loop invariant bounds every byte index.")]
#[path = "fences_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fences_step;
use fences_step as step;

use rtdb_adapter_api::{status::invalid_request_status, typed::fences};
use rtdb_cell_records::fences::{FenceLineageProposal, FenceLineageSwap};
use rtdb_typed::fence::{FenceActor, FenceLineageName, FenceNamespace};
use rtdb_wire::admission_rule::{exact_bytes, identifier_bytes};
use tonic::Status;

use super::proto;
use rtdb_adapter_api::operator::v1 as operator;

pub fn proposal(request: &proto::SwapFenceLineageRequest) -> Result<FenceLineageProposal, Status> {
    request.whole().map_err(rtdb_adapter_api::status::field_refused)?;
    Ok(FenceLineageProposal {
        next: fences::lineage(&request.next)?,
        sealed_ids: fences::ledger_ids(&request.sealed_ids)?,
        sealed_below: fences::lineage(&request.sealed_below)?,
    })
}

/// The request's lineage name. A missing or malformed name refuses before any register I/O.
pub fn lineage_name(wire: &str) -> Result<FenceLineageName, Status> {
    let invalid = || invalid_request_status("A fence lineage name is 1 to 64 bytes of [0-9A-Za-z._-]");
    if !step::valid_name(wire.as_bytes(), FenceLineageName::MAX_BYTES) {
        return Err(invalid());
    }
    FenceLineageName::new(wire).ok_or_else(invalid)
}

/// The stable fence actor a forced swap names: the digest `rtdb_auth::Principal::fence_actor` derives, the same one the
/// actor's own swaps use. Only the cell control listener accepts it.
pub fn operator_actor(request: &operator::SwapFenceLineageRequest) -> Result<FenceActor, Status> {
    exact_bytes::<32>(&request.fence_actor).map(FenceActor::new)
        .ok_or_else(|| invalid_request_status("A forced lineage swap requires the 32-byte stable actor digest"))
}

/// The one lineage a forced swap touches: the operator-named stable actor's lineage of the requested name.
pub fn operator_namespace(request: &operator::SwapFenceLineageRequest) -> Result<FenceNamespace, Status> {
    Ok(FenceNamespace::of_lineage(operator_actor(request)?, &lineage_name(&request.lineage)?))
}

/// The 32-byte wire form of a stable fence actor digest.
pub fn actor_to_wire(actor: FenceActor) -> bytes::Bytes {
    bytes::Bytes::copy_from_slice(identifier_bytes(&actor.digest()))
}

/// A swap's reply: its outcome, the lineage namespace, and the stable fence actor that owns that lineage.
pub fn reply(actor: FenceActor, namespace: FenceNamespace, swap: FenceLineageSwap) -> proto::SwapFenceLineageReply {
    use proto::swap_fence_lineage_reply::Outcome;

    let namespace = bytes::Bytes::copy_from_slice(&namespace.0);
    let fence_actor = actor_to_wire(actor);
    match swap {
        FenceLineageSwap::Swapped(stamp) => proto::SwapFenceLineageReply {
            outcome: Some(Outcome::Swapped(stamp.issuer().generation.get())),
            stamp: Some(fences::stamp_to_wire(&stamp, true)),
            namespace,
            fence_actor,
        },
        FenceLineageSwap::Current(issuer) => proto::SwapFenceLineageReply {
            outcome: Some(Outcome::Current(fences::issuer_to_wire(issuer))),
            stamp: None,
            namespace,
            fence_actor,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_lineages_match_the_typed_alphabet_and_length_bounds() {
        for byte in 0..=127u8 {
            let name = char::from(byte).to_string();
            assert_eq!(step::valid_name(name.as_bytes(), 64), FenceLineageName::new(&name).is_some());
        }
        assert!(lineage_name(&"a".repeat(64)).is_ok());
        assert!(lineage_name(&"a".repeat(65)).is_err());
        assert!(lineage_name("é").is_err());
    }

    #[test]
    fn a_force_swap_requires_an_explicit_operator_actor_and_lineage_name() {
        let mut request = operator::SwapFenceLineageRequest::default();
        assert!(operator_namespace(&request).is_err());
        request.fence_actor = vec![9; 32];
        assert!(operator_namespace(&request).is_err(), "a forced swap names its lineage");
        request.lineage = "installation-a".into();
        let installation_a = FenceNamespace::of_lineage(FenceActor::new([9; 32]), &FenceLineageName::new("installation-a").unwrap());
        assert_eq!(operator_namespace(&request).unwrap(), installation_a);
        request.lineage = "installation-b".into();
        assert_ne!(operator_namespace(&request).unwrap(), installation_a, "an override names only its own lineage");
        assert_ne!(operator_namespace(&request).unwrap(), FenceNamespace([9; 32]));
        request.lineage = "not a name".into();
        assert!(operator_namespace(&request).is_err());
    }

    #[test]
    fn a_swap_reply_carries_the_lineage_namespace_and_its_fence_actor() {
        let actor = FenceActor::new([3; 32]);
        let namespace = FenceNamespace::of_lineage(actor, &FenceLineageName::new("installation-a").unwrap());
        let issuer = rtdb_typed::fence::FenceIssuer {
            store_epoch: 0, generation: std::num::NonZeroU64::MIN,
            lineage: rtdb_typed::fence::FenceLineage::first(rtdb_value::coord::DatabaseId([1; 16])),
        };
        let reply = reply(actor, namespace, FenceLineageSwap::Current(issuer));
        assert_eq!(reply.namespace.as_ref(), &namespace.0);
        assert_eq!(reply.fence_actor.as_ref(), &[3; 32]);
    }

    #[test]
    fn a_forced_swap_reports_the_operator_named_actor_and_its_lineage() {
        let request = operator::SwapFenceLineageRequest {
            fence_actor: vec![9; 32], lineage: "installation-a".into(), ..Default::default()
        };
        let actor = operator_actor(&request).unwrap();
        assert_eq!(actor, FenceActor::new([9; 32]));
        assert_eq!(actor_to_wire(actor).as_ref(), request.fence_actor.as_slice());
        assert!(operator_actor(&operator::SwapFenceLineageRequest { fence_actor: vec![9; 33], ..Default::default() }).is_err());
        assert_eq!(operator_namespace(&request).unwrap(),
            FenceNamespace::of_lineage(actor, &FenceLineageName::new("installation-a").unwrap()));
        assert!(operator_actor(&operator::SwapFenceLineageRequest { fence_actor: vec![9; 31], ..request }).is_err());
    }
}
