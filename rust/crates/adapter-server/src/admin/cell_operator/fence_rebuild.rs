//! The operator's fence lineage rebuild, census read and member disposal on the same-cell control listener.
//! Each call carries the control-pool member its admitted mTLS handshake proved; Control authorizes the exact lineage.

use rtdb_adapter_api::{cell::v1 as proto, status::invalid_request_status, typed::fences};
use rtdb_cell::control::ControlPlane;
use rtdb_cell_records::fences::census::{
    CensusMember, CensusPage, CensusState, DisposalKind, FenceRebuildIdentity, MAX_CENSUS_PAGE, MemberDisposal, MemberStanding,
};
use rtdb_trust::operator::FramedOperator;
use rtdb_typed::fence::{FenceActor, LineageStamp};
use rtdb_value::coord::DatabaseId;
use tonic::Status;

use super::{CellOperatorService, edit_refusal, not_applied};
use crate::protocol::status::{forbidden_status, unsupported_status};

const MAX_CALLER_LABEL: usize = 256;

impl CellOperatorService {
    fn fence_plane(&self, method: &'static str) -> Result<&ControlPlane, Status> {
        self.accounts.as_ref().map(|(plane, _)| plane.as_ref())
            .ok_or_else(|| unsupported_status(method, "This listener hosts no control plane"))
    }

    pub(super) async fn rebuild_fence_registers(
        &self, operator: Option<FramedOperator>, body: proto::RebuildFenceRegistersRequest,
    ) -> Result<proto::FenceRebuildReply, Status> {
        let plane = self.fence_plane("RebuildFenceRegisters")?;
        let operator = operator.ok_or_else(unproved)?;
        let actor = <[u8; 32]>::try_from(body.fence_actor.as_ref()).map(FenceActor::new)
            .map_err(|_| invalid_request_status("A fence rebuild names the 32-byte stable fence actor digest"))?;
        let lineage = crate::protocol::fences::lineage_name(&body.lineage)?;
        let identity = FenceRebuildIdentity { rebuild: rebuild_id(&body.rebuild_id)?, actor, lineage };
        let limit = page_limit(body.census_limit)?;
        let (outcome, page) = plane.rebuild_fence_lineage(operator, identity, limit).await.map_err(edit_refusal)?;
        Ok(rebuild_reply(page, Some(&outcome.stamp)))
    }

    pub(super) async fn read_fence_rebuild(
        &self, operator: Option<FramedOperator>, body: proto::ReadFenceRebuildRequest,
    ) -> Result<proto::FenceRebuildReply, Status> {
        let plane = self.fence_plane("ReadFenceRebuild")?;
        let operator = operator.ok_or_else(unproved)?;
        let rebuild = rebuild_id(&body.rebuild_id)?;
        let after = (!body.after_database_id.is_empty()).then(|| database_id(&body.after_database_id)).transpose()?;
        let limit = page_limit(body.limit)?;
        let page = plane.read_fence_rebuild(operator, rebuild, after, limit).await.map_err(not_applied)?;
        Ok(rebuild_reply(page, None))
    }

    pub(super) async fn dispose_fence_rebuild_member(
        &self, operator: Option<FramedOperator>, body: proto::DisposeFenceRebuildMemberRequest,
    ) -> Result<proto::FenceRebuildDisposal, Status> {
        let plane = self.fence_plane("DisposeFenceRebuildMember")?;
        let operator = operator.ok_or_else(unproved)?;
        let rebuild = rebuild_id(&body.rebuild_id)?;
        let database = database_id(&body.database_id)?;
        if body.caller_label.is_empty() || body.caller_label.len() > MAX_CALLER_LABEL {
            return Err(invalid_request_status("A census disposal names a caller label of 1 to 256 bytes"));
        }
        let (_, member) = plane.dispose_fence_rebuild_member(operator, rebuild, database, body.caller_label.to_vec()).await
            .map_err(edit_refusal)?;
        Ok(proto::FenceRebuildDisposal { rebuild_id: body.rebuild_id, member: Some(census_member(&member)) })
    }
}

fn unproved() -> Status {
    forbidden_status("A fence rebuild call needs the control member its connection proved")
}

fn rebuild_id(wire: &[u8]) -> Result<uuid::Uuid, Status> {
    uuid::Uuid::from_slice(wire).ok().filter(|id| !id.is_nil())
        .ok_or_else(|| invalid_request_status("A fence rebuild names a nonzero 16-byte rebuild id"))
}

fn database_id(wire: &[u8]) -> Result<DatabaseId, Status> {
    <[u8; 16]>::try_from(wire).ok().map(DatabaseId).filter(|id| id.0 != [0; 16])
        .ok_or_else(|| invalid_request_status("A census member is a nonzero 16-byte database id"))
}

fn page_limit(wire: u32) -> Result<usize, Status> {
    match usize::try_from(wire).unwrap_or(usize::MAX) {
        0 => Ok(MAX_CENSUS_PAGE),
        limit if limit <= MAX_CENSUS_PAGE => Ok(limit),
        _ => Err(invalid_request_status("A census page holds at most 1024 members")),
    }
}

fn rebuild_reply(page: CensusPage, stamp: Option<&LineageStamp>) -> proto::FenceRebuildReply {
    let (census_state, member_count, frozen_at_millis) = match page.state {
        CensusState::Taking => (proto::FenceCensusState::Taking, 0, 0),
        CensusState::Frozen { members, taken_at_millis } => (proto::FenceCensusState::Frozen, members, taken_at_millis),
    };
    proto::FenceRebuildReply {
        rebuild_id: bytes::Bytes::copy_from_slice(page.identity.rebuild.as_bytes()),
        fence_actor: crate::protocol::fences::actor_to_wire(page.identity.actor),
        lineage: page.identity.lineage.as_str().to_owned(),
        namespace: bytes::Bytes::copy_from_slice(&page.identity.namespace().0),
        stamp: stamp.map(|stamp| fences::stamp_to_wire(stamp, true)),
        census_state: census_state as i32,
        member_count,
        frozen_at_millis,
        members: page.members.iter().map(census_member).collect(),
        next_after_database_id: page.next_after.map_or_else(bytes::Bytes::new, |after| bytes::Bytes::copy_from_slice(&after.0)),
    }
}

fn census_member(member: &CensusMember) -> proto::FenceCensusMember {
    use proto::FenceMemberStanding as Standing;

    let (standing, pool, writer_epoch) = match &member.standing {
        MemberStanding::Routed { pool, writer_epoch } => (Standing::Routed, pool.as_str().to_owned(), *writer_epoch),
        MemberStanding::Unrouted { pool, writer_epoch } => (Standing::Unrouted, pool.as_str().to_owned(), *writer_epoch),
        MemberStanding::Unborn => (Standing::Unborn, String::new(), 0),
        MemberStanding::Ended { pool } => (Standing::Ended, pool.as_str().to_owned(), 0),
    };
    let (disposal, disposal_pending) = match &member.disposal {
        MemberDisposal::Pending => (None, false),
        MemberDisposal::Disposing { .. } => (None, true),
        MemberDisposal::Disposed(receipt) => (Some(proto::FenceDisposalReceipt {
            kind: match receipt.kind {
                DisposalKind::Dropped => proto::FenceDisposalKind::Dropped,
                DisposalKind::AlreadyEnded => proto::FenceDisposalKind::AlreadyEnded,
                DisposalKind::RetiredUnborn => proto::FenceDisposalKind::RetiredUnborn,
            } as i32,
            unreadable_by_micros: receipt.unreadable_by_micros,
            caller_label: bytes::Bytes::copy_from_slice(&receipt.caller_label),
            disposed_at_millis: receipt.disposed_at_millis,
        }), false),
    };
    proto::FenceCensusMember {
        database_id: bytes::Bytes::copy_from_slice(&member.database.0),
        standing: standing as i32,
        pool,
        writer_epoch,
        ledger_ids: member.ledgers.iter().map(|ledger| bytes::Bytes::copy_from_slice(&ledger.0)).collect(),
        disposal,
        disposal_pending,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_cell::lifecycle::region_recovery::OperatorRecovery;
    use rtdb_cell_records::fences::census::DisposalReceipt;
    use rtdb_store::register::Pool;
    use rtdb_typed::fence::FenceLineageName;

    use super::*;

    fn service() -> CellOperatorService {
        CellOperatorService { accounts: None, recovery: OperatorRecovery::Disabled }
    }

    #[tokio::test]
    async fn the_fence_rebuild_calls_need_the_control_plane() {
        let rebuild = service().rebuild_fence_registers(None, proto::RebuildFenceRegistersRequest::default()).await.unwrap_err();
        let read = service().read_fence_rebuild(None, proto::ReadFenceRebuildRequest::default()).await.unwrap_err();
        let dispose = service().dispose_fence_rebuild_member(None, proto::DisposeFenceRebuildMemberRequest::default()).await
            .unwrap_err();
        for refused in [rebuild, read, dispose] {
            assert_eq!(refused.code(), tonic::Code::Unimplemented);
        }
    }

    #[test]
    fn rebuild_coordinates_are_validated_before_any_register_access() {
        assert!(rebuild_id(&[0; 16]).is_err(), "the nil rebuild id is refused");
        assert!(rebuild_id(&[1; 15]).is_err());
        assert_eq!(rebuild_id(&[1; 16]).unwrap(), uuid::Uuid::from_bytes([1; 16]));
        assert!(database_id(&[0; 16]).is_err());
        assert_eq!(page_limit(0).unwrap(), MAX_CENSUS_PAGE);
        assert_eq!(page_limit(7).unwrap(), 7);
        assert!(page_limit(1025).is_err());
    }

    #[test]
    fn the_reply_carries_the_census_and_each_first_receipt() {
        let identity = FenceRebuildIdentity {
            rebuild: uuid::Uuid::from_u128(3), actor: FenceActor::new([5; 32]), lineage: FenceLineageName::new("installation-a").unwrap(),
        };
        let ledgers = BTreeSet::from([DatabaseId([1; 16])]);
        let disposed = CensusMember {
            disposal: MemberDisposal::Disposed(DisposalReceipt {
                kind: DisposalKind::Dropped, unreadable_by_micros: Some(9), caller_label: b"label".to_vec(), disposed_at_millis: 4,
            }),
            ..CensusMember::pending(DatabaseId([2; 16]), MemberStanding::Routed { pool: Pool::new("blue"), writer_epoch: 3 }, ledgers.clone())
        };
        let unborn = CensusMember::pending(DatabaseId([4; 16]), MemberStanding::Unborn, ledgers);
        let page = CensusPage {
            identity: identity.clone(), state: CensusState::Frozen { members: 3, taken_at_millis: 11 },
            members: vec![disposed, unborn], next_after: Some(DatabaseId([4; 16])),
        };
        let reply = rebuild_reply(page, None);
        assert_eq!(reply.census_state, proto::FenceCensusState::Frozen as i32);
        assert_eq!((reply.member_count, reply.frozen_at_millis), (3, 11));
        assert_eq!(reply.namespace.as_ref(), &identity.namespace().0);
        assert_eq!(reply.next_after_database_id.as_ref(), &[4; 16]);
        assert!(reply.stamp.is_none(), "a census read carries no register content");
        let [dropped, pending] = reply.members.as_slice() else { panic!("two members") };
        assert_eq!((dropped.standing, dropped.pool.as_str(), dropped.writer_epoch), (proto::FenceMemberStanding::Routed as i32, "blue", 3));
        let receipt = dropped.disposal.as_ref().unwrap();
        assert_eq!((receipt.kind, receipt.unreadable_by_micros), (proto::FenceDisposalKind::Dropped as i32, Some(9)));
        assert_eq!((pending.standing, pending.disposal.is_none(), pending.disposal_pending),
            (proto::FenceMemberStanding::Unborn as i32, true, false));
    }
}
