//! The operator's fence lineage rebuild, census read and member disposal on the same-cell control listener.
//! Each call carries the named operator its admitted mTLS handshake proved; Control authorizes the exact lineage.

use rtdb_adapter_api::{operator::v1 as proto, status::invalid_request_status, typed::fences};
use rtdb_cell::control::CensusDrop;
use rtdb_cell_records::fences::census::{
    CensusMember, CensusPage, CensusState, DisposalKind, FenceRebuildIdentity, MAX_CENSUS_PAGE, MemberDisposal, MemberEnd, MemberStanding,
};
use rtdb_trust::operator::OperatorActor;
use rtdb_typed::fence::{FenceActor, LineageStamp};
use rtdb_value::coord::DatabaseId;
use tonic::Status;

use super::{CellOperatorService, OperatorReads, not_applied, told};
use crate::protocol::status::WriteStatus;

#[path = "fence_rebuild_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_rebuild_step;
use fence_rebuild_step as step;

const MAX_CALLER_LABEL: usize = 256;

impl CellOperatorService {
    pub(in crate::admin) async fn rebuild_fence_registers(
        &self, operator: OperatorActor, body: proto::RebuildFenceRegistersRequest,
    ) -> Result<proto::FenceRebuildReply, WriteStatus> {
        let plane = &self.plane;
        let (identity, limit) = told(|| {
            let actor = <[u8; 32]>::try_from(body.fence_actor.as_slice()).map(FenceActor::new)
                .map_err(|_| invalid_request_status("A fence rebuild names the 32-byte stable fence actor digest"))?;
            let lineage = crate::protocol::fences::lineage_name(&body.lineage)?;
            let identity = FenceRebuildIdentity { rebuild: rebuild_id(&body.rebuild_id)?, actor, lineage };
            Ok((identity, page_limit(body.census_limit)?))
        })?;
        let (outcome, page) = plane.rebuild_fence_lineage(operator, identity, limit).await.map_err(WriteStatus::edited)?;
        Ok(rebuild_reply(page, Some(&outcome.stamp)))
    }

    pub(in crate::admin) async fn dispose_fence_rebuild_member(
        &self, operator: OperatorActor, body: proto::DisposeFenceRebuildMemberRequest,
    ) -> Result<proto::FenceRebuildDisposal, WriteStatus> {
        let plane = &self.plane;
        let (rebuild, database, order) = told(|| {
            let rebuild = rebuild_id(&body.rebuild_id)?;
            let database = database_id(&body.database_id)?;
            if !step::caller_label(body.caller_label.len(), MAX_CALLER_LABEL) {
                return Err(invalid_request_status("A census disposal names a caller label of 1 to 256 bytes"));
            }
            Ok((rebuild, database, census_drop(body.frozen_writer_epoch, body.statement)?))
        })?;
        let (_, member) = plane.dispose_fence_rebuild_member(operator, rebuild, database, body.caller_label.to_vec(), order).await
            .map_err(WriteStatus::edited)?;
        Ok(proto::FenceRebuildDisposal { rebuild_id: body.rebuild_id, member: Some(census_member(&member)) })
    }
}

impl OperatorReads<'_> {
    pub(in crate::admin) async fn read_fence_rebuild(
        &self, operator: OperatorActor, body: proto::ReadFenceRebuildRequest,
    ) -> Result<proto::FenceRebuildReply, Status> {
        let rebuild = rebuild_id(&body.rebuild_id)?;
        let after = step::has_cursor(body.after_database_id.len()).then(|| database_id(&body.after_database_id)).transpose()?;
        let limit = page_limit(body.limit)?;
        let page = self.fence_rebuild(operator, rebuild, after, limit).await.map_err(not_applied)?;
        Ok(rebuild_reply(page, None))
    }
}

/// A call without a statement freezes the member. A statement names the epoch that the census reported frozen.
fn census_drop(
    frozen_writer_epoch: u64, statement: Option<rtdb_wire::disposal::v1::DropStatement>,
) -> Result<Option<CensusDrop>, Status> {
    let unpaired = || invalid_request_status("A drop statement and the frozen writer epoch it was made over come together");
    if !step::valid_drop(frozen_writer_epoch, statement.is_some()) { return Err(unpaired()); }
    statement.map(|statement| {
        let writer_epoch = std::num::NonZeroU64::new(frozen_writer_epoch).ok_or_else(unpaired)?;
        Ok(CensusDrop { writer_epoch, statement: crate::protocol::decode::cell::drop_statement(Some(statement))? })
    }).transpose()
}

fn rebuild_id(wire: &[u8]) -> Result<uuid::Uuid, Status> {
    uuid::Uuid::from_slice(wire).ok().filter(|id| step::named_rebuild(id.as_u128()))
        .ok_or_else(|| invalid_request_status("A fence rebuild names a nonzero 16-byte rebuild id"))
}

fn database_id(wire: &[u8]) -> Result<DatabaseId, Status> {
    <[u8; 16]>::try_from(wire).ok().map(DatabaseId).filter(|id| step::named_database(u128::from_be_bytes(id.0)))
        .ok_or_else(|| invalid_request_status("A census member is a nonzero 16-byte database id"))
}

fn page_limit(wire: u32) -> Result<usize, Status> {
    rtdb_typed::request_limit::admitted_limit(wire, MAX_CENSUS_PAGE, MAX_CENSUS_PAGE)
        .ok_or_else(|| invalid_request_status("A census page holds at most 1024 members"))
}

fn rebuild_reply(page: CensusPage, stamp: Option<&LineageStamp>) -> proto::FenceRebuildReply {
    let (census_state, totals) = match page.state {
        CensusState::Taking => (proto::FenceCensusState::Taking, None),
        CensusState::Frozen { members, taken_at_millis } => (proto::FenceCensusState::Frozen, Some((members, taken_at_millis))),
    };
    let (member_count, frozen_at_millis) = step::census_totals(totals);
    proto::FenceRebuildReply {
        rebuild_id: page.identity.rebuild.as_bytes().to_vec(),
        fence_actor: crate::protocol::fences::actor_to_wire(page.identity.actor).to_vec(),
        lineage: page.identity.lineage.as_str().to_owned(),
        namespace: page.identity.namespace().0.to_vec(),
        stamp: stamp.map(|stamp| fences::stamp_to_wire(stamp, true)),
        census_state: census_state as i32,
        member_count,
        frozen_at_millis,
        members: page.members.iter().map(census_member).collect(),
        next_after_database_id: page.next_after.map_or_else(Vec::new, |after| after.0.to_vec()),
    }
}

fn member_end(end: MemberEnd) -> proto::FenceMemberEnd {
    let (kind, successor_database_id) = match end {
        MemberEnd::Dropped => (proto::FenceMemberEndKind::Dropped, Vec::new()),
        MemberEnd::TerminalSeal => (proto::FenceMemberEndKind::TerminalSeal, Vec::new()),
        MemberEnd::Split => (proto::FenceMemberEndKind::Split, Vec::new()),
        MemberEnd::Lost { successor } => (proto::FenceMemberEndKind::Lost, successor.0.to_vec()),
    };
    proto::FenceMemberEnd { kind: kind as i32, successor_database_id }
}

fn member_standing(standing: &MemberStanding) -> (proto::FenceMemberStanding, String, Option<u64>) {
    use proto::FenceMemberStanding as Standing;

    match standing {
        MemberStanding::Routed { pool, writer_epoch } => (Standing::Routed, pool.as_str().to_owned(), Some(*writer_epoch)),
        MemberStanding::Unrouted { pool, writer_epoch } => (Standing::Unrouted, pool.as_str().to_owned(), Some(*writer_epoch)),
        MemberStanding::Unborn => (Standing::Unborn, String::new(), None),
        MemberStanding::Ended { pool } => (Standing::Ended, pool.as_str().to_owned(), None),
        MemberStanding::Damaged { pool } => (Standing::Damaged, pool.as_str().to_owned(), None),
    }
}

fn census_member(member: &CensusMember) -> proto::FenceCensusMember {
    let (standing, pool, epoch) = member_standing(&member.standing);
    let frozen = match &member.disposal {
        MemberDisposal::Frozen(frozen) => Some(proto::FrozenFenceMember {
            writer_epoch: frozen.writer_epoch, frozen_at_millis: frozen.frozen_at_millis, fence_version: frozen.fence_version.0,
        }),
        _ => None,
    };
    let disposal_pending = step::disposal_pending(matches!(&member.disposal, MemberDisposal::Disposing { .. }), frozen.is_some());
    let disposal = match &member.disposal {
        MemberDisposal::Pending | MemberDisposal::Disposing { .. } | MemberDisposal::Frozen(_) => None,
        MemberDisposal::Disposed(receipt) => Some(proto::FenceDisposalReceipt {
            kind: match receipt.kind {
                DisposalKind::Dropped => proto::FenceDisposalKind::Dropped,
                DisposalKind::AlreadyEnded => proto::FenceDisposalKind::AlreadyEnded,
                DisposalKind::RetiredUnborn => proto::FenceDisposalKind::RetiredUnborn,
            } as i32,
            unreadable_by_micros: receipt.unreadable_by_micros,
            caller_label: receipt.caller_label.to_vec(),
            disposed_at_millis: receipt.disposed_at_millis,
            end: receipt.end.map(member_end),
        }),
    };
    proto::FenceCensusMember {
        database_id: member.database.0.to_vec(),
        standing: standing as i32,
        pool,
        writer_epoch: step::member_epoch(epoch),
        ledger_ids: member.ledgers.iter().map(|ledger| ledger.0.to_vec()).collect(),
        disposal,
        disposal_pending,
        frozen,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_cell_records::fences::census::{DisposalReceipt, FrozenMember};
    use rtdb_store::register::Pool;
    use rtdb_typed::fence::FenceLineageName;

    use super::*;

    #[test]
    fn rebuild_coordinates_are_validated_before_any_register_access() {
        assert!(rebuild_id(&[0; 16]).is_err(), "the nil rebuild id is refused");
        assert!(rebuild_id(&[1; 15]).is_err());
        assert_eq!(rebuild_id(&[1; 16]).unwrap(), uuid::Uuid::from_bytes([1; 16]));
        assert!(database_id(&[0; 16]).is_err());
        assert_eq!(page_limit(0).unwrap(), MAX_CENSUS_PAGE);
        assert_eq!(page_limit(7).unwrap(), 7);
        assert!(page_limit(1025).is_err());
        assert!(census_drop(0, None).unwrap().is_none(), "the call without a statement freezes");
        assert!(census_drop(4, None).is_err());
        assert!(census_drop(0, Some(Default::default())).is_err(), "a statement names the freeze it was made over");
        assert!(!step::valid_drop(step::member_epoch(Some(0)), true));
        for epoch in [None, Some(1), Some(u64::MAX)] {
            let wire = step::member_epoch(epoch);
            assert_eq!(step::valid_drop(wire, true), epoch.is_some());
            assert_eq!(step::valid_drop(wire, false), epoch.is_none());
            assert_eq!(std::num::NonZeroU64::new(wire).map(std::num::NonZeroU64::get), epoch);
        }
    }

    #[test]
    fn the_reply_carries_the_census_and_each_first_receipt() {
        let identity = FenceRebuildIdentity {
            rebuild: uuid::Uuid::from_u128(3), actor: FenceActor::new([5; 32]), lineage: FenceLineageName::new("installation-a").unwrap(),
        };
        let ledgers = BTreeSet::from([DatabaseId([1; 16])]);
        let disposed = CensusMember {
            disposal: MemberDisposal::Disposed(DisposalReceipt {
                kind: DisposalKind::Dropped, unreadable_by_micros: Some(9), caller_label: b"label".to_vec(), disposed_at_millis: 4, end: None,
            }),
            ..CensusMember::pending(DatabaseId([2; 16]), MemberStanding::Routed { pool: Pool::new("blue"), writer_epoch: 3 }, ledgers.clone())
        };
        let unborn = CensusMember::pending(DatabaseId([4; 16]), MemberStanding::Unborn, ledgers);
        let waiting = CensusMember {
            disposal: MemberDisposal::Frozen(FrozenMember {
                caller_label: b"label".to_vec(), writer_epoch: 7, fence_version: rtdb_value::coord::Version(40), frozen_at_millis: 5, drop_issued_at_millis: None,
            }),
            ..unborn.clone()
        };
        let waiting = census_member(&waiting);
        assert_eq!(waiting.frozen.as_ref().map(|frozen| (frozen.writer_epoch, frozen.fence_version, frozen.frozen_at_millis)), Some((7, 40, 5)));
        assert!(waiting.disposal.is_none() && waiting.disposal_pending, "it waits for the statement");
        let page = CensusPage {
            identity: identity.clone(), state: CensusState::Frozen { members: 3, taken_at_millis: 11 },
            members: vec![disposed, unborn], next_after: Some(DatabaseId([4; 16])),
        };
        let reply = rebuild_reply(page, None);
        assert_eq!(reply.census_state, proto::FenceCensusState::Frozen as i32);
        assert_eq!((reply.member_count, reply.frozen_at_millis), (3, 11));
        assert_eq!(reply.namespace.as_slice(), &identity.namespace().0);
        assert_eq!(reply.next_after_database_id.as_slice(), &[4; 16]);
        assert!(reply.stamp.is_none(), "a census read carries no register content");
        let [dropped, pending] = reply.members.as_slice() else { panic!("two members") };
        assert_eq!((dropped.standing, dropped.pool.as_str(), dropped.writer_epoch), (proto::FenceMemberStanding::Routed as i32, "blue", 3));
        let receipt = dropped.disposal.as_ref().unwrap();
        assert_eq!((receipt.kind, receipt.unreadable_by_micros), (proto::FenceDisposalKind::Dropped as i32, Some(9)));
        assert_eq!((pending.standing, pending.disposal.is_none(), pending.disposal_pending),
            (proto::FenceMemberStanding::Unborn as i32, true, false));
        assert!(receipt.end.is_none(), "the kind of a Drop by the census says it already");
        let lost = member_end(MemberEnd::Lost { successor: DatabaseId([6; 16]) });
        assert_eq!((lost.kind, lost.successor_database_id), (proto::FenceMemberEndKind::Lost as i32, vec![6; 16]));
    }
}
