//! The typed evidence codec used by hosted and embedded purge callers.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use proto::purge_receipt::{DurableSettlement as WireSettlement, MemberSettlement, member_settlement::Discharge};
use rtdb_domain::key_home::KeyHomeKind;
use rtdb_index::kept_total::KeptTotalIdentity;
use rtdb_typed::purge::{DestroyedLostRegion, DurableSettlement, FramesHeld, LogHold, MemberDischarge, PurgeEvidence, PurgeOutcome, Retirement, StoreSurface, SurfaceLine, SurfaceState};
use rtdb_value::{coord::{Cut, DatabaseId, TimedCut}, id::TableRef, timestamp::Timestamp};
use tonic::Status;

use crate::{data::v1 as proto, status::{field_refused, invalid_request_status}, told::field::present};

/// Encode the receipt payload for an admitting adapter or an embedded database.
pub fn to_wire(outcome: &PurgeOutcome) -> proto::PurgeReceipt {
    let PurgeOutcome { observed, target, erase_by, evidence, .. } = outcome;
    use proto::surface_purge::Status;
    let surfaces = evidence.surfaces.iter().map(|line| proto::SurfacePurge {
        surface: match line.surface {
            StoreSurface::Pages => proto::PurgeSurface::Pages,
            StoreSurface::Log => proto::PurgeSurface::Log,
            StoreSurface::Objects => proto::PurgeSurface::Objects,
            StoreSurface::Backups => proto::PurgeSurface::Backups,
            StoreSurface::Derived => proto::PurgeSurface::Derived,
            StoreSurface::IndexSections => proto::PurgeSurface::IndexSections,
            StoreSurface::IndexHead => proto::PurgeSurface::IndexHead,
            StoreSurface::IndexRouters => proto::PurgeSurface::IndexRouters,
            StoreSurface::Replica => proto::PurgeSurface::Replica,
        } as i32,
        status: Some(match line.state {
            SurfaceState::Pending => Status::Pending(proto::Empty {}),
            SurfaceState::Deleted => Status::Deleted(proto::Empty {}),
            SurfaceState::Punctured => Status::Punctured(proto::Empty {}),
        }),
        deleted_count: line.deleted,
        punctured_count: line.punctured,
        digest: bytes::Bytes::copy_from_slice(&line.digest),
        settled_micros: line.settled.map(|at| at.0),
    }).collect();
    proto::PurgeReceipt {
        erasure: Bytes::copy_from_slice(&outcome.erasure),
        erased: Some(proto::Cut {
            database_id: Bytes::copy_from_slice(&outcome.erased.basis.database_id()),
            position: Some(outcome.erased.basis.position()),
            time_micros: Some(outcome.erased.system_time.0),
        }),
        requested_micros: outcome.requested_at.map(|at| at.0),
        purged_micros: observed.0,
        target_micros: target.0,
        deadline_micros: erase_by.0,
        surfaces,
        key_posture: bytes::Bytes::copy_from_slice(&evidence.key_posture),
        databases: evidence.databases.iter().map(|id| bytes::Bytes::copy_from_slice(&id.0)).collect(),
        held: Some(evidence.held),
        audit: bytes::Bytes::copy_from_slice(&evidence.audit),
        seal: bytes::Bytes::new(),
        kept_totals: evidence.kept_totals.iter().map(|total| proto::purge_receipt::KeptTotal {
            database_id: bytes::Bytes::copy_from_slice(&total.database),
            table: Some(proto::Table { schema: total.table.schema.clone(), name: total.table.table.clone() }),
            index: total.index.clone(),
            generation: total.generation,
            projection: bytes::Bytes::copy_from_slice(&total.projection),
        }).collect(),
        durable_settlement: evidence.durable_settlement.as_ref().map(|settlement| WireSettlement {
            members: settlement.members.iter().map(|(database, discharge)| MemberSettlement {
                database_id: Bytes::copy_from_slice(&database.0),
                erase_position: outcome.erased.basis.position(),
                discharge: Some(match *discharge {
                    MemberDischarge::RewrittenAt(at) => Discharge::RewrittenAt(at),
                    MemberDischarge::ClearAt(at) => Discharge::ClearAt(at),
                    MemberDischarge::Disposed { at, end } => Discharge::Disposed(proto::purge_receipt::Disposal { at, end }),
                    MemberDischarge::CoveredThrough(through) => Discharge::CoveredThrough(through),
                }),
            }).collect(),
            key_shredded_positions: settlement.key_shredded_positions.iter().copied().collect(),
        }),
        family_mask_digest: evidence.family_mask_digest.map_or_else(Bytes::new, |digest| Bytes::copy_from_slice(&digest)),
        retired: evidence.retired.map(|retired| proto::purge_receipt::Retirement {
            floor: retired.floor,
            digest: Bytes::copy_from_slice(&retired.digest),
        }),
        log_holds: evidence.log_holds.iter().map(|hold| proto::purge_receipt::LogHold {
            database_id: Bytes::copy_from_slice(&hold.database.0),
            reason: hold_reason(hold.held) as i32,
            since_micros: hold.since.map(|at| at.0),
        }).collect(),
        lost_regions: evidence.lost_regions.iter().map(|lost| proto::purge_receipt::LostRegion {
            cell: lost.cell.clone(),
            region: lost.region.clone(),
            loss_operation_id: Bytes::copy_from_slice(&lost.loss),
            recorded_micros: lost.recorded_at.0,
            statement_digest: Bytes::copy_from_slice(&lost.statement),
        }).collect(),
        key_home: match evidence.key_home {
            None => proto::KeyHomeKind::Unspecified,
            Some(KeyHomeKind::AttestedBuckets) => proto::KeyHomeKind::AttestedBuckets,
            Some(KeyHomeKind::LocalFiles) => proto::KeyHomeKind::LocalFiles,
        } as i32,
    }
}

fn hold_reason(held: FramesHeld) -> proto::LogHoldReason {
    match held {
        FramesHeld::Unlogged => proto::LogHoldReason::Unlogged,
        FramesHeld::Unreviewed => proto::LogHoldReason::Unreviewed,
        FramesHeld::Unrewritten => proto::LogHoldReason::Unrewritten,
        FramesHeld::Unpublished => proto::LogHoldReason::Unpublished,
        FramesHeld::OpenSegment => proto::LogHoldReason::OpenSegment,
        FramesHeld::Undropped => proto::LogHoldReason::Undropped,
        FramesHeld::HistoryUnread => proto::LogHoldReason::HistoryUnread,
        FramesHeld::KeyTombstone => proto::LogHoldReason::KeyTombstone,
        FramesHeld::KeyLease => proto::LogHoldReason::KeyLease,
        FramesHeld::LossUnreleased => proto::LogHoldReason::LossUnreleased,
        FramesHeld::DeclaredLoss => proto::LogHoldReason::DeclaredLoss,
    }
}

/// The holds of a pending log line: one per database, in order, each a database the receipt names. A receipt whose log
/// line settled names none.
fn log_holds_from_wire(
    holds: &[proto::purge_receipt::LogHold], surfaces: &[SurfaceLine], databases: &[DatabaseId],
) -> Result<Vec<LogHold>, Status> {
    use proto::LogHoldReason;
    let invalid = || invalid_request_status("invalid log hold in purge receipt");
    let pending = surfaces.iter().any(|line| line.surface == StoreSurface::Log && line.state == SurfaceState::Pending);
    let holds = holds.iter().map(|hold| {
        let database = DatabaseId::from_slice(&hold.database_id).filter(|database| databases.contains(database)).ok_or_else(invalid)?;
        let held = match LogHoldReason::try_from(hold.reason).map_err(|_| invalid())? {
            LogHoldReason::Unspecified => return Err(invalid()),
            LogHoldReason::Unlogged => FramesHeld::Unlogged,
            LogHoldReason::Unreviewed => FramesHeld::Unreviewed,
            LogHoldReason::Unrewritten => FramesHeld::Unrewritten,
            LogHoldReason::Unpublished => FramesHeld::Unpublished,
            LogHoldReason::OpenSegment => FramesHeld::OpenSegment,
            LogHoldReason::Undropped => FramesHeld::Undropped,
            LogHoldReason::HistoryUnread => FramesHeld::HistoryUnread,
            LogHoldReason::KeyTombstone => FramesHeld::KeyTombstone,
            LogHoldReason::KeyLease => FramesHeld::KeyLease,
            LogHoldReason::LossUnreleased => FramesHeld::LossUnreleased,
            LogHoldReason::DeclaredLoss => FramesHeld::DeclaredLoss,
        };
        Ok(LogHold { database, held, since: hold.since_micros.map(Timestamp) })
    }).collect::<Result<Vec<_>, _>>()?;
    if !holds.is_sorted_by(|before, after| before.database < after.database) || (!holds.is_empty() && !pending) {
        return Err(invalid());
    }
    Ok(holds)
}

/// Decode the typed payload of a receipt. The transport seal is verified separately by the evidence codec.
pub fn from_wire(receipt: &proto::PurgeReceipt) -> Result<PurgeOutcome, Status> {
    let invalid = || invalid_request_status("invalid purge receipt");
    let erased = receipt.erased.as_ref().ok_or_else(invalid)?.told().map_err(field_refused)?;
    let database = DatabaseId(erased.database);
    let time = erased.time_micros.ok_or_else(invalid)?;
    let erasure = rtdb_typed::submit::erasure_bytes(&receipt.erasure).ok_or_else(invalid)?;
    rtdb_typed::submit::erasure_at(erasure, rtdb_value::coord::Version(erased.position)).ok_or_else(invalid)?;
    let surfaces = receipt.surfaces.iter().map(surface_from_wire).collect::<Result<Vec<_>, _>>()?;
    let databases = receipt.databases.iter().map(|db| DatabaseId::from_slice(db).ok_or_else(invalid)).collect::<Result<Vec<_>, _>>()?;
    if databases.first() != Some(&database) {
        return Err(invalid());
    }
    let log_holds = log_holds_from_wire(&receipt.log_holds, &surfaces, &databases)?;
    let lost_regions = receipt.lost_regions.iter().map(|lost| Ok(DestroyedLostRegion {
        cell: lost.cell.clone(),
        region: lost.region.clone(),
        loss: lost.loss_operation_id.as_ref().try_into().map_err(|_| invalid())?,
        recorded_at: Timestamp(lost.recorded_micros),
        statement: lost.statement_digest.as_ref().try_into().map_err(|_| invalid())?,
    })).collect::<Result<Vec<_>, Status>>()?;
    let kept_totals = receipt.kept_totals.iter().map(|total| {
        let table = total.table.as_ref().ok_or_else(invalid)?;
        Ok(KeptTotalIdentity {
            database: total.database_id.as_ref().try_into().map_err(|_| invalid())?,
            table: TableRef::new(&table.schema, &table.name),
            index: total.index.clone(),
            generation: total.generation,
            projection: total.projection.as_ref().try_into().map_err(|_| invalid())?,
        })
    }).collect::<Result<_, Status>>()?;
    let durable_settlement = receipt.durable_settlement.as_ref()
        .map(|wire| settlement_from_wire(wire, erased.position, database, &databases)).transpose()?;
    let outcome = PurgeOutcome {
        erasure,
        erased: TimedCut { basis: Cut::new(database.0, erased.position), system_time: Timestamp(time) },
        requested_at: receipt.requested_micros.map(Timestamp),
        observed: Timestamp(receipt.purged_micros),
        target: Timestamp(receipt.target_micros),
        erase_by: Timestamp(receipt.deadline_micros),
        evidence: PurgeEvidence {
            surfaces,
            key_posture: receipt.key_posture.as_ref().try_into().map_err(|_| invalid())?,
            databases,
            held: present("receipt.held", receipt.held).map_err(field_refused)?,
            audit: receipt.audit.as_ref().try_into().map_err(|_| invalid())?,
            kept_totals,
            durable_settlement,
            log_holds,
            lost_regions,
            key_home: match proto::KeyHomeKind::try_from(receipt.key_home).map_err(|_| invalid())? {
                proto::KeyHomeKind::Unspecified => None,
                proto::KeyHomeKind::AttestedBuckets => Some(KeyHomeKind::AttestedBuckets),
                proto::KeyHomeKind::LocalFiles => Some(KeyHomeKind::LocalFiles),
            },
            family_mask_digest: if receipt.family_mask_digest.is_empty() { None } else {
                Some(receipt.family_mask_digest.as_ref().try_into().map_err(|_| invalid())?)
            },
            retired: match &receipt.retired {
                Some(retired) if erased.position < retired.floor => Some(Retirement {
                    floor: retired.floor,
                    digest: retired.digest.as_ref().try_into().map_err(|_| invalid())?,
                }),
                Some(_) => return Err(invalid()),
                None => None,
            },
        },
    };
    if !outcome.evidence.well_formed() || outcome.observed < outcome.erased.system_time
        || outcome.requested_at.is_some_and(|requested| requested > outcome.erased.system_time)
        || outcome.evidence.surfaces.iter().any(|line| line.settled.is_some_and(|at| at > outcome.observed))
        || outcome.evidence.lost_regions.iter().any(|lost| lost.recorded_at > outcome.observed)
    {
        return Err(invalid());
    }
    Ok(outcome)
}

fn settlement_from_wire(
    wire: &WireSettlement, erased: u64, issuer: DatabaseId, databases: &[DatabaseId],
) -> Result<DurableSettlement, Status> {
    let invalid = || invalid_request_status("invalid durable settlement in purge receipt");
    let mut members = BTreeMap::new();
    if !wire.key_shredded_positions.is_sorted_by(|before, after| before < after)
        || !wire.members.is_sorted_by(|before, after| before.database_id < after.database_id)
    {
        return Err(invalid());
    }
    let databases: BTreeSet<_> = databases.iter().copied().collect();
    for member in &wire.members {
        let database = DatabaseId::from_slice(&member.database_id).ok_or_else(invalid)?;
        if member.erase_position != erased || !databases.contains(&database) {
            return Err(invalid());
        }
        let discharge = match member.discharge.as_ref().ok_or_else(invalid)? {
            &Discharge::RewrittenAt(at) => MemberDischarge::RewrittenAt(at),
            &Discharge::ClearAt(at) => MemberDischarge::ClearAt(at),
            Discharge::Disposed(disposal) => MemberDischarge::Disposed { at: disposal.at, end: disposal.end },
            &Discharge::CoveredThrough(through) => MemberDischarge::CoveredThrough(through),
        };
        members.insert(database, discharge);
    }
    let settlement = DurableSettlement { members, key_shredded_positions: wire.key_shredded_positions.iter().copied().collect() };
    settlement.settles(issuer, erased).then_some(settlement).ok_or_else(invalid)
}

fn surface_from_wire(line: &proto::SurfacePurge) -> Result<SurfaceLine, Status> {
    use proto::{PurgeSurface, surface_purge::Status as WireState};
    let invalid = || invalid_request_status("invalid store surface in purge receipt");
    let surface = match PurgeSurface::try_from(line.surface).map_err(|_| invalid())? {
        PurgeSurface::Pages => StoreSurface::Pages,
        PurgeSurface::Log => StoreSurface::Log,
        PurgeSurface::Objects => StoreSurface::Objects,
        PurgeSurface::Backups => StoreSurface::Backups,
        PurgeSurface::Derived => StoreSurface::Derived,
        PurgeSurface::IndexSections => StoreSurface::IndexSections,
        PurgeSurface::IndexHead => StoreSurface::IndexHead,
        PurgeSurface::IndexRouters => StoreSurface::IndexRouters,
        PurgeSurface::Replica => StoreSurface::Replica,
        PurgeSurface::Unspecified => return Err(invalid()),
    };
    let state = match line.status.as_ref().ok_or_else(invalid)? {
        WireState::Pending(_) => SurfaceState::Pending,
        WireState::Deleted(_) => SurfaceState::Deleted,
        WireState::Punctured(_) => SurfaceState::Punctured,
    };
    Ok(SurfaceLine {
        surface, state, deleted: line.deleted_count, punctured: line.punctured_count,
        digest: line.digest.as_ref().try_into().map_err(|_| invalid())?,
        settled: line.settled_micros.map(Timestamp),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_purge_line_refuses_reserved_surfaces() {
        let mut line = proto::SurfacePurge {
            surface: proto::PurgeSurface::Pages as i32,
            status: Some(proto::surface_purge::Status::Deleted(proto::Empty {})),
            deleted_count: 1,
            punctured_count: 0,
            digest: Bytes::from_static(&[0; 32]),
            settled_micros: Some(1),
        };
        assert!(surface_from_wire(&line).is_ok());
        for surface in 6..=11 {
            line.surface = surface;
            assert!(surface_from_wire(&line).is_err(), "surface {surface}");
        }
    }

    /// P6-10-log-hold-reason: every reason survives the wire, and a settled log line refuses to carry one.
    #[test]
    fn a_log_hold_round_trips_only_beside_a_pending_log_line() {
        let [root, child] = [1, 2].map(|id| DatabaseId([id; 16]));
        let log = |state| [SurfaceLine { surface: StoreSurface::Log, state, deleted: 0, punctured: 0, digest: [0; 32], settled: None }];
        let wire = |database: DatabaseId, held| proto::purge_receipt::LogHold {
            database_id: Bytes::copy_from_slice(&database.0), reason: hold_reason(held) as i32, since_micros: Some(5),
        };
        let held = [
            FramesHeld::Unlogged,
            FramesHeld::Unreviewed,
            FramesHeld::Unrewritten,
            FramesHeld::Unpublished,
            FramesHeld::OpenSegment,
            FramesHeld::Undropped,
            FramesHeld::HistoryUnread,
            FramesHeld::KeyTombstone,
            FramesHeld::KeyLease,
            FramesHeld::LossUnreleased,
            FramesHeld::DeclaredLoss,
        ];
        for held in held {
            let expected = LogHold { database: root, held, since: Some(Timestamp(5)) };
            assert_eq!(log_holds_from_wire(&[wire(root, held)], &log(SurfaceState::Pending), &[root]).unwrap(), [expected]);
            assert!(log_holds_from_wire(&[wire(root, held)], &log(SurfaceState::Punctured), &[root]).is_err());
        }
        let [first, second] = [root, child].map(|database| wire(database, FramesHeld::HistoryUnread));
        let pending = log(SurfaceState::Pending);
        assert!(log_holds_from_wire(&[first.clone(), second.clone()], &pending, &[root, child]).is_ok());
        assert!(log_holds_from_wire(&[second.clone(), first.clone()], &pending, &[root, child]).is_err(), "out of order");
        assert!(log_holds_from_wire(&[first.clone(), first.clone()], &pending, &[root, child]).is_err(), "named twice");
        assert!(log_holds_from_wire(&[second], &pending, &[root]).is_err(), "a database the receipt does not name");
        let unspecified = proto::purge_receipt::LogHold { reason: 0, ..first };
        assert!(log_holds_from_wire(&[unspecified], &pending, &[root]).is_err());
    }

    #[test]
    fn a_purge_line_refuses_held_and_forwarded_wire_statuses() {
        use prost::Message;

        let mut line = proto::SurfacePurge {
            surface: proto::PurgeSurface::Pages as i32,
            status: Some(proto::surface_purge::Status::Deleted(proto::Empty {})),
            deleted_count: 1,
            punctured_count: 0,
            digest: Bytes::from_static(&[0; 32]),
            settled_micros: Some(1),
        };
        assert!(surface_from_wire(&line).is_ok());

        line.status = None;
        let base = line.encode_to_vec();
        for field in [5, 6] {
            let mut encoded = base.clone();
            encoded.extend([(field << 3) | 2, 0]);
            let decoded = proto::SurfacePurge::decode(encoded.as_slice()).unwrap();
            assert!(surface_from_wire(&decoded).is_err(), "status field {field}");
        }
    }

    #[test]
    fn embedded_purge_evidence_round_trips_through_the_adapter_codec() {
        use prost::Message;
        use rtdb_typed_memory::memory::MemoryDatabase;
        use rtdb_typed::{
            model::{TableDef, TableName},
            purge::ErasureState,
            submit::{EraseUnits, Evidence, Mutation, Submit},
        };
        use rtdb_value::{coord::LogId, labels::DecisionVisibility};

        let root = DatabaseId([6; 16]);
        let mut db = MemoryDatabase::create(root.0, [8; 32]);
        let table = TableName::new("app", "records").unwrap();
        let submit = |db: &mut MemoryDatabase, time: u8, ops| {
            let request = Submit {
                fence_lineage: None, blinding: None,
                database_id: LogId::of(root).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([time.max(1); 16]).unwrap(),
                guards: Vec::new(), alternative: None, within: None, ops,
            };
            db.submit(&request, [9; 32], &DecisionVisibility::unrestricted(), Timestamp(i64::from(time))).unwrap()
        };
        submit(&mut db, 1, vec![Mutation::Define(TableDef {
            table, columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: false,
            place_by: None,
            domain: None,
        })]);
        // The embedded engine keeps the key of a row until a reclaim, so this erase reaches no row.
        let Evidence::Applied { erasures, .. } = submit(&mut db, 2, vec![Mutation::Erase(EraseUnits {
            units: [b"private-unit".to_vec()].into(), permit: [9; 32], hold: None,
            requested_at: None,
        })]) else { panic!("applied erase") };
        let erasure = erasures[0];
        let ErasureState::Purged { erased, requested_at, observed, target, erase_by, evidence } = db.erase_status(&erasure).unwrap()
            else { panic!("purged embedded erase") };
        let expected = PurgeOutcome { erasure, erased, requested_at, observed, target, erase_by, evidence };
        assert_eq!(expected.erased, db.cut());
        assert_eq!(expected.evidence.databases, [root]);
        assert!(expected.evidence.surfaces.iter().all(|line| line.state == SurfaceState::Deleted));
        let wire = proto::PurgeReceipt::decode(to_wire(&expected).encode_to_vec().as_slice()).unwrap();
        assert!(wire.durable_settlement.is_none());
        assert_eq!(from_wire(&wire).unwrap(), expected);
    }

    #[test]
    fn a_purge_receipt_carries_every_surface_its_bounds_and_the_family_root_first() {
        let (root, child, retired, clear) = (DatabaseId([1; 16]), DatabaseId([2; 16]), DatabaseId([3; 16]), DatabaseId([4; 16]));
        let line = |surface: StoreSurface, state: SurfaceState, deleted: u64, punctured: u64| {
            let settled = (state != SurfaceState::Pending).then_some(Timestamp(650));
            SurfaceLine { surface, state, deleted, punctured, digest: [surface as u8; 32], settled }
        };
        let evidence = PurgeEvidence {
            surfaces: vec![
                line(StoreSurface::Pages, SurfaceState::Deleted, 3, 0),
                line(StoreSurface::Log, SurfaceState::Punctured, 0, 2),
                line(StoreSurface::Objects, SurfaceState::Pending, 0, 4),
                line(StoreSurface::Backups, SurfaceState::Pending, 2, 0),
                line(StoreSurface::Replica, SurfaceState::Pending, 0, 4),
                line(StoreSurface::Derived, SurfaceState::Deleted, 1, 0),
                line(StoreSurface::IndexSections, SurfaceState::Deleted, 2, 0),
                line(StoreSurface::IndexHead, SurfaceState::Deleted, 0, 0),
                line(StoreSurface::IndexRouters, SurfaceState::Deleted, 1, 0),
            ],
            key_posture: [5; 32],
            databases: vec![root, child, retired, clear],
            held: 0,
            audit: [6; 32],
            kept_totals: [rtdb_index::kept_total::KeptTotalIdentity {
                database: child.0, table: rtdb_value::id::TableRef::new("app", "events"),
                index: "events_by_place".into(), generation: 3, projection: [7; 32],
            }].into(),
            family_mask_digest: Some([8; 32]),
            log_holds: Vec::new(),
            lost_regions: vec![DestroyedLostRegion {
                cell: "east-cell".into(), region: "east".into(), loss: [4; 16], recorded_at: Timestamp(880), statement: [6; 32],
            }],
            key_home: Some(KeyHomeKind::LocalFiles),
            retired: Some(Retirement { floor: 16, digest: [9; 32] }),
            durable_settlement: Some(DurableSettlement {
                members: [
                    (root, MemberDischarge::CoveredThrough(14)),
                    (child, MemberDischarge::RewrittenAt(12)),
                    (retired, MemberDischarge::Disposed { at: 13, end: 8 }),
                    (clear, MemberDischarge::ClearAt(11)),
                ].into(),
                key_shredded_positions: [10, 11, 12, 13].into(),
            }),
        };
        let erased = proto::Cut { database_id: bytes::Bytes::copy_from_slice(&root.0), position: Some(10), time_micros: Some(51) };
        let outcome = PurgeOutcome {
            erasure: rtdb_typed::submit::erasure_id(rtdb_value::coord::Version(10), 0),
            erased: TimedCut { basis: Cut::new(root.0, 10), system_time: Timestamp(51) },
            requested_at: Some(Timestamp(40)), observed: Timestamp(900), target: Timestamp(700), erase_by: Timestamp(800), evidence,
        };
        let receipt = to_wire(&outcome);
        assert_eq!(from_wire(&receipt).unwrap(), outcome);
        assert_eq!(outcome.evidence.record_at(), None);
        let mut foreseen = receipt.clone();
        foreseen.requested_micros = Some(52);
        assert!(from_wire(&foreseen).is_err(), "nobody asks for an erasure after its commit");
        let mut twice = receipt.clone();
        twice.lost_regions.push(receipt.lost_regions[0].clone());
        assert!(from_wire(&twice).is_err(), "one loss is named once");
        let mut undated = receipt.clone();
        undated.lost_regions[0].recorded_micros = 901;
        assert!(from_wire(&undated).is_err(), "a receipt is not dated before the region was stated destroyed");
        let mut stripped = receipt.clone();
        stripped.durable_settlement = None;
        assert!(from_wire(&stripped).is_err());
        let mut omitted = receipt.clone();
        omitted.surfaces.remove(3);
        assert!(from_wire(&omitted).is_err());
        let mut malformed = receipt.clone();
        malformed.surfaces[3].settled_micros = Some(650);
        assert!(from_wire(&malformed).is_err());
        let mut at_floor = receipt.clone();
        at_floor.retired.as_mut().unwrap().floor = 10;
        assert!(from_wire(&at_floor).is_err());
        let mut truncated_digest = receipt.clone();
        truncated_digest.retired.as_mut().unwrap().digest = Bytes::from_static(&[9; 31]);
        assert!(from_wire(&truncated_digest).is_err());
        let mut incomplete = receipt.clone();
        incomplete.durable_settlement.as_mut().unwrap().key_shredded_positions.pop();
        assert!(from_wire(&incomplete).is_err());
        let mut wrong_erase = receipt.clone();
        wrong_erase.durable_settlement.as_mut().unwrap().members[1].erase_position += 1;
        assert!(from_wire(&wrong_erase).is_err());
        assert_eq!((receipt.erased, receipt.purged_micros, receipt.target_micros, receipt.deadline_micros), (Some(erased), 900, 700, 800));
        let surfaces: Vec<_> = receipt.surfaces.iter().map(|line| line.surface).collect();
        assert_eq!(surfaces, [proto::PurgeSurface::Pages, proto::PurgeSurface::Log, proto::PurgeSurface::Objects,
            proto::PurgeSurface::Backups, proto::PurgeSurface::Replica, proto::PurgeSurface::Derived, proto::PurgeSurface::IndexSections,
            proto::PurgeSurface::IndexHead, proto::PurgeSurface::IndexRouters].map(|surface| surface as i32));
        assert!(receipt.surfaces.iter().all(|line| line.digest.len() == 32));
        let settled: Vec<_> = receipt.surfaces.iter().map(|line| line.settled_micros).collect();
        assert_eq!(settled, [Some(650), Some(650), None, None, None, Some(650), Some(650), Some(650), Some(650)], "a pending surface has not settled");
        assert_eq!(receipt.surfaces[3].deleted_count, 2, "the backups line counts the pins the erase reached");
        assert!(matches!(receipt.surfaces[0].status, Some(proto::surface_purge::Status::Deleted(_))));
        assert!(matches!(receipt.surfaces[1].status, Some(proto::surface_purge::Status::Punctured(_))));
        assert!(matches!(receipt.surfaces[2].status, Some(proto::surface_purge::Status::Pending(_))));
        assert_eq!((receipt.surfaces[0].deleted_count, receipt.surfaces[2].punctured_count), (3, 4));
        assert_eq!(receipt.databases, [root, child, retired, clear].map(|database| Bytes::copy_from_slice(&database.0)));
        assert_eq!((receipt.key_posture.len(), receipt.audit.len(), receipt.held), (32, 32, Some(0)));
        let uncounted = proto::PurgeReceipt { held: None, ..receipt.clone() };
        assert_eq!(from_wire(&uncounted).unwrap_err().message(), "receipt.held is missing", "an unknown number is not none");
        assert_eq!(receipt.kept_totals, [proto::purge_receipt::KeptTotal {
            database_id: bytes::Bytes::copy_from_slice(&child.0), table: Some(proto::Table { schema: "app".into(), name: "events".into() }),
            index: "events_by_place".into(), generation: 3, projection: bytes::Bytes::from_static(&[7; 32]),
        }]);
        assert!(receipt.seal.is_empty(), "the receipt is sealed by the writer call, under its pool signer");
    }
}
