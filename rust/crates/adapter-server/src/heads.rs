use bytes::Bytes;
use rtdb_cell::head_evidence::{ConfirmedHead, ConfirmedKind, FloorEvidence, NameGone, ParkedEvidence};

use crate::protocol::{Outcome, gone, proto::{self, head_evidence::Head as Kind, refusal::{Gone, GoneCause, Reason, Rescope}}};
use crate::protocol::seal_evidence::{birth_evidence, fence_backed, fork_birth, seal_evidence};

pub fn confirmed(database_id: Bytes, pool: &str, cell: &str, head: ConfirmedHead) -> Outcome<proto::HeadEvidence> {
    let cut = proto::Cut { database_id: database_id.clone(), position: head.position, time_micros: head.time_micros };
    let (kind, floor) = match head.kind {
        ConfirmedKind::Awake { genesis, restorable_floor } => (Kind::Awake(proto::AwakeHead {
            sealed: Some(seal_evidence(&genesis, None, proto::SealKind::Covering)),
        }), restorable_floor),
        ConfirmedKind::Parked { through, chain, root, basis, last_masking, evidence, restorable_floor } => {
            use proto::parked_head::Evidence;
            (Kind::Parked(proto::ParkedHead {
                through, chain: Bytes::copy_from_slice(&chain), root, basis: basis_bytes(&basis), last_masking,
                evidence: evidence.map(|evidence| match evidence {
                    ParkedEvidence::Exact(kept) => Evidence::Exact(seal_evidence(&kept.genesis, kept.seal.as_ref(), proto::SealKind::Exact)),
                    ParkedEvidence::FenceBacked(fenced) => Evidence::FenceBacked(fence_backed(fenced)),
                }),
            }), restorable_floor)
        }
        ConfirmedKind::Moved(pool) => return Err(name_gone(NameGone::Moved(pool))),
        ConfirmedKind::Retired => return Err(Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut) })),
    };
    let scope = proto::ServingScope::placed(
        proto::ScopeRef { database_id: database_id.clone(), writer_epoch: head.writer_epoch }, pool, cell,
    );
    let floor = floor_evidence(&database_id, floor).map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    let birth = head.birth.as_ref().map(birth_evidence).transpose().map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    let last_restore = head.last_restore.map(|restore| {
        let time_micros = (restore.cap_position > 0).then_some(restore.cap_time_micros).flatten();
        proto::LastRestoreEvidence {
            marker: Some(proto::Cut { database_id: database_id.clone(), position: restore.marker_position, time_micros }),
            cap: Some(proto::Cut { database_id: database_id.clone(), position: restore.cap_position, time_micros }),
            sealed: Some(seal_evidence(&restore.sealed.genesis, restore.sealed.seal.as_ref(), proto::SealKind::Exact)),
        }
    });
    Ok(proto::HeadEvidence {
        database_id, version: head.version, head: Some(kind), scope: Some(scope), cut: Some(cut),
        frame_digest: head.frame_digest.map(|digest| Bytes::copy_from_slice(&digest)),
        restorable_floor: Some(floor),
        birth,
        last_restore,
    })
}

fn floor_evidence(database_id: &Bytes, floor: FloorEvidence) -> rtdb_value::error::Result<proto::RestorableFloor> {
    use proto::restorable_floor::Evidence;
    let (position, time_micros, evidence) = match floor {
        FloorEvidence::Exact { floor, witness } => (
            floor.position, floor.time_micros, Evidence::Exact(seal_evidence(&witness.genesis, witness.seal.as_ref(), proto::SealKind::Exact)),
        ),
        FloorEvidence::Genesis(segment) => {
            let genesis = segment.map_or_else(proto::GenesisStart::default, |id| proto::GenesisStart {
                segment_id: Bytes::copy_from_slice(&id.0.to_be_bytes()),
                chain_base: Bytes::copy_from_slice(&logkeeper_contract::chain_base(id)),
                position: 0,
            });
            (0, None, Evidence::Genesis(genesis))
        }
        FloorEvidence::Fork(birth) => {
            let cut = birth.forked().ok_or_else(rtdb_log::seal_pack::malformed)?.cut;
            (cut.position, cut.time_micros, Evidence::ForkBirth(fork_birth(&birth)?))
        }
        FloorEvidence::DeclaredLoss { floor, proof } => {
            let evidence = declared_loss_evidence(floor.position, floor.time_micros, &proof);
            (floor.position, floor.time_micros, Evidence::DeclaredLoss(evidence))
        }
    };
    Ok(proto::RestorableFloor { cut: Some(proto::Cut { database_id: database_id.clone(), position, time_micros }), evidence: Some(evidence) })
}

pub(crate) fn declared_loss_evidence(
    position: u64, time_micros: Option<i64>, proof: &rtdb_log::applied_cut::DeclaredLossBasis,
) -> proto::DeclaredLossFloor {
    let surviving_prefix = proto::Cut {
        database_id: Bytes::copy_from_slice(&proof.predecessor), position, time_micros,
    };
    proto::DeclaredLossFloor { surviving_prefix: Some(surviving_prefix), basis: Bytes::copy_from_slice(&proof.basis) }
}

pub fn basis_bytes(basis: &logkeeper_contract::RootBasis) -> Bytes {
    let mut out = Vec::new();
    basis.put(&mut out);
    Bytes::from(out)
}

pub fn name_gone(state: NameGone) -> Reason {
    let (cause, pool, database_id, surviving_prefix) = match state {
        NameGone::Unknown => return gone(GoneCause::Unspecified),
        NameGone::Dropped => return gone(GoneCause::Dropped),
        NameGone::Moved(pool) => (GoneCause::Moved, Some(pool), None, None),
        NameGone::Rebound(db) => (GoneCause::Rebound, None, Some(Bytes::copy_from_slice(&db)), None),
        NameGone::Lost { predecessor, successor, position, time_micros } => (GoneCause::Lost, None,
            Some(Bytes::copy_from_slice(&successor)),
            Some(proto::Cut { database_id: Bytes::copy_from_slice(&predecessor), position, time_micros })),
    };
    Reason::Gone(Gone {
        cause: cause.into(), current_scope: None,
        rescope: Some(Rescope { pool, database_id, surviving_prefix }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lost_head_reply_carries_the_predecessors_surviving_prefix() {
        let Reason::Gone(gone) = name_gone(NameGone::Lost {
            predecessor: [1; 16], successor: [2; 16], position: 7, time_micros: Some(70),
        }) else { panic!("expected a Gone reply") };
        assert_eq!(gone.cause, GoneCause::Lost as i32);
        let rescope = gone.rescope.unwrap();
        assert_eq!(rescope.database_id, Some(Bytes::from_static(&[2; 16])));
        assert_eq!(rescope.surviving_prefix, Some(proto::Cut {
            database_id: Bytes::from_static(&[1; 16]), position: 7, time_micros: Some(70),
        }));
    }
}

pub mod route;
