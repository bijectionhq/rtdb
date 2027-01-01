#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod address_step;
pub mod collaborators;

use bytes::Bytes;
use rtdb_cell::head_evidence::{BindingRefusal, ConfirmedHead, ConfirmedKind, NameGone};
use rtdb_cell::floor_evidence::FloorEvidence;
use rtdb_frame_evidence::certificate::Invalid;

use crate::protocol::{Outcome, gone, proto::{self, head_evidence::Head as Kind, Moved, Reason, refusal::{Gone, GoneCause, Rescope}}};
use address_step::{Unbound, tells};
use crate::protocol::seal_evidence::{ExactFrame, FloorProof, birth_evidence, birth_of, exact_frame, fork_birth, last_restore_evidence, parked_seal, write_floor};

/// A confirmed head's evidence.
pub fn confirmed(
    database_id: Bytes, pool: &str, cell: &str, head: ConfirmedHead,
) -> Outcome<proto::HeadEvidence> {
    let cut = proto::Cut { database_id: database_id.clone(), position: Some(head.position), time_micros: head.time_micros };
    let (kind, floor) = confirmed_kind(head.kind, &cut)?;
    let scope = proto::ServingScope::placed(
        proto::ScopeRef { database_id: database_id.clone(), writer_epoch: head.writer_epoch.0 }, pool, cell,
    );
    let floor = floor_evidence(&database_id, floor).map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    let birth = head.birth.as_ref().map(birth_evidence).transpose().map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    let last_restore = head.last_restore.as_ref()
        .map(|shown| last_restore_evidence(&database_id, &shown.packet, &shown.opening))
        .transpose()
        .map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    Ok(proto::HeadEvidence {
        database_id, version: head.version, head: Some(kind), scope: Some(scope), cut: Some(cut),
        incarnation_generation: None,
        regional_seal: Bytes::new(),
        challenge: None,
        observed_at_micros: None,
        restorable_floor: Some(floor),
        birth,
        last_restore,
        ..Default::default()
    })
}

fn confirmed_kind(kind: ConfirmedKind, cut: &proto::Cut) -> Outcome<(Kind, FloorEvidence)> {
    Ok(match kind {
        ConfirmedKind::Awake { restorable_floor } => (Kind::Awake(proto::AwakeHead {}), restorable_floor),
        ConfirmedKind::Parked { through, root, sealed, restorable_floor } => (Kind::Parked(proto::ParkedHead {
            through: through.0,
            opaque_root_digest: Bytes::copy_from_slice(&root),
            evidence: sealed.as_ref().and_then(parked_seal).map(proto::parked_head::Evidence::Exact),
        }), restorable_floor),
        ConfirmedKind::Moved { pool, route_generation } => return Err(moved(pool, route_generation)),
        ConfirmedKind::Retired => return Err(Reason::CutRetired(proto::CutRetired { cut: Some(cut.clone()) })),
    })
}

pub(crate) fn floor_evidence(
    database_id: &Bytes, floor: FloorEvidence,
) -> rtdb_value::error::Result<proto::RestorableFloor> {
    let (position, time_micros, proof) = match floor {
        FloorEvidence::Exact { floor, at, packet } => {
            let ExactFrame { sealed, frame, .. } = exact_frame(&packet, at)?;
            (floor.position, floor.time_micros, FloorProof::Exact((sealed, frame)))
        }
        FloorEvidence::Genesis(_) => (0, None, FloorProof::Genesis(proto::GenesisStart::default())),
        FloorEvidence::Fork(packet) => {
            let point = birth_of(&packet)?.forked()
                .ok_or_else(|| Invalid::Malformed.anomaly())?
                .point()
                .map(|cut| (cut.cut.basis.version().0, cut.time_micros()));
            let (position, time_micros) = address_step::fork_floor(point);
            (position, time_micros, FloorProof::Fork(fork_birth(&packet)?))
        }
    };
    let (proof, exact_frame) = write_floor(proof);
    let evidence = floor_proof(proof);
    Ok(proto::RestorableFloor { cut: Some(proto::Cut { database_id: database_id.clone(), position: Some(position), time_micros }), evidence: Some(evidence), exact_frame })
}

fn floor_proof(
    proof: FloorProof<proto::SealEvidence, proto::GenesisStart, proto::ForkBirthEvidence>,
) -> proto::restorable_floor::Evidence {
    use proto::restorable_floor::Evidence;
    match proof {
        FloorProof::Exact(seal) => Evidence::Exact(seal),
        FloorProof::Genesis(genesis) => Evidence::Genesis(genesis),
        FloorProof::Fork(birth) => Evidence::ForkBirth(birth),
    }
}

/// A database that moved to another pool, at that pool's route generation.
pub fn moved(pool: rtdb_cell_registers::records::Pool, route_generation: rtdb_cell_registers::records::RouteGeneration) -> Reason {
    Reason::Moved(Moved { pool: pool.to_string(), route_generation: route_generation.0 })
}

/// A name that no longer serves its database.
pub fn name_gone(state: NameGone) -> Reason {
    let (cause, database_id, surviving_prefix) = match state {
        NameGone::Unknown | NameGone::UnderWay | NameGone::Dropped | NameGone::Ended => return plain_notice(state),
        NameGone::Moved { pool, route_generation } => return moved(pool, route_generation),
        NameGone::Rebound(db) => (GoneCause::Rebound, Some(Bytes::copy_from_slice(&db)), None),
        NameGone::Lost { predecessor, successor, surviving } => {
            let (successor, prefix) = address_step::lost_rescope(predecessor, successor, surviving);
            (GoneCause::Lost, Some(Bytes::copy_from_slice(&successor)), prefix.map(|(predecessor, cut)| proto::Cut {
                database_id: Bytes::copy_from_slice(&predecessor), position: Some(cut.position), time_micros: cut.time_micros,
            }))
        }
    };
    Reason::Gone(Gone {
        cause: cause.into(), current_scope: None,
        rescope: Some(Rescope { database_id, surviving_prefix, certificate: None }),
    })
}

/// The answer for an id that the registers bind to nothing that the caller may read. A database that the caller's grant does
/// not name is answered as an id that no database has.
pub(super) fn unbound(refusal: BindingRefusal) -> Reason {
    let (seen, state) = match refusal {
        BindingRefusal::Unauthorized => (Unbound::Ungranted, NameGone::Unknown),
        BindingRefusal::Gone(NameGone::Unknown) => (Unbound::Unknown, NameGone::Unknown),
        BindingRefusal::Gone(state) => (Unbound::Known, state),
    };
    name_gone(if tells(seen) { state } else { NameGone::Unknown })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_moved_database_is_refused_moved_with_its_pool_and_route_generation() {
        let refused = name_gone(NameGone::Moved {
            pool: rtdb_store::register::Pool::new("p3"), route_generation: rtdb_cell_registers::records::RouteGeneration(4),
        });
        assert_eq!(refused, Reason::Moved(Moved { pool: "p3".into(), route_generation: 4 }));
    }

    #[test]
    fn a_database_outside_the_grant_is_answered_as_an_unknown_id() {
        let unknown = gone(GoneCause::Unspecified);
        assert_eq!(unbound(BindingRefusal::Unauthorized), unknown);
        assert_eq!(unbound(BindingRefusal::Gone(NameGone::Unknown)), unknown);
        assert_eq!(unbound(BindingRefusal::Gone(NameGone::Dropped)), gone(GoneCause::Dropped));
        assert_eq!(unbound(BindingRefusal::Gone(NameGone::UnderWay)), Reason::Unavailable(proto::Empty {}));
    }

    #[test]
    fn lost_head_reply_carries_the_predecessors_surviving_prefix() {
        let Reason::Gone(gone) = name_gone(NameGone::Lost {
            predecessor: [1; 16], successor: [2; 16],
            surviving: Some(rtdb_cell_registers::records::SurvivingCut { position: 7, time_micros: Some(70) }),
        }) else { panic!("expected a Gone reply") };
        assert_eq!(gone.cause, GoneCause::Lost as i32);
        let rescope = gone.rescope.unwrap();
        assert_eq!(rescope.database_id, Some(Bytes::from_static(&[2; 16])));
        assert_eq!(rescope.surviving_prefix, Some(proto::Cut {
            database_id: Bytes::from_static(&[1; 16]), position: Some(7), time_micros: Some(70),
        }));
    }
}

pub mod route;

fn plain_notice(state: NameGone) -> Reason {
    address_step::gone_notice(
        matches!(state, NameGone::Unknown), matches!(state, NameGone::UnderWay), matches!(state, NameGone::Dropped),
        gone(GoneCause::Unspecified), Reason::Unavailable(proto::Empty {}), gone(GoneCause::Dropped), gone(GoneCause::Ended),
    )
}
