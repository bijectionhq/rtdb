pub mod collaborators;

use bytes::Bytes;
use rtdb_cell::head_evidence::{ConfirmedHead, ConfirmedKind, FloorEvidence, NameGone, ParkedEvidence};

use crate::protocol::{Outcome, gone, proto::{self, head_evidence::Head as Kind, refusal::{Gone, GoneCause, Moved, Reason, Rescope}}};
use crate::protocol::seal_evidence::{birth_evidence, fence_backed, fork_birth, frame_evidence, last_restore_evidence, seal_evidence};

/// A confirmed head's evidence. A carried placed certificate (a fork birth's parent cut) is encoded by the installed verifier.
pub fn confirmed(
    database_id: Bytes, pool: &str, cell: &str, head: ConfirmedHead, verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
) -> Outcome<proto::HeadEvidence> {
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
        ConfirmedKind::Moved { pool, route_generation } => return Err(moved(pool, route_generation)),
        ConfirmedKind::Retired => return Err(Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut) })),
    };
    let scope = proto::ServingScope::placed(
        proto::ScopeRef { database_id: database_id.clone(), writer_epoch: head.writer_epoch }, pool, cell,
    );
    let floor = floor_evidence(&database_id, floor, verifier).map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    let birth = head.birth.as_ref().map(|birth| birth_evidence(birth, verifier)).transpose().map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    let last_restore = head.last_restore.as_ref()
        .map(|restore| last_restore_evidence(&database_id, restore))
        .transpose()
        .map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    let database = <[u8; 16]>::try_from(database_id.as_ref()).map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    let (placed_from, placement_mark) = head.placement_mark.as_ref()
        .map(|mark| rtdb_adapter_api::evidence::certificate::encode_mark(mark, database, verifier))
        .transpose().map_err(|error| crate::cell::lifecycle::refusal(&error))?.unzip();
    Ok(proto::HeadEvidence {
        database_id, version: head.version, head: Some(kind), scope: Some(scope), cut: Some(cut),
        frame_digest: head.frame_digest.map(|digest| Bytes::copy_from_slice(&digest)),
        incarnation_generation: None,
        restorable_floor: Some(floor),
        birth,
        last_restore, placed_from, placement_mark,
    })
}

pub(crate) fn floor_evidence(
    database_id: &Bytes, floor: FloorEvidence, verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
) -> rtdb_value::error::Result<proto::RestorableFloor> {
    use proto::restorable_floor::Evidence;
    let (position, time_micros, evidence, exact_frame) = match floor {
        FloorEvidence::Exact { floor, frame } => (
            floor.position, floor.time_micros,
            Evidence::Exact(seal_evidence(&frame.witness.genesis, frame.witness.seal.as_ref(), proto::SealKind::Exact)),
            Some(frame_evidence(&frame.frame)?),
        ),
        FloorEvidence::Genesis(segment) => {
            let genesis = segment.map_or_else(proto::GenesisStart::default, |id| proto::GenesisStart {
                segment_id: Bytes::copy_from_slice(&id.0.to_be_bytes()),
                chain_base: Bytes::copy_from_slice(&logkeeper_contract::chain_base(id)),
                position: 0,
            });
            (0, None, Evidence::Genesis(genesis), None)
        }
        FloorEvidence::Fork(birth) => {
            let facts = verifier.map_or(
                &rtdb_history::frame_facts::AlignedFacts as &dyn rtdb_history::frame_facts::FrameFacts,
                |verifier| verifier.frame_facts(),
            );
            let (position, time_micros) = birth.forked(facts)?
                .ok_or_else(rtdb_log::seal_pack::malformed)?
                .point()
                .map_or((0, None), |cut| (cut.cut.basis.version.0, cut.time_micros()));
            (position, time_micros, Evidence::ForkBirth(fork_birth(&birth, verifier)?), None)
        }
    };
    Ok(proto::RestorableFloor { cut: Some(proto::Cut { database_id: database_id.clone(), position, time_micros }), evidence: Some(evidence), exact_frame })
}

pub fn basis_bytes(basis: &logkeeper_contract::RootBasis) -> Bytes {
    let mut out = Vec::new();
    basis.put(&mut out);
    Bytes::from(out)
}

/// A database that moved to another pool, at that pool's route generation.
pub fn moved(pool: rtdb_cell::records::Pool, route_generation: rtdb_cell::records::RouteGeneration) -> Reason {
    Reason::Moved(Moved { pool: pool.to_string(), route_generation: route_generation.0 })
}

/// A name that no longer serves its database. A lost database's successor certificate, when carried, is encoded by the
/// installed verifier and refused typed without one.
pub fn name_gone(state: NameGone, verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>) -> Reason {
    let (cause, database_id, surviving_prefix, certificate) = match state {
        NameGone::Unknown => return gone(GoneCause::Unspecified),
        NameGone::Dropped => return gone(GoneCause::Dropped),
        NameGone::Moved { pool, route_generation } => return moved(pool, route_generation),
        NameGone::Rebound(db) => (GoneCause::Rebound, Some(Bytes::copy_from_slice(&db)), None, None),
        NameGone::Lost { predecessor, successor, position, time_micros, certificate } => {
            let certificate = match certificate.as_ref().map(|certificate| rtdb_adapter_api::evidence::certificate::encode_evidence(certificate, verifier)).transpose() {
                Ok(certificate) => certificate,
                Err(error) => return crate::cell::lifecycle::refusal(&error),
            };
            (GoneCause::Lost, Some(Bytes::copy_from_slice(&successor)),
                Some(proto::Cut { database_id: Bytes::copy_from_slice(&predecessor), position, time_micros }), certificate)
        }
    };
    Reason::Gone(Gone {
        cause: cause.into(), current_scope: None,
        rescope: Some(Rescope { database_id, surviving_prefix, certificate }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_moved_database_is_refused_moved_with_its_pool_and_route_generation() {
        let refused = name_gone(NameGone::Moved {
            pool: rtdb_store::register::Pool::new("p3"), route_generation: rtdb_cell::records::RouteGeneration(4),
        }, None);
        assert_eq!(refused, Reason::Moved(Moved { pool: "p3".into(), route_generation: 4 }));
    }

    #[test]
    fn lost_head_reply_carries_the_predecessors_surviving_prefix() {
        let Reason::Gone(gone) = name_gone(NameGone::Lost {
            predecessor: [1; 16], successor: [2; 16], position: 7, time_micros: Some(70), certificate: None,
        }, None) else { panic!("expected a Gone reply") };
        assert_eq!(gone.cause, GoneCause::Lost as i32);
        let rescope = gone.rescope.unwrap();
        assert_eq!(rescope.database_id, Some(Bytes::from_static(&[2; 16])));
        assert_eq!(rescope.surviving_prefix, Some(proto::Cut {
            database_id: Bytes::from_static(&[1; 16]), position: 7, time_micros: Some(70),
        }));
    }
}

pub mod route;
