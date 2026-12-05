use bytes::Bytes;
use rtdb_cell::head_evidence::{ConfirmedHead, ConfirmedKind, NameGone, ParkedEvidence};

use crate::protocol::{Outcome, gone, proto::{self, head_evidence::Head as Kind, refusal::{Gone, GoneCause, Reason, Rescope}}};
use crate::protocol::seal_evidence::{fence_backed, seal_evidence};

pub fn confirmed(database_id: Bytes, pool: &str, cell: &str, head: ConfirmedHead) -> Outcome<proto::HeadEvidence> {
    let cut = proto::Cut { database_id: database_id.clone(), position: head.position, time_micros: head.time_micros };
    let kind = match head.kind {
        ConfirmedKind::Awake(genesis) => Kind::Awake(proto::AwakeHead {
            sealed: Some(seal_evidence(&genesis, None, proto::SealKind::Covering)),
        }),
        ConfirmedKind::Parked { through, chain, root, basis, last_masking, evidence } => {
            use proto::parked_head::Evidence;
            Kind::Parked(proto::ParkedHead {
                through, chain: Bytes::copy_from_slice(&chain), root, basis: basis_bytes(&basis), last_masking,
                evidence: evidence.map(|evidence| match evidence {
                    ParkedEvidence::Exact(kept) => Evidence::Exact(seal_evidence(&kept.genesis, kept.seal.as_ref(), proto::SealKind::Exact)),
                    ParkedEvidence::FenceBacked(fenced) => Evidence::FenceBacked(fence_backed(fenced)),
                }),
            })
        }
        ConfirmedKind::Retired => return Err(Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut) })),
    };
    let scope = proto::ServingScope::placed(
        proto::ScopeRef { database_id: database_id.clone(), writer_epoch: head.writer_epoch }, pool, cell,
    );
    Ok(proto::HeadEvidence {
        database_id, version: head.version, head: Some(kind), scope: Some(scope), cut: Some(cut),
        frame_digest: head.frame_digest.map(|digest| Bytes::copy_from_slice(&digest)),
    })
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
