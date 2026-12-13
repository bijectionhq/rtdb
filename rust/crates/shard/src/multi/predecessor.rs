//! Resolves the authenticated predecessor of a placed restore (SHARD-v2 R60 §4, L6).

use std::sync::Arc;

use rtdb_format::log_record::shard::ShardId;
use rtdb_unit_store::receipt_seals::restore_marker;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
};
use rtdb_writer::{flush::Publication, runtime::LifecycleStream};

use crate::SegmentHomeLog;

enum RestoreEvidence {
    Folded {
        marker: Option<Version>,
        birth_succession: Option<Version>,
    },
    Publication {
        marker: Version,
        authenticated: bool,
    },
}

enum PredecessorDecision {
    Authenticate(Version),
    Republish(Version),
    Adopt(Option<Version>),
}

impl PredecessorDecision {
    fn decide(restore: RestoreEvidence) -> Self {
        match restore {
            RestoreEvidence::Folded {
                marker,
                birth_succession,
            } if marker == birth_succession => Self::Adopt(marker),
            RestoreEvidence::Folded { marker: None, .. } => Self::Adopt(None),
            RestoreEvidence::Folded {
                marker: Some(marker),
                ..
            } => Self::Authenticate(marker),
            RestoreEvidence::Publication {
                marker,
                authenticated: true,
            } => Self::Adopt(Some(marker)),
            RestoreEvidence::Publication {
                marker,
                authenticated: false,
            } => Self::Republish(marker),
        }
    }
}

pub(super) async fn resolve(
    core: &mut dyn LifecycleStream,
    head: rtdb_fold_persisted::head::HeadState,
    log: Arc<SegmentHomeLog>,
    publication: &Publication,
) -> Result<Option<Version>> {
    let mut decision = PredecessorDecision::decide(RestoreEvidence::Folded {
        marker: head.meta.last_restore_marker(),
        birth_succession: head.meta.birth_succession(),
    });
    let db = core.seated_log().map(|log| log.db.clone());
    let domain = core.domain().to_owned();
    let store = publication.store.as_ref();
    loop {
        match decision {
            PredecessorDecision::Adopt(marker) => return Ok(marker),
            PredecessorDecision::Authenticate(marker) => {
                let db = db.as_ref().ok_or_else(rtdb_log::no_writer)?;
                let authenticated = restore_marker(store, &domain, db, marker, &rtdb_shard_proof::PlacedFrameFacts).await?.is_some();
                decision = PredecessorDecision::decide(RestoreEvidence::Publication {
                    marker,
                    authenticated,
                });
            }
            PredecessorDecision::Republish(marker) => {
                let db = db.as_ref().ok_or_else(rtdb_log::no_writer)?;
                republish(core, &log, marker).await?;
                return restore_marker(store, &domain, db, marker, &rtdb_shard_proof::PlacedFrameFacts)
                    .await?
                    .map(|_| Some(marker))
                    .ok_or_else(|| unresolved(marker));
            }
        }
    }
}

async fn republish(core: &mut dyn LifecycleStream, log: &SegmentHomeLog, marker: Version) -> Result<()> {
    let mut lsn = None;
    for frame in crate::own_tail(
        log,
        ShardId::HOME,
        Version(marker.0.saturating_sub(1)),
        marker,
    )
    .await?
    {
        if frame.version == marker
            && frame
                .sections
                .decode_section::<rtdb_history::lineage::Restored>()?
                .is_some()
        {
            lsn = Some(frame.lsn);
        }
    }
    core.publish_restore_marker(lsn.ok_or_else(|| unresolved(marker))?)
        .await
}

fn unresolved(marker: Version) -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_PREDECESSOR,
        "The newest restore home folded resolves to no authenticated Restored opening at its own home LSN")
        .with_context("marker", marker.0.into())
}
