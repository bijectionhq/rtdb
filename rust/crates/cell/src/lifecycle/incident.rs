//! Reads, from one checked head, where its history left the segment of a recorded equivocation.
//!
//! Every answer comes from evidence the head itself carries: the predecessor fence of a `Hot` genesis, or the checkpoint
//! of a `Cold` one. A head that names the disputed segment, or whose direct predecessor is another segment, proves
//! nothing, and nothing proven quarantines ([`excludes_dispute`] answers `false`).

use logkeeper_contract::{BatchSeal, Head, EvidenceVerifier, Refusal, RootBasis, SegmentGenesis};
use rtdb_cell_records::records::QuarantineEvidenceRecord;
use rtdb_log::segment_continuity::SegmentContinuation as _;
use rtdb_store::register::Db;

use super::dispute::{Batch, Dispute, HistoryEnd, excludes};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod incident_step;

/// The certified end at which `head`'s history left `disputed`, if its direct predecessor is that segment.
fn left_at(head: &Head, disputed: &SegmentGenesis, verifier: &dyn EvidenceVerifier) -> Option<HistoryEnd> {
    match head {
        Head::Hot { genesis, .. } => genesis
            .continuation_of(disputed, None, Some(verifier))
            .ok()
            .map(|end| HistoryEnd { last: end.last.0, chain: end.chain }),
        Head::Cold(image) => match &image.basis {
            RootBasis::Checkpoint(checkpoint)
                if incident_step::parks_segment(
                    checkpoint.genesis() == &disputed.header(), checkpoint.db.same_database(&disputed.db),
                    checkpoint.through.0, image.cut.through.0, checkpoint.chain == image.cut.chain,
                ) && checkpoint.verify_evidence(verifier).is_ok() =>
            {
                Some(HistoryEnd { last: image.cut.through.0, chain: image.cut.chain })
            }
            _ => None,
        },
        Head::End { .. } => None,
    }
}

fn batch(seal: &BatchSeal) -> Batch {
    Batch {
        previous: HistoryEnd { last: seal.previous_last.0, chain: seal.previous },
        end: HistoryEnd { last: seal.last.0, chain: seal.chain },
    }
}

/// Whether `head` proves that its history holds no batch of the incident's held history. Evidence that does not decode
/// proves nothing.
pub(super) fn excludes_dispute(head: &Head, incident: &QuarantineEvidenceRecord, verifier: &dyn EvidenceVerifier) -> bool {
    let Some(disputed) = SegmentGenesis::decode(&incident.genesis) else { return false };
    let Some(sent) = BatchSeal::decode(&incident.sent) else { return false };
    let read = incident.held.as_ref().and_then(|held| BatchSeal::decode(held)).map(|held| batch(&held));
    let Some(held) = incident_step::recorded(incident.held.is_some(), read) else { return false };
    incident_step::proves(left_at(head, &disputed, verifier).map(|left| excludes(&left, &Dispute { held, sent: batch(&sent) })))
}

/// Whether `head`'s history continues `disputed` exactly at `held`, by the certificate the head carries.
pub(super) fn continues_held(
    head: &Head, disputed: &SegmentGenesis, held: &BatchSeal, verifier: &dyn EvidenceVerifier,
) -> bool {
    match head {
        Head::Hot { genesis, .. } => genesis.continuation_of(disputed, Some(held), Some(verifier)).is_ok(),
        Head::Cold(_) => left_at(head, disputed, verifier) == Some(batch(held).end),
        Head::End { .. } => false,
    }
}

/// Whether `refusal` answers a fence whose signed replies cannot lie on one history, or are not the writer's. A fence
/// that is only late, unreachable or beaten by another seal answers otherwise.
pub(crate) fn contradicts(refusal: &Refusal) -> bool {
    matches!(refusal, Refusal::InvalidFence | Refusal::Corrupted | Refusal::Equivocated { .. })
}

/// Raises an incident, at every attempt, for a takeover that the keepers of the `Hot` segment of `head` refused so. The
/// head stays unmarked: one keeper with a forged batch must not end a database. The takeover succeeds once a quorum
/// without that keeper answers.
pub(crate) fn report_contradicted_fence(db: Db, head: &Head, refusal: &Refusal) {
    let Some(segment) = head.segment() else { return };
    if contradicts(refusal) {
        tracing::error!(target: "rtdb::incident", %db, segment = %segment.id.0, ?refusal,
            "Possible key compromise: the keepers of this segment hold batches that cannot lie on one history, so no node can take the database over; find and stop the keeper that holds the rival batch");
    }
}

/// The incident lines a test raised on its own thread.
#[cfg(test)]
pub(crate) mod raised {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use tracing::field::{Field, Visit};
    use tracing::subscriber::DefaultGuard;

    #[derive(Default)]
    pub(crate) struct Raised(Mutex<Vec<BTreeMap<String, String>>>);

    impl Raised {
        /// Records every incident line of this thread until the guard drops.
        pub(crate) fn watch() -> (Arc<Self>, DefaultGuard) {
            let raised = Arc::new(Self::default());
            let guard = tracing::subscriber::set_default(Arc::clone(&raised));
            (raised, guard)
        }

        pub(crate) fn take(&self) -> Vec<BTreeMap<String, String>> { std::mem::take(&mut self.0.lock().unwrap()) }
    }

    struct Fields<'a>(&'a mut BTreeMap<String, String>);

    impl Visit for Fields<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().into(), format!("{value:?}"));
        }
    }

    impl tracing::Subscriber for Raised {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool { metadata.target() == "rtdb::incident" }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id { tracing::span::Id::from_u64(1) }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            assert_eq!(*event.metadata().level(), tracing::Level::ERROR, "an incident pages");
            let mut fields = BTreeMap::new();
            event.record(&mut Fields(&mut fields));
            self.0.lock().unwrap().push(fields);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }
}
