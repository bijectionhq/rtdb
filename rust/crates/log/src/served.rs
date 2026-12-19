//! What this process served from unended tails, and the one place it raises an incident for a claim a declared loss
//! revokes (residual R-04a of premise X-4; Logkeeper `Settlement.Frontier.served_settles`).
//!
//! A seated database serves positions of its writer's hot segment before the segment's end is recorded: the writer
//! installs what a quorum acknowledged, and a followed database's replica folds what a quorum answered. Both count
//! keepers' answers without any loss certificate, so a position served may rest on a returning, revoked store.
//! Each position served is a [`ServedClaim`] kept here ([`crate::segment_log::SeatedLog::serve`]), in Logkeeper's
//! [`ServedTail`] for the segment: one written settlement record, the segment through the highest position served, which
//! implies every lower one. The record outlives the seat that served it, since a replica dropped or a writer withdrawn
//! before the segment's end is read would otherwise take its claim with it and the revocation would raise nothing.
//!
//! Every checked head read of the database settles its tails ([`crate::checked_head`]): an open head keeps them, an end
//! with no loss keeps the claim and drops the tail, and a declared loss whose frontier is below the claim raises one
//! [`RevocationIncident`], here and nowhere else, and keeps the tail as revoked. A second settlement, or a serve from
//! the lost segment after it (a replica or writer that read past the fence), raises nothing: the revoked tail is final.
//! Revoked tails are kept for the process's life, one per lost segment served.

use std::collections::HashMap;

use logkeeper_contract::{
    Head, RevocationIncident, RevocationSink, SegmentId, ServedClaim, ServedTail, TailEnd, TailSettled,
};
use parking_lot::Mutex;
use uuid::Uuid;

/// Passive Object: the served tails of every database this process served before its segment ended, and the incidents
/// their settlements raised. One per node, given to every [`crate::PoolLog`] it builds
/// ([`crate::PoolLog::with_revocations`]) and shared by every [`crate::DatabaseLog`] they build.
#[derive(Default)]
pub struct Revocations {
    tails: Mutex<HashMap<Uuid, HashMap<SegmentId, ServedTail>>>,
    raised: Mutex<Vec<(Uuid, RevocationIncident)>>,
}

impl Revocations {
    /// Keeps `claim`, served now by a reader of `db`'s unended `segment`.
    pub fn serve(&self, db: Uuid, segment: SegmentId, claim: ServedClaim) {
        self.tails.lock().entry(db).or_default().entry(segment).or_insert_with(|| ServedTail::new(segment)).serve(claim);
    }

    /// Settles every tail of `db` by `head`, a head of `db` that has passed its check. Answers the incidents raised now,
    /// each also recorded in [`Self::raised`].
    pub fn settle(&self, db: Uuid, head: &Head) -> Vec<RevocationIncident> {
        let sink = Raise { db, raised: &self.raised };
        let mut revoked = Vec::new();
        let mut tails = self.tails.lock();
        let Some(served) = tails.get_mut(&db) else { return revoked };
        served.retain(|segment, tail| match tail.settle(TailEnd::of(*segment, head), &sink) {
            TailSettled::Open => true,
            TailSettled::Final { revoked: now } => {
                revoked.extend(now);
                tail.revoked()
            }
        });
        if served.is_empty() {
            tails.remove(&db);
        }
        revoked
    }

    /// Every incident raised so far, with its database, in the order raised: the feed the one-incident-per-revocation
    /// oracle reads.
    pub fn raised(&self) -> Vec<(Uuid, RevocationIncident)> { self.raised.lock().clone() }

    /// The tails whose segment's end no checked head has recorded yet: claims kept, none settled.
    pub fn open(&self) -> usize {
        self.tails.lock().values().flat_map(HashMap::values).filter(|tail| !tail.revoked()).count()
    }
}

/// The one sink: an incident is recorded with its database and reported once.
struct Raise<'a> {
    db: Uuid,
    raised: &'a Mutex<Vec<(Uuid, RevocationIncident)>>,
}

impl RevocationSink for Raise<'_> {
    fn raise(&self, incident: RevocationIncident) {
        tracing::error!(
            db = %self.db, segment = %incident.segment, position = incident.claim.position.0, frontier = incident.frontier.0,
            "A position this process served from an unended tail is above its declared loss's frontier: the store that answered it was revoked",
        );
        self.raised.lock().push((self.db, incident));
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{DurablePoint, EndCause, Lsn, RootBasis};

    use super::*;

    /// A database lost before its first checkpoint: the frontier is 0.
    fn lost_empty() -> Head {
        let certificate = logkeeper_contract::LossCertificate {
            segment: SegmentId(5),
            round: 1,
            members: Vec::new(),
            evidence: logkeeper_contract::LossEvidence { keepers: Vec::new(), statement: Bytes::new() },
            fences: logkeeper_contract::FenceCertificate::default(),
        };
        Head::End {
            end: Lsn(0),
            root: Some(Bytes::new()),
            chain: [0; 32],
            basis: RootBasis::Lost { durable: DurablePoint::Empty, certificate },
            cause: EndCause::Lost { successor: None },
            last_masking: Lsn(0),
        }
    }

    #[test]
    fn a_declared_loss_raises_one_incident_per_served_tail_above_its_frontier_once() {
        let revocations = Revocations::default();
        let (db, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
        for position in [1, 2, 2] {
            revocations.serve(db, SegmentId(5), ServedClaim { position: Lsn(position) });
        }
        revocations.serve(db, SegmentId(4), ServedClaim { position: Lsn(1) });
        revocations.serve(other, SegmentId(6), ServedClaim { position: Lsn(1) });
        let head = lost_empty();
        let mut raised = revocations.settle(db, &head);
        raised.sort_by_key(|incident| incident.segment);
        assert_eq!(
            raised.iter().map(|incident| (incident.segment, incident.claim.position.0)).collect::<Vec<_>>(),
            vec![(SegmentId(4), 1), (SegmentId(5), 2)],
            "one incident per served tail, naming the highest position served",
        );
        assert_eq!(revocations.raised().len(), 2);
        assert!(revocations.settle(db, &head).is_empty(), "the tail was settled: nothing is raised twice");
        revocations.serve(db, SegmentId(5), ServedClaim { position: Lsn(3) });
        assert!(revocations.settle(db, &head).is_empty(), "a serve from the lost segment after it adds nothing");
        assert_eq!(revocations.raised().len(), 2);
        assert_eq!(revocations.open(), 1, "another database's tail stays open");
    }

    #[test]
    fn a_head_still_naming_the_segment_keeps_its_claims() {
        let revocations = Revocations::default();
        let db = Uuid::from_u128(1);
        revocations.serve(db, SegmentId(5), ServedClaim { position: Lsn(3) });
        let cold = Head::Cold(logkeeper_contract::ColdImage {
            cut: logkeeper_contract::Cut { through: Lsn(3), chain: [0; 32], last_masking: Lsn(0) },
            root: Bytes::new(),
            basis: RootBasis::Empty,
        });
        assert!(revocations.settle(db, &cold).is_empty());
        assert_eq!(revocations.open(), 0, "a park keeps every claim and ends the tail");
        assert!(revocations.raised().is_empty());
    }
}
