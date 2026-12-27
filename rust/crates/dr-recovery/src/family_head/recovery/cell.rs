//! Whole-Cell coverage and regional succession over the independent key-home witness.

pub use super::shipped::ShippedDatabaseCut;
pub use rtdb_recovery_proof::{
    cell::{DatabaseCut, ReaderGrant, WriterFence},
    verified::{FencedDatabaseCut, VerifiedCellCut},
};
use rtdb_recovery_proof::{
    cell::{AdmittedLoss, CellBarrier, CellCertificate, CellManifest, WriterGeneration, writer_fenced},
    IssuerMark,
};
use crate::family_head::recovery::{RecoveryActivation, fault};
use async_trait::async_trait;
use logkeeper_law::{DeadlineVerdict, IrreversibleDeadline, OnlineBounds};
use rtdb_value::{error::{Anomaly, Kind, NotFoundKind, Result, behind_what_stands}, timestamp::Timestamp};
use std::num::NonZeroU64;

#[async_trait]
pub trait CoverageJournal: Send + Sync {
    /// Fetch the committed, ordered census at this barrier.
    async fn barrier(&self, cell: &str, barrier: NonZeroU64) -> Result<CellBarrier>;

    /// The newest point that the witness took.
    async fn newest(&self, cell: &str) -> Result<Option<CellManifest>>;

    /// Compare the manifest with the census at its barrier and with the newest point ([`CellBarrier::point`]).
    /// Commit only when it is that pass over that point, advances it, and no loss is admitted.
    /// Return the original committed link on exact retry.
    async fn publish(&self, manifest: &CellManifest, digest: [u8; 32]) -> Result<IssuerMark>;
}

pub async fn publish_cell_cut(
    _active: &RecoveryActivation,
    cell: &str,
    barrier_id: NonZeroU64,
    shipped: Vec<ShippedDatabaseCut>,
    journal: &dyn CoverageJournal,
) -> Result<CellCertificate> {
    let barrier = journal.barrier(cell, barrier_id).await?;
    if barrier.cell != cell || barrier.barrier != barrier_id {
        return Err(fault("The witness returned another Cell barrier"));
    }
    let certified = shipped.into_iter().map(ShippedDatabaseCut::into_cut).collect();
    let manifest = barrier.point(certified, journal.newest(cell).await?.as_ref())?;
    let digest = manifest.digest()?;
    let before = journal.publish(&manifest, digest).await?;
    Ok(CellCertificate { manifest, before, successors: Vec::new() })
}

/// Admits the partner-region reader of `grant` on `now`, a fresh online keeper round, only while its grant has not ended:
/// [`reader_live`] at the grant's expiry. No host clock decides it (Phase 20 G20).
pub fn admit_reader(grant: &ReaderGrant, now: OnlineBounds) -> Result<()> {
    reader_live(grant.expires_at, now)
}

/// Keeps `done`, the result of an act the reader just completed, only if a round of `clock` begun after it still
/// admits the reader: Logkeeper's `Lease.use_precedes_end` covers an act at or before the admitting round's start, so
/// a round taken before the act only refuses early. On refusal `done` is dropped.
pub async fn keep_after<T>(grant: &ReaderGrant, clock: &dyn KeeperClock, done: T) -> Result<T> {
    admit_reader(grant, clock.round().await?)?;
    Ok(done)
}

/// Whether a reader whose grant ends at `expires_at` may read on `now`, a fresh online keeper round: Logkeeper's
/// three-valued judgement ([`IrreversibleDeadline::judge`], `logkeeper_law::judge_witness` on the round's floor
/// `earliest_end_us` and ceiling `latest_begin_us`; Lean `Logkeeper.WitnessedTime.Ops.judge`). Only `NotYet` admits:
/// every span the round admits began strictly before the expiry (`BeforeSound`), so under X-7 the read is admitted in
/// a round that truly began before the grant ended, whatever any host clock reads. `Past` refuses `KeyExpired`.
/// `Undetermined` (a round that straddles the expiry) admits nothing either, but it is not evidence that the grant
/// ended: it refuses [`ROUND_UNDETERMINED`](rtdb_keys::errors::ROUND_UNDETERMINED), and a fresh round decides. The verdict is true only at its own round
/// (`before_forget_false`), so every admission takes a fresh one ([`KeeperClock::round`]); this is the holder's half of
/// the grant as a Logkeeper `Lease` (`Lease.usable`, `use_precedes_end`). That law covers an act at or before the start
/// of the admitting round (`Lease.Independence.use_after_round_serves_late`), so each act is admitted on a round begun
/// after it completed and its result is discarded on refusal: each object read (`ScopedReader`), the regional open, the
/// exposure's image and the lineage key read. A round before an act only refuses early.
pub fn reader_live(expires_at: Timestamp, now: OnlineBounds) -> Result<()> {
    match IrreversibleDeadline::at(expires_at.0).judge(now.into_bounded_interval()) {
        DeadlineVerdict::NotYet => Ok(()),
        DeadlineVerdict::Past => Err(Anomaly::from_code(
            Kind::NotFound(NotFoundKind::KeyExpired).code(),
            "The scoped recovery reader has expired",
        )),
        DeadlineVerdict::Undetermined => Err(Anomaly::from_code(
            rtdb_keys::errors::ROUND_UNDETERMINED,
            "The keeper round straddles the recovery reader's expiry; a fresh round decides",
        )),
    }
}

/// The keepers' clock of the node that reads under a recovery grant.
#[async_trait]
pub trait KeeperClock: Send + Sync {
    /// One fresh, verified online keeper round of this Cell's clock, begun after the call began.
    async fn round(&self) -> Result<OnlineBounds>;
}

/// Keeper rounds for tests: one keeper with no clock error answers at a settable instant, so the round's floor and
/// ceiling are that instant.
#[cfg(any(test, feature = "test-support"))]
pub mod keeper_rounds {
    use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

    use logkeeper_law::{ClockBounds, OnlineBounds};
    use rtdb_value::error::Result;

    /// The round one exact keeper answers at `at`: floor `earliest_end_us` and ceiling `latest_begin_us` are both `at`.
    #[allow(clippy::expect_used, reason = "Test support: one exact keeper always gives a valid round.")]
    pub fn round_at(at: i64) -> OnlineBounds {
        let exact = ClockBounds { max_behind_us: 0, max_ahead_us: 0, max_rate_ppm: 0 };
        logkeeper_law::quorum_online_bounds(&[at], 0, 0, exact).expect("one exact keeper is a valid round")
    }

    /// A [`super::KeeperClock`] answering [`round_at`] the instant it holds.
    #[derive(Clone)]
    pub struct KeeperAt(pub Arc<AtomicI64>);

    /// A [`super::KeeperClock`] whose every round answers `step` later than the one before, from `next`.
    pub struct KeeperSteps { pub next: AtomicI64, pub step: i64 }

    #[async_trait::async_trait]
    impl super::KeeperClock for KeeperSteps {
        async fn round(&self) -> Result<OnlineBounds> {
            Ok(round_at(self.next.fetch_add(self.step, Ordering::SeqCst)))
        }
    }

    #[async_trait::async_trait]
    impl super::KeeperClock for KeeperAt {
        async fn round(&self) -> Result<OnlineBounds> {
            Ok(round_at(self.0.load(Ordering::SeqCst)))
        }
    }
}

/// Installed at the writer acknowledgement boundary as well as the surviving Control side.
/// The shared authority orders old-Cell acknowledgements against revocation, including during partitions.
#[async_trait]
pub trait WriterAuthority: Send + Sync {
    /// Admit Control's loss decision with its reader grant against the serving generation, then compare the Cell
    /// generation and the admitted loss. Revoke the source Cell for every database, including new seats and in-flight
    /// authorizations, then commit the receipt in the key-home view.
    /// The exact operation ID returns its original fence and cannot select a different intent. The same loss with a later
    /// live expiry renews the grant, before the fence and after it.
    async fn fence(&self, admitted: &AdmittedLoss) -> Result<ReaderGrant>;
}

#[async_trait]
pub trait WriterJournal: Send + Sync {
    /// Fresh quorum ReadIndex of the Cell generation and admitted operator decision.
    async fn read_generation(&self, source_cell: &str) -> Result<WriterGeneration>;

    /// Record Control's admitted loss decision and its still-live reader grant against exactly the generation the
    /// loss expects, and only if the loss names the newest certified cut. The same loss may renew its grant to a strictly
    /// later live expiry, also once its fence has settled: the fence stays as it is, and only the end of the grant moves.
    /// A retry no later than the recorded grant is applied. Any other decision is fenced.
    async fn admit_loss(&self, admitted: &AdmittedLoss) -> Result<()>;

    /// Compare the live generation and complete admitted operator decision with its still-live reader grant,
    /// then permanently retire the Cell.
    /// The witnessed receipt becomes visible to both writer checks and the Cell recovery view.
    async fn compare_and_retire(&self, receipt: &ReaderGrant) -> Result<()>;
}

pub struct JournalWriterAuthority {
    _active: std::sync::Arc<RecoveryActivation>,
    journal: std::sync::Arc<dyn WriterJournal>,
}

impl JournalWriterAuthority {
    pub fn new(active: std::sync::Arc<RecoveryActivation>, journal: std::sync::Arc<dyn WriterJournal>) -> Self {
        Self { _active: active, journal }
    }
}

#[async_trait]
impl WriterAuthority for JournalWriterAuthority {
    async fn fence(&self, admitted: &AdmittedLoss) -> Result<ReaderGrant> {
        let loss = &admitted.loss;
        // Admit the loss, or renew its reader grant to a later expiry.
        let unrecorded = |current: &WriterGeneration| current.lacks(admitted);
        let mut current = self.journal.read_generation(&loss.source_cell).await?;
        let sent = unrecorded(&current);
        if sent {
            let admission = self.journal.admit_loss(admitted).await;
            current = self.journal.read_generation(&loss.source_cell).await.map_err(Anomaly::with_prior_use_unknown)?;
            if unrecorded(&current) {
                admission.map_err(Anomaly::with_prior_use_unknown)?;
                return Err(fault("The Cell writer journal did not record its admitted loss").with_prior_use_unknown());
            }
        }
        // The admission that this call sent may stand, although another decision followed it.
        let selected = behind_what_stands(sent, current.select_fence(loss))?;
        if selected.expires_at != admitted.reader_expires_at {
            // The loss is recorded, by this call or an earlier one, and its grant was renewed since.
            return behind_what_stands(true, Err(writer_fenced()));
        }
        if matches!(current, WriterGeneration::Retired(_)) {
            return Ok(selected);
        }
        self.retire(&loss.source_cell, selected).await
    }
}

impl JournalWriterAuthority {
    /// Retires `source_cell` under `selected` and returns the receipt that the journal then holds.
    async fn retire(&self, source_cell: &str, selected: ReaderGrant) -> Result<ReaderGrant> {
        let compare = self.journal.compare_and_retire(&selected).await;
        let observed = self.journal.read_generation(source_cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        if let WriterGeneration::Retired(receipt) = observed
            && receipt.fence == selected.fence
        {
            return Ok(receipt);
        }
        compare.map_err(Anomaly::with_prior_use_unknown)?;
        Err(fault("The Cell writer journal did not return its committed fence").with_prior_use_unknown())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;

    struct Journal(Mutex<WriterGeneration>);

    #[async_trait]
    impl WriterJournal for Journal {
        async fn read_generation(&self, _: &str) -> Result<WriterGeneration> {
            Ok(match &*self.0.lock() {
                WriterGeneration::Serving { generation, admitted_loss } => {
                    WriterGeneration::Serving { generation: *generation, admitted_loss: admitted_loss.clone() }
                }
                WriterGeneration::Retired(grant) => WriterGeneration::Retired(grant.clone()),
            })
        }

        async fn admit_loss(&self, admitted: &AdmittedLoss) -> Result<()> {
            let mut state = self.0.lock();
            match &mut *state {
                WriterGeneration::Retired(grant)
                    if grant.fence.loss == admitted.loss && grant.expires_at < admitted.reader_expires_at =>
                {
                    grant.expires_at = admitted.reader_expires_at;
                    Err(fault("Renewal committed before reply loss"))
                }
                WriterGeneration::Serving { generation, admitted_loss }
                    if *generation == admitted.loss.expected_writer_generation
                        && admitted_loss.as_ref().is_none_or(|current| {
                            current.loss == admitted.loss && current.reader_expires_at < admitted.reader_expires_at
                        }) =>
                {
                    *state = WriterGeneration::Serving { generation: *generation, admitted_loss: Some(admitted.clone()) };
                    Err(fault("Admission committed before reply loss"))
                }
                WriterGeneration::Serving { admitted_loss: Some(current), .. } if current == admitted => Ok(()),
                _ => Err(writer_fenced()),
            }
        }

        async fn compare_and_retire(&self, receipt: &ReaderGrant) -> Result<()> {
            let mut state = self.0.lock();
            assert_eq!(state.select_fence(&receipt.fence.loss)?, *receipt);
            *state = WriterGeneration::Retired(receipt.clone());
            Err(fault("Fence committed before reply loss"))
        }
    }

    /// G20, tied to `Logkeeper.WitnessedTime.Ops.judge` through `judge_witness`: a reader is admitted only on `NotYet`,
    /// a round whose ceiling lies strictly before the expiry (`BeforeSound`). A round that reaches the expiry is
    /// `Past`, and a round that straddles it (floor before, ceiling at or past) is `Undetermined`: both refuse, but only
    /// `Past` says the grant ended (06's DeadlineVerdict rule: `undetermined` is never `Expired`). The
    /// straddling round is the host-clock countermodel: a node whose own clock reads below the expiry, as a slow wall
    /// clock plus its error bound did, is admitted by no keeper round that may have begun after it.
    #[test]
    fn a_recovery_reader_is_admitted_only_on_a_keeper_round_that_began_before_its_grant_ended() {
        use keeper_rounds::round_at;
        let expiry = Timestamp(500);
        assert!(reader_live(expiry, round_at(499)).is_ok());
        let expired = Kind::NotFound(NotFoundKind::KeyExpired);
        assert!(reader_live(expiry, round_at(500)).unwrap_err().is(&expired));
        assert!(reader_live(expiry, round_at(501)).unwrap_err().is(&expired));
        let straddling = logkeeper_law::quorum_online_bounds(
            &[500], 0, 0, logkeeper_law::ClockBounds { max_behind_us: 10, max_ahead_us: 10, max_rate_ppm: 0 },
        ).unwrap();
        assert!(straddling.earliest_end_us() < expiry.0 && straddling.latest_begin_us() >= expiry.0);
        let undetermined = reader_live(expiry, straddling).unwrap_err();
        assert_eq!(undetermined.code, rtdb_keys::errors::ROUND_UNDETERMINED, "a round that straddles the expiry admits nothing");
        assert!(!undetermined.is(&expired), "and is no evidence the grant ended");
    }

    #[tokio::test]
    async fn an_act_is_kept_only_if_a_round_begun_after_it_still_admits_the_reader() {
        use keeper_rounds::KeeperSteps;
        let loss = RegionLoss {
            operation: Uuid::from_u128(12), source_cell: "source".into(), replacement_cell: "replacement".into(),
            partner_region: "west".into(), manifest_digest: [17; 32], expected_writer_generation: NonZeroU64::new(4).unwrap(),
        };
        let grant = ReaderGrant {
            fence: WriterFence { loss, generation: NonZeroU64::new(5).unwrap() }, expires_at: Timestamp(500),
        };
        let crossing = KeeperSteps { next: std::sync::atomic::AtomicI64::new(499), step: 1 };
        admit_reader(&grant, crossing.round().await.unwrap()).unwrap();
        let expired = Kind::NotFound(NotFoundKind::KeyExpired);
        assert!(keep_after(&grant, &crossing, "opened").await.unwrap_err().is(&expired),
            "an act admitted before it began but completed at the expiry is dropped");
        let inside = KeeperSteps { next: std::sync::atomic::AtomicI64::new(497), step: 1 };
        admit_reader(&grant, inside.round().await.unwrap()).unwrap();
        assert_eq!(keep_after(&grant, &inside, "opened").await.unwrap(), "opened");
    }

    #[tokio::test]
    async fn a_committed_region_loss_fences_every_source_generation_and_replays_its_receipt() {
        let generation = NonZeroU64::new(4).unwrap();
        let loss = RegionLoss {
            operation: Uuid::from_u128(12),
            source_cell: "source".into(),
            replacement_cell: "replacement".into(),
            partner_region: "west".into(),
            manifest_digest: [17; 32],
            expected_writer_generation: generation,
        };
        let journal = std::sync::Arc::new(Journal(Mutex::new(WriterGeneration::Serving { generation, admitted_loss: None })));
        let authority = JournalWriterAuthority::new(std::sync::Arc::new(RecoveryActivation(())), journal.clone());
        assert!(journal.read_generation("source").await.unwrap().admit(generation).is_ok());
        let admitted = AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(60) };

        let grant = authority.fence(&admitted).await.unwrap();
        assert_eq!((grant.fence.generation.get(), grant.expires_at), (5, Timestamp(60)));
        let state = journal.read_generation("source").await.unwrap();
        assert!(state.admit(generation).is_err());
        assert!(state.admit(grant.fence.generation).is_err());
        assert_eq!(authority.fence(&admitted).await.unwrap(), grant);
        let mut third = grant.clone();
        third.fence.generation = NonZeroU64::new(6).unwrap();
        *journal.0.lock() = WriterGeneration::Retired(third);
        assert!(authority.fence(&admitted).await.unwrap_err().prior_use_unknown());
        let rebound = AdmittedLoss { loss: RegionLoss { replacement_cell: "elsewhere".into(), ..loss }, ..admitted };
        assert!(authority.fence(&rebound).await.is_err());
    }

    #[tokio::test]
    async fn an_admitted_loss_with_an_earlier_reader_grant_is_fenced_before_the_writer_retires() {
        let generation = NonZeroU64::new(4).unwrap();
        let loss = RegionLoss {
            operation: Uuid::from_u128(13),
            source_cell: "source".into(),
            replacement_cell: "replacement".into(),
            partner_region: "west".into(),
            manifest_digest: [17; 32],
            expected_writer_generation: generation,
        };
        let journal = std::sync::Arc::new(Journal(Mutex::new(WriterGeneration::Serving {
            generation,
            admitted_loss: Some(AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(60) }),
        })));
        let authority = JournalWriterAuthority::new(std::sync::Arc::new(RecoveryActivation(())), journal.clone());
        let other = AdmittedLoss { loss, reader_expires_at: Timestamp(30) };
        assert!(authority.fence(&other).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));
        assert!(journal.read_generation("source").await.unwrap().admit(generation).is_ok());
    }

    #[tokio::test]
    async fn a_reader_grant_is_renewed_before_the_fence_and_after_it_and_the_fence_stays_the_same() {
        let generation = NonZeroU64::new(4).unwrap();
        let loss = RegionLoss {
            operation: Uuid::from_u128(14),
            source_cell: "source".into(),
            replacement_cell: "replacement".into(),
            partner_region: "west".into(),
            manifest_digest: [17; 32],
            expected_writer_generation: generation,
        };
        let journal = std::sync::Arc::new(Journal(Mutex::new(WriterGeneration::Serving {
            generation,
            admitted_loss: Some(AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(60) }),
        })));
        let authority = JournalWriterAuthority::new(std::sync::Arc::new(RecoveryActivation(())), journal.clone());
        let renewed = AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(90) };

        let settled = authority.fence(&renewed).await.unwrap();
        assert_eq!((settled.fence.generation.get(), settled.expires_at), (5, Timestamp(90)));
        assert_eq!(authority.fence(&renewed).await.unwrap(), settled);
        let later = AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(120) };
        let longer = ReaderGrant { expires_at: Timestamp(120), ..settled };
        assert_eq!(authority.fence(&later).await.unwrap(), longer);
        let outrun = authority.fence(&renewed).await.unwrap_err();
        assert!(outrun.is(&Kind::Conflict(ConflictKind::Fenced)) && outrun.prior_use_unknown(), "the same loss stands under a longer grant");
        let other = AdmittedLoss { loss: RegionLoss { operation: Uuid::from_u128(15), ..loss }, reader_expires_at: Timestamp(150) };
        let refused = authority.fence(&other).await.unwrap_err();
        assert!(refused.is(&Kind::Conflict(ConflictKind::Fenced)) && !refused.prior_use_unknown(), "nothing of another loss was sent");
        assert_eq!(journal.read_generation("source").await.unwrap(), WriterGeneration::Retired(longer));
    }
}
