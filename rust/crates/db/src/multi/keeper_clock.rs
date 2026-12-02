//! The writer's clock against a keeper majority (`rtdb-multi.allium`, `WriterClockAgreesWithKeepers`).
//!
//! A keeper bound `[lower, upper]` holds true time at some instant between the writer's readings `before` and `after`.
//! The writer's offset from true time then lies within `[before - upper, after - lower]`.
//! A bound attests the writer's clock when that whole interval lies within the drift bound, and refutes it when none of it does.

use std::sync::Arc;

use rtdb_stream_journal::{BoxFuture, StreamId, StreamJournal};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};

use super::MultiDatabase;
use crate::journal::journal_error;

/// Bounds on true time from distinct keepers, each `(lower, upper)` in microseconds, and how many must agree for a judgement.
pub struct KeeperTime {
    bounds: Vec<(i64, i64)>,
    quorum: usize,
}

impl KeeperTime {
    /// `None` unless `quorum` is positive and there are at least that many bounds.
    pub fn new(bounds: Vec<(i64, i64)>, quorum: usize) -> Option<Self> {
        (quorum > 0 && bounds.len() >= quorum).then_some(Self { bounds, quorum })
    }
}

/// Signed bounds on true time from a majority of a stream's keepers.
pub trait KeeperClock: Send + Sync {
    fn sample(&self, stream: StreamId) -> BoxFuture<'_, Result<KeeperTime>>;
}

impl KeeperClock for StreamJournal {
    fn sample(&self, stream: StreamId) -> BoxFuture<'_, Result<KeeperTime>> {
        Box::pin(async move {
            let clock = self.sample_clock(stream).await.map_err(journal_error)?;
            let bounds = clock.bounds().iter().map(|bound| (bound.lower_micros, bound.upper_micros)).collect();
            KeeperTime::new(bounds, clock.quorum()).ok_or_else(unconfirmed)
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Judgement {
    Agrees,
    Skewed,
    Unconfirmed,
}

impl Judgement {
    fn into_result(self) -> Result<()> {
        match self {
            Self::Agrees => Ok(()),
            Self::Skewed => Err(skewed()),
            Self::Unconfirmed => Err(unconfirmed()),
        }
    }
}

fn judge(time: &KeeperTime, before: i64, after: i64, drift: i64) -> Judgement {
    let offsets = time.bounds.iter().map(|&(lower, upper)| {
        (before.saturating_sub(upper), after.saturating_sub(lower))
    });
    let (mut attest, mut refute) = (0, 0);
    for (earliest, latest) in offsets {
        if -drift <= earliest && latest <= drift {
            attest += 1;
        } else if earliest > drift || latest < -drift {
            refute += 1;
        }
    }
    if attest >= time.quorum {
        Judgement::Agrees
    } else if refute >= time.quorum {
        Judgement::Skewed
    } else {
        Judgement::Unconfirmed
    }
}

impl MultiDatabase {
    /// Lets this residence lead only while its clock agrees with a majority of the stream's keepers.
    pub fn with_keeper_clock(mut self, clock: Arc<dyn KeeperClock>) -> Self {
        self.keeper_clock = Some(clock);
        self
    }

    /// Requires a keeper majority to attest this residence's clock within the drift bound.
    pub(super) async fn confirm_clock(&self) -> Result<()> {
        self.judge_clock().await?.0.into_result()
    }

    /// Confirms the clock before a lease renewal. A refuted writer stops now; an unconfirmed one keeps its current lease, which lapses unrenewed.
    pub(super) async fn confirm_clock_to_renew(&mut self) -> Result<()> {
        let (judgement, _) = self.judge_clock().await?;
        if judgement == Judgement::Skewed {
            self.withdraw_writer();
        }
        judgement.into_result()
    }

    pub async fn corroborated_application_time(&self) -> Result<Timestamp> {
        if self.keeper_clock.is_none() { return Err(unconfirmed()); }
        let (judgement, observed) = self.judge_clock().await?;
        judgement.into_result()?;
        Ok(observed)
    }

    /// A residence without a keeper clock keeps the deployment's drift assumption.
    async fn judge_clock(&self) -> Result<(Judgement, Timestamp)> {
        let Some(keepers) = &self.keeper_clock else { return Ok((Judgement::Agrees, (self.clock)())) };
        let started = std::time::Instant::now();
        let before = (self.clock)().0;
        let sample = keepers.sample(self.options.stream).await;
        let after = (self.clock)().0;
        let judgement = sample.map(|time| judge(&time, before, after, self.options.drift_micros));
        tracing::debug!(database = %self.options.database, stream = ?self.options.stream,
            elapsed_micros = started.elapsed().as_micros(), judgement = ?judgement.as_ref().ok(),
            refusal = judgement.as_ref().err().map(|error| error.code.as_str()), "Sampled journal keeper clocks");
        Ok((judgement?, Timestamp(after)))
    }
}

fn skewed() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Fault,
        "rtdb/writer-clock-skewed",
        "A majority of the stream's keepers places this node's clock beyond the drift bound",
    )
}

fn unconfirmed() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/writer-clock-unconfirmed",
        "A majority of the stream's keepers did not confirm this node's clock",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time(bounds: &[(i64, i64)]) -> KeeperTime {
        KeeperTime::new(bounds.to_vec(), 2).unwrap()
    }

    #[test]
    fn one_drifting_keeper_neither_admits_a_skewed_clock_nor_refuses_a_correct_one() {
        let honest = (1_000, 1_010);
        let drifting = (5_000, 5_010);
        assert_eq!(judge(&time(&[honest, honest, drifting]), 1_000, 1_020, 50), Judgement::Agrees);
        assert_eq!(judge(&time(&[honest, honest, drifting]), 5_000, 5_020, 50), Judgement::Skewed);
        assert_eq!(judge(&time(&[honest, drifting]), 1_000, 1_020, 50), Judgement::Unconfirmed);
    }

    #[test]
    fn a_slow_clock_is_skewed_and_a_slow_round_trip_is_unconfirmed() {
        assert_eq!(judge(&time(&[(1_000, 1_010), (1_000, 1_010)]), 900, 920, 50), Judgement::Skewed);
        assert_eq!(judge(&time(&[(1_000, 1_010), (1_000, 1_010)]), 1_000, 1_200, 50), Judgement::Unconfirmed);
    }

    #[test]
    fn keeper_time_requires_a_positive_quorum_it_holds() {
        assert!(KeeperTime::new(vec![(1, 2)], 0).is_none());
        assert!(KeeperTime::new(vec![(1, 2)], 2).is_none());
    }
}
