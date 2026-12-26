//! Control reads as readiness inputs to the database's ordering task.

use std::{future::pending, time::Duration};

use futures::future::BoxFuture;
use bijection_effects::Monotonic;
use rtdb_fold_persisted::history::TrustRevocations;
use rtdb_domain::principal_revocation::PrincipalRevocations;
use rtdb_effects::HeldSince;

use super::*;

#[path = "revocations_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod revocations_step;
use revocations_step as step;

const POLL_INTERVAL: Duration = Duration::from_secs(1);
/// How long a writer goes without a read of the revocations before an operator hears of it, and hears of it again.
const UNSEEN_TOLD_EVERY: Duration = Duration::from_secs(3 * 60);

pub(super) type Observation = Result<Arc<PrincipalRevocations>>;

pub(super) struct RevocationPoll {
    epoch: Option<AppendAuthority>,
    due: Tick,
    read: Option<BoxFuture<'static, Observation>>,
    unseen: Option<Unseen>,
}

/// How long the writer has seen no complete set of revocations. It counts through a suspend of the host.
struct Unseen {
    /// The last read that succeeded, or the binding of the epoch.
    since: HeldSince,
    told: Option<HeldSince>,
}

impl Unseen {
    fn from_now(clock: &dyn Monotonic) -> Self { Self { since: HeldSince::now(clock), told: None } }

    /// The time without a read, once an operator must hear of it.
    fn tell(&mut self, clock: &dyn Monotonic) -> Option<Duration> {
        let base = step::warning_base(&self.since, self.told.as_ref());
        if !step::warning_due(base.elapsed(clock).as_nanos(), UNSEEN_TOLD_EVERY.as_nanos()) { return None; }
        self.told = Some(HeldSince::now(clock));
        Some(self.since.elapsed(clock))
    }
}

impl RevocationPoll {
    pub(super) fn new(now: Tick) -> Self {
        Self { epoch: None, due: now, read: None, unseen: None }
    }

    pub(super) fn bind(&mut self, database: &WriterCore) {
        let epoch = step::binding(
            database.authority().ok(), database.options.principal_revocations.is_some(), database.seat.phase.parking(),
        );
        if step::rebind(self.epoch.map(|held| held.epoch.0), epoch.map(|held| held.epoch.0)) {
            self.epoch = epoch;
            self.read = None;
            self.due = database.monotonic().now();
            self.unseen = Some(Unseen::from_now(database.monotonic().as_ref()));
        }
    }

    pub(super) async fn next(&mut self, database: &WriterCore) -> (AppendAuthority, Observation) {
        let Some(epoch) = self.epoch else { return pending().await };
        let clock = database.monotonic();
        loop {
            let result = self.read_once(database, clock.as_ref()).await;
            self.record_read(database, clock.as_ref(), &result);
            if let Ok(ref observed) = result
                && step::deliver(database.revocation_head().and_then(|head| head.meta.principal_revocations().delta(observed)))
            {
                return (epoch, result);
            }
        }
    }

    async fn read_once(&mut self, database: &WriterCore, clock: &dyn Monotonic) -> Observation {
        let read = match &mut self.read {
            Some(read) => read,
            None => {
                clock.sleep_until(self.due).await;
                self.read.insert(database.observe_principal_revocations())
            }
        };
        let result = read.await;
        self.read = None;
        self.due = clock.now() + POLL_INTERVAL;
        result
    }

    fn record_read(&mut self, database: &WriterCore, clock: &dyn Monotonic, result: &Observation) {
        match result {
            Ok(_) => self.unseen = Some(Unseen::from_now(clock)),
            // The writer goes on: to refuse would stop sound work while the store of Control's registers is away.
            Err(error) => if let Some(unread) = self.unseen.as_mut().and_then(|unseen| unseen.tell(clock)) {
                tracing::error!(target: "rtdb::incident", database = %database.options.database, code = error.code.name,
                    seconds = unread.as_secs(), "The writer of this database can not read the recorded revocations. A principal \
                     revoked since the last read can still write and claim fences here. The warnings before this line name the cause");
            },
        }
    }
}

impl WriterCore {
    fn revocation_head(&self) -> Result<HeadState> {
        Ok(self.durable_transactions()?.head().clone())
    }

    pub(super) fn observe_principal_revocations(&self) -> BoxFuture<'static, Observation> {
        let reader = self.options.principal_revocations.clone();
        let cell = self.db_log.seat().map(|seat| rtdb_store::register::Cell::new(seat.log.scope().cell.as_str()));
        Box::pin(async move {
            let (reader, cell) = step::read_source(reader, cell).map_err(|missing| match missing {
                step::Missing::Reader => unavailable(),
                step::Missing::Seat => no_writer(),
            })?;
            let observation = reader.read_principal_revocations(&cell).await.map_err(|error| {
                tracing::warn!(code = %error.code, "Could not read the cell revocation prefix");
                unavailable()
            })?;
            step::for_cell(observation.cell() == cell.as_str(), observation).ok_or_else(unavailable)
        })
    }

    /// The actor calls this only between append groups, with the original epoch.
    pub(in crate::pipeline) async fn ingest_principal_revocations(&mut self, epoch: AppendAuthority, observed: &PrincipalRevocations) -> Result<()> {
        self.refresh_for_write().await?;
        let observed = step::for_epoch(epoch.epoch.0, self.authority()?.epoch.0, observed).ok_or_else(no_writer)?;
        if let Some(edit) = self.durable_transactions()?.head().meta.principal_revocations().delta(observed)? {
            self.writes().append_trust_only(epoch, &edit).await?;
        }
        Ok(())
    }
}

impl Writes<'_> {
    pub(super) async fn append_trust_only(&mut self, epoch: AppendAuthority, edit: &TrustRevocations) -> Result<()> {
        self.append_sections(epoch, rtdb_tx::transact::trust_only_entry(edit)?).await
    }
}

pub(super) fn unavailable() -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable).code(),
        "A complete authenticated terminal revocation observation is unavailable")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_completed_observation_cannot_cross_a_rebind() {
        let observation = step::for_cell(true, [3, 5]).unwrap();
        assert_eq!(step::for_epoch(0, 0, observation), Some([3, 5]));
        assert_eq!(step::for_epoch(0, 1, observation), None);
        assert_eq!(step::for_epoch(1, 0, observation), None);
        assert_eq!(step::for_cell(false, observation), None);
    }

    #[tokio::test(start_paused = true)]
    async fn an_operator_hears_of_unread_revocations_every_three_minutes_from_the_last_read() {
        let clock = rtdb_effects::system::monotonic();
        let mut unseen = Unseen::from_now(clock.as_ref());
        clock.sleep(UNSEEN_TOLD_EVERY - POLL_INTERVAL).await;
        assert!(unseen.tell(clock.as_ref()).is_none());
        clock.sleep(POLL_INTERVAL).await;
        assert!(unseen.tell(clock.as_ref()).is_some_and(|unread| unread >= UNSEEN_TOLD_EVERY));
        assert!(unseen.tell(clock.as_ref()).is_none());
        clock.sleep(UNSEEN_TOLD_EVERY).await;
        assert!(unseen.tell(clock.as_ref()).is_some_and(|unread| unread >= 2 * UNSEEN_TOLD_EVERY));
    }
}
