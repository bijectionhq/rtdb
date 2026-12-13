//! Control reads as readiness inputs to the database's ordering task.

use std::{future::pending, time::Duration};

use futures::future::BoxFuture;
use rtdb_fold_persisted::history::TrustRevocations;
use rtdb_value::principal_revocation::PrincipalRevocations;

use super::*;

const POLL_INTERVAL: Duration = Duration::from_secs(1);

pub(super) type Observation = Result<Arc<PrincipalRevocations>>;

pub(super) struct RevocationPoll {
    epoch: Option<AppendAuthority>,
    due: Tick,
    read: Option<BoxFuture<'static, Observation>>,
}

impl RevocationPoll {
    pub(super) fn new(now: Tick) -> Self {
        Self { epoch: None, due: now, read: None }
    }

    pub(super) fn bind(&mut self, database: &WriterCore) {
        let epoch = database.authority().ok()
            .filter(|_| database.options.principal_revocations.is_some() && !database.seat.parking);
        if self.epoch.map(|held| held.epoch) != epoch.map(|held| held.epoch) {
            self.epoch = epoch;
            self.read = None;
            self.due = database.monotonic().now();
        }
    }

    pub(super) async fn next(&mut self, database: &WriterCore) -> (AppendAuthority, Observation) {
        let Some(epoch) = self.epoch else { return pending().await };
        let clock = database.monotonic();
        loop {
            if self.read.is_none() {
                clock.sleep_until(self.due).await;
                self.read = Some(database.observe_principal_revocations());
            }
            let result = self.read.as_mut().expect("revocation read armed").await;
            self.read = None;
            self.due = clock.now() + POLL_INTERVAL;
            if let Ok(ref observed) = result
                && !database.revocation_head().meta.principal_revocations().delta(observed)
                    .is_ok_and(|delta| delta.is_none())
            {
                return (epoch, result);
            }
        }
    }
}

impl WriterCore {
    fn revocation_head(&self) -> HeadState {
        if self.is_sharded() && let Some(home) = self.plane().home_head(self) {
            return home;
        }
        self.durable_transactions().head().clone()
    }

    pub(super) fn observe_principal_revocations(&self) -> BoxFuture<'static, Observation> {
        let reader = self.options.principal_revocations.clone();
        let cell = self.db_log.seat().map(|seat| Cell::new(seat.log.scope().cell.as_str()));
        Box::pin(async move {
            let reader = reader.ok_or_else(unavailable)?;
            let cell = cell.ok_or_else(no_writer)?;
            let observation = reader.read_principal_revocations(&cell).await.map_err(|error| {
                tracing::warn!(code = %error.code, "Could not read the cell revocation prefix");
                unavailable()
            })?;
            if observation.cell() != cell.as_str() {
                return Err(unavailable());
            }
            Ok(Arc::new(observation))
        })
    }

    /// The actor calls this only between append groups, with the original epoch.
    pub(in crate::pipeline) async fn ingest_principal_revocations(&mut self, epoch: AppendAuthority, observed: &PrincipalRevocations) -> Result<()> {
        self.refresh_for_write().await?;
        if self.authority()?.epoch != epoch.epoch {
            return Err(no_writer());
        }
        if self.is_sharded() {
            return self.plane().ingest_principal_revocations(self, observed).await;
        }
        if let Some(edit) = self.durable_transactions().head().meta.principal_revocations().delta(observed)? {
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
