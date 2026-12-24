//! One maintenance pass over the learned vector routers of a database.
//!
//! The models that must go are erased first, from the lifecycle rows alone, so no amount of models or of training work can keep
//! them. The places come after, one at a time and each at a fresh head. A place that fails is told to the operator and holds up
//! no other one.

use std::{collections::BTreeSet, time::Duration};

use rtdb_index::generation::{RouterGenerationId, RouterScope};
use rtdb_tx::typed::{
    router_maintenance::{GenerationStep, RouterPlaces, TrainingStep, generation_step, outlived_models, training_step, untrained_places},
    routers::{RouterChange, RouterCommit},
};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

use super::{Role, WriterHandle};

/// How many places one pass trains.
const TRAININGS: usize = 64;
/// After how long a pass starts no further place. Half of it goes to the models that exist, so that they leave time for training.
const PASS_TIME: Duration = Duration::from_secs(60);
/// How many flushes one pass makes for places whose table was written since the last one.
const FLUSHES: usize = 4;

struct RouterPass<'a> {
    epoch: u64,
    started: logkeeper_contract::effects::Tick,
    cancellation: &'a CancellationToken,
    worked: bool,
    /// Its time ended before its work.
    unfinished: bool,
    awaiting_flush: bool,
    failed: Option<Anomaly>,
}

impl WriterHandle {
    /// Runs one pass, and answers whether it did anything or left work, so that another one follows soon. The first failure of a place is
    /// answered where nothing else was done.
    pub(super) async fn router_pass(&self, cancellation: &CancellationToken) -> Result<bool> {
        let Role::Writer(epoch) = self.status().role else { return Ok(false) };
        let mut pass = RouterPass {
            epoch: epoch.0, started: self.monotonic.now(), cancellation, worked: false, unfinished: false, awaiting_flush: false, failed: None,
        };
        self.take_outlived_models(&mut pass).await?;
        if cancellation.is_cancelled() { return Ok(pass.worked); }

        let (head, _) = self.planned_head().await?;
        let places = RouterPlaces::read(&head, &self.buffers, &self.memory).await?;
        let turn = head.cut().basis.position();
        let mut unread = self.router_progress().unread(&head, &places);
        in_turn(&mut unread, turn);
        for id in unread {
            if self.is_over(&mut pass, PASS_TIME / 2) { break; }
            if let Err(error) = self.advance_generation(&mut pass, &id).await { self.note_failure(&mut pass, &id.scope, error)?; }
        }

        let maintained = self.router_progress().maintained(&places);
        let (mut untrained, uncounted) =
            untrained_places(&head, &self.buffers, &self.memory, &places, &maintained, || cancellation.is_cancelled()).await?;
        if let Some(error) = uncounted {
            tracing::warn!(database = %uuid::Uuid::from_bytes(self.database_id), code = %error.code, "The places of a vector index could not be counted for training");
            pass.failed.get_or_insert(error);
        }
        in_turn(&mut untrained, turn);
        let (mut trained, mut flushes) = (0, 0);
        for scope in untrained {
            if trained == TRAININGS || self.is_over(&mut pass, PASS_TIME) { break; }
            let mut step = self.train_place(&mut pass, &scope).await;
            if matches!(step, Ok(TrainingStep::AwaitingFlush)) && flushes < FLUSHES {
                self.flush().await?;
                flushes += 1;
                step = self.train_place(&mut pass, &scope).await;
            }
            match step {
                Ok(TrainingStep::Commit(_)) => trained += 1,
                Ok(TrainingStep::AwaitingFlush) => pass.awaiting_flush = true,
                Ok(TrainingStep::Flat) => {}
                Err(error) => self.note_failure(&mut pass, &scope, error)?,
            }
        }
        if pass.awaiting_flush && !cancellation.is_cancelled() {
            self.flush().await?;
            pass.worked = true;
        }
        match pass.failed {
            Some(error) if !pass.worked => Err(error),
            _ => Ok(pass.worked || pass.unfinished),
        }
    }

    /// Erases every model that can hold a row which the history no longer keeps. A record that fails is tried again with one
    /// model each, so one that cannot be read keeps no other.
    async fn take_outlived_models(&self, pass: &mut RouterPass<'_>) -> Result<()> {
        let mut failed = BTreeSet::new();
        while !pass.cancellation.is_cancelled() {
            let (head, _) = self.planned_head().await?;
            let ids = outlived_models(&head, &self.buffers, &self.memory, &failed).await?;
            if ids.is_empty() { break; }
            if ids.len() > 1 && self.take_models(pass, ids.clone()).await.is_ok() { continue; }
            for id in ids {
                if let Err(error) = self.take_models(pass, BTreeSet::from([id.clone()])).await {
                    self.note_failure(pass, &id.scope, error)?;
                    failed.insert(id);
                }
            }
        }
        Ok(())
    }

    async fn take_models(&self, pass: &mut RouterPass<'_>, ids: BTreeSet<RouterGenerationId>) -> Result<()> {
        let (head, publisher) = self.planned_head().await?;
        let request = RouterCommit { basis: head.cut().basis, change: RouterChange::Taint { ids, erase_by: None } };
        self.commit_router(pass.epoch, publisher.planned, request).await?;
        pass.worked = true;
        Ok(())
    }

    /// Activates a staged generation and calibrates it, or calibrates one that a stopped pass left active.
    async fn advance_generation(&self, pass: &mut RouterPass<'_>, id: &RouterGenerationId) -> Result<()> {
        // It keeps the activation cut readable until the calibration has read it.
        let mut activation_pin = None;
        loop {
            let (head, publisher) = self.planned_head().await?;
            match generation_step(&head, &self.buffers, &self.memory, id).await? {
                GenerationStep::Commit(request) => {
                    if activation_pin.is_some() { return Ok(()); }
                    activation_pin = Some(self.pin_read(head.cut().basis.version()).await?.0);
                    self.commit_router(pass.epoch, publisher.planned, request).await?;
                    pass.worked = true;
                }
                GenerationStep::Calibrate(target) => {
                    let (_pin, held) = self.pin_read(target.activation()).await?;
                    let cancelled = || pass.cancellation.is_cancelled();
                    let measured = target.measure(&held, &self.buffers, &self.memory, &|_| true, cancelled).await?;
                    let Some(calibration) = measured else { return Ok(()) };
                    self.commit_router_calibration(pass.epoch, publisher.planned, calibration).await?;
                    self.router_progress().record(id.clone(), true);
                    pass.worked = true;
                    return Ok(());
                }
                GenerationStep::AwaitingFlush => {
                    pass.awaiting_flush = true;
                    return Ok(());
                }
                GenerationStep::Finished => {
                    self.router_progress().record(id.clone(), true);
                    return Ok(());
                }
                GenerationStep::Spent => {
                    self.router_progress().record(id.clone(), false);
                    return Ok(());
                }
                GenerationStep::Waits => return Ok(()),
            }
        }
    }

    /// Answers the step that it took. The flush at the end of the pass lets the next one build the sections of the model.
    async fn train_place(&self, pass: &mut RouterPass<'_>, scope: &RouterScope) -> Result<TrainingStep> {
        let (head, publisher) = self.planned_head().await?;
        let step = training_step(&head, &self.buffers, &self.memory, scope, || pass.cancellation.is_cancelled()).await?;
        if let TrainingStep::Commit(request) = &step {
            self.commit_router(pass.epoch, publisher.planned, request.clone()).await?;
            pass.worked = true;
            pass.awaiting_flush = true;
        }
        Ok(step)
    }

    fn is_over(&self, pass: &mut RouterPass<'_>, time: Duration) -> bool {
        if pass.cancellation.is_cancelled() { return true; }
        let late = self.monotonic.now().saturating_duration_since(pass.started) >= time;
        pass.unfinished |= late;
        late
    }

    /// The pass goes on after a failure of one place, except where this writer has lost its seat.
    fn note_failure(&self, pass: &mut RouterPass<'_>, scope: &RouterScope, error: Anomaly) -> Result<()> {
        if !matches!(self.status().role, Role::Writer(epoch) if epoch.0 == pass.epoch) { return Err(error); }
        tracing::warn!(database = %uuid::Uuid::from_bytes(self.database_id), table = %scope.table, code = %error.code,
            "Maintenance of the vector router of one place failed. A later pass tries it again");
        pass.failed.get_or_insert(error);
        Ok(())
    }

    fn router_progress(&self) -> std::sync::MutexGuard<'_, rtdb_tx::typed::router_maintenance::RouterProgress> {
        self.router_progress.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Starts at another place in each pass, so that places that fail or take long do not keep a pass from the ones behind them.
fn in_turn<T>(places: &mut [T], turn: u64) {
    if let Some(start) = turn.checked_rem(places.len() as u64) { places.rotate_left(start as usize); }
}

#[cfg(test)]
mod tests {
    use super::in_turn;

    #[test]
    fn a_pass_starts_at_another_place_and_visits_each_one() {
        let mut places = [1, 2, 3];
        in_turn(&mut places, 4);
        assert_eq!(places, [2, 3, 1]);
        in_turn(&mut [0_u8; 0], 4);
    }
}
