//! One maintenance pass over the learned vector routers of a database.
//!
//! The models that must go are erased first, from the lifecycle rows alone, so no amount of models or of training work can keep
//! them. The places come after, one at a time and each at a fresh head. A place that fails is told to the operator and holds up
//! no other one.

#[path = "router_pass_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod router_pass_step;

use std::{collections::BTreeSet, time::Duration};

use rtdb_fold_persisted::head::HeadState;
use rtdb_index::generation::{RouterGenerationId, RouterScope};
use rtdb_tx::typed::{
    router_maintenance::{CalibrationTarget, GenerationStep, RouterPlaces, TrainingStep, generation_step, outlived_models, training_step, untrained_places},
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
    started: bijection_effects::Tick,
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
        let Some(epoch) = self.routing_epoch() else { return Ok(false) };
        let mut pass = RouterPass {
            epoch, started: self.monotonic.now(), cancellation, worked: false, unfinished: false, awaiting_flush: false, failed: None,
        };
        self.take_outlived_models(&mut pass).await?;
        if cancellation.is_cancelled() { return Ok(pass.worked); }

        let (head, _) = self.planned_head().await?;
        let places = RouterPlaces::read(&head, &self.buffers, &self.memory).await?;
        self.advance_generations(&mut pass, &head, &places).await?;
        let untrained = self.untrained(&mut pass, &head, &places).await?;
        self.train_places(&mut pass, untrained).await?;
        self.finish_pass(pass).await
    }

    /// The epoch that this writer writes in, if it writes.
    fn routing_epoch(&self) -> Option<u64> {
        match self.status().role {
            Role::Writer(epoch) => Some(epoch.0),
            Role::Follower => None,
        }
    }

    /// Goes on with the models that exist, which leave half of the time for training.
    async fn advance_generations(&self, pass: &mut RouterPass<'_>, head: &HeadState, places: &RouterPlaces) -> Result<()> {
        let mut unread = self.router_progress().unread(head, places);
        in_turn(&mut unread, head.cut().basis.position());
        for id in unread {
            if self.is_over(pass, PASS_TIME / 2) { break; }
            if let Err(error) = self.advance_generation(pass, &id).await { self.note_failure(pass, &id.scope, error)?; }
        }
        Ok(())
    }

    /// The places without a model, in the turn of this pass.
    async fn untrained(&self, pass: &mut RouterPass<'_>, head: &HeadState, places: &RouterPlaces) -> Result<Vec<RouterScope>> {
        let maintained = self.router_progress().maintained(places);
        let cancellation = pass.cancellation;
        let (mut untrained, uncounted) =
            untrained_places(head, &self.buffers, &self.memory, places, &maintained, || cancellation.is_cancelled()).await?;
        if let Some(error) = uncounted {
            tracing::warn!(database = %uuid::Uuid::from_bytes(self.database_id), code = error.code.name, "The places of a vector index could not be counted for training");
            pass.failed.get_or_insert(error);
        }
        in_turn(&mut untrained, head.cut().basis.position());
        Ok(untrained)
    }

    async fn train_places(&self, pass: &mut RouterPass<'_>, untrained: Vec<RouterScope>) -> Result<()> {
        let (mut trained, mut flushes) = (0, 0);
        for scope in untrained {
            if !router_pass_step::may_train(trained, TRAININGS) || self.is_over(pass, PASS_TIME) { break; }
            trained += self.train_flushed(pass, &scope, &mut flushes).await?;
        }
        Ok(())
    }

    /// Trains one place, again behind a flush where its rows wait for one. Answers how many places it trained.
    async fn train_flushed(&self, pass: &mut RouterPass<'_>, scope: &RouterScope, flushes: &mut usize) -> Result<usize> {
        let mut step = self.train_place(pass, scope).await;
        if router_pass_step::flushes_now(matches!(step, Ok(TrainingStep::AwaitingFlush)), *flushes, FLUSHES) {
            self.flush().await?;
            *flushes += 1;
            step = self.train_place(pass, scope).await;
        }
        self.note_training(pass, scope, step)
    }

    /// Answers how many places the step trained.
    fn note_training(&self, pass: &mut RouterPass<'_>, scope: &RouterScope, step: Result<TrainingStep>) -> Result<usize> {
        match step {
            Ok(TrainingStep::Commit(_)) => return Ok(1),
            Ok(TrainingStep::AwaitingFlush) => pass.awaiting_flush = true,
            Ok(TrainingStep::Flat) => {}
            Err(error) => self.note_failure(pass, scope, error)?,
        }
        Ok(0)
    }

    async fn finish_pass(&self, mut pass: RouterPass<'_>) -> Result<bool> {
        if router_pass_step::flushes_last(pass.awaiting_flush, pass.cancellation.is_cancelled()) {
            self.flush().await?;
            pass.worked = true;
        }
        let fails = router_pass_step::fails(pass.failed.is_some(), pass.worked);
        match pass.failed {
            Some(error) if fails => Err(error),
            _ => Ok(router_pass_step::follows_soon(pass.worked, pass.unfinished)),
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
            if router_pass_step::takes_together(ids.len()) && self.take_models(pass, ids.clone()).await.is_ok() { continue; }
            self.take_each_model(pass, ids, &mut failed).await?;
        }
        Ok(())
    }

    /// Takes each model by itself, and adds the ones that it could not take to `failed`.
    async fn take_each_model(
        &self, pass: &mut RouterPass<'_>, ids: BTreeSet<RouterGenerationId>, failed: &mut BTreeSet<RouterGenerationId>,
    ) -> Result<()> {
        for id in ids {
            if let Err(error) = self.take_models(pass, BTreeSet::from([id.clone()])).await {
                self.note_failure(pass, &id.scope, error)?;
                failed.insert(id);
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
        while self.advance_once(pass, id, &mut activation_pin).await? {}
        Ok(())
    }

    /// Takes one step of the generation, and answers whether the pass goes on with it.
    async fn advance_once(
        &self, pass: &mut RouterPass<'_>, id: &RouterGenerationId, pin: &mut Option<super::super::read_pins::ReadPin>,
    ) -> Result<bool> {
        let (head, publisher) = self.planned_head().await?;
        match generation_step(&head, &self.buffers, &self.memory, id).await? {
            GenerationStep::Commit(request) => return self.activate_generation(pass, &head, publisher.planned, request, pin).await,
            GenerationStep::Calibrate(target) => self.calibrate_generation(pass, id, publisher.planned, target).await?,
            GenerationStep::AwaitingFlush => pass.awaiting_flush = true,
            ended @ (GenerationStep::Finished | GenerationStep::Spent) => self.note_ended(id, &ended),
            GenerationStep::Waits => {}
        }
        Ok(false)
    }

    /// Records the generation with its activation cut pinned, once in a pass.
    async fn activate_generation(
        &self, pass: &mut RouterPass<'_>, head: &HeadState, planned: rtdb_fold_core::erasure::LedgerMark, request: RouterCommit,
        pin: &mut Option<super::super::read_pins::ReadPin>,
    ) -> Result<bool> {
        if pin.is_some() { return Ok(false); }
        *pin = Some(self.pin_read(head.cut().basis.version()).await?.0);
        self.commit_router(pass.epoch, planned, request).await?;
        pass.worked = true;
        Ok(true)
    }

    fn note_ended(&self, id: &RouterGenerationId, ended: &GenerationStep) {
        self.router_progress().record(id.clone(), matches!(ended, GenerationStep::Finished));
    }

    /// Measures the model at its activation cut, and commits what it measured unless the pass is cancelled.
    async fn calibrate_generation(
        &self, pass: &mut RouterPass<'_>, id: &RouterGenerationId, planned: rtdb_fold_core::erasure::LedgerMark, target: Box<CalibrationTarget>,
    ) -> Result<()> {
        let (_pin, held) = self.pin_read(target.activation()).await?;
        let cancelled = || pass.cancellation.is_cancelled();
        let measured = target.measure(&held, &self.buffers, &self.memory, &|_| true, cancelled).await?;
        let Some(calibration) = measured else { return Ok(()) };
        self.commit_router_calibration(pass.epoch, planned, calibration).await?;
        self.router_progress().record(id.clone(), true);
        pass.worked = true;
        Ok(())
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
        let cancelled = pass.cancellation.is_cancelled();
        let run = self.monotonic.now().saturating_duration_since(pass.started);
        let late = router_pass_step::is_late(run.as_nanos(), time.as_nanos());
        pass.unfinished = router_pass_step::leaves_work(pass.unfinished, cancelled, late);
        router_pass_step::stops(cancelled, late)
    }

    /// The pass goes on after a failure of one place, except where this writer has lost its seat.
    fn note_failure(&self, pass: &mut RouterPass<'_>, scope: &RouterScope, error: Anomaly) -> Result<()> {
        if !router_pass_step::keeps_seat(self.routing_epoch(), pass.epoch) { return Err(error); }
        tracing::warn!(database = %uuid::Uuid::from_bytes(self.database_id), table = %scope.table, code = error.code.name,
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
    if let Some(start) = router_pass_step::start(turn, places.len()) { places.rotate_left(start); }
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
