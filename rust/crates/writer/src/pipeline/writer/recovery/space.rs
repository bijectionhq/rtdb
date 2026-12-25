//! Tells an operator of a log that gives no space back.
//!
//! A writer frees its log with a cut, the publication of a root, a roll and the drop of a rolled segment. Where one of them is
//! refused again and again, the writer serves on until the log is full, and then refuses every write. So each of them is judged
//! by the rule for a recovery ([`lasting`]): a refusal that no later attempt changes is told at the first one.

use std::collections::BTreeMap;

use super::{*, lasting::{Attempt, Failing}};

/// An act that frees space in the log. The refusals of one say nothing of another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::pipeline) enum SpaceAct {
    /// A flush cut, from its first record to its drop.
    Cut,
    /// The publication of a root over a raised floor.
    Publish,
    Roll,
    Drop,
    /// The question to the keepers for their space.
    Probe,
}

struct Refused {
    failing: Failing,
    refused: Anomaly,
}

/// The acts that were refused since they last succeeded. The writer and its published status share it.
#[derive(Clone, Default)]
pub(in crate::pipeline) struct SpaceWatch(Arc<std::sync::Mutex<BTreeMap<SpaceAct, Refused>>>);

impl SpaceWatch {
    fn acts(&self) -> std::sync::MutexGuard<'_, BTreeMap<SpaceAct, Refused>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// What keeps the log from giving space back, once an operator was told of it.
    pub(in crate::pipeline) fn told(&self) -> Option<Anomaly> {
        self.acts().values().find(|act| act.failing.told.is_some()).map(|act| act.refused.clone())
    }

    /// No writer is on the seat.
    pub(in crate::pipeline) fn over(&self) { self.acts().clear(); }

    /// `act` succeeded, so what was refused of it before says nothing any more.
    fn succeeded(&self, act: SpaceAct) { self.acts().remove(&act); }

    /// `act` of the writer at `epoch` was `refused` at `at`. Answers for how long it has been, if an operator is told now.
    fn refused(&self, act: SpaceAct, epoch: u64, refused: &Anomaly, at: u64) -> Option<u64> {
        let mut acts = self.acts();
        let held = acts.get(&act).map(|held| held.failing);
        let after = lasting::after(held, Attempt::Unfinished { epoch, passes: may_pass(refused) }, at);
        let failing = after.failing?;
        acts.insert(act, Refused { failing, refused: refused.clone() });
        after.tell.then(|| at.saturating_sub(failing.since))
    }
}

/// The act that a relief step is. The measure of the evidence frees nothing.
pub(in crate::pipeline) fn act_of(step: Relief) -> Option<SpaceAct> {
    match step {
        Relief::Publish => Some(SpaceAct::Publish),
        Relief::Cut => Some(SpaceAct::Cut),
        Relief::Roll => Some(SpaceAct::Roll),
        Relief::Drop => Some(SpaceAct::Drop),
        Relief::Probe => Some(SpaceAct::Probe),
        Relief::Measure => None,
    }
}

impl WriterCore {
    /// An act that frees space in the log ended, `refused` or not.
    pub(in crate::pipeline) fn note_space(&self, act: SpaceAct, refused: Option<&Anomaly>) {
        let Some(refused) = refused else { return self.space_watch.succeeded(act) };
        // Without a writer nothing fills the log, and what keeps the database from one is told of itself.
        let Some(epoch) = self.seat.phase.writer().map(|writer| writer.writer_epoch.epoch.0) else { return };
        let Some(lasted_ns) = self.space_watch.refused(act, epoch, refused, self.recovery_watch.elapsed(self.monotonic().now())) else { return };
        let advice = if may_pass(refused) {
            "Look at the keepers, the object store and the key home, and at the load of the node: the writer goes on by itself \
                once they answer"
        } else {
            "The writer tries again, but this refusal does not pass by itself. Keep the head of the database, its objects and the \
                disks of its keepers as they are, and contact the developers with this line"
        };
        // The code of the refusal goes into the line, and not its text, which can quote a row.
        self.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::LOG_SPACE_REFUSED_TOTAL, crate::errors::LOG_SPACE_REFUSED.name,
            format!("{}. The writer of this database cannot free space in its log ({act:?}), for {} seconds now. It takes writes \
                until the log is full, and refuses every write from then on. What was acknowledged stays committed. Do not reset \
                or drop the database, and do not declare a loss. {advice}", refused.code.name, lasted_ns / 1_000_000_000),
        ).with_database(self.options.database.to_string()));
        tracing::warn!(metric = crate::incidents::LOG_SPACE_REFUSED_TOTAL, database = %self.options.database,
            code = %refused.code.name, ?act, "The log cannot give space back");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{Cell, DATABASE};

    #[tokio::test]
    async fn a_roll_that_is_refused_for_good_is_told_at_once_and_a_full_log_names_it() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let db = cell.writer(DATABASE, 1).await;
        let told = || cell.incidents.count(crate::incidents::LOG_SPACE_REFUSED_TOTAL);
        let full = || Anomaly::from_code(crate::errors::LOG_FLUSH_PRESSURE, "full");
        let hears = |refused| told_why(refused, db.recovery_watch.told(), db.space_watch.told());

        let busy = Anomaly::from_code(crate::errors::CUT_IN_PROGRESS, "busy");
        db.note_space(SpaceAct::Drop, Some(&busy));
        assert_eq!(told(), 0, "a refusal that passes is not told at once");
        assert_eq!(hears(full()), full());

        let damaged = Anomaly::from_code(rtdb_log::errors::CUT_EVIDENCE, "a frame that does not verify");
        for _ in 0..2 { db.note_space(SpaceAct::Roll, Some(&damaged)); }
        let incidents = cell.incidents.take();
        let [incident] = incidents.as_slice() else { panic!("one incident, not one for each attempt: {incidents:?}") };
        assert_eq!((incident.kind, incident.database.clone()), (crate::incidents::LOG_SPACE_REFUSED_TOTAL, Some(DATABASE.to_string())));
        assert!(incident.detail.starts_with(rtdb_log::errors::CUT_EVIDENCE.name) && !incident.detail.contains("does not verify"));

        let heard = hears(full());
        assert_eq!((heard.code.clone(), heard.effect()), (crate::errors::WRITES_STOPPED, OutcomeEffect::NotApplied));
        assert_eq!(heard.context.get("cause").and_then(|cause| cause.as_str()), Some(rtdb_log::errors::CUT_EVIDENCE.name));
        assert_eq!(hears(no_writer()).code, rtdb_log::errors::NO_WRITER, "the writer serves");
        db.note_space(SpaceAct::Cut, None);
        assert!(db.space_watch.told().is_some(), "a cut that succeeds says nothing of the roll");
        db.note_space(SpaceAct::Roll, None);
        assert_eq!(hears(full()), full());
    }
}
