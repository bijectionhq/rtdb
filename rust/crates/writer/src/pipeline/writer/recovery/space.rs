//! Tells an operator of a log that gives no space back.
//!
//! A writer frees its log with a cut, the publication of a root, a roll and the drop of a rolled segment. Where one of them is
//! refused again and again, the writer serves on until the log is full, and then refuses every write. So each of them is judged
//! by the rule for a recovery ([`lasting`]): a refusal that no later attempt changes is told at the first one, and one that does
//! not end is told by the timer beside the turns of the writer. A refusal is over once nothing is left for its act to do.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod space_step;

use std::collections::BTreeMap;

use super::{*, lasting::{Attempt, Failing, Left}};
use space_step::Activity;

pub(in crate::pipeline) use lasting::SpaceAct;

/// Where the log stood when an act began or was refused.
#[derive(Clone, Copy)]
struct Place {
    segment: Lsn,
    root: Option<Lsn>,
    answered: bijection_effects::Tick,
}

struct Mark {
    failing: Failing,
    activity: Activity<Anomaly>,
    place: Place,
}

/// The acts that run, or were refused and still have something to do. The writer, its published status and the timer beside
/// its turns share it.
#[derive(Clone, Default)]
pub(in crate::pipeline) struct SpaceWatch(Arc<std::sync::Mutex<BTreeMap<SpaceAct, Mark>>>);

impl SpaceWatch {
    fn acts(&self) -> std::sync::MutexGuard<'_, BTreeMap<SpaceAct, Mark>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// What keeps the log from giving space back, once an operator was told of it.
    pub(in crate::pipeline) fn told(&self) -> Option<Anomaly> {
        self.acts().values().find(|mark| space_step::visible(mark.failing.told)).map(Mark::cause)
    }

    /// No writer is on the seat.
    pub(in crate::pipeline) fn over(&self) { self.acts().clear(); }

    /// `act` succeeded, so what was refused of it before says nothing any more.
    fn succeeded(&self, act: SpaceAct) { self.acts().remove(&act); }

    /// No attempt of `act` runs any more, and the last one says nothing.
    pub(in crate::pipeline) fn stopped(&self, act: SpaceAct) {
        let mut acts = self.acts();
        let Some(mark) = acts.remove(&act) else { return };
        if let Some(activity) = space_step::after_stop(mark.activity) {
            acts.insert(act, Mark { activity, ..mark });
        }
    }

    /// An attempt of `act` stands so at `at`: it runs, or was `refused`. Answers what an operator is told now, and for how long
    /// it has been.
    fn judge(&self, act: SpaceAct, attempt: Attempt, at: u64, place: Option<Place>, refused: Option<&Anomaly>) -> Option<(Anomaly, u64)> {
        let mut acts = self.acts();
        let held = acts.get(&act);
        let place = place.or(held.map(|held| held.place))?;
        let after = lasting::after(held.map(|held| held.failing), attempt, at);
        let failing = after.failing?;
        let previous = held.and_then(Mark::refusal).cloned();
        let activity = space_step::activity(previous, refused.cloned());
        let mark = Mark { failing, activity, place };
        let told = after.tell.then(|| (mark.cause(), at.saturating_sub(failing.since)));
        acts.insert(act, mark);
        told
    }

    /// When the acts that run have to be judged next.
    pub(super) fn judged_next(&self) -> Option<u64> {
        self.acts().values().fold(None, |held, mark| {
            space_step::next_due(held, space_step::running(&mark.activity), lasting::judged_next(mark.failing))
        })
    }
}

impl Mark {
    fn refusal(&self) -> Option<&Anomaly> {
        match &self.activity {
            Activity::Running(previous) => previous.as_ref(),
            Activity::Refused(error) => Some(error),
        }
    }

    fn cause(&self) -> Anomaly {
        self.refusal().cloned().unwrap_or_else(|| Anomaly::from_code(crate::errors::SPACE_UNANSWERED, "An act that frees log space has not ended yet"))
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
        match refused {
            None => self.space_watch.succeeded(act),
            Some(refused) => self.judge_space(act, Some(refused)),
        }
    }

    /// `act` begins, or its next step does. A step that hangs is told by the timer beside the turns of the writer. Each step has
    /// its own time, unless the act was refused before.
    pub(in crate::pipeline) fn begin_space(&self, act: SpaceAct) {
        self.space_watch.stopped(act);
        self.judge_space(act, None);
        self.recovery_watch.0.began.notify_one();
    }

    /// Lets the refusals go whose work was done on another path.
    pub(in crate::pipeline) fn settle_space(&self) {
        let mut acts = self.space_watch.acts();
        if acts.is_empty() { return; }
        let (Some(now), Some(state), Some(seat)) = (self.space_place(), self.seat.phase.prefix(), self.db_log.seat()) else { return };
        let sealed = !seat.stand().tail.is_empty();
        let live = state.transactions.head().live().latest_completed_tx().is_some();
        acts.retain(|act, mark| space_step::keep_mark(space_step::running(&mark.activity), lasting::stands(*act, Left {
            sealed, cut: state.cut.is_some(), live,
            same_segment: mark.place.segment == now.segment, same_root: mark.place.root == now.root,
            unanswered: mark.place.answered == now.answered,
        })));
    }

    fn space_place(&self) -> Option<Place> {
        Some(Place {
            segment: self.db_log.seat()?.stand().segment.genesis.base,
            root: self.seat.phase.prefix()?.newest_root().map(|root| root.at),
            answered: self.seat.phase.writer()?.answered,
        })
    }

    fn judge_space(&self, act: SpaceAct, refused: Option<&Anomaly>) {
        // Without a writer nothing fills the log, and what keeps the database from one is told of itself.
        let (Some(writer), Some(place)) = (self.seat.phase.writer(), self.space_place()) else { return };
        let attempt = Attempt::Unfinished { epoch: writer.writer_epoch.epoch.0, passes: refused.is_none_or(may_pass) };
        let at = self.recovery_watch.elapsed(self.monotonic().now());
        if let Some((cause, lasted_ns)) = self.space_watch.judge(act, attempt, at, Some(place), refused) {
            self.recovery_watcher().tell_space(act, &cause, lasted_ns);
        }
    }
}

impl RecoveryWatcher {
    /// Judges the acts that run at `at`. One that has not ended may still end by itself.
    pub(super) fn ask_space(&self, at: u64) {
        let running: Vec<_> = self.space.acts().iter().filter_map(|(act, mark)| {
            space_step::timer_attempt(space_step::running(&mark.activity), mark.failing.epoch).map(|attempt| (*act, attempt))
        }).collect();
        for (act, (epoch, passes)) in running {
            if let Some((cause, lasted_ns)) = self.space.judge(act, Attempt::Unfinished { epoch, passes }, at, None, None) {
                self.tell_space(act, &cause, lasted_ns);
            }
        }
    }

    /// The code of the refusal goes into the line, and not its text, which can quote a row.
    fn tell_space(&self, act: SpaceAct, refused: &Anomaly, lasted_ns: u64) {
        let advice = advice(refused, "Look at the keepers, the object store and the key home, and at the load of the node: \
            the writer goes on by itself once they answer");
        self.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::LOG_SPACE_REFUSED_TOTAL, crate::errors::LOG_SPACE_REFUSED.name,
            format!("{}. The writer of this database cannot free space in its log ({act:?}), for {} seconds now. Writes go on or \
                wait until the log is full, and each one is refused from then on. What was acknowledged stays committed. Do not \
                reset or drop the database, and do not declare a loss. {advice}", refused.code.name, space_step::seconds(lasted_ns)),
        ).with_database(self.database.to_string()));
        tracing::warn!(metric = crate::incidents::LOG_SPACE_REFUSED_TOTAL, database = %self.database,
            code = %refused.code.name, ?act, "The log cannot give space back");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{Cell, DATABASE};

    #[test]
    fn stopping_a_retry_remembers_its_last_refusal_without_rearming_the_timer() {
        let retry = space_step::activity(Some(7), None);
        assert!(space_step::running(&retry));
        let stopped = space_step::after_stop(retry).unwrap();
        assert!(!space_step::running(&stopped));
        assert!(matches!(stopped, Activity::Refused(7)));
        assert!(space_step::after_stop(space_step::activity::<u8>(None, None)).is_none());
        assert!(matches!(space_step::activity(Some(7), Some(8)), Activity::Refused(8)));
    }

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

    #[tokio::test]
    async fn a_refusal_ends_when_another_path_did_the_work() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        let damaged = Anomaly::from_code(rtdb_log::errors::CUT_EVIDENCE, "a frame that does not verify");
        let stays = |db: &WriterCore, act| {
            db.space_watch.over();
            db.note_space(act, Some(&damaged));
            assert!(db.space_watch.told().is_some());
            db.settle_space();
            db.space_watch.told().is_some()
        };
        assert!(!stays(&db, SpaceAct::Drop), "no rolled segment is left");
        assert!(!stays(&db, SpaceAct::Publish), "no cut waits for a root");
        assert!(stays(&db, SpaceAct::Roll), "the writer still appends to that segment");
        assert!(stays(&db, SpaceAct::Probe), "no append was answered since");
        db.apply_transaction(&crate::pipeline::tests::put(1, 1, "row")).await.unwrap();
        db.settle_space();
        assert!(db.space_watch.told().is_none(), "the keepers took a write");
        assert!(stays(&db, SpaceAct::Cut), "the row is in no root");
        db.flush_writer().flush().await.unwrap();
        db.settle_space();
        assert!(db.space_watch.told().is_none(), "a flush published the row");
    }

    #[tokio::test(start_paused = true)]
    async fn an_act_that_hangs_while_the_writer_serves_is_told_after_a_minute_and_again() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let db = cell.writer(DATABASE, 1).await;
        let watcher = db.recovery_watcher();
        let told = || cell.incidents.count(crate::incidents::LOG_SPACE_REFUSED_TOTAL);
        let hangs = |seconds| tokio::time::timeout(std::time::Duration::from_secs(seconds), watcher.beside(std::future::pending::<()>()));

        db.begin_space(SpaceAct::Cut);
        assert!(hangs(50).await.is_err());
        db.begin_space(SpaceAct::Cut);
        assert!(hangs(50).await.is_err());
        assert_eq!(told(), 0, "each step of a cut has its own minute");
        assert!(hangs(20).await.is_err());
        assert_eq!(told(), 1);
        assert_eq!(db.space_watch.told().unwrap().code, crate::errors::SPACE_UNANSWERED);
        db.settle_space();
        assert!(db.space_watch.told().is_some(), "it still runs");
        assert!(hangs(60).await.is_err());
        assert_eq!(told(), 2);
        db.note_space(SpaceAct::Cut, None);
        assert!(hangs(300).await.is_err());
        assert_eq!((told(), db.space_watch.told().is_none()), (2, true));
        db.begin_space(SpaceAct::Drop);
        db.space_watch.stopped(SpaceAct::Drop);
        assert!(hangs(300).await.is_err());
        assert_eq!(told(), 2);
    }
}
