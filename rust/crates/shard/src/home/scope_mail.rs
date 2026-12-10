//! Home's scope mail (SHARD-v2 §5.1 R56, R4): the scoped-erase jobs a due fired at home owes an owner seated on another node,
//! which that owner's seat pulls, runs on its own writer and reports back.
//!
//! `rtdb.shard.v1` is seat-to-home only, so home never calls a seat. A switch-over scan, a freeze clear or a post-purge compaction
//! the due runner fires for an owner whose writer runs on another node is posted here ([`Home::post_scope_job`]) as the
//! staging mail posts an edit ([`super::staging_mail`]). The seat pulls it with `ScopeWork`, runs
//! [`crate::ShardWriter::run_scope_job`] over the grounds its own node supplies, and answers its [`JobsReport`] with `ScopeDone`;
//! the fire at home that posted it is given that report ([`Home::scope_reported`]), and a fire that stopped waiting takes it at
//! its next ask ([`Home::take_scope_report`]).
//!
//! **Idempotent by due.** A job is named by its due ([`ScopeJobDue`]: the job, the owner, the placement version, the owner's
//! database and the erase it follows), so a post of the same due is the one already pending, and a delivery repeated after a lost
//! reply or a seat that crashed before it answered runs the job again, which is idempotent at the owner: what a run did is folded
//! in the owner's stream and the next run finds it done.
//!
//! **Soft state, durable truth.** The mail holds no fact the owner's stream does not. A job lost with a home that stopped was not
//! answered, its due is not settled, and the due runner fires it again, which posts it again. A report is kept only until the fire
//! that asked for it takes it, and at most [`SCOPE_REPORTS_HELD`] are kept: one dropped is a job the next fire runs again.

use std::{collections::{BTreeMap, VecDeque}, sync::Mutex, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::error::Result;
use rtdb_writer::due::ScopeJobDue;
use tokio::sync::Notify;

use super::Home;
use crate::JobsReport;

/// How long a fire at home waits, outside the writer, for the seat to run the job it posted before it answers that work is left:
/// the job stays posted, and its report is kept for the next fire.
pub const SCOPE_MAIL_WAIT: Duration = Duration::from_secs(30);

/// The most reports a seat answered that home keeps for the fires that have not taken them.
pub const SCOPE_REPORTS_HELD: usize = 1024;

#[derive(Default)]
struct Letters {
    /// The jobs owed each seat, in the order they were posted.
    pending: BTreeMap<ShardId, Vec<ScopeJobDue>>,
    /// The reports seats answered that no fire took yet, oldest first.
    reported: VecDeque<(ShardId, ScopeJobDue, JobsReport)>,
}

/// The jobs home owes each seat, and the reports the seats answered.
#[derive(Default)]
pub(super) struct ScopeMail {
    letters: Mutex<Letters>,
    /// Woken whenever a seat answered jobs.
    answered: Notify,
}

impl ScopeMail {
    fn lock(&self) -> std::sync::MutexGuard<'_, Letters> { self.letters.lock().unwrap_or_else(|error| error.into_inner()) }

    /// Posts `due` for `shard`'s seat unless it is pending already.
    pub(super) fn post(&self, shard: ShardId, due: ScopeJobDue) {
        let mut letters = self.lock();
        let queue = letters.pending.entry(shard).or_default();
        if !queue.contains(&due) {
            queue.push(due);
        }
    }

    pub(super) fn pending(&self, shard: ShardId) -> Vec<ScopeJobDue> { self.lock().pending.get(&shard).cloned().unwrap_or_default() }

    /// Settles the jobs `reports` names, each with what the seat's run did: a job not pending was settled already, and its newer
    /// report replaces the one held.
    pub(super) fn answer(&self, shard: ShardId, reports: Vec<(ScopeJobDue, JobsReport)>) {
        {
            let mut letters = self.lock();
            if let Some(queue) = letters.pending.get_mut(&shard) {
                queue.retain(|due| !reports.iter().any(|(answered, _)| answered == due));
                if queue.is_empty() {
                    letters.pending.remove(&shard);
                }
            }
            for (due, report) in reports {
                letters.reported.retain(|(held_shard, held, _)| !(*held_shard == shard && *held == due));
                letters.reported.push_back((shard, due, report));
            }
            while letters.reported.len() > SCOPE_REPORTS_HELD {
                letters.reported.pop_front();
            }
        }
        self.answered.notify_waiters();
    }

    /// Takes the report the seat of `shard` answered for `due`, if one is held.
    pub(super) fn take(&self, shard: ShardId, due: &ScopeJobDue) -> Option<JobsReport> {
        let mut letters = self.lock();
        let at = letters.reported.iter().position(|(held_shard, held, _)| *held_shard == shard && held == due)?;
        letters.reported.remove(at).map(|(_, _, report)| report)
    }

    /// Waits until the seat of `shard` answered `due`, or `wait` passes: the report, `None` where none came in time.
    pub(super) async fn until(&self, shard: ShardId, due: &ScopeJobDue, wait: Duration) -> Option<JobsReport> {
        let answered = async {
            loop {
                let notified = self.answered.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if let Some(report) = self.take(shard, due) {
                    return report;
                }
                notified.await;
            }
        };
        tokio::time::timeout(wait, answered).await.ok()
    }
}

impl Home {
    /// Posts `due`, a scoped-erase job owed by `shard`, an owner seated on another node, for that seat to run, and wakes the seats.
    /// Posting the same due twice is one post.
    pub fn post_scope_job(&self, shard: ShardId, due: ScopeJobDue) {
        self.scope_mail.post(shard, due);
        self.pushed.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// Takes the report `shard`'s seat answered for `due`, if one is held: a fire that stopped waiting is given it at its next ask.
    pub fn take_scope_report(&self, shard: ShardId, due: &ScopeJobDue) -> Option<JobsReport> { self.scope_mail.take(shard, due) }

    /// Waits, at most [`SCOPE_MAIL_WAIT`], until `shard`'s seat answered `due`: its report, `None` where it did not answer in time.
    pub async fn scope_reported(&self, shard: ShardId, due: &ScopeJobDue) -> Option<JobsReport> {
        self.scope_mail.until(shard, due, SCOPE_MAIL_WAIT).await
    }

    /// The jobs home owes `shard`'s seat, in order, which the seat holding it under `epoch` pulls (`HomeSide::scope_work`). A seat
    /// that is not the shard's now is refused `stale`.
    pub fn scope_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<ScopeJobDue>> {
        self.require_seat(shard, epoch)?;
        Ok(self.scope_mail.pending(shard))
    }

    /// Settles what the seat of `shard` under `epoch` answered: each job ran on its writer, with what the run did.
    pub fn scope_done(&self, shard: ShardId, epoch: u64, reports: Vec<(ScopeJobDue, JobsReport)>) -> Result<()> {
        self.require_seat(shard, epoch)?;
        self.scope_mail.answer(shard, reports);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn due(placed: u64) -> ScopeJobDue { ScopeJobDue::backfill(ShardId(1), placed, uuid::Uuid::from_bytes([7; 16])) }

    #[test]
    fn a_job_posted_twice_is_pending_once_and_its_answer_settles_it() {
        let mail = ScopeMail::default();
        mail.post(ShardId(1), due(3));
        mail.post(ShardId(1), due(3));
        mail.post(ShardId(1), due(4));
        assert_eq!(mail.pending(ShardId(1)), vec![due(3), due(4)]);
        assert!(mail.pending(ShardId(2)).is_empty(), "a job is owed one seat");
        let report = JobsReport { registered: 5, files: 2, ..Default::default() };
        mail.answer(ShardId(1), vec![(due(3), report.clone())]);
        assert_eq!(mail.pending(ShardId(1)), vec![due(4)]);
        assert_eq!(mail.take(ShardId(2), &due(3)), None, "a report is the answering seat's");
        assert_eq!(mail.take(ShardId(1), &due(3)), Some(report));
        assert_eq!(mail.take(ShardId(1), &due(3)), None, "a report is taken once");
    }

    #[test]
    fn a_repeated_answer_keeps_the_newer_report_and_the_held_reports_are_bounded() {
        let mail = ScopeMail::default();
        mail.answer(ShardId(1), vec![(due(3), JobsReport { waiting: true, ..Default::default() })]);
        mail.answer(ShardId(1), vec![(due(3), JobsReport::default())]);
        assert_eq!(mail.take(ShardId(1), &due(3)), Some(JobsReport::default()));
        for placed in 0..(SCOPE_REPORTS_HELD as u64 + 1) {
            mail.answer(ShardId(1), vec![(due(placed + 10), JobsReport::default())]);
        }
        assert_eq!(mail.take(ShardId(1), &due(10)), None, "the oldest report is dropped: its due runs again");
        assert!(mail.take(ShardId(1), &due(SCOPE_REPORTS_HELD as u64 + 10)).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_fire_waits_for_the_seat_s_answer_and_takes_none_when_it_never_comes() {
        let mail = std::sync::Arc::new(ScopeMail::default());
        mail.post(ShardId(1), due(3));
        let waiting = {
            let mail = std::sync::Arc::clone(&mail);
            tokio::spawn(async move { mail.until(ShardId(1), &due(3), SCOPE_MAIL_WAIT).await })
        };
        tokio::task::yield_now().await;
        mail.answer(ShardId(1), vec![(due(3), JobsReport { compacted: 1, ..Default::default() })]);
        assert_eq!(waiting.await.unwrap().map(|report| report.compacted), Some(1));

        mail.post(ShardId(1), due(4));
        assert_eq!(mail.until(ShardId(1), &due(4), SCOPE_MAIL_WAIT).await, None, "the job stays posted for the next fire");
        assert_eq!(mail.pending(ShardId(1)), vec![due(4)]);
    }
}
