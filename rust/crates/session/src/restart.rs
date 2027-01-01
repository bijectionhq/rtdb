//! A read that finds a file gone restarts on its database's newest root, so collection deletes an unreachable file
//! without waiting for the reads begun before it became unreachable. A read that finds a file unreadable restarts
//! once: an erase pass punctures a file once its successor is recorded, and a read whose root it selected before then
//! reads the successor from the newest root. A read whose masks miss an erase that its files already show restarts once
//! too, on a fresh basis.
//!
//! A read of an open transaction that keeps its snapshot does not restart: every attempt reads the same files under the
//! same masks. It is refused as a serialization failure, which asks the client for a new transaction.
//!
//! [`on_newest_root`] is the only loop that restarts a read. It takes the typed error of an attempt, so a protocol encodes a
//! status only for the error that the read ends with.
//!
//! Decisions key strictly on the typed [`Kind`] and [`Code`] — never on code text (Pass N §3.1, I09-13).

use rtdb_value::error::public;
use rtdb_database::{DatabaseHandle, read_progress::erased_since_basis};
use rtdb_query::DeliveryGuard;
pub use rtdb_query::LostFile;
use rtdb_value::error::{Anomaly, Code, ConflictKind, Kind, Result, UnavailableKind};

use crate::StatementRead;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod told_step;

pub use step::Snapshot;
pub(crate) use step::snapshot_for;
use step::{Loss, Next, Restarted, next};
use told_step::{Newest, Told, file_at_root, newest_answer, told};

const RESTARTS_EXHAUSTED: Code = public::READ_RESTARTS_EXHAUSTED.named("rtdb.session/read-restarts-exhausted");

const ROOT_COLLECTED: Code = Code::new(
    "rtdb.session/root-collected",
    Kind::Unavailable(UnavailableKind::Unavailable),
);

/// What an attempt that failed with `error` lost.
fn loss(error: &Anomaly) -> Loss {
    match error.code.detail {
        Some(public::MISSING_OBJECT) => Loss::Missing,
        Some(public::KEY_LOST) => Loss::Erased { key_lost: true },
        _ => unnamed_loss(error),
    }
}

/// What was lost where the error names neither the file nor the key.
fn unnamed_loss(error: &Anomaly) -> Loss {
    match error.code.detail {
        _ if matches!(error.kind, Kind::Conflict(ConflictKind::EraseRetired)) => Loss::Erased { key_lost: false },
        Some(public::CORRUPT_OBJECT) => Loss::Damaged,
        _ => step::coded_loss(erased_since_basis(error), error.code.is(&ROOT_COLLECTED)),
    }
}

impl Snapshot {
    /// `error` of a read from this snapshot, as its client is told it. Where the snapshot belongs to an open transaction and
    /// is not to be read any more, the client is asked for a new transaction.
    pub fn told(self, error: Anomaly) -> Anomaly {
        self.told_after(error, false)
    }

    pub(crate) fn told_after(self, error: Anomaly, stopped: bool) -> Anomaly {
        if !step::needs_transaction(self, stopped, loss(&error)) { return error; }
        superseded().with_context("cause", error.diagnostic_code().into())
    }
}

/// What the client of an open transaction is told once its snapshot is not to be read any more.
pub(crate) fn superseded() -> Anomaly {
    Anomaly::from_code(crate::errors::SERIALIZATION_FAILURE,
        "An erase or a newer root overtook the snapshot of this transaction. Roll the transaction back and begin a new one: a repeat of the statement reads the same snapshot")
}

pub fn restarts_exhausted() -> Anomaly {
    Anomaly::from_code(
        RESTARTS_EXHAUSTED,
        "The read's files went missing on every root it restarted on; retry",
    )
}

/// The error of `read` that lost a file, as it is told or given to [`on_newest_root`]. The read cannot finish from
/// another root, so it fails, and retryably where a new read answers: the file is gone, or the newest root reads another one in
/// its place. A file that the newest root still reads is lost for every read, and the error says so.
/// `still_reads` asks the newest root. A question that fails says nothing of the loss, so the client is asked to read again: a
/// file that is lost for every read fails that one before a row is delivered, and it is told so. An erase that outran the
/// masks of the read leaves the error as it is, which already tells the caller to open the read again.
pub async fn loss_judged_by<F: Future<Output = Result<bool>>>(
    error: Anomaly, read: &StatementRead, still_reads: impl FnOnce(LostFile) -> F,
) -> Anomaly {
    let loss = loss(&error);
    let lost = if step::examines_file(loss) { read.0.lost_file(&error) } else { None };
    let newest = match lost {
        None => Newest::NotAsked,
        Some(lost) => newest_answer(still_reads(lost).await),
    };
    report_loss(error, told(loss == Loss::Missing, newest))
}

fn report_loss(error: Anomaly, answer: Told) -> Anomaly {
    let why = match answer {
        Told::Loss => return error,
        Told::Replaced => "A newer root replaced the one this read was built on; retry",
        Told::Unsettled => "The read lost a file, and this node cannot confirm whether a newer root replaced it; retry",
    };
    Anomaly::from_code(ROOT_COLLECTED, why).with_context("cause", error.diagnostic_code().into())
}

/// [`loss_judged_by`] of a statement that asks the newest root through its own delivery guard.
pub async fn judged_loss(error: Anomaly, read: &StatementRead) -> Anomaly {
    match read.0.delivery_guard() {
        DeliveryGuard::Judged(guard) => loss_judged_by(error, read, |lost| async move { guard.still_reads(&lost).await }).await,
        DeliveryGuard::Unguarded(_) => {
            let answer = told(loss(&error) == Loss::Missing, Newest::NotAsked);
            report_loss(error, answer)
        }
    }
}

/// Whether the newest root of `database` reads the file that a read lost. The head is confirmed, because a writer that lost the
/// database to another node still serves the root that its successor replaced.
pub async fn still_reads(database: &DatabaseHandle, lost: &LostFile) -> Result<bool> {
    let head = database.linearizable_head().await?.into_head();
    let lost = file_at_root(u128::from_be_bytes(head.cut().basis.database_id()), u128::from_be_bytes(lost.database), lost)
        .ok_or_else(|| Anomaly::from_code(rtdb_history::attachment::errors::DATABASE_NOT_HELD, "The lost file belongs to another database than this one"))?;
    head.reads_file(&lost.table, &lost.file).await
}

/// Runs `attempt` until it answers, again on the newest root while a file that it needs has gone. Each attempt selects its own
/// root, so a restart reads the newest one. An attempt has no effect and delivers none of its answer, because another may
/// follow it, and [`loss_judged_by`] judges the loss of one that began to read.
///
/// An attempt owns `state` while it runs and hands it back with its outcome: the session that it borrows, and what only the
/// first attempt has. `snapshot` is what the next attempt would read from, asked once an attempt has failed.
pub async fn on_newest_root<S, T, Attempt>(
    mut state: S, snapshot: impl Fn(&S) -> Snapshot, mut attempt: impl FnMut(S) -> Attempt,
) -> Result<T>
where
    Attempt: Future<Output = (S, Result<T>)>,
{
    let mut restarts = ReadRestarts::default();
    loop {
        let (handed_back, outcome) = attempt(state).await;
        state = handed_back;
        match outcome {
            Err(error) => restarts.retry(error, snapshot(&state))?,
            answered => return answered,
        }
    }
}

/// Passive: one read's restarts so far.
#[derive(Debug, Default)]
struct ReadRestarts(Restarted);

impl ReadRestarts {
    /// `Ok` when the read that failed with `error` restarts; otherwise the error it fails with. `snapshot` is what the
    /// next attempt would read from.
    fn retry(&mut self, error: Anomaly, snapshot: Snapshot) -> Result<()> {
        match next(self.0, loss(&error), snapshot) {
            Next::Restart(restarted) => {
                tracing::debug!(code = error.code.name, "A read lost a file or a unit; restarting on the newest root");
                self.0 = restarted;
                Ok(())
            }
            Next::Exhausted => {
                tracing::warn!(code = error.code.name, "A read lost a file on every root it restarted on");
                Err(restarts_exhausted())
            }
            Next::Superseded => {
                tracing::debug!(code = error.code.name, "An open transaction lost its snapshot");
                Err(superseded().with_context("cause", error.diagnostic_code().into()))
            }
            Next::Fail => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{*, step::READ_RESTARTS};

    fn failed(name: &'static str, kind: Kind) -> Anomaly { Anomaly::from_code(Code::new(name, kind), "lost") }
    fn missing() -> Anomaly { Anomaly::from_code(public::MISSING_OBJECT.named("rtdb.storage/missing-object"), "lost") }
    fn punctured() -> Anomaly { Anomaly::from_code(public::KEY_LOST.named("rtdb/unit-unreadable"), "lost") }
    fn damaged() -> Anomaly { Anomaly::from_code(public::CORRUPT_OBJECT.named("rtdb.storage/corrupt-unit"), "lost") }

    #[test]
    fn a_loss_that_a_newer_root_may_cure_is_never_told_as_final() {
        let judged = || Anomaly::from_code(ROOT_COLLECTED, "retry").with_context("cause", punctured().diagnostic_code().into());
        let mut restarts = ReadRestarts::default();
        for _ in 0..READ_RESTARTS { restarts.retry(judged(), Snapshot::Renewed).unwrap(); }
        assert_eq!(restarts.retry(judged(), Snapshot::Renewed).unwrap_err().code, RESTARTS_EXHAUSTED);
        assert_eq!(ReadRestarts::default().retry(judged(), Snapshot::Kept).unwrap_err().code, crate::errors::SERIALIZATION_FAILURE);
    }

    #[test]
    fn a_fresh_read_can_spend_both_restart_allowances() {
        let mut restarts = ReadRestarts::default();
        for _ in 0..READ_RESTARTS {
            restarts.retry(missing(), Snapshot::Renewed).unwrap();
        }
        restarts.retry(damaged(), Snapshot::Renewed).unwrap();
        assert_eq!(restarts.retry(damaged(), Snapshot::Renewed).unwrap_err().code.detail.unwrap(), public::CORRUPT_OBJECT);
        assert_eq!(restarts.retry(missing(), Snapshot::Renewed).unwrap_err().code, RESTARTS_EXHAUSTED);
    }

    #[test]
    fn a_read_that_keeps_losing_files_refuses_after_the_bound() {
        let mut restarts = ReadRestarts::default();
        for _ in 0..READ_RESTARTS {
            restarts.retry(missing(), Snapshot::Renewed).unwrap();
        }
        assert_eq!(restarts.retry(missing(), Snapshot::Renewed).unwrap_err().code.detail.unwrap(), public::READ_RESTARTS_EXHAUSTED);
    }

    #[test]
    fn a_unit_still_unreadable_on_the_newest_root_is_returned_after_one_restart() {
        let mut restarts = ReadRestarts::default();
        restarts.retry(punctured(), Snapshot::Renewed).unwrap();
        restarts.retry(missing(), Snapshot::Renewed).unwrap();
        assert_eq!(restarts.retry(damaged(), Snapshot::Renewed).unwrap_err().code.detail.unwrap(), public::CORRUPT_OBJECT);
        assert_eq!(restarts.retry(punctured(), Snapshot::Renewed).unwrap_err().code.detail.unwrap(), public::KEY_LOST);
    }

    #[test]
    fn a_read_whose_masks_miss_an_erase_restarts_once_and_then_tells_the_client_to_open_it_again() {
        let torn = || Anomaly::from_code(rtdb_database::read_progress::ERASED_SINCE_BASIS, "an erase outran the read");
        let mut restarts = ReadRestarts::default();
        restarts.retry(torn(), Snapshot::Renewed).unwrap();
        let told = restarts.retry(torn(), Snapshot::Renewed).unwrap_err();
        assert!(erased_since_basis(&told));
        let retired = failed("rtdb.erasure/erase-retired", Kind::Conflict(ConflictKind::EraseRetired));
        ReadRestarts::default().retry(retired, Snapshot::Renewed).unwrap();
        assert!(matches!(told.kind, Kind::Busy(_)));
    }

    #[test]
    fn a_read_of_a_kept_snapshot_asks_for_a_new_transaction_at_once() {
        let torn = Anomaly::from_code(rtdb_database::read_progress::ERASED_SINCE_BASIS, "an erase outran the read");
        let retired = failed("rtdb.erasure/erase-retired", Kind::Conflict(ConflictKind::EraseRetired));
        assert_eq!(Snapshot::Kept.told(punctured()).code.detail, Some(public::KEY_LOST));
        assert_eq!(Snapshot::Kept.told_after(punctured(), true).code, crate::errors::SERIALIZATION_FAILURE);
        assert_eq!(Snapshot::Kept.told(retired.clone()).code, crate::errors::SERIALIZATION_FAILURE);
        assert_eq!(Snapshot::Kept.told(torn.clone()).code, crate::errors::SERIALIZATION_FAILURE);
        for lost in [torn, retired, missing(), punctured()] {
            let told = ReadRestarts::default().retry(lost.clone(), Snapshot::Kept).unwrap_err();
            assert_eq!(told.code, crate::errors::SERIALIZATION_FAILURE, "{lost:?}");
        }
        let told = ReadRestarts::default().retry(damaged(), Snapshot::Kept).unwrap_err();
        assert_eq!(told.code.detail, Some(public::CORRUPT_OBJECT), "a new transaction can meet the damage as well");
    }

    #[test]
    fn any_other_failure_is_returned_at_once() {
        let other = failed("test/other", Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
        assert_eq!(ReadRestarts::default().retry(other, Snapshot::Renewed).unwrap_err().code.name, "test/other");
    }

    /// Runs attempts that fail with `failures` in turn and then answer with their number.
    async fn attempts(failures: Vec<Anomaly>, snapshot: Snapshot) -> (u32, Result<u32>) {
        let (ran, failures) = (std::cell::Cell::new(0), std::cell::RefCell::new(failures.into_iter()));
        let (ran, failures) = (&ran, &failures);
        let outcome = on_newest_root(0_u32, |_| snapshot, |number| async move {
            ran.set(ran.get() + 1);
            let outcome = failures.borrow_mut().next().map_or(Ok(number), Err);
            (number + 1, outcome)
        }).await;
        (ran.get(), outcome)
    }

    #[tokio::test]
    async fn an_attempt_that_loses_a_file_hands_its_state_to_the_next_one() {
        let (ran, answer) = attempts(vec![missing(), missing()], Snapshot::Renewed).await;
        assert_eq!((ran, answer.unwrap()), (3, 2));
    }

    #[tokio::test]
    async fn no_attempt_follows_a_failure_that_a_newer_root_does_not_cure() {
        let other = failed("test/other", Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
        let (ran, refused) = attempts(vec![other], Snapshot::Renewed).await;
        assert_eq!((ran, refused.unwrap_err().code.name), (1, "test/other"));
        let (ran, kept) = attempts(vec![missing()], Snapshot::Kept).await;
        assert_eq!((ran, kept.unwrap_err().code), (1, crate::errors::SERIALIZATION_FAILURE));
        let (ran, exhausted) = attempts(vec![missing(); READ_RESTARTS as usize + 1], Snapshot::Renewed).await;
        assert_eq!((ran, exhausted.unwrap_err().code), (READ_RESTARTS + 1, RESTARTS_EXHAUSTED));
    }
}
