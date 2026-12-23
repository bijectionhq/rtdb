//! A read that finds a file gone restarts on its database's newest root, so collection deletes an unreachable file
//! without waiting for the reads begun before it became unreachable. A read that finds a file unreadable restarts
//! once: an erase pass punctures a file once its successor is recorded, and a read whose root it selected before then
//! reads the successor from the newest root. A read whose masks miss an erase that its files already show restarts once
//! too, on a fresh basis.
//!
//! Decisions key strictly on the typed [`Kind`] and [`Code`] — never on code text (Pass N §3.1, I09-13).

use rtdb_database::{DatabaseHandle, read_progress::erased_since_basis};
use rtdb_query::DeliveryGuard;
pub use rtdb_query::LostFile;
use rtdb_value::error::{Anomaly, Code, FaultKind, Kind, NotFoundKind, Result, UnavailableKind};

use crate::StatementRead;

mod step;

use step::{Loss, Next, Restarted, next};

const RESTARTS_EXHAUSTED: Code = Code::new(
    "rtdb.session/read-restarts-exhausted",
    Kind::Unavailable(UnavailableKind::ReadRestartsExhausted),
);

const ROOT_COLLECTED: Code = Code::new(
    "rtdb.session/root-collected",
    Kind::Unavailable(UnavailableKind::Unavailable),
);

/// What an attempt that failed with `error` lost.
fn loss(error: &Anomaly) -> Loss {
    match error.kind {
        Kind::NotFound(NotFoundKind::MissingObject) => Loss::Missing,
        Kind::Fault(FaultKind::KeyLost | FaultKind::CorruptObject) => Loss::Unreadable,
        // The masks of the read miss an erase that its files show. A fresh basis reads the masks again.
        _ if erased_since_basis(error) => Loss::Unreadable,
        _ => Loss::Other,
    }
}

pub fn restarts_exhausted() -> Anomaly {
    Anomaly::from_code(
        RESTARTS_EXHAUSTED,
        "The read's files went missing on every root it restarted on; retry",
    )
}

/// The error of `read` that lost a file once part of its answer has been delivered. It cannot finish from another
/// root, so it fails, and retryably where a new read answers: the file is gone, or the newest root reads another one in
/// its place. A file that the newest root still reads is lost for every read, and the error says so.
/// `still_reads` asks the newest root. A question that fails leaves the error as it is, and so does an erase that outran the
/// masks of the read: its error already tells the caller to open the read again.
pub async fn after_delivery<F: Future<Output = Result<bool>>>(
    error: Anomaly, read: &StatementRead, still_reads: impl FnOnce(LostFile) -> F,
) -> Anomaly {
    let replaced = match loss(&error) {
        Loss::Missing => true,
        Loss::Unreadable => match read.0.lost_file(&error) {
            Some(lost) => still_reads(lost).await.is_ok_and(|reads| !reads),
            None => false,
        },
        Loss::Other => false,
    };
    if !replaced { return error; }
    Anomaly::from_code(
        ROOT_COLLECTED,
        "A newer root replaced the one this read was built on after part of its answer was delivered; retry",
    )
}

/// [`after_delivery`] of a statement that asks the newest root through its own delivery guard.
pub async fn after_guarded_delivery(error: Anomaly, read: &StatementRead) -> Anomaly {
    let DeliveryGuard::Judged(guard) = read.0.delivery_guard() else { return after_delivery(error, read, |_| async { Ok(true) }).await };
    after_delivery(error, read, |lost| async move { guard.still_reads(&lost).await }).await
}

/// Whether the head that `database` serves now reads the file that a read lost.
pub async fn still_reads(database: &DatabaseHandle, lost: &LostFile) -> Result<bool> {
    let head = database.applied_head().await?;
    if head.cut().basis.database_id() != lost.database { return Ok(true); }
    head.reads_file(&lost.table, &lost.file).await
}

/// Passive: one read's restarts so far. Each attempt selects its own root, so a restart reads the newest one. A read
/// restarts only while none of its answer has been delivered, and [`after_delivery`] tells a later loss.
#[derive(Debug, Default)]
pub struct ReadRestarts(Restarted);

impl ReadRestarts {
    /// `Ok` when the read that failed with `error` restarts; otherwise the error it fails with.
    pub fn retry(&mut self, error: Anomaly) -> Result<()> {
        match next(self.0, loss(&error)) {
            Next::Restart(restarted) => {
                tracing::debug!(code = %error.code.name, "A read lost a file or a unit; restarting on the newest root");
                self.0 = restarted;
                Ok(())
            }
            Next::Exhausted => {
                tracing::warn!(code = %error.code.name, "A read lost a file on every root it restarted on");
                Err(restarts_exhausted())
            }
            Next::Fail => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{*, step::READ_RESTARTS};

    fn failed(name: &'static str, kind: Kind) -> Anomaly { Anomaly::from_code(Code::new(name, kind), "lost") }
    fn missing() -> Anomaly { failed("rtdb.storage/missing-object", Kind::NotFound(NotFoundKind::MissingObject)) }
    fn punctured() -> Anomaly { failed("rtdb/unit-unreadable", Kind::Fault(FaultKind::KeyLost)) }
    fn damaged() -> Anomaly { failed("rtdb.storage/corrupt-unit", Kind::Fault(FaultKind::CorruptObject)) }

    #[test]
    fn a_read_that_keeps_losing_files_refuses_after_the_bound() {
        let mut restarts = ReadRestarts::default();
        for _ in 0..READ_RESTARTS {
            restarts.retry(missing()).unwrap();
        }
        assert_eq!(restarts.retry(missing()).unwrap_err().kind, Kind::Unavailable(UnavailableKind::ReadRestartsExhausted));
    }

    #[test]
    fn a_unit_still_unreadable_on_the_newest_root_is_returned_after_one_restart() {
        let mut restarts = ReadRestarts::default();
        restarts.retry(punctured()).unwrap();
        restarts.retry(missing()).unwrap();
        assert_eq!(restarts.retry(damaged()).unwrap_err().kind, Kind::Fault(FaultKind::CorruptObject));
        assert_eq!(restarts.retry(punctured()).unwrap_err().kind, Kind::Fault(FaultKind::KeyLost));
    }

    #[test]
    fn a_read_whose_masks_miss_an_erase_restarts_once_and_then_tells_the_client_to_open_it_again() {
        let torn = || Anomaly::from_code(rtdb_database::read_progress::ERASED_SINCE_BASIS, "an erase outran the read");
        let mut restarts = ReadRestarts::default();
        restarts.retry(torn()).unwrap();
        let told = restarts.retry(torn()).unwrap_err();
        assert!(erased_since_basis(&told));
        assert!(matches!(told.kind, Kind::Busy(_)));
    }

    #[test]
    fn any_other_failure_is_returned_at_once() {
        let other = failed("test/other", Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
        assert_eq!(ReadRestarts::default().retry(other).unwrap_err().code.name, "test/other");
    }

}
