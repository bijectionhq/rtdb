//! A read that finds a file gone restarts on its database's newest root, so collection deletes an unreachable file
//! without waiting for the reads begun before it became unreachable. A read that finds a file unreadable restarts
//! once: an erase pass punctures a file once its successor is recorded, and a read whose root it selected before then
//! reads the successor from the newest root.
//!
//! Decisions key strictly on the typed [`Kind`] — never on code text (Pass N §3.1, I09-13).

use std::future::Future;

use rtdb_value::error::{Anomaly, Code, FaultKind, Kind, NotFoundKind, Result, UnavailableKind};

/// How many times one read restarts before it refuses.
pub const READ_RESTARTS: u32 = 3;

const RESTARTS_EXHAUSTED: Code = Code::new(
    "rtdb.session/read-restarts-exhausted",
    Kind::Unavailable(UnavailableKind::ReadRestartsExhausted),
);

const ROOT_COLLECTED: Code = Code::new(
    "rtdb.session/root-collected",
    Kind::Unavailable(UnavailableKind::Unavailable),
);

/// Whether `error` is a file gone from under a read.
pub fn restarts(error: &Anomaly) -> bool {
    matches!(error.kind, Kind::NotFound(NotFoundKind::MissingObject))
}

pub fn restarts_exhausted() -> Anomaly {
    Anomaly::from_code(
        RESTARTS_EXHAUSTED,
        "The read's files went missing on every root it restarted on; retry",
    )
}

/// A lost file once part of an answer has been delivered: the read fails retryably rather than finishing from
/// another root.
pub fn after_delivery(error: Anomaly) -> Anomaly {
    if !restarts(&error) {
        return error;
    }
    Anomaly::from_code(
        ROOT_COLLECTED,
        "The root this read was built on was collected after part of its answer was delivered; retry",
    )
}

/// Whether `error` is a unit a read could not open, which an erase pass's puncture leaves until the read follows the
/// unit's successor.
pub fn unreadable(error: &Anomaly) -> bool {
    matches!(error.kind, Kind::Fault(FaultKind::CorruptObject))
}

/// Passive: one read's restarts so far, for a caller that cannot hand its attempts to [`on_newest_root`].
#[derive(Debug, Default)]
pub struct ReadRestarts {
    missing: u32,
    unreadable: bool,
}

/// Alias kept for existing callers inside the workspace.
pub type Restarts = ReadRestarts;

impl ReadRestarts {
    /// `Ok` when the read that failed with `error` restarts; otherwise the error it fails with.
    pub fn retry(&mut self, error: Anomaly) -> Result<()> {
        if unreadable(&error) && !self.unreadable {
            tracing::debug!(code = %error.code.name, "A read found a unit unreadable; restarting once on the newest root");
            self.unreadable = true;
            return Ok(());
        }
        if !restarts(&error) {
            return Err(error);
        }
        if self.missing == READ_RESTARTS {
            tracing::warn!(code = %error.code.name, "A read lost a file on every root it restarted on");
            return Err(restarts_exhausted());
        }
        tracing::debug!(code = %error.code.name, "A read lost a file; restarting on the newest root");
        self.missing += 1;
        Ok(())
    }
}

/// Runs `read` until it answers, fails for another reason, or has restarted [`READ_RESTARTS`] times.
/// Each attempt selects its own root, so every restart reads the newest; an attempt answers whole or not at all.
pub async fn on_newest_root<T, F, Fut>(mut read: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut restarts = ReadRestarts::default();
    loop {
        match read().await {
            Err(error) => restarts.retry(error)?,
            answered => return answered,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    fn missing() -> Anomaly {
        Anomaly::from_code(
            Code::new(
                "rtdb.storage/missing-object",
                Kind::NotFound(NotFoundKind::MissingObject),
            ),
            "gone",
        )
    }

    #[tokio::test]
    async fn a_read_that_keeps_losing_files_refuses_after_the_bound() {
        let attempts = AtomicU32::new(0);
        let error = on_newest_root(|| async {
            attempts.fetch_add(1, Ordering::Relaxed);
            Err::<(), _>(missing())
        })
        .await
        .unwrap_err();
        assert_eq!(error.kind, Kind::Unavailable(UnavailableKind::ReadRestartsExhausted)
        );
        assert_eq!(attempts.load(Ordering::Relaxed), READ_RESTARTS + 1);
    }

    fn punctured() -> Anomaly {
        Anomaly::from_code(
            Code::new(
                "rtdb.unit-store/unit-unreadable",
                Kind::Fault(FaultKind::CorruptObject),
            ),
            "punctured",
        )
    }

    #[tokio::test]
    async fn a_read_that_finds_a_unit_punctured_under_its_root_answers_from_the_newest() {
        let attempts = AtomicU32::new(0);
        let answer = on_newest_root(|| async {
            match attempts.fetch_add(1, Ordering::Relaxed) {
                0 => Err(punctured()),
                _ => Ok("from the successor"),
            }
        })
        .await
        .unwrap();
        assert_eq!((answer, attempts.load(Ordering::Relaxed)), ("from the successor", 2));
    }

    #[tokio::test]
    async fn a_unit_still_unreadable_on_the_newest_root_is_returned_after_one_restart() {
        let attempts = AtomicU32::new(0);
        let error = on_newest_root(|| async {
            attempts.fetch_add(1, Ordering::Relaxed);
            Err::<(), _>(punctured())
        })
        .await
        .unwrap_err();
        assert_eq!(
            (error.kind, attempts.load(Ordering::Relaxed)),
            (Kind::Fault(FaultKind::CorruptObject), 2)
        );
    }

    #[tokio::test]
    async fn any_other_failure_is_returned_at_once() {
        let attempts = AtomicU32::new(0);
        let error = on_newest_root(|| async {
            attempts.fetch_add(1, Ordering::Relaxed);
            Err::<(), _>(Anomaly::from_code(rtdb_value::error::Code::new("test/other", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "other"))
        })
        .await
        .unwrap_err();
        assert_eq!((error.code.name, attempts.load(Ordering::Relaxed)), ("test/other", 1));
    }
}
