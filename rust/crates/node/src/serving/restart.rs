//! A read that finds a file gone restarts on its database's newest root, so collection deletes an unreachable file
//! without waiting for the reads begun before it became unreachable.

use std::future::Future;

use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, Result};

/// How many times one read restarts before it refuses.
pub const READ_RESTARTS: u32 = 3;

/// Whether `error` is a file gone from under a read.
pub fn restarts(error: &Anomaly) -> bool {
    error.is(AnomalyKind::MissingObject) || restarts_code(&error.code)
}

/// [`restarts`] for an error that reached the caller as its wire code alone.
pub fn restarts_code(code: &str) -> bool {
    code == "rtdb.storage/missing-object"
}

pub fn restarts_exhausted() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/read-restarts-exhausted",
        "The read's files went missing on every root it restarted on; retry")
}

/// Runs `read` until it answers, fails for another reason, or has restarted [`READ_RESTARTS`] times.
/// Each attempt selects its own root, so every restart reads the newest; an attempt answers whole or not at all.
pub async fn on_newest_root<T, F, Fut>(mut read: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut restarted = 0;
    loop {
        match read().await {
            Err(error) if restarts(&error) && restarted == READ_RESTARTS => {
                tracing::warn!(code = %error.code, "A read lost a file on every root it restarted on");
                return Err(restarts_exhausted());
            }
            Err(error) if restarts(&error) => {
                tracing::debug!(code = %error.code, "A read lost a file; restarting on the newest root");
                restarted += 1;
            }
            answered => return answered,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    fn missing() -> Anomaly {
        Anomaly::new(AnomalyCategory::NotFound, "rtdb.storage/missing-object", "gone").with_kind(AnomalyKind::MissingObject)
    }

    #[tokio::test]
    async fn a_read_that_keeps_losing_files_refuses_after_the_bound() {
        let attempts = AtomicU32::new(0);
        let error = on_newest_root(|| async { attempts.fetch_add(1, Ordering::Relaxed); Err::<(), _>(missing()) }).await.unwrap_err();
        assert_eq!(error.code, "rtdb/read-restarts-exhausted");
        assert_eq!(attempts.load(Ordering::Relaxed), READ_RESTARTS + 1);
    }

    #[tokio::test]
    async fn any_other_failure_is_returned_at_once() {
        let attempts = AtomicU32::new(0);
        let error = on_newest_root(|| async {
            attempts.fetch_add(1, Ordering::Relaxed);
            Err::<(), _>(Anomaly::incorrect("test/other", "other"))
        }).await.unwrap_err();
        assert_eq!((error.code.as_str(), attempts.load(Ordering::Relaxed)), ("test/other", 1));
    }
}
