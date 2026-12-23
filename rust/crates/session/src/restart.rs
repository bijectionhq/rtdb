//! A read that finds a file gone restarts on its database's newest root, so collection deletes an unreachable file
//! without waiting for the reads begun before it became unreachable. A read that finds a file unreadable restarts
//! once: an erase pass punctures a file once its successor is recorded, and a read whose root it selected before then
//! reads the successor from the newest root.
//!
//! Decisions key strictly on the typed [`Kind`] — never on code text (Pass N §3.1, I09-13).

use rtdb_value::error::{Anomaly, Code, FaultKind, Kind, NotFoundKind, Result, UnavailableKind};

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
        _ => Loss::Other,
    }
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
    if loss(&error) != Loss::Missing {
        return error;
    }
    Anomaly::from_code(
        ROOT_COLLECTED,
        "The root this read was built on was collected after part of its answer was delivered; retry",
    )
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
    fn any_other_failure_is_returned_at_once() {
        let other = failed("test/other", Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
        assert_eq!(ReadRestarts::default().retry(other).unwrap_err().code.name, "test/other");
    }

    #[test]
    fn a_file_lost_after_delivery_is_told_as_a_collected_root() {
        assert_eq!(after_delivery(missing()).code, ROOT_COLLECTED);
        assert_eq!(after_delivery(punctured()).kind, Kind::Fault(FaultKind::KeyLost));
    }
}
