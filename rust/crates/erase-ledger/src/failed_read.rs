//! What a failed read says of the thing that was read. A caller that settles something for good asks here, and nowhere else.

use rtdb_value::error::{Anomaly, FaultKind, Kind, NotFoundKind};

/// What an error of a read says. A new error says [`Self::NotKnown`] until somebody decides here that it says more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailedRead {
    /// The store was asked and does not hold the thing.
    Absent,
    /// The thing is damaged, or its key was destroyed. No later read says more.
    Lost,
    /// Nothing. The read was stopped, refused or not answered, or something beside the thing has to be repaired first.
    NotKnown,
}

impl FailedRead {
    pub fn of(error: &Anomaly) -> Self {
        // Both have the kind of a damaged object, and neither says that the thing is damaged. An operator can repair a key home, and
        // a listing that broke off can be asked for again.
        if error.code.is_one_of(&[rtdb_blob::error::KEY_HOME_DAMAGED, rtdb_blob::error::INVALID_INVENTORY]) { return Self::NotKnown; }
        match error.kind {
            Kind::NotFound(NotFoundKind::MissingObject) => Self::Absent,
            Kind::Fault(FaultKind::CorruptObject | FaultKind::KeyLost | FaultKind::PlainCommitment) => Self::Lost,
            // `Internal` too: an I/O task that stopped has that kind, and so has a refusal that keepers which are down can cause.
            // So has every fault of an erase ledger, and that can be an object which a newer build reads. `Regressed` compares only
            // with what this process saw before, and another store or a later read can answer it.
            _ => Self::NotKnown,
        }
    }

    /// Whether no later read can answer otherwise.
    pub fn is_final(self) -> bool { !matches!(self, Self::NotKnown) }
}

#[cfg(test)]
mod tests {
    use rtdb_blob::error as blob;
    use rtdb_value::error::Code;

    use super::*;

    fn says(code: Code) -> FailedRead { FailedRead::of(&Anomaly::from_code(code, "read")) }

    #[test]
    fn a_read_that_was_stopped_or_refused_says_nothing_of_the_thing() {
        for code in [
            blob::TASK, blob::KEY_HOME_DAMAGED, blob::INVALID_INVENTORY, rtdb_log::errors::LOG_REGRESSED, blob::PERMISSION_DENIED, blob::READ_LEASE_EXPIRED, blob::READ_QUEUE_FULL, blob::IO, blob::CLOSED,
            blob::REMOTE, blob::KEY_HOME_BUSY, blob::UNIT_KEY_MISSING, rtdb_keys::errors::KEY_FILE_TASK, rtdb_keys::errors::KEY_HOME_FAULT,
            rtdb_log::errors::REFUSED_FAULT, rtdb_log::errors::REFUSED_NOT_FOUND,
            // What a segment key says whose state can't be read.
            rtdb_log::errors::REFUSED_UNAVAILABLE, rtdb_log::errors::REFUSED_BUSY, rtdb_log::errors::REFUSED_CONFLICT, rtdb_log::errors::REFUSED_INCORRECT,
            crate::errors::MASKING_MARK_MISSING, crate::errors::ERASE_LEDGER,
        ] {
            assert_eq!(says(code.clone()), FailedRead::NotKnown, "{code:?}");
        }
    }

    #[test]
    fn only_a_missing_object_is_absent_and_only_damage_or_a_lost_key_is_a_loss() {
        assert_eq!(says(blob::MISSING_OBJECT), FailedRead::Absent);
        for code in [blob::CORRUPT_UNIT, blob::INVALID_RANGE, blob::UNIT_UNREADABLE] {
            assert_eq!(says(code.clone()), FailedRead::Lost, "{code:?}");
        }
        assert!(FailedRead::Absent.is_final() && FailedRead::Lost.is_final() && !FailedRead::NotKnown.is_final());
    }
}
