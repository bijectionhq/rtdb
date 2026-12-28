//! The refusals of a reader of stored records.

#[path = "record_reader_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_reader_step;
#[path = "record_reader_w35_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_reader_w35_step;

use record_reader_step::{self as step, Failure};
use std::collections::BTreeSet;

use rtdb_value::{error::{Anomaly, Code, Result}, record_field};

/// One kind of stored record, with the code its reader refuses under. An owner states it as a constant.
pub struct RecordReader {
    code: Code,
    /// The record in a sentence, such as `A register snapshot`.
    record: &'static str,
}

impl RecordReader {
    pub const fn new(code: Code, record: &'static str) -> Self { Self { code, record } }

    /// The value of `field`, which the record always holds.
    pub fn required<T>(&self, field: Option<T>, what: &str) -> Result<T> {
        step::required(field).map_err(|failure| self.refused(failure, what))
    }

    /// The value of `field`, which is there and has exactly `N` bytes.
    pub fn fixed<const N: usize>(&self, field: Option<impl AsRef<[u8]>>, what: &str) -> Result<[u8; N]> {
        let bytes = field.and_then(|bytes| record_field::fixed::<N>(bytes.as_ref()));
        step::fixed(bytes).map_err(|failure| self.refused(failure, what))
    }

    /// Refuses an entry that was not `new` to the entries read so far.
    pub fn once(&self, new: bool, what: &str) -> Result<()> {
        step::once(new).map_err(|failure| self.refused(failure, what))
    }

    /// The set of `members`, each of which the record names once.
    pub fn set<T: Ord>(&self, members: impl IntoIterator<Item = Result<T>>, what: &str) -> Result<BTreeSet<T>> {
        let mut set = BTreeSet::new();
        for member in members {
            self.once(set.insert(member?), what)?;
        }
        Ok(set)
    }

    /// Refuses `entries` of which one may not stand after the one before it.
    pub fn ascending<T>(&self, entries: &[T], before: impl Fn(&T, &T) -> bool, what: &str) -> Result<()> {
        let ordered = record_reader_w35_step::is_ordered(step::needs_order(entries.len()), record_field::ascends(entries, before));
        step::ascending(ordered).map_err(|failure| self.refused(failure, what))
    }

    fn refused(&self, failure: Failure, what: &str) -> Anomaly {
        let message = match failure {
            Failure::Missing => format!("{} requires {what}", self.record),
            Failure::Width(n) => format!("{} requires {n} bytes for {what}", self.record),
            Failure::Duplicate => format!("{} names {what} twice", self.record),
            Failure::Unordered => format!("{} requires {what} in ascending order, each once", self.record),
        };
        Anomaly::from_code(self.code.clone(), message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{FaultKind, Kind};

    const RECORD: RecordReader = RecordReader::new(Code::new("rtdb.test/record", Kind::Fault(FaultKind::Internal)), "A record");

    #[test]
    fn each_failed_check_refuses_under_the_code_of_the_record() {
        let refusals = [
            RECORD.required(None::<u8>, "a name").unwrap_err(),
            RECORD.fixed::<2>(None::<Vec<u8>>, "a name").unwrap_err(),
            RECORD.fixed::<2>(Some([1u8]), "a name").unwrap_err(),
            RECORD.set([Ok(1), Ok(1)], "a name").unwrap_err(),
            RECORD.ascending(&[2, 1], |left, right| left < right, "names").unwrap_err(),
        ];
        assert!(refusals.iter().all(|refusal| refusal.code.name == "rtdb.test/record"));
        assert_eq!(RECORD.fixed::<2>(Some(vec![1u8, 2]), "a name").unwrap(), [1, 2]);
        assert_eq!(RECORD.set([Ok(2), Ok(1)], "a name").unwrap(), BTreeSet::from([1, 2]));
        assert_eq!(RECORD.fixed::<0>(Some([0u8; 0]), "a name").unwrap(), [0u8; 0]);
        assert!(RECORD.ascending(&[1], |_, _| false, "names").is_ok());
        assert!(RECORD.ascending(&[1, 1], |a, b| a < b, "names").is_err());
    }
}
