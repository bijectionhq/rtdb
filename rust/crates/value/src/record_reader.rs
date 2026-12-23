//! The refusals of a reader of stored records.

use std::collections::BTreeSet;

use crate::{error::{Anomaly, Code, Result}, record_field};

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
        field.ok_or_else(|| self.refused(format!("{} requires {what}", self.record)))
    }

    /// The value of `field`, which is there and has exactly `N` bytes.
    pub fn fixed<const N: usize>(&self, field: Option<impl AsRef<[u8]>>, what: &str) -> Result<[u8; N]> {
        field.and_then(|bytes| record_field::fixed(bytes.as_ref()))
            .ok_or_else(|| self.refused(format!("{} requires {N} bytes for {what}", self.record)))
    }

    /// Refuses an entry that was not `new` to the entries read so far.
    pub fn once(&self, new: bool, what: &str) -> Result<()> {
        if new { Ok(()) } else { Err(self.refused(format!("{} names {what} twice", self.record))) }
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
        if record_field::ascends(entries, before) { Ok(()) } else {
            Err(self.refused(format!("{} requires {what} in ascending order, each once", self.record)))
        }
    }

    fn refused(&self, message: String) -> Anomaly { Anomaly::from_code(self.code.clone(), message) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{FaultKind, Kind};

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
    }
}
