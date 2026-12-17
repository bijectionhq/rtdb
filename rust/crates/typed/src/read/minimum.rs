use rtdb_index::section::{ContributorDigest, ValidSlice};
use rtdb_value::{error::{Anomaly, Result}, index_key::{KeyRange, successor}};

use crate::{model::Value as TypedValue, query::{Answer, Group}, seek::AggregateIndex};

use super::{QueryWork, Reads};

pub(super) fn minimum_answer<R>(minimum: Option<TypedValue>) -> Answer<R> {
    Answer::Groups(vec![Group { key: Vec::new(), measures: vec![minimum.unwrap_or(TypedValue::Null)] }])
}

pub(super) fn ordered_minimum(
    plan: &AggregateIndex<'_>, column: &str, ranges: &[KeyRange], reads: Option<&Reads<'_>>,
    window: Option<(ValidSlice, i64)>, mut work: Option<&mut QueryWork>,
) -> Result<(Option<TypedValue>, ContributorDigest)> {
    let mut minimum = None;
    let mut contributors = ContributorDigest::default();
    let Some(reads) = reads else { return Ok((minimum, contributors)); };
    let invalid = || Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "The ordered minimum has invalid signed evidence");
    for range in ranges {
        let (lo, hi) = range;
        let read = reads.at(range)?;
        let mut remaining = (lo.clone(), hi.clone());
        while let Some(entry) = read.first_counted_key(&remaining) {
            let mut prefix = plan.prefix(entry).ok_or_else(invalid)?;
            let value = prefix.fields.remove(column).ok_or_else(invalid)?;
            if minimum.as_ref().is_some_and(|minimum| &value > minimum) { break; }
            let next = successor(prefix.key);
            let exhausted = next.is_empty() || (!hi.is_empty() && &next >= hi);
            if !value.is_null() {
                let selected = (remaining.0.as_slice().max(prefix.key).to_vec(), if exhausted { hi.clone() } else { next.clone() });
                let (rows, digest) = read.count(&selected, window);
                let count = u64::try_from(rows).map_err(|_| invalid())?;
                if let Some(work) = &mut work { work.examined(count, true); }
                if count > 0 {
                    if minimum.as_ref() == Some(&value) {
                        contributors = contributors.combine(digest);
                    } else {
                        minimum = Some(value);
                        contributors = digest;
                    }
                    break;
                }
            }
            if exhausted { break; }
            remaining.0 = next;
        }
    }
    if let Some(work) = &mut work { work.section(work.index_entries > 0); }
    Ok((minimum, contributors))
}
