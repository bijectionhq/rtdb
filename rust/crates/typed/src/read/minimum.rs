use rtdb_index::section::{ContributorDigest, ValidSlice};
use rtdb_value::{error::{Anomaly, Result}, extremum, index_key::{KeyRange, successor}, truth::Order};

use crate::{model::Value as TypedValue, query::{Answer, Group, tuple_expr::compare_values}, seek::AggregateIndex};

use super::{QueryWork, Reads};

pub(super) fn minimum_answer<R>(minimum: Option<TypedValue>) -> Answer<R> {
    Answer::Groups(vec![Group { key: Vec::new(), measures: vec![minimum.unwrap_or(TypedValue::Null)] }])
}

/// The least non-null value of the ranges, with the contributors tied at it. Each range is in the order of its values, so
/// its first live one is its minimum (Lean `RTDB.Read.WholeAggregate.an_ordered_walk_finds_the_minimum`).
pub(super) fn ordered_minimum(
    plan: &AggregateIndex<'_>, column: &str, ranges: &[KeyRange], reads: Option<&Reads<'_>>,
    window: Option<(ValidSlice, i64)>, mut work: Option<&mut QueryWork>,
) -> Result<(Option<TypedValue>, ContributorDigest)> {
    let mut minimum: Option<TypedValue> = None;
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
            let order = minimum.as_ref().map(|minimum| Order::from(compare_values(&value, minimum)));
            if order == Some(Order::Greater) { break; }
            let next = successor(prefix.key);
            let exhausted = next.is_empty() || (!hi.is_empty() && &next >= hi);
            if !value.is_null() {
                let selected = (remaining.0.as_slice().max(prefix.key).to_vec(), if exhausted { hi.clone() } else { next.clone() });
                let (rows, digest) = read.count(&selected, window);
                let count = u64::try_from(rows).map_err(|_| invalid())?;
                if let Some(work) = &mut work { work.examined(count, true); }
                if count > 0 {
                    if extremum::replaces(order, true) {
                        minimum = Some(value);
                        contributors = digest;
                    } else {
                        contributors = contributors.combine(digest);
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
