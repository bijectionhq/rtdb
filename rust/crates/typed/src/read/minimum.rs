use rtdb_index::section::{ContributorDigest, IndexRead, ValidSlice};
use rtdb_value::{error::{Anomaly, Result}, index_key::{KeyRange, successor}, truth::Order};

use crate::{model::Value as TypedValue, query::{Answer, Group, tuple_expr::compare_values}, seek::AggregateIndex};

use super::{QueryWork, Reads, bound_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod contribution;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod minimum_w38_step;

use contribution::{Evidence, Visit};

pub(super) fn minimum_answer<R>(minimum: Option<TypedValue>) -> Answer<R> {
    Answer::Groups(vec![Group { key: Vec::new(), measures: contribution::measures(minimum, TypedValue::Null) }])
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "The ordered minimum has invalid signed evidence")
}

/// The least value found so far, with the contributors tied at it.
#[derive(Default)]
struct Least {
    value: Option<TypedValue>,
    contributors: ContributorDigest,
}

impl Least {
    /// Takes in what a counted prefix with `value` shows. Returns whether it has a live row.
    fn take(&mut self, value: TypedValue, digest: ContributorDigest, update: Option<Evidence>) -> bool {
        match update {
            None => return false,
            Some(Evidence::Replace) => *self = Self { value: Some(value), contributors: digest },
            Some(Evidence::Combine) => self.contributors = self.contributors.combine(digest),
        }
        true
    }
}

/// The walk of one range, in the order of its values.
struct Walk<'a, 's> {
    plan: &'a AggregateIndex<'a>,
    column: &'a str,
    read: &'a IndexRead<'s>,
    range: &'a KeyRange,
    window: Option<(ValidSlice, i64)>,
}

impl Walk<'_, '_> {
    fn run(&self, least: &mut Least, work: &mut Option<&mut QueryWork>) -> Result<()> {
        let mut remaining = self.range.clone();
        while let Some(entry) = self.read.first_counted_key(&remaining) {
            let Some(next) = self.visit(entry, &remaining.0, least, work)? else { break };
            remaining.0 = next;
        }
        Ok(())
    }

    /// Reads the prefix of `entry`. Returns where the walk goes on, or `None` where it is over.
    fn visit(
        &self, entry: &[u8], from: &[u8], least: &mut Least, work: &mut Option<&mut QueryWork>,
    ) -> Result<Option<Vec<u8>>> {
        let mut prefix = self.plan.prefix(entry).ok_or_else(invalid)?;
        let value = prefix.fields.remove(self.column).ok_or_else(invalid)?;
        let order = least.value.as_ref().map(|least| Order::from(compare_values(&value, least)));
        let action = match contribution::visit(order, value.is_null()) {
            Visit::Stop => return Ok(None),
            Visit::Skip => None,
            Visit::Count(action) => Some(action),
        };
        let (next, end) = (successor(prefix.key), &self.range.1);
        let exhausted = minimum_w38_step::is_exhausted(!next.is_empty(), !end.is_empty(), &next >= end);
        if let Some(action) = action {
            let selected = (from.max(prefix.key).to_vec(), if exhausted { end.clone() } else { next.clone() });
            let (digest, update) = self.count(&selected, action, work)?;
            if least.take(value, digest, update) { return Ok(None); }
        }
        Ok((!exhausted).then_some(next))
    }

    fn count(
        &self, selected: &KeyRange, action: Evidence, work: &mut Option<&mut QueryWork>,
    ) -> Result<(ContributorDigest, Option<Evidence>)> {
        let (rows, digest) = self.read.count(selected, self.window);
        let (count, update) = contribution::counted(rows, action).ok_or_else(invalid)?;
        if let Some(work) = work { work.examined(count, true); }
        Ok((digest, update))
    }
}

/// The least non-null value of the ranges, with the contributors tied at it. Each range is in the order of its values, so
/// its first live one is its minimum (Lean `RTDB.Read.WholeAggregate.an_ordered_walk_finds_the_minimum`).
pub(super) fn ordered_minimum(
    plan: &AggregateIndex<'_>, column: &str, ranges: &[KeyRange], reads: Option<&Reads<'_>>,
    window: Option<(ValidSlice, i64)>, mut work: Option<&mut QueryWork>,
) -> Result<(Option<TypedValue>, ContributorDigest)> {
    let mut least = Least::default();
    let Some(reads) = reads else { return Ok((least.value, least.contributors)); };
    for range in ranges {
        Walk { plan, column, read: reads.at(range)?, range, window }.run(&mut least, &mut work)?;
    }
    if let Some(work) = &mut work { work.section(bound_step::read_entries(0, work.index_entries)); }
    Ok((least.value, least.contributors))
}
