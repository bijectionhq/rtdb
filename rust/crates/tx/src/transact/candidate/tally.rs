//! The fold state a candidate's row writes move: the store's byte balances.

use rtdb_index::store::{VALUE_COLUMN, sizes::{SizeBucket, SizeDelta, size_change}, store_table};
use rtdb_types::{EntityId, Result, TableRef, Timestamp, Value};

use super::super::holder::{Version, visible};
use super::super::state::Rows;
use super::*;

impl Candidate<'_> {
    /// Whether a write to `table` moves fold state, so its prior history has to be kept until [`Self::fold_tallies`].
    fn tallied(&self, table: &TableRef) -> bool {
        *table == store_table()
    }

    /// Keeps the history `id` had before this candidate's first write to it since the last fold.
    pub(super) fn remember(&mut self, table: &TableRef, id: &EntityId) -> Result<()> {
        if !self.tallied(table) || self.before.contains_key(&(table.clone(), id.clone())) { return Ok(()); }
        let history = self.history(table, id)?;
        self.before.insert((table.clone(), id.clone()), history);
        Ok(())
    }

    /// Folds what the remembered writes did to the store's balances, as meta effects.
    pub(super) fn fold_tallies(&mut self) -> Result<()> {
        let now = self.cut.system_time;
        let mut sizes = BTreeMap::<SizeBucket, SizeDelta>::new();
        for ((table, id), before) in std::mem::take(&mut self.before) {
            let after = self.history(&table, &id)?;
            if table == store_table() {
                let EntityId::Binary(key) = &id else { continue; };
                if let Some((bucket, delta)) = size_change(key, value_len(&before, now), value_len(&after, now))? {
                    let sum = sizes.entry(bucket).or_default();
                    *sum = sum.plus(delta)?;
                }
            }
        }
        for (bucket, delta) in sizes {
            if !delta.is_zero() { self.push_meta(FoldMetaEffect::StoreSize { bucket, delta })?; }
        }
        Ok(())
    }
}

fn value_len(history: &[Version], now: Timestamp) -> Option<usize> {
    match visible(history, now)?.cells.as_ref()?.get(VALUE_COLUMN)? {
        Value::Binary(value) => Some(value.len()),
        _ => None,
    }
}
