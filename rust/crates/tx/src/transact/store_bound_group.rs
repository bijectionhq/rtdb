use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::branches::store::StoreBound;
use rtdb_types::Result;

/// Every counter is checked exactly once against the same ordered predecessor.
pub(super) fn valid(bounds: &[StoreBound]) -> bool {
    !bounds.is_empty()
        && bounds.iter().map(|bound| &bound.key).collect::<BTreeSet<_>>().len() == bounds.len()
}

pub(super) fn evaluate(
    bounds: &[StoreBound],
    mut current: impl FnMut(&[u8]) -> Result<i64>,
) -> Result<(bool, BTreeMap<Vec<u8>, i64>)> {
    let mut fits = true;
    let mut updates = BTreeMap::new();
    for bound in bounds {
        let sum = current(&bound.key)?.checked_add(bound.delta);
        fits &= sum.is_some_and(|next| next >= bound.min && next <= bound.max);
        updates.insert(bound.key.clone(), sum.unwrap_or_default());
    }
    Ok((fits, updates))
}
