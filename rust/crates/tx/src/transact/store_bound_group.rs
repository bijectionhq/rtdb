use std::collections::{BTreeMap, BTreeSet};

use rtdb_types::store::append::StoreBound;
use rtdb_value::error::Result;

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
        let (next, overflow) = current(&bound.key)?.overflowing_add(bound.delta);
        fits &= !overflow & (next >= bound.min) & (next <= bound.max);
        updates.insert(bound.key.clone(), next);
    }
    Ok((fits, updates))
}
