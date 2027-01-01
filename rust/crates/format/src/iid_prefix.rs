use rtdb_storage_encoding::id::Iid;
use std::borrow::Borrow;

use crate::iid_block::rows_of;

/// Returns (probe index, leaf row) for every version matching a strictly increasing probe set.
/// Both inputs use unsigned byte order. Each probe is looked for behind the rows of the one before it.
pub fn matching_iid_rows<'a, P>(keys: &'a [[u8; 16]], probes: P) -> impl Iterator<Item = (usize, usize)> + 'a
where
    P: IntoIterator,
    P::Item: Borrow<Iid>,
    P::IntoIter: 'a,
{
    let mut cursor = 0;
    probes.into_iter().enumerate().flat_map(move |(index, target)| {
        rows_of(keys, &mut cursor, &target.borrow().0).map(move |row| (index, row))
    })
}
