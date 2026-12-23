use rtdb_value::id::Iid;

use crate::iid_block::rows_of;

/// Returns (probe index, leaf row) for every version matching a strictly increasing probe set.
/// Both inputs use unsigned byte order. Each probe is looked for behind the rows of the one before it.
pub fn matching_iid_rows<'a>(
    keys: &'a [[u8; 16]], probes: &'a [Iid],
) -> impl Iterator<Item = (usize, usize)> + 'a {
    let mut cursor = 0;
    probes.iter().enumerate().flat_map(move |(index, target)| {
        let (start, end) = rows_of(keys, cursor, &target.0);
        cursor = end;
        (start..end).map(move |row| (index, row))
    })
}
