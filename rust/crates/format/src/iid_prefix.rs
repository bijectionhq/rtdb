use rtdb_value::id::Iid;

/// Returns (probe index, leaf row) for every version matching a strictly increasing probe set.
/// Both inputs use unsigned byte order. Skip sparse gaps by bisecting only the unvisited suffix.
pub fn matching_iid_rows<'a>(
    keys: &'a [[u8; 16]], probes: &'a [Iid],
) -> impl Iterator<Item = (usize, usize)> + 'a {
    let mut cursor = 0;
    probes.iter().enumerate().flat_map(move |(index, target)| {
        if keys.len() - cursor > 16 && keys.get(cursor + 15).is_some_and(|key| *key < target.0) {
            cursor += 16;
            let mut gap = 16;
            while keys.get(cursor + gap).is_some_and(|key| *key < target.0) {
                cursor += gap + 1;
                gap *= 2;
            }
            let end = keys.len().min(cursor + gap);
            cursor += keys.get(cursor..end).map_or(0, |gap| gap.partition_point(|key| *key < target.0));
        }
        let mut start = cursor;
        while let Some(key) = keys.get(cursor) {
            if let Some(next) = keys.get(cursor + 4) {
                crate::probe::prefetch_read_l1(next);
            }
            match crate::probe::compare16(key, &target.0) {
                std::cmp::Ordering::Less => {
                    cursor += 1;
                    start = cursor;
                }
                std::cmp::Ordering::Equal => {
                    cursor += 1;
                    while keys.get(cursor).is_some_and(|key| crate::probe::equal16(key, &target.0)) {
                        cursor += 1;
                    }
                    break;
                }
                std::cmp::Ordering::Greater => break,
            }
        }
        (start..cursor).map(move |row| (index, row))
    })
}
