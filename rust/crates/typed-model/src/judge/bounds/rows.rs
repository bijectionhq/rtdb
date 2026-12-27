#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_rows_at_one_instant_are_no_evidence() {
        let at = |rows: &[u8]| sole(rows, &|row: &u8| *row > 4).map(|row| row.copied());
        assert_eq!(at(&[]), Some(None));
        assert_eq!(at(&[1, 2]), Some(None));
        assert_eq!(at(&[1, 7, 2]), Some(Some(7)));
        assert_eq!(at(&[7, 1, 8]), None);
    }
}
