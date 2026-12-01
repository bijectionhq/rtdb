#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct Row<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub incarnation: [u8; 16],
    pub written: u64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (observed matches Some(row) && row.key@ == expected.key@
        && row.value@ == expected.value@ && row.incarnation@ == expected.incarnation@
        && row.written == expected.written),
))]
pub(super) fn same_row(expected: Row<'_>, observed: Option<Row<'_>>) -> bool {
    let Some(row) = observed else { return false; };
    bytes_match(row.key, expected.key)
        && bytes_match(row.value, expected.value)
        && bytes_match(row.incarnation.as_slice(), expected.incarnation.as_slice())
        && row.written == expected.written
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ =~= right@)))]
fn bytes_match(left: &[u8], right: &[u8]) -> bool {
    left == right
}
