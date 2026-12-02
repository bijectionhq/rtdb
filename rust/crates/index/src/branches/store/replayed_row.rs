#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) struct Row<'a> {
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
    pub incarnation: [u8; 16],
    pub written: u64,
    pub system_time: i64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (branch_written && current && match image {
        None => true,
        Some((expires, group, payload)) => !expires && !group && !payload,
    }),
))]
pub(super) fn requires_check(
    branch_written: bool, current: bool, image: Option<(bool, bool, bool)>,
) -> bool {
    branch_written && current && match image {
        None => true,
        Some((expires, group, payload)) => !expires && !group && !payload,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn exact_value(expected: Option<&[u8]>, observed: Option<&[u8]>) -> bool {
        match (expected, observed) {
            (None, None) => true,
            (Some(expected), Some(observed)) => expected@ == observed@,
            _ => false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (observed matches Some(row) && row.key@ == expected.key@
        && exact_value(expected.value, row.value) && row.incarnation@ == expected.incarnation@
        && row.written == expected.written && row.system_time == expected.system_time),
))]
pub(super) fn same_row(expected: Row<'_>, observed: Option<Row<'_>>) -> bool {
    let Some(row) = observed else { return false; };
    bytes_match(row.key, expected.key)
        && values_match(expected.value, row.value)
        && bytes_match(row.incarnation.as_slice(), expected.incarnation.as_slice())
        && row.written == expected.written
        && row.system_time == expected.system_time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == exact_value(expected, observed)))]
fn values_match(expected: Option<&[u8]>, observed: Option<&[u8]>) -> bool {
    match (expected, observed) {
        (None, None) => true,
        (Some(expected), Some(observed)) => bytes_match(expected, observed),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ =~= right@)))]
fn bytes_match(left: &[u8], right: &[u8]) -> bool {
    left == right
}
