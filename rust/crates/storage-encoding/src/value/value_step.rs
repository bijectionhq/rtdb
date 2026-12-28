//! Pure sizes and calendar days of a value.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn funded(out: Option<usize>, total: int) -> bool {
    match out {
        Some(bytes) => bytes as int == total,
        None => total > usize::MAX as int,
    }
}

pub(crate) open spec fn packed(len: usize, nulls: usize, absent: usize, present: usize) -> int {
    nulls as int * absent as int + (len - nulls) * present as int
}

pub(crate) open spec fn decimal_payload(bits: Option<u16>) -> int {
    match bits {
        Some(bits) => bits as int / 8,
        None => 0,
    }
}

pub(crate) open spec fn day_holds(day: i64, millis: i64) -> bool {
    day * 86_400_000 <= millis < (day + 1) * 86_400_000
}

} // verus!

/// The text of `len` packed components, `nulls` of them null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nulls <= len,
    ensures funded(out, packed(len, nulls, absent, present)),
))]
pub(crate) fn packed_bound(len: usize, nulls: usize, absent: usize, present: usize) -> Option<usize> {
    let values = len - nulls;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= nulls as int * absent as int) by (nonlinear_arith) requires nulls >= 0, absent >= 0;
        assert(0 <= values as int * present as int) by (nonlinear_arith) requires values >= 0, present >= 0;
        assert(values as int * present as int == (len - nulls) * present as int) by (nonlinear_arith)
            requires values as int == len - nulls;
    }
    let missing = nulls.checked_mul(absent);
    let held = values.checked_mul(present);
    match (missing, held) {
        (Some(missing), Some(held)) => missing.checked_add(held),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures funded(out, retained as int * 64 + 4096),
))]
pub(crate) fn text_base(retained: usize) -> Option<usize> {
    match retained.checked_mul(64) {
        Some(scaled) => scaled.checked_add(4096),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures funded(out, bytes + more),
))]
pub(crate) fn member_bytes(bytes: usize, more: usize) -> Option<usize> {
    bytes.checked_add(more)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures funded(out, bytes + first + second),
))]
pub(crate) fn pair_bytes(bytes: usize, first: usize, second: usize) -> Option<usize> {
    match bytes.checked_add(first) {
        Some(bytes) => bytes.checked_add(second),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures funded(out, capacity as int * each as int),
))]
pub(crate) fn inline_bytes(capacity: usize, each: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= capacity as int * each as int) by (nonlinear_arith) requires capacity >= 0, each >= 0;
    }
    capacity.checked_mul(each)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == decimal_payload(bits), out <= 8191,
))]
pub(crate) fn decimal_bytes(bits: Option<u16>) -> usize {
    match bits {
        Some(bits) => (bits / 8) as usize,
        None => 0,
    }
}

/// `bytes` and the text of one more numeric component, whose decimal has `bits`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures funded(out, bytes + 4096 + 64 * (inline + decimal_payload(bits))),
))]
pub(crate) fn numeric_text_bytes(bytes: usize, inline: usize, bits: Option<u16>) -> Option<usize> {
    let component = match inline.checked_add(decimal_bytes(bits)) {
        Some(component) => component,
        None => return None,
    };
    let text = match text_base(component) {
        Some(text) => text,
        None => return None,
    };
    bytes.checked_add(text)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match table {
        Some(table) => funded(out, table + header),
        None => out is None,
    },
))]
pub(crate) fn table_bytes(table: Option<usize>, header: usize) -> Option<usize> {
    match table {
        Some(table) => table.checked_add(header),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        len <= i32::MAX as usize ==> out as int == len as int,
        len > i32::MAX as usize ==> out == i32::MAX,
))]
pub(crate) fn fixed_width(len: usize) -> i32 {
    if len <= i32::MAX as usize { len as i32 } else { i32::MAX }
}

/// The UTC day that holds the millisecond `millis`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures day_holds(out, millis),
))]
pub(crate) fn utc_day(millis: i64) -> i64 {
    if millis >= 0 {
        ((millis as u64) / 86_400_000) as i64
    } else {
        let before = (-(millis + 1)) as u64;
        -((before / 86_400_000) as i64) - 1
    }
}
