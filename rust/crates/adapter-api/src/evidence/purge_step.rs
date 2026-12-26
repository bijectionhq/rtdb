//! Purge seal framing and admission of the final receipt digest.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn seal_shape(items: u64) -> bool { items == 4 }

pub(crate) open spec fn mark(present: bool) -> u8 { if present { 1 } else { 0 } }

pub(crate) open spec fn exact_tail(size: int, finished: bool) -> bool {
    size == 32 && finished
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures seal_shape(out),
))]
pub(super) fn seal_items() -> u64 {
    4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seal_shape(items),
))]
pub(super) fn is_seal(items: u64) -> bool {
    items == seal_items()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == length as int,
))]
pub(super) fn part_word(length: usize) -> u64 {
    length as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mark(present),
))]
pub(super) fn presence_byte(present: bool) -> u8 {
    if present { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == mark(value is Some), out.1 == value,
))]
pub(super) fn optional_time(value: Option<i64>) -> (u8, Option<i64>) {
    (presence_byte(value.is_some()), value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> size == 32,
))]
pub(super) fn digest_width(size: usize) -> bool {
    size == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exact_tail(size as int, finished),
))]
pub(super) fn complete_tail(size: usize, finished: bool) -> bool {
    finished && digest_width(size)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes@.len() == 32,
    ensures forall|i: int| 0 <= i < 32 ==> #[trigger] out@[i] == bytes@[i],
))]
pub(super) fn receipt_image(bytes: &[u8]) -> [u8; 32] {
    let mut digest = [0u8; 32];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 32, bytes@.len() == 32,
            forall|j: int| 0 <= j < i ==> #[trigger] digest@[j] == bytes@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        digest[i] = bytes[i];
        i += 1;
    }
    digest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if activation == selected { Some(receipt) } else { None },
))]
pub(super) fn signed_receipt(activation: u64, selected: u64, receipt: [u8; 32]) -> Option<[u8; 32]> {
    if activation == selected { Some(receipt) } else { None }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fault {
    Content,
    KeyHome,
}

/// Check the signed content before interpreting the key home it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(Fault::Content) <==> signed != computed,
        out == Err(Fault::KeyHome) <==> signed == computed && required is Some && required != Some(home),
        out is Ok <==> signed == computed && (required is None || required == Some(home)),
))]
pub(super) fn check(signed: [u8; 32], computed: [u8; 32], required: Option<i32>, home: i32) -> Result<(), Fault> {
    let same = signed == computed;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(signed =~= computed); } }
    if !same { return Err(Fault::Content); }
    if let Some(expected) = required {
        if home != expected { return Err(Fault::KeyHome); }
    }
    Ok(())
}
