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
    ensures out@ == bytes@, forall|i: int| 0 <= i < 32 ==> #[trigger] out@[i] == bytes@[i],
))]
fn receipt_image(bytes: &[u8]) -> [u8; 32] {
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
    #[cfg(verus_keep_ghost)]
    proof! { assert(digest@ =~= bytes@); }
    digest
}

/// The two names borrow the original frame until the final digest has been admitted.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Seal<'a, D> {
    pub activation: u64,
    pub cell: &'a str,
    pub pool: &'a str,
    pub receipt: D,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.activation == activation, out.cell@ == cell@, out.pool@ == pool@, out.receipt@ == receipt@,
))]
pub(super) fn seal_form<'a>(
    activation: u64, cell: &'a str, pool: &'a str, receipt: &'a [u8; 32],
) -> Seal<'a, &'a [u8]> {
    Seal { activation, cell, pool, receipt: receipt.as_slice() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (finished && form.receipt@.len() == 32),
    out matches Some(seal) ==> seal.activation == form.activation && seal.cell@ == form.cell@
        && seal.pool@ == form.pool@ && seal.receipt@ == form.receipt@,
))]
pub(super) fn read_seal<'a>(form: Seal<'a, &[u8]>, finished: bool) -> Option<Seal<'a, [u8; 32]>> {
    if !complete_tail(form.receipt.len(), finished) { return None; }
    Some(Seal {
        activation: form.activation, cell: form.cell, pool: form.pool,
        receipt: receipt_image(form.receipt),
    })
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
    Assurance,
}

/// Check the signed content before interpreting the erasure assurance it states.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(Fault::Content) <==> signed != computed,
        out == Err(Fault::Assurance) <==> signed == computed && required is Some && required != Some(assurance),
        out is Ok <==> signed == computed && (required is None || required == Some(assurance)),
))]
pub(super) fn check(signed: [u8; 32], computed: [u8; 32], required: Option<i32>, assurance: i32) -> Result<(), Fault> {
    let same = signed == computed;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(signed =~= computed); } }
    if !same { return Err(Fault::Content); }
    if let Some(expected) = required {
        if assurance != expected { return Err(Fault::Assurance); }
    }
    Ok(())
}

/// Optional collections are absent when empty. Every other length gets the exact prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> length == 0,
    out matches Some(count) ==> count as int == length as int,
))]
pub(super) fn extension_count(length: usize) -> Option<u64> {
    if length == 0 { None } else { Some(part_word(length)) }
}

/// Unknown assurances still bind their original wire number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> assurance != unspecified))]
pub(super) fn states_assurance(assurance: i32, unspecified: i32) -> bool {
    assurance != unspecified
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Surface {
    Pending,
    Deleted,
    Punctured,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> status is None,
    out == 1 <==> status == Some(Surface::Pending),
    out == 2 <==> status == Some(Surface::Deleted),
    out == 3 <==> status == Some(Surface::Punctured),
))]
pub(super) fn surface_tag(status: Option<Surface>) -> u8 {
    match status {
        None => 0,
        Some(Surface::Pending) => 1,
        Some(Surface::Deleted) => 2,
        Some(Surface::Punctured) => 3,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Member {
    Rewritten(u64),
    Clear(u64),
    Disposed { issuer: u64, terminal: u64 },
    Covered(u64),
}

/// The first word belongs to the selected discharge. Only a disposal has a second word.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    value is None ==> out == (0u8, None, None),
    value matches Some(Member::Rewritten(at)) ==> out == (3u8, Some(at), None),
    value matches Some(Member::Clear(at)) ==> out == (4u8, Some(at), None),
    value matches Some(Member::Disposed { issuer, terminal }) ==> out == (5u8, Some(issuer), Some(terminal)),
    value matches Some(Member::Covered(through)) ==> out == (6u8, Some(through), None),
))]
pub(super) fn discharge(value: Option<Member>) -> (u8, Option<u64>, Option<u64>) {
    match value {
        None => (0, None, None),
        Some(Member::Rewritten(at)) => (3, Some(at), None),
        Some(Member::Clear(at)) => (4, Some(at), None),
        Some(Member::Disposed { issuer, terminal }) => (5, Some(issuer), Some(terminal)),
        Some(Member::Covered(through)) => (6, Some(through), None),
    }
}
