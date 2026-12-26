//! Pure decisions for tenure-fence operands: widths, positive marks, ledgers and the end that a confirmation names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the wire says that a fence holds.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ToldValue {
    At(u64),
    Sealed,
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The end of a lineage's span as it is written. The end of the identifiers has no bytes.
pub(crate) open spec fn end_bytes(upper: Option<&[u8]>) -> Seq<u8> {
    match upper {
        Some(bytes) => bytes@,
        None => Seq::<u8>::empty(),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length == width,
))]
pub(super) fn exact_width(length: usize, width: usize) -> bool {
    length == width
}

/// A mark that counts from one. Zero names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> raw > 0,
        out matches Some(mark) ==> mark == raw,
))]
pub(super) fn positive(raw: u64) -> Option<u64> {
    if raw > 0 { Some(raw) } else { None }
}

/// Whether a set that kept `kept` of the `sent` identifiers lost none to a repetition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> kept == sent,
))]
pub(super) fn none_repeated(kept: usize, sent: usize) -> bool {
    kept == sent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left@ == right@,
))]
pub(super) fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left@.len(),
            left@.len() == right@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left@.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Whether a confirmation states the end that the span of its lineage has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stated@ == end_bytes(upper),
))]
pub(super) fn confirms_end(upper: Option<&[u8]>, stated: &[u8]) -> bool {
    match upper {
        Some(end) => same_bytes(stated, end),
        None => {
            #[cfg(verus_keep_ghost)]
            proof! { if stated@.len() == 0 { assert(stated@ =~= Seq::<u8>::empty()); } }
            stated.len() == 0
        }
    }
}

/// The end that a confirmation is sent with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == end_bytes(upper),
))]
pub(super) fn written_end(upper: Option<&[u8]>) -> Vec<u8> {
    let mut written = Vec::new();
    if let Some(end) = upper {
        let mut i = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= end@.len(),
                written@.len() == i,
                forall|j: int| 0 <= j < i ==> #[trigger] written@[j] == end@[j],
            decreases end@.len() - i,
        ))]
        while i < end.len() {
            written.push(end[i]);
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(written@ =~= end@); }
    } else {
        #[cfg(verus_keep_ghost)]
        proof! { assert(written@ =~= Seq::<u8>::empty()); }
    }
    written
}

/// The value that one arm of the wire states. A fence is never raised to zero, and one arm has to be there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        ToldValue::At(mark) => at == Some(mark) && mark > 0,
        ToldValue::Sealed => at is None && sealed,
        ToldValue::Refused => at == Some(0u64) || (at is None && !sealed),
    },
))]
pub(super) fn told_value(at: Option<u64>, sealed: bool) -> ToldValue {
    match at {
        Some(mark) => if mark > 0 { ToldValue::At(mark) } else { ToldValue::Refused },
        None => if sealed { ToldValue::Sealed } else { ToldValue::Refused },
    }
}
