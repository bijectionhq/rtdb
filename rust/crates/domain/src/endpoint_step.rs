//! Member advertisement names, delimiters and in-memory endpoints.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: dial_budget = RTDB.Trust.DialBudget.delimiter
pub open spec fn reserved_spec(byte: u8) -> bool {
    byte == 47 || byte == 58 || (byte == 91 || byte == 93)
}

// lean-link: dial_budget = RTDB.Trust.DialBudget.namedHost
pub open spec fn names_endpoint_spec(port: u16, host: Seq<u8>, blank_or_control: bool) -> bool {
    port != 0 && host.len() > 0 && !blank_or_control
        && (forall|i: int| 0 <= i < host.len() ==> !reserved_spec(host[i]))
}
}

/// Whether a byte of a host belongs to the syntax around it: `/`, `:`, `[` or `]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reserved_spec(byte),
        out <==> byte == 47 || byte == 58 || byte == 91 || byte == 93,
))]
pub(crate) fn reserved(byte: u8) -> bool {
    byte == 47 || byte == 58 || byte == 91 || byte == 93
}

/// The caller checks Unicode whitespace and controls. No host byte may be a delimiter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == names_endpoint_spec(port, host@, blank_or_control),
        out <==> port != 0 && host@.len() > 0 && !blank_or_control
            && (forall|i: int| 0 <= i < host@.len() ==> host@[i] != 47 && host@[i] != 58
                && host@[i] != 91 && host@[i] != 93),
))]
#[allow(clippy::indexing_slicing, reason = "The index stays below the host byte count.")]
pub(crate) fn names_endpoint(port: u16, host: &[u8], blank_or_control: bool) -> bool {
    if port == 0 || host.is_empty() || blank_or_control {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= host@.len(),
            port != 0 && host@.len() > 0 && !blank_or_control,
            forall|i: int| 0 <= i < at ==> host@[i] != 47 && host@[i] != 58
                && host@[i] != 91 && host@[i] != 93,
        decreases host@.len() - at,
    ))]
    while at < host.len() {
        if reserved(host[at]) {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether what follows `mem://` names an in-memory listener.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len > 0,
))]
pub(crate) fn names_memory(len: usize) -> bool {
    len > 0
}

/// Consume the scheme exactly once, leaving a nonempty name even when it starts with the scheme.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (address@.len() > scheme@.len()
            && address@.subrange(0, scheme@.len() as int) == scheme@),
        out matches Some(start) ==> start == scheme@.len() && start < address@.len(),
))]
#[allow(clippy::indexing_slicing, reason = "The prefix has the scheme length and the index stays below it.")]
pub(crate) fn memory_offset(address: &[u8], scheme: &[u8]) -> Option<usize> {
    if address.len() < scheme.len() {
        return None;
    }
    let (prefix, name) = address.split_at(scheme.len());
    #[cfg(verus_keep_ghost)]
    proof! { assert(prefix@ =~= address@.subrange(0, scheme@.len() as int)); }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= scheme@.len(),
            prefix@.len() == scheme@.len(),
            prefix@ == address@.subrange(0, scheme@.len() as int),
            forall|j: int| 0 <= j < i ==> #[trigger] prefix@[j] == scheme@[j],
        decreases scheme@.len() - i,
    ))]
    while i < scheme.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(address@.subrange(0, scheme@.len() as int)[i as int] == prefix@[i as int]); }
        if prefix[i] != scheme[i] { return None; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(prefix@ =~= scheme@); }
    if names_memory(name.len()) { Some(scheme.len()) } else { None }
}
