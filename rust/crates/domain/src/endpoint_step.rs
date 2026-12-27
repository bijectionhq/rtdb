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

/// Why an address is not a member address.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum MemberAddressError {
    /// An IPv4 address.
    Ipv4,
    /// An IPv4-mapped IPv6 address (`::ffff:a.b.c.d`): IPv4 on an IPv6 socket.
    Ipv4Mapped,
    /// Not a literal `[v6]:port`: a host name or malformed text.
    NotLiteral,
    /// Not an endpoint that a peer can dial: the unspecified or a multicast address, port 0, or a zone id.
    NotEndpoint,
}

/// A listener may use any native IPv6 address, including the unspecified address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match candidate {
        None => Err(MemberAddressError::Ipv4),
        Some((addr, mapped)) => if mapped { Err(MemberAddressError::Ipv4Mapped) } else { Ok(addr) },
    },
))]
pub(crate) fn listener<T>(candidate: Option<(T, bool)>) -> Result<T, MemberAddressError> {
    match candidate {
        None => Err(MemberAddressError::Ipv4),
        Some((_, true)) => Err(MemberAddressError::Ipv4Mapped),
        Some((addr, false)) => Ok(addr),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match parsed { Ok(addr) => Ok(addr), Err(_) => Err(MemberAddressError::NotLiteral) },
))]
pub(crate) fn literal<T, E>(parsed: Result<T, E>) -> Result<T, MemberAddressError> {
    match parsed {
        Ok(addr) => Ok(addr),
        Err(_) => Err(MemberAddressError::NotLiteral),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !unspecified && !multicast && port != 0 && scope == 0 {
        Ok(addr)
    } else {
        Err(MemberAddressError::NotEndpoint)
    },
))]
pub(crate) fn advertised<T>(
    addr: T, unspecified: bool, multicast: bool, port: u16, scope: u32,
) -> Result<T, MemberAddressError> {
    if unspecified || multicast || port == 0 || scope != 0 {
        Err(MemberAddressError::NotEndpoint)
    } else {
        Ok(addr)
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Advertisement {
    Accepted,
    CheckName,
    Refused(MemberAddressError),
}

/// Only a failed parse may fall through to name validation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match literal_address {
        Ok(_) => Advertisement::Accepted,
        Err(error) => if error is NotLiteral { Advertisement::CheckName } else { Advertisement::Refused(error) },
    },
))]
pub(crate) fn advertisement<T>(literal_address: Result<T, MemberAddressError>) -> Advertisement {
    match literal_address {
        Ok(_) => Advertisement::Accepted,
        Err(MemberAddressError::NotLiteral) => Advertisement::CheckName,
        Err(error) => Advertisement::Refused(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> whitespace || control,
))]
pub(crate) fn forbidden_char(whitespace: bool, control: bool) -> bool {
    whitespace || control
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if names_endpoint_spec(port, host@, forbidden) { Some(port) } else { None },
))]
pub(crate) fn named_port(host: &[u8], port: u16, forbidden: bool) -> Option<u16> {
    if names_endpoint(port, host, forbidden) { Some(port) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if error is Ipv4 || error is Ipv4Mapped { ipv4 } else { invalid },
))]
pub(crate) fn refusal_code<C>(error: MemberAddressError, ipv4: C, invalid: C) -> C {
    match error {
        MemberAddressError::Ipv4 | MemberAddressError::Ipv4Mapped => ipv4,
        MemberAddressError::NotLiteral | MemberAddressError::NotEndpoint => invalid,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == match error {
        MemberAddressError::Ipv4 => "member networking is IPv6 only: an IPv4 address is refused"@,
        MemberAddressError::Ipv4Mapped => "member networking is IPv6 only: an IPv4-mapped IPv6 address is refused"@,
        MemberAddressError::NotLiteral => "a member endpoint is a literal [ipv6]:port"@,
        MemberAddressError::NotEndpoint => "a member endpoint names one unicast IPv6 address, a nonzero port and no zone id"@,
    },
))]
pub(crate) fn refusal_message(error: MemberAddressError) -> &'static str {
    match error {
        MemberAddressError::Ipv4 => "member networking is IPv6 only: an IPv4 address is refused",
        MemberAddressError::Ipv4Mapped => "member networking is IPv6 only: an IPv4-mapped IPv6 address is refused",
        MemberAddressError::NotLiteral => "a member endpoint is a literal [ipv6]:port",
        MemberAddressError::NotEndpoint => "a member endpoint names one unicast IPv6 address, a nonzero port and no zone id",
    }
}
