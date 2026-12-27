//! When a stream may bind and outlive a peer certificate, what names an endpoint, and how a buggified transfer is cut short.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A certificate with a usable end stands until that end, and not at it.
// lean-link: peer_expiry
pub open spec fn stands(usable: bool, now: i64, end: i64) -> bool {
    now < end && usable
}

// lean-link: stream_transfer = RTDB.Trust.StreamTransfer.shortPart
pub open spec fn short_part_spec(len: nat) -> Option<nat> {
    if len > 1 { Some((len / 2) as nat) } else { None }
}

// lean-link: stream_transfer = RTDB.Trust.StreamTransfer.writePrefix
pub open spec fn write_prefix_spec(frame: Seq<u8>, short: bool) -> Seq<u8> {
    if short {
        match short_part_spec(frame.len()) {
            None => frame,
            Some(width) => frame.take(width as int),
        }
    } else {
        frame
    }
}

}

/// The part of a transfer of `len` bytes that a short read or write makes. One byte cannot be cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (match out { Some(width) => Some(width as nat), None => None }) == short_part_spec(len as nat),
        out is None <==> len <= 1,
        out matches Some(part) ==> part == len / 2 && 0 < part && part < len,
))]
pub(crate) fn short_part(len: usize) -> Option<usize> {
    if len > 1 { Some(len / 2) } else { None }
}

/// A short write may withhold a suffix but cannot change the offset of the next byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == write_prefix_spec(buf@, short),
    out@.len() <= buf@.len(),
    out@ == buf@.subrange(0, out@.len() as int),
    buf@.len() > 0 ==> out@.len() > 0,
    short && buf@.len() > 1 ==> out@.len() == buf@.len() / 2,
    !short || buf@.len() <= 1 ==> out@ == buf@,
))]
pub(crate) fn write_prefix(buf: &[u8], short: bool) -> &[u8] {
    if short {
        if let Some(width) = short_part(buf.len()) {
            return buf.split_at(width).0;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(buf@.subrange(0, buf@.len() as int) =~= buf@); }
    buf
}

/// Whether a wall sample can bound a lifetime. The two ends of the range stand for a clock that has no answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (representable && i64::MIN < micros && micros < i64::MAX),
))]
// lean-link: peer_expiry = RTDB.Trust.CertificateEnd.usableWall
pub(crate) fn wall_usable(micros: i64, representable: bool) -> bool {
    representable && micros != i64::MIN && micros != i64::MAX
}

/// Whether a stream can take the lifetime of its peer's certificate: a TLS stream that holds none yet, on a clock that did not
/// run backwards.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tls && !(bound || backwards)),
))]
// lean-link: peer_expiry = RTDB.Trust.CertificateEnd.initialBinding
pub(crate) fn can_bind(tls: bool, bound: bool, backwards: bool) -> bool {
    tls && !bound && !backwards
}

/// Whether a certificate that ends at `end` still stands at `now`. `usable` says whether `end` is a time at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (now < end && usable),
))]
// lean-link: peer_expiry = RTDB.Trust.CertificateEnd.admissibleEnd
pub(crate) fn stands_at(usable: bool, now: i64, end: i64) -> bool {
    usable && now < end
}

/// Both sides of the wall sample must follow the previous poll and precede the deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(regressed || reversed || due)),
))]
// lean-link: peer_expiry = RTDB.Trust.CertificateEnd.orderedSample
pub(crate) fn tick_window(regressed: bool, reversed: bool, due: bool) -> bool {
    !regressed && !reversed && !due
}

/// A suspension can exhaust the lifetime while the monotonic timer still has time left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (elapsed < lifetime && stands(usable, wall, endpoint)),
))]
// lean-link: peer_expiry = RTDB.Trust.CertificateEnd.beforeExpiry
pub(crate) fn peer_window(elapsed: u128, lifetime: u128, usable: bool, wall: i64, endpoint: i64) -> bool {
    elapsed < lifetime && stands_at(usable, wall, endpoint)
}

/// Whether a stream has a live peer. `sampled` is what its certificate said just now, and `None` without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sampled == Some(true)),
))]
// lean-link: peer_expiry = RTDB.Trust.CertificateEnd.positiveSample
pub(crate) fn live_peer(sampled: Option<bool>) -> bool {
    match sampled {
        Some(live) => live,
        None => false,
    }
}

/// A failed lifetime sample skips the timer. Only a sampled peer with a pending timer can perform I/O.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (timer_ready == Some(false)),
))]
// lean-link: peer_expiry = RTDB.Trust.CertificateEnd.permitsIo
pub(crate) fn io_after_poll(timer_ready: Option<bool>) -> bool {
    matches!(timer_ready, Some(false))
}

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

/// Whether the budget of a dial allows another address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left_nanos > 0),
))]
// lean-link: dial_budget = RTDB.Trust.DialBudget.positive
pub(crate) fn may_dial(left_nanos: u128) -> bool {
    left_nanos > 0
}

/// Only the unnamed address and names ending in the literal port suffix ":0" request allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> name@.len() == 0 || (name@.len() >= 2
        && name@[name@.len() - 2] == 58 && name@[name@.len() - 1] == 48),
))]
#[allow(clippy::indexing_slicing, reason = "The length guard covers both trailing bytes.")]
pub(crate) fn ephemeral(name: &[u8]) -> bool {
    let n = name.len();
    n == 0 || (n >= 2 && name[n - 2] == 58 && name[n - 1] == 48)
}

/// Only the last base64 line can be short. A nonempty suffix always makes progress.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= remaining && out <= 64,
        remaining > 0 ==> out > 0,
        out < 64 ==> out == remaining,
))]
pub(crate) fn pem_width(remaining: usize) -> usize {
    if remaining > 64 { 64 } else { remaining }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> certificates > 0,
))]
pub(crate) fn has_leaf(certificates: usize) -> bool {
    certificates != 0
}

/// The constrained duplex window still holds a full 256-byte transfer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        tight ==> out == 256,
        !tight ==> out == 65536,
))]
pub(crate) fn duplex_window(tight: bool) -> usize {
    if tight { 256 } else { 64 * 1024 }
}

/// Both transport entry points derive possession from the leaf, never from an intermediate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (certificates matches Some(chain) && chain@.len() > 0),
        out matches Some(leaf) ==> (certificates matches Some(chain) && chain@.len() > 0 && *leaf == chain@[0]),
))]
#[allow(clippy::indexing_slicing, reason = "The leaf exists exactly when the chain is nonempty.")]
pub(crate) fn peer_leaf<T>(certificates: Option<&[T]>) -> Option<&T> {
    let chain = match certificates {
        Some(chain) => chain,
        None => return None,
    };
    if has_leaf(chain.len()) { Some(&chain[0]) } else { None }
}

/// Only a nonempty import may supply the trust store used by the path verifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> anchors == 0,
        anchors > 0 ==> out == Some(store),
))]
pub(crate) fn nonempty_store<T>(anchors: usize, store: T) -> Option<T> {
    if anchors == 0 { None } else { Some(store) }
}

/// A possession-only listener may accept anonymous clients.
/// A listener with a trust chain checks every presented certificate, even when presentation is optional.
pub(crate) enum ClientPolicy<T> {
    PossessionOnly,
    OptionalChain(T),
    RequiredChain(T),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        mandatory ==> out == ClientPolicy::RequiredChain(checks),
        !mandatory ==> out == ClientPolicy::OptionalChain(checks),
))]
pub(crate) fn chain_policy<T>(checks: T, mandatory: bool) -> ClientPolicy<T> {
    if mandatory {
        ClientPolicy::RequiredChain(checks)
    } else {
        ClientPolicy::OptionalChain(checks)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*policy) is RequiredChain,
))]
pub(crate) fn client_mandatory<T>(policy: &ClientPolicy<T>) -> bool {
    matches!(policy, ClientPolicy::RequiredChain(_))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (*policy) is PossessionOnly,
        *policy matches ClientPolicy::OptionalChain(checks) ==> (out matches Some(actual) && *actual == checks),
        *policy matches ClientPolicy::RequiredChain(checks) ==> (out matches Some(actual) && *actual == checks),
))]
pub(crate) fn client_checks<T>(policy: &ClientPolicy<T>) -> Option<&T> {
    match policy {
        ClientPolicy::PossessionOnly => None,
        ClientPolicy::OptionalChain(checks) | ClientPolicy::RequiredChain(checks) => Some(checks),
    }
}
