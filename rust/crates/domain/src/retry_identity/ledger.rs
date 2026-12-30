//! Canonical ledger representation. Only the bytes survive construction.
//! Receipt replay and compaction open the same tag and deadline.

#![allow(unexpected_cfgs)]

use rtdb_value::{big_endian, timestamp::Timestamp};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first byte of a perpetual identity.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PERPETUAL_TAG: u8 = 0x00;
/// The high bit of the first byte marks a bounded identity.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const BOUNDED_BIT: u8 = 0x80;
/// Width of a bounded identity's tagged horizon.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const HORIZON_BYTES: usize = 8;
/// Minimum payload length, excluding the tag.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_PERPETUAL_PAYLOAD_BYTES: usize = 16;
/// Maximum payload length, excluding the tag.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_PERPETUAL_PAYLOAD_BYTES: usize = 63;
/// Minimum perpetual ledger length, including the tag.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_PERPETUAL_LEDGER_BYTES: usize = 1 + MIN_PERPETUAL_PAYLOAD_BYTES;
/// Minimum nonce length, excluding the tagged horizon.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_NONCE_BYTES: usize = 16;
/// Maximum nonce length, excluding the tagged horizon.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_NONCE_BYTES: usize = 56;
/// Minimum bounded ledger length, including the tagged horizon.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_BOUNDED_LEDGER_BYTES: usize = HORIZON_BYTES + MIN_NONCE_BYTES;
/// Maximum length of either class of ledger word.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_LEDGER_BYTES: usize = 64;

/// The public boundary maps these distinctions to INVALID_RETRY_IDENTITY.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug)]
pub(super) enum Invalid {
    Empty,
    TooLong,
    Untagged,
    InvalidPayloadLength,
    ZeroPayload,
    Truncated,
    InvalidHorizonOrNonceLength,
    ZeroNonce,
    ContradictoryHorizon,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Invalid {
    /// What the caller of a refused identity reads.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == match self {
            Self::Empty => "A retry identity cannot be empty"@,
            Self::TooLong => "A retry identity exceeds 64 bytes"@,
            Self::Untagged => "Untagged retry identity bytes (leading byte 0x01..=0x7F) are refused"@,
            Self::InvalidPayloadLength => "A perpetual retry identity needs a payload of 16 to 63 bytes"@,
            Self::ZeroPayload => "A perpetual retry identity payload must not be all zero"@,
            Self::Truncated => "A bounded retry identity must contain 24 to 64 bytes"@,
            Self::InvalidHorizonOrNonceLength =>
                "A bounded retry identity needs a horizon at or after the Unix epoch and a nonce of 16 to 56 bytes"@,
            Self::ZeroNonce => "A bounded retry identity nonce must not be all zero"@,
            Self::ContradictoryHorizon => "A stored receipt horizon is invalid or disagrees with its retry key"@,
        },
    ))]
    pub(super) fn said(self) -> &'static str {
        match self {
            Self::Empty => "A retry identity cannot be empty",
            Self::TooLong => "A retry identity exceeds 64 bytes",
            Self::Untagged => "Untagged retry identity bytes (leading byte 0x01..=0x7F) are refused",
            Self::InvalidPayloadLength => "A perpetual retry identity needs a payload of 16 to 63 bytes",
            Self::ZeroPayload => "A perpetual retry identity payload must not be all zero",
            Self::Truncated => "A bounded retry identity must contain 24 to 64 bytes",
            Self::InvalidHorizonOrNonceLength =>
                "A bounded retry identity needs a horizon at or after the Unix epoch and a nonce of 16 to 56 bytes",
            Self::ZeroNonce => "A bounded retry identity nonce must not be all zero",
            Self::ContradictoryHorizon => "A stored receipt horizon is invalid or disagrees with its retry key",
        }
    }
}

/// A perpetual retry identity. The leading zero is separate from every payload byte.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PerpetualIdentity {
    bytes: Vec<u8>,
}

/// A bounded retry identity. Its horizon is the low 63 bits of its big-endian prefix.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BoundedIdentity {
    bytes: Vec<u8>,
}

/// Sealed retry identity carrying its lifetime class explicitly.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub enum RetryIdentity {
    Perpetual(PerpetualIdentity),
    Bounded(BoundedIdentity),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
impl Clone for RetryIdentity {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.wire() == self.wire(),
        (out is Perpetual) == (self is Perpetual),
        out.valid() == self.valid(),
    ))]
    fn clone(&self) -> Self {
        match self {
            Self::Perpetual(p) => Self::Perpetual(PerpetualIdentity { bytes: p.bytes.clone() }),
            Self::Bounded(b) => Self::Bounded(BoundedIdentity { bytes: b.bytes.clone() }),
        }
    }
}

/// Verdict for a fresh attempt, after proving the receipt slot is empty.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: key_admission
pub enum RetryWindow {
    Open,
    Expired(Timestamp),
    TooLong(Timestamp),
}

/// What remains of the key on a stored receipt. Only redaction allows the
/// horizon column to stand in for the original key.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug)]
pub enum ReceiptKey<'a> {
    Visible(&'a [u8]),
    Redacted,
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn prefix(h: i64) -> Seq<u8> {
    big_endian::bytes((h as u64) | 0x8000000000000000u64)
}

pub open spec fn opens(bytes: Seq<u8>) -> i64 {
    (big_endian::value(bytes) & 0x7fffffffffffffffu64) as i64
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires horizon.0 >= 0,
    ensures out@ == prefix(horizon.0),
))]
fn header(horizon: Timestamp) -> [u8; HORIZON_BYTES] {
    big_endian::encode((horizon.0 as u64) | 0x8000_0000_0000_0000)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes@.len() >= 8,
    ensures out.0 == opens(bytes@),
))]
fn open_horizon(bytes: &[u8]) -> Timestamp {
    let (word, _) = big_endian::split(bytes).unwrap();
    Timestamp((word & i64::MAX as u64) as i64)
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn nonzero(data: Seq<u8>) -> bool {
    exists|k: int| 0 <= k < data.len() && #[trigger] data[k] != 0
}

pub open spec fn payload_ok(payload: Seq<u8>) -> bool {
    16 <= payload.len() <= 63 && nonzero(payload)
}

pub open spec fn nonce_ok(h: i64, nonce: Seq<u8>) -> bool {
    h >= 0 && 16 <= nonce.len() <= 56 && nonzero(nonce)
}

pub open spec fn is_perpetual(bytes: Seq<u8>) -> bool {
    &&& 17 <= bytes.len() <= 64
    &&& bytes[0] == 0
    &&& nonzero(bytes.skip(1))
}

pub open spec fn is_bounded(bytes: Seq<u8>) -> bool {
    &&& 24 <= bytes.len() <= 64
    &&& bytes[0] >= 128
    &&& nonzero(bytes.skip(8))
}

pub open spec fn canonical(bytes: Seq<u8>) -> bool {
    is_perpetual(bytes) || is_bounded(bytes)
}

/// The envelope length takes precedence over the tag, then the payload length over its contents.
pub(super) open spec fn refused_as(bytes: Seq<u8>, reason: Invalid) -> bool {
    match reason {
        Invalid::Empty => bytes.len() == 0,
        Invalid::TooLong => bytes.len() > 64,
        Invalid::Untagged => 0 < bytes.len() <= 64 && 0 < bytes[0] < 128,
        Invalid::InvalidPayloadLength => 0 < bytes.len() < 17 && bytes[0] == 0,
        Invalid::ZeroPayload => 17 <= bytes.len() <= 64 && bytes[0] == 0 && !nonzero(bytes.skip(1)),
        Invalid::Truncated => 0 < bytes.len() < 24 && bytes[0] >= 128,
        Invalid::ZeroNonce => 24 <= bytes.len() <= 64 && bytes[0] >= 128 && !nonzero(bytes.skip(8)),
        Invalid::InvalidHorizonOrNonceLength | Invalid::ContradictoryHorizon => false,
    }
}

pub open spec fn derived(bytes: Seq<u8>) -> bool {
    (bytes.len() == 33 && is_perpetual(bytes)) || (bytes.len() == 40 && is_bounded(bytes))
}

pub open spec fn derived_prefix(bytes: Seq<u8>) -> bool {
    (bytes.len() >= 33 && is_perpetual(bytes.take(33))) ||
    (bytes.len() >= 40 && is_bounded(bytes.take(40)))
}

pub open spec fn deadline(bytes: Seq<u8>) -> Option<Timestamp> {
    if is_bounded(bytes) { Some(Timestamp(opens(bytes))) } else { None }
}

pub open spec fn reached(key: Option<Timestamp>, floor: Option<Timestamp>) -> bool {
    match (key, floor) {
        (Some(h), Some(w)) => h.0 <= w.0,
        _ => false,
    }
}

pub open spec fn earliest(a: Option<Timestamp>, b: Option<Timestamp>) -> Option<Timestamp> {
    match (a, b) {
        (None, _) => b,
        (_, None) => a,
        (Some(x), Some(y)) => if x.0 <= y.0 { a } else { b },
    }
}

pub open spec fn agrees(key: ReceiptKey, stored: Option<Timestamp>) -> bool {
    match key {
        ReceiptKey::Visible(bytes) =>
            canonical(bytes@) && (stored is None || stored == deadline(bytes@)),
        ReceiptKey::Redacted => match stored {
            None => true,
            Some(h) => h.0 >= 0,
        },
        ReceiptKey::Missing => stored is None,
    }
}

pub open spec fn carried(key: ReceiptKey, stored: Option<Timestamp>) -> Option<Timestamp> {
    match key {
        ReceiptKey::Visible(bytes) => deadline(bytes@),
        ReceiptKey::Redacted => stored,
        ReceiptKey::Missing => None,
    }
}

/// Retained.checkWindow uses a mathematical difference, including when
/// the sample and horizon lie at opposite signed timestamp extrema.
// lean-link: key_admission
pub open spec fn window(
    horizon: Option<Timestamp>, sample: Timestamp, folded: Option<Timestamp>, max_micros: u128,
) -> RetryWindow {
    match horizon {
        None => RetryWindow::Open,
        Some(h) => {
            let lower = match folded {
                Some(t) => if sample.0 < t.0 { t.0 } else { sample.0 },
                None => sample.0,
            };
            if h.0 <= lower { RetryWindow::Expired(h) }
            else if (lower as int) + (max_micros as int) < (h.0 as int) { RetryWindow::TooLong(h) }
            else { RetryWindow::Open }
        },
    }
}

impl PerpetualIdentity {
    pub closed spec fn wire(&self) -> Seq<u8> { self.bytes@ }
}

impl BoundedIdentity {
    pub closed spec fn wire(&self) -> Seq<u8> { self.bytes@ }
}

impl RetryIdentity {
    pub open spec fn wire(&self) -> Seq<u8> {
        match self {
            Self::Perpetual(p) => p.wire(),
            Self::Bounded(b) => b.wire(),
        }
    }

    pub open spec fn valid(&self) -> bool {
        match self {
            Self::Perpetual(p) => is_perpetual(p.wire()),
            Self::Bounded(b) => is_bounded(b.wire()),
        }
    }
}

pub(super) proof fn prefix_opens(h: i64)
    requires h >= 0,
    ensures prefix(h).len() == 8, prefix(h)[0] >= 128, opens(prefix(h)) == h,
{
    let n = (h as u64) | 0x8000000000000000u64;
    big_endian::value_bytes(n);
    assert((n >> 56u64) as u8 >= 128 && (n & 0x7fffffffffffffffu64) as i64 == h)
        by (bit_vector) requires h >= 0, n == (h as u64) | 0x8000000000000000u64;
}

pub(super) proof fn opens_prefix(bytes: Seq<u8>)
    requires bytes.len() >= 8, bytes[0] >= 128,
    ensures opens(bytes) >= 0, prefix(opens(bytes)) == bytes.take(8),
{
    big_endian::bytes_value(bytes);
    let n = big_endian::value(bytes);
    assert((n >> 56u64) as u8 >= 128);
    assert((n & 0x7fffffffffffffffu64) as i64 >= 0
        && (((n & 0x7fffffffffffffffu64) as i64 as u64) | 0x8000000000000000u64) == n)
        by (bit_vector) requires (n >> 56u64) as u8 >= 128;
}

}

/// Validate only the payload, never the prefix. A nonzero deadline cannot
/// turn a zero nonce into a valid identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= bytes@.len(),
    ensures out == nonzero(bytes@.skip(start as int)),
))]
fn has_payload(bytes: &[u8], start: usize) -> bool {
    let mut i = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= i <= bytes@.len(),
            forall|k: int| start <= k < i ==> #[trigger] bytes@[k] == 0,
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@.skip(start as int)[i - start] != 0); };
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> canonical(bytes@),
        out matches Err(reason) ==> refused_as(bytes@, reason),
        out matches Ok(h) ==> h == deadline(bytes@),
))]
pub(super) fn inspect(bytes: &[u8]) -> Result<Option<Timestamp>, Invalid> {
    if bytes.is_empty() {
        return Err(Invalid::Empty);
    }
    if bytes.len() > MAX_LEDGER_BYTES {
        return Err(Invalid::TooLong);
    }
    if bytes[0] == PERPETUAL_TAG {
        if bytes.len() < MIN_PERPETUAL_LEDGER_BYTES {
            return Err(Invalid::InvalidPayloadLength);
        }
        if !has_payload(bytes, 1) {
            return Err(Invalid::ZeroPayload);
        }
        return Ok(None);
    }
    if bytes[0] < BOUNDED_BIT {
        return Err(Invalid::Untagged);
    }
    if bytes.len() < MIN_BOUNDED_LEDGER_BYTES {
        return Err(Invalid::Truncated);
    }
    if !has_payload(bytes, HORIZON_BYTES) {
        return Err(Invalid::ZeroNonce);
    }
    Ok(Some(open_horizon(bytes)))
}

/// Check the redundant column while the body can still authenticate it.
/// A malformed visible key cannot be rescued by a plausible horizon.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> agrees(key, stored),
        out matches Ok(h) ==> h == carried(key, stored)
            && (h matches Some(t) ==> t.0 >= 0),
))]
pub(super) fn receipt_horizon(key: ReceiptKey<'_>, stored: Option<Timestamp>) -> Result<Option<Timestamp>, Invalid> {
    let derived = match key {
        ReceiptKey::Visible(bytes) => {
            let h = inspect(bytes)?;
            #[cfg(verus_keep_ghost)]
            proof! { if is_bounded(bytes@) { opens_prefix(bytes@); } };
            h
        }
        ReceiptKey::Redacted => stored,
        ReceiptKey::Missing => None,
    };
    if let Some(retained) = stored {
        match derived {
            Some(t) if retained.0 >= 0 && t.0 == retained.0 => {}
            _ => return Err(Invalid::ContradictoryHorizon),
        }
    }
    Ok(derived)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> payload_ok(payload@),
        out matches Err(reason) ==> reason == (if 16 <= payload@.len() <= 63 {
            Invalid::ZeroPayload
        } else {
            Invalid::InvalidPayloadLength
        }),
        out matches Ok(p) ==> p.wire() == seq![0u8] + payload@ && is_perpetual(p.wire()),
))]
pub(super) fn perpetual(payload: &[u8]) -> Result<PerpetualIdentity, Invalid> {
    if payload.len() < MIN_PERPETUAL_PAYLOAD_BYTES || payload.len() > MAX_PERPETUAL_PAYLOAD_BYTES {
        return Err(Invalid::InvalidPayloadLength);
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(payload@.skip(0) =~= payload@); };
    if !has_payload(payload, 0) {
        return Err(Invalid::ZeroPayload);
    }
    let mut bytes = Vec::with_capacity(1 + payload.len());
    bytes.push(PERPETUAL_TAG);
    bytes.extend_from_slice(payload);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.skip(1) =~= payload@); };
    Ok(PerpetualIdentity { bytes })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> nonce_ok(horizon.0, nonce@),
        out matches Err(reason) ==> reason == (if horizon.0 >= 0 && 16 <= nonce@.len() <= 56 {
            Invalid::ZeroNonce
        } else {
            Invalid::InvalidHorizonOrNonceLength
        }),
        out matches Ok(b) ==> b.wire() == prefix(horizon.0) + nonce@
            && is_bounded(b.wire()) && opens(b.wire()) == horizon.0,
))]
pub(super) fn bounded(horizon: Timestamp, nonce: &[u8]) -> Result<BoundedIdentity, Invalid> {
    if horizon.0 < 0 || nonce.len() < MIN_NONCE_BYTES || nonce.len() > MAX_NONCE_BYTES {
        return Err(Invalid::InvalidHorizonOrNonceLength);
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(nonce@.skip(0) =~= nonce@); };
    if !has_payload(nonce, 0) {
        return Err(Invalid::ZeroNonce);
    }
    let mut bytes = Vec::with_capacity(HORIZON_BYTES + nonce.len());
    bytes.extend_from_slice(&header(horizon));
    bytes.extend_from_slice(nonce);
    #[cfg(verus_keep_ghost)]
    proof! {
        prefix_opens(horizon.0);
        assert(bytes@.skip(8) =~= nonce@);
    };
    Ok(BoundedIdentity { bytes })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> canonical(bytes@),
        out matches Err(reason) ==> refused_as(bytes@, reason),
        out matches Ok(key) ==> key.valid() && key.wire() == bytes@,
))]
pub(super) fn decode(bytes: &[u8]) -> Result<RetryIdentity, Invalid> {
    let horizon = inspect(bytes)?;
    let mut owned = Vec::with_capacity(bytes.len());
    owned.extend_from_slice(bytes);
    let key = match horizon {
        None => RetryIdentity::Perpetual(PerpetualIdentity { bytes: owned }),
        Some(_) => RetryIdentity::Bounded(BoundedIdentity { bytes: owned }),
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(key.wire() =~= bytes@);
        assert(horizon == deadline(bytes@));
        assert(key.valid());
    };
    Ok(key)
}

impl PerpetualIdentity {
    /// The caller payload without the leading zero tag.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires is_perpetual(self.wire()),
        ensures out@ == self.wire().skip(1),
    ))]
    pub fn payload(&self) -> &[u8] {
        &self.bytes[1..]
    }

    /// The canonical ledger bytes, including the leading zero tag.
    #[cfg_attr(verus_keep_ghost, verus_spec(perpetual_bytes => ensures perpetual_bytes@ == self.wire()))]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consume the identity, returning its canonical ledger bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(perpetual_bytes => ensures perpetual_bytes@ == self.wire()))]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

impl BoundedIdentity {
    /// The horizon encoded into the prefix of this identity.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires is_bounded(self.wire()),
        ensures out.0 == opens(self.wire()), out.0 >= 0,
    ))]
    pub fn horizon(&self) -> Timestamp {
        #[cfg(verus_keep_ghost)]
        proof! { opens_prefix(self.wire()); };
        open_horizon(&self.bytes)
    }

    /// The caller nonce without the tagged eight-byte horizon.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires is_bounded(self.wire()),
        ensures out@ == self.wire().skip(8),
    ))]
    pub fn nonce(&self) -> &[u8] {
        &self.bytes[HORIZON_BYTES..]
    }

    /// The canonical ledger bytes, including the tagged horizon.
    #[cfg_attr(verus_keep_ghost, verus_spec(bounded_bytes => ensures bounded_bytes@ == self.wire()))]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consume the identity, returning its canonical ledger bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(bounded_bytes => ensures bounded_bytes@ == self.wire()))]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Silence is insufficient. A witnessed bound at the deadline suffices.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires is_bounded(self.wire()),
        ensures out == reached(deadline(self.wire()), witnessed),
    ))]
    pub fn expired(&self, witnessed: Option<Timestamp>) -> bool {
        expired(Some(self.horizon()), witnessed)
    }
}

/// A missing floor or a perpetual identity never expires a retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reached(horizon, witnessed),
))]
pub fn expired(horizon: Option<Timestamp>, witnessed: Option<Timestamp>) -> bool {
    match (horizon, witnessed) {
        (Some(h), Some(w)) => w.0 >= h.0,
        _ => false,
    }
}

/// Extend a file summary or combine two summaries. No bounded deadline
/// means the summary is empty, even when perpetual receipts are present.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == earliest(prior, next),
        forall|w: Option<Timestamp>| #[trigger] reached(out, w)
            == (reached(prior, w) || reached(next, w)),
))]
pub fn earlier_horizon(prior: Option<Timestamp>, next: Option<Timestamp>) -> Option<Timestamp> {
    match (prior, next) {
        (Some(a), Some(b)) if a.0 <= b.0 => prior,
        (_, None) => prior,
        _ => next,
    }
}

impl RetryIdentity {
    /// The horizon of a bounded identity, or `None` for a perpetual identity.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures out == deadline(self.wire()),
    ))]
    pub fn horizon(&self) -> Option<Timestamp> {
        match self {
            Self::Perpetual(_) => None,
            Self::Bounded(bounded) => Some(bounded.horizon()),
        }
    }

    /// Whether a witnessed floor has reached the key's deadline.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures out == reached(deadline(self.wire()), witnessed),
    ))]
    pub fn expired(&self, witnessed: Option<Timestamp>) -> bool {
        self.expired_horizon(witnessed).is_some()
    }

    /// The original deadline when the key is already settled by the floor.
    /// This decision precedes the receipt read, including after compaction.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures out == if reached(deadline(self.wire()), witnessed) { deadline(self.wire()) } else { None },
    ))]
    pub fn expired_horizon(&self, witnessed: Option<Timestamp>) -> Option<Timestamp> {
        let horizon = self.horizon();
        if expired(horizon, witnessed) { horizon } else { None }
    }

    /// A fresh sample can advance the lower bound but never weaken a
    /// folded witness under which compaction may already have run.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures out == window(deadline(self.wire()), sample, folded, max_micros),
    ))]
    pub fn check_window(&self, sample: Timestamp, folded: Option<Timestamp>, max_micros: u128) -> RetryWindow {
        let Some(h) = self.horizon() else { return RetryWindow::Open; };
        let lower = match folded {
            Some(t) if t.0 > sample.0 => t,
            _ => sample,
        };
        if expired(Some(h), Some(lower)) {
            return RetryWindow::Expired(h);
        }
        let span = lower.micros_until(h) as u128;
        if span > max_micros { RetryWindow::TooLong(h) } else { RetryWindow::Open }
    }

    /// The canonical bytes under which this key occupies a ledger slot.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.wire()))]
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Perpetual(perpetual) => perpetual.as_bytes(),
            Self::Bounded(bounded) => bounded.as_bytes(),
        }
    }

    /// Consume the identity, returning its canonical ledger bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.wire()))]
    pub fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::Perpetual(perpetual) => perpetual.into_bytes(),
            Self::Bounded(bounded) => bounded.into_bytes(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out is Ok <==> nonzero(digest@),
            out matches Err(reason) ==> reason == (if self is Bounded { Invalid::ZeroNonce } else { Invalid::ZeroPayload }),
            out matches Ok(key) ==> key.valid() && deadline(key.wire()) == deadline(self.wire())
                && match self {
                    Self::Perpetual(_) => key.wire() == seq![0u8] + digest@,
                    Self::Bounded(b) => key.wire() == prefix(opens(b.wire())) + digest@,
                },
    ))]
    pub(super) fn derive_key(&self, digest: &[u8; 32]) -> Result<Self, Invalid> {
        match self {
            Self::Perpetual(_) => Ok(Self::Perpetual(perpetual(digest)?)),
            Self::Bounded(b) => Ok(Self::Bounded(bounded(b.horizon(), digest)?)),
        }
    }
}

/// A receipt replaces only the payload or nonce, retaining the original encoded lifetime.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key.valid(),
    ensures
        out is Ok <==> nonzero(digest@),
        out matches Err(reason) ==> reason == (if key is Bounded { Invalid::ZeroNonce } else { Invalid::ZeroPayload }),
        out matches Ok(receipt) ==> receipt.valid() && deadline(receipt.wire()) == deadline(key.wire())
            && receipt.wire() == (if key is Bounded { key.wire().take(8) } else { seq![0u8] }) + digest@,
))]
pub(super) fn receipt_from_digest(key: &RetryIdentity, digest: &[u8; 32]) -> Result<RetryIdentity, Invalid> {
    #[cfg(verus_keep_ghost)]
    proof! { if let RetryIdentity::Bounded(_) = *key { opens_prefix(key.wire()); } };
    key.derive_key(digest)
}

/// Separate a digest-derived receipt key from the rest of an address.
/// Only derived keys have a fixed payload width. Validate that payload
/// before the caller groups entries or charges a release under the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> derived_prefix(bytes@),
        out matches Some((word, rest)) ==> derived(word@) && bytes@ == word@ + rest@,
))]
pub fn split_derived(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    if bytes.is_empty() { return None; }
    let width = if bytes[0] == PERPETUAL_TAG { 1 + 32 } else { HORIZON_BYTES + 32 };
    if bytes.len() < width { return None; }
    let word = &bytes[..width];
    if inspect(word).is_err() { return None; }
    Some((word, &bytes[width..]))
}

#[cfg(verus_keep_ghost)]
verus! {

pub type Deadlines<T> = spec_fn(T) -> Option<Timestamp>;

pub open spec fn column<T, Read: Fn(&T) -> Option<Timestamp>>(
    read: Read, deadlines: Deadlines<T>,
) -> bool {
    &&& forall|item: &T| #[trigger] call_requires(read, (item,))
    &&& forall|item: &T, answer: Option<Timestamp>| #[trigger] call_ensures(read, (item,), answer)
        ==> answer == deadlines(*item)
}

pub open spec fn survives<T>(deadlines: Deadlines<T>, floor: Option<Timestamp>) -> spec_fn(T) -> bool {
    |item: T| !reached(deadlines(item), floor)
}

} // verus!

/// Remove only receipts witnessed at the planning root. The order and
/// multiplicity of the remaining rows are part of the persisted result.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires forall|item: &T| #[trigger] call_requires(read, (item,)),
    ensures forall|deadlines: Deadlines<T>| #[trigger] column(read, deadlines) ==>
        final(rows)@ == old(rows)@.filter(survives(deadlines, floor)),
))]
pub fn retain_unexpired<T, Read: Fn(&T) -> Option<Timestamp>>(
    rows: &mut Vec<T>, floor: Option<Timestamp>, read: Read,
) {
    let mut at = 0;
    let mut kept = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|item: &T| #[trigger] call_requires(read, (item,)),
            kept <= at <= rows@.len(),
            rows@.len() == old(rows)@.len(),
            forall|deadlines: Deadlines<T>| #[trigger] column(read, deadlines) ==>
                rows@.take(kept as int) == old(rows)@.take(at as int).filter(survives(deadlines, floor)),
            forall|i: int| at <= i < rows@.len() ==> #[trigger] rows@[i] == old(rows)@[i],
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            let prefix = old(rows)@.take(at as int);
            assert(old(rows)@.take(at + 1) =~= prefix.push(rows@[at as int]));
            assert forall|deadlines: Deadlines<T>| #[trigger] column(read, deadlines) implies
                old(rows)@.take(at + 1).filter(survives(deadlines, floor)) ==
                    if survives(deadlines, floor)(rows@[at as int]) {
                        prefix.filter(survives(deadlines, floor)).push(rows@[at as int])
                    } else {
                        prefix.filter(survives(deadlines, floor))
                    } by {
                prefix.lemma_filter_push(rows@[at as int], survives(deadlines, floor));
            }
        }
        if !expired(read(&rows[at]), floor) {
            if kept != at { rows.swap(kept, at); }
            kept += 1;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(old(rows)@.take(at as int) =~= old(rows)@);
    }
    rows.truncate(kept);
}
