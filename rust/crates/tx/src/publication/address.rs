//! The publication directory and the manifest use the same cell encoding.
//! A directory address starts with a digest-derived receipt and a separator.

#![allow(unexpected_cfgs)]

use {rtdb_value::big_endian, rtdb_domain::retry_identity::{RetryIdentity, split_derived}};

#[cfg(verus_keep_ghost)]
use {rtdb_domain::retry_identity::{derived, derived_prefix}, vstd::prelude::*};

/// A durable contribution has the same address when the owner of its cells moves.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PartKey {
    pub cell: PartCell,
    pub name: Vec<u8>,
}

/// A nonempty span of the placement space, or the unsplit home cell.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Ord, PartialEq, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PartCell(pub(super) Option<(u64, u64)>);

#[cfg_attr(verus_keep_ghost, verus_verify)]
const HOME_TAG: u8 = 0xfe;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const RANGE_TAG: u8 = 0xff;

/// Exclusive scan endpoint. Even a forty-byte all-ones key is followed
/// by a zero separator. A shorter bound can skip a legal publication.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == scan_end(),
))]
pub fn directory_end() -> Vec<u8> {
    let end = vec![u8::MAX; 41];
    #[cfg(verus_keep_ghost)]
    proof! { assert(end@ =~= scan_end()); };
    end
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn scan_end() -> Seq<u8> { Seq::new(41, |_: int| 255u8) }

impl PartCell {
    pub closed spec fn endpoints(self) -> Option<(u64, u64)> { self.0 }

    pub open spec fn valid(self) -> bool {
        self.endpoints() matches Some((start, last)) ==> start <= last
    }

    pub open spec fn wire(self) -> Seq<u8> {
        match self.endpoints() {
            None => seq![254u8],
            Some((start, last)) => seq![255u8] + big_endian::bytes(start) + big_endian::bytes(last),
        }
    }
}

/// The first and last cell of the half-open range from `start`. `end` is `None` where the range reaches the top of the space.
pub open spec fn spanned(start: u64, end: Option<u64>) -> (u64, u64) {
    (start, match end { Some(end) => (end - 1) as u64, None => u64::MAX })
}

/// Whether a part's address holds the cell `number`, which is `None` for home.
pub open spec fn within(endpoints: Option<(u64, u64)>, number: Option<u64>) -> bool {
    match (endpoints, number) {
        (None, None) => true,
        (Some((start, last)), Some(cell)) => start <= cell && cell <= last,
        _ => false,
    }
}

pub open spec fn part(body: Seq<u8>, limit: int) -> bool {
    &&& body.len() >= 2
    &&& (body[0] == 254 && 1 <= body.len() - 1 <= limit)
        || (body[0] == 255 && 1 <= body.len() - 17 <= limit
            && big_endian::value(body.skip(1)) <= big_endian::value(body.skip(9)))
}

pub open spec fn entry(data: Seq<u8>, limit: int) -> bool {
    let n: int = if data[0] == 0 { 33 } else { 40 };
    &&& derived_prefix(data)
    &&& data.len() > n
    &&& data[n] == 0
    &&& part(data.skip(n + 1), limit)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartCell {
    /// The cells from `start` to before `end`, or to the top of the space. `None` where there are none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> (end is Some && end->0 <= start),
            out is Some ==> out->0.valid() && out->0.endpoints() == Some(spanned(start, end)),
    ))]
    pub(super) fn span(start: u64, end: Option<u64>) -> Option<Self> {
        let last = match end {
            Some(end) => {
                if end <= start { return None; }
                end - 1
            }
            None => u64::MAX,
        };
        Some(Self(Some((start, last))))
    }

    /// Whether the cell `number` is one of these, where home has no number.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == within(self.endpoints(), number),
    ))]
    pub(super) fn holds(self, number: Option<u64>) -> bool {
        match (self.0, number) {
            (None, None) => true,
            (Some((start, last)), Some(cell)) => start <= cell && cell <= last,
            _ => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.wire().len(),
    ))]
    pub fn encoded_len(self) -> usize {
        if self.0.is_none() { 1 } else { 17 }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == self.wire(),
    ))]
    pub fn encode(self) -> Vec<u8> {
        match self.0 {
            None => vec![HOME_TAG],
            Some((start, last)) => {
                let mut bytes = Vec::with_capacity(self.encoded_len());
                bytes.push(RANGE_TAG);
                bytes.extend_from_slice(&big_endian::encode(start));
                bytes.extend_from_slice(&big_endian::encode(last));
                bytes
            }
        }
    }
}

impl PartKey {
    /// Encode the receipt namespace, separator, durable cell and part name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == receipt.wire() + seq![0u8] + self.cell.wire() + self.name@,
    ))]
    pub fn encode_entry(&self, receipt: RetryIdentity) -> Vec<u8> {
        let mut bytes = receipt.into_bytes();
        bytes.push(0);
        bytes.extend_from_slice(&self.cell.encode());
        bytes.extend_from_slice(&self.name);
        bytes
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> part(body@, limit as int),
        out matches Some(key) ==> key.cell.valid() && 1 <= key.name@.len() <= limit
            && body@ == key.cell.wire() + key.name@,
))]
fn parse_part(body: &[u8], limit: usize) -> Option<PartKey> {
    if body.is_empty() { return None; }
    let rest = &body[1..];
    let (cell, name) = match body[0] {
        HOME_TAG => (PartCell(None), rest),
        RANGE_TAG => {
            let (start, remaining) = big_endian::split(rest)?;
            #[cfg(verus_keep_ghost)]
            proof! { assert(remaining@ =~= body@.skip(9)); };
            let (last, name) = big_endian::split(remaining)?;
            if last < start { return None; }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(rest@ =~= big_endian::bytes(start) + big_endian::bytes(last) + name@);
                assert(body@ =~= seq![255u8] + big_endian::bytes(start) + big_endian::bytes(last) + name@);
            };
            (PartCell(Some((start, last))), name)
        }
        _ => return None,
    };
    if name.is_empty() || name.len() > limit { return None; }
    let mut owned = Vec::new();
    owned.extend_from_slice(name);
    #[cfg(verus_keep_ghost)]
    proof! { assert(body@ =~= cell.wire() + name@); };
    Some(PartKey { cell, name: owned })
}

/// Split only a complete directory entry. In particular a nonzero name,
/// cell tag or separator cannot make an all-zero receipt digest valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> entry(bytes@, limit as int),
        out matches Some((word, key)) ==> derived(word@) && key.cell.valid()
            && 1 <= key.name@.len() <= limit
            && bytes@ == word@ + seq![0u8] + key.cell.wire() + key.name@,
))]
pub fn parse_entry(bytes: &[u8], limit: usize) -> Option<(&[u8], PartKey)> {
    let (word, rest) = split_derived(bytes)?;
    if rest.is_empty() || rest[0] != 0 { return None; }
    let key = parse_part(&rest[1..], limit)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rest@ =~= seq![0u8] + (key.cell.wire() + key.name@));
        assert(bytes@ =~= word@ + seq![0u8] + key.cell.wire() + key.name@);
    };
    Some((word, key))
}
