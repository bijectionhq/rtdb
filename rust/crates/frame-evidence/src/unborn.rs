//! What stands in the head slot of a database that was retired before its birth.
//!
//! The object stands where Logkeeper keeps the head of a born database, and carries a tag of RTDB, so no reader takes it for
//! one. The client verifies the same bytes in a discard receipt.

/// The immutable RTDB catalog key carried by a reservation fence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReservedFeedKey(Vec<u8>);

impl ReservedFeedKey {
    pub fn new(key: Vec<u8>) -> Option<Self> { (1..=64).contains(&key.len()).then_some(Self(key)) }
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

use logkeeper_contract::Digest32;
use rtdb_domain::placement::{DbRef, PoolId};
use rtdb_value::field;
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unborn_step;
use unborn_step as step;

const TAG: &[u8] = b"rtdb/unborn-head/v1\0";

/// The end of a reservation that no birth can follow. Nothing replaces it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnbornFenceReceipt {
    pub child: DbRef,
    pub feed_key: ReservedFeedKey,
    pub reservation: Digest32,
    pub decision: Digest32,
}

impl UnbornFenceReceipt {
    /// `tag ‖ cell ‖ domain ‖ pool ‖ database u128 ‖ feed key ‖ reservation ‖ decision`. Each name and the feed key follow their
    /// length as a big-endian u16.
    pub fn bytes(&self) -> Vec<u8> {
        let Self { child: DbRef { cell, pool: PoolId { domain, name }, db }, feed_key, reservation, decision } = self;
        let mut out = TAG.to_vec();
        for text in [cell.as_str(), domain.as_str(), name.as_str()] { put(&mut out, text.as_bytes()); }
        out.extend_from_slice(db.as_bytes());
        put(&mut out, feed_key.as_bytes());
        out.extend_from_slice(reservation);
        out.extend_from_slice(decision);
        out
    }

    /// `None` for any bytes that [`Self::bytes`] does not write.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut rest = bytes.strip_prefix(TAG)?;
        let child = child(&mut rest)?;
        let feed_key = ReservedFeedKey::new(counted(&mut rest)?.to_vec())?;
        let (reservation, decision) = (field::array(&mut rest)?, field::array(&mut rest)?);
        if !step::is_whole(rest.len()) { return None; }
        Some(Self { child, feed_key, reservation, decision })
    }
}

/// A name has at most 63 bytes and a feed key a bounded number of bytes, so every length fits.
fn put(out: &mut Vec<u8>, part: &[u8]) {
    out.extend_from_slice(&step::length_bytes(part.len()));
    out.extend_from_slice(part);
}

fn counted<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
    let [high, low] = field::array::<2>(rest)?;
    field::take(rest, step::length_of(high, low))
}

/// The next part, if it is a name of the grammar of `T`.
fn name<T: TryFrom<String>>(rest: &mut &[u8]) -> Option<T> {
    let text = String::from_utf8(counted(rest)?.to_vec()).ok()?;
    T::try_from(text).ok()
}

fn child(rest: &mut &[u8]) -> Option<DbRef> {
    let (cell, domain, pool) = (name(rest)?, name(rest)?, name(rest)?);
    Some(DbRef { cell, pool: PoolId::new(domain, pool), db: Uuid::from_bytes(field::array(rest)?) })
}

#[cfg(test)]
mod tests {
    use rtdb_domain::placement::Scope;

    use super::*;

    fn receipt() -> UnbornFenceReceipt {
        let name = |text: &str| text.to_owned();
        UnbornFenceReceipt {
            child: Scope {
                cell: name("cell").try_into().unwrap(),
                pool: PoolId::new(name("domain").try_into().unwrap(), name("pool").try_into().unwrap()),
            }.db(Uuid::from_u128(7)),
            feed_key: ReservedFeedKey::new(b"reserved".to_vec()).unwrap(),
            reservation: [1; 32],
            decision: [2; 32],
        }
    }

    #[test]
    fn a_receipt_reads_back_and_no_other_length_of_it_does() {
        let bytes = receipt().bytes();
        assert_eq!(UnbornFenceReceipt::decode(&bytes), Some(receipt()));
        for end in 0..bytes.len() { assert_eq!(UnbornFenceReceipt::decode(&bytes[..end]), None); }
        assert_eq!(UnbornFenceReceipt::decode(&[&bytes[..], &[0]].concat()), None);
    }

    #[test]
    fn a_head_of_logkeeper_is_no_receipt() {
        assert_eq!(UnbornFenceReceipt::decode(logkeeper_contract::HEAD_TAG), None);
    }

    #[test]
    fn a_name_outside_the_grammar_is_refused() {
        let mut bytes = receipt().bytes();
        bytes[TAG.len() + 2] = b'C';
        assert_eq!(UnbornFenceReceipt::decode(&bytes), None);
    }
}
