//! What stands in the head slot of a database that was retired before its birth.
//!
//! The object stands where Logkeeper keeps the head of a born database, and carries a tag of RTDB, so no reader takes it for
//! one. The client verifies the same bytes in a discard receipt.

use logkeeper_contract::{Digest32, FeedKey};
use rtdb_domain::placement::{DbRef, PoolId, Scope};
use uuid::Uuid;

const TAG: &[u8] = b"rtdb/unborn-head/v1\0";

/// The end of a reservation that no birth can follow. Nothing replaces it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnbornFenceReceipt {
    pub child: DbRef,
    pub feed_key: FeedKey,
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
        let cell = text(&mut rest)?.try_into().ok()?;
        let domain = text(&mut rest)?.try_into().ok()?;
        let name = text(&mut rest)?.try_into().ok()?;
        let db = Uuid::from_bytes(fixed(&mut rest)?);
        let feed_key = FeedKey::new(counted(&mut rest)?.to_vec())?;
        let (reservation, decision) = (fixed(&mut rest)?, fixed(&mut rest)?);
        if !rest.is_empty() { return None; }
        Some(Self { child: Scope { cell, pool: PoolId::new(domain, name) }.db(db), feed_key, reservation, decision })
    }
}

/// A name has at most 63 bytes and a feed key at most [`logkeeper_contract::MAX_FEED_KEY_BYTES`], so every length fits.
fn put(out: &mut Vec<u8>, part: &[u8]) {
    out.extend_from_slice(&(part.len() as u16).to_be_bytes());
    out.extend_from_slice(part);
}

fn fixed<const N: usize>(rest: &mut &[u8]) -> Option<[u8; N]> {
    let (head, tail) = rest.split_first_chunk::<N>()?;
    *rest = tail;
    Some(*head)
}

fn counted<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
    let length = usize::from(u16::from_be_bytes(fixed(rest)?));
    let (head, tail) = rest.split_at_checked(length)?;
    *rest = tail;
    Some(head)
}

fn text(rest: &mut &[u8]) -> Option<String> { String::from_utf8(counted(rest)?.to_vec()).ok() }

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt() -> UnbornFenceReceipt {
        let name = |text: &str| text.to_owned();
        UnbornFenceReceipt {
            child: Scope {
                cell: name("cell").try_into().unwrap(),
                pool: PoolId::new(name("domain").try_into().unwrap(), name("pool").try_into().unwrap()),
            }.db(Uuid::from_u128(7)),
            feed_key: FeedKey::new(b"reserved".to_vec()).unwrap(),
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
