//! Exact unique-key claims as they travel between the owners of a placed database (SHARD-v2 R45).
//!
//! A unique condition over a placed table is judged at one pinned predecessor over the claims of every owner of the
//! places its keys lie at, combined with the ordered overlay of the decision. This module is the transport only: one
//! owner's exact claims ([`UniqueClaim`]), the set a coordinator assembles from every owner at the pin ([`UniqueClaims`]),
//! and their canonical bytes, which carry them from a participant's owner to the coordinator of its `Xact`. What a claim
//! means for a decision (uniqueness over the final overlay) is the typed decision's; nothing here discloses a claim to the
//! caller.
//!
//! The set is request-local evidence (it rides on [`super::GuardedWrite::with_unique_claims`], outside the request's
//! canonical bytes) and is absent at N = 1, where the deciding head holds every claim itself.

use std::collections::BTreeMap;

use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef};

/// The canonical bytes' leading tag and version.
const TAG: &[u8] = b"rtdb.tx/unique-claims/v1\0";

/// One exact claim of a unique key: the row `row` at `place` of `table` holds `key` under the unique index `index`, at the
/// version `version` it was written, as its owner read it at the pinned predecessor.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct UniqueClaim {
    pub table: TableRef,
    pub index: String,
    pub key: Vec<u8>,
    pub place: Vec<u8>,
    pub row: Vec<u8>,
    pub version: Version,
}

/// Every owner's exact claims at one pinned predecessor `at`, by owner (a shard id): an owner listed with no claim holds
/// none of the keys asked, which is evidence too, and an owner not listed was not asked.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UniqueClaims {
    at: Version,
    owners: BTreeMap<u32, Vec<UniqueClaim>>,
}

fn invalid(message: &'static str) -> Anomaly { Anomaly::from_code(crate::errors::UNIQUE_CLAIMS_INVALID, message) }

impl UniqueClaims {
    /// No owner's claims yet, at the pinned predecessor `at`.
    pub fn new(at: Version) -> Self { Self { at, owners: BTreeMap::new() } }

    /// The pinned predecessor every claim was read at.
    pub fn at(&self) -> Version { self.at }

    /// Records `owner`'s claims, sorted and distinct. An owner is listed once: a second listing is refused, so no owner's
    /// claims are counted twice or replaced by a stale read.
    pub fn insert_owner(&mut self, owner: u32, mut claims: Vec<UniqueClaim>) -> Result<()> {
        if self.owners.contains_key(&owner) {
            return Err(invalid("An owner's unique claims are listed once"));
        }
        claims.sort();
        claims.dedup();
        self.owners.insert(owner, claims);
        Ok(())
    }

    /// The owners listed, each with its claims.
    pub fn owners(&self) -> impl Iterator<Item = (u32, &[UniqueClaim])> {
        self.owners.iter().map(|(owner, claims)| (*owner, claims.as_slice()))
    }

    /// Whether `owner` was asked.
    pub fn lists(&self, owner: u32) -> bool { self.owners.contains_key(&owner) }

    /// The claims of `key` under `table`'s unique index `index`, across every owner, with the owner that holds each.
    pub fn holders<'a>(&'a self, table: &'a TableRef, index: &'a str, key: &'a [u8]) -> impl Iterator<Item = (u32, &'a UniqueClaim)> + 'a {
        self.owners.iter().flat_map(move |(owner, claims)| claims.iter()
            .filter(move |claim| claim.table == *table && claim.index == index && claim.key == key)
            .map(move |claim| (*owner, claim)))
    }

    /// The canonical bytes: the tag, `at`, then each owner ascending with its claims ascending, every field length-prefixed.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = TAG.to_vec();
        bytes.extend_from_slice(&self.at.0.to_be_bytes());
        put_len(&mut bytes, self.owners.len());
        for (owner, claims) in &self.owners {
            bytes.extend_from_slice(&owner.to_be_bytes());
            put_len(&mut bytes, claims.len());
            for claim in claims {
                for field in [claim.table.schema.as_bytes(), claim.table.table.as_bytes(), claim.index.as_bytes(), &claim.key, &claim.place, &claim.row] {
                    put_len(&mut bytes, field.len());
                    bytes.extend_from_slice(field);
                }
                bytes.extend_from_slice(&claim.version.0.to_be_bytes());
            }
        }
        bytes
    }

    /// The claims `bytes` encode ([`Self::encode`]): refused unless they are canonical, so one set has one encoding.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut reader = Reader(bytes.strip_prefix(TAG).ok_or_else(|| invalid("Unique claims carry their tag"))?);
        let mut claims = Self::new(Version(reader.u64()?));
        let owners = reader.len()?;
        let mut previous = None;
        for _ in 0..owners {
            let owner = reader.u32()?;
            if previous.is_some_and(|previous| previous >= owner) {
                return Err(invalid("Unique claims list their owners ascending and once"));
            }
            previous = Some(owner);
            let count = reader.len()?;
            let mut listed: Vec<UniqueClaim> = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                let schema = reader.text()?;
                let table = reader.text()?;
                let claim = UniqueClaim {
                    table: TableRef::new(schema, table), index: reader.text()?, key: reader.bytes()?, place: reader.bytes()?,
                    row: reader.bytes()?, version: Version(reader.u64()?),
                };
                if listed.last().is_some_and(|last| *last >= claim) {
                    return Err(invalid("An owner's unique claims are ascending and distinct"));
                }
                listed.push(claim);
            }
            claims.owners.insert(owner, listed);
        }
        if !reader.0.is_empty() {
            return Err(invalid("Unique claims end where their owners do"));
        }
        Ok(claims)
    }
}

fn put_len(bytes: &mut Vec<u8>, len: usize) { bytes.extend_from_slice(&(len as u64).to_be_bytes()); }

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8]> {
        if self.0.len() < n {
            return Err(invalid("Unique claims end early"));
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }

    fn u64(&mut self) -> Result<u64> { Ok(u64::from_be_bytes(self.take(8)?.try_into().expect("eight bytes"))) }

    fn u32(&mut self) -> Result<u32> { Ok(u32::from_be_bytes(self.take(4)?.try_into().expect("four bytes"))) }

    fn len(&mut self) -> Result<usize> { usize::try_from(self.u64()?).map_err(|_| invalid("A unique claims length is too long")) }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.len()?;
        Ok(self.take(len)?.to_vec())
    }

    fn text(&mut self) -> Result<String> { String::from_utf8(self.bytes()?).map_err(|_| invalid("A unique claim's name is UTF-8")) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim(key: &[u8], place: &[u8]) -> UniqueClaim {
        UniqueClaim {
            table: TableRef::new("app", "users"), index: "email".into(), key: key.to_vec(), place: place.to_vec(), row: b"r".to_vec(),
            version: Version(7),
        }
    }

    /// SHARD-v2 R45: the claims of two owners at one pin survive their canonical bytes, an owner is listed once, and a
    /// non-canonical encoding is refused.
    #[test]
    fn unique_claims_round_trip_and_refuse_a_second_listing() {
        let mut claims = UniqueClaims::new(Version(41));
        claims.insert_owner(1, vec![claim(b"b", b"p1"), claim(b"a", b"p1"), claim(b"a", b"p1")]).unwrap();
        claims.insert_owner(0, Vec::new()).unwrap();
        assert_eq!(claims.insert_owner(1, Vec::new()).unwrap_err().code, crate::errors::UNIQUE_CLAIMS_INVALID);
        let decoded = UniqueClaims::decode(&claims.encode()).unwrap();
        assert_eq!(decoded, claims);
        assert_eq!(decoded.at(), Version(41));
        assert!(decoded.lists(0) && decoded.lists(1) && !decoded.lists(2));
        let table = TableRef::new("app", "users");
        assert_eq!(decoded.holders(&table, "email", b"a").map(|(owner, _)| owner).collect::<Vec<_>>(), vec![1], "deduplicated");
        let mut trailing = claims.encode();
        trailing.push(0);
        assert!(UniqueClaims::decode(&trailing).is_err());
        assert!(UniqueClaims::decode(b"rtdb.tx/other").is_err());
    }
}
