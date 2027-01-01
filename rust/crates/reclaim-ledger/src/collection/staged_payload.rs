use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_blob::ListingWalk;
use rtdb_keys::keyrings::KeyringRegions;
use rtdb_keys::names::{LineageId, UnitSeal};

use rtdb_storage_encoding::{object::PhysicalObjectName, key_id::{ProtectedUnits, KeyId}};
use rtdb_value::{codec::{ImageError, image, read_image}, error::{Anomaly, Kind, Result, UnavailableKind}};
use uuid::Uuid;

use super::{
    CollectionKey, CollectionRecords, LeaseScope, bad_key,
    late_key::{BeforeCut, Cut, Regions, before_cut, is_gone},
};
use rtdb_unit_contract::{collection_kind::CollectionKind, writer_kind::WriterKind};
use rtdb_unit_store::{ending::require_open, passthrough::delete_missing_ok, unit_store::found};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[allow(clippy::indexing_slicing, reason = "Verus proves both adjacent indices in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_order;

pub(super) fn regions(found: KeyringRegions) -> Regions {
    match found {
        KeyringRegions::Live => Regions::Live,
        KeyringRegions::Retired => Regions::Retired,
        KeyringRegions::Behind => Regions::Behind,
        KeyringRegions::Absent => Regions::Absent,
    }
}

/// Custody of one allocated payload leaf, independent of the lifetime of the staged directory. It records the units its part
/// carries, never none by type, so an erase's purge receipt holds only on payloads whose units intersect its own
/// (SHARD-v2 R53, R37). Custody in an earlier format is refused, not read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagedPayloadKey {
    pub address: PhysicalObjectName,
    pub epoch: u64,
    pub seal: UnitSeal,
    pub units: ProtectedUnits,
}

impl StagedPayloadKey {
    fn encode(&self) -> Bytes {
        Bytes::from(image(&stored::Custody {
            epoch: self.epoch,
            lineage: self.seal.lineage.0,
            keyring: self.seal.keyring,
            object: self.seal.object,
            units: self.units.units().iter().map(|unit| unit.0).collect(),
        }))
    }

    fn decode(key: &ObjectKey, address: PhysicalObjectName, bytes: &[u8]) -> Result<Self> {
        let custody: stored::Custody = read_image(bytes).map_err(|error| match error {
            ImageError::Tag(format) => Anomaly::from_code(crate::errors::STAGED_PAYLOAD_FORMAT,
                format!("Staged payload custody format {format} at {key} is not known to this node")),
            ImageError::Truncated | ImageError::Trailing => bad_key(key, "malformed staged payload custody"),
        })?;
        let units = unit_order::canonical(&custody.units)
            .then(|| ProtectedUnits::new(custody.units.into_iter().map(KeyId).collect())).flatten()
            .ok_or_else(|| bad_key(key, "staged payload custody names no units, or not each once in order"))?;
        Ok(Self {
            address,
            epoch: custody.epoch,
            seal: UnitSeal { lineage: LineageId(custody.lineage), keyring: custody.keyring, object: custody.object },
            units,
        })
    }
}

impl CollectionRecords<'_> {
    /// Records the custody first and asks then whether the claims of `database` are closed, as an upload does. The disposal lists
    /// this custody after it closed them, so it finds each payload that is stored.
    pub async fn claim_staged_payload(&self, database: Uuid, payload: StagedPayloadKey) -> Result<()> {
        let key = CollectionKey::StagedPayload { database, address: payload.address }.encode()?;
        self.store.put(&key, payload.encode()).await?;
        Ok(require_open(self.store, database, WriterKind::StagedPayload).await?)
    }

    /// The next provider page of custody records, `None` once `walk` has taken the last one. A page can be empty before the
    /// end, because settled records may disappear between list and get.
    pub async fn staged_payload_page(
        &self, database: Uuid, walk: &mut ListingWalk,
    ) -> Result<Option<Vec<StagedPayloadKey>>> {
        const PAGE: usize = 64;
        let Some(after) = walk.asks() else { return Ok(None) };
        let prefix = CollectionKind::StagedPayload.of(database)?.into_key();
        let listed = self.store.list_page(&prefix, after, PAGE).await?;
        walk.advance(listed.next, Some(&prefix))?;
        let mut payloads = Vec::with_capacity(listed.entries.len());
        for entry in listed.entries {
            payloads.extend(self.listed_payload(database, &entry.key).await?);
        }
        Ok(Some(payloads))
    }

    async fn listed_payload(&self, database: Uuid, key: &ObjectKey) -> Result<Option<StagedPayloadKey>> {
        let CollectionKey::StagedPayload { address, .. } = CollectionKey::parse(key, database)? else {
            return Err(bad_key(key, "unexpected key under staged payload custody"));
        };
        found(self.store.read_object(key, rtdb_store::ObjectRead::Fresh).await)?
            .map(|bytes| StagedPayloadKey::decode(key, address, &bytes)).transpose()
    }

    /// The caller has proved that the allocation cannot belong to a live staged part.
    /// Release custody only once both regions hold the puncture or the enclosing keyring's retirement.
    /// Custody is the retry marker. A failed post-settlement arm must leave it discoverable.
    pub async fn retire_staged_payload(
        &self, database: Uuid, payload: StagedPayloadKey, time: &dyn crate::deadline::RetirementClock,
    ) -> Result<()> {
        self.witness_retirement(database, &[LeaseScope::Unbounded], time).await?;
        let ring = payload.seal.ring();
        let object = ObjectKey::new(payload.address.to_string())?;
        let unavailable = || Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(),
            "The staged payload key has not settled in both regions");
        match before_cut(regions(self.store.keys().settle(ring).await?)) {
            BeforeCut::Done => {}
            BeforeCut::Puncture => {
                self.store.puncture_object(&object, payload.seal).await?;
                if !is_gone(Cut::Object, regions(self.store.keys().settle(ring).await?)) {
                    return Err(unavailable());
                }
            }
            BeforeCut::Retry => return Err(unavailable()),
        }
        let key = CollectionKey::StagedPayload { database, address: payload.address }.encode()?;
        self.witness_retirement(database, &[LeaseScope::Unbounded], time).await?;
        delete_missing_ok(self.store, &key).await
    }

    /// Drops the custody record of a payload whose key the caller found destroyed in both regions.
    pub(super) async fn forget_staged_payload(&self, database: Uuid, address: PhysicalObjectName) -> Result<()> {
        delete_missing_ok(self.store, &CollectionKey::StagedPayload { database, address }.encode()?).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn custody_needs_a_tombstone_or_a_puncture_confirmed_in_both_regions() {
        use rtdb_keys::keyrings::KeyringRegions::{Absent, Behind, Live, Retired};

        for (observation, first, after_puncture) in [
            (Live, BeforeCut::Puncture, true),
            (Retired, BeforeCut::Done, true),
            (Behind, BeforeCut::Retry, false),
            (Absent, BeforeCut::Retry, false),
        ] {
            assert_eq!(before_cut(regions(observation)), first);
            assert_eq!(is_gone(Cut::Object, regions(observation)), after_puncture);
        }
    }

    #[test]
    fn staged_payload_custody_is_bound_to_its_canonical_collection_address() {
        let database = Uuid::from_u128(1);
        let payload = StagedPayloadKey {
            address: PhysicalObjectName { database_id: Uuid::from_u128(2), sequence: 3 },
            epoch: 4,
            seal: UnitSeal { lineage: LineageId([5; 16]), keyring: [6; 16], object: 7 },
            units: ProtectedUnits::new(BTreeSet::from([KeyId([8; 32])])).unwrap(),
        };
        let key = CollectionKey::StagedPayload { database, address: payload.address }.encode().unwrap();
        assert!(CollectionKey::parse(&key, Uuid::from_u128(2)).is_err());
        let CollectionKey::StagedPayload { address, .. } = CollectionKey::parse(&key, database).unwrap() else {
            panic!("staged payload custody");
        };
        let bytes = payload.encode();
        assert_eq!(StagedPayloadKey::decode(&key, address, &bytes).unwrap(), payload);
        for end in 0..bytes.len() { assert!(StagedPayloadKey::decode(&key, address, &bytes[..end]).is_err(), "{end}"); }
        assert!(StagedPayloadKey::decode(&key, address, &[&bytes[..], &[0]].concat()).is_err());
        assert!(StagedPayloadKey::decode(&key, address, &bytes[1..]).is_err());
        // Custody in another format, or naming no unit, is refused: a hard cutover without a fallback.
        for format in (0..=u8::MAX).filter(|format| *format != 3) {
            let mut other = bytes.to_vec();
            other[0] = format;
            assert_eq!(StagedPayloadKey::decode(&key, address, &other).unwrap_err().code, crate::errors::STAGED_PAYLOAD_FORMAT, "{format}");
        }
        let naming = |units: &[[u8; 32]]| [&bytes[..43], &(units.len() as u64).to_be_bytes(), units.as_flattened()].concat();
        assert_eq!(naming(&[[8; 32]]), bytes);
        assert!(StagedPayloadKey::decode(&key, address, &naming(&[[7; 32], [8; 32]])).is_ok());
        let refusals: [&[[u8; 32]]; 3] = [&[], &[[8; 32], [8; 32]], &[[8; 32], [7; 32]]];
        for refused in refusals {
            assert!(StagedPayloadKey::decode(&key, address, &naming(refused)).is_err(), "{refused:?}");
        }
        for offset in 0..32 {
            let mut first = [255; 32];
            first[offset] = 127;
            let mut second = first;
            second[offset] = 128;
            second[offset + 1..].fill(0);
            assert!(StagedPayloadKey::decode(&key, address, &naming(&[first, second])).is_ok());
            assert!(StagedPayloadKey::decode(&key, address, &naming(&[second, first])).is_err());
            assert!(StagedPayloadKey::decode(&key, address, &naming(&[first, second, second])).is_err());
        }
    }
}
