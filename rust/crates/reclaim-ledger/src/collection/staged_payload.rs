use bytes::Bytes;
use rtdb_blob::{error::Error, key::ObjectKey};
use rtdb_keys::{keyrings::KeyringRegions, names::{LineageId, UnitSeal}};
use std::collections::BTreeSet;

use rtdb_value::{
    error::{Anomaly, Kind, Result, UnavailableKind}, object::PhysicalObjectName, unit_digest::{ProtectedUnits, UnitDigest},
};
use uuid::Uuid;

use super::{CollectionKey, CollectionRecords, LeaseScope, bad_key};
use rtdb_unit_store::passthrough::delete_missing_ok;

/// Custody of one allocated payload leaf, independent of the lifetime of the staged directory. It records the units its part
/// carries, never none by type, so an erase's purge receipt holds only on payloads whose units intersect its own
/// (SHARD-v2 R53, R37). Custody written before units were recorded (format 1) is refused, not read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StagedPayloadKey {
    pub address: PhysicalObjectName,
    pub epoch: u64,
    pub seal: UnitSeal,
    pub units: ProtectedUnits,
}

impl StagedPayloadKey {
    fn encode(&self) -> Bytes {
        let mut bytes = Vec::with_capacity(47 + 32 * self.units.units().len());
        bytes.push(2);
        bytes.extend(self.epoch.to_be_bytes());
        bytes.extend(self.seal.lineage.0);
        bytes.extend(self.seal.keyring);
        bytes.extend(self.seal.object.to_be_bytes());
        bytes.extend((self.units.units().len() as u32).to_be_bytes());
        for unit in self.units.units() { bytes.extend(unit.0); }
        Bytes::from(bytes)
    }

    fn decode(key: &ObjectKey, address: PhysicalObjectName, bytes: &[u8]) -> Result<Self> {
        let (version, bytes) = bytes.split_first().ok_or_else(|| bad_key(key, "empty staged payload custody"))?;
        if *version != 2 { return Err(bad_key(key, "unknown staged payload custody format")); }
        let Some((epoch, bytes)) = bytes.split_first_chunk::<8>() else { return Err(bad_key(key, "missing writer epoch")); };
        let Some((lineage, bytes)) = bytes.split_first_chunk::<16>() else { return Err(bad_key(key, "missing lineage")); };
        let Some((ring, bytes)) = bytes.split_first_chunk::<16>() else { return Err(bad_key(key, "missing keyring")); };
        let Some((ordinal, bytes)) = bytes.split_first_chunk::<2>() else { return Err(bad_key(key, "invalid staged payload ordinal")); };
        let Some((count, bytes)) = bytes.split_first_chunk::<4>() else { return Err(bad_key(key, "missing staged payload unit count")); };
        let count = u32::from_be_bytes(*count) as usize;
        if count.checked_mul(32) != Some(bytes.len()) { return Err(bad_key(key, "invalid staged payload units")); }
        let units: BTreeSet<UnitDigest> = bytes.as_chunks::<32>().0.iter().map(|&unit| UnitDigest(unit)).collect();
        let units = (units.len() == count).then(|| ProtectedUnits::new(units)).flatten()
            .ok_or_else(|| bad_key(key, "staged payload custody names no units"))?;
        Ok(Self {
            address,
            epoch: u64::from_be_bytes(*epoch),
            seal: UnitSeal { lineage: LineageId(*lineage), keyring: *ring, object: u16::from_be_bytes(*ordinal) },
            units,
        })
    }
}

impl CollectionRecords<'_> {
    pub async fn claim_staged_payload(&self, database: Uuid, payload: StagedPayloadKey) -> Result<()> {
        let key = CollectionKey::StagedPayload { database, address: payload.address }.encode()?;
        self.store.put(&key, payload.encode()).await?;
        Ok(())
    }

    /// Returns one provider page of custody records. Settled records may disappear between list and get.
    pub async fn staged_payload_page(
        &self, database: Uuid, after: Option<&rtdb_blob::ListContinuation>,
    ) -> Result<(Vec<StagedPayloadKey>, Option<rtdb_blob::ListContinuation>)> {
        const PAGE: usize = 64;
        let prefix = ObjectKey::new(format!("collection/staged-payload/{}", database.simple()))?;
        let listed = self.store.list_page(&prefix, after, PAGE).await?;
        let mut payloads = Vec::with_capacity(listed.entries.len());
        for entry in listed.entries {
            let CollectionKey::StagedPayload { address, .. } = CollectionKey::parse(&entry.key, database)? else {
                return Err(bad_key(&entry.key, "unexpected key under staged payload custody"));
            };
            match self.store.read_object(&entry.key, rtdb_store::ObjectRead::Fresh).await {
                Ok(bytes) => payloads.push(StagedPayloadKey::decode(&entry.key, address, &bytes)?),
                Err(Error::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok((payloads, listed.next))
    }

    /// The caller has proved that the allocation cannot belong to a live staged part.
    /// Release custody only once both regions hold the puncture or the enclosing keyring's retirement.
    /// Custody is the retry marker. A failed post-settlement arm must leave it discoverable.
    pub async fn retire_staged_payload(
        &self, database: Uuid, payload: StagedPayloadKey, time: &rtdb_log::KeeperTime,
    ) -> Result<()> {
        self.witness_retirement(database, &[LeaseScope::Unbounded], time).await?;
        let ring = payload.seal.ring();
        let object = ObjectKey::new(payload.address.to_string())?;
        let unavailable = || Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(),
            "The staged payload key has not settled in both regions");
        match self.store.keys().settle(ring).await? {
            KeyringRegions::Retired => {}
            KeyringRegions::Live => {
                self.store.puncture_object(&object, payload.seal).await?;
                if !matches!(self.store.keys().settle(ring).await?, KeyringRegions::Live | KeyringRegions::Retired) {
                    return Err(unavailable());
                }
            }
            KeyringRegions::Absent | KeyringRegions::Behind => return Err(unavailable()),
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
    use super::*;

    #[test]
    fn staged_payload_custody_is_bound_to_its_canonical_collection_address() {
        let database = Uuid::from_u128(1);
        let payload = StagedPayloadKey {
            address: PhysicalObjectName { database_id: Uuid::from_u128(2), sequence: 3 },
            epoch: 4,
            seal: UnitSeal { lineage: LineageId([5; 16]), keyring: [6; 16], object: 7 },
            units: ProtectedUnits::new(BTreeSet::from([UnitDigest([8; 32])])).unwrap(),
        };
        let key = CollectionKey::StagedPayload { database, address: payload.address }.encode().unwrap();
        assert!(CollectionKey::parse(&key, Uuid::from_u128(2)).is_err());
        let CollectionKey::StagedPayload { address, .. } = CollectionKey::parse(&key, database).unwrap() else {
            panic!("staged payload custody");
        };
        let bytes = payload.encode();
        assert_eq!(StagedPayloadKey::decode(&key, address, &bytes).unwrap(), payload);
        assert!(StagedPayloadKey::decode(&key, address, &bytes[..bytes.len() - 1]).is_err());
        assert!(StagedPayloadKey::decode(&key, address, &bytes[1..]).is_err());
        // Custody recorded before units were (format 1), or naming none, is refused: a hard cutover without a fallback.
        let mut before = bytes.to_vec();
        before[0] = 1;
        assert!(StagedPayloadKey::decode(&key, address, &before).is_err());
        let mut unitless = bytes[..43].to_vec();
        unitless.extend(0u32.to_be_bytes());
        assert!(StagedPayloadKey::decode(&key, address, &unitless).is_err());
    }
}
