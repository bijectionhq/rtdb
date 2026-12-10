use std::collections::{BTreeMap, BTreeSet};
use serde::{Deserialize, Serialize};
use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, coord::Cut as Basis};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claim(Vec<u8>);

impl Claim {
    pub fn from_bytes(bytes: Vec<u8>) -> Self { Self(bytes) }
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
    pub fn into_bytes(self) -> Vec<u8> { self.0 }
}

impl rtdb_value::read_token::TokenPayload for Claim {
    const PURPOSE: &'static str = "rtdb.read/claim";
    const MAX_BYTES: usize = MAX_CLAIM_PAYLOAD_BYTES;

    fn invalid() -> Anomaly {
        invalid_claim()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ClaimRegion {
    Table(TableRef),
    Row { table: TableRef, iid: Iid },
    IndexRange { table: TableRef, index: String, lower: Option<Vec<u8>>, upper: Option<Vec<u8>> },
}

impl ClaimRegion {
    pub fn table(&self) -> &TableRef {
        match self {
            Self::Table(table) | Self::Row { table, .. } | Self::IndexRange { table, .. } => table,
        }
    }
}

const MAX_CLAIM_TABLES: usize = 32;
pub const MAX_REGIONS_PER_TABLE: usize = 16;
const MAX_REGION_BYTES: usize = 1024;
const MAX_FOOTPRINT_BYTES: usize = 16 * 1024;
pub const MAX_CLAIM_PAYLOAD_BYTES: usize = MAX_FOOTPRINT_BYTES + 2048;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimFootprint(Option<BTreeSet<ClaimRegion>>);

impl ClaimFootprint {
    pub fn from_regions(regions: impl IntoIterator<Item = ClaimRegion>) -> Self {
        let mut tables = BTreeMap::<TableRef, Option<BTreeSet<ClaimRegion>>>::new();
        for region in regions {
            let table = region.table();
            if table.schema.len().saturating_add(table.table.len()) > MAX_REGION_BYTES
                || (tables.len() == MAX_CLAIM_TABLES && !tables.contains_key(table))
            {
                return Self::default();
            }
            let entry = tables.entry(table.clone()).or_insert_with(|| Some(BTreeSet::new()));
            let Some(parts) = entry.as_mut() else { continue; };
            if matches!(region, ClaimRegion::Table(_)) || oversized_or_invalid(&region) {
                *entry = None;
                continue;
            }
            parts.insert(region);
            if parts.len() > MAX_REGIONS_PER_TABLE {
                *entry = None;
            }
        }
        let coarse = tables.keys().cloned().map(ClaimRegion::Table).collect();
        let mut precise = BTreeSet::new();
        for (table, parts) in tables {
            match parts {
                Some(parts) => precise.extend(parts),
                None => { precise.insert(ClaimRegion::Table(table)); }
            }
        }
        if fits_footprint(&precise) {
            return Self(Some(precise));
        }
        if fits_footprint(&coarse) { Self(Some(coarse)) } else { Self::default() }
    }

    pub fn regions(&self) -> Option<&BTreeSet<ClaimRegion>> { self.0.as_ref() }
}

fn oversized_or_invalid(region: &ClaimRegion) -> bool {
    if let ClaimRegion::IndexRange { index, lower, upper, .. } = region
        && (index.len().saturating_add(lower.as_ref().map_or(0, Vec::len))
            .saturating_add(upper.as_ref().map_or(0, Vec::len)) > MAX_REGION_BYTES
            || lower.as_ref().zip(upper.as_ref()).is_some_and(|(lower, upper)| lower > upper))
    {
        return true;
    }
    serde_json::to_vec(region).is_ok_and(|bytes| bytes.len() > MAX_REGION_BYTES)
}

fn fits_footprint(regions: &BTreeSet<ClaimRegion>) -> bool {
    serde_json::to_vec(regions).is_ok_and(|bytes| bytes.len() <= MAX_FOOTPRINT_BYTES)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClaimBinding {
    #[default]
    Unbound,
    Grant([u8; 32]),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimEvidence {
    pub basis: Basis,
    pub footprint: ClaimFootprint,
    #[serde(default)]
    pub binding: ClaimBinding,
}

pub trait ClaimVerifier: Send + Sync {
    fn verify(&self, claim: &Claim) -> Result<ClaimEvidence>;
}

fn invalid_claim() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_CLAIM, "Invalid query claim")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::read_token::TokenSealer;
    use rtdb_crypto::symmetric::{Aes256Gcm, GCM_NONCE_BYTES};

    #[test]
    fn query_claim_uses_the_shared_token_envelope_and_refuses_the_retired_format() {
        let database = [1; 16];
        let key = [2; 32];
        let basis = Basis::new(database, 256);
        let evidence = ClaimEvidence {
            basis,
            footprint: ClaimFootprint::default(),
            binding: ClaimBinding::Unbound,
        };
        let payload = serde_json::to_vec(&evidence).unwrap();
        let sealer = TokenSealer::new(database);
        let sealed = sealer.seal::<Claim>(1, &key, &payload).unwrap().into_bytes();
        let read = sealer.open::<Claim>(1, &key, &sealed).unwrap();
        assert_eq!(serde_json::from_slice::<ClaimEvidence>(&read).unwrap(), evidence);
        assert!(TokenSealer::new([3; 16]).open::<Claim>(1, &key, &sealed).is_err());
        assert!(sealer.open::<Claim>(1, &[4; 32], &sealed).is_err());

        let bound = ClaimEvidence {
            basis,
            footprint: ClaimFootprint::default(),
            binding: ClaimBinding::Grant([7; 32]),
        };
        let bound_sealed = sealer.seal::<Claim>(1, &key, &serde_json::to_vec(&bound).unwrap()).unwrap().into_bytes();
        let bound_read = sealer.open::<Claim>(1, &key, &bound_sealed).unwrap();
        assert_eq!(serde_json::from_slice::<ClaimEvidence>(&bound_read).unwrap(), bound);

        // Retired branch/layer ClaimScope payload is refused by ClaimEvidence decode.
        let retired_scope = serde_json::json!({
            "scope": { "branch": "main", "basis": basis, "layer": "Merged" },
            "footprint": null,
        });
        assert!(serde_json::from_slice::<ClaimEvidence>(&serde_json::to_vec(&retired_scope).unwrap()).is_err());

        let nonce = [0; GCM_NONCE_BYTES];
        let mut old_payload = basis.to_bytes().to_vec();
        old_payload.extend_from_slice(b"\0main");
        Aes256Gcm::new(&key).seal_in_place_append_tag(nonce, b"rtdb.v1/branch-claim/1", &mut old_payload).unwrap();
        let mut retired = nonce.to_vec();
        retired.extend_from_slice(&old_payload);
        assert!(sealer.open::<Claim>(1, &key, &retired).is_err());
    }
}
