use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound::{Included, Unbounded},
};

use rtdb_types::store::read::{Projection, StoreRead};
use rtdb_fold_persisted::store::{StoreView, closure_fence::EPOCH, closure_fence::EPOCH_SEED};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{ClosureRoute, Guard, KeyRange, StoreAppend, StoreWrite, address_close::segment};

const ATTEMPT: &[u8] = b"\x00\x04hostphysical-restore/attempt";
const MARKER: &[u8] = b"owned.readmission";
const MASK: &[u8] = b"owned.readmission-epoch-mask";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadmissionEpochSeeds {
    pub database_id: [u8; 16],
    pub request_sha256: [u8; 32],
    pub archive_manifest_sha256: [u8; 32],
    pub parts: Vec<ReadmissionEpochPart>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadmissionEpochPart {
    pub partition: [u8; 16],
    pub manifest_sha256: [u8; 32],
    pub source_cut: [u8; 16],
    pub epochs: Vec<ReadmissionEpochSeed>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadmissionEpochSeed {
    pub relation: [u8; 16],
    pub family_token: [u8; 32],
    pub original_store: [u8; 16],
    pub next_epoch: u64,
}

fn invalid() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.store/readmission-epoch-seeds",
        "Epoch seeds require the exact unclaimed restore and its guarded archive masks",
    )
}

fn point(key: &[u8]) -> KeyRange {
    KeyRange {
        start: key.to_vec(),
        end: Some([key, &[0]].concat()),
    }
}

fn prefix(start: Vec<u8>) -> KeyRange {
    let end = ::store::order::prefix_successor(&start);
    KeyRange { start, end }
}

fn writer_range() -> KeyRange {
    // Bijection's public Root fact events for bj_local_installation/restore.
    let digest = Sha256::digest(b"bijection.owned.relation\0bj_local_installation");
    let mut relation: [u8; 16] = digest[..16].try_into().expect("SHA-256 has 32 bytes");
    relation[0] &= !0x80;
    let root = ClosureRoute {
        partition: *b"bijection.public",
        world: [0; 16],
        relation,
    };
    let mut key = root.place_prefix(16);
    segment(&mut key, &relation);
    segment(&mut key, b"\x01restore");
    key.push(2);
    prefix(key)
}

impl ReadmissionEpochPart {
    fn root(&self) -> ClosureRoute {
        ClosureRoute {
            partition: self.partition,
            world: [0; 16],
            relation: [0; 16],
        }
    }

    fn marker(&self) -> StoreWrite {
        let value = [
            self.manifest_sha256.as_slice(),
            &self.partition,
            &self.source_cut,
            &[0; 16],
        ]
        .concat();
        StoreWrite {
            key: self.root().namespace(MARKER),
            value: Some(value),
            key_stamp: None,
            value_stamp: Some(64),
        }
    }
}

impl ReadmissionEpochSeeds {
    pub fn check(&self) -> Result<()> {
        if self.database_id == [0; 16]
            || self.request_sha256 == [0; 32]
            || self.archive_manifest_sha256 == [0; 32]
            || self.parts.is_empty()
            || self
                .parts
                .windows(2)
                .any(|p| p[0].partition >= p[1].partition)
            || self.parts.iter().any(|part| {
                part.epochs.is_empty()
                    || part
                        .epochs
                        .windows(2)
                        .any(|e| e[0].family_token >= e[1].family_token)
                    || part.epochs.iter().any(|seed| {
                        seed.next_epoch == 0
                            || seed.relation[0] & 0x80 != 0
                            || seed.original_store == [0; 16]
                            || seed.original_store == self.database_id
                    })
            })
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(super) fn check_append(&self, append: &StoreAppend, read_guards: &[Guard]) -> Result<()> {
        self.check()?;
        if !append.bounds.is_empty() || !append.derives.is_empty() || append.alternative.is_some() {
            return Err(invalid());
        }
        let guards: BTreeSet<_> = read_guards
            .iter()
            .filter_map(|guard| match guard {
                Guard::Unwritten { range, .. } => {
                    Some((range.start.as_slice(), range.end.as_deref()))
                }
                _ => None,
            })
            .collect();
        let guarded =
            |range: &KeyRange| guards.contains(&(range.start.as_slice(), range.end.as_deref()));
        let writes: BTreeMap<_, _> = append
            .writes
            .iter()
            .map(|write| (write.key.as_slice(), write))
            .collect();
        let writer = writer_range();
        if writes.len() != append.writes.len()
            || !guarded(&writer)
            || !guarded(&point(ATTEMPT))
            || writes.contains_key(ATTEMPT)
            || writes
                .range::<[u8], _>((Included(writer.start.as_slice()), Unbounded))
                .next()
                .is_some_and(|(key, _)| writer.contains(key))
        {
            return Err(invalid());
        }
        for part in &self.parts {
            let marker = part.marker();
            let masks = prefix(part.root().namespace(MASK));
            if writes.get(marker.key.as_slice()) != Some(&&marker)
                || !guarded(&point(&marker.key))
                || !guarded(&masks)
                || writes
                    .range::<[u8], _>((Included(masks.start.as_slice()), Unbounded))
                    .next()
                    .is_some_and(|(key, _)| masks.contains(key))
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    pub(super) fn stage(
        &self,
        prior: &StoreView<'_>,
        ordinary: &[(Vec<u8>, Option<Vec<u8>>)],
    ) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
        let attempt = [
            self.database_id.as_slice(),
            &self.request_sha256,
            &self.archive_manifest_sha256,
        ]
        .concat();
        let writer = writer_range();
        let keys: BTreeSet<_> = ordinary.iter().map(|(key, _)| key.as_slice()).collect();
        let overlaps = |range: &KeyRange| {
            keys.range::<[u8], _>((Included(range.start.as_slice()), Unbounded))
                .next()
                .is_some_and(|key| range.contains(key))
        };
        if prior.cut().basis.database_id() != self.database_id
            || prior.store_value(ATTEMPT)? != Some(attempt.as_slice())
            || first_key(prior, writer.clone(), false)?.is_some()
            || keys.len() != ordinary.len()
            || keys.contains(ATTEMPT)
            || overlaps(&writer)
        {
            return Err(invalid());
        }
        let mut writes = Vec::new();
        for part in &self.parts {
            let root = part.root();
            if prior.store_value(&root.namespace(MARKER))?.is_some()
                || overlaps(&prefix(root.namespace(MASK)))
            {
                return Err(invalid());
            }
            for seed in &part.epochs {
                let family = root.address_key(MASK, &seed.family_token, &[]);
                let head = [
                    family.as_slice(),
                    &(seed.next_epoch - 1).to_be_bytes(),
                    &seed.original_store,
                ]
                .concat();
                let active = root.address_key(EPOCH, &seed.family_token, &[]);
                let receipt = root.address_key(EPOCH_SEED, &seed.family_token, &[]);
                if first_key(prior, prefix(family), true)?.as_deref() != Some(head.as_slice())
                    || prior.store_value(&active)?.is_some()
                    || prior.store_value(&receipt)?.is_some()
                {
                    return Err(invalid());
                }
                let next = seed.next_epoch.to_be_bytes();
                writes.push((active, Some(next.to_vec())));
                writes.push((receipt, Some([seed.relation.as_slice(), &next].concat())));
            }
        }
        Ok(writes)
    }
}

fn first_key(prior: &StoreView<'_>, range: KeyRange, reverse: bool) -> Result<Option<Vec<u8>>> {
    let page = prior.store_page(&StoreRead {
        range,
        after: None,
        limit: 1,
        projection: Projection::Keys,
        filter: None,
        reverse,
    })?;
    Ok(page.entries.into_iter().next().map(|entry| entry.key))
}
