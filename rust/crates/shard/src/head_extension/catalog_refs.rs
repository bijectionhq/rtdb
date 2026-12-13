//! The placed catalog's critical reference section.

use std::collections::{BTreeMap, BTreeSet};

use bincode::Options;
use bytes::Bytes;
use rtdb_fold_persisted::catalog::{CatalogExtension, CatalogMasks, CatalogRefs, CatalogScope, ShardRoot, root_name};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::{
    cell::{CellMask, CellRange}, coord::{Lsn, SpaceId, Version}, error::{Anomaly, Result},
    hash::Digest, object::{ObjectName, ObjectRef, ObjectSpace},
};
use serde::{Deserialize, Serialize};

const PLACED_REFS: u8 = 1;

pub(super) struct PlacedCatalog;

#[derive(Serialize, Deserialize)]
struct Opening {
    space: Digest,
    version_line: Digest,
    through: u64,
    frontier: u64,
    places: Option<Vec<CatalogRange>>,
    roots: Vec<Listed>,
    pending: Vec<(u64, Vec<(u64, Option<u64>)>)>,
    composed: Vec<(u64, u64)>,
    masks: Vec<TableMasks>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum CatalogRange {
    Home,
    Prefixes { start: [u8; 4], end: Option<[u8; 4]> },
    Cells { start: [u8; 8], end: Option<[u8; 8]> },
}

#[derive(Serialize, Deserialize)]
struct Listed {
    shard: u32,
    places: Vec<CatalogRange>,
    root: Reference,
    frontier: u64,
    through: u64,
}

#[derive(Serialize, Deserialize)]
struct TableMasks {
    oid: u32,
    count: u64,
    pages: Vec<(Vec<u8>, Reference)>,
}

#[derive(Serialize, Deserialize)]
struct Reference {
    space: Digest,
    seq: u64,
    digest: Digest,
}

impl From<ObjectRef> for Reference {
    fn from(reference: ObjectRef) -> Self {
        Self { space: reference.name.space.bytes(), seq: reference.name.seq, digest: reference.digest }
    }
}

impl From<Reference> for ObjectRef {
    fn from(reference: Reference) -> Self {
        Self {
            name: ObjectName { space: ObjectSpace::from_bytes(reference.space), seq: reference.seq },
            digest: reference.digest,
        }
    }
}

fn corrupt(detail: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::CORRUPT_PAGE, detail)
}

fn wire_ranges(places: &[PlaceRange]) -> Vec<CatalogRange> {
    places.iter().map(|place| match *place {
        PlaceRange::Home => CatalogRange::Home,
        PlaceRange::Prefixes { start, end } => CatalogRange::Prefixes { start, end },
        PlaceRange::Cells { start, end } => CatalogRange::Cells { start, end },
    }).collect()
}

fn ranges(wire: Vec<CatalogRange>) -> Result<Vec<PlaceRange>> {
    if wire.is_empty() { return Err(corrupt("A catalog partition owns no range")); }
    let mut previous_end = 0;
    let mut saw_home = false;
    wire.into_iter().map(|range| {
        let place = match range {
            CatalogRange::Home => PlaceRange::Home,
            CatalogRange::Prefixes { start, end } => PlaceRange::Prefixes { start, end },
            CatalogRange::Cells { start, end } => PlaceRange::Cells { start, end },
        };
        match place.cell_bounds() {
            Some((start, end)) => {
                if u128::from(start) < previous_end || end <= u128::from(start) {
                    return Err(corrupt("Catalog ownership ranges are out of order or overlap"));
                }
                previous_end = end;
            }
            None if !saw_home => saw_home = true,
            None => return Err(corrupt("A catalog partition repeats Home")),
        }
        Ok(place)
    }).collect()
}

fn ordered<K: Ord, T>(entries: &[T], key: impl Fn(&T) -> K) -> bool {
    entries.windows(2).all(|pair| key(&pair[0]) < key(&pair[1]))
}

impl Opening {
    fn from_refs(scope: CatalogScope, refs: &CatalogRefs) -> Self {
        Self {
            space: scope.space.0,
            version_line: scope.version_line.0,
            through: scope.through.0,
            frontier: scope.frontier.0,
            places: refs.places.as_deref().map(wire_ranges),
            roots: refs.roots.iter().map(|listed| Listed {
                shard: listed.shard.0, places: wire_ranges(&listed.places), root: listed.root.into(),
                frontier: listed.frontier.0, through: listed.through.0,
            }).collect(),
            pending: refs.pending.iter().map(|(at, mask)| (at.0, mask.runs().iter().map(|run| (run.start, run.end)).collect())).collect(),
            composed: refs.composed.iter().map(|(place, at)| (place.0, at.0)).collect(),
            masks: refs.masks.iter().map(|(&oid, masks)| TableMasks {
                oid, count: masks.count,
                pages: masks.pages.iter().map(|(prefix, &reference)| (prefix.clone(), reference.into())).collect(),
            }).collect(),
        }
    }

    fn into_refs(self, scope: CatalogScope) -> Result<CatalogRefs> {
        if self.space != scope.space.0 || self.version_line != scope.version_line.0
            || self.through != scope.through.0 || self.frontier != scope.frontier.0
        {
            return Err(corrupt("The placed catalog section names a different publication"));
        }
        if !ordered(&self.roots, |root| root.shard) || !ordered(&self.pending, |merge| merge.0)
            || !ordered(&self.composed, |merge| merge.0) || !ordered(&self.masks, |table| table.oid)
        {
            return Err(corrupt("Placed catalog entries repeat or are out of order"));
        }
        let places = self.places.map(ranges).transpose()?;
        let mut names = BTreeSet::new();
        let roots = self.roots.into_iter().map(|listed| {
            let root = ObjectRef::from(listed.root);
            let through = Lsn(listed.through);
            // An inherited listing may still name the predecessor's physical catalog.
            if listed.shard == 0 || listed.through >= 1u64 << 62
                || root.name != root_name(SpaceId(root.name.space.bytes()), through)
                || root.name.space == ObjectSpace::from(scope.space) || !names.insert(root.name)
            {
                return Err(corrupt("A placed catalog lists an invalid owner root"));
            }
            let places = ranges(listed.places)?;
            if places.iter().any(|place| *place == PlaceRange::Home) {
                return Err(corrupt("An independent owner catalog claims Home"));
            }
            Ok(ShardRoot { shard: ShardId(listed.shard), root, through, places, frontier: Version(listed.frontier) })
        }).collect::<Result<_>>()?;
        let composed: BTreeMap<_, _> = self.composed.into_iter().map(|(place, at)| (Version(place), Version(at))).collect();
        let pending = self.pending.into_iter().map(|(place, moved)| {
            let place = Version(place);
            if moved.is_empty() || composed.contains_key(&place) {
                return Err(corrupt("A placed catalog records an invalid pending merge"));
            }
            let runs = moved.into_iter().map(|(start, end)| CellRange::new(start, end)).collect::<Result<_>>()?;
            Ok((place, CellMask::from_runs(runs)?))
        }).collect::<Result<_>>()?;
        let masks = self.masks.into_iter().map(|table| {
            if table.count == 0 || table.pages.is_empty()
                || !table.pages.windows(2).all(|pair| pair[0].0 < pair[1].0)
                || table.pages.iter().any(|(_, page)| page.seq >> 62 != 2)
            {
                return Err(corrupt("A placed catalog records invalid mask pages"));
            }
            Ok((table.oid, CatalogMasks {
                count: table.count,
                pages: table.pages.into_iter().map(|(prefix, page)| (prefix, page.into())).collect(),
            }))
        }).collect::<Result<_>>()?;
        Ok(CatalogRefs { places, roots, pending, composed, masks })
    }
}

impl CatalogExtension for PlacedCatalog {
    fn publication_partition(&self, catalog: &rtdb_fold_persisted::catalog::BoundedCatalog) -> Vec<u8> {
        catalog.places().map(rtdb_format::log_record::shard::places_part).unwrap_or_default()
    }

    fn allows_local_pruning(&self, catalog: &rtdb_fold_persisted::catalog::BoundedCatalog) -> bool {
        catalog.shard_roots().is_empty() && catalog.places().is_none()
    }

    fn encode(&self, scope: CatalogScope, refs: &CatalogRefs) -> Result<Bytes> {
        let wire = Opening::from_refs(scope, refs);
        let mut bytes = vec![PLACED_REFS];
        bincode::DefaultOptions::new().with_fixint_encoding().serialize_into(&mut bytes, &wire)
            .map_err(|error| Anomaly::from_code(rtdb_fold_persisted::errors::PAGE_ENCODE, error.to_string()))?;
        wire.into_refs(scope)?;
        Ok(Bytes::from(bytes))
    }

    fn open(&self, scope: CatalogScope, payload: &[u8]) -> Result<CatalogRefs> {
        let Some((&PLACED_REFS, body)) = payload.split_first() else {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED,
                "The catalog requires an unsupported placed reference section"));
        };
        let wire: Opening = bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
            .with_limit(body.len() as u64).deserialize(body)
            .map_err(|error| Anomaly::from_code(rtdb_fold_persisted::errors::CORRUPT_PAGE, error.to_string()))?;
        wire.into_refs(scope)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placed_reference_section_binds_each_coordinate_and_refuses_unknown_tags() -> Result<()> {
        let scope = CatalogScope {
            space: SpaceId([1; 32]), version_line: SpaceId([2; 32]), through: Lsn(3), frontier: Version(30),
        };
        let owner_space = SpaceId([3; 32]);
        let through = Lsn(2);
        let reference = ObjectRef { name: root_name(owner_space, through), digest: [4; 32] };
        let mut refs = CatalogRefs {
            roots: vec![ShardRoot {
                shard: ShardId(1), places: vec![PlaceRange::Prefixes { start: [1, 0, 0, 0], end: None }],
                root: reference, frontier: Version(20), through,
            }],
            ..CatalogRefs::default()
        };
        let payload = PlacedCatalog.encode(scope, &refs)?;
        assert_eq!(PlacedCatalog.open(scope, &payload)?, refs);
        for wrong in [
            CatalogScope { space: owner_space, ..scope },
            CatalogScope { version_line: owner_space, ..scope },
            CatalogScope { through: Lsn(4), ..scope },
            CatalogScope { frontier: Version(31), ..scope },
        ] {
            assert_eq!(PlacedCatalog.open(wrong, &payload).unwrap_err().code, rtdb_fold_persisted::errors::CORRUPT_PAGE);
        }
        let mut unknown = payload.to_vec();
        unknown[0] = 2;
        assert_eq!(PlacedCatalog.open(scope, &unknown).unwrap_err().code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
        refs.roots.push(refs.roots[0].clone());
        assert_eq!(PlacedCatalog.encode(scope, &refs).unwrap_err().code, rtdb_fold_persisted::errors::CORRUPT_PAGE);
        Ok(())
    }
}
