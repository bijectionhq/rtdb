//! Head ports for base-crate tests.

use std::{any::Any, collections::BTreeSet};

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_history::{Entry, Section, admission::SchemaAdmitted};
use rtdb_typed::erase::binding::{BindingPoint, BoundUnit};
use rtdb_value::{cell::Cell, coord::Version, error::Result, id::Place, schema::Schema, unit_digest::UnitAnchorKey};

use super::{AnchorChange, DbHead, HeadArm, PlaceOwner, PlacedArm, HeadDecisions, PlacedRange, Registration, UnitAnchor, UnitScopes};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TestRouting {
    transfers: Vec<(PlacedRange, PlaceOwner, u64)>,
    pub scopes: UnitScopes,
    pub finished_merge: Option<Version>,
    scanning: bool,
}

impl TestRouting {
    pub fn transfer(&self, places: &[PlaceRange], shard: ShardId, epoch: u64, at: u64) -> Self {
        let mut next = self.clone();
        let owner = PlaceOwner { shard, epoch: (shard != ShardId::HOME).then_some(epoch) };
        next.transfers.extend(places.iter().map(|range| (PlacedRange::from(range), owner, at)));
        next
    }

    pub fn scanning() -> Self {
        Self { scanning: true, scopes: UnitScopes::from_snapshot(Registration::Scanning, Default::default(), Default::default(), Default::default()),
            ..Self::default() }
    }

    pub fn of(head: &DbHead) -> &Self {
        static EMPTY: std::sync::LazyLock<TestRouting> = std::sync::LazyLock::new(TestRouting::default);
        head.placed_arm().downcast_ref().unwrap_or(&EMPTY)
    }

    pub fn install(self, head: &DbHead) -> DbHead { head.with_placed_arm(PlacedArm::new(self)) }

    fn owner_at(&self, cell: Cell, at: u64) -> PlaceOwner {
        self.transfers.iter().rev().find(|(range, _, version)| *version <= at && range.holds(cell))
            .map_or(PlaceOwner { shard: ShardId::HOME, epoch: None }, |(_, owner, _)| *owner)
    }
}

pub fn transfer(
    head: &DbHead, places: &[PlaceRange], shard: ShardId, epoch: u64, at: u64,
) -> Result<DbHead> {
    Ok(TestRouting::of(head).transfer(places, shard, epoch, at).install(head))
}

pub fn admit_for_routing(head: &DbHead) -> Result<DbHead> {
    let mut inventory = crate::catalog::roots::base_inventory();
    inventory.add_lazy::<TestRoutingAdmission>()?;
    head.admit_schemas(SchemaAdmitted::from_single(TestRoutingAdmission::NAME, TestRoutingAdmission::ID), &inventory)
}

impl HeadDecisions for TestRouting {
    fn owner_shard(&self, cell: Cell) -> ShardId { self.owner_at(cell, u64::MAX).shard }

    fn owner_shard_at(&self, cell: Cell, at: u64) -> Result<ShardId> { Ok(self.owner_at(cell, at).shard) }

    fn owner_shards(&self, place: Place) -> BTreeSet<ShardId> {
        let Place::At(prefix) = place else { return BTreeSet::from([ShardId::HOME]) };
        let start = u64::from(u32::from_be_bytes(prefix)) << 32;
        let end = u128::from(start) + (1 << 32);
        let mut boundaries = BTreeSet::from([start]);
        for (range, _, _) in &self.transfers {
            if let Some((lo, hi)) = range.bounds() {
                boundaries.extend([u128::from(lo), hi].into_iter()
                    .filter(|&cell| u128::from(start) < cell && cell < end).map(|cell| cell as u64));
            }
        }
        boundaries.into_iter().map(|cell| self.owner_shard(Cell::At(cell))).collect()
    }

    fn anchor_owner_at(&self, anchor: UnitAnchorKey, at: u64) -> Result<PlaceOwner> { Ok(self.owner_at(anchor.cell(), at)) }

    fn range_holders(&self) -> BTreeSet<ShardId> {
        self.transfers.iter().map(|(_, owner, _)| owner.shard).chain([ShardId::HOME]).collect()
    }

    fn has_placed_owners(&self) -> bool { self.range_holders().len() > 1 }

    fn uses_aligned_effects(&self) -> bool { !self.registers_units() }

    fn is_split(&self, place: Place) -> bool { self.owner_shards(place).len() > 1 }

    fn registers_units(&self) -> bool { self.scanning || !self.transfers.is_empty() }

    fn scopes_erasure(&self) -> bool { !self.transfers.is_empty() }

    fn first_place(&self) -> Option<Version> { self.transfers.first().map(|(_, _, version)| Version(*version)) }

    fn sole_owner_at(&self, place: Place, at: u64) -> Result<ShardId> {
        let mut through = self.clone();
        through.transfers.retain(|(_, _, version)| *version <= at);
        let owners = through.owner_shards(place);
        if owners.len() == 1 { return Ok(*owners.first().unwrap()); }
        Err(rtdb_value::error::Anomaly::from_code(crate::errors::PLACE_SPLIT, "The fixture place has several owners"))
    }

    fn anchor(&self, unit: &UnitAnchorKey) -> Option<&UnitAnchor> { self.scopes.anchor(unit) }

    fn unit_marked(&self, digest: &[u8; 32], place: Place) -> bool { self.scopes.is_marked(digest, place) }

    fn block_holder(&self, shard: ShardId) -> ShardId {
        if self.range_holders().contains(&shard) { shard } else { ShardId::HOME }
    }
}

impl HeadArm for TestRouting {
    fn schema(&self) -> (&'static str, rtdb_value::schema::SchemaId) { (TestRoutingAdmission::NAME, TestRoutingAdmission::ID) }

    fn codec(&self) -> &'static dyn crate::HeadExtension { &TestRoutingCodec }

    fn checkpoint_sections(&self, _floor: u64) -> Result<Vec<Section>> { Ok(Vec::new()) }

    fn same_encoding(&self, other: &dyn HeadArm) -> bool {
        (other as &dyn Any).downcast_ref::<Self>() == Some(self)
    }

    fn fold_anchor(&self, unit: &UnitAnchorKey, change: &AnchorChange) -> Result<PlacedArm> {
        Ok(PlacedArm::new(Self { scopes: self.scopes.fold_anchor(unit, change)?, ..self.clone() }))
    }

    fn fold_marker(&self, unit: &[u8; 32], place: Place) -> PlacedArm {
        PlacedArm::new(Self { scopes: self.scopes.fold_marker(unit, place), ..self.clone() })
    }

    fn fold_binding_premise(&self, _point: BindingPoint, _unit: BoundUnit, _carrier: Place) -> Result<PlacedArm> {
        panic!("this fixture supplies only anchor and marker effects")
    }

    fn discard_binding_premises(&self, _digests: &mut dyn Iterator<Item = [u8; 32]>) -> PlacedArm {
        PlacedArm::new(self.clone())
    }
}

pub struct TestRoutingCodec;

impl crate::HeadExtension for TestRoutingCodec {
    fn catalog_extension(&self) -> Option<&'static dyn crate::catalog::CatalogExtension> { Some(&TestCatalogCodec) }

    fn decisions<'a>(&self, arm: &'a PlacedArm) -> &'a dyn HeadDecisions {
        arm.downcast_ref::<TestRouting>().map_or(&crate::BaseHead as &dyn HeadDecisions, |routing| routing)
    }

    fn routing_generation(&self, arm: &PlacedArm) -> Option<u64> {
        arm.downcast_ref::<TestRouting>()?.transfers.last().map(|(_, _, version)| *version)
    }

    fn register_schemas(&self, inventory: &mut rtdb_history::admission::SchemaInventory) -> Result<()> {
        inventory.add_lazy::<TestRoutingAdmission>()
    }

    fn open(&self, snapshots: &Entry, inventory: &rtdb_history::admission::SchemaInventory, frontier: Version) -> Result<DbHead> {
        DbHead::open_checkpoint_with(snapshots, inventory, frontier, |_| false, |_, _| Ok(PlacedArm::default()))
    }

    fn checkpoint_anchors(&self, head: &DbHead) -> Result<crate::catalog::AnchorTable> {
        crate::catalog::AnchorTable::new(TestRouting::of(head).scopes.anchors().clone())
    }

    fn open_anchors(&self, head: DbHead, anchors: &crate::catalog::AnchorTable) -> Result<DbHead> {
        let scopes = UnitScopes::default().with_anchors(anchors.rows().clone());
        Ok(TestRouting { scopes, ..Default::default() }.install(&head))
    }

    fn inherit_birth_anchors(&self, parent: &DbHead, child: DbHead) -> Result<DbHead> {
        self.open_anchors(child, &self.checkpoint_anchors(parent)?.for_birth())
    }

    fn merge_finished(&self, head: &DbHead, place: Version) -> bool {
        TestRouting::of(head).finished_merge == Some(place)
    }
}

struct TestCatalogCodec;

type TestReference = ([u8; 32], u64, [u8; 32]);
type TestRange = Option<(u64, Option<u64>)>;
type TestListing = (u32, Vec<TestRange>, TestReference, u64, u64);
type TestMasks = std::collections::BTreeMap<u32, (u64, std::collections::BTreeMap<Vec<u8>, TestReference>)>;

#[derive(serde::Serialize, serde::Deserialize)]
struct TestCatalog {
    scope: ([u8; 32], [u8; 32], u64, u64),
    places: Option<Vec<TestRange>>,
    roots: Vec<TestListing>,
    pending: std::collections::BTreeMap<Version, rtdb_value::cell::CellMask>,
    composed: std::collections::BTreeMap<Version, Version>,
    masks: TestMasks,
}

fn test_scope(scope: crate::catalog::CatalogScope) -> ([u8; 32], [u8; 32], u64, u64) {
    (scope.space.0, scope.version_line.0, scope.through.0, scope.frontier.0)
}

fn test_ref(root: rtdb_value::object::ObjectRef) -> TestReference {
    (root.name.space.bytes(), root.name.seq, root.digest)
}

fn from_test_ref((space, seq, digest): TestReference) -> rtdb_value::object::ObjectRef {
    use rtdb_value::object::{ObjectName, ObjectRef, ObjectSpace};
    ObjectRef { name: ObjectName { space: ObjectSpace::from_bytes(space), seq }, digest }
}

fn test_ranges(places: &[PlaceRange]) -> Vec<TestRange> {
    places.iter().map(|place| place.cell_bounds().map(|(start, end)| (start, u64::try_from(end).ok()))).collect()
}

fn from_test_ranges(places: Vec<TestRange>) -> Vec<PlaceRange> {
    places.into_iter().map(|place| match place {
        Some((start, end)) => PlaceRange::of_cells(start, end.map_or(1 << 64, u128::from)),
        None => PlaceRange::Home,
    }).collect()
}

impl crate::catalog::CatalogExtension for TestCatalogCodec {
    fn publication_partition(&self, catalog: &crate::catalog::BoundedCatalog) -> Vec<u8> {
        catalog.places().map(rtdb_format::log_record::shard::places_part).unwrap_or_default()
    }

    fn allows_local_pruning(&self, catalog: &crate::catalog::BoundedCatalog) -> bool {
        catalog.shard_roots().is_empty() && catalog.places().is_none()
    }

    fn encode(&self, scope: crate::catalog::CatalogScope, refs: &crate::catalog::CatalogRefs) -> Result<bytes::Bytes> {
        let wire = TestCatalog {
            scope: test_scope(scope),
            places: refs.places.as_deref().map(test_ranges),
            roots: refs.roots.iter().map(|root| (root.shard.0, test_ranges(&root.places), test_ref(root.root), root.frontier.0, root.through.0)).collect(),
            pending: refs.pending.clone(),
            composed: refs.composed.clone(),
            masks: refs.masks.iter().map(|(&oid, masks)| (oid, (masks.count,
                masks.pages.iter().map(|(prefix, &reference)| (prefix.clone(), test_ref(reference))).collect(),
            ))).collect(),
        };
        Ok(bytes::Bytes::from(bincode::serialize(&wire).unwrap()))
    }

    fn open(&self, scope: crate::catalog::CatalogScope, bytes: &[u8]) -> Result<crate::catalog::CatalogRefs> {
        use crate::catalog::{CatalogMasks, CatalogRefs, ShardRoot};
        use rtdb_value::coord::Lsn;
        let wire: TestCatalog = bincode::deserialize(bytes).map_err(|error| {
            rtdb_value::error::Anomaly::from_code(crate::errors::CORRUPT_PAGE, error.to_string())
        })?;
        if wire.scope != test_scope(scope) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::CORRUPT_PAGE, "The fixture names another root"));
        }
        Ok(CatalogRefs {
            places: wire.places.map(from_test_ranges),
            roots: wire.roots.into_iter().map(|(shard, places, root, frontier, through)| ShardRoot {
                shard: ShardId(shard), places: from_test_ranges(places), root: from_test_ref(root),
                frontier: Version(frontier), through: Lsn(through),
            }).collect(),
            pending: wire.pending,
            composed: wire.composed,
            masks: wire.masks.into_iter().map(|(oid, (count, masks))| (oid, CatalogMasks {
                count, pages: masks.into_iter().map(|(prefix, page)| (prefix, from_test_ref(page))).collect(),
            })).collect(),
        })
    }
}

struct TestRoutingAdmission;

impl rtdb_value::schema::Schema for TestRoutingAdmission {
    const NAME: &'static str = crate::catalog::RETIRED_RESTORE_CAUSE;
    const ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId([0x83; 32]);

    fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() {
            Ok(Self)
        } else {
            Err(rtdb_value::schema::behind_schema(Self::NAME, Self::ID))
        }
    }
}
