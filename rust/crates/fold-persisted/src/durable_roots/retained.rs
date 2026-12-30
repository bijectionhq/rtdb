//! Catalog identities covered by the K11 retained-root walk.

use rtdb_history::basis::{BasisSelector, History, OpenedBasis};
use rtdb_unit_store::{lineage, birth_records};
use rtdb_reclaim_ledger::collection::{CollectionRecords, PublishedRoot};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::coord::{Cut, Lsn, Version};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

use super::root_evidence::{LossPath, floor_above, is_kept};
use super::root_identity::{ends_at, newest_at, pins, stands_as};
use rtdb_fold_contract::durable_roots::ForkCut;
use super::{ColdImage, ColdRoot, ForkRoot, RootCut, RootNamed, RootRef, birth_object, object_at};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retained_step;
mod selection;
use retained_step::{self as step, Inherited, Losses};
use selection::Selection;

/// Evidence that this exact catalog can be selected for a fork or a restore.
/// A root object's presence alone is insufficient.
#[derive(Clone, Debug)]
pub struct RegisteredRetainedRoot {
    database: Uuid,
    through: Lsn,
    digest: [u8; 32],
    selection: Selection,
}

impl RegisteredRetainedRoot {
    fn published(database: Uuid, entry: PublishedRoot<'_>) -> Self {
        let ((through, digest), selection) = Selection::registered(entry);
        Self { database, through: Lsn(through), digest, selection }
    }

    fn narrow(mut self, evidence: Selection) -> Result<Self> {
        self.selection = self.selection.meet(evidence).ok_or_else(unregistered)?;
        Ok(self)
    }

    /// The image that the log of a parked database goes on from is independent evidence. A pending
    /// upload alone never supplies this capability.
    pub async fn parked(store: &UnitStore, database: Uuid, image: &ColdImage) -> Result<Self> {
        let (through, digest) = image.parked_publication(database)?;
        let cut = image.basis.own().ok_or_else(unregistered)?;
        if cut.digest != image.digest() { return Err(unregistered()); }
        Self::require(store, database, Lsn(through), digest).await?.at_cut(cut)
    }

    pub async fn require(store: &UnitStore, database: Uuid, through: Lsn, digest: [u8; 32]) -> Result<Self> {
        let target = (through.0, digest);
        let register = CollectionRecords::new(store).read_root_register(database).await?;
        if register.is_some_and(|register| register.protected().any(|root| *root == target)) {
            return Ok(Self { database, through, digest, selection: Selection::Catalog });
        }
        Self::on_edge(store, database, through, digest).await
    }

    /// [`Self::require`] for a caller with no log evidence that the root was published: a declared loss, whose database has
    /// no writer left to say so. A pending root is refused, since an erase may have overtaken it before its
    /// `RootPublish`, and its files may hold what the erase hides.
    pub async fn require_published(store: &UnitStore, database: Uuid, through: Lsn, digest: [u8; 32]) -> Result<Self> {
        let target = (through.0, digest);
        let register = CollectionRecords::new(store).read_root_register(database).await?;
        if let Some(entry) = register.as_ref().and_then(|register| register.publication(target)) {
            return Ok(Self::published(database, entry));
        }
        Self::on_edge(store, database, through, digest).await
    }

    /// Whether the register of `database` names the root as published now. Whoever reads the marker of a settled erase and then
    /// asks this knows of a later root that its review did not miss it. One that an edge alone keeps does not count: it was
    /// published at some time, and nobody says when.
    pub async fn is_published_now(store: &UnitStore, database: Uuid, through: Lsn, digest: [u8; 32]) -> Result<bool> {
        let register = CollectionRecords::new(store).read_root_register(database).await?;
        Ok(register.as_ref().and_then(|register| register.publication((through.0, digest))).is_some())
    }

    /// The root of `database` on which an earlier attempt had the birth of `child` admitted and did not finish it. The register of
    /// the child refuses any other root, so a retry takes this one and not the newest. The edge to `child` keeps every root that
    /// an attempt read, for as long as an attempt may bear it.
    pub async fn of_unfinished_birth(store: &UnitStore, database: Uuid, child: Uuid) -> Result<Option<Self>> {
        let Some(root) = lineage::lineage(store, child).await?.unfinished_birth_on(database) else { return Ok(None) };
        Self::require_published(store, database, Lsn(root.at), root.digest).await.map(Some)
    }

    async fn on_edge(store: &UnitStore, database: Uuid, through: Lsn, digest: [u8; 32]) -> Result<Self> {
        let target = (through.0, digest);
        if lineage::lineage(store, database).await?.edges.values().any(|edge| edge.roots.contains(&target)) {
            return Ok(Self { database, through, digest, selection: Selection::Catalog });
        }
        Err(unregistered())
    }

    /// The catalog must still be published. An edge that now keeps it
    /// alive cannot erase the digest observed before the register changed.
    pub async fn recheck_published(self, store: &UnitStore) -> Result<Self> {
        let fresh = Self::require_published(store, self.database, self.through, self.digest).await?;
        self.narrow(fresh.selection)
    }

    /// Reopen only the admitted edge that selected this child's root. A
    /// different child or a transferred attempt cannot lend its publication.
    pub async fn require_fork_pin(
        store: &UnitStore, database: Uuid, child: Uuid, owner: lineage::EdgeOwner, through: Lsn, digest: [u8; 32],
    ) -> Result<Self> {
        let manifest = lineage::lineage(store, database).await?;
        let edge = manifest.edges.get(&lineage::edge_key(child));
        if !pins(edge.map(|edge| (edge.owner == owner, edge.roots.contains(&(through.0, digest))))) { return Err(unregistered()); }
        Ok(Self { database, through, digest, selection: Selection::Catalog })
    }

    /// An installed root can narrow or invalidate the source while the
    /// provisional pin is being taken. Carry the intersection to the reader.
    pub async fn pin_fork(&self, store: &UnitStore, child: Uuid, now: i64) -> Result<(lineage::EdgeOwner, Self)> {
        let target = (self.through.0, self.digest);
        let mut registered = self.clone();
        loop {
            let pin = lineage::begin_fork_root_pin(store, self.database, child, now, target).await?;
            registered = match registered.recheck_published(store).await {
                Ok(registered) => registered,
                Err(error) => {
                    pin.cancel(store).await?;
                    return Err(error);
                }
            };
            if let Some(owner) = pin.admit(store).await? { return Ok((owner, registered)); }
        }
    }

    /// The selected fork cut must cover the floor of its root and the parent's floor at registration.
    pub async fn check_fork_floor(&self, store: &UnitStore, cut: Version, parent_floor: Version) -> Result<()> {
        let (_, root) = self.image(store).await?;
        check_fork_floor(cut, Version(root.root_publish.writer_history_floor), parent_floor)
    }

    /// Picks a published candidate from the inventory. Pending uploads still protect files for K11,
    /// but only a checked head or log publication can establish that a pending root was installed.
    pub async fn newest_published(store: &UnitStore, database: Uuid) -> Result<Option<Self>> {
        let register = CollectionRecords::new(store).read_root_register(database).await?;
        let Some(register) = &register else { return Ok(None) };
        let positions: Vec<u64> = register.published_objects().map(|entry| entry.root().0).collect();
        Ok(newest_at(&positions).and_then(|at| register.published_objects().nth(at)).map(|entry| Self::published(database, entry)))
    }

    pub fn database(&self) -> Uuid { self.database }

    /// The catalog publication's physical position and digest.
    pub fn identity(&self) -> (Lsn, [u8; 32]) { (self.through, self.digest) }

    /// Resolve a fork by the root bytes it inherited even if a later publisher certified the same catalog.
    pub fn at_cut(&self, cut: &RootCut) -> Result<Self> {
        if !ends_at(self.database.as_u128(), self.through.0, cut.database.as_u128(), cut.through.0) {
            return Err(unregistered());
        }
        self.clone().narrow(Selection::Object(cut.digest))
    }

    pub async fn image(&self, store: &UnitStore) -> Result<(ColdImage, RootRef)> {
        let named = match &self.selection {
            Selection::Catalog => RootNamed::Catalog(self.digest),
            Selection::Object(digest) => RootNamed::Object(*digest),
        };
        let image = object_at(store, self.database, self.through, named).await?;
        let root = self.bind(&image)?;
        Ok((image, root))
    }

    pub fn bind(&self, image: &ColdImage) -> Result<RootRef> {
        image.require_owner(self.database)?;
        if let Selection::Object(expected) = self.selection {
            let cut = image.basis.own().ok_or_else(unregistered)?;
            if cut.digest != expected {
                return Err(unregistered());
            }
        }
        if let ColdRoot::Root(root) = image.decode()?
            && stands_as((root.root_publish.through.0, root.root_publish.root), root.through.0, (self.through.0, self.digest))
        {
            self.at_cut(image.basis.own().ok_or_else(unregistered)?)?;
            return Ok(root);
        }
        Err(Anomaly::from_code(crate::errors::ROOT_MISMATCH, "The root image disagrees with its registered catalog"))
    }

    /// Opens the logical frontier of the registered image that a birth names.
    pub(super) async fn open_basis(&self, store: &UnitStore, cut: &RootCut) -> Result<OpenedBasis<ColdImage>> {
        let (image, root) = self.at_cut(cut)?.image(store).await?;
        let publish = root.root_publish;
        let head = Cut::new(self.database.into_bytes(), publish.frontier.0);
        let history = History::new(head, Version(publish.writer_history_floor), None);
        let recorded_time = step::recorded_time(publish.t_through.0, Timestamp::MIN.0).map(Timestamp);
        history.open_basis(BasisSelector::Head, &[], |_| Ok((recorded_time, image)))
    }
}

/// The current fork-birth catalog of a database that has yet to publish its own replacement.
#[derive(Debug)]
pub struct RegisteredForkBirth {
    database: Uuid,
    fork: ForkRoot,
    image: ColdImage,
}

impl RegisteredForkBirth {
    pub async fn current(store: &UnitStore, database: Uuid) -> Result<Option<Self>> {
        if RegisteredRetainedRoot::newest_published(store, database).await?.is_some() {
            return Ok(None);
        }
        let Some(image) = birth_object(store, database).await? else { return Ok(None); };
        let root = image.decode()?;
        let borrowed = super::borrowed_catalog(database, &root);
        let ColdRoot::Fork(fork) = root else { return Ok(None); };
        if !birth_records::has_birth(store, database).await? {
            return Err(unregistered());
        }
        let held = match borrowed {
            Some((owner, ..)) => lineage::birth_root_reference(store, owner, database).await?,
            None => None,
        };
        if !is_kept(borrowed.map(|(_, at, digest)| (at, digest)), held) { return Err(unregistered()); }
        Ok(Some(Self { database, fork, image }))
    }

    pub async fn require(store: &UnitStore, database: Uuid, expected: &ForkRoot) -> Result<Self> {
        Self::current(store, database).await?.filter(|birth| &birth.fork == expected).ok_or_else(unregistered)
    }

    pub async fn require_image(store: &UnitStore, database: Uuid, expected: &ColdImage) -> Result<Self> {
        Self::current(store, database).await?
            .filter(|birth| birth.image.object() == expected.object())
            .ok_or_else(unregistered)
    }

    pub fn database(&self) -> Uuid { self.database }

    pub fn fork(&self) -> &ForkRoot { &self.fork }

    pub fn image(&self) -> &ColdImage { &self.image }

    /// Reconcile the opened cut with the manifests that admitted this birth, and give the path they name.
    pub(crate) async fn path_at(&self, store: &UnitStore, version: Version) -> Result<lineage::BirthPath> {
        let fork = &self.fork;
        let path = lineage::birth_path(store, self.database, fork.parent, version.0).await?;
        let stated = path.terminal == fork.manifest_birth(version);
        let losses = match fork.cut {
            ForkCut::DeclaredLoss { lost, .. } => Losses::Declared { admitted: self.loss_path(&path, stated).admits(lost.as_u128()) },
            ForkCut::Head | ForkCut::Exact { .. } => Losses::Undeclared,
        };
        if !step::path_admitted(losses, path.losses.len(), stated) { return Err(unregistered()); }
        Ok(path)
    }

    /// What the path of a declared loss is judged by.
    fn loss_path(&self, path: &lineage::BirthPath, stated: bool) -> LossPath {
        let fork = &self.fork;
        LossPath {
            first: path.losses.first().map(Uuid::as_u128),
            last: path.losses.last().map(Uuid::as_u128),
            parent: fork.parent.as_u128(),
            ends_in_loss: path.terminal == rtdb_lineage::Birth::DeclaredLoss,
            ends_as_stated: stated,
            exact: fork.cut.exact().is_some(),
            filtered: None,
            catalog_owner: fork.catalog_owner().as_u128(),
        }
    }

    /// The exact parent catalog held by this child's registered, unprojected birth.
    pub(crate) fn inherited_parent_root(&self) -> Result<Option<RegisteredRetainedRoot>> {
        let projected = self.fork.shared.is_some();
        let basis = self.image.basis.parent();
        match step::inherited(projected, self.fork.parent.as_u128(), self.database.as_u128(), basis.is_some()) {
            Inherited::Nothing => return Ok(None),
            Inherited::Refused => return Err(unregistered()),
            Inherited::Parent => {}
        }
        let parent = basis.ok_or_else(unregistered)?;
        Ok(Some(RegisteredRetainedRoot {
            database: self.fork.parent,
            through: Lsn(self.fork.at),
            digest: self.fork.root,
            selection: Selection::Catalog,
        }.at_cut(parent)?))
    }
}

fn check_fork_floor(cut: Version, root_floor: Version, parent_floor: Version) -> Result<()> {
    match floor_above(cut.0, root_floor.0, parent_floor.0) {
        None => Ok(()),
        Some(floor) => Err(Anomaly::from_code(rtdb_fold_contract::errors::CUT_RETIRED, "The fork cut is below its birth floor")
            .with_context("position", cut.0.into()).with_context("floor", floor.into())),
    }
}

pub(super) fn unregistered() -> Anomaly {
    Anomaly::from_code(crate::errors::BASIS_RETIRED, "The root is absent from the retained-root inventory")
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejecting_a_conflicting_pin_preserves_the_installed_seal() {
        let seal = [7; 32];
        let mut other = seal;
        other[31] ^= 1;
        let held = Selection::Object(seal);
        assert!(held.meet(Selection::Object(other)).is_none());
        assert!(matches!(held.meet(Selection::Catalog), Some(Selection::Object(d)) if d == seal));
        assert!(matches!(held.meet(Selection::Object(seal)), Some(Selection::Object(d)) if d == seal));
    }

    #[test]
    fn fork_floor_covers_the_root_and_the_parent_at_birth() {
        for (root, parent) in [(25, 30), (30, 25)] {
            assert_eq!(check_fork_floor(Version(29), Version(root), Version(parent)).unwrap_err().code, rtdb_fold_contract::errors::CUT_RETIRED);
            assert!(check_fork_floor(Version(30), Version(root), Version(parent)).is_ok());
        }
    }

    #[test]
    fn retained_home_root_requires_the_same_physical_position_as_its_publication() {
        let registered = RegisteredRetainedRoot { database: Uuid::from_u128(1), through: Lsn(7), digest: [3; 32], selection: Selection::Catalog };
        let root_publish = rtdb_catalog::publish::RootPublish {
            frontier: Version(47), through: Lsn(7), root: [3; 32],
            chain: [0; 32], fold: [5; 32], t_through: Timestamp(113),
            reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let root = RootRef { history: Default::default(), root_publish, through: Lsn(7), last_masking: Lsn(0), depth: 0, owed: Vec::new() };
        use crate::durable_roots::tests::births::certified_image;
        let exact = certified_image(registered.database, root.clone());
        let adjacent = certified_image(registered.database, RootRef { through: Lsn(8), ..root });
        assert_eq!(registered.bind(&exact).unwrap().root_publish.frontier, Version(47));
        assert_eq!(registered.bind(&adjacent).unwrap_err().code, crate::errors::ROOT_MISMATCH);
    }

    #[test]
    fn a_fork_cannot_rebind_its_pinned_root_to_the_child_or_to_another_image() {
        use crate::durable_roots::tests::births::certified_image;

        let parent = Uuid::from_u128(1);
        let child = Uuid::from_u128(2);
        let root_publish = rtdb_catalog::publish::RootPublish {
            frontier: Version(47), through: Lsn(7), root: [3; 32],
            chain: [0; 32], fold: [5; 32], t_through: Timestamp(113),
            reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let image = certified_image(parent, RootRef {
            history: Default::default(),
            root_publish, through: Lsn(7), last_masking: Lsn(0), depth: 0, owed: Vec::new(),
        });
        let cut = *image.basis.own().unwrap();
        let registered = RegisteredRetainedRoot { database: parent, through: Lsn(7), digest: [3; 32], selection: Selection::Catalog };
        let pinned = registered.at_cut(&cut).unwrap();
        assert!(pinned.bind(&image).is_ok());
        let other = RegisteredRetainedRoot { database: child, ..registered };
        assert_eq!(other.at_cut(&cut).unwrap_err().code, crate::errors::BASIS_RETIRED);
        let diverged = RootCut { digest: [9; 32], ..cut };
        assert_eq!(pinned.at_cut(&diverged).unwrap_err().code, crate::errors::BASIS_RETIRED);
        let changed = ColdImage { basis: crate::durable_roots::RootBasis::Own(diverged), ..image };
        assert_eq!(pinned.bind(&changed).unwrap_err().code, crate::errors::BASIS_RETIRED);
    }

    #[tokio::test]
    async fn a_pending_root_is_retained_but_no_loss_inherits_it() {
        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(1);
        let (published, pending) = ((4, [3; 32]), (7, [4; 32]));
        CollectionRecords::new(&store).write_root_register(db, 1, [published], Some(pending)).await.unwrap();
        let held = RegisteredRetainedRoot::require(&store, db, Lsn(7), pending.1).await.unwrap();
        assert_eq!(held.pin_fork(&store, Uuid::from_u128(2), 10).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
        assert!(lineage::edges(&store, db).await.unwrap().is_empty());
        assert_eq!(RegisteredRetainedRoot::require_published(&store, db, Lsn(7), pending.1).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
        assert!(RegisteredRetainedRoot::require_published(&store, db, Lsn(4), published.1).await.is_ok());
    }

    #[tokio::test]
    async fn retained_root_after_purge_refuses_a_candidate_removed_before_its_pin() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child, keeper] = [1, 2, 3].map(Uuid::from_u128);
        let point = (7, [4; 32]);
        let records = CollectionRecords::new(&store);
        records.write_root_register(parent, 1, [point], None).await.unwrap();
        let root = RegisteredRetainedRoot::require(&store, parent, Lsn(point.0), point.1).await.unwrap();
        records.write_root_register(parent, 1, [(8, [5; 32])], None).await.unwrap();

        assert_eq!(root.pin_fork(&store, child, 10).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
        assert!(lineage::edges(&store, parent).await.unwrap().is_empty());

        records.write_root_register(parent, 1, [point], None).await.unwrap();
        root.pin_fork(&store, keeper, 11).await.unwrap();
        records.write_root_register(parent, 1, [(8, [5; 32])], None).await.unwrap();
        root.pin_fork(&store, child, 12).await.unwrap();
        let edges = lineage::edges(&store, parent).await.unwrap();
        assert_eq!(edges[&lineage::edge_key(child)].roots, vec![point]);
    }
}
