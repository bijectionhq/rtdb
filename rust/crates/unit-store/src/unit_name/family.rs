//! Physical object family selection.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn head(raw: Seq<u8>) -> Seq<u8> {
        match raw.index_of_first(47u8) {
            Some(i) => raw.take(i),
            None => raw,
        }
    }

    pub(super) open spec fn tail(raw: Seq<u8>) -> Seq<u8> {
        match raw.index_of_first(47u8) {
            Some(i) => raw.skip(i + 1),
            None => Seq::empty(),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == head(raw@), out.1@ == tail(raw@),
))]
fn component(raw: &[u8]) -> (&[u8], &[u8]) {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= raw.len(), forall|j: int| 0 <= j < i ==> #[trigger] raw@[j] != 47u8,
        decreases raw.len() - i,
    ))]
    while i < raw.len() {
        if raw[i] == b'/' {
            #[cfg(verus_keep_ghost)]
            proof! {
                raw@.index_of_first_ensures(47u8);
                assert(raw@.contains(47u8));
                assert(raw@.index_of_first(47u8) == Some(i as int));
            }
            return (&raw[..i], &raw[i + 1..]);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        raw@.index_of_first_ensures(47u8);
        assert(raw@.index_of_first(47u8) == None);
    }
    (raw, &[])
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (part@ == label.spec_bytes()),
))]
fn named(part: &[u8], label: &str) -> bool {
    let same = part == label.as_bytes();
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(part@ =~= label.spec_bytes()); } }
    same
}

/// A storage domain refuses every unrecognized family before reaching the provider.
/// Plaintext families identify the reason the object holds no application data.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum KeyFamily {
    /// `~objects/`: data files, derived artefacts and directory pages, create-only.
    Object,
    /// `catalog/`: catalog pages and roots, create-only.
    CatalogPage,
    /// `data/<domain>/erase-ledger/`: a database's erase ledger, the subjects of each erase it admitted, create-only.
    EraseLedger,
    /// `data/<domain>/erase-progress/`: an erase job's closed, value-digest-named progress records, create-only.
    EraseProgress,
    /// `data/<domain>/patches/`: an erase's patch objects, each holding the descriptors successors replace files by,
    /// create-only.
    ErasurePatch,
    /// `data/<domain>/adapter-seals/`: sealed segment packs and restore retry receipts, create-only.
    AdapterEvidence,
    /// `~rtdb-v1/<db>/`: token keys wrapped by the key service.
    WrappedTokenKey,
    /// `db/<db>/roots/`: root objects, positions and the reference of a catalog top page.
    RootOfPositions,
    /// `held-answers/<db>/<cut>/<digest>`: digests and read ranges for answer replay: a read witness, held in ephemeral
    /// custody ([`Custody::Ephemeral`]).
    HeldAnswer,
    /// Lineage, family and evidence manifests containing identifiers and positions.
    ManifestOfIds,
    /// `collection/`: unified plaintext collection family (root register, retirements, final retirement, claims, tombstones).
    CollectionOfNames,
}

/// A family's custody determines whether a write waits for a durability barrier.
/// Durable records are Settlement facts. Losing one would move a decided verdict
/// back to pending, forbidden by `Logkeeper.Settlement.lines_mono`.
/// The filesystem waits for a file barrier and a directory sync. Other providers wait for PUT.
/// An ephemeral record holds a lease witness. Losing one ends the lease and its
/// redeemer refuses it (`Logkeeper.Lease.ended_not_usable`). Erasure and the floor
/// advance still retire the witness.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Custody {
    Durable,
    Ephemeral,
}

/// The disjoint provider space a [`KeyFamily`] is stored in.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum FamilySpace {
    Unit,
    Immutable,
    Register,
    Lease,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl KeyFamily {
        /// Every recognized family has a nonempty relative name.
        pub(super) open spec fn family(raw: Seq<u8>) -> Option<Self> {
            let root = head(raw);
            let name = tail(raw);
            let third = tail(name);
            let group = head(third);
            let item = tail(third);
            if name.len() == 0 { None }
            else if root == "catalog".spec_bytes() { Some(Self::CatalogPage) }
            else if root == "collection".spec_bytes() { Some(Self::CollectionOfNames) }
            else if root == "~objects".spec_bytes() { Some(Self::Object) }
            else if root == "~rtdb-v1".spec_bytes() { Some(Self::WrappedTokenKey) }
            else if root == "held-answers".spec_bytes() { Some(Self::HeldAnswer) }
            else if root == "lineage".spec_bytes() || root == "family".spec_bytes() { Some(Self::ManifestOfIds) }
            else if item.len() == 0 { None }
            else if root == "db".spec_bytes() && group == "roots".spec_bytes() { Some(Self::RootOfPositions) }
            else if root != "data".spec_bytes() { None }
            else if group == "erase-ledger".spec_bytes() { Some(Self::EraseLedger) }
            else if group == "erase-progress".spec_bytes() { Some(Self::EraseProgress) }
            else if group == "patches".spec_bytes() { Some(Self::ErasurePatch) }
            else if group != "adapter-seals".spec_bytes() { None }
            else if tail(item) == "manifest".spec_bytes() { Some(Self::ManifestOfIds) }
            else { Some(Self::AdapterEvidence) }
        }

        pub open spec fn storage(self) -> FamilySpace {
            match self {
                Self::Object | Self::CatalogPage | Self::EraseLedger | Self::EraseProgress |
                    Self::ErasurePatch | Self::AdapterEvidence => FamilySpace::Unit,
                Self::WrappedTokenKey | Self::RootOfPositions => FamilySpace::Immutable,
                Self::ManifestOfIds | Self::CollectionOfNames => FamilySpace::Register,
                Self::HeldAnswer => FamilySpace::Lease,
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeyFamily {
    /// Select on complete path components. The caller supplies a canonical ObjectKey.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == Self::family(raw@),
    ))]
    pub(super) fn classify(raw: &[u8]) -> Option<Self> {
        let (root, name) = component(raw);
        if name.is_empty() { return None; }
        if named(root, "catalog") { return Some(Self::CatalogPage); }
        if named(root, "collection") { return Some(Self::CollectionOfNames); }
        if named(root, "~objects") { return Some(Self::Object); }
        if named(root, "~rtdb-v1") { return Some(Self::WrappedTokenKey); }
        if named(root, "held-answers") { return Some(Self::HeldAnswer); }
        if named(root, "lineage") || named(root, "family") { return Some(Self::ManifestOfIds); }

        let (_, third) = component(name);
        let (group, item) = component(third);
        if item.is_empty() { return None; }
        if named(root, "db") && named(group, "roots") { return Some(Self::RootOfPositions); }
        if !named(root, "data") { return None; }
        if named(group, "erase-ledger") { return Some(Self::EraseLedger); }
        if named(group, "erase-progress") { return Some(Self::EraseProgress); }
        if named(group, "patches") { return Some(Self::ErasurePatch); }
        if !named(group, "adapter-seals") { return None; }
        let (_, suffix) = component(item);
        if named(suffix, "manifest") { Some(Self::ManifestOfIds) } else { Some(Self::AdapterEvidence) }
    }

    /// Local creates and recovery transfers race retirement on this gate.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.storage() is Unit || self is RootOfPositions),
    ))]
    pub fn requires_close(self) -> bool {
        self.sealed() || self.ships_to_recovery()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self is Object || self is CatalogPage || self is EraseLedger ||
            self is ErasurePatch || self is RootOfPositions),
    ))]
    pub(crate) fn ships_to_recovery(self) -> bool {
        matches!(self, Self::Object | Self::CatalogPage | Self::EraseLedger | Self::ErasurePatch | Self::RootOfPositions)
    }

    /// Only sealed units may be cached on disk or read from a zone peer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.storage() is Unit),
    ))]
    pub fn sealed(self) -> bool { matches!(self.space(), FamilySpace::Unit) }

    /// The provider space determines the storage operations available to this family.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.storage(),
    ))]
    pub fn space(self) -> FamilySpace {
        match self {
            Self::Object | Self::CatalogPage | Self::EraseLedger | Self::EraseProgress |
                Self::ErasurePatch | Self::AdapterEvidence => FamilySpace::Unit,
            Self::WrappedTokenKey | Self::RootOfPositions => FamilySpace::Immutable,
            Self::ManifestOfIds | Self::CollectionOfNames => FamilySpace::Register,
            Self::HeldAnswer => FamilySpace::Lease,
        }
    }

    /// Whether a write carries a barrier.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures (out is Ephemeral) == (self is HeldAnswer),
    ))]
    pub fn custody(self) -> Custody { self.space().custody() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FamilySpace {
    /// Only the lease space is ephemeral.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures (out is Ephemeral) == (self is Lease),
    ))]
    pub fn custody(self) -> Custody {
        match self {
            Self::Unit | Self::Immutable | Self::Register => Custody::Durable,
            Self::Lease => Custody::Ephemeral,
        }
    }
}
