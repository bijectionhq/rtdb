//! The root registry: each writer registers its retained roots under `roots/<db_id>` before it publishes a new one, with
//! the roots its fork children pin, under its writer epoch. Collection walks what the registries name, and deregisters
//! a disposed database's roots.

use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_index::catalog::root_name;
use rtdb_log::db_log::Epoch;
use rtdb_storage::sealing::Register;
use rtdb_storage::ObjectStore;
use rtdb_types::{Anomaly, Result, kernel::{ObjectRef, Pos}};
use uuid::Uuid;

use super::versioned::{Versioned, framed, unframed};

/// The root registry's format; a node refuses a registry of another (L8).
const REGISTRY_FORMAT: u8 = 1;

/// A registered root: the position it covers and its top digest.
pub(crate) type RegisteredRoot = (u64, [u8; 32]);

/// A root of this database id that the fork child `child` starts from, registered by the parent's writer while its fold
/// pins it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegisteredPin {
    pub(crate) child: Uuid,
    pub(crate) root: RegisteredRoot,
}

/// One database id's registry: the writer epoch that wrote it, its registered roots and the roots its fork children pin.
/// `pending` names the registered root, if any, whose `RootPublish` was not yet appended when it was registered; every
/// other root in `live` is published.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Registry {
    pub(crate) epoch: u64,
    pub(crate) live: Vec<RegisteredRoot>,
    pub(crate) pins: Vec<RegisteredPin>,
    pub(crate) pending: Vec<(u64, [u8; 32])>,
}

pub(crate) fn registry(db_id: Uuid) -> Versioned {
    Versioned::new(Register::Roots, db_id.simple().to_string())
}

/// Replaces `db_id`'s registered roots, unless a writer under a later writer epoch registered first: `roots` are published, and
/// `pending` is about to be.
pub(crate) async fn register_roots(
    store: &dyn ObjectStore, db_id: Uuid, epoch: Epoch, roots: impl IntoIterator<Item = RegisteredRoot>,
    pending: Option<RegisteredRoot>, pins: Vec<RegisteredPin>,
) -> Result<()> {
    let mut roots: Vec<RegisteredRoot> = roots.into_iter().collect();
    let mut unpublished = Vec::new();
    if let Some(pending) = pending
        && !roots.contains(&pending)
    {
        unpublished.push((pending.0, pending.1));
        roots.push(pending);
    }
    let registry = registry(db_id);
    loop {
        let observed = registry.read(store).await?;
        let current = observed.bytes.as_ref().map(|bytes| decode_registry(bytes)).transpose()?.unwrap_or_default();
        if observed.bytes.is_some() && current.epoch > epoch.0 {
            return Ok(());
        }
        let next = Registry { epoch: epoch.0, live: roots.clone(), pins: pins.clone(), pending: unpublished.clone() };
        if registry.swap(store, &observed, encode_registry(&next)?).await? {
            return Ok(());
        }
    }
}

impl Registry {
    /// The roots collection walks: every registered and pinned one.
    pub(crate) fn walked(&self) -> impl Iterator<Item = &RegisteredRoot> {
        self.live.iter().chain(self.pins.iter().map(|pin| &pin.root))
    }

    /// The registered roots whose `RootPublish` was appended before they were registered.
    pub(crate) fn root_published(&self) -> impl Iterator<Item = (u64, [u8; 32])> + '_ {
        self.live.iter().copied().filter(|root| !self.pending.contains(root))
    }
}

/// The writer epoch `db_id`'s registry was last written under, zero for one with no registry.
pub(crate) async fn registered_epoch(store: &dyn ObjectStore, db_id: Uuid) -> Result<u64> {
    Ok(read_registry(store, db_id).await?.map_or(0, |registry| registry.epoch))
}

/// Every root `db_id`'s registry names, registered or pinned, and every root its open fork edges pin for a child not
/// yet born; read only.
pub(crate) async fn named_roots(store: &dyn ObjectStore, db_id: Uuid) -> Result<Vec<ObjectRef>> {
    let mut named: BTreeSet<(u64, [u8; 32])> = super::lineage::lineage(store, db_id).await?.edges.values()
        .flat_map(|edge| edge.pinned().copied()).collect();
    if let Some(registry) = read_registry(store, db_id).await? {
        named.extend(registry.walked().copied());
    }
    Ok(named.into_iter().map(|(through, digest)| root_ref(db_id, through, digest)).collect())
}

/// `db_id`'s registry, if it has one.
pub(crate) async fn read_registry(store: &dyn ObjectStore, db_id: Uuid) -> Result<Option<Registry>> {
    registry(db_id).read(store).await?.bytes.map(|bytes| decode_registry(&bytes)).transpose()
}


/// Whether `db_id`'s root through `through` with top digest `digest` is registered.
pub(crate) async fn registered_root(store: &dyn ObjectStore, db_id: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
    let Some(bytes) = registry(db_id).read(store).await?.bytes else { return Ok(false) };
    Ok(decode_registry(&bytes)?.live.contains(&(through, digest)))
}

/// Deregisters every root of the disposed `db_id` but the pins in `kept`.
pub(crate) async fn deregister_roots(store: &dyn ObjectStore, db_id: Uuid, kept: &[RegisteredPin]) -> Result<()> {
    let registry = registry(db_id);
    loop {
        let observed = registry.read(store).await?;
        let Some(bytes) = observed.bytes.as_ref() else { return Ok(()) };
        let current = decode_registry(bytes)?;
        let next = Registry { epoch: current.epoch, live: Vec::new(), pins: kept.to_vec(), pending: Vec::new() };
        if next.pins.is_empty() {
            return registry.remove(store).await;
        }
        if registry.swap(store, &observed, encode_registry(&next)?).await? {
            return Ok(());
        }
    }
}

/// Whether `db_id` has registered at least one root of its own.
pub(crate) async fn has_registered_root(store: &dyn ObjectStore, db_id: Uuid) -> Result<bool> {
    let Some(bytes) = registry(db_id).read(store).await?.bytes else { return Ok(false) };
    Ok(!decode_registry(&bytes)?.live.is_empty())
}

/// Removes `db_id`'s registry outright, as though it had never registered a root.
#[cfg(test)]
pub(crate) async fn forget_roots(store: &dyn ObjectStore, db_id: Uuid) -> Result<()> {
    registry(db_id).remove(store).await
}

fn malformed() -> Anomaly { Anomaly::fault("rtdb/root-registry", "A root registry is malformed") }

fn encode_registry(registry: &Registry) -> Result<Bytes> {
    let mut bytes = registry.epoch.to_be_bytes().to_vec();
    let live = u32::try_from(registry.live.len()).map_err(|_| Anomaly::fault("rtdb/root-registry", "Too many registered roots"))?;
    bytes.extend_from_slice(&live.to_be_bytes());
    for root in &registry.live {
        encode_root(&mut bytes, root)?;
    }
    let pins = u32::try_from(registry.pins.len()).map_err(|_| Anomaly::fault("rtdb/root-registry", "Too many pinned roots"))?;
    bytes.extend_from_slice(&pins.to_be_bytes());
    for pin in &registry.pins {
        bytes.extend_from_slice(pin.child.as_bytes());
        encode_root(&mut bytes, &pin.root)?;
    }
    let pending = u32::try_from(registry.pending.len()).map_err(|_| Anomaly::fault("rtdb/root-registry", "Too many pending roots"))?;
    bytes.extend_from_slice(&pending.to_be_bytes());
    for (through, digest) in &registry.pending {
        bytes.extend_from_slice(&through.to_be_bytes());
        bytes.extend_from_slice(digest);
    }
    Ok(framed(REGISTRY_FORMAT, &bytes))
}

fn encode_root(bytes: &mut Vec<u8>, (through, digest): &RegisteredRoot) -> Result<()> {
    bytes.extend_from_slice(&through.to_be_bytes());
    bytes.extend_from_slice(digest);
    Ok(())
}

fn decode_registry(bytes: &[u8]) -> Result<Registry> {
    let bytes = unframed(bytes, REGISTRY_FORMAT, "rtdb/root-registry-format", "A root registry")?;
    let (epoch, rest) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
    let (live, mut rest) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
    let mut registry = Registry { epoch: u64::from_be_bytes(*epoch), ..Registry::default() };
    for _ in 0..u32::from_be_bytes(*live) {
        let (root, tail) = decode_root(rest)?;
        registry.live.push(root);
        rest = tail;
    }
    let (pins, tail) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
    rest = tail;
    for _ in 0..u32::from_be_bytes(*pins) {
        let (child, tail) = rest.split_first_chunk::<16>().ok_or_else(malformed)?;
        let (root, tail) = decode_root(tail)?;
        registry.pins.push(RegisteredPin { child: Uuid::from_bytes(*child), root });
        rest = tail;
    }
    let (pending, tail) = rest.split_first_chunk::<4>().ok_or_else(malformed)?;
    rest = tail;
    for _ in 0..u32::from_be_bytes(*pending) {
        let (through, tail) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (digest, tail) = tail.split_first_chunk::<32>().ok_or_else(malformed)?;
        registry.pending.push((u64::from_be_bytes(*through), *digest));
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(malformed());
    }
    Ok(registry)
}

fn decode_root(bytes: &[u8]) -> Result<(RegisteredRoot, &[u8])> {
    let (through, tail) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
    let (digest, tail) = tail.split_first_chunk::<32>().ok_or_else(malformed)?;
    Ok(((u64::from_be_bytes(*through), *digest), tail))
}

pub(crate) fn root_ref(db_id: Uuid, through: u64, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(crate::head::database_id(db_id), Pos(through)), digest }
}

#[cfg(test)]
mod tests {
    use rtdb_types::AnomalyCategory;

    use super::*;

    #[test]
    fn a_root_registry_of_an_unknown_format_is_refused() {
        let registry = Registry {
            epoch: 3,
            live: vec![(9, [1; 32])],
            pins: vec![RegisteredPin { child: Uuid::from_u128(2), root: (4, [2; 32]) }],
            pending: vec![(9, [1; 32])],
        };
        let bytes = encode_registry(&registry).unwrap();
        assert_eq!(decode_registry(&bytes).unwrap(), registry);

        let mut other = bytes.to_vec();
        other[0] = REGISTRY_FORMAT + 1;
        let refused = decode_registry(&other).unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unsupported, "rtdb/root-registry-format"));
    }
}
