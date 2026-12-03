//! Root objects and the root a `Cold` head names (SPEC r4 §3.1, §6.1, §9 Q16 and Q17).
//!
//! Every root a writer cuts is also an object `db/<db>/roots/<through>`, with `through` zero-padded to a fixed width so
//! that the newest root of an awake database is the last name one listing returns.
//! A root carries the position its image is exact at and the last masking position at or below it, from which the next
//! segment's genesis takes its `masking_base`, and the database's fork depth, which no other record keeps once a fork
//! child has a root of its own.
//! A fork child's `ForkRoot` is its root object at position zero, written before its head exists: a failover's genesis
//! walk names a root by digest alone, so the bytes of every root a head ever held have to be found by listing.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rtdb_format::journal::Record;
use rtdb_lineage::Digest;
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_stream_journal::{Lsn, log::Next};
use rtdb_types::{Anomaly, Result, Timestamp, kernel::Announce};
use uuid::Uuid;

/// The format of a root object and of a `Cold` head's root bytes (L8). Format 1 carried no fork depth and no fork cut.
const FORMAT: u8 = 2;

const EMPTY: u8 = 0;
const ROOT: u8 = 1;
const FORK: u8 = 2;

/// A root: the catalog its `announce` names, exact at `through`, with `last_masking` the newest masking position at or
/// below `through`, of a database `depth` forks deep.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootRef {
    pub announce: Announce,
    pub through: Lsn,
    pub last_masking: Lsn,
    pub depth: u32,
}

/// The parent's held cut a fork child opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkCut {
    Head,
    AsOf(Timestamp),
    /// A loss successor stays parked until `lost/<parent>` names this child.
    DeclaredLoss,
}

/// A fork child's root: `parent`'s announcement at `at` with top-page digest `root`.
/// `depth` is the child's, its parent's plus one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkRoot {
    pub parent: Uuid,
    pub at: u64,
    pub root: Digest,
    pub cut: ForkCut,
    pub depth: u32,
}

impl ForkRoot {
    pub fn cap(&self) -> Option<Timestamp> {
        match self.cut {
            ForkCut::AsOf(cap) => Some(cap),
            ForkCut::Head | ForkCut::DeclaredLoss => None,
        }
    }
}

/// What a `Cold` head's root bytes decode to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColdRoot {
    /// A database created empty.
    Empty,
    Root(RootRef),
    Fork(ForkRoot),
}

/// The value of a `Cold` head, and what `seal(Cold { root, through, last_masking })` installs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdImage {
    pub root: Bytes,
    pub through: Lsn,
    pub last_masking: Lsn,
}

impl ColdImage {
    pub fn of(root: &ColdRoot) -> Result<Self> {
        Ok(Self { root: root.encode()?, through: root.through(), last_masking: root.last_masking() })
    }

    /// The root a `Cold` head names. The register keeps the larger of a seal's `last_masking` and what recovery found,
    /// so the head's may pass the root's but never fall below it.
    pub fn decode(&self) -> Result<ColdRoot> {
        let root = ColdRoot::decode(&self.root)?;
        if root.through() != self.through {
            return Err(malformed("the head's through is not its root's"));
        }
        if self.last_masking < root.last_masking() {
            return Err(malformed("the head's last masking is below its root's"));
        }
        Ok(root)
    }

    pub fn next(&self) -> Next {
        Next::Cold { root: self.root.clone(), through: self.through, last_masking: self.last_masking }
    }

    /// How many forks deep the database this root belongs to is.
    pub fn depth(&self) -> Result<u32> {
        Ok(self.decode()?.depth())
    }
}

impl ColdRoot {
    /// The position the database's own log continues after: a fork child's log starts empty.
    pub fn through(&self) -> Lsn {
        match self {
            Self::Empty | Self::Fork(_) => Lsn(0),
            Self::Root(root) => root.through,
        }
    }

    /// The history's last masking position at `through`: a fork child's log starts empty.
    pub fn last_masking(&self) -> Lsn {
        match self {
            Self::Empty | Self::Fork(_) => Lsn(0),
            Self::Root(root) => root.last_masking,
        }
    }

    pub fn depth(&self) -> u32 {
        match self {
            Self::Empty => 0,
            Self::Root(root) => root.depth,
            Self::Fork(fork) => fork.depth,
        }
    }

    pub fn encode(&self) -> Result<Bytes> {
        let mut bytes = BytesMut::new();
        bytes.put_u8(FORMAT);
        match self {
            Self::Empty => bytes.put_u8(EMPTY),
            Self::Root(root) => {
                bytes.put_u8(ROOT);
                bytes.put_slice(&root.encode()?);
            }
            Self::Fork(fork) => {
                bytes.put_u8(FORK);
                bytes.put_slice(fork.parent.as_bytes());
                bytes.put_u64(fork.at);
                bytes.put_slice(&fork.root);
                bytes.put_u32(fork.depth);
                match fork.cut {
                    ForkCut::Head => bytes.put_u8(0),
                    ForkCut::AsOf(cap) => {
                        bytes.put_u8(1);
                        bytes.put_i64(cap.0);
                    }
                    ForkCut::DeclaredLoss => bytes.put_u8(2),
                }
            }
        }
        Ok(bytes.freeze())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut bytes = bytes;
        require_format(&mut bytes)?;
        let tag = take_u8(&mut bytes)?;
        match tag {
            EMPTY if bytes.is_empty() => Ok(Self::Empty),
            ROOT => RootRef::decode_body(bytes).map(Self::Root),
            FORK => {
                if bytes.remaining() < 16 + 8 + 32 + 4 + 1 {
                    return Err(malformed("a fork root is truncated"));
                }
                let mut parent = [0; 16];
                bytes.copy_to_slice(&mut parent);
                let at = bytes.get_u64();
                let mut root = [0; 32];
                bytes.copy_to_slice(&mut root);
                let depth = bytes.get_u32();
                let cut = match (take_u8(&mut bytes)?, bytes.remaining()) {
                    (0, 0) => ForkCut::Head,
                    (1, 8) => ForkCut::AsOf(Timestamp(bytes.get_i64())),
                    (2, 0) => ForkCut::DeclaredLoss,
                    _ => return Err(malformed("a fork root's cut is malformed")),
                };
                Ok(Self::Fork(ForkRoot { parent: Uuid::from_bytes(parent), at, root, cut, depth }))
            }
            _ => Err(malformed("unknown root kind")),
        }
    }
}

impl RootRef {
    fn encode(&self) -> Result<Vec<u8>> {
        let announce = Record::Announce(self.announce.clone()).encode()?;
        let mut bytes = Vec::with_capacity(20 + announce.len());
        bytes.extend_from_slice(&self.through.0.to_be_bytes());
        bytes.extend_from_slice(&self.last_masking.0.to_be_bytes());
        bytes.extend_from_slice(&self.depth.to_be_bytes());
        bytes.extend_from_slice(&announce);
        Ok(bytes)
    }

    fn decode_body(mut bytes: &[u8]) -> Result<Self> {
        if bytes.remaining() < 20 {
            return Err(malformed("a root is truncated"));
        }
        let through = Lsn(bytes.get_u64());
        let last_masking = Lsn(bytes.get_u64());
        let depth = bytes.get_u32();
        let Record::Announce(announce) = Record::decode(bytes)? else {
            return Err(malformed("a root names no announcement"));
        };
        if last_masking > through {
            return Err(malformed("a root's last masking position is past its through"));
        }
        Ok(Self { announce, through, last_masking, depth })
    }
}

fn roots_prefix(db: Uuid) -> String {
    format!("db/{db}/roots")
}

/// The root object's name: `through` in twenty decimal digits, so names sort as positions do.
pub(crate) fn root_key(db: Uuid, through: Lsn) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{:020}", roots_prefix(db), through.0))?)
}

/// Writes `root` as `db`'s root object at its `through`, before the `Announce` that names it, so an announced root
/// always has its object. Collection never lists root objects, which leave only with their database's disposal, so it
/// carries no tenure tag. A repeat with the same bytes is a completed retry.
pub(crate) async fn put_root(store: &dyn ObjectStore, db: Uuid, root: &RootRef) -> Result<()> {
    store.put(&root_key(db, root.through)?, ColdRoot::Root(root.clone()).encode()?).await?;
    Ok(())
}

/// Writes a fork child's `ForkRoot` as its root object at position zero, before its `Cold` head is created: the head
/// will name the root by digest alone once the child wakes, and a failover that walks back to it finds the bytes here.
/// Like every root object it carries no tenure tag: collection never lists it, and the child's disposal sweeps it.
/// Until the child cuts a root of its own, collection walks the parent's root it names, so the pages it reads through
/// stay whether or not the parent's fork edge remains.
/// A repeat with the same bytes is a completed retry.
pub async fn put_birth_root(store: &dyn ObjectStore, child: Uuid, cold: &ColdImage) -> Result<()> {
    let ColdRoot::Fork(_) = cold.decode()? else {
        return Err(Anomaly::incorrect("rtdb/birth-root", "Only a fork child's root is written before its head"));
    };
    store.put(&root_key(child, Lsn(0))?, cold.root.clone()).await?;
    Ok(())
}

/// The newest root object of `db`, found by one listing: a root it cut, or the `ForkRoot` it was born with.
pub async fn newest_cold(store: &dyn ObjectStore, db: Uuid) -> Result<Option<ColdRoot>> {
    let listed = store.list(Some(&ObjectKey::new(roots_prefix(db))?)).await?;
    let Some(newest) = listed.into_iter().map(|object| object.key).max_by(|a, b| a.as_str().cmp(b.as_str())) else {
        return Ok(None);
    };
    let root = ColdRoot::decode(&store.get(&newest).await?)?;
    if root_key(db, root.through())? != newest {
        return Err(malformed("a root object is named for another position"));
    }
    Ok(Some(root))
}

/// The newest root `db` cut itself, found by one listing; `None` before its first.
pub async fn newest_root(store: &dyn ObjectStore, db: Uuid) -> Result<Option<RootRef>> {
    Ok(match newest_cold(store, db).await? {
        Some(ColdRoot::Root(root)) => Some(root),
        Some(ColdRoot::Empty | ColdRoot::Fork(_)) | None => None,
    })
}

/// Every database's newest root object, found by listing: the current root of each awake database, which collection
/// walks whatever its registry holds.
pub(crate) async fn current_roots(store: &dyn ObjectStore) -> Result<Vec<(Uuid, RootRef)>> {
    Ok(current_colds(store).await?.into_iter().filter_map(|(db, root)| match root {
        ColdRoot::Root(root) => Some((db, root)),
        ColdRoot::Empty | ColdRoot::Fork(_) => None,
    }).collect())
}

/// Every database's newest root object, whatever it encodes: a fork child that has not flushed yet has only its birth
/// root, whose `ForkRoot` names the parent's root its state is read through.
pub(crate) async fn current_colds(store: &dyn ObjectStore) -> Result<Vec<(Uuid, ColdRoot)>> {
    let mut databases = std::collections::BTreeSet::new();
    for object in store.list(Some(&ObjectKey::new("db")?)).await? {
        let mut parts = object.key.as_str().split('/');
        if let (Some("db"), Some(db), Some("roots")) = (parts.next(), parts.next(), parts.next())
            && let Ok(db) = Uuid::try_parse(db)
        {
            databases.insert(db);
        }
    }
    let mut roots = Vec::new();
    for db in databases {
        if let Some(root) = newest_cold(store, db).await? {
            roots.push((db, root));
        }
    }
    Ok(roots)
}

impl super::MultiDatabase {
    /// The newest masking position the log holds, which bounds the last masking position at or below any root.
    pub(super) async fn last_masking(&self) -> Result<Lsn> {
        if let Some(seat) = self.stream.seat() {
            return Ok(seat.log.query(&seat.segment).await.map_err(super::seat::log_anomaly)?.last_masking);
        }
        Ok(self.stream.head_lin().await.map_err(crate::journal::journal_error)?.last_masking)
    }
}

fn require_format(bytes: &mut &[u8]) -> Result<()> {
    match take_u8(bytes)? {
        FORMAT => Ok(()),
        format => Err(Anomaly::unsupported("rtdb/root-format", format!("Root format {format} is not known to this node"))),
    }
}

fn take_u8(bytes: &mut &[u8]) -> Result<u8> {
    if bytes.is_empty() {
        return Err(malformed("a root is truncated"));
    }
    Ok(bytes.get_u8())
}

fn malformed(detail: &str) -> Anomaly {
    Anomaly::fault("rtdb/root-malformed", format!("Malformed root: {detail}"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_types::kernel::Pos;

    use super::*;

    fn announce(through: u64) -> Announce {
        Announce {
            through: Pos(through), root: [3; 32], codec: 1, keys: Vec::new(), chain: [4; 32], fold: [5; 32],
            t_through: Timestamp(17),
        }
    }

    #[test]
    fn cold_roots_round_trip_through_their_head_bytes() {
        let root = ColdRoot::Root(RootRef { announce: announce(9), through: Lsn(10), last_masking: Lsn(8), depth: 3 });
        let fork = ForkRoot { parent: Uuid::from_u128(2), at: 7, root: [1; 32], cut: ForkCut::Head, depth: 4 };
        let as_of = ColdRoot::Fork(ForkRoot { cut: ForkCut::AsOf(Timestamp(5)), ..fork });
        let loss = ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss, ..fork });
        for cold in [ColdRoot::Empty, root, ColdRoot::Fork(fork), as_of, loss] {
            let image = ColdImage::of(&cold).unwrap();
            assert_eq!(image.decode().unwrap(), cold);
            assert_eq!(image.depth().unwrap(), cold.depth());
        }
    }

    #[test]
    fn a_root_in_format_one_is_refused() {
        assert_eq!(ColdRoot::decode(&[1, EMPTY]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn root_names_sort_as_their_positions() {
        let db = Uuid::from_u128(1);
        let (nine, ten) = (root_key(db, Lsn(9)).unwrap(), root_key(db, Lsn(10)).unwrap());
        assert!(nine.as_str() < ten.as_str());
    }

    #[tokio::test]
    async fn the_newest_root_is_the_last_one_listed() {
        let store: Arc<dyn ObjectStore> = Arc::new(rtdb_store::MemoryStore::default());
        let db = Uuid::from_u128(1);
        for through in [9, 10, 100] {
            let root = RootRef { announce: announce(through - 1), through: Lsn(through), last_masking: Lsn(0), depth: 0 };
            put_root(store.as_ref(), db, &root).await.unwrap();
        }
        assert_eq!(newest_root(store.as_ref(), db).await.unwrap().map(|root| root.through), Some(Lsn(100)));
    }
}
