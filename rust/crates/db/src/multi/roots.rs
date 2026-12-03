//! Root objects and the root a `Cold` head names (SPEC r4 §3.1, §6.1, §9 Q16 and Q17).
//!
//! Every root a writer cuts is also an object `db/<db>/roots/<through>`, with `through` zero-padded to a fixed width so
//! that the newest root of an awake database is the last name one listing returns.
//! A root carries the position its image is exact at and the last masking position at or below it, from which the next
//! segment's genesis takes its `masking_base`, and the database's fork depth, which no other record keeps once a fork
//! child has a root of its own.
//! A root carries no log chain digest and no basis: a `Cold` head's `chain` and `RootBasis` are Logkeeper's, the one copy
//! of what the root is exact over, and a reader checks the root bytes against them by digest and position.
//! A birth root, an empty database's or a fork child's `ForkRoot`, is its root object at key position zero, written
//! before its head exists: a failover's genesis walk names a root by digest alone, so the bytes of every root a head
//! ever held have to be found by listing.
//! A fork child's log continues its parent's from the Logkeeper root its head's `RootBasis::Fork` names, at that root's
//! `through`; the parent root it inherits may be newer, and the child's own records follow that one.

use std::{collections::BTreeSet, time::Duration};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rtdb_format::journal::Record;
use rtdb_index::fold_meta::MAX_HISTORY_WINDOW;
use rtdb_lineage::Digest;
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_stream_journal::{Lsn, log::{Digest32, Next}};
use rtdb_types::{Anomaly, Result, Timestamp, kernel::Announce};
use uuid::Uuid;

/// The format of a root object and of a `Cold` head's root bytes (L8). Format 1 carried no fork depth and no fork cut;
/// format 2 no birth history window; format 4 a log chain digest, which the head's `RootBasis` now carries instead;
/// format 5 a fork root with neither the parent root's digest nor the last masking position at the cut; format 6 a fork
/// root whose log continued from the root it inherits.
const FORMAT: u8 = 7;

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
    /// A loss successor: it stays parked until its parent's checked `End` names it as a lost successor.
    /// Its birth root is kept for the database's life, since with the parent's lineage manifest it is the loss link.
    DeclaredLoss,
}

/// A fork child's root: `parent`'s announcement at `at` with top-page digest `root`, which the child inherits, read as of
/// its `cut`.
/// The child's log continues the parent's after `log_through`, from the parent root object whose
/// [`root_digest`](rtdb_stream_journal::log::root_digest) is `parent_root`: the root the child head's `RootBasis::Fork`
/// names as its `prev`, whose last masking position is `last_masking`. That is a root Logkeeper's basis checked, at or
/// below `at`: a parked parent's root is both, an awake parent's flush root is not one Logkeeper can name yet.
/// `depth` is the child's, its parent's plus one. `window` is the child's history window from its birth, which its
/// creator chose; the parent's does not carry over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkRoot {
    pub parent: Uuid,
    pub at: u64,
    pub root: Digest,
    pub parent_root: Digest32,
    pub log_through: Lsn,
    pub last_masking: Lsn,
    pub cut: ForkCut,
    pub depth: u32,
    pub window: Duration,
}

impl ForkRoot {
    /// The parent system time the child reads its inherited root as of.
    // TODO(lk-fork-cap): read the cap from the head's `RootBasis::Fork` once Logkeeper carries it there.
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
    /// A database created empty, keeping superseded versions for `window` from its first cut.
    Empty { window: Duration },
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
    /// The `Cold { empty }` head a database is created with, keeping superseded versions for `window` from its first
    /// cut. Refuses `rtdb.multi/history-window` for a zero window or one past [`MAX_HISTORY_WINDOW`] before anything
    /// is written.
    pub fn empty(window: Duration) -> Result<Self> {
        Self::of(&ColdRoot::Empty { window: birth_window(window)? })
    }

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

    /// The seal that parks the head on this root at `chain`, the log's chain digest at `through`, folding `leaves`, the
    /// leaf digests of the records the root holds past the parked root it replaces: none for a park from `Hot`, whose
    /// fence recovered `chain`; the folded records' for a cold re-root, so Logkeeper's basis checks `through` and
    /// `chain` as the parked root's with them folded on.
    pub fn next(&self, chain: Digest32, leaves: Vec<Digest32>) -> Next {
        Next::Cold { root: self.root.clone(), through: self.through, chain, leaves, last_masking: self.last_masking }
    }

    /// How many forks deep the database this root belongs to is.
    pub fn depth(&self) -> Result<u32> {
        Ok(self.decode()?.depth())
    }

    /// The history window a database born on this root keeps from its first cut; `None` for a root of the database's
    /// own, whose window is in its fold.
    pub fn birth_window(&self) -> Result<Option<Duration>> {
        Ok(self.decode()?.birth_window())
    }
}

impl ColdRoot {
    /// The position the database's own log continues after: a fork child's continues from its parent's root.
    pub fn through(&self) -> Lsn {
        match self {
            Self::Empty { .. } => Lsn(0),
            Self::Fork(fork) => fork.log_through,
            Self::Root(root) => root.through,
        }
    }

    /// The history's last masking position at `through`.
    pub fn last_masking(&self) -> Lsn {
        match self {
            Self::Empty { .. } => Lsn(0),
            Self::Fork(fork) => fork.last_masking,
            Self::Root(root) => root.last_masking,
        }
    }

    /// The position the root's object is named for: zero for a birth root, which its creator writes before it knows
    /// anything else of the database, and which `loss_parent` finds without knowing the fork's cut.
    fn object_position(&self) -> Lsn {
        match self {
            Self::Empty { .. } | Self::Fork(_) => Lsn(0),
            Self::Root(root) => root.through,
        }
    }

    pub fn depth(&self) -> u32 {
        match self {
            Self::Empty { .. } => 0,
            Self::Root(root) => root.depth,
            Self::Fork(fork) => fork.depth,
        }
    }

    /// The window a database born on this root keeps from its first cut.
    pub fn birth_window(&self) -> Option<Duration> {
        match self {
            Self::Empty { window } => Some(*window),
            Self::Fork(fork) => Some(fork.window),
            Self::Root(_) => None,
        }
    }

    pub fn encode(&self) -> Result<Bytes> {
        let mut bytes = BytesMut::new();
        bytes.put_u8(FORMAT);
        match self {
            Self::Empty { window } => {
                bytes.put_u8(EMPTY);
                bytes.put_u64(window_micros(*window)?);
            }
            Self::Root(root) => {
                bytes.put_u8(ROOT);
                bytes.put_slice(&root.encode()?);
            }
            Self::Fork(fork) => {
                bytes.put_u8(FORK);
                bytes.put_slice(fork.parent.as_bytes());
                bytes.put_u64(fork.at);
                bytes.put_slice(&fork.root);
                bytes.put_slice(&fork.parent_root);
                bytes.put_u64(fork.log_through.0);
                bytes.put_u64(fork.last_masking.0);
                bytes.put_u32(fork.depth);
                bytes.put_u64(window_micros(fork.window)?);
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
            EMPTY if bytes.remaining() == 8 => Ok(Self::Empty { window: decoded_window(bytes.get_u64())? }),
            ROOT => RootRef::decode_body(bytes).map(Self::Root),
            FORK => {
                if bytes.remaining() < 16 + 8 + 32 + 32 + 8 + 8 + 4 + 8 + 1 {
                    return Err(malformed("a fork root is truncated"));
                }
                let mut parent = [0; 16];
                bytes.copy_to_slice(&mut parent);
                let at = bytes.get_u64();
                let mut root = [0; 32];
                bytes.copy_to_slice(&mut root);
                let mut parent_root = [0; 32];
                bytes.copy_to_slice(&mut parent_root);
                let log_through = Lsn(bytes.get_u64());
                let last_masking = Lsn(bytes.get_u64());
                if last_masking > log_through || log_through.0 > at {
                    return Err(malformed("a fork root's log continues past the root it inherits"));
                }
                let depth = bytes.get_u32();
                let window = decoded_window(bytes.get_u64())?;
                let cut = match (take_u8(&mut bytes)?, bytes.remaining()) {
                    (0, 0) => ForkCut::Head,
                    (1, 8) => ForkCut::AsOf(Timestamp(bytes.get_i64())),
                    (2, 0) => ForkCut::DeclaredLoss,
                    _ => return Err(malformed("a fork root's cut is malformed")),
                };
                Ok(Self::Fork(ForkRoot { parent: Uuid::from_bytes(parent), at, root, parent_root, log_through, last_masking, cut, depth, window }))
            }
            _ => Err(malformed("unknown root kind")),
        }
    }
}

impl RootRef {
    fn encode(&self) -> Result<Vec<u8>> {
        let announce = Record::Announce(self.announce.clone()).encode()?;
        let mut bytes = Vec::with_capacity(53 + announce.len());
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

/// A root object read back from the store at `through`: durably written, whatever its `Announce` has done since.
/// Only [`durable_root`] builds one, and a trim is certified only over one whose `Announce` has committed.
pub(crate) struct DurableRoot {
    through: Lsn,
    announce: Announce,
}

impl DurableRoot {
    pub(crate) fn through(&self) -> Lsn { self.through }
    pub(crate) fn announce(&self) -> &Announce { &self.announce }
}

/// Reads back `db`'s root object at `through`. Refuses one that is missing, a birth root, or named for another position.
pub(crate) async fn durable_root(store: &dyn ObjectStore, db: Uuid, through: Lsn) -> Result<DurableRoot> {
    let ColdRoot::Root(root) = ColdRoot::decode(&store.get(&root_key(db, through)?).await?)? else {
        return Err(malformed("a trim's root is not a root the database cut"));
    };
    if root.through != through {
        return Err(malformed("a root object is named for another position"));
    }
    Ok(DurableRoot { through, announce: root.announce })
}

/// Writes `root` as `db`'s root object at its `through`, before the `Announce` that names it, so an announced root
/// always has its object. It is tagged for the writing tenure `epoch` first: once its root is registered as announced,
/// collection retires it by [`retired`], and one whose `Announce` never landed leaves when that tenure has ended.
/// A repeat with the same bytes is a completed retry.
pub(crate) async fn put_root(store: &dyn ObjectStore, db: Uuid, epoch: u64, root: &RootRef) -> Result<()> {
    let key = root_key(db, root.through)?;
    crate::domain::tags::tag(store, db, epoch, &key).await?;
    store.put(&key, ColdRoot::Root(root.clone()).encode()?).await?;
    Ok(())
}

/// Writes a database's birth root, a fork child's `ForkRoot` or an empty database's root, as its root object at key
/// position zero, before its `Cold` head is created: the head will name the root by digest alone once the database wakes, and
/// a failover that walks back to it finds the bytes, and the window they carry, here.
/// Its birth record goes first: it outlives this object, and is what places it in a fork family.
/// Like every root object it carries no tenure tag; collection retires it once the child has a root at or below its
/// read floor, and the child's disposal sweeps it otherwise.
/// Until the child cuts a root of its own, collection walks the parent's root it names, so the pages it reads through
/// stay whether or not the parent's fork edge remains.
/// The child is recorded in both lineage manifests first, so a pass over the parent's lineage finds it from the moment
/// its birth root can name anything.
/// A repeat with the same bytes is a completed retry.
pub async fn put_birth_root(store: &dyn ObjectStore, child: Uuid, cold: &ColdImage) -> Result<()> {
    let root @ (ColdRoot::Fork(_) | ColdRoot::Empty { .. }) = cold.decode()? else {
        return Err(Anomaly::incorrect("rtdb/birth-root", "Only a birth root, a fork child's or an empty database's, is written before its head"));
    };
    crate::domain::record_birth(store, child, &root).await?;
    if let ColdRoot::Fork(fork) = &root {
        crate::domain::record_child(store, fork.parent, child).await?;
    }
    store.put(&root_key(child, Lsn(0))?, cold.root.clone()).await?;
    Ok(())
}

/// The parent `child` succeeds as a declared loss, from its birth root: a `ForkRoot` cut `DeclaredLoss`, written
/// create-only before its head and kept for its life. `None` for any other birth, and once a non-loss birth root retired.
pub(crate) async fn loss_parent(store: &dyn ObjectStore, child: Uuid) -> Result<Option<Uuid>> {
    match store.get_fresh(&root_key(child, Lsn(0))?).await {
        Ok(bytes) => Ok(match ColdRoot::decode(&bytes)? {
            ColdRoot::Fork(fork) if fork.cut == ForkCut::DeclaredLoss => Some(fork.parent),
            _ => None,
        }),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The newest root object of `db`, found by one listing: a root it cut, or the birth root it was created with.
pub async fn newest_cold(store: &dyn ObjectStore, db: Uuid) -> Result<Option<ColdRoot>> {
    let listed = store.list(Some(&ObjectKey::new(roots_prefix(db))?)).await?;
    let Some(newest) = listed.into_iter().map(|object| object.key).max_by(|a, b| a.as_str().cmp(b.as_str())) else {
        return Ok(None);
    };
    let root = ColdRoot::decode(&store.get(&newest).await?)?;
    if root_key(db, root.object_position())? != newest {
        return Err(malformed("a root object is named for another position"));
    }
    Ok(Some(root))
}

/// The newest root `db` cut itself, found by one listing; `None` before its first.
pub async fn newest_root(store: &dyn ObjectStore, db: Uuid) -> Result<Option<RootRef>> {
    Ok(match newest_cold(store, db).await? {
        Some(ColdRoot::Root(root)) => Some(root),
        Some(ColdRoot::Empty { .. } | ColdRoot::Fork(_)) | None => None,
    })
}

/// Every root object of `db`, oldest first, decoded.
pub(crate) async fn root_objects(store: &dyn ObjectStore, db: Uuid) -> Result<Vec<(ObjectKey, ColdRoot)>> {
    let mut keys: Vec<ObjectKey> = store.list(Some(&ObjectKey::new(roots_prefix(db))?)).await?.into_iter()
        .map(|object| object.key).collect();
    keys.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    let mut objects = Vec::with_capacity(keys.len());
    for key in keys {
        let root = ColdRoot::decode(&store.get(&key).await?)?;
        objects.push((key, root));
    }
    Ok(objects)
}

/// The root objects of one database, `objects` oldest first, that nothing still needs:
/// - none above the newest of `announced`, the roots the registry records as announced, since an object written for an
///   `Announce` that never landed may sit there;
/// - neither the newest announced root's nor the one before it, which a failover and an epoch trim open from;
/// - no root `protected` names by its announced position and top digest: a registered or pinned root, a fork edge's,
///   or one a fork child's `ForkRoot` is born on;
/// - none still `tagged` for its tenure, which leaves through that tenure's tags;
/// - not announced after `floor`, the database's read floor lowered by its holds and pins, nor the newest announced
///   root at or below it, from which a restore to the floor reads. Below the oldest root the registry records, a root
///   object counts as announced once its tag is gone, which happens only after the registry recorded it announced.
///   A `ForkRoot` stands at or below every floor;
/// - never a loss successor's birth root, which is its loss link (`loss_parent`).
pub(crate) fn retired(
    objects: &[(ObjectKey, ColdRoot)], announced: &BTreeSet<(u64, Digest)>, protected: &BTreeSet<(u64, Digest)>,
    tagged: &BTreeSet<ObjectKey>, floor: Timestamp,
) -> Vec<ObjectKey> {
    let registered = |root: &ColdRoot| match root {
        ColdRoot::Root(root) => announced.contains(&(root.announce.through.0, root.announce.root)),
        ColdRoot::Empty { .. } | ColdRoot::Fork(_) => false,
    };
    let ranked: Vec<usize> = objects.iter().enumerate().filter(|(_, (_, root))| registered(root)).map(|(index, _)| index).collect();
    let Some(&newest) = ranked.last() else { return Vec::new() };
    let kept = match ranked.len() {
        1 => newest.saturating_sub(1),
        _ => ranked[ranked.len() - 2],
    };
    let oldest = ranked[0];
    let below_floor = |root: &ColdRoot| match root {
        ColdRoot::Root(root) => root.announce.t_through <= floor,
        ColdRoot::Empty { .. } | ColdRoot::Fork(_) => true,
    };
    let floor_root = objects[..=newest].iter().enumerate().rev()
        .find(|(index, (key, root))| below_floor(root) && match root {
            ColdRoot::Root(_) => registered(root) || (*index < oldest && !tagged.contains(key)),
            ColdRoot::Empty { .. } | ColdRoot::Fork(_) => true,
        })
        .map(|(index, _)| index);
    objects[..kept].iter().enumerate()
        .filter(|(index, (key, root))| Some(*index) != floor_root && below_floor(root) && !tagged.contains(key) && match root {
            ColdRoot::Root(root) => !protected.contains(&(root.announce.through.0, root.announce.root)),
            ColdRoot::Fork(fork) => fork.cut != ForkCut::DeclaredLoss,
            ColdRoot::Empty { .. } => true,
        })
        .map(|(_, (key, _))| key.clone())
        .collect()
}

impl super::MultiDatabase {
    /// Collects this database (`DomainStorage::collect_db`): the files and root objects its roots retired that nothing
    /// current in its lineage still reaches.
    pub(super) async fn collect(&self) -> Result<()> {
        self.options.domain_storage.collect_db(self.options.database).await?;
        Ok(())
    }

    /// [`Self::collect`] where a failure must not fail the writer: the next root cut, epoch trim or park retries it.
    pub(super) async fn collect_or_warn(&self) {
        if let Err(error) = self.collect().await {
            tracing::warn!(database = %self.options.database, code = %error.code, "Could not collect the database");
        }
    }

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

/// A window a database may be born with: more than zero and at most [`MAX_HISTORY_WINDOW`]. Only the absolute bound is
/// storage's; a tier's cap is the control plane's.
pub(crate) fn birth_window(window: Duration) -> Result<Duration> {
    if window.is_zero() || window > MAX_HISTORY_WINDOW {
        return Err(Anomaly::incorrect("rtdb.multi/history-window",
            "A database is born with a history window of more than zero and at most 35 days"));
    }
    Ok(window)
}

fn window_micros(window: Duration) -> Result<u64> {
    u64::try_from(birth_window(window)?.as_micros()).map_err(|_| malformed("a birth window exceeds the microsecond range"))
}

fn decoded_window(micros: u64) -> Result<Duration> {
    birth_window(Duration::from_micros(micros)).map_err(|_| malformed("a birth window is out of bounds"))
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
            through: Pos(through), root: [3; 32], codec: 1, chain: [4; 32], fold: [5; 32],
            t_through: Timestamp(17),
        }
    }

    #[test]
    fn cold_roots_round_trip_through_their_head_bytes() {
        let root = ColdRoot::Root(RootRef { announce: announce(9), through: Lsn(10), last_masking: Lsn(8), depth: 3 });
        let fork = ForkRoot {
            parent: Uuid::from_u128(2), at: 7, root: [1; 32], parent_root: [2; 32], log_through: Lsn(7), last_masking: Lsn(6), cut: ForkCut::Head,
            depth: 4, window: DAY,
        };
        let as_of = ColdRoot::Fork(ForkRoot { cut: ForkCut::AsOf(Timestamp(5)), ..fork });
        let loss = ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss, ..fork });
        assert_eq!((ColdRoot::Fork(fork).through(), ColdRoot::Fork(fork).last_masking()), (Lsn(7), Lsn(6)),
            "a fork child's log continues from the parent root its basis names");
        for cold in [ColdRoot::Empty { window: DAY }, root, ColdRoot::Fork(fork), as_of, loss] {
            let image = ColdImage::of(&cold).unwrap();
            assert_eq!(image.decode().unwrap(), cold);
            assert_eq!(image.depth().unwrap(), cold.depth());
        }
    }

    const DAY: Duration = Duration::from_secs(86_400);

    #[test]
    fn a_birth_window_of_zero_or_past_the_bound_is_refused_before_any_bytes() {
        assert_eq!(ColdImage::empty(Duration::ZERO).unwrap_err().code, "rtdb.multi/history-window");
        assert_eq!(ColdImage::empty(MAX_HISTORY_WINDOW + Duration::from_micros(1)).unwrap_err().code, "rtdb.multi/history-window");
        assert_eq!(ColdImage::empty(DAY).unwrap().birth_window().unwrap(), Some(DAY));
    }

    #[test]
    fn a_head_parks_on_the_chain_and_leaves_its_caller_names() {
        let rooted = ColdImage::of(&ColdRoot::Root(RootRef {
            announce: announce(9), through: Lsn(10), last_masking: Lsn(8), depth: 0,
        })).unwrap();
        assert!(matches!(rooted.next([6; 32], vec![[7; 32]]), Next::Cold { chain: [6, ..], through: Lsn(10), leaves, .. }
            if leaves == vec![[7; 32]]));
    }

    #[test]
    fn a_root_in_format_four_is_refused() {
        assert_eq!(ColdRoot::decode(&[4, EMPTY]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_three_is_refused() {
        assert_eq!(ColdRoot::decode(&[3, EMPTY]).unwrap_err().code, "rtdb/root-format");
    }

    #[test]
    fn a_root_in_format_two_is_refused() {
        assert_eq!(ColdRoot::decode(&[2, EMPTY]).unwrap_err().code, "rtdb/root-format");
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

    fn object(db: Uuid, through: u64, t_through: i64) -> (ObjectKey, ColdRoot) {
        let root = RootRef { announce: Announce { t_through: Timestamp(t_through), ..announce(through - 1) }, through: Lsn(through),
            last_masking: Lsn(0), depth: 0 };
        (root_key(db, Lsn(through)).unwrap(), ColdRoot::Root(root))
    }

    /// Every root among `objects`, as the registry records announced roots.
    fn all_announced(objects: &[(ObjectKey, ColdRoot)]) -> BTreeSet<(u64, Digest)> {
        objects.iter().filter_map(|(_, root)| match root {
            ColdRoot::Root(root) => Some((root.announce.through.0, root.announce.root)),
            ColdRoot::Empty { .. } | ColdRoot::Fork(_) => None,
        }).collect()
    }

    #[test]
    fn superseded_roots_are_retired_while_protected_floor_and_newest_roots_survive() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=8).map(|n| object(db, n * 10, n as i64 * 100)).collect();
        let pinned = match &objects[1].1 { ColdRoot::Root(root) => (root.announce.through.0, root.announce.root), _ => unreachable!() };
        let retired = retired(&objects, &all_announced(&objects), &BTreeSet::from([pinned]), &BTreeSet::new(), Timestamp(450));
        // 20 is pinned, 40 is the newest root at or below the floor, 50 and later are above it, 70 and 80 the newest.
        assert_eq!(retired, vec![objects[0].0.clone(), objects[2].0.clone()]);
    }

    #[test]
    fn a_restore_to_the_floor_still_finds_its_root() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=6).map(|n| object(db, n * 10, n as i64 * 100)).collect();
        let floor = Timestamp(300);
        let retired = retired(&objects, &all_announced(&objects), &Default::default(), &BTreeSet::new(), floor);
        let kept: Vec<_> = objects.iter().filter(|(key, _)| !retired.contains(key)).collect();
        let at_or_below = kept.iter().filter_map(|(_, root)| match root { ColdRoot::Root(root) => Some(root.announce.t_through), _ => None })
            .filter(|time| *time <= floor).max();
        assert_eq!(at_or_below, Some(floor), "the newest root at or below the floor survives");
        assert_eq!(retired, vec![objects[0].0.clone(), objects[1].0.clone()]);
    }

    #[test]
    fn a_birth_root_stays_until_a_root_of_the_childs_own_is_at_or_below_its_floor() {
        let child = Uuid::from_u128(3);
        let birth = ColdRoot::Fork(ForkRoot {
            parent: Uuid::from_u128(1), at: 7, root: [1; 32], parent_root: [2; 32], log_through: Lsn(7), last_masking: Lsn(0), cut: ForkCut::Head,
            depth: 1, window: DAY,
        });
        let mut objects = vec![(root_key(child, Lsn(0)).unwrap(), birth)];
        objects.extend((1..=3).map(|n| object(child, n * 10, n as i64 * 100)));
        let announced = all_announced(&objects);
        assert!(retired(&objects, &announced, &Default::default(), &BTreeSet::new(), Timestamp(50)).is_empty(), "no root of its own is at or below the floor");
        assert_eq!(retired(&objects, &announced, &Default::default(), &BTreeSet::new(), Timestamp(100)), vec![objects[0].0.clone()]);
    }

    #[test]
    fn a_loss_successors_birth_root_is_never_retired() {
        let child = Uuid::from_u128(3);
        let birth = ColdRoot::Fork(ForkRoot {
            parent: Uuid::from_u128(1), at: 7, root: [1; 32], parent_root: [2; 32], log_through: Lsn(7), last_masking: Lsn(0), cut: ForkCut::DeclaredLoss,
            depth: 1, window: DAY,
        });
        let mut objects = vec![(root_key(child, Lsn(0)).unwrap(), birth)];
        objects.extend((1..=3).map(|n| object(child, n * 10, n as i64 * 100)));
        assert_eq!(retired(&objects, &all_announced(&objects), &Default::default(), &BTreeSet::new(), Timestamp(1_000)), vec![objects[1].0.clone()],
            "the superseded root of its own retires, and the birth root stays");
    }

    #[test]
    fn two_unannounced_root_objects_above_the_newest_announced_root_do_not_retire_it() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=6).map(|n| object(db, n * 10, n as i64 * 100)).collect();
        let announced = all_announced(&objects[..4]);
        let retired = retired(&objects, &announced, &Default::default(), &BTreeSet::new(), Timestamp(1_000));
        for kept in &objects[2..] {
            assert!(!retired.contains(&kept.0), "{} survives: the newest announced root, the one before it, or an orphan above them", kept.0);
        }
        assert_eq!(retired, vec![objects[0].0.clone(), objects[1].0.clone()]);
    }

    #[test]
    fn no_root_object_is_retired_while_the_registry_records_none_as_announced() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=4).map(|n| object(db, n * 10, n as i64 * 100)).collect();
        assert!(retired(&objects, &BTreeSet::new(), &Default::default(), &BTreeSet::new(), Timestamp(1_000)).is_empty());
    }

    #[test]
    fn a_tagged_root_object_below_the_registrys_oldest_root_is_never_the_floor_root() {
        let db = Uuid::from_u128(1);
        let objects: Vec<_> = (1..=6).map(|n| object(db, n * 10, n as i64 * 100)).collect();
        let announced = all_announced(&objects[3..]);
        let orphan = BTreeSet::from([objects[1].0.clone()]);
        assert!(retired(&objects, &announced, &Default::default(), &orphan, Timestamp(250)).is_empty(),
            "the untagged root below the floor is the floor root, and the orphan is left to its tenure's tags");
        assert_eq!(retired(&objects, &announced, &Default::default(), &BTreeSet::new(), Timestamp(250)), vec![objects[0].0.clone()],
            "an untagged root below the registry's oldest counts as announced");
    }

    #[tokio::test]
    async fn the_newest_root_is_the_last_one_listed() {
        let store: Arc<dyn ObjectStore> = Arc::new(rtdb_store::MemoryStore::default());
        let db = Uuid::from_u128(1);
        for through in [9, 10, 100] {
            let root = RootRef { announce: announce(through - 1), through: Lsn(through), last_masking: Lsn(0), depth: 0 };
            put_root(store.as_ref(), db, 1, &root).await.unwrap();
        }
        assert_eq!(newest_root(store.as_ref(), db).await.unwrap().map(|root| root.through), Some(Lsn(100)));
    }
}
