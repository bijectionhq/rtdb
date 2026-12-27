//! In-process Logkeeper keeper set (`KeeperSet`) with lifecycle ONLY (`stop`, `start` over
//! `Retained` or `Fresh` media with constant `Skew`) and separate private-to-`MemoryMedia`
//! [`KeeperPorts`] handle (Pass O §2, §3.2, N7, N10(c), X9, X9-v).

use std::{
    collections::BTreeMap,
    fs, io,
    path::PathBuf,
    sync::{Arc, Weak},
};

use logkeeper::{KeeperPort, PortError};
use logkeeper_contract::{
    BoxFuture, Caller, ClockBounds, ClusterId, DropState, ED25519, IdentitySignature, IdentitySigner, EvidenceVerifier, IdentityVerifier,
    GroupId, KeeperId, KeyDigest, Member, NodeId, OwnerGroup, Role, ScopeId, SegmentId, SignKind, SignedDrop, Signer, StoreIncarnation,
    Zone, verify_signature,
};
use logkeeper_keeper::{
    Held, KeeperIdentity, KeeperStore, KeyCopies, KeyCopy, KeyNote, RetiredKey, SegmentKeyName, StoreMint,
    StoreSettings, Unread,
};
use logkeeper_proto::{Bucket, RegisterError, SegRefusal, SegReply, SegRequest};
use parking_lot::RwLock;
use logkeeper_effects::{Entropy, Monotonic, Skew, Skewed, WallClock};
use rtdb_domain::{names::CellName, placement::PoolId};
use rtdb_effects::Effects;
use rtdb_scratch::LocalDirectory;
use rtdb_value::error::{Anomaly, Result};

use crate::{keeper::{KeeperBoundary, Placement}, log_address};

/// Whether a restarted keeper reopens its persisted media or boots empty under the same identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeeperMedia {
    Retained,
    Fresh,
}

/// The keepers behind a `MemoryLog`, which stores no keeper bytes: every one signs that it dropped the segment.
pub struct BytelessKeepers(Box<dyn Fn(&Member) -> Box<dyn IdentitySigner> + Send + Sync>);

impl BytelessKeepers {
    /// `identity` gives the CA identity of one member.
    pub fn new(identity: impl Fn(&Member) -> Box<dyn IdentitySigner> + Send + Sync + 'static) -> Self {
        Self(Box::new(identity))
    }
}

impl KeeperPort for BytelessKeepers {
    fn key(&self) -> KeyDigest { [0; 32] }

    fn node(&self) -> NodeId { NodeId(0) }

    fn sign(&self, _: SignKind, _: &[u8]) -> io::Result<IdentitySignature> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "no keeper asks this node for a signature"))
    }

    fn call(&self, _: KeeperId, _: SegRequest) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        Box::pin(async { Ok(SegReply::Refused(SegRefusal::NotFound)) })
    }

    fn call_member<'a>(&'a self, member: &Member, request: SegRequest, _progress: &'a logkeeper::ReplyProgress) -> BoxFuture<'a, std::result::Result<SegReply, PortError>> {
        let (SegRequest::Drop { segment } | SegRequest::Absence { segment }) = request else {
            return self.call(member.keeper, request);
        };
        let signed = SignedDrop::sign(&*(self.0)(member), member.store, segment, DropState::Dropped, 0, ClockBounds::DEFAULT);
        Box::pin(async move { signed.map(SegReply::Dropped).map_err(|_| PortError::Unreachable) })
    }
}

/// The two key buckets that a keeper set asks before it drops a segment. A set that was given none keeps every record.
#[derive(Default)]
struct KeyReads(RwLock<Option<KeyCopies>>);

impl KeyReads {
    async fn retired(&self, name: SegmentKeyName) -> Option<RetiredKey<SegmentKeyName>> {
        let copies = self.0.read().clone();
        copies?.retired(name).await
    }
}

/// The copies an in-process keeper set reads from a key home over these two buckets ([`KeeperSet::read_keys`]).
pub fn key_copies(primary: Arc<dyn Bucket>, secondary: Arc<dyn Bucket>) -> KeyCopies {
    KeyCopies::new(Arc::new(BucketCopy(primary)), Arc::new(BucketCopy(secondary)))
}

/// One in-process key bucket. It keeps no labels, so the retirement marker's own bytes say what its label would.
struct BucketCopy(Arc<dyn Bucket>);

impl KeyCopy for BucketCopy {
    fn note<'a>(&'a self, object: &'a str) -> BoxFuture<'a, std::result::Result<KeyNote, Unread>> {
        Box::pin(async move {
            match self.0.get(object).await {
                Ok(Some((body, _))) => Ok(KeyNote::of_body(object.as_bytes(), &body)),
                Ok(None) | Err(RegisterError::Denied { .. }) => Err(Unread::Denied),
                Err(_) => Err(Unread::Unavailable),
            }
        })
    }
}

/// A keeper key scoped to one in-process cell. The network transport uses its own CA identities.
struct KeeperSigningKey {
    keeper: KeeperId,
    signer: Signer,
}

impl IdentitySigner for KeeperSigningKey {
    fn node(&self) -> NodeId { NodeId(self.keeper.0) }

    fn sign(&self, kind: SignKind, bytes: &[u8]) -> io::Result<IdentitySignature> {
        IdentitySignature::new(
            vec![self.signer.public_key().to_vec()], ED25519, self.signer.sign(kind, bytes).to_vec(),
        )
    }
}

struct KeeperPublicKeys {
    keepers: BTreeMap<KeeperId, ([u8; 32], Zone)>,
    writer_authority: [u8; 32],
}

impl KeeperPublicKeys {
    /// Media replacement preserves the certified route. Only a signed
    /// answer can establish the store incarnation for a vote.
    fn routes(&self, member: &Member) -> bool {
        self.keepers.get(&member.keeper).is_some_and(|(_, zone)| zone == &member.zone)
    }
}

fn unknown_keeper(keeper: KeeperId) -> Anomaly {
    Anomaly::from_code(crate::errors::UNKNOWN_KEEPER, format!("Unknown in-process keeper {}", keeper.0))
}

/// The in-process port signs for its fixed caller under this keeper set's private authority.
#[derive(serde::Serialize, serde::Deserialize)]
struct WriterIdentity {
    key: KeyDigest,
    node: u128,
    cluster: String,
    scope: String,
    group: String,
}

fn scoped_message(identity: &[u8], bytes: &[u8]) -> Vec<u8> {
    let mut message = b"rtdb/memory-writer-identity/v2\0".to_vec();
    message.extend_from_slice(&(identity.len() as u64).to_be_bytes());
    message.extend_from_slice(identity);
    message.extend_from_slice(bytes);
    message
}

impl IdentityVerifier for KeeperPublicKeys {
    fn verify_caller(&self, _: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Caller> {
        let [identity] = signature.chain() else { return None; };
        let value = <&[u8; 64]>::try_from(signature.signature()).ok()?;
        if signature.scheme != ED25519 || !verify_signature(
            &self.writer_authority, kind, &scoped_message(identity, bytes), value,
        ) {
            return None;
        }
        let identity: WriterIdentity = serde_json::from_slice(identity).ok()?;
        Some(Caller {
            key: identity.key,
            node: NodeId(identity.node),
            cluster: ClusterId::new(identity.cluster)?,
            role: Role::Writer(GroupId::new(ScopeId::new(identity.scope)?, OwnerGroup::new(identity.group)?)),
        })
    }

    fn verify_identity(&self, keeper: KeeperId, _at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Zone> {
        let (expected, zone) = self.keepers.get(&keeper)?;
        let [key] = signature.chain() else { return None; };
        let value = <&[u8; 64]>::try_from(signature.signature()).ok()?;
        (signature.scheme == ED25519 && key.as_slice() == expected.as_slice()
            && verify_signature(expected, kind, bytes, value)).then(|| zone.clone())
    }

    fn verify_keeper_node(&self, _: logkeeper_contract::KeeperId, _: &ClusterId, _: u64, _: SignKind, _: &[u8], _: &IdentitySignature) -> bool {
        false
    }

    /// Its keys never change.
    fn snapshot(&self) -> Option<Arc<dyn IdentityVerifier>> { None }
}

/// No key of this set is ever retired, so kept evidence is judged as a fresh answer is.
impl EvidenceVerifier for KeeperPublicKeys {
    fn now(&self) -> &dyn IdentityVerifier { self }

    fn unchanging(&self) -> Option<Arc<dyn EvidenceVerifier>> { None }

    fn kept_identity(&self, keeper: KeeperId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Zone> {
        self.verify_identity(keeper, at_ms, kind, bytes, signature)
    }

    fn kept_keeper_node(
        &self, keeper: KeeperId, cluster: &ClusterId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> bool {
        self.verify_keeper_node(keeper, cluster, at_ms, kind, bytes, signature)
    }

    fn kept_caller(&self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature) -> Option<Caller> {
        self.verify_caller(at_ms, kind, bytes, signature)
    }
}

struct SharedKeepers {
    root: PathBuf,
    cluster: ClusterId,
    quiet_ms: u64,
    clock_bounds: logkeeper_contract::ClockBounds,
    /// Each keeper with the store it runs now: a keeper started over `Fresh` media is a new store
    /// (STORE-INCARNATION) and replaces its entry.
    members: RwLock<Vec<Member>>,
    signers: BTreeMap<KeeperId, Arc<KeeperSigningKey>>,
    writer_authority: Signer,
    verifier: Arc<KeeperPublicKeys>,
    wall: Arc<dyn WallClock>,
    /// The runtime port whose suspend count bounds each keeper's time signer: the node's own, never the host's
    /// behind a simulation's back.
    monotonic: Arc<dyn Monotonic>,
    entropy: Arc<dyn Entropy>,
    keys: KeyReads,
    slots: BTreeMap<KeeperId, RwLock<Option<Arc<KeeperStore>>>>,
    // Drop the stores and their WAL workers before removing the media.
    _root_guard: LocalDirectory,
}

impl SharedKeepers {
    fn members(&self) -> Vec<Member> {
        self.members.read().clone()
    }

    /// Opens `member`'s store and records the incarnation it runs under. A store created here draws the incarnation
    /// after `member`'s, deterministically, so a seed replays and a wiped keeper is never its predecessor's store.
    fn open_one(&self, member: &Member, media: KeeperMedia, skew: Skew) -> Result<KeeperStore> {
        let dir = self.root.join(member.keeper.0.to_string());
        if media == KeeperMedia::Fresh && dir.exists() {
            fs::remove_dir_all(&dir).map_err(|err| {
                Anomaly::from_code(crate::errors::KEEPER_MEDIA, format!("Could not wipe keeper {} media: {err}", member.keeper.0))
            })?;
        }
        fs::create_dir_all(&dir).map_err(|err| {
            Anomaly::from_code(crate::errors::KEEPER_MEDIA, format!("Could not create keeper {} media dir: {err}", member.keeper.0))
        })?;
        let identity = KeeperIdentity::signed(
            member.zone.clone(),
            Some(self.cluster.clone()),
            self.signers.get(&member.keeper).ok_or_else(|| unknown_keeper(member.keeper))?.clone(),
            self.verifier.clone(),
        );
        let next = StoreIncarnation(member.store.0.wrapping_add(1 << 64));
        let mut settings = StoreSettings::new(identity, self.quiet_ms, self.monotonic.clone(), self.entropy.clone()).with_mint(StoreMint::Given(next));
        settings.clock_bounds = self.clock_bounds;
        let clock = Skewed::new(Arc::clone(&self.wall), skew);
        let store = KeeperStore::open(&dir, settings, logkeeper_keeper::StoreClock::Fixed(Arc::new(move || clock.now().as_micros())), None).map_err(|err| {
            Anomaly::from_code(crate::errors::KEEPER_OPEN, format!("Could not open in-process keeper {}: {err}", member.keeper.0))
        })?;
        let incarnation = store.segments.incarnation();
        if let Some(entry) = self.members.write().iter_mut().find(|entry| entry.keeper == member.keeper) {
            entry.store = incarnation;
        }
        Ok(store)
    }
}

#[cfg(any(test, feature = "sim"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::unreachable, clippy::indexing_slicing, reason = "Only simulations and tests link it.")]
mod keeper_time;
#[cfg(any(test, feature = "sim"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::unreachable, clippy::indexing_slicing, reason = "Only simulations and tests link it.")]
mod simulated;
#[cfg(any(test, feature = "sim"))]
pub use logkeeper_keeper::{SimDiskFaults, SimDiskStats};
#[cfg(any(test, feature = "sim"))]
use simulated::SimulatedKeepers;
#[cfg(any(test, feature = "sim"))]
pub use simulated::AppendCut;
#[cfg(any(test, feature = "sim"))]
pub use logkeeper_keeper::SimWalCut;

#[derive(Clone)]
enum KeeperBackend {
    Disk(Arc<SharedKeepers>),
    #[cfg(any(test, feature = "sim"))]
    Simulated(Arc<SimulatedKeepers>),
}

/// Lifecycle-only Monitor Object over Logkeeper's in-process keepers (Pass O §2, X9-v).
///
/// Deliberately exposes NO method returning a [`KeeperPort`] or [`KeeperBoundary`], so test
/// support (`CellMedia::keepers()`) can never leak an undecorated port handle.
pub struct KeeperSet {
    backend: KeeperBackend,
}

impl KeeperSet {
    /// Lets every keeper of the set ask both key buckets whether a segment's key is retired. Until then a drop leaves
    /// the records of a segment in place ([`SegRefusal::KeyNotRetired`]).
    pub fn read_keys(&self, copies: KeyCopies) {
        let keys = match &self.backend {
            KeeperBackend::Disk(shared) => &shared.keys,
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(sim) => sim.keys(),
        };
        *keys.0.write() = Some(copies);
    }

    pub fn members(&self) -> Vec<Member> {
        match &self.backend {
            KeeperBackend::Disk(shared) => shared.members(),
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(sim) => sim.members(),
        }
    }

    pub fn verifier(&self) -> Arc<dyn EvidenceVerifier> {
        match &self.backend {
            KeeperBackend::Disk(shared) => shared.verifier.clone(),
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(sim) => sim.verifier(),
        }
    }

    /// Stops `keeper`, dropping its running store while keeping its media directory intact. Its held reads decide
    /// again at once, as a stopping keeper ends them, and find it stopped. Returns `true` if `keeper` was running.
    pub fn stop(&self, keeper: KeeperId) -> bool {
        match &self.backend {
            KeeperBackend::Disk(shared) => {
                let Some(slot) = shared.slots.get(&keeper) else { return false };
                let mut current = slot.write();
                let stopped = current.take();
                stopped.inspect(|store| store.owners.end_holds()).is_some()
            }
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(sim) => sim.stop(keeper),
        }
    }

    /// Starts `keeper` over `Retained` or `Fresh` media under the same identity, anchoring a
    /// fresh constant `Skew` against this keeper set's `Effects` wall clock (X9-v).
    /// Takes no `WallClock`.
    pub fn start(&self, keeper: KeeperId, media: KeeperMedia, skew: Skew) -> Result<()> {
        match &self.backend {
            KeeperBackend::Disk(shared) => {
                let member = shared
                    .members()
                    .into_iter()
                    .find(|m| m.keeper == keeper)
                    .ok_or_else(|| unknown_keeper(keeper))?;
                let mut current = shared.slots.get(&keeper).ok_or_else(|| unknown_keeper(keeper))?.write();
                if current.is_some() {
                    return Err(Anomaly::from_code(crate::errors::KEEPER_OPEN, "The in-process keeper is already running"));
                }
                *current = Some(Arc::new(shared.open_one(&member, media, skew)?));
                Ok(())
            }
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(sim) => sim.start(keeper, media, skew),
        }
    }

    #[cfg(any(test, feature = "sim"))]
    /// Simulates an abrupt power-loss crash of `keeper` on virtual-clock simulated keepers
    /// (`SimDisk::crash`: what the keeper's store had not synced is lost, deferred commit notes among
    /// it) and immediately restarts it from its disk under `skew`. Returns the number of changes the
    /// store had decided but not synced (or `0` for disk-backed keepers after a Retained stop/start).
    pub fn crash_unfsynced(&self, keeper: KeeperId, skew: Skew) -> Result<usize> {
        match &self.backend {
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(sim) => sim.crash_unfsynced(keeper, skew),
            KeeperBackend::Disk(_) => {
                let _ = self.stop(keeper);
                self.start(keeper, KeeperMedia::Retained, skew)?;
                Ok(0)
            }
        }
    }

    #[cfg(any(test, feature = "sim"))]
    /// Configures the `SimDiskFaults` profile applied to every simulated keeper's virtual disk.
    pub fn set_disk_faults(&self, faults: SimDiskFaults) {
        if let KeeperBackend::Simulated(sim) = &self.backend {
            sim.set_disk_faults(faults);
        }
    }

    #[cfg(any(test, feature = "sim"))]
    /// Enables or pauses `SimDisk` fault injection across all simulated keepers without resetting stats.
    pub fn set_disk_faults_enabled(&self, enabled: bool) {
        if let KeeperBackend::Simulated(sim) = &self.backend {
            sim.set_disk_faults_enabled(enabled);
        }
    }

    #[cfg(any(test, feature = "sim"))]
    /// Where the files of a simulated keeper hold `needle`, its write-ahead log and what it has not synced included.
    pub fn files_holding(&self, needle: &[u8]) -> Vec<String> {
        match &self.backend {
            KeeperBackend::Simulated(sim) => sim.files_holding(needle),
            KeeperBackend::Disk(_) => Vec::new(),
        }
    }

    #[cfg(any(test, feature = "sim"))]
    /// Simulated keepers remember from now on the bytes of every record they are asked to store ([`Self::appended`]).
    pub fn keep_appended(&self) {
        if let KeeperBackend::Simulated(sim) = &self.backend { sim.keep_appended(); }
    }

    #[cfg(any(test, feature = "sim"))]
    /// Every record that a simulated keeper was asked to store since [`Self::keep_appended`], whether or not it still has it.
    pub fn appended(&self) -> Vec<bytes::Bytes> {
        match &self.backend {
            KeeperBackend::Simulated(sim) => sim.appended(),
            KeeperBackend::Disk(_) => Vec::new(),
        }
    }

    #[cfg(any(test, feature = "sim"))]
    /// Returns aggregated [`SimDiskStats`] across all simulated keepers.
    pub fn disk_stats(&self) -> SimDiskStats {
        match &self.backend {
            KeeperBackend::Simulated(sim) => sim.disk_stats(),
            KeeperBackend::Disk(_) => SimDiskStats::default(),
        }
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    fn disk_shared(&self) -> Option<&Arc<SharedKeepers>> {
        match &self.backend {
            KeeperBackend::Disk(shared) => Some(shared),
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(_) => None,
        }
    }
}

/// Separate port-minting capability returned beside [`KeeperSet`] from [`in_process`] and held
/// privately inside `rtdb-host::MemoryMedia`.
#[derive(Clone)]
pub struct KeeperPorts {
    backend: KeeperBackend,
}

impl KeeperPorts {
    #[cfg(any(test, feature = "sim"))]
    /// Fork a quiescent simulated keeper set with independent effects at the same clock and entropy cursor.
    /// Drop all outstanding calls and advance waiters before taking the snapshot.
    pub fn fork_snapshot(&self, effects: &Effects) -> Result<(KeeperSet, Self)> {
        let KeeperBackend::Simulated(sim) = &self.backend else {
            return Err(Anomaly::from_code(crate::errors::KEEPER_MEDIA, "Snapshot requires simulated keepers"));
        };
        let backend = KeeperBackend::Simulated(sim.fork_snapshot(effects)?);
        Ok((KeeperSet { backend: backend.clone() }, Self { backend }))
    }

    pub fn verifier(&self) -> Arc<dyn EvidenceVerifier> {
        match &self.backend {
            KeeperBackend::Disk(shared) => shared.verifier.clone(),
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(sim) => sim.verifier(),
        }
    }

    pub fn members(&self) -> Vec<Member> {
        match &self.backend {
            KeeperBackend::Disk(shared) => shared.members(),
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(sim) => sim.members(),
        }
    }

    /// Builds one process's [`KeeperBoundary`] over this in-process keeper set.
    pub fn boundary(&self, key: KeyDigest, node: NodeId, pool: PoolId) -> KeeperBoundary {
        match &self.backend {
            KeeperBackend::Disk(shared) => {
                let port: Arc<dyn KeeperPort> = Arc::new(InProcessKeeperPort {
                    shared: Arc::clone(shared),
                    caller: Caller {
                        key,
                        node,
                        cluster: shared.cluster.clone(),
                        role: Role::Writer(log_address::group_id(&pool)),
                    },
                });
                // A snapshot, as a placement learns stores from hints it last read: a keeper started over `Fresh` media
                // after this joins no segment this boundary places until the boundary is rebuilt.
                KeeperBoundary::standard(port, Placement::Static(shared.members()))
            }
            #[cfg(any(test, feature = "sim"))]
            KeeperBackend::Simulated(sim) => sim.boundary(key, node, pool),
        }
    }
}

struct InProcessKeeperPort {
    shared: Arc<SharedKeepers>,
    caller: Caller,
}

impl KeeperPort for InProcessKeeperPort {
    fn key(&self) -> KeyDigest {
        self.caller.key
    }

    fn node(&self) -> NodeId {
        self.caller.node
    }

    fn sign(&self, kind: SignKind, bytes: &[u8]) -> io::Result<IdentitySignature> {
        let group = self.caller.group()
            .ok_or_else(|| io::Error::other("an in-process keeper port has no owner group"))?;
        let identity = serde_json::to_vec(&WriterIdentity {
            key: self.caller.key,
            node: self.caller.node.0,
            cluster: self.caller.cluster.as_str().to_owned(),
            scope: group.scope.as_str().to_owned(),
            group: group.group.as_str().to_owned(),
        }).map_err(io::Error::other)?;
        let signature = self.shared.writer_authority.sign(kind, &scoped_message(&identity, bytes));
        IdentitySignature::new(vec![identity], ED25519, signature.to_vec())
    }

    fn call_member<'a>(
        &'a self,
        member: &Member,
        request: SegRequest,
        _progress: &'a logkeeper::ReplyProgress,
    ) -> BoxFuture<'a, std::result::Result<SegReply, PortError>> {
        // The keeper and its certified zone route the call; the keeper itself judges the store a request names.
        if !self.shared.verifier.routes(member) {
            return Box::pin(async { Err(PortError::Unreachable) });
        }
        self.call(member.keeper, request)
    }

    /// A held request ([`SegRequest::hold_bound`]) is held as a keeper connection holds it: decided, then
    /// decided again on each of the store's wake-ups until its bound runs out, when it is decided without waiting.
    /// Nothing polls, and dropping the call drops the wake-up.
    fn call(
        &self,
        keeper: KeeperId,
        request: SegRequest,
    ) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        Box::pin(async move {
            let call = KeeperCall::admit(&self.shared, keeper)?;
            let Some(bound) = request.hold_bound() else {
                let caller = self.caller.clone();
                return match request {
                    SegRequest::Witness { .. } | SegRequest::Query { .. } | SegRequest::Read { .. }
                    | SegRequest::Describe { .. } | SegRequest::PlainBatch { .. } => {
                        call.decide(|store| store.step(&caller, request))
                    }
                    SegRequest::Append { .. } | SegRequest::Beacon { .. } | SegRequest::Stamp { .. }
                    | SegRequest::Fence { .. } | SegRequest::Repair { .. } | SegRequest::Genesis { .. }
                    | SegRequest::Drop { .. } | SegRequest::Absence { .. } | SegRequest::Owner(_) => {
                        call.blocking(move |store| store.step(&caller, request)).await
                    }
                };
            };
            if let SegRequest::Drop { segment } = request {
                return self.drop_segment(call, segment).await;
            }
            let clock = self.shared.monotonic.as_ref();
            let deadline = clock.now().saturating_add(bound);
            while clock.now() < deadline {
                let asked = request.clone();
                match call.decide(|store| store.hold(&self.caller, asked))? {
                    Held::Answer(reply) => return Ok(reply),
                    // Only a drop waits for a key, and `drop_segment` answered every drop.
                    Held::Key(_) => return Err(PortError::Unreachable),
                    Held::Wait(wake) => {
                        tokio::select! {
                            biased;
                            () = clock.sleep_until(deadline) => break,
                            _ = wake => {}
                        }
                    }
                }
            }
            call.decide(|store| store.step(&self.caller, request))
        })
    }
}

impl InProcessKeeperPort {
    /// A drop as a keeper connection serves it: the store decides, and names the key that it needs to read first.
    ///
    /// The store signs that the records left its files only after its next checkpoint, up to 30 seconds later, and answers
    /// `Erasing` until then. A test has the store take that checkpoint and asks it again. A database in memory passes
    /// `Erasing` on, and its collector asks again later.
    async fn drop_segment(&self, call: KeeperCall, segment: SegmentId) -> std::result::Result<SegReply, PortError> {
        let answer = self.ask_drop(call.clone(), segment).await?;
        #[cfg(any(test, feature = "sim", feature = "test-fixtures"))]
        if matches!(answer, SegReply::Refused(SegRefusal::Erasing)) {
            call.clone().blocking(|store| store.segments.take_checkpoint()).await?;
            return self.ask_drop(call, segment).await;
        }
        Ok(answer)
    }

    async fn ask_drop(&self, call: KeeperCall, segment: SegmentId) -> std::result::Result<SegReply, PortError> {
        let caller = self.caller.clone();
        let request = SegRequest::Drop { segment };
        let name = match call.clone().blocking(move |store| store.hold(&caller, request)).await? {
            Held::Answer(reply) => return Ok(reply),
            Held::Key(name) => name,
            // A drop waits for nothing but its key.
            Held::Wait(_) => return Err(PortError::Unreachable),
        };
        let Some(key) = self.shared.keys.retired(name).await else {
            return Ok(SegReply::Refused(SegRefusal::KeyNotRetired));
        };
        let caller = self.caller.clone();
        call.blocking(move |store| store.drop_retired(&caller, key)).await
    }
}

/// Passive admission for one keeper incarnation. A queued call does not keep a stopped store open.
#[derive(Clone)]
struct KeeperCall {
    shared: Arc<SharedKeepers>,
    keeper: KeeperId,
    incarnation: Weak<KeeperStore>,
}

impl KeeperCall {
    fn admit(shared: &Arc<SharedKeepers>, keeper: KeeperId) -> std::result::Result<Self, PortError> {
        let slot = shared.slots.get(&keeper).ok_or(PortError::Unreachable)?.read();
        let incarnation = Arc::downgrade(slot.as_ref().ok_or(PortError::Unreachable)?);
        Ok(Self { shared: Arc::clone(shared), keeper, incarnation })
    }

    fn decide<T>(&self, decision: impl FnOnce(&KeeperStore) -> io::Result<T>) -> std::result::Result<T, PortError> {
        let slot = self.shared.slots.get(&self.keeper).ok_or(PortError::Unreachable)?.read();
        let store = slot.as_ref().filter(|store| Weak::ptr_eq(&Arc::downgrade(store), &self.incarnation))
            .ok_or(PortError::Unreachable)?;
        decision(store).map_err(|_| PortError::Unreachable)
    }

    async fn blocking<T: Send + 'static>(
        self, decision: impl FnOnce(&KeeperStore) -> io::Result<T> + Send + 'static,
    ) -> std::result::Result<T, PortError> {
        let runtime = Arc::clone(&self.shared.monotonic);
        logkeeper_effects::run_offloaded(runtime.as_ref(), move || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.decide(decision)))
        }).await.map_err(|_| PortError::Unreachable)?
    }
}

/// Opens an in-process Logkeeper keeper set with `keeper_count` keepers spread round-robin across
/// `zone_count` zones, starting every keeper at [`Skew::NONE`] on `wall` (Pass O §3.2, X9-v).
pub fn in_process(
    scratch_parent: &std::path::Path,
    cell: CellName,
    keeper_count: usize,
    zone_count: usize,
    quiet_ms: u64,
    effects: &Effects,
) -> Result<(KeeperSet, KeeperPorts)> {
    in_process_with_clock_bounds(
        scratch_parent, cell,
        keeper_count,
        zone_count,
        quiet_ms,
        logkeeper_contract::ClockBounds::DEFAULT,
        effects,
    )
}

/// [`in_process`] with explicit X-7 [`logkeeper_contract::ClockBounds`] on every in-process keeper.
pub fn in_process_with_clock_bounds(
    scratch_parent: &std::path::Path,
    cell: CellName,
    keeper_count: usize,
    zone_count: usize,
    quiet_ms: u64,
    clock_bounds: logkeeper_contract::ClockBounds,
    effects: &Effects,
) -> Result<(KeeperSet, KeeperPorts)> {
    open_keepers(scratch_parent, cell, keeper_count, zone_count, quiet_ms, clock_bounds, Arc::clone(effects.wall()), Arc::clone(effects.monotonic()), effects.entropy().clone(), |_| {
        let mut seed = [0; 32];
        effects.entropy().fill_bytes(&mut seed).map_err(|_| rtdb_value::errors::entropy_failed())?;
        let signer = Signer::from_seed(&seed);
        seed.fill(0);
        Ok(signer)
    })
}

#[cfg(any(test, feature = "sim"))]
/// Opens a pure virtual-clock, zero-thread, single-task deterministic in-process keeper set
/// over Logkeeper's production keeper store ([`logkeeper_keeper::SimKeeperStore`]) on one calm
/// [`logkeeper_keeper::SimDisk`] per keeper, driven
/// solely by `effects`'s monotonic clock, wall clock, and seeded entropy.
pub fn in_process_simulated(
    cell: CellName,
    keeper_count: usize,
    zone_count: usize,
    quiet_ms: u64,
    clock_bounds: logkeeper_contract::ClockBounds,
    effects: &Effects,
) -> Result<(KeeperSet, KeeperPorts)> {
    let sim = SimulatedKeepers::open_with_effects(
        cell,
        keeper_count,
        zone_count,
        quiet_ms,
        clock_bounds,
        effects,
    )?;
    Ok((
        KeeperSet {
            backend: KeeperBackend::Simulated(Arc::clone(&sim)),
        },
        KeeperPorts {
            backend: KeeperBackend::Simulated(sim),
        },
    ))
}

fn open_keepers(
    scratch_parent: &std::path::Path,
    cell: CellName,
    keeper_count: usize,
    zone_count: usize,
    quiet_ms: u64,
    clock_bounds: logkeeper_contract::ClockBounds,
    wall: Arc<dyn WallClock>,
    monotonic: Arc<dyn Monotonic>,
    entropy: Arc<dyn Entropy>,
    mut signer_for: impl FnMut(KeeperId) -> Result<Signer>,
) -> Result<(KeeperSet, KeeperPorts)> {
    if keeper_count == 0 || zone_count == 0 {
        return Err(Anomaly::from_code(crate::errors::INVALID_KEEPERS, "In-process keeper set requires at least one keeper and one zone"));
    }
    let root_guard = LocalDirectory::create_in(scratch_parent).map_err(|err| {
        Anomaly::from_code(crate::errors::KEEPER_MEDIA, format!("Could not create keeper tempdir: {err}"))
    })?;
    let root = root_guard.path().to_path_buf();
    let mut members = Vec::with_capacity(keeper_count);
    for idx in 0..keeper_count {
        let keeper = KeeperId(idx as u128 + 1);
        let zone_idx = (idx % zone_count) + 1;
        let zone = Zone::new(format!("euw1-az{zone_idx}"))
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_KEEPERS, "Invalid in-process zone name"))?;
        // Generation 0: each keeper's first store is drawn from it when `open_one` creates it below.
        members.push(Member { keeper, zone, store: StoreIncarnation::volatile(keeper) });
    }
    let signers: BTreeMap<_, _> = members.iter().map(|member| {
        let keeper = member.keeper;
        Ok((keeper, Arc::new(KeeperSigningKey { keeper, signer: signer_for(keeper)? })))
    }).collect::<Result<_>>()?;
    let writer_authority = signer_for(KeeperId(0))?;
    let verifier: Arc<KeeperPublicKeys> = Arc::new(KeeperPublicKeys {
        keepers: members.iter()
            .map(|member| {
                let signer = signers.get(&member.keeper).ok_or_else(|| unknown_keeper(member.keeper))?;
                Ok((member.keeper, (signer.signer.public_key(), member.zone.clone())))
            })
            .collect::<Result<_>>()?,
        writer_authority: writer_authority.public_key(),
    });
    let mut shared = SharedKeepers {
        _root_guard: root_guard,
        root,
        cluster: log_address::cluster(&cell),
        quiet_ms,
        clock_bounds,
        members: RwLock::new(members),
        signers,
        writer_authority,
        verifier,
        wall,
        monotonic,
        entropy,
        keys: KeyReads::default(),
        slots: BTreeMap::new(),
    };
    for member in shared.members() {
        let store = shared.open_one(&member, KeeperMedia::Retained, Skew::NONE)?;
        shared.slots.insert(member.keeper, RwLock::new(Some(Arc::new(store))));
    }
    let shared = Arc::new(shared);
    Ok((
        KeeperSet {
            backend: KeeperBackend::Disk(Arc::clone(&shared)),
        },
        KeeperPorts {
            backend: KeeperBackend::Disk(shared),
        },
    ))
}

#[cfg(any(test, feature = "test-fixtures"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::unreachable, clippy::indexing_slicing, reason = "Only simulations and tests link it.")]
mod fixture;
#[cfg(any(test, feature = "test-fixtures"))]
pub use fixture::{CutBeforeWrite, KeeperCell, WalSample, WalSyncTotals, file_key_copies, named};

#[cfg(test)]
mod held_read_tests {
    use std::time::Duration;

    use logkeeper_contract::{AdvanceStream, FeedKey, FeedKeyRange, MAX_ADVANCE_HOLD_MS};
    use logkeeper_proto::{OwnerHold, OwnerRequest, SegRefusal};
    use rtdb_domain::placement::Scope;

    use super::*;

    #[tokio::test]
    async fn a_keeper_waiting_on_durability_does_not_block_another_keeper_or_the_runtime() {
        let cell = named("cell", "pool").cell;
        let (keepers, _) = in_process(&std::env::temp_dir(), cell, 3, 3, 1_000, &rtdb_effects::system::effects()).unwrap();
        let members = keepers.members();
        let shared = keepers.disk_shared().unwrap();
        let first = KeeperCall::admit(shared, members[0].keeper).unwrap();
        let second = KeeperCall::admit(shared, members[1].keeper).unwrap();
        let runtime = std::thread::current().id();
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let first = tokio::spawn(first.blocking(move |_| {
            assert_ne!(runtime, std::thread::current().id());
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        }));
        waiting.await.unwrap();
        second.blocking(move |_| {
            release.send(()).unwrap();
            Ok(())
        }).await.unwrap();
        first.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn an_admitted_call_cannot_cross_a_keeper_restart() {
        let cell = named("cell", "pool").cell;
        let (keepers, _) = in_process(&std::env::temp_dir(), cell, 1, 1, 1_000, &rtdb_effects::system::effects()).unwrap();
        let keeper = keepers.members()[0].keeper;
        let shared = keepers.disk_shared().unwrap();
        for media in [KeeperMedia::Retained, KeeperMedia::Fresh] {
            let old = KeeperCall::admit(shared, keeper).unwrap();
            assert!(keepers.start(keeper, media, Skew::NONE).is_err());
            assert!(keepers.stop(keeper));
            assert!(matches!(KeeperCall::admit(shared, keeper), Err(PortError::Unreachable)));
            keepers.start(keeper, media, Skew::NONE).unwrap();
            assert!(matches!(old.blocking(|_| Ok(())).await, Err(PortError::Unreachable)));
            KeeperCall::admit(shared, keeper).unwrap().blocking(|_| Ok(())).await.unwrap();
        }
    }

    #[test]
    fn a_keeper_over_fresh_media_is_a_new_store_and_over_retained_media_the_same_store() {
        let cell = named("cell", "pool").cell;
        let (keepers, _) = in_process(&std::env::temp_dir(), cell, 1, 1, 1_000, &rtdb_effects::system::effects()).unwrap();
        let first = keepers.members().remove(0);
        assert_ne!(first.store, StoreIncarnation::volatile(first.keeper));
        assert!(keepers.stop(first.keeper));
        keepers.start(first.keeper, KeeperMedia::Retained, Skew::NONE).unwrap();
        assert_eq!(keepers.members()[0].store, first.store);
        assert!(keepers.stop(first.keeper));
        keepers.start(first.keeper, KeeperMedia::Fresh, Skew::NONE).unwrap();
        let replaced = keepers.members().remove(0);
        assert_eq!((replaced.keeper, &replaced.zone), (first.keeper, &first.zone));
        assert_ne!(replaced.store, first.store);
    }

    /// The simulated backend runs the production keeper store, so a store over `Fresh` media is a new store as on
    /// the disk backend (it kept the old incarnation while it replayed its own event list), and a crash loses only
    /// what that store had not synced.
    #[test]
    fn a_simulated_keeper_over_fresh_media_is_a_new_store_and_a_crash_keeps_it() {
        let cell = named("cell", "pool").cell;
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let (keepers, _) = in_process_simulated(cell, 1, 1, 1_000, logkeeper_contract::ClockBounds::DEFAULT, &det.effects())
            .unwrap();
        let first = keepers.members().remove(0);
        let (idle, hit) = keepers.checkpoint_turn(&first, SimWalCut::AfterDirectorySync).unwrap();
        idle.unwrap();
        assert_eq!(hit, None);
        assert_eq!(keepers.crash_unfsynced(first.keeper, Skew::NONE).unwrap(), 0);
        assert_eq!(keepers.members()[0].store, first.store);
        assert!(keepers.stop(first.keeper));
        keepers.start(first.keeper, KeeperMedia::Retained, Skew::NONE).unwrap();
        assert_eq!(keepers.members()[0].store, first.store);
        assert!(keepers.stop(first.keeper));
        keepers.start(first.keeper, KeeperMedia::Fresh, Skew::NONE).unwrap();
        let replaced = keepers.members().remove(0);
        assert_eq!((replaced.keeper, &replaced.zone), (first.keeper, &first.zone));
        assert_ne!(replaced.store, first.store);
    }

    #[test]
    fn in_process_keepers_supply_availability_zone_ids_to_segment_placement() {
        let cell = named("cell", "pool").cell;
        let (_, ports) = in_process(&std::env::temp_dir(), cell, 6, 3, 1_000, &rtdb_effects::system::effects()).unwrap();
        let boundary = ports.boundary([1; 32], NodeId(1), named("cell", "pool").pool);
        let KeeperBoundary::Standard { placement: Placement::Static(members), .. } = boundary else {
            panic!("expected a static in-process roster");
        };
        let zones: Vec<_> = members.iter().map(|member| member.zone.as_str()).collect();
        assert_eq!(zones, ["euw1-az1", "euw1-az2", "euw1-az3", "euw1-az1", "euw1-az2", "euw1-az3"]);
    }

    #[test]
    fn keeper_evidence_is_scoped_to_the_cell_that_provisioned_its_key() {
        let cell = named("cell", "pool").cell;
        let (keepers, _) = in_process(&std::env::temp_dir(), cell.clone(), 1, 1, 1_000, &rtdb_effects::system::effects()).unwrap();
        let (separate, _) = in_process(&std::env::temp_dir(), cell, 1, 1, 1_000, &rtdb_effects::system::effects()).unwrap();
        let member = keepers.members().remove(0);
        let signature = keepers.disk_shared().unwrap().signers[&member.keeper].sign(SignKind::Witness, b"reading").unwrap();
        assert_eq!(keepers.verifier().now().verify_identity(member.keeper, 0, SignKind::Witness, b"reading", &signature), Some(member.zone));
        assert_eq!(separate.verifier().now().verify_identity(member.keeper, 0, SignKind::Witness, b"reading", &signature), None);
    }

    #[tokio::test]
    async fn a_member_call_refuses_a_legacy_zone_name() {
        let cell = named("cell", "pool").cell;
        let (keepers, ports) = in_process(&std::env::temp_dir(), cell.clone(), 1, 1, 1_000, &rtdb_effects::system::effects()).unwrap();
        let KeeperBoundary::Standard { port, .. } = ports.boundary([1; 32], NodeId(1), named("cell", "pool").pool) else {
            panic!("expected an in-process keeper port");
        };
        let member = keepers.members().remove(0);
        let request = SegRequest::Witness { cluster: log_address::cluster(&cell), nonce: [1; 32] };
        assert!(port.call_member(&member, request.clone(), &logkeeper::ReplyProgress::default()).await.is_ok());
        let legacy = Member { zone: Zone::new("eu-west-1a").unwrap(), ..member };
        assert!(matches!(port.call_member(&legacy, request, &logkeeper::ReplyProgress::default()).await, Err(PortError::Unreachable)));
    }

    fn held_position(scope: &Scope) -> SegRequest {
        let stream = AdvanceStream {
            group_ref: log_address::group_ref(scope),
            range: FeedKeyRange { start: FeedKey::new(vec![0]).unwrap(), end: None },
            birth: 1,
        };
        SegRequest::Owner(OwnerRequest::Tail {
            stream, epoch: 1, hold: Some(OwnerHold { generation: 1, seq: 0, bound_ms: MAX_ADVANCE_HOLD_MS }),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_read_the_keeper_cannot_hold_is_answered_at_once_not_at_its_bound() {
        let scope = named("cell", "pool");
        let (keepers, ports) = in_process(&std::env::temp_dir(), scope.cell.clone(), 3, 3, 1_000, &rtdb_effects::system::effects()).unwrap();
        let keeper = keepers.members()[0].keeper;
        let KeeperBoundary::Standard { port, .. } = ports.boundary([1; 32], NodeId(1), scope.pool.clone()) else {
            panic!("expected an in-process keeper port");
        };
        let started = tokio::time::Instant::now();
        let reply = port.call(keeper, held_position(&scope)).await.unwrap();
        assert!(matches!(reply, SegReply::Refused(SegRefusal::Busy | SegRefusal::NotFound | SegRefusal::NotInScope)), "{reply:?}");
        assert!(started.elapsed() < Duration::from_millis(u64::from(MAX_ADVANCE_HOLD_MS)), "an unowned stream is not held");
    }

    #[test]
    fn simulated_owner_reads_distinguish_missing_view_from_foreign_scope() {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        det.block_on(async {
        let scope = named("cell", "pool");
        let (keepers, ports) = in_process_simulated(
            scope.cell.clone(), 3, 3, 1_000, logkeeper_contract::ClockBounds::DEFAULT, &det.effects(),
        ).unwrap();
        let member = keepers.members().remove(0);
        let KeeperBoundary::Standard { port, .. } = ports.boundary([1; 32], NodeId(1), scope.pool.clone()) else {
            panic!("expected an in-process keeper port");
        };
        for (scope, refusal) in [(&scope, SegRefusal::Busy), (&named("foreign", "pool"), SegRefusal::NotInScope)] {
            let reply = port.call_member(&member, held_position(scope), &logkeeper::ReplyProgress::default()).await.unwrap();
            assert_eq!(reply, SegReply::Refused(refusal));
        }
        assert!(keepers.stop(member.keeper));
        keepers.start(member.keeper, KeeperMedia::Fresh, Skew::NONE).unwrap();
        assert!(keepers.checkpoint_turn(&member, SimWalCut::AfterDirectorySync).is_none());
        });
    }

    #[tokio::test]
    async fn a_held_read_on_a_stopped_keeper_is_unreachable() {
        let scope = named("cell", "pool");
        let (keepers, ports) = in_process(&std::env::temp_dir(), scope.cell.clone(), 3, 3, 1_000, &rtdb_effects::system::effects()).unwrap();
        let keeper = keepers.members()[0].keeper;
        let KeeperBoundary::Standard { port, .. } = ports.boundary([1; 32], NodeId(1), scope.pool.clone()) else {
            panic!("expected an in-process keeper port");
        };
        assert!(keepers.stop(keeper));
        assert_eq!(port.call(keeper, held_position(&scope)).await, Err(PortError::Unreachable));
    }
}
