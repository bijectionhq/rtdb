//! In-process Logkeeper keeper set (`KeeperSet`) with lifecycle ONLY (`stop`, `start` over
//! `Retained` or `Fresh` media with constant `Skew`) and separate private-to-`MemoryMedia`
//! [`KeeperPorts`] handle (Pass O §2, §3.2, N7, N10(c), X9, X9-v).

use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use logkeeper::{KeeperPort, PortError};
use logkeeper_contract::{
    BoxFuture, Caller, CellId, IdentityVerifier, KeeperId, KeyDigest, Member, NodeId, PoolId,
    Scope, Zone,
};
use logkeeper_keeper::{KeeperIdentity, SegmentStore, StoreSettings};
use logkeeper_proto::{SegReply, SegRequest};
use logkeeper_testkit::TestIdentities;
use parking_lot::Mutex;
use rtdb_effects::{Skew, Skewed, WallClock};
use rtdb_value::error::{Anomaly, Result};
use tempfile::TempDir;

use crate::keeper::{KeeperBoundary, Placement};

/// Whether a restarted keeper reopens its persisted media or boots empty under the same identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeeperMedia {
    Retained,
    Fresh,
}

struct SharedKeepers {
    _root_guard: TempDir,
    root: PathBuf,
    cell: CellId,
    quiet_ms: u64,
    members: Vec<Member>,
    identities: Arc<TestIdentities>,
    wall: Arc<dyn WallClock>,
    slots: Mutex<HashMap<KeeperId, Option<SegmentStore>>>,
}

impl SharedKeepers {
    fn open_one(&self, member: &Member, media: KeeperMedia, skew: Skew) -> Result<SegmentStore> {
        let dir = self.root.join(member.keeper.0.to_string());
        if media == KeeperMedia::Fresh && dir.exists() {
            fs::remove_dir_all(&dir).map_err(|err| {
                Anomaly::fault(
                    "rtdb.log/keeper-media",
                    format!("Could not wipe keeper {} media: {err}", member.keeper.0),
                )
            })?;
        }
        fs::create_dir_all(&dir).map_err(|err| {
            Anomaly::fault(
                "rtdb.log/keeper-media",
                format!("Could not create keeper {} media dir: {err}", member.keeper.0),
            )
        })?;
        open_segment_store(
            &dir,
            member,
            &self.cell,
            self.quiet_ms,
            &self.identities,
            Arc::clone(&self.wall),
            skew,
        )
    }
}

fn open_segment_store(
    dir: &Path,
    member: &Member,
    cell: &CellId,
    quiet_ms: u64,
    identities: &Arc<TestIdentities>,
    wall: Arc<dyn WallClock>,
    skew: Skew,
) -> Result<SegmentStore> {
    let identity = KeeperIdentity::signed(
        member.zone.clone(),
        Some(cell.clone()),
        Arc::new(identities.issue(member.keeper)),
        Arc::clone(identities),
    );
    let settings = StoreSettings::new(identity, quiet_ms);
    let clock = Skewed::new(wall, skew);
    SegmentStore::open_with_clock(dir, settings, Arc::new(move || clock.now().as_micros())).map_err(
        |err| {
            Anomaly::fault(
                "rtdb.log/keeper-open",
                format!("Could not open in-process keeper {}: {err}", member.keeper.0),
            )
        },
    )
}

/// Lifecycle-only Monitor Object over Logkeeper's in-process keepers (Pass O §2, X9-v).
///
/// Deliberately exposes NO method returning a [`KeeperPort`] or [`KeeperBoundary`], so test
/// support (`CellMedia::keepers()`) can never leak an undecorated port handle.
pub struct KeeperSet {
    shared: Arc<SharedKeepers>,
}

impl KeeperSet {
    pub fn members(&self) -> Vec<Member> {
        self.shared.members.clone()
    }

    pub fn verifier(&self) -> Arc<dyn IdentityVerifier> {
        Arc::clone(&self.shared.identities) as Arc<dyn IdentityVerifier>
    }

    /// Stops `keeper`, dropping its running store while keeping its media directory intact.
    /// Returns `true` if `keeper` was running.
    pub fn stop(&self, keeper: KeeperId) -> bool {
        self.shared
            .slots
            .lock()
            .get_mut(&keeper)
            .and_then(Option::take)
            .is_some()
    }

    /// Starts `keeper` over `Retained` or `Fresh` media under the same identity, anchoring a
    /// fresh constant `Skew` against this keeper set's `Effects` wall clock (X9-v).
    /// Takes no `WallClock`.
    pub fn start(&self, keeper: KeeperId, media: KeeperMedia, skew: Skew) -> Result<()> {
        let member = self
            .shared
            .members
            .iter()
            .find(|m| m.keeper == keeper)
            .cloned()
            .ok_or_else(|| {
                Anomaly::incorrect(
                    "rtdb.log/unknown-keeper",
                    format!("Unknown in-process keeper {}", keeper.0),
                )
            })?;
        let store = self.shared.open_one(&member, media, skew)?;
        self.shared.slots.lock().insert(keeper, Some(store));
        Ok(())
    }
}

/// Separate port-minting capability returned beside [`KeeperSet`] from [`in_process`] and held
/// privately inside `rtdb-host::MemoryMedia`.
#[derive(Clone)]
pub struct KeeperPorts {
    shared: Arc<SharedKeepers>,
}

impl KeeperPorts {
    pub fn verifier(&self) -> Arc<dyn IdentityVerifier> {
        Arc::clone(&self.shared.identities) as Arc<dyn IdentityVerifier>
    }

    pub fn members(&self) -> Vec<Member> {
        self.shared.members.clone()
    }

    /// Builds one process's [`KeeperBoundary`] over this in-process keeper set.
    pub fn boundary(&self, key: KeyDigest, node: NodeId, pool: PoolId) -> KeeperBoundary {
        let port: Arc<dyn KeeperPort> = Arc::new(InProcessKeeperPort {
            shared: Arc::clone(&self.shared),
            caller: Caller {
                key,
                node,
                scope: Scope {
                    cell: self.shared.cell.clone(),
                    pool,
                },
            },
        });
        KeeperBoundary::new(port, Placement::Static(self.shared.members.clone()))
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

    fn call(
        &self,
        keeper: KeeperId,
        request: SegRequest,
    ) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        Box::pin(async move {
            let slots = self.shared.slots.lock();
            let store = slots
                .get(&keeper)
                .and_then(Option::as_ref)
                .ok_or(PortError::Unreachable)?;
            store
                .step(&self.caller, request)
                .map_err(|_| PortError::Unreachable)
        })
    }
}

/// Opens an in-process Logkeeper keeper set with `keeper_count` keepers spread round-robin across
/// `zone_count` zones, starting every keeper at [`Skew::NONE`] on `wall` (Pass O §3.2, X9-v).
pub fn in_process(
    cell: CellId,
    keeper_count: usize,
    zone_count: usize,
    quiet_ms: u64,
    wall: Arc<dyn WallClock>,
) -> Result<(KeeperSet, KeeperPorts)> {
    if keeper_count == 0 || zone_count == 0 {
        return Err(Anomaly::incorrect(
            "rtdb.log/invalid-keepers",
            "In-process keeper set requires at least one keeper and one zone",
        ));
    }
    let root_guard = tempfile::tempdir().map_err(|err| {
        Anomaly::fault(
            "rtdb.log/keeper-media",
            format!("Could not create keeper tempdir: {err}"),
        )
    })?;
    let root = root_guard.path().to_path_buf();
    let identities = Arc::new(TestIdentities::new());
    let mut members = Vec::with_capacity(keeper_count);
    for idx in 0..keeper_count {
        let keeper = KeeperId(u64::try_from(idx + 1).expect("keeper index fits u64"));
        let zone_idx = (idx % zone_count) + 1;
        let zone = Zone::new(format!("zone-{zone_idx}")).expect("valid zone name");
        members.push(Member { keeper, zone });
    }
    let mut slots = HashMap::with_capacity(keeper_count);
    for member in &members {
        let dir = root.join(member.keeper.0.to_string());
        fs::create_dir_all(&dir).map_err(|err| {
            Anomaly::fault(
                "rtdb.log/keeper-media",
                format!("Could not create keeper dir: {err}"),
            )
        })?;
        let store = open_segment_store(
            &dir,
            member,
            &cell,
            quiet_ms,
            &identities,
            Arc::clone(&wall),
            Skew::NONE,
        )?;
        slots.insert(member.keeper, Some(store));
    }
    let shared = Arc::new(SharedKeepers {
        _root_guard: root_guard,
        root,
        cell,
        quiet_ms,
        members,
        identities,
        wall,
        slots: Mutex::new(slots),
    });
    Ok((
        KeeperSet {
            shared: Arc::clone(&shared),
        },
        KeeperPorts { shared },
    ))
}
