//! A coordinator's reads of participants that run on other machines (SHARD-v2 §4 X2, R4).
//!
//! In process a coordinator reads each participant's running writer ([`PeerReads`] over [`ShardReader`]). A participant
//! on another machine has no writer here and listens on nothing, so the coordinator reads it as a follower does, through
//! its database and the object store, not through a call to it:
//!
//! 1. [`DatabaseHeads`] opens the participant's own Logkeeper database read-only ([`ShardDatabases::reader`]) at its
//!    durable end, takes the newest root home's root of roots lists for it from home's followed head, and folds the
//!    frames of its stream above that root, with home's global records over the same versions;
//! 2. [`RemotePeers`] publishes that head as the participant's [`ShardReader`], so [`PeerReads::peer`] answers it like a
//!    local writer's, and the coordinator's read at `v - 1` reads it plus the frames home forwards above it;
//! 3. whether the participant is complete through `v - 1`, the X2 durable-prefix answer, is home's alone
//!    ([`RemotePeers::answers`]): home's Mark names the last version each shard owes, and its ledger holds a frame landed
//!    only after its append was durable.
//!
//! A head older than the participant's durable end costs a longer forwarded list and no safety: the coordinator folds
//! every frame above the head home forwards, exactly through `v - 1`.

use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{catalog::ShardRoot, head::HeadState};
use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_tx::transact::TransactState;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}};

use crate::owner::reads::exact::fold_exact;
use crate::owner::home::log::HomeLog;
use crate::multi::own::own_log::{ShardDatabases, own_tail};
use crate::owner::reads::fresh::{ShardReader, monitor::ShardProgress};
use crate::multi::topology::{StreamTail, global_records};
use crate::{PeerReads, ShardPort};

/// A participant's state as the follower read path builds it.
#[derive(Clone)]
pub struct ParticipantHead {
    pub head: HeadState,
    /// The last version of the participant's own stream the head holds, its root's frontier where it holds none above it.
    pub applied: Version,
    /// The epoch the participant's shard holds in home's placement map.
    pub epoch: u64,
    /// What the participant's durable stream and listed root show adopted (SHARD-v2 R63).
    pub adoption: Adoption,
}

/// The `Place` adoptions a participant's durable state shows: the `Adopted` records of its stream tail, and the frontier
/// of its newest listed root, below which every `Place` was adopted before that root was written.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Adoption {
    pub places: std::collections::BTreeSet<Version>,
    pub rooted: Version,
}

/// Where a coordinator on another machine gets a participant's state at its durable end.
#[async_trait::async_trait]
pub trait ParticipantHeads: Send + Sync {
    async fn durable_head(&self, shard: ShardId) -> Result<ParticipantHead>;
}

/// Home as the follower read path sees it: the head of the followed home, whose root of roots lists each shard's newest
/// root, and a read seat on home's log for its global records.
#[async_trait::async_trait]
pub trait HomeView: Send + Sync {
    async fn view(&self) -> Result<(HeadState, Arc<dyn StreamTail>)>;
}

/// [`ParticipantHeads`] over each participant's own Logkeeper database and home's followed head.
pub struct DatabaseHeads {
    databases: Arc<dyn ShardDatabases>,
    home: Arc<dyn HomeView>,
    memory: Arc<MemoryBudget>,
    buffers: Arc<BufferPool>,
}

impl DatabaseHeads {
    pub fn new(databases: Arc<dyn ShardDatabases>, home: Arc<dyn HomeView>, memory: Arc<MemoryBudget>, buffers: Arc<BufferPool>) -> Self {
        Self { databases, home, memory, buffers }
    }
}

/// `shard`'s state through `limit`, as a follower builds it: the head of the root `listed` in `home`, plus the frames of
/// the shard's stream above that root's frontier read from `log`, folded with home's global records over the same
/// versions read from `home_tail`. Answers the head and the last version it holds (the root's frontier where no frame
/// lies above it). The one read of a participant that [`DatabaseHeads`] and a merge driven from home share.
pub(crate) async fn fold_participant(
    home: &HeadState, home_tail: &dyn StreamTail, log: &dyn HomeLog, shard: ShardId, listed: &ShardRoot, limit: Version,
    memory: &Arc<MemoryBudget>, buffers: &Arc<BufferPool>,
) -> Result<(HeadState, Version, Adoption)> {
    let head = home.shard_root_head(listed).await?;
    let head = rtdb_tx::typed::derive::TypedProjections.restore_owner_total_clearance(&head, buffers, memory, shard).await?;
    let frames = own_tail(log, shard, listed.frontier, limit).await?;
    let adoption = Adoption {
        places: frames.iter().filter_map(|frame| match &frame.record {
            Record::Shard(ShardRecord::Adopted { place, .. } | ShardRecord::AdoptedRoots { place, .. }) => Some(Version(*place)),
            _ => None,
        }).collect(),
        rooted: listed.frontier,
    };
    let through = frames.last().map_or(listed.frontier, |frame| frame.version.max(listed.frontier));
    let globals = global_records(home_tail, listed.frontier, through).await?;
    let mut state = TransactState::new(head, Arc::clone(memory));
    fold_exact(&mut state, buffers, &frames, &globals, through, shard).await?;
    Ok((state.head().clone(), through, adoption))
}

#[async_trait::async_trait]
impl ParticipantHeads for DatabaseHeads {
    async fn durable_head(&self, shard: ShardId) -> Result<ParticipantHead> {
        let (home, home_tail) = self.home.view().await?;
        let placement = home.meta.shard_placement();
        let stream = placement.stream_of(shard)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A placed shard's stream lives in a database of its own"))?;
        let epoch = placement.epoch(shard).unwrap_or(0);
        let listed = home.catalog().shard_roots().iter().find(|root| root.shard == shard)
            .ok_or_else(|| Anomaly::from_code(crate::errors::SHARD_EXACT_ROOT_MISSING, "Home lists no root for the participant yet"))?;
        // The participant's database through a seat that appends nothing, at its durable end.
        let log = self.databases.reader(stream.database()).await?;
        let (head, applied, adoption) = fold_participant(
            &home, home_tail.as_ref(), log.as_ref(), shard, listed, Version(u64::MAX), &self.memory, &self.buffers,
        ).await?;
        Ok(ParticipantHead { head, applied, epoch, adoption })
    }
}

/// The participants a coordinator reads that run elsewhere ([`PeerReads`]).
pub struct RemotePeers {
    home_epoch: WriterEpoch,
    /// The port the coordinator reaches home by: its Mark and its completeness answer.
    port: Arc<dyn ShardPort>,
    heads: Arc<dyn ParticipantHeads>,
    readers: Mutex<BTreeMap<ShardId, (ShardReader, Arc<ShardProgress>)>>,
}

impl RemotePeers {
    pub fn new(home_epoch: WriterEpoch, port: Arc<dyn ShardPort>, heads: Arc<dyn ParticipantHeads>) -> Self {
        Self { home_epoch, port, heads, readers: Mutex::new(BTreeMap::new()) }
    }

    /// Reads `shard`'s durable head and publishes it as the participant's read side, which [`PeerReads::peer`] answers
    /// from now on. Called before a coordinator reads the participant, and again whenever its head should move on.
    pub async fn refresh(&self, shard: ShardId) -> Result<()> {
        let read = self.heads.durable_head(shard).await?;
        let existing = self.readers.lock().unwrap_or_else(|error| error.into_inner()).get(&shard).map(|(_, progress)| Arc::clone(progress));
        let progress = match existing {
            Some(progress) => {
                progress.hold_epoch(read.epoch);
                progress
            }
            None => {
                let progress = ShardProgress::remote(read.applied, read.epoch);
                let reader = ShardReader::new(shard, self.home_epoch, Arc::clone(&self.port), Arc::clone(&progress));
                self.readers.lock().unwrap_or_else(|error| error.into_inner()).insert(shard, (reader, Arc::clone(&progress)));
                progress
            }
        };
        progress.publish(&read.head, read.applied);
        for place in &read.adoption.places {
            progress.note_adopted(*place);
        }
        progress.note_rooted(read.adoption.rooted);
        Ok(())
    }

    /// X2: whether `shard` is complete through `v`, which a coordinator needs before it reads the participant at `v`. It
    /// is home's answer, taken after home's Mark through `v` is durable: no frame the participant owes at or below `v` is
    /// unwritten, so its durable stream holds all it will hold there.
    pub async fn answers(&self, shard: ShardId, v: Version) -> Result<bool> { answers(self.port.as_ref(), shard, v).await }
}

/// X2 (SHARD-v2 §4): whether `shard` is complete through `v`, as home answers it once home's Mark through `v` is durable.
/// The one path a coordinator takes to ask it, for a participant in process or on another machine
/// ([`RemotePeers::answers`], and a cross-shard decision's read of a participant).
pub async fn answers(port: &dyn ShardPort, shard: ShardId, v: Version) -> Result<bool> {
    port.mark(v, None).await?;
    port.completeness(shard, v).await
}

impl PeerReads for RemotePeers {
    fn peer(&self, shard: ShardId) -> Option<ShardReader> {
        self.readers.lock().unwrap_or_else(|error| error.into_inner()).get(&shard).map(|(reader, _)| reader.clone())
    }
}
