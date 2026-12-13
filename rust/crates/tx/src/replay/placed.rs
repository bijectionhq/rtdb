//! Multiplexed replay admission and retained placement coordinates.

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{ContinuingRecord as Record, shard::ShardRecord};
use rtdb_history::frame_header::FrameStream;
use rtdb_log::segment_log::Entry;
use rtdb_value::{coord::Version, error::Result};

use super::{Committed, Receipt, SHARD_FRAME_STALE};

impl Committed {
    /// Reads the log as home's log of a database of shards (SHARD-v2 §2): a node runs this only for a database
    /// configured with more than one shard. Every frame's version is then read from its own header, and a frame of
    /// another stream is refused ([`SHARD_FRAME_STALE`]). Called before any frame is applied; at N = 1 nothing calls it
    /// and every frame stays at the stream's one offset.
    pub fn read_sharded(&mut self) {
        self.sharded = true;
    }

    /// Reads the log as home's log of a database of shards when the state it opened from is one (SHARD-v1 §8): its root
    /// lists other shards' roots, or its placement map names a shard's own database. A root of one stream leaves the
    /// replay aligned, as it always was.
    pub fn read_sharded_if_placed(&mut self) {
        let head = self.transactions.head();
        if !head.catalog().shard_roots().is_empty() || head.meta.shard_placement().own_streams().next().is_some() {
            self.read_sharded();
        }
    }

    /// Turns an aligned home replay into one of a database of shards, at the first frame only such a log holds
    /// (SHARD-v1 §0, §9): a split's `Place` or `Adopted`, a cross-shard record, or one of `Prepare`,
    /// `Stream` or `Mark`. A replay that opened on the log before its database ran shards, a follower's or a
    /// writer's catching up, meets them in its tail. Every frame applied so far sat at the one aligned offset, so each
    /// is recorded on home's stream at the version that offset gave it, and the replay goes on as one opened over a
    /// database of shards would.
    pub fn begin_sharded(&mut self) -> Result<()> {
        let count = u64::try_from(self.records.len()).unwrap_or(u64::MAX);
        let first = self.head.0.saturating_add(1).saturating_sub(count).max(1);
        let stream = self.stream;
        for at in first..=self.head.0 {
            self.home.push_frame(Lsn(at), &stream)?;
        }
        self.read_sharded();
        Ok(())
    }

    /// The retained Control stream's last address for a writer on the same seat.
    pub fn control_tail(&self) -> Option<(Version, u32)> { self.control.last().map(|(_, address)| *address) }
}

/// The database-wide replay operations supplied by the selected placed runtime.
#[async_trait::async_trait]
pub trait PlacedReplay: Send + Sync {
    fn receipt_replay(&self) -> &'static dyn crate::transact::ReceiptReplay;
    fn only_placed(&self, entry: &Entry<Record>) -> bool;
    fn begin(&self, prefix: &mut Committed, entry: &Entry<Record>) -> Result<()>;
    fn admit<'a>(&self, prefix: &Committed, lsn: Lsn, entry: &'a Entry<Record>) -> Result<Option<&'a ShardRecord>>;
    async fn compose_adopted(&self, prefix: &mut Committed, lsn: Lsn, entry: &Entry<Record>) -> Result<()>;
    async fn prepare_share(&self, prefix: &mut Committed, lsn: Lsn, entry: &Entry<Record>) -> Result<()>;
    fn fold_control(&self, prefix: &mut Committed, record: &ShardRecord, version: Version) -> Result<()>;
    async fn fold(&self, prefix: &mut Committed, record: &Record, frame_version: Version) -> Result<Option<Receipt>>;
}
