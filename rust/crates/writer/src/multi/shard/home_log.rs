//! Home's log in stage 1 (SHARD-v1 §0, §3 step 5): one Logkeeper log that home appends for every shard in arrival
//! order, each frame carrying its stream, its epochs and its version as a signed offset from its own log position
//! (§11 F2).

use std::sync::Mutex;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::Record;
use rtdb_log::frame_header::{FrameCoordinates, FrameStream};
use rtdb_value::{error::{Anomaly, Result}, position::Version};
use sha2::{Digest, Sha256};

/// A frame as home appends it: its coordinates on the version line, and its record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoggedFrame {
    pub coordinates: FrameCoordinates,
    pub record: Record,
}

impl LoggedFrame {
    /// The version of the frame at `at`.
    pub fn version(&self, at: Lsn) -> Result<Version> { self.coordinates.version(at) }
}

/// The append side of home's log: today's `Writer::append`, which only home holds.
#[async_trait::async_trait]
pub trait HomeLog: Send + Sync {
    /// The log position the next append starts at.
    fn next(&self) -> Lsn;

    /// Appends `frames` at consecutive log positions from [`Self::next`] as one group, and returns home's committed
    /// seal for it once the group is durable.
    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<[u8; 32]>;
}

/// Home's log held in memory, for one process and its tests: every appended frame at its log position, and a seal
/// that chains each group's coordinates onto the previous seal.
pub struct MemoryHomeLog {
    state: Mutex<MemoryState>,
}

struct MemoryState {
    next: Lsn,
    seal: [u8; 32],
    frames: Vec<(Lsn, LoggedFrame)>,
}

impl MemoryHomeLog {
    /// An empty log whose first append lands at `next`.
    pub fn starting_at(next: Lsn) -> Self {
        Self { state: Mutex::new(MemoryState { next, seal: [0; 32], frames: Vec::new() }) }
    }

    /// Every frame appended, at its log position.
    pub fn frames(&self) -> Vec<(Lsn, LoggedFrame)> {
        self.state.lock().unwrap_or_else(|error| error.into_inner()).frames.clone()
    }
}

#[async_trait::async_trait]
impl HomeLog for MemoryHomeLog {
    fn next(&self) -> Lsn { self.state.lock().unwrap_or_else(|error| error.into_inner()).next }

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<[u8; 32]> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let mut digest = Sha256::new();
        digest.update(state.seal);
        let mut at = state.next;
        let mut appended = Vec::with_capacity(frames.len());
        for frame in frames {
            frame.version(at)?;
            let FrameCoordinates { stream, offset, ordinal } = frame.coordinates;
            let (shard, epoch, home_epoch) = match stream {
                FrameStream::Home => (0, 0, 0),
                FrameStream::Shard { shard, epoch, home_epoch } => (shard.get(), epoch, home_epoch),
            };
            for word in [at.0, offset.cast_unsigned(), u64::from(ordinal), u64::from(shard), epoch, home_epoch] {
                digest.update(word.to_be_bytes());
            }
            appended.push((at, frame));
            at = Lsn(at.0.checked_add(1).ok_or_else(|| Anomaly::fault("rtdb/log-position", "The log position space is exhausted"))?);
        }
        state.seal = digest.finalize().into();
        state.next = at;
        state.frames.extend(appended);
        Ok(state.seal)
    }
}
