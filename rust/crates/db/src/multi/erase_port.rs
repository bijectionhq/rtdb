//! What the erasure band's acts ask of the writer they run in, beside its own verbs (`refresh`, `head`, `transact`,
//! `tx_status`, `adapter_frame_digest`, `seal_predicate`): the handles they read and record through, and the log
//! scan a retry decides on.

use std::sync::Arc;

use rtdb_index::erase_inflight::EraseInflight;
use rtdb_storage::cache::BufferPool;
use rtdb_storage::ObjectStore;
use rtdb_types::Result;
use uuid::Uuid;

use crate::log_entry::RecordLog;

use super::{MultiDatabase, flush::Publication};

/// The most log records a retry reads to learn whether an earlier attempt under its key committed; past it, the retry
/// cannot tell.
const ATTEMPT_SCAN_RECORDS: u64 = 1 << 16;

/// Passive: what an erase act reads of the database it runs in.
#[derive(Clone)]
pub struct EraseSite {
    pub store: Arc<dyn ObjectStore>,
    pub buffers: Arc<BufferPool>,
    pub domain: String,
    pub database: Uuid,
    /// How many of the database's erases may wait for their erase job before another is refused.
    pub erase_backlog: usize,
    pub erase_inflight: EraseInflight,
}

impl MultiDatabase {
    pub fn erase_site(&self) -> EraseSite {
        EraseSite {
            store: Arc::clone(&self.store),
            buffers: Arc::clone(&self.buffers),
            domain: self.options.domain.clone(),
            database: self.options.database,
            erase_backlog: self.options.erase_backlog,
            erase_inflight: self.options.erase_inflight,
        }
    }

    /// A new publication of this writer, which an erase act seals its own records in.
    pub fn erase_publication(&self) -> Publication {
        self.publications().publication()
    }

    /// Whether the log holds a transaction under `key` committed above position `from`: `None` where it no longer holds
    /// every record above `from`, or more than [`ATTEMPT_SCAN_RECORDS`] lie above it.
    pub async fn committed_since(&self, key: &[u8], from: u64) -> Result<Option<bool>> {
        let (start, floor, head) = {
            let state = self.state();
            (state.coordinates.lsn(from)?, state.log_floor, state.head)
        };
        if start < floor || head.0.saturating_sub(start.0) > ATTEMPT_SCAN_RECORDS { return Ok(None); }
        let mut next = start.0.saturating_add(1);
        while next <= head.0 {
            let page = match self.db_log.read(rtdb_logkeeper::Lsn(next)).await {
                Ok(page) => page,
                Err(rtdb_logkeeper::DbLogError::Trimmed { .. }) => return Ok(None),
                Err(error) => return Err(rtdb_log::db_log::db_log_error(error)),
            };
            let mut read = None;
            for (at, bytes) in page.records.into_iter().filter(|(at, _)| at.0 >= next && at.0 <= head.0) {
                read = Some(at.0);
                if let rtdb_format::db_log::Record::Tx { payload, .. } = self.db_log.decode(at, &bytes)?.record
                    && let rtdb_tx::transact::TransactionRecord::Tx(tx) = rtdb_tx::transact::TransactionRecord::decode(&payload)?
                    && tx.receipt().key == key
                {
                    return Ok(Some(true));
                }
            }
            let Some(read) = read else { return Ok(None) };
            next = read.saturating_add(1);
        }
        Ok(Some(false))
    }
}
