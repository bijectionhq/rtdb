//! The read fence (F8): what a linearizable read needs from the journal.

use rtdb_stream_journal::{JournalError, Lsn};
use rtdb_types::Result;

use super::{MultiDatabase, journal_error, no_writer};

impl MultiDatabase {
    /// Makes this residence's state cover every commit up to now, or refuses.
    ///
    /// - **On the writer**, the confirmed epoch must still be held and its
    ///   head must equal the writer's own last committed LSN.
    /// - **Elsewhere**, the residence reads through `head()`, so `applied >= head()`
    ///   when this returns.
    ///
    /// A head that cannot be read refuses too: the fence never guesses.
    /// The write pipeline calls this between its commit groups, so no append of
    /// this writer is in flight and its own head cannot run ahead of its
    /// acknowledged prefix.
    pub(super) async fn confirm_linearizable(&mut self) -> Result<Lsn> {
        self.require_active()?;
        if let Some(head) = self.confirm_cold_sql().await? { return Ok(head); }
        if let Some(writer) = self.writer.as_ref().filter(|writer| !writer.recovering) {
            let lease = writer.lease;
            let acknowledged = writer.acknowledged;
            if !self.before(lease.until) {
                return Err(no_writer());
            }
            // A takeover can replace the proposer while leaving the LSN unchanged.
            let head = match self.stream.confirm_writer_head(lease.epoch).await {
                Ok(head) => head,
                Err(JournalError::Fenced { current }) => {
                    self.note_competing_seal(current);
                    return Err(no_writer());
                }
                Err(error) => return Err(journal_error(error)),
            };
            if head != acknowledged {
                tracing::debug!(database = %self.options.database, epoch = ?lease.epoch, ?head, ?acknowledged,
                    "The quorum-confirmed journal head differs from the writer's acknowledged head");
                return Err(no_writer());
            }
            if !self.before(lease.until) {
                return Err(no_writer());
            }
            return Ok(head);
        }
        let head = self.stream.head().await?;
        self.catch_up(head).await?;
        self.require_active()?;
        Ok(head)
    }
}
