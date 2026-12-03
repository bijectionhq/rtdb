//! The read fence (F8): what a linearizable read needs from the journal.

use rtdb_stream_journal::{Genesis, JournalError, Lsn};
use rtdb_types::{
    Result,
    kernel::{Epoch as AdapterEpoch, Incarnation},
};
use sha2::{Digest, Sha256};

use super::{MultiDatabase, Role, journal_error, no_writer};

impl MultiDatabase {
    pub(super) async fn capture_adapter_writer(
        &mut self,
        root_genesis: &Genesis,
    ) -> Result<(Incarnation, AdapterEpoch)> {
        let Role::Writer(epoch) = self.role() else {
            return Err(no_writer());
        };
        if root_genesis.stream_id() != self.stream.id {
            return Err(journal_error(JournalError::Corrupted));
        }
        self.confirm_linearizable().await?;
        Ok((
            Incarnation(Sha256::digest(root_genesis.bytes()).into()),
            AdapterEpoch(epoch.0),
        ))
    }

    /// Makes this residence's state cover every commit up to now, or refuses.
    ///
    /// - **On the writer**, `head_lin` must show this session still holding its
    ///   tenure, at a head equal to the writer's own last committed LSN.
    /// - **Elsewhere**, the residence reads through `head()`, so `applied >= head()`
    ///   when this returns.
    ///
    /// A head that cannot be read refuses too: the fence never guesses.
    /// The write pipeline calls this between its commit groups, so no append of
    /// this writer is in flight and its own head cannot run ahead of its
    /// acknowledged prefix.
    pub(super) async fn confirm_linearizable(&mut self) -> Result<Lsn> {
        if let Some(writer) = self.writer.as_ref().filter(|writer| !writer.recovering) {
            let tenure = writer.tenure;
            let acknowledged = writer.acknowledged;
            // A takeover can replace the holder while leaving the LSN unchanged.
            let head = self.stream.head_lin().await.map_err(journal_error)?;
            if head.released || !head.holds(tenure.epoch) {
                self.tenure = None;
                self.withdraw_writer();
                return Err(no_writer());
            }
            let head = head.head;
            if head != acknowledged {
                tracing::debug!(database = %self.options.database, epoch = ?tenure.epoch, ?head, ?acknowledged,
                    "The quorum-confirmed journal head differs from the writer's acknowledged head");
                return Err(no_writer());
            }
            return Ok(head);
        }
        let head = self.stream.head().await.map_err(journal_error)?;
        self.catch_up(head).await?;
        Ok(head)
    }
}
