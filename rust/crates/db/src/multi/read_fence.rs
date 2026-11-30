//! The read fence (F8): what a linearizable read needs from the journal.

use legacy_journal::Lsn;
use rtdb_types::Result;

use super::{MultiDatabase, no_writer};

impl MultiDatabase {
    /// Makes this residence's state cover every commit up to now, or refuses.
    ///
    /// - **On the writer**, `head()` must equal the writer's own last committed
    ///   LSN. Another writer's seal or record moves the head past it, and the
    ///   writer, or one whose lease has lapsed, then refuses with `no-writer`
    ///   rather than serve a state a successor has overtaken.
    /// - **Elsewhere**, the residence reads through `head()`, so `applied >= head()`
    ///   when this returns.
    ///
    /// A head that cannot be read refuses too: the fence never guesses.
    /// The write pipeline calls this between its commit groups, so no append of
    /// this writer is in flight and its own head cannot run ahead of its
    /// acknowledged prefix.
    pub(super) async fn confirm_linearizable(&mut self) -> Result<Lsn> {
        self.require_active()?;
        let head = self.stream.head().await?;
        if let Some(writer) = self.writer.as_ref().filter(|writer| !writer.recovering) {
            if head != writer.acknowledged || !self.before(writer.lease.until) {
                return Err(no_writer());
            }
            return Ok(head);
        }
        self.catch_up(head).await?;
        self.require_active()?;
        Ok(head)
    }
}
