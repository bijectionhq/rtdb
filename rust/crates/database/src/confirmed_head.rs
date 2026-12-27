//! The one head that can answer what a database holds now.

use rtdb_typed::model::{Defined, TableName};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::WriterHandle;

use crate::{read_capture::UnopenedHead, read_files::DatabaseFiles};

/// A head that holds every commit acknowledged before the request for it. The writer confirmed it with the log.
///
/// Only such a head can say what is current, complete or absent, so the answers that do are its methods. The head of
/// [`DatabaseHandle::applied_head`](crate::DatabaseHandle::applied_head) speaks for its own cut and for nothing after
/// it: a successor may have committed more. No code turns one into this type.
#[derive(Clone, Debug)]
pub struct ConfirmedHead(UnopenedHead);

impl std::ops::Deref for ConfirmedHead {
    type Target = UnopenedHead;

    fn deref(&self) -> &UnopenedHead { &self.0 }
}

impl ConfirmedHead {
    /// The head of a writer that still holds the database. Refused as a route without a writer once a successor took it.
    pub(crate) async fn of(writes: &WriterHandle) -> Result<Self> {
        writes.confirmed_head().await.map(|head| Self(UnopenedHead::from(head)))
    }

    /// The same head, for a reader that needs only its cut.
    pub fn into_head(self) -> UnopenedHead { self.0 }

    /// The current definition of `table`, or the refusal `UNKNOWN_TABLE` that says it has none.
    pub(crate) async fn definition(&self, storage: &DatabaseFiles, table: &TableName) -> Result<Defined> {
        crate::feeds::read_definition(self.0.registers(), storage, table).await
    }

    /// The definition that a feed page after version `after`, or `inside` its commit, reads the rows of `table` under.
    pub(crate) async fn feed_definition(
        &self, storage: &DatabaseFiles, table: &TableName, after: u64, inside: bool,
    ) -> Result<crate::feeds::FeedDefinition> {
        crate::feeds::read_applied_feed_definition(self.0.registers(), storage, table, (after, inside)).await
    }

    /// Refuses unless the database signs the receipt history that a keyed interest reads. A page also says from which
    /// version it does (`AdapterChanges::Touches::named_by`).
    pub(crate) fn require_keyed_history(&self) -> Result<()> {
        let meta = &self.0.registers().fold().meta;
        if !crate::handle_step::keyed_history(meta.placed(), meta.index().addresses_signed_from().is_some()) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "Keyed Changes requires complete signed receipt history"));
        }
        Ok(())
    }

    /// The cell a new row of `table` takes at `key`, by the declared placement alone.
    pub fn place_row(&self, table: &TableName, key: &[u8]) -> Result<rtdb_domain::cell::Cell> {
        rtdb_tx::typed::placer::place_row(self.0.registers().fold(), table, key)
    }
}

#[cfg(test)]
#[test]
fn keyed_history_refuses_placed_heads_even_with_signed_addresses() {
    use crate::handle_step::keyed_history;
    assert!(keyed_history(false, true));
    assert!(!keyed_history(false, false));
    assert!(!keyed_history(true, true));
    assert!(!keyed_history(true, false));
}
