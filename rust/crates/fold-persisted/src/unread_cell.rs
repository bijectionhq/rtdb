//! The place of a stored cell that no reader decodes, as the error of the work that needed it carries it.
//!
//! The error keeps the code and the message of the decoder, and a caller of the database is told no more. The place is in its
//! context, for the work that sets the file aside, and a work over a whole table writes it to the log of the operator.

use std::convert::Infallible;

use rtdb_catalog::CatalogTrie;
use rtdb_format::{batch::EventBatch, event::StoredEvent};
use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::id::TableRef,
    rtdb_reclaim::row_fate::row_fate,
};
use serde::{Deserialize, Serialize};

use crate::live::RowSource;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod evidence;
#[path = "unread_cell_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unread_cell_step;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnreadCell {
    /// The store key of the data file, none for a row that is in no file yet.
    pub file: Option<String>,
    pub page: Option<u64>,
    pub iid: String,
    pub column: String,
}

const CONTEXT: &str = "unread_cell";

impl UnreadCell {
    /// The cell that `error` was refused for, none for any other error.
    pub fn of(error: &Anomaly) -> Option<Self> { error.context.get(CONTEXT).and_then(|cell| Self::deserialize(cell).ok()) }

    /// A cell of a row in `file`, or in no file yet. Its page is not known here.
    fn placed(file: Option<&CatalogTrie>, iid: String, column: String) -> Self {
        Self { file: file.map(|file| file.data_key().to_string()), page: None, iid, column }
    }

    fn told_by(&self, refusal: Anomaly) -> Anomaly {
        match serde_json::to_value(self) {
            Ok(cell) => refusal.with_context(CONTEXT, cell),
            Err(_) => refusal,
        }
    }
}

/// `error` with the page that its row was read from.
pub(crate) fn on_page(error: Anomaly, page: usize) -> Anomaly {
    match UnreadCell::of(&error) {
        Some(cell) => UnreadCell { page: unread_cell_step::on_page_number(page), ..cell }.told_by(error),
        None => error,
    }
}

/// `row` as the decoder gave it, or as a second read gives it beside the cell that was refused.
fn marked_row(
    batch: &EventBatch, row: usize, read: Result<StoredEvent>,
) -> Result<(StoredEvent, Option<(String, Anomaly)>)> {
    let refusal = match read {
        Ok(event) => return Ok((event, None)),
        Err(refusal) => refusal,
    };
    let retry = batch.read_event_set_aside(row).ok().map(|(event, columns)| (event, columns.into_iter().next()));
    evidence::recover(refusal, retry).map(unread_cell_step::damaged)
}

/// `row` of `batch`, which lies in `file`, as `judge` shows it or the reason that hides it. `read` is what the decoder gave. A
/// row that is hidden, or shown without its document, is so whatever its cells hold.
pub(crate) fn judged_row<W>(
    batch: &EventBatch, row: usize, file: Option<&CatalogTrie>, read: Result<StoredEvent>,
    judge: impl FnOnce(StoredEvent) -> std::result::Result<StoredEvent, W>,
) -> Result<std::result::Result<StoredEvent, W>> {
    let (event, mark) = marked_row(batch, row, read)?;
    let iid = event.iid;
    let judged = judge(event);
    let needed = evidence::keeps_mark(judged.as_ref().ok().map(|event| event.header().op));
    let mark = unread_cell_step::kept(mark, needed)
        .map(|(column, refusal)| (UnreadCell::placed(file, iid.to_string(), column), refusal));
    let read = unread_cell_step::as_read::<_, Anomaly>(mark);
    match unread_cell_step::ending(row_fate(read, judged.is_ok()))? {
        Some((cell, refusal)) => Err(cell.told_by(refusal)),
        None => Ok(judged),
    }
}

/// What a work over the whole of `table` gave. If one cell ended it, the operator is told where that cell lies.
pub(crate) fn told<T>(table: &TableRef, result: Result<T>) -> Result<T> {
    if let Err(error) = &result && let Some(cell) = UnreadCell::of(error) {
        tracing::error!(table = %table, file = cell.file.as_deref(), page = cell.page, iid = %cell.iid, column = %cell.column,
            code = %error.code.name,
            "A stored cell cannot be decoded, and the work over its table needs it. Erase the row by its id, and the work goes on");
    }
    result
}

/// The row of `table` at `source`, for a work over the whole table.
pub fn whole_row(table: &TableRef, source: &RowSource) -> Result<StoredEvent> {
    told(table, judged_row(source.batch.view(), source.row, None, source.event(), Ok::<_, Infallible>))
        .map(|row| match row { Ok(event) => event })
}
