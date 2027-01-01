//! The definitions that a page of a typed change feed reads its rows under, and the event that tells a reader of a new one.
//!
//! A drop ends a table, and a later definition of the name begins another one. A page holds rows of one of them alone: it
//! ends before the next drop, and the page after it starts there. So no row is read under the definition of another table,
//! and a feed goes on over a drop.

#[path = "definitions_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod definitions_step;
use definitions_step::Position;

use std::collections::BTreeSet;

use rtdb_format::event::{StoredOperation, schema_change_key};
use rtdb_tx::typed::cells;
use rtdb_changes::changes::{PutOrigin, WriterChangeCursor};
use rtdb_schema::model::{Defined, TableName};
use rtdb_query::sections::read::unknown_table;
use {
    rtdb_storage_encoding::coord::Version,
    rtdb_value::error::Result,
    rtdb_storage_encoding::id::{EntityId, TableRef},
    rtdb_domain::scope::ScopeFilter,
};

use super::{adapter_changes::{AdapterChange, AdapterChangesRequest, AdapterTouch, charge_touch}, page_span, page_start::PageStart};
use crate::{read_capture::{CapturedHead, UnopenedHead}, read_files::{DatabaseFiles, ReadBudget}, stored_event::recorded_position};

/// What a page that starts after a cursor reads the rows of one table under.
pub struct FeedDefinition {
    /// The newest definition of the table that the page lies in. None while the name is dropped, when no row can follow.
    pub defined: Option<Defined>,
    /// The last version that a page under this definition may reach.
    pub through: u64,
}

impl UnopenedHead {
    pub async fn definition(&self, storage: &DatabaseFiles, table: &TableName) -> Result<Defined> {
        super::read_definition(self.registers(), storage, table).await
    }

    pub async fn feed_definition(
        &self, storage: &DatabaseFiles, table: &TableName, after: u64, inside: bool,
    ) -> Result<FeedDefinition> {
        read_applied_feed_definition(self.registers(), storage, table, (after, inside)).await
    }
}

/// [`read_feed_definition`] of the history that `head` applied.
async fn read_applied_feed_definition(
    head: &CapturedHead, storage: &DatabaseFiles, table: &TableName, page: (u64, bool),
) -> Result<FeedDefinition> {
    read_feed_definition(head, storage, table, page, super::applied_position(head)).await
}

/// The definition for a page after `after`, or inside that commit, of a history that is complete through `complete`.
/// A name that no definition ever took is refused as unknown.
pub async fn read_feed_definition(
    head: &CapturedHead, storage: &DatabaseFiles, table: &TableName, (after, inside): (u64, bool), complete: u64,
) -> Result<FeedDefinition> {
    let name = table.table_ref();
    let meta = &head.fold().meta;
    let start = PageStart { after, inside };
    // A drop stamps the definition with its own commit, and the definitions after it keep that stamp.
    let through = meta.index().definition_history(&name).fold(complete, |end, (at, definition)| {
        page_span::generation_end(start, at.0, definition.generation, end)
    });
    let defined = Registered::read(head, storage, table).await?.at(through).cloned();
    if let Some(at) = definitions_step::drop_lookup(defined.as_ref(), through) {
        let dropped = meta.definition_at_version(&name, Version(at)).map(|definition| definition.dropped);
        definitions_step::admit_absence(page_span::known_without_definition(dropped)).map_err(|()| unknown_table(table))?;
    }
    Ok(FeedDefinition { defined, through })
}

/// Adds the event of each commit through `through` that gave the requested table a new definition, a new declaration of
/// visibility or an end. The event names the table alone, so every reader of the table gets it, whatever rows it may see:
/// a reader whom the new declaration excludes must learn that what it holds no longer stands. `owed` leaves out what the
/// caller has consumed.
pub(super) async fn add_schema_touches(
    head: &CapturedHead, storage: &DatabaseFiles, request: &AdapterChangesRequest, through: WriterChangeCursor,
    owed: impl Fn(WriterChangeCursor) -> bool, budget: &mut ReadBudget, touches: &mut Vec<AdapterTouch>,
) -> Result<()> {
    let name = &request.table;
    let Some(table) = TableName::new(&name.schema, &name.table) else { return Ok(()) };
    let receipt = schema_change_key(name);
    let commits = schema_commits(head, request, through, receipt, owed);
    if commits.is_empty() { return Ok(()); }
    let registered = Registered::read(head, storage, &table).await?;
    append_schema_touches(&registered, head, name, receipt, commits, budget, touches)
}

fn append_schema_touches(
    registered: &Registered, head: &CapturedHead, name: &TableRef, receipt: [u8; 32], commits: BTreeSet<Version>,
    budget: &mut ReadBudget, touches: &mut Vec<AdapterTouch>,
) -> Result<()> {
    for at in commits {
        if !registered.has_schema_touch(head, name, at) { continue; }
        charge_touch(budget, &[], 0)?;
        touches.push(AdapterTouch {
            at: at.0, event_key: receipt, key: Vec::new(), change: AdapterChange::Schema,
            before: Vec::new(), origin: PutOrigin::Unstated, transition_cut: None, visible: true, withheld: false, latest_erasure: None,
        });
    }
    touches.sort_by_key(|touch| (touch.at, touch.event_key));
    Ok(())
}

fn schema_commits(
    head: &CapturedHead, request: &AdapterChangesRequest, through: WriterChangeCursor, receipt: [u8; 32],
    owed: impl Fn(WriterChangeCursor) -> bool,
) -> BTreeSet<Version> {
    let meta = &head.fold().meta;
    let start = request.stands_at();
    meta.index().definition_history(&request.table).filter_map(|(at, _)| {
        let cursor = page_span::schema_receipt(start, through, at, receipt)?;
        owed(cursor).then_some(at)
    }).collect()
}

/// Each registered definition of one table that the history holds, newest first, with the commit that wrote it. A drop
/// writes none.
struct Registered(Vec<(u64, Option<Defined>)>);

impl Registered {
    fn has_schema_touch(&self, head: &CapturedHead, name: &TableRef, at: Version) -> bool {
        let before = at.previous_or_first();
        let same_rows = match (self.at(before.0), self.at(at.0)) {
            (Some(before), Some(after)) => before.def.shows_rows_as(&after.def),
            _ => false,
        };
        page_span::schema_touch(same_rows.then(|| {
            let declared = |at| head.fold().meta.definition_at_version(name, at)
                .map(|definition| ((definition.generation, definition.dropped), definition.visibility.as_ref()));
            let (prior, current) = (declared(before), declared(at));
            page_span::same_declaration(
                prior.map(|(stamp, _)| stamp), current.map(|(stamp, _)| stamp),
                prior.map(|(_, visibility)| visibility) == current.map(|(_, visibility)| visibility),
            )
        }))
    }

    async fn read(head: &CapturedHead, storage: &DatabaseFiles, table: &TableName) -> Result<Self> {
        let registry = cells::definitions();
        let iid = head.fold().snapshot().iids(&registry).of(&EntityId::Binary(cells::definition_id(table)));
        let mut budget = storage.read_budget()?;
        let rows = storage.feed_point_histories(
            head, &registry, std::iter::once(iid), None, None, &ScopeFilter::Database, &mut budget,
        ).await?;
        let mut definitions = Vec::new();
        for event in rows.point(&registry, iid)? {
            let at = match definitions_step::position(recorded_position(event)) {
                Position::Recorded(at) => at,
                Position::ByTime => storage.batch_written_at(head, event.system_from).await?,
            };
            let entry = match &event.operation {
                StoredOperation::Put(cells) => definitions_step::registered(at, cells::decode_definition(cells)?),
                StoredOperation::Delete(_) | StoredOperation::Erase | StoredOperation::Redacted => definitions_step::removed(at),
            };
            definitions.push(entry);
        }
        Ok(Self(definitions))
    }

    /// The definition in force at `version`.
    fn at(&self, version: u64) -> Option<&Defined> {
        definitions_step::current(self.0.get(page_span::definition_index(&self.0, version)?)?)
    }
}
