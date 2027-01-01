//! The typed change feed's projection of a database's touches, shared by the live feed and the sealed feed; the typed
//! read's page, shared by the live read and the sealed read; and the refusals and seals the adapter routes share.
//!
//! A page ends before the next drop of a table it reads, so it holds rows of one definition of each name. The commit of a
//! drop or of a new definition has one schema event for the table, before its row events, whatever the interest reads.
//!
//! A page reads the touches after the cursor of each table an interest reads, under the table's definition: only the
//! key ranges of the interests' places, unless an interest on the table follows every place or a place family, once for
//! each label scope its interests read under. It finds the interests that read each touched row through the feed's
//! interest index, keeps those whose own scope the touch was read under, matches their filters, and pages the events by
//! batch, or returns the marker of the restore the cursor sits in once every read table passes it.

use rtdb_adapter_api::carried::{self, RestoredForm};
use rtdb_adapter_api::typed::{self as typed_wire, FootprintWitness, changes::{EncodedChanges, HostedChange, InterestChange}};
use std::{collections::BTreeMap, sync::Arc};

use {
    rtdb_adapter_feeds::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterRows, CutCommit, FeedDefinition, MissedRestores},
};
use rtdb_log::CommittedPacket;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, Version};
use rtdb_changes::changes::{
    ChangeAction, ChangeGroup, ChangeLimits, FeedEnd, KeyedSelection, LeftOut, Replaced, RowChange,
    WriterChangeCursor, group_limit, owed, retain_latest_rows,
};
use rtdb_schema::model::{Defined, Row, TableName};
use rtdb_changes::interest::ChangeProjection;
use rtdb_read::read::TypedAnswer;

type SharedChange = InterestChange<Arc<Row>>;

use crate::protocol::{
    Outcome, RowChangeResponse, database::to_wire, interests::{InterestIndex, TableRead, Target}, proto::{self, Reason},
};
use crate::protocol::seal_evidence::{ExactFrame, birth_opening, committed_frame, exact_frame, fork_birth, frame_of_version, opening_at};
use crate::protocol::change_feed::{MAX_GRPC_MESSAGE_BYTES, feed_item_bytes_refusal};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pages_step;

use pages_step::{DeliveryBudget, RestoreWindow, delivery_budget};

/// The head a typed change page reads: an attached database's, or a terminally sealed history's.
#[async_trait::async_trait]
pub trait TypedChangeSource: Send + Sync {
    /// The definition that a page of `table` after version `after`, or `inside` its commit, reads rows under. A name that
    /// no definition ever took is refused `UnknownTable`.
    async fn definition(&self, table: &TableName, after: u64, inside: bool) -> Outcome<FeedDefinition>;

    /// The touches of one table the request selects.
    async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges>;

    async fn keyed_touches(&self, _request: AdapterChangesRequest, _keyed: &KeyedSelection) -> Outcome<AdapterChanges> {
        Err(Reason::Unindexed(proto::Empty {}))
    }

    async fn seal_positioned_page(&self, page: &mut proto::RowChangePage) -> Outcome<()>;
}

/// One typed change page's selection: the feed's interests, each under its own admission, the exclusive cursor, the
/// optional inclusive upper cut and the group limit (zero selects the server default).
pub struct TypedChangesRead<'a, A> {
    pub interests: &'a InterestIndex<A>,
    pub after: u64,
    pub through: Option<u64>,
    pub limit_groups: u32,
    pub after_event: Option<&'a proto::ChangeEventPosition>,
    pub event_pages: Option<ChangeLimits>,
}

/// The typed change page `read` selects from `source`, each interest's events read as its own label scope reads them,
/// or as an unscoped principal does. A page reaching past the head is refused `Unindexed`; an index with no interest
/// reads no table and is refused `InvalidRequest`.
pub async fn project_typed_changes<A>(
    source: &dyn TypedChangeSource,
    database: DatabaseId,
    read: TypedChangesRead<'_, A>,
) -> Outcome<RowChangeResponse> {
    if read.interests.is_empty() {
        return Err(Reason::InvalidRequest(Default::default()));
    }
    let mut scanned = None;
    loop {
        match project_change_window(source, database, &read, scanned).await? {
            ProjectedChanges::Answer(answer) => return Ok(answer),
            ProjectedChanges::Restored => {}
            ProjectedChanges::Continue(end) => {
                let start = scanned.map(|(at, key)| (at, end.1 > key));
                let next = pages_step::advanced_cursor(end.0, end.1, start)
                    .ok_or_else(|| Reason::IncompleteHistory(proto::Empty {}))?;
                scanned = Some(next);
            }
        }
    }
}

enum ProjectedChanges {
    Answer(RowChangeResponse),
    /// The database was restored between two scans of the window, so it is read again.
    Restored,
    Continue((u64, [u8; 32])),
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CommitEnd {
    Event([u8; 32]),
    Complete,
}

async fn project_change_window<A>(
    source: &dyn TypedChangeSource, database: DatabaseId, read: &TypedChangesRead<'_, A>, scanned: Option<(u64, [u8; 32])>,
) -> Outcome<ProjectedChanges> {
    let after_event = read.after_event.map(|after| after.event_key.as_ref().try_into()).transpose()
        .map_err(|_| Reason::InvalidRequest(Default::default()))?;
    let (scan_after, scan_receipt) = pages_step::scan_cursor(read.after, after_event, scanned);
    let mut tables = BTreeMap::new();
    let mut opened = std::collections::BTreeSet::new();
    let mut page_end = read.through;
    let keyed = || read.interests.keyed();
    for table in read.interests.tables().chain(keyed().map(|(_, interest, _)| &interest.rows().table)) {
        if !opened.insert(table) { continue; }
        let FeedDefinition { defined, through } = source.definition(table, scan_after, scan_receipt.is_some()).await?;
        page_end = Some(pages_step::page_end(page_end, through));
        if let Some(defined) = defined { tables.insert(table.clone(), defined); }
    }
    let coalesced = read.interests.latest_rows().next().is_some();
    let defined = |name: &TableName| tables.get(name).ok_or(Reason::Internal(proto::Empty {}));
    for rows in read.interests.latest_rows() {
        let valid_time = tables.get(&rows.selection().table).is_some_and(|table| table.def.valid_time());
        if pages_step::refuses_latest(read.event_pages.is_some(), valid_time) {
            return Err(Reason::InvalidRequest(Default::default()));
        }
    }
    let mut seen = u64::MAX;
    let mut frontier = (u64::MAX, CommitEnd::Complete);
    let mut touched = Vec::with_capacity(tables.len());
    let mut touch_memory = Vec::new();
    let mut named_lines = Vec::new();
    let mut times = BTreeMap::new();
    let mut restored = None;
    let mut scans = Vec::new();
    for name in read.interests.tables() {
        // Each scope reads the table once: a touch it withholds or hides reaches none of that scope's interests.
        for scope in read.interests.scopes(name) {
            scans.push((name, scope, None));
        }
    }
    for (id, interest, admission) in keyed() {
        scans.push((&interest.rows().table, &admission.scope, Some((id, interest))));
    }
    for (name, scope, keyed) in scans {
        let ranges = if keyed.is_some() {
            Vec::new()
        } else {
            match read.interests.table_read(name) {
                TableRead::Whole => Vec::new(),
                TableRead::Places(ranges) => ranges,
            }
        };
        // No row of a dropped table is left to read.
        let columns = if !tables.contains_key(name) {
            Some(std::collections::BTreeSet::new())
        } else if let Some((_, interest)) = keyed {
            if defined(name)?.def.instant_series() { return Err(Reason::InvalidRequest(Default::default())); }
            let selection = interest.rows();
            selection.check_projection(&defined(name)?.def).map_err(|error| Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail::from_anomaly(&error)))?;
            let mut columns = Some(std::collections::BTreeSet::new());
            selection.include_fields(&mut columns);
            columns
        } else {
            read.interests.scan_columns(name, scope, &defined(name)?.def)?
        };
        let request = AdapterChangesRequest {
            columns: columns.clone(),
            table: name.table_ref(), ranges, after: scan_after, after_event: scan_receipt,
            pinned_rows: if keyed.is_some() { Default::default() } else { read.interests.pinned_rows(name) },
            through: page_end, scope: scope.clone(), scan_events: read.event_pages.map(ChangeLimits::event_limit),
        };
        let changes = match keyed {
            Some((_, interest)) => source.keyed_touches(request, interest).await?,
            None => source.touches(request).await?,
        };
        match changes {
            // Each scan answers for the rows of its own table and scope: the feed passes the restore only if none of them
            // expires, and of two restores it is told the one that every scan passed.
            AdapterChanges::Restored { past, cap_time } => {
                let marker = pages_step::restore_marker(past.cap(), past.at(), cap_time.map(|time| time.0));
                restored = Some(pages_step::first_restore(restored, marker));
            }
            AdapterChanges::Expired { end, time, restores } => return Err(cursor_expired(to_wire(database), end, time, restores)),
            // A place that moved owners changes where its touches were read, never which touches the page holds: interests
            // select by place, so the placement events (`placements`) need no re-routing here and the page's wire shape is unchanged.
            AdapterChanges::Touches { seen: table_seen, through: table_through, through_event, touches, markers, times: table_times, memory, named_by } => {
                if let Some(line) = pages_step::naming_line(keyed.is_some(), named_by) {
                    // The page starts at the caller's cursor, also where an internal scan went on from a later one.
                    let start = after_event.map_or_else(
                        || WriterChangeCursor::commit(Version(read.after)),
                        |receipt| WriterChangeCursor::event(Version(read.after), receipt),
                    );
                    named_lines.push((line, start));
                }
                seen = seen.min(table_seen);
                frontier = frontier.min((table_through, through_event.map_or(CommitEnd::Complete, CommitEnd::Event)));
                times.extend(table_times);
                touched.push((name, scope, keyed, columns, touches, markers, memory));
            }
        }
    }
    match pages_step::restore_window(restored, touched.len()) {
        RestoreWindow::Project => {}
        RestoreWindow::Retry => return Ok(ProjectedChanges::Restored),
        RestoreWindow::Publish(marker) => {
            return Ok(ProjectedChanges::Answer(RowChangeResponse::Restored {
                cap: marker.cap, at: marker.at, cap_time_micros: marker.cap_time_micros,
            }));
        }
    }
    if pages_step::past_seen(read.through, seen) {
        return Err(Reason::Unindexed(proto::Empty {}));
    }
    let (mut through, end) = frontier;
    let within_scan = |at, key| {
        pages_step::in_window(
            at, scanned.map(|(first, prior)| (first, key > prior)),
            frontier.0, CommitEnd::Event(key) <= end,
        )
    };
    // Another interest may still be owed the event that the cursor names.
    let owes_event = |at| owed(at, read.after, read.after_event.map(|_| true));
    let owes = |at, key: &[u8; 32], interest| owed(at, read.after, read.after_event.map(|after| {
        (key.as_slice(), interest) > (after.event_key.as_ref(), after.interest)
    }));
    let incomplete = || Reason::IncompleteHistory(proto::Empty {});
    let mut groups = BTreeMap::<u64, Vec<SharedChange>>::new();
    let writer_receipt = |at, event_key: [u8; 32]| -> Outcome<proto::ChangeWriterReceipt> {
        let time = times.get(&at).ok_or_else(incomplete)?;
        Ok(proto::ChangeWriterReceipt {
            commit: Some(proto::Cut { database_id: to_wire(database), position: Some(at), time_micros: Some(time.0) }),
            event_key: event_key.to_vec().into(),
        })
    };
    for (name, scope, keyed, columns, touches, markers, memory) in touched {
        let mut defaults = memory.projection().map_err(|error| crate::protocol::lifecycle::refusal(&error))?;
        let def = tables.get(name);
        for mut touch in touches {
            let deliverable = pages_step::deliver_touch(
                owes_event(touch.at), within_scan(touch.at, touch.event_key),
                touch.withheld, touch.visible, !touch.before.is_empty(),
            );
            let needs_definition = match &touch.change {
                AdapterChange::Put { .. } | AdapterChange::Delete | AdapterChange::InstantSeries(_)
                | AdapterChange::ErasedSample => true,
                AdapterChange::Schema | AdapterChange::Erase { .. } | AdapterChange::ErasedImage
                | AdapterChange::ErasedRemoval | AdapterChange::ErasedUnnamed => false,
            };
            match pages_step::project_touch(deliverable, def.is_some(), needs_definition) {
                pages_step::TouchProjection::Skip => continue,
                pages_step::TouchProjection::ClearBefore => touch.before.clear(),
                pages_step::TouchProjection::Keep => {}
            }
            let touch = &touch;
            // The lower bound of a whole table is the empty key, below every stored one. The least key a place can have names it.
            // An erased edit of a series that lost its place has the empty key as well, and so has an erase before it names its rows.
            let any_place = pages_step::any_place(
                touch.key.is_empty(),
                matches!(touch.change, AdapterChange::Erase { end: None } | AdapterChange::ErasedSample | AdapterChange::ErasedUnnamed),
            );
            let (place, id) = if any_place || matches!(touch.change, AdapterChange::Schema) { (Vec::new(), &[][..]) } else {
                rtdb_storage_encoding::row_key::split_key(&touch.key).ok_or_else(incomplete)?
            };
            let place = place.as_slice();
            let into_row = |valid, cells, budget: &mut rtdb_adapter_feeds::read_files::ReadBudget| {
                touch.row(def.ok_or_else(incomplete)?, valid, cells, columns.as_ref(), budget)
                    .map(Arc::new).map_err(|error| {
                        if error.is_memory_exhausted() {
                            crate::protocol::lifecycle::refusal(&error)
                        } else { incomplete() }
                    })
            };
            let row_change = |action, budget: &mut rtdb_adapter_feeds::read_files::ReadBudget| {
                let before = touch.before.iter().map(|(valid, cells)| into_row(*valid, cells, budget)).collect::<Outcome<Vec<_>>>()?;
                Ok::<_, Reason>(HostedChange::Row(RowChange {
                    table: name.clone(), place: place.to_vec(), id: id.to_vec(), before, action,
                }))
            };
            let change = match &touch.change {
                // It names no row, so every interest that follows the table hears of it.
                AdapterChange::Schema => {
                    let ordinary = keyed.is_none().then(|| read.interests.following(name, scope)).into_iter().flatten();
                    for interest in keyed.map(|(id, _)| id).into_iter().chain(ordinary) {
                        if !owes(touch.at, &touch.event_key, interest) { continue; }
                        groups.entry(touch.at).or_default().push(InterestChange {
                            transition: None, replaced: Replaced::NotStated, interest, change: HostedChange::Row(RowChange {
                                table: name.clone(), place: Vec::new(), id: Vec::new(), before: Vec::new(), action: ChangeAction::Schema,
                            }),
                            writer_receipt: Some(writer_receipt(touch.at, touch.event_key)?),
                        });
                    }
                    continue;
                }
                AdapterChange::ErasedImage if read.event_pages.is_some() => HostedChange::ErasedAddress { table: name.clone() },
                AdapterChange::ErasedSample => HostedChange::ErasedAddress { table: name.clone() },
                AdapterChange::ErasedUnnamed => HostedChange::ErasedUnnamed { table: name.clone() },
                AdapterChange::InstantSeries(edit) => row_change(ChangeAction::InstantSeries(edit.clone()), &mut defaults)?,
                AdapterChange::Erase { end } if !end.as_deref().is_some_and(|end| pages_step::names_one_key(end, &touch.key)) => {
                    HostedChange::ErasedRange { table: name.clone(), place: place.to_vec(), id: id.to_vec(), end: end.clone() }
                }
                AdapterChange::Put { cells, valid } => {
                    let after = into_row(*valid, cells, &mut defaults)?;
                    row_change(ChangeAction::Put(after), &mut defaults)?
                }
                AdapterChange::Delete => row_change(ChangeAction::Delete, &mut defaults)?,
                AdapterChange::Erase { .. } | AdapterChange::ErasedImage | AdapterChange::ErasedRemoval => row_change(ChangeAction::Erased, &mut defaults)?,
            };
            let transition_cut = touch.transition_cut.filter(|cut| {
                pages_step::states_transition(
                    pages_step::transition_commit(cut.database == database, cut.position(), touch.at),
                    touch.visible, touch.origin.masked(),
                    def.is_some_and(|def| def.added.values().all(|added| *added < touch.at)),
                    pages_step::resumed_commit(touch.at, read.after, read.after_event.is_some()),
                )
            });
            let images = match &change {
                _ if touch.origin.masked() => None,
                HostedChange::Row(RowChange { before, action: ChangeAction::Put(after), .. }) => Some((id, before.as_slice(), after)),
                _ => None,
            };
            use pages_step::TouchAudience;
            let (selected, ordinary, every) = match pages_step::touch_audience(keyed, any_place) {
                TouchAudience::Keyed((id, interest)) => (Some((id, interest.rows(), scope)), None, None),
                TouchAudience::Place => (None, Some(read.interests.reading(name, place, images)), None),
                TouchAudience::Table => (None, None, Some(read.interests.following(name, scope))),
            };
            let every = every.into_iter().flatten().filter_map(|id| Some((id, read.interests.get(id)?, scope)));
            let mut shared = None;
            for (interest, selection, read_as) in selected.into_iter().chain(ordinary.into_iter().flatten()).chain(every) {
                if !pages_step::deliver_interest(read_as == scope, owes(touch.at, &touch.event_key, interest)) { continue; }
                let time = times.get(&touch.at).ok_or_else(incomplete)?;
                let selected = match &change {
                    HostedChange::Row(row) => {
                        let select = shared.get_or_insert_with(|| {
                            row.shared_selection(touch.visible, time.0, def.map(|def| &def.def), touch.origin)
                        });
                        select(selection, read.interests.valid(interest)).map_err(|_| incomplete())?
                            .map(|selected| (HostedChange::Row(selected.change), selected.replaced))
                    }
                    HostedChange::ErasedRange { .. } | HostedChange::ErasedAddress { .. } | HostedChange::ErasedUnnamed { .. } =>
                        touch.visible.then(|| (change.clone(), Replaced::NotStated)),
                };
                if let Some((selected, replaced)) = selected {
                    let transition = match (&change, &selected, transition_cut, read.interests.target(interest)) {
                        (HostedChange::Row(source), HostedChange::Row(row), Some(commit), Some(Target::Selection(_)))
                            if def.is_some_and(|def| source.clear_point(&def.def, &selection.projection)) =>
                            row.transition(selection, read.interests.valid(interest), commit, interest, &touch.event_key),
                        _ => None,
                    };
                    groups.entry(touch.at).or_default().push(InterestChange {
                        transition, replaced, interest, change: selected, writer_receipt: Some(writer_receipt(touch.at, touch.event_key)?),
                    });
                }
            }
        }
        touch_memory.push((memory, defaults));
        for marker in markers {
            let at = marker.position.at.0;
            let key = marker.position.key;
            if !pages_step::deliver_marker(marker.table == name.table_ref(), within_scan(at, key), owes_event(at)) { continue; }
            let selected = keyed.map(|(id, _)| (id, scope));
            let ordinary = keyed.is_none().then(|| read.interests.reading_markers(name)).into_iter().flatten();
            for (interest, read_as) in selected.into_iter().chain(ordinary) {
                if !pages_step::deliver_interest(read_as == scope, owes(at, &key, interest)) { continue; }
                groups.entry(at).or_default().push(InterestChange {
                    transition: None, replaced: Replaced::NotStated, interest, change: HostedChange::ErasedAddress { table: name.clone() },
                    writer_receipt: Some(writer_receipt(at, key)?),
                });
            }
        }
    }
    let boundary = match end {
        CommitEnd::Event(key) => Some(key),
        CommitEnd::Complete => None,
    };
    if let Some(cursor) = pages_step::private_resume(through, boundary, groups.is_empty()) {
        return Ok(ProjectedChanges::Continue(cursor));
    }
    if let Some(last) = pages_step::last_commit(groups.len(), group_limit(read.limit_groups)) {
        let last = groups.keys().nth(last).copied().ok_or_else(incomplete)?;
        groups.retain(|at, _| *at <= last);
        through = last;
    }
    let projection = |id| read.interests.get(id).map(|selection| &selection.projection);
    let mut limits = read.event_pages;
    loop {
        let (mut encoded, mut last, mut through_event, count) = match limits {
            Some(limits) => bounded_groups(&mut groups, &tables, limits, MAX_GRPC_MESSAGE_BYTES, through, projection)?,
            None => {
                let groups = encode_groups(groups.iter().map(|(&at, events)| (Version(at), events.as_slice())), &tables, projection)?;
                (groups, through, None, 0)
            }
        };
        if pages_step::needs_event_cursor(boundary.is_some(), last, frontier.0, through_event.is_some()) {
            let group = encoded.groups.last().ok_or_else(incomplete)?;
            let event = group.events.last().ok_or_else(incomplete)?;
            let receipt = event.writer_receipt.as_ref().ok_or_else(incomplete)?;
            last = group.at.ok_or_else(incomplete)?;
            through_event = Some(proto::ChangeEventPosition { event_key: receipt.event_key.clone(), interest: event.interest.ok_or_else(incomplete)? });
        }
        if coalesced {
            // The ordinary bounds chose the resumable prefix. Compact only inside it, so a dropped image
            // always has a successor in this same page, including when the page stopped inside a commit.
            let mut covered = encoded.groups.iter().map(|group| {
                let at = group.at.ok_or_else(incomplete)?;
                let events = groups.get(&at).and_then(|events| events.get(..group.events.len())).ok_or_else(incomplete)?;
                Ok(ChangeGroup { at: Version(at), events: events.to_vec() })
            }).collect::<Outcome<Vec<_>>>()?;
            retain_latest_rows(&mut covered, |event| match (&mut event.change, read.interests.target(event.interest)) {
                (HostedChange::Row(row), Some(Target::LatestRows(_))) => {
                    // The put stands for the earlier changes of its row that the page leaves out too.
                    event.replaced = Replaced::NotStated;
                    row.coalescing_key().map(|key| (event.interest, key))
                }
                _ => None,
            });
            encoded = encode_groups(covered.iter().map(|group| (group.at, group.events.as_slice())), &tables, projection)?;
        }
        // Bounds include the evidence bytes. A prefix cannot establish a whole transition.
        if through_event.is_some() && let Some(partial) = encoded.groups.last_mut() {
            for event in &mut partial.events { event.transition = None; }
        }
        let time = times.get(&last).ok_or_else(incomplete)?;
        let range_completeness = read.interests.range_completeness(last, through_event.is_some()).collect();
        let mut page = proto::RowChangePage {
            certificate: None, frame: None, owner_complete_through: None, inherited: None,
            after: read.after,
            through: Some(proto::Cut { database_id: to_wire(database), position: Some(last), time_micros: pages_step::cut_time(last, time.0) }),
            groups: encoded.groups,
            rows: encoded.rows,
            sealed: None,
            after_event: read.after_event.cloned(),
            through_event,
            range_completeness,
            left_out: Some(typed_wire::changes::left_out_to_wire(
                named_lines.iter().map(|(line, after)| line.left_out(*after, Version(last))).fold(LeftOut::Nothing, LeftOut::with),
            )),
        };
        if let Some(positioned) = &mut limits {
            source.seal_positioned_page(&mut page).await?;
            let bytes = changes_reply_bytes(&page, database);
            match delivery_budget(count, bytes, MAX_GRPC_MESSAGE_BYTES, MAX_GRPC_MESSAGE_BYTES) {
                DeliveryBudget::Fits => {}
                DeliveryBudget::Retry(next) => {
                    positioned.events = u32::try_from(next).map_err(|_| Reason::Internal(proto::Empty {}))?;
                    continue;
                }
                DeliveryBudget::TooLarge => return Err(oversized_row_page(&page)),
            }
        }
        return Ok(ProjectedChanges::Answer(RowChangeResponse::Page(page)));
    }
}

fn encode_groups<'a, 'p>(
    groups: impl IntoIterator<Item = (Version, &'a [SharedChange])>, tables: &BTreeMap<TableName, Defined>,
    projection: impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Outcome<EncodedChanges> {
    typed_wire::changes::to_wire(groups, tables, projection).map_err(|_| Reason::Unavailable(proto::Empty {}))
}

fn delivery_position(event: &SharedChange) -> (Option<&[u8]>, u64) {
    (event.writer_receipt.as_ref().map(|receipt| receipt.event_key.as_ref()), event.interest)
}

fn same_delivery(left: &SharedChange, right: &SharedChange) -> bool {
    delivery_position(left) == delivery_position(right)
}

fn delivery_prefix(
    groups: &BTreeMap<u64, Vec<SharedChange>>, limit: usize,
) -> Outcome<(Vec<(Version, &[SharedChange])>, usize)> {
    let internal = || Reason::Internal(proto::Empty {});
    let mut remaining = limit;
    let mut prefix = Vec::new();
    for (&at, events) in groups.iter() {
        if remaining == 0 { break; }
        let (end, left) = events.chunk_by(same_delivery).take(remaining).try_fold(
            (0, remaining), |(shown, left), delivery| {
                pages_step::take_delivery(shown, left, delivery.len(), events.len()).ok_or_else(internal)
            },
        )?;
        remaining = left;
        if let Some(end) = pages_step::group_end(end, events.len()) {
            prefix.push((Version(at), events.split_at(end).0));
        }
    }
    let count = pages_step::delivery_count(limit, remaining);
    Ok((prefix, count))
}

fn prefix_cursor(
    groups: &BTreeMap<u64, Vec<SharedChange>>, prefix: &[(Version, &[SharedChange])], count: usize, total: usize, through: u64,
) -> Outcome<(u64, Option<proto::ChangeEventPosition>)> {
    let internal = || Reason::Internal(proto::Empty {});
    let tail = prefix.last().and_then(|(at, events)| {
        let held = groups.get(&at.0)?;
        let (key, interest) = delivery_position(events.last()?);
        Some(pages_step::Tail {
            at: at.0, shown: events.len(), held: held.len(), delivery: key.map(|key| (key, interest)),
        })
    });
    let (at, cursor) = pages_step::prefix_end(count, total, through, tail).ok_or_else(internal)?;
    let cursor = cursor.map(|(key, interest)| proto::ChangeEventPosition { event_key: key.to_vec().into(), interest });
    Ok((at, cursor))
}

fn bounded_groups<'p>(
    groups: &mut BTreeMap<u64, Vec<SharedChange>>, tables: &BTreeMap<TableName, Defined>,
    limits: ChangeLimits, transport_bytes: usize, through: u64,
    projection: impl Fn(u64) -> Option<&'p ChangeProjection> + Copy,
) -> Outcome<(EncodedChanges, u64, Option<proto::ChangeEventPosition>, usize)> {
    for events in groups.values_mut() {
        events.sort_by(|left, right| delivery_position(left).cmp(&delivery_position(right)));
        events.dedup();
    }
    let total = groups.values().map(|events| events.chunk_by(same_delivery).count()).sum::<usize>();
    let mut limit = pages_step::delivery_limit(limits.event_limit(), total);
    loop {
        let (prefix, count) = delivery_prefix(groups, limit)?;
        let wire = encode_groups(prefix.iter().copied(), tables, projection)?;
        let budget = delivery_budget(count, wire.encoded_len(), limits.byte_limit(), transport_bytes);
        if let Some(next) = smaller_page(budget, &prefix, count, transport_bytes)? {
            limit = next;
            continue;
        }
        let (at, cursor) = prefix_cursor(groups, &prefix, count, total, through)?;
        return Ok((wire, at, cursor, count));
    }
}

fn smaller_page(
    budget: DeliveryBudget, prefix: &[(Version, &[SharedChange])], count: usize, transport_bytes: usize,
) -> Outcome<Option<usize>> {
    let internal = || Reason::Internal(proto::Empty {});
    match budget {
        DeliveryBudget::Fits => Ok(None),
        DeliveryBudget::Retry(next) => pages_step::retry_limit(count, next).map(Some).ok_or_else(internal),
        DeliveryBudget::TooLarge => {
            let event = prefix.first().and_then(|(_, events)| events.first()).ok_or_else(internal)?;
            let receipt = event.writer_receipt.as_ref().ok_or_else(internal)?;
            Err(row_item_bytes_refusal(receipt, event.interest, transport_bytes))
        }
    }
}

fn row_item_bytes_refusal(receipt: &proto::ChangeWriterReceipt, interest: u64, limit: usize) -> Reason {
    use proto::refusal::feed_item_position::{Position, Row};
    feed_item_bytes_refusal(Position::Row(Row {
        commit: receipt.commit.clone(),
        event: Some(proto::ChangeEventPosition { event_key: receipt.event_key.clone(), interest }),
    }), limit)
}

fn changes_reply_bytes(page: &proto::RowChangePage, database: DatabaseId) -> usize {
    use prost::encoding::{bytes, message};
    bytes::encoded_len(100, &to_wire(database)) + message::encoded_len(1, page)
}

fn oversized_row_page(page: &proto::RowChangePage) -> Reason {
    let Some(event) = page.groups.first().and_then(|group| group.events.first()) else {
        return Reason::Internal(proto::Empty {});
    };
    let (Some(receipt), Some(interest)) = (&event.writer_receipt, event.interest) else { return Reason::Internal(proto::Empty {}); };
    row_item_bytes_refusal(receipt, interest, MAX_GRPC_MESSAGE_BYTES)
}

/// The refusal of a cursor that no page follows. `time` is that of the commit that `end` names. It confirms that no restore was
/// missed only where the history was read.
pub fn cursor_expired(database_id: bytes::Bytes, end: FeedEnd, time: Option<rtdb_value::timestamp::Timestamp>, restores: MissedRestores) -> Reason {
    use proto::refusal::cursor_expired::End;
    let cut = proto::Cut { database_id, position: Some(end.at()), time_micros: time.map(|time| time.0) };
    let end = match end {
        FeedEnd::Retired { .. } => End::Retired(cut),
        FeedEnd::Cut { .. } => End::Cut(cut),
        FeedEnd::Reread { .. } => End::Reread(cut),
        FeedEnd::Anew { .. } => End::Anew(cut),
    };
    Reason::CursorExpired(proto::refusal::CursorExpired { end: Some(end), restores: missed_restores(restores) })
}

fn missed_restores(restores: MissedRestores) -> Option<proto::refusal::cursor_expired::Restores> {
    use proto::refusal::cursor_expired::Restores;
    match restores {
        MissedRestores::Last(restore) => {
            let marker = pages_step::restore_marker(restore.cap, restore.at, restore.cap_time.map(|time| time.0));
            Some(Restores::LastRestore(carried::restored_message(RestoredForm {
                cap: marker.cap, at: marker.at, cap_time: marker.cap_time_micros,
            })))
        }
        MissedRestores::Never | MissedRestores::Unread =>
            pages_step::restore_absence(matches!(restores, MissedRestores::Never), Restores::NoRestore(proto::Empty {})),
    }
}

/// The frame of `exact` that made the version of `cut`, as a reply carries it: under the seal of its batch, genesis inlined so
/// that it verifies with nothing else, and with what shows that the batch committed; or `SealUnavailable`.
pub fn frame_sealed_exactly(exact: Option<&CommittedPacket>, cut: &proto::Cut) -> Outcome<ExactFrame> {
    let shown = exact.zip(cut.told().ok()).and_then(|(packet, told)| {
        let at = frame_of_version(packet, Version(told.position))?;
        exact_frame(packet, at).ok()
    });
    shown.ok_or_else(|| seal_unavailable(cut))
}

pub fn seal_unavailable(cut: &proto::Cut) -> Reason {
    Reason::SealUnavailable(proto::SealUnavailable { cut: Some(cut.clone()) })
}

/// Whether the frame of `packet` that made the version of `cut` needs a certificate that this service does not write.
pub fn requires_certificate(packet: &CommittedPacket, cut: &proto::Cut) -> Outcome<bool> {
    let at = cut.told().ok().and_then(|told| frame_of_version(packet, Version(told.position))).ok_or_else(|| seal_unavailable(cut))?;
    opening_at(packet, at).map(|opening| opening.header.requires_extension()).map_err(|_| seal_unavailable(cut))
}

/// What opens the end of a change page that asked for evidence: its own frame under the seal of its batch, or the birth
/// record when the page ends in the history its database began with.
pub enum OpenedEnd {
    Frame { sealed: proto::SealEvidence, frame: proto::FrameEvidence },
    Inherited(proto::ReadCutEvidence),
}

impl OpenedEnd {
    pub fn of(opening: Option<rtdb_database::serving::CutOpening>, through: &proto::Cut) -> Outcome<Self> {
        use rtdb_database::serving::CutOpening;
        let packet = match opening {
            Some(CutOpening::Birth(birth) | CutOpening::Inherited { birth, .. }) => {
                return birth_cut_evidence(&birth).map(Self::Inherited).map_err(|error| crate::protocol::lifecycle::refusal(&error));
            }
            Some(CutOpening::Frame(packet)) => packet,
            None => return Err(seal_unavailable(through)),
        };
        if requires_certificate(&packet, through)? {
            return Err(Reason::CertificateRequired(proto::CertificateRequired { cut: Some(through.clone()) }));
        }
        let ExactFrame { sealed, frame, .. } = frame_sealed_exactly(Some(&packet), through)?;
        Ok(Self::Frame { sealed, frame })
    }

    pub fn attach(self, page: &mut proto::RowChangePage) {
        match self {
            Self::Frame { sealed, frame } => (page.sealed, page.frame) = (Some(sealed), Some(frame)),
            Self::Inherited(birth) => page.inherited = Some(birth),
        }
    }
}

/// The cut a typed read answered at, as its page names it: its time is absent at the empty prefix.
pub fn timed_cut_to_wire(database: DatabaseId, cut: rtdb_storage_encoding::coord::TimedCut) -> Outcome<proto::Cut> {
    if cut.basis.database != database {
        return Err(Reason::IncompleteHistory(proto::Empty {}));
    }
    let position = cut.basis.position();
    Ok(proto::Cut { database_id: to_wire(cut.basis.database), position: Some(position), time_micros: pages_step::cut_time(position, cut.system_time.0) })
}

pub fn read_cut(database: DatabaseId, read: &AdapterRows) -> Outcome<proto::Cut> {
    timed_cut_to_wire(database, read.cut)
}

/// Project an admitted row answer into caller-owned co-located storage.
/// Columnar answers carry their rows separately and must stay on the Arrow path.
pub fn aligned_read_page<'a>(
    read: &'a AdapterRows, query: usize, column: &'a str, builder: &'a mut rtdb_storage_encoding::aligned::AlignedFrameBuilder,
) -> Result<rtdb_query::sections::read::AlignedBinaryPage<'a>, rtdb_storage_encoding::aligned::FrameError> {
    use rtdb_storage_encoding::aligned::FrameError;
    if read.columnar_answers.contains_key(&query) {
        return Err(FrameError::Projection);
    }
    rtdb_query::sections::read::aligned_binary_page(&read.answers, query, column, builder)
}

/// Visit a peer's immutable transport lease only after whole-frame admission.
pub fn visit_aligned_page<'a>(
    bytes: &'a [u8], visit: impl FnMut(rtdb_storage_encoding::aligned::AlignedRowView<'a>),
) -> Result<(), rtdb_storage_encoding::aligned::FrameError> {
    rtdb_storage_encoding::aligned::AlignedFrameRef::parse(bytes)?.rows().for_each(visit);
    Ok(())
}

#[test]
fn aligned_visit_rejects_a_truncated_last_row_before_delivery() {
    use rtdb_storage_encoding::aligned::{AlignedFrameBuilder, FrameRow};
    let mut builder = AlignedFrameBuilder::default();
    let frame = builder.build([0, 1].into_iter().map(|epoch| FrameRow { key: b"k", value: b"v", label: b"p", epoch })).unwrap();
    let bytes = frame.as_bytes();
    let mut delivered = 0;
    assert!(visit_aligned_page(&bytes[..bytes.len() - 1], |_| delivered += 1).is_err());
    assert_eq!(delivered, 0);
    visit_aligned_page(bytes, |row| {
        assert_eq!(row.value.as_ptr(), frame.row(delivered).unwrap().value.as_ptr());
        delivered += 1;
    }).unwrap();
    assert_eq!(delivered, 2);
}

/// A typed read's one page at `cut`: each query's answer in request order, the definition of each table the queries
/// name, the cut's evidence and any requested logical work. Live and sealed reads use the same projection.
/// `witnesses` holds the sealed dependency of each answer, or is absent for a read that asked for none.
pub async fn typed_read_page(
    cut: proto::Cut, read: &AdapterRows, evidence: Option<proto::ReadCutEvidence>,
    witnesses: Option<&[Option<Vec<u8>>]>, tokens: &rtdb_adapter_feeds::read_tokens::ReadTokens,
) -> Outcome<proto::ReadPage> {
    let mut answers = Vec::with_capacity(read.answers.len());
    let mut sections = false;
    for (index, answer) in read.answers.iter().enumerate() {
        let resume = section_resume(answer, &cut, tokens).await?;
        let wire = answer_to_wire(read, index, answer, witnesses, resume)?;
        answers.push(wire);
        sections = pages_step::includes_section(sections, answers_section_rows(answer));
    }
    let mut defined = std::collections::BTreeSet::new();
    let definitions = read.answers.iter()
        .filter(|answer| defined.insert(answer.def.table.clone()))
        .map(|answer| typed_wire::definition_with_coverage_to_wire(&answer.def, answer.visibility_column.as_deref(), &answer.uncovered_fields))
        .collect();
    Ok(proto::ReadPage {
        cut: Some(cut),
        answers,
        complete: pages_step::whole_read(read.scan.is_some(), sections),
        evidence,
        work: read.work.iter().map(query_work).collect(),
        definitions,
        speculative: None,
        audit: None,
        versions: None,
        witnessed_lo_micros: None,
        witnessed_hi_micros: None,
        signed_cut: None,
    })
}

fn answers_section_rows(answer: &TypedAnswer) -> bool {
    matches!(answer.answer, rtdb_read::query::Answer::SectionRows { .. })
}

/// The sealed cursor of an answer whose section goes on.
async fn section_resume(
    answer: &TypedAnswer, cut: &proto::Cut, tokens: &rtdb_adapter_feeds::read_tokens::ReadTokens,
) -> Outcome<Option<proto::SectionCursor>> {
    use rtdb_read::query::Answer;
    let (Answer::SectionRows { resume, .. } | Answer::SectionAggregate { resume: Some(resume), .. }) = &answer.answer else { return Ok(None) };
    let token = tokens.seal_section_cursor(resume).await.map_err(|error| crate::protocol::lifecycle::refusal(&error))?;
    Ok(Some(proto::SectionCursor { cut: Some(cut.clone()), token: token.into() }))
}

fn answer_to_wire(
    read: &AdapterRows, index: usize, answer: &TypedAnswer, witnesses: Option<&[Option<Vec<u8>>]>, resume: Option<proto::SectionCursor>,
) -> Outcome<proto::Answer> {
    let witness = match witnesses {
        Some(sealed) => FootprintWitness::sealed(sealed.get(index).and_then(Option::as_deref)),
        None => FootprintWitness::Unasked,
    };
    match read.columnar_answers.get(&index) {
        Some(columnar) => typed_wire::columnar_answer_to_wire(answer, columnar, witness, resume, read.memory.memory()),
        None => typed_wire::sealed_answer_to_wire(answer, witness, resume, read.memory.memory()),
    }.map_err(|status| unanswered(&status))
}

/// Why a read has no page although its rows were read. An answer that needs more memory than the node ever gives to one read
/// names that limit, so the caller asks for a smaller page. Every other failure may pass.
fn unanswered(status: &tonic::Status) -> Reason {
    rtdb_wire::grpc::decode_status_anomaly(status)
        .filter(|error| error.is(&rtdb_budget::errors::READ_OVER_MEMORY.kind))
        .map_or(Reason::Unavailable(proto::Empty {}), |error| crate::protocol::lifecycle::refusal(&error))
}

#[test]
fn only_an_answer_that_never_fits_names_the_memory_limit() {
    use rtdb_budget::errors::{MEMORY_BUDGET_EXCEEDED, READ_OVER_MEMORY};
    let told = |code| unanswered(&rtdb_wire::grpc::anomaly(rtdb_value::error::Anomaly::from_code(code, "refused")));
    let Reason::LimitExceeded(limit) = told(READ_OVER_MEMORY) else { panic!("a read that never fits names its limit") };
    assert_eq!(limit.kind(), proto::refusal::LimitKind::MemoryBudget);
    assert_eq!(told(MEMORY_BUDGET_EXCEEDED), Reason::Unavailable(proto::Empty {}));
    assert_eq!(unanswered(&tonic::Status::internal("no rows")), Reason::Unavailable(proto::Empty {}));
}

/// Early transport refusal for the completed projection, including recipes and clock evidence.
/// gRPC also limits the enclosing reply. The caller's logical ceiling applies independently per answer.
pub(crate) fn bounded_read_page(page: proto::ReadPage, limit: u64) -> Outcome<proto::ReadPage> {
    let bytes = prost::Message::encoded_len(&page);
    pages_step::bounded_read(page, bytes, limit).map_err(|limit| Reason::LimitExceeded(proto::refusal::LimitExceeded {
        kind: proto::refusal::LimitKind::PageBytes.into(),
        limit: Some(limit),
        feed_item: None,
    }))
}

pub fn query_work(work: &rtdb_query::sections::read::QueryWork) -> proto::QueryWork {
    let access = typed_wire::work::access_to_wire(work.access);
    let executor = executor_to_wire(work.executor);
    let exact_fallback = fallback_to_wire(work.exact_fallback);
    proto::QueryWork {
        exact_fallback: exact_fallback as i32,
        executor: executor as i32,
        served_by_replica: None,
        join: work.join.map(|join| proto::JoinWork {
            left_rows_examined: join.left_rows_examined,
            right_rows_examined: join.right_rows_examined,
            right_probes: join.right_probes,
        }),
        access: access as i32,
        index: work.index.clone(),
        secondary_index: work.secondary_index.clone(),
        index_entries: work.index_entries,
        rows_examined: work.rows_examined,
        rows_returned: work.rows_returned,
        ranked_candidates: work.ranked_candidates,
        sections_read: work.sections_read,
        serve_ns: work.serve_ns,
        exact: work.exact,
        member_roots: work.member_roots,
        submit: None,
        plan: work.plan.as_ref().map(typed_wire::work::plan_receipt_to_wire),
    }
}

fn executor_to_wire(executor: rtdb_read::read::Executor) -> proto::query_work::Executor {
    use proto::query_work::Executor as Wire;
    use rtdb_read::read::Executor;

    match executor {
        Executor::TypedPages | Executor::StrictScan => page_executor(executor),
        Executor::IndexOnlyCount | Executor::IndexOnlyRows => index_executor(executor),
        Executor::PrimaryColumnar | Executor::PrimaryArrowFilter => primary_executor(executor),
        Executor::LateMaterialize => Wire::LateMaterialize,
    }
}

fn page_executor(executor: rtdb_read::read::Executor) -> proto::query_work::Executor {
    use proto::query_work::Executor as Wire;
    pages_step::page_executor(matches!(executor, rtdb_read::read::Executor::StrictScan), Wire::StrictScan, Wire::TypedPages)
}

fn index_executor(executor: rtdb_read::read::Executor) -> proto::query_work::Executor {
    use proto::query_work::Executor as Wire;
    pages_step::index_executor(matches!(executor, rtdb_read::read::Executor::IndexOnlyCount), Wire::IndexOnlyCount, Wire::IndexOnlyRows)
}

fn primary_executor(executor: rtdb_read::read::Executor) -> proto::query_work::Executor {
    use proto::query_work::Executor as Wire;
    pages_step::primary_executor(matches!(executor, rtdb_read::read::Executor::PrimaryColumnar), Wire::PrimaryColumnar, Wire::PrimaryArrowFilter)
}

fn fallback_to_wire(fallback: Option<rtdb_read::read::ExactFallback>) -> proto::query_work::ExactFallback {
    use proto::query_work::ExactFallback as Wire;
    use rtdb_read::read::ExactFallback;

    match fallback {
        None => Wire::Unspecified,
        Some(ExactFallback::ReaderScope) => Wire::ReaderScope,
        Some(ExactFallback::NoActiveRouter) => Wire::NoActiveRouter,
    }
}

/// The evidence of position zero, which no frame made.
pub fn genesis_cut_evidence() -> proto::ReadCutEvidence {
    proto::ReadCutEvidence { anchor: Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {})), ..Default::default() }
}

/// The identity of the frame at `at` of `packet`, with the frame under the Exact seal of its batch.
pub fn frame_cut_evidence(packet: &CommittedPacket, at: Lsn) -> rtdb_value::error::Result<proto::ReadCutEvidence> {
    use proto::read_cut_evidence::{Anchor, Record};
    let ExactFrame { sealed, frame, .. } = exact_frame(packet, at)?;
    let frame_digest = bytes::Bytes::copy_from_slice(&opening_at(packet, at)?.header.digest());
    Ok(proto::ReadCutEvidence {
        anchor: Some(Anchor::Record(Record { frame_digest })), sealed: Some(sealed), certificate: None, frame: Some(frame),
    })
}

/// The signed birth record that opens the cut its database was born at.
pub fn birth_cut_evidence(birth: &CommittedPacket) -> rtdb_value::error::Result<proto::ReadCutEvidence> {
    use proto::read_cut_evidence::{Anchor, Birth};
    let proto::ForkBirthEvidence { sealed, frame } = fork_birth(birth)?;
    let frame_digest = bytes::Bytes::copy_from_slice(&birth_opening(birth)?.header.digest());
    Ok(proto::ReadCutEvidence { anchor: Some(Anchor::Birth(Birth { frame_digest })), sealed, certificate: None, frame })
}

/// Encodes both strict scan evidence forms without an independent cut anchor.
pub fn strict_scan_evidence(
    read: &AdapterRows, scan: &rtdb_adapter_feeds::feeds::ScanPage,
) -> rtdb_value::error::Result<(proto::ReadCutEvidence, Option<rtdb_read::query::ScanCertificateOpening>)> {
    use rtdb_adapter_api::evidence::certificate;
    let Some(CutCommit::Frame { at, packet }) = &read.commit else {
        return Err(rtdb_frame_evidence::certificate::Invalid::SingleLog.anomaly());
    };
    let mut certificate = certificate::encode_single_log(read.cut.basis.position(), &committed_frame(packet, *at)?)?;
    let opening = certificate::reduce_scan(&mut certificate, scan.window, scan.predecessor.as_ref());
    Ok((proto::ReadCutEvidence { certificate: Some(certificate), ..Default::default() }, opening))
}


#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rtdb_changes::changes::PutOrigin;
    use rtdb_schema::model::TableDef;
    use {rtdb_storage_encoding::id::TableRef, rtdb_value::{time::Interval, timestamp::Timestamp}};

    use super::*;
    use std::sync::Arc;
    use crate::protocol::interests::Admission;
    use rtdb_domain::scope::{ScopeFilter};

    #[test]
    fn a_drop_suppresses_row_edits_and_strips_surviving_events_of_prior_images() {
        use pages_step::{TouchProjection::{ClearBefore, Keep, Skip}, project_touch};

        assert_eq!(project_touch(true, false, true), Skip);
        assert_eq!(project_touch(true, false, false), ClearBefore);
        assert_eq!(project_touch(true, true, true), Keep);
        assert_eq!(project_touch(true, true, false), Keep);
        assert_eq!(project_touch(false, false, false), Skip);
        assert_eq!(project_touch(false, false, true), Skip);
        assert_eq!(project_touch(false, true, false), Skip);
        assert_eq!(project_touch(false, true, true), Skip);
    }

    #[test]
    fn final_read_charge_includes_every_recipe_and_protobuf_length_prefix() {
        let mut page = proto::ReadPage {
            answers: vec![proto::Answer::default(), proto::Answer::default()],
            complete: true,
            ..Default::default()
        };
        let early = prost::Message::encoded_len(&page) as u64;
        page.answers[1].witness = Some(proto::QueryWitness { recipe: vec![1; 128].into(), ..Default::default() });
        let exact = prost::Message::encoded_len(&page) as u64;
        assert!(exact > early + 128);
        for cap in [early, exact - 1] {
            let Reason::LimitExceeded(error) = bounded_read_page(page.clone(), cap).unwrap_err() else { panic!() };
            assert_eq!(error.kind(), proto::refusal::LimitKind::PageBytes);
            assert_eq!(error.limit, Some(cap));
            assert!(error.feed_item.is_none());
        }
        assert_eq!(bounded_read_page(page.clone(), exact).unwrap(), page);
    }

    #[test]
    fn two_answers_fit_individually_even_when_their_envelope_exceeds_the_logical_limit() {
        use rtdb_read::{query::Answer, read::{AdapterRow, AnswerCharge}};
        let cap = size_of::<u64>() as u64;
        let mut page = proto::ReadPage::default();
        for count in [1, 2] {
            let answer: Answer<AdapterRow> = Answer::Count(count);
            let mut charge = AnswerCharge::new(Some(cap));
            charge.materialized(&answer, None);
            assert!(charge.fits());
            page.answers.push(proto::Answer { witness: Some(proto::QueryWitness { recipe: vec![1; 128].into(), ..Default::default() }), ..Default::default() });
        }
        assert!(prost::Message::encoded_len(&page) as u64 > cap);
        assert!(bounded_read_page(page, MAX_GRPC_MESSAGE_BYTES as u64).is_ok());
    }

    #[test]
    fn wire_read_cannot_relabel_an_equal_position() {
        use rtdb_storage_encoding::coord::{Cut, TimedCut};

        let cut = TimedCut { basis: Cut::new([1; 16], 35), system_time: Timestamp(100) };
        let wire = timed_cut_to_wire(DatabaseId([1; 16]), cut).unwrap();
        assert_eq!(DatabaseId::from_slice(&wire.database_id), Some(cut.basis.database));
        assert_eq!(wire.position, Some(35));
        assert!(matches!(timed_cut_to_wire(DatabaseId([2; 16]), cut), Err(Reason::IncompleteHistory(_))));
    }

    /// A definition that no drop ends.
    fn standing(defined: Defined) -> FeedDefinition { FeedDefinition { defined: Some(defined), through: u64::MAX } }

    /// A source that records the key ranges each table's read asks for.
    #[derive(Default)]
    struct Recording(
        Mutex<Vec<(String, Vec<(Vec<u8>, Option<Vec<u8>>)>)>>,
        Vec<rtdb_adapter_feeds::feeds::AdapterTouch>,
        Vec<rtdb_adapter_feeds::feeds::events::Marker>,
    );

    #[async_trait::async_trait]
    impl TypedChangeSource for Recording {
        async fn definition(&self, table: &TableName, _: u64, _: bool) -> Outcome<FeedDefinition> {
            Ok(standing(Defined::fresh(TableDef { table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None })))
        }

        async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> {
            self.0.lock().unwrap().push((request.table.table.clone(), request.ranges));
            let through = self.1.last().map_or(0, |touch| touch.at)
                .max(self.2.last().map_or(0, |marker| marker.position.at.0));
            let times = self.1.iter().map(|touch| (touch.at, Timestamp(7)))
                .chain(self.2.iter().map(|marker| (marker.position.at.0, Timestamp(7))))
                .chain([(through, Timestamp(7))]).collect();
            Ok(AdapterChanges::Touches {
                seen: through, through, through_event: None, touches: self.1.clone(), markers: self.2.clone(), times,
                named_by: None,
                memory: Arc::new(rtdb_adapter_feeds::read_files::ReadBudget::new(1024).unwrap()),
            })
        }
        async fn seal_positioned_page(&self, _: &mut proto::RowChangePage) -> Outcome<()> { Ok(()) }
    }

    fn selection(name: &str, places: &[&[u8]]) -> rtdb_changes::interest::Selection {
        rtdb_changes::interest::Selection {
            table: TableName::new("app", name).unwrap(),
            partition_in: places.iter().map(|place| place.to_vec()).collect(),
            partition_prefixes: Default::default(),
            filter: None,
            projection: rtdb_changes::interest::ChangeProjection::Full,
        }
    }

    fn place_range(place: &[u8]) -> (Vec<u8>, Option<Vec<u8>>) {
        let start = rtdb_storage_encoding::row_key::row_key(place, &[]);
        let mut end = start.clone();
        *end.last_mut().unwrap() += 1;
        (start, Some(end))
    }

    async fn read(interests: &InterestIndex) -> Vec<(String, Vec<(Vec<u8>, Option<Vec<u8>>)>)> {
        let source = Recording::default();
        let read = TypedChangesRead { interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: None };
        project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap();
        source.0.into_inner().unwrap()
    }

    #[tokio::test]
    async fn a_keyed_feed_delivers_its_signed_marker_without_opening_the_ordinary_scan() {
        use rtdb_domain::cell::KeyHashRange;

        struct KeyedMarkers(Recording);
        #[async_trait::async_trait]
        impl TypedChangeSource for KeyedMarkers {
            async fn definition(&self, table: &TableName, after: u64, inside: bool) -> Outcome<FeedDefinition> { self.0.definition(table, after, inside).await }

            async fn touches(&self, _: AdapterChangesRequest) -> Outcome<AdapterChanges> {
                panic!("a keyed interest never opens an ordinary scan");
            }

            async fn keyed_touches(&self, request: AdapterChangesRequest, keyed: &KeyedSelection) -> Outcome<AdapterChanges> {
                assert_eq!(keyed.place(), b"home");
                assert_eq!(request.columns, Some(Default::default()));
                self.0.touches(request).await
            }
            async fn seal_positioned_page(&self, _: &mut proto::RowChangePage) -> Outcome<()> { Ok(()) }
        }

        let range = KeyHashRange::new(0, 100).unwrap();
        let mut interests = InterestIndex::default();
        assert!(interests.register_authority(21, Admission::request(ScopeFilter::Database), None));
        let keyed = KeyedSelection::new(selection("items", &[b"home"]).table, b"home".to_vec(), range, true).unwrap();
        interests.register_target(21, Target::Keyed(keyed), 21, None).unwrap();
        let receipt = [7; 32];
        let marker = rtdb_adapter_feeds::feeds::events::Marker {
            position: rtdb_adapter_feeds::feeds::events::EventPosition { at: Version(2), key: receipt },
            table: TableRef::new("app", "items"),
        };
        let source = KeyedMarkers(Recording(Mutex::default(), Vec::new(), vec![marker]));
        let read = TypedChangesRead {
            interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: Some(ChangeLimits::default()),
        };
        let RowChangeResponse::Page(page) = project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap()
            else { panic!("expected a keyed page"); };
        assert!(page.range_completeness.is_empty());
        let event = &page.groups[0].events[0];
        assert_eq!(event.interest, Some(21));
        assert_eq!(event.writer_receipt.as_ref().unwrap().event_key.as_ref(), &receipt[..]);
    }

    /// The rows of an ordinary interest are read in full, so only a keyed scan names a line. The page starts at the caller's
    /// cursor, and the loss ends at the last version that the line cannot name.
    #[tokio::test]
    async fn a_page_names_the_history_that_its_keyed_scan_cannot() {
        use rtdb_domain::cell::KeyHashRange;

        struct Unsigned(Recording);
        #[async_trait::async_trait]
        impl TypedChangeSource for Unsigned {
            async fn definition(&self, table: &TableName, after: u64, inside: bool) -> Outcome<FeedDefinition> { self.0.definition(table, after, inside).await }

            async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> { self.0.touches(request).await }

            async fn keyed_touches(&self, request: AdapterChangesRequest, _: &KeyedSelection) -> Outcome<AdapterChanges> {
                let mut page = self.0.touches(request).await?;
                let AdapterChanges::Touches { named_by, .. } = &mut page else { panic!("the fixture answers with touches") };
                *named_by = Some(Default::default());
                Ok(page)
            }
            async fn seal_positioned_page(&self, _: &mut proto::RowChangePage) -> Outcome<()> { Ok(()) }
        }

        let marker = rtdb_adapter_feeds::feeds::events::Marker {
            position: rtdb_adapter_feeds::feeds::events::EventPosition { at: Version(2), key: [7; 32] },
            table: TableRef::new("app", "items"),
        };
        let source = Unsigned(Recording(Mutex::default(), Vec::new(), vec![marker]));
        let range = KeyHashRange::new(0, 100).unwrap();
        for (keyed, expected) in [(false, LeftOut::Nothing), (true, LeftOut::Unrecorded)] {
            let mut interests = InterestIndex::default();
            interests.register_scoped(1, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
            if keyed {
                assert!(interests.register_authority(21, Admission::request(ScopeFilter::Database), None));
                let keyed = KeyedSelection::new(selection("items", &[b"home"]).table, b"home".to_vec(), range, false).unwrap();
                interests.register_target(21, Target::Keyed(keyed), 21, None).unwrap();
            }
            let read = TypedChangesRead {
                interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None,
                event_pages: Some(ChangeLimits::default()),
            };
            let RowChangeResponse::Page(page) = project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap()
                else { panic!("expected a page"); };
            assert_eq!(typed_wire::changes::left_out(&page).unwrap(), expected, "keyed: {keyed}");
        }
    }

    #[tokio::test]
    async fn a_feed_whose_interests_name_two_places_reads_only_their_keys() {
        let mut interests = InterestIndex::default();
        interests.register_scoped(1, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
        interests.register_scoped(2, selection("items", &[b"away"]), ScopeFilter::Database, None).unwrap();
        assert_eq!(read(&interests).await, vec![("items".to_owned(), vec![place_range(b"away"), place_range(b"home")])]);
    }

    #[tokio::test]
    async fn an_every_place_interest_widens_its_table_to_every_key() {
        let mut interests = InterestIndex::default();
        interests.register_scoped(1, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
        interests.register_scoped(2, selection("items", &[]), ScopeFilter::Database, None).unwrap();
        interests.register_scoped(3, selection("other", &[b"home"]), ScopeFilter::Database, None).unwrap();
        assert_eq!(read(&interests).await, vec![
            ("items".to_owned(), Vec::new()),
            ("other".to_owned(), vec![place_range(b"home")]),
        ]);
    }

    #[tokio::test]
    async fn hosted_changes_keep_the_storage_bounds_of_a_range_erase() {
        let place = b"a\xff";
        let (start, end) = rtdb_storage_encoding::row_key::row_prefix_range(place).unwrap();
        let point = rtdb_storage_encoding::row_key::row_key(place, b"id");
        let point_end = [point.as_slice(), &[0u8]].concat();
        let erase = |ordinal, key, end| rtdb_adapter_feeds::feeds::AdapterTouch {
            origin: PutOrigin::Unstated, transition_cut: None,
            at: 1, event_key: [ordinal; 32], key, change: AdapterChange::Erase { end },
            before: Vec::new(), visible: true, withheld: false, latest_erasure: Some(1),
        };
        let source = Recording(Mutex::default(), vec![
            erase(1, start.clone(), end.clone()),
            erase(2, point, Some(point_end)),
        ], Vec::new());
        let mut interests = InterestIndex::default();
        interests.register_scoped(1, selection("items", &[place]), ScopeFilter::Database, None).unwrap();
        let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: None };
        let RowChangeResponse::Page(page) = project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap()
            else { panic!("expected a page") };
        let [range, point] = page.groups[0].events.as_slice() else { panic!("expected a range and a point") };
        assert_eq!(range.primary_key.as_ref(), start.as_slice());
        assert_eq!(range.event, Some(proto::row_event::Event::ErasedRange(proto::ByteRange {
            start: start.into(), end: end.clone().map(Into::into),
        })));
        assert_eq!(rtdb_storage_encoding::row_key::split_key(&point.primary_key).unwrap().1, b"id");
        assert!(matches!(point.event, Some(proto::row_event::Event::Erased(_))));

        let table = TableName::new("app", "items").unwrap();
        let decoded = typed_wire::changes::from_wire(&page, &BTreeMap::new(), |_| Some(&ChangeProjection::Full)).unwrap().remove(0);
        assert_eq!(decoded.events[0].change, HostedChange::ErasedRange {
            table, place: place.to_vec(), id: Vec::new(), end,
        });
    }

    #[tokio::test]
    async fn an_erase_that_names_no_row_reaches_every_interest_of_a_table_read_whole() {
        let source = Recording(Mutex::default(), vec![rtdb_adapter_feeds::feeds::AdapterTouch {
            origin: PutOrigin::Unstated, transition_cut: None,
            at: 1, event_key: [1; 32], key: Vec::new(), change: AdapterChange::Erase { end: None },
            before: Vec::new(), visible: true, withheld: false, latest_erasure: Some(1),
        }], Vec::new());
        let mut interests = InterestIndex::default();
        interests.register_scoped(1, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
        interests.register_scoped(2, selection("items", &[]), ScopeFilter::Database, None).unwrap();
        let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: None };
        let RowChangeResponse::Page(page) = project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap()
            else { panic!("expected a page") };
        let events = &page.groups[0].events;
        assert_eq!(events.iter().map(|event| event.interest.unwrap()).collect::<Vec<_>>(), [1, 2]);
        let every_key = proto::ByteRange { start: rtdb_storage_encoding::row_key::row_key(b"", b"").into(), end: None };
        assert!(events.iter().all(|event| event.event == Some(proto::row_event::Event::ErasedRange(every_key.clone()))));
        typed_wire::changes::from_wire(&page, &BTreeMap::new(), |_| Some(&ChangeProjection::Full)).unwrap();
    }

    /// A source whose one table holds one delete at `home` in batch 1, which a scope reading the label `red` is denied.
    #[derive(Default)]
    struct Labelled(Mutex<Vec<ScopeFilter>>, u8);

    #[async_trait::async_trait]
    impl TypedChangeSource for Labelled {
        async fn definition(&self, table: &TableName, _: u64, _: bool) -> Outcome<FeedDefinition> {
            Ok(standing(Defined::fresh(TableDef { table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None })))
        }

        async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> {
            let denied = !request.scope.access().is_allowed();
            self.0.lock().unwrap().push(request.scope);
            let touches = (1..=self.1.max(1)).rev().map(|id| rtdb_adapter_feeds::feeds::AdapterTouch {
                origin: PutOrigin::Unstated, transition_cut: None,
                at: 1,
                event_key: [id; 32],
                key: rtdb_storage_encoding::row_key::row_key(b"home", &[id]),
                change: AdapterChange::Delete,
                before: Vec::new(),
                visible: !denied,
                withheld: false,
                latest_erasure: None,
            }).collect();
            Ok(AdapterChanges::Touches {
                seen: 1, through: 1, through_event: None, touches, markers: Vec::new(), times: BTreeMap::from([(1, Timestamp(7))]),
                named_by: None,
                memory: Arc::new(rtdb_adapter_feeds::read_files::ReadBudget::new(1024).unwrap()),
            })
        }
        async fn seal_positioned_page(&self, _: &mut proto::RowChangePage) -> Outcome<()> { Ok(()) }
    }


    /// A delete that shows a label reader the image it ended, and is not visible itself, is what an erased put leaves. It says
    /// nothing to a selection that did not take the image. An ordinary delete, which is visible, names its row there too.
    #[tokio::test]
    async fn an_erased_put_is_told_only_to_a_selection_that_took_the_image_it_ended() {
        use rtdb_read::filter::{Column, Compare, Filter};
        use rtdb_schema::model::Value;

        let mut interests = InterestIndex::with_scope(ScopeFilter::Database);
        for (interest, id) in [(1, b"one"), (2, b"two")] {
            let filter = Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(id.to_vec()) });
            interests.register(interest, rtdb_changes::interest::Selection { filter, ..selection("items", &[b"home"]) }, 0, None).unwrap();
        }
        for (visible, expected) in [(false, &[1][..]), (true, &[1, 2])] {
            let cells = rtdb_storage_encoding::ordered::StructFields::from([(
                rtdb_schema::model::KEY_PREFIX.to_owned(), rtdb_storage_encoding::value::Value::Binary(b"home".to_vec()),
            )]);
            let source = Recording(Mutex::default(), vec![rtdb_adapter_feeds::feeds::AdapterTouch {
                origin: PutOrigin::Unstated, transition_cut: None,
                at: 1, event_key: [1; 32], key: rtdb_storage_encoding::row_key::row_key(b"home", b"one"),
                change: AdapterChange::Delete, before: vec![(Interval::ALL, cells)], visible, withheld: false, latest_erasure: None,
            }], Vec::new());
            let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: None };
            let RowChangeResponse::Page(page) = project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap()
                else { panic!("a row change page") };
            let told = page.groups.iter().flat_map(|group| &group.events).map(|event| event.interest.unwrap()).collect::<Vec<_>>();
            assert_eq!(told, expected);
        }
    }

    #[tokio::test]
    async fn full_interests_share_an_image_across_the_page() {
        let place = b"home";
        let id = b"one";
        let touch = |at, change, before| rtdb_adapter_feeds::feeds::AdapterTouch {
            origin: PutOrigin::Unstated, transition_cut: Some(rtdb_storage_encoding::coord::Cut::new([1; 16], at)),
            at, event_key: [at as u8; 32], key: rtdb_storage_encoding::row_key::row_key(place, id),
            change, before, visible: true, withheld: false, latest_erasure: None,
        };
        let cells = rtdb_storage_encoding::ordered::StructFields::from([(
            rtdb_schema::model::KEY_PREFIX.to_owned(), rtdb_storage_encoding::value::Value::Binary(place.to_vec()),
        )]);
        let source = Recording(Mutex::default(), vec![
            touch(1, AdapterChange::Put { cells: cells.clone(), valid: Interval::ALL }, vec![]),
            touch(2, AdapterChange::Delete, vec![(Interval::ALL, cells)]),
        ], Vec::new());
        let mut interests = InterestIndex::with_scope(ScopeFilter::Database);
        for interest in [1, 2] {
            interests.register(interest, selection("items", &[place]), 0, None).unwrap();
        }
        let read = TypedChangesRead {
            interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: Some(ChangeLimits::default()),
        };
        let RowChangeResponse::Page(page) = project_typed_changes(&source, DatabaseId([1; 16]), read).await.unwrap()
            else { panic!("a row change page") };
        let table = TableName::new("app", "items").unwrap();
        let def = source.definition(&table, 0, false).await.unwrap().defined.unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(typed_wire::rows::decode(&def.def, &page.rows[0].arrow_ipc).unwrap().len(), 1);
        assert_eq!(page.groups.len(), 2);
        for events in &page.groups {
            assert_eq!(events.events.iter().map(|event| event.interest.unwrap()).collect::<Vec<_>>(), [1, 2]);
        }
        assert!(page.groups[0].events.iter().all(|event| event.event == Some(proto::row_event::Event::Put(0))));
        assert!(page.groups[1].events.iter().all(|event| event.before == [0]));
        for (matched, group) in page.groups.iter().enumerate() {
            let evidence = |index: usize| group.events[index].transition.as_ref().unwrap();
            assert_eq!(evidence(0).matched as usize, matched);
            assert_ne!(evidence(0).binding, evidence(1).binding);
        }
    }

    #[tokio::test]
    async fn projected_interests_share_only_identical_images_and_keep_the_original_receipt() {
        use rtdb_read::filter::{Column, Compare, Filter};
        use rtdb_schema::model::{ColumnDef, ColumnType, Value};
        use rtdb_storage_encoding::{ordered::StructFields, value::Value as Stored};
        use proto::row_event::Event;

        struct Products { width: usize, full: bool, masked: bool }

        #[async_trait::async_trait]
        impl TypedChangeSource for Products {
            async fn definition(&self, table: &TableName, after: u64, inside: bool) -> Outcome<FeedDefinition> {
                let mut def = Recording::default().definition(table, after, inside).await?.defined.unwrap();
                def.def.columns = ["body", "title", "notes"].map(|name| ColumnDef {
                    name: name.into(), ty: ColumnType::Utf8, nullable: name == "title", backfill: None,
                }).into();
                Ok(standing(def))
            }

            async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> {
                assert_eq!(request.columns, (!self.full).then(|| ["body".into(), "title".into()].into()));
                let cells = StructFields::from([
                    ("_key_prefix".into(), Stored::Binary(b"home".to_vec())),
                    ("body".into(), Stored::Utf8("lamp".into())),
                    ("notes".into(), Stored::Utf8("x".repeat(self.width))),
                ]);
                let mut after = cells.clone();
                after.insert("title".into(), Stored::Utf8("desk".into()));
                let touch = rtdb_adapter_feeds::feeds::AdapterTouch {
                    at: 1, event_key: [7; 32], key: rtdb_storage_encoding::row_key::row_key(b"home", b"id"),
                    change: AdapterChange::Put { cells: after, valid: Interval::ALL },
                    before: if self.masked { Vec::new() } else { vec![(Interval::ALL, cells)] },
                    origin: PutOrigin::Written { masked: self.masked }, transition_cut: Some(rtdb_storage_encoding::coord::Cut::new([1; 16], 1)), visible: true, withheld: false, latest_erasure: None,
                };
                Recording(Mutex::default(), vec![touch], Vec::new()).touches(request).await
            }
            async fn seal_positioned_page(&self, _: &mut proto::RowChangePage) -> Outcome<()> { Ok(()) }
        }

        let mut interests = InterestIndex::with_scope(ScopeFilter::Database);
        let mut chosen = selection("products", &[b"home"]);
        chosen.filter = Some(Filter::Compare {
            column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("lamp".into()),
        });
        chosen.projection = ChangeProjection::Columns(["title".into()].into());
        for id in [1, 2] { interests.register(id, chosen.clone(), 0, None).unwrap(); }
        let database = DatabaseId([1; 16]);
        let mut narrow = None;
        for width in [1, 16384] {
            let source = Products { width, full: false, masked: false };
            let read = TypedChangesRead {
                interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None,
                event_pages: Some(ChangeLimits::default()),
            };
            let RowChangeResponse::Page(page) = project_typed_changes(&source, database, read).await.unwrap()
                else { panic!("projected change") };
            assert_eq!(page.rows.len(), 1);
            let images = typed_wire::changes::decode_images_untyped(&page.rows).unwrap();
            let images = &images[&chosen.table];
            assert_eq!(images.len(), 2);
            assert!(images.iter().all(|image| image.projected));
            assert_eq!(images[0].row.columns, BTreeMap::from([("title".into(), Value::Null)]));
            assert_eq!(images[1].row.columns, BTreeMap::from([("title".into(), Value::Utf8("desk".into()))]));
            assert!(page.groups[0].events.iter().all(|event| event.before == [0] && event.event == Some(Event::Put(1))));
            if let Some(first) = &narrow { assert_eq!(first, &page); }
            narrow = Some(page);
        }
        let narrow = narrow.unwrap();
        let mut source = Products { width: 16384, full: false, masked: true };
        let read = TypedChangesRead {
            interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: None,
        };
        assert!(matches!(project_typed_changes(&source, database, read).await, Err(Reason::IncompleteHistory(_))));

        interests.register(3, selection("products", &[b"home"]), 0, None).unwrap();
        source.full = true;
        source.masked = false;
        let read = TypedChangesRead {
            interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None,
            event_pages: Some(ChangeLimits::default()),
        };
        let RowChangeResponse::Page(mut page) = project_typed_changes(&source, database, read).await.unwrap()
            else { panic!("mixed page") };
        assert_eq!(page.rows.len(), 2);
        let [first, second, full] = page.groups[0].events.as_slice() else { panic!("three deliveries") };
        assert_eq!(first.before, second.before);
        assert_ne!(first.before, full.before);
        assert_eq!(first.writer_receipt, full.writer_receipt);
        assert_eq!(first.writer_receipt, narrow.groups[0].events[0].writer_receipt);
        let projection = |id| interests.get(id).map(|selection| &selection.projection);
        let tables = BTreeMap::from([(chosen.table.clone(), source.definition(&chosen.table, 0, false).await.unwrap().defined.unwrap())]);
        let decoded = typed_wire::changes::from_wire(&page, &tables, projection).unwrap();
        for event in &decoded[0].events {
            let cut = rtdb_storage_encoding::coord::Cut::new(database.0, 1);
            let held = event.check_transition(interests.get(event.interest).unwrap(), cut).unwrap().unwrap();
            assert_eq!(held.matched, 1);
            assert!(event.check_transition(&chosen, rtdb_storage_encoding::coord::Cut::new([2; 16], 1)).is_err());
        }
        let HostedChange::Row(change) = &decoded[0].events[2].change else { panic!("full image") };
        assert_eq!(change.before[0].columns["notes"], Value::Utf8("x".repeat(16384)));
        assert!(!change.before[0].columns.contains_key("title"));
        let read = TypedChangesRead {
            interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None,
            event_pages: Some(ChangeLimits { events: 2, ..Default::default() }),
        };
        let RowChangeResponse::Page(prefix) = project_typed_changes(&source, database, read).await.unwrap()
            else { panic!("partial commit") };
        assert_eq!(prefix.through_event.as_ref().unwrap().interest, 2);
        assert_eq!(prefix.rows, narrow.rows);
        let mut split = narrow.groups;
        for event in &mut split[0].events { event.transition = None; }
        assert_eq!(prefix.groups, split);
        let suffix = TypedChangesRead {
            interests: &interests, after: 1, through: None, limit_groups: 0, after_event: prefix.through_event.as_ref(),
            event_pages: Some(ChangeLimits::default()),
        };
        let RowChangeResponse::Page(suffix) = project_typed_changes(&source, database, suffix).await.unwrap()
            else { panic!("resumed commit") };
        let mut resumed = full.clone();
        resumed.transition = None;
        assert_eq!(suffix.groups[0].events, [resumed]);
        assert_eq!(suffix.rows.len(), 1);
        assert!(!suffix.rows[0].projected);
        assert!(suffix.through_event.is_none());

        let mut swapped = page.clone();
        // The full stream can precede this projection in the table's index space.
        let Some(Event::Put(projected_put)) = first.event.as_ref() else { panic!("projected put") };
        assert_ne!(first.before, [*projected_put]);
        swapped.groups[0].events[0].before = vec![*projected_put];
        let misrouted = typed_wire::changes::from_wire(&swapped, &tables, projection).unwrap();
        assert!(misrouted[0].events[0].check_transition(&chosen, rtdb_storage_encoding::coord::Cut::new(database.0, 1)).is_err());
        swapped.groups[0].events[0].before.clear();
        assert!(typed_wire::changes::from_wire(&swapped, &tables, projection).is_err());
        let wrong = full.before.clone();
        page.groups[0].events[0].before = wrong;
        assert!(typed_wire::changes::from_wire(&page, &tables, projection).is_err());
    }

    #[tokio::test]
    async fn hosted_changes_bound_count_and_bytes_inside_one_commit() {
        let mut interests = InterestIndex::default();
        interests.register_scoped(1, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
        interests.register_scoped(2, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
        let source = Labelled(Mutex::default(), 3);
        let database = DatabaseId([1; 16]);
        let limits = ChangeLimits { events: 1, ..Default::default() };
        let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: Some(limits) };
        let RowChangeResponse::Page(first) = project_typed_changes(&source, database, read).await.unwrap()
            else { panic!("first fragment") };
        let first_event = &first.groups[0].events[0];
        assert_eq!((rtdb_storage_encoding::row_key::split_key(&first_event.primary_key).unwrap().1, first_event.interest), (&[1][..], Some(1)));
        let after = first.through_event.as_ref().unwrap();
        assert_eq!(after.event_key, first_event.writer_receipt.as_ref().unwrap().event_key);

        let bytes = prost::encoding::message::encoded_len(3, &first.groups[0]) as u32;
        let limits = ChangeLimits { bytes: bytes - 1, ..Default::default() };
        let resume = TypedChangesRead { interests: &interests, after: 1, through: Some(1), limit_groups: 0, after_event: Some(after), event_pages: Some(limits) };
        let RowChangeResponse::Page(next) = project_typed_changes(&source, database, resume).await.unwrap()
            else { panic!("resumed fragment") };
        assert_eq!(next.after_event.as_ref(), Some(after));
        assert_eq!(next.through.as_ref().unwrap().position, Some(1));
        assert_eq!(next.groups[0].events.len(), 1);
        assert_eq!(next.groups[0].events[0].interest, Some(2));
        assert_eq!(next.groups[0].events[0].writer_receipt, first_event.writer_receipt);
        assert_eq!(next.through_event.as_ref().unwrap().interest, 2);
    }

    #[test]
    fn a_fragmented_delivery_spends_one_slot_without_crossing_the_group() {
        use pages_step::take_delivery;
        assert_eq!(take_delivery(1, 1, 3, 4), Some((4, 0)));
        assert_eq!(take_delivery(1, 0, 3, 4), None);
        assert_eq!(take_delivery(1, 1, 0, 4), None);
        assert_eq!(take_delivery(1, 1, 4, 4), None);
        assert_eq!(take_delivery(usize::MAX, 1, 1, usize::MAX), None);
    }

    #[test]
    fn every_access_path_round_trips_through_the_refusal_work_decoder() {
        use prost::Message as _;
        use rtdb_read::read::AccessPath::*;
        use typed_wire::work::validate_wire_refusal_query_work;

        for path in [
            NoAccess, PartitionSeek, PrimaryKeySeek, OrderedIndexSeek, UnitsSeek, WholeTable,
            Text, VectorExact, VectorApproximate, Spatial, Fuse, Total,
        ] {
            let work = proto::QueryWork { access: typed_wire::work::access_to_wire(path) as i32, ..Default::default() };
            let decoded = proto::QueryWork::decode(work.encode_to_vec().as_slice()).unwrap();
            assert_eq!(validate_wire_refusal_query_work(&decoded).unwrap(), path);
        }
        assert!(validate_wire_refusal_query_work(&proto::QueryWork::default()).is_err());
    }

    #[test]
    fn a_shortened_page_keeps_only_its_last_complete_delivery() {
        use pages_step::{Tail, prefix_end};
        let last = |shown, delivery| Some(Tail { at: 7, shown, held: 3, delivery });
        let receipt = ([4u8; 32], u64::MAX);
        assert_eq!(prefix_end(1, 2, 9, last(2, Some(receipt))), Some((7, Some(receipt))));
        assert_eq!(prefix_end(1, 2, 9, last(2, None)), None);
        assert_eq!(prefix_end(1, 2, 9, last(3, None)), Some((7, None)));
        assert_eq!(prefix_end(1, 2, 9, last(4, Some(receipt))), None);
        assert_eq!(prefix_end(0, 2, 9, last(0, None)), None);
        assert_eq!(prefix_end(2, 2, 9, last(2, Some(receipt))), None);
        assert_eq!(prefix_end(2, 2, 9, last(3, Some(receipt))), Some((9, None)));
        assert_eq!(prefix_end::<u64>(0, 0, 9, None), Some((9, None)));
    }

    #[test]
    fn a_sealed_reply_must_shrink_again_even_after_its_groups_fit() {
        assert_eq!(delivery_budget(5, 8, 8, 10), DeliveryBudget::Fits);
        assert_eq!(delivery_budget(5, 9, 8, 10), DeliveryBudget::Retry(2));
        assert_eq!(delivery_budget(5, 11, 10, 10), DeliveryBudget::Retry(2));
        assert_eq!(delivery_budget(2, 11, 12, 10), DeliveryBudget::Retry(1));
        assert_eq!(delivery_budget(1, 10, 8, 10), DeliveryBudget::Fits);
        for count in [0, 1] {
            assert_eq!(delivery_budget(count, 11, 12, 10), DeliveryBudget::TooLarge);
        }
    }

    #[test]
    fn positioned_page_counts_a_fragmented_before_and_put_projection_once_at_byte_equality() {
        use rtdb_schema::model::{ValidTime, Value};

        let table = TableName::new("app", "items").unwrap();
        let tables = BTreeMap::from([(table.clone(), Defined::fresh(TableDef {
            table: table.clone(),
            columns: vec![rtdb_schema::model::ColumnDef {
                name: "data".into(), ty: rtdb_schema::model::ColumnType::Utf8, nullable: false, backfill: None,
            }],
            indexes: Vec::new(), valid_mode: true.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        }))]);
        let event = |interest, text: &str, from, to| {
            let row = |data: &str| Arc::new(Row {
                key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: b"id".to_vec() },
                valid: ValidTime { from, to: Some(to) }, expires: None, units: Default::default(),
                columns: BTreeMap::from([("data".to_owned(), Value::Utf8(data.repeat(1024)))]),
            });
            InterestChange {
                transition: None,
                replaced: Replaced::NotStated,
                interest,
                writer_receipt: Some(proto::ChangeWriterReceipt {
                    commit: Some(proto::Cut { database_id: to_wire(DatabaseId([1; 16])), position: Some(1), time_micros: Some(5) }),
                    event_key: vec![2; 32].into(),
                }),
                change: HostedChange::Row(RowChange {
                    table: table.clone(), place: b"home".to_vec(), id: b"id".to_vec(),
                    before: vec![row("before")], action: ChangeAction::Put(row(text)),
                }),
            }
        };
        let deliveries = vec![event(4, "left", 1, 2), event(4, "right", 2, 3), event(9, "next", 1, 2)];
        let bytes = encode_groups([(Version(1), &deliveries[..2])], &tables, |_| Some(&ChangeProjection::Full)).unwrap().encoded_len();
        assert!(encode_groups([(Version(1), deliveries.as_slice())], &tables, |_| Some(&ChangeProjection::Full)).unwrap().encoded_len() > bytes);

        for (events, soft_bytes) in [(1, bytes), (2, bytes), (2, bytes - 1)] {
            let limits = ChangeLimits { groups: 0, events, bytes: soft_bytes.try_into().unwrap() };
            let mut groups = BTreeMap::from([(1, deliveries.clone())]);
            let (encoded, at, next, count) = bounded_groups(&mut groups, &tables, limits, bytes, 1, |_| Some(&ChangeProjection::Full)).unwrap();
            assert_eq!(encoded.encoded_len(), bytes);
            assert_eq!(count, 1);
            assert_eq!(at, 1);
            assert_eq!(next, Some(proto::ChangeEventPosition { event_key: vec![2; 32].into(), interest: 4 }));
            let page = proto::RowChangePage {
                groups: encoded.groups, rows: encoded.rows,
                left_out: Some(typed_wire::changes::left_out_to_wire(LeftOut::Nothing)), ..Default::default()
            };
            let groups = typed_wire::changes::from_wire(&page, &tables, |_| Some(&ChangeProjection::Full)).unwrap();
            let delivered = &groups[0].events;
            assert_eq!(delivered.len(), 2);
            assert!(delivered.iter().all(|event| event.interest == 4));
        }

        let receipt = deliveries[0].writer_receipt.clone().unwrap();
        let mut groups = BTreeMap::from([(1, deliveries)]);
        let refusal = bounded_groups(&mut groups, &tables, ChangeLimits::default(), bytes - 1, 1, |_| Some(&ChangeProjection::Full))
            .err().expect("the full first delivery exceeds the hard maximum");
        let Reason::LimitExceeded(limit) = refusal else { panic!("expected a definite page-byte refusal") };
        assert_eq!(limit.kind(), proto::refusal::LimitKind::PageBytes);
        assert_eq!(limit.limit, Some((bytes - 1) as u64));
        let Some(proto::refusal::feed_item_position::Position::Row(position)) =
            limit.feed_item.and_then(|item| item.position) else { panic!("expected the original row delivery") };
        assert_eq!(position.commit, receipt.commit);
        assert_eq!(position.event, Some(proto::ChangeEventPosition { event_key: receipt.event_key, interest: 4 }));
    }

    #[tokio::test]
    async fn archive_range_completeness_excludes_the_partial_commit_and_advances_on_empty_ranges() {
        let mut interests = InterestIndex::default();
        interests.register_scoped(1, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
        interests.register_scoped(2, selection("items", &[b"idle"]), ScopeFilter::Database, None).unwrap();
        let touches = (1..=2).map(|key| rtdb_adapter_feeds::feeds::AdapterTouch {
            origin: PutOrigin::Unstated, transition_cut: None,
            at: 9, event_key: [key; 32], key: rtdb_storage_encoding::row_key::row_key(b"home", &[key]),
            change: AdapterChange::Delete, before: Vec::new(), visible: true, withheld: false, latest_erasure: None,
        }).collect();
        let source = Recording(Mutex::default(), touches, Vec::new());
        let database = DatabaseId([1; 16]);
        let limits = ChangeLimits { events: 1, ..Default::default() };
        let read = TypedChangesRead { interests: &interests, after: 8, through: None, limit_groups: 0, after_event: None, event_pages: Some(limits) };
        let RowChangeResponse::Page(first) = project_typed_changes(&source, database, read).await.unwrap() else { panic!("expected a page") };
        let event = first.through_event.as_ref().unwrap();
        let decoded = |page: &proto::RowChangePage| page.range_completeness.iter().map(|mark| {
            let range = mark.range.as_ref().unwrap();
            (mark.interest, (range.start.to_vec(), range.end.as_ref().map(|end| end.to_vec())), mark.complete_through)
        }).collect::<Vec<_>>();
        assert_eq!(decoded(&first), [(1, place_range(b"home"), 8), (2, place_range(b"idle"), 8)]);
        let resume = TypedChangesRead { interests: &interests, after: 9, through: None, limit_groups: 0, after_event: Some(event), event_pages: Some(limits) };
        let RowChangeResponse::Page(second) = project_typed_changes(&source, database, resume).await.unwrap() else { panic!("expected a page") };
        assert!(second.through_event.is_none());
        assert_eq!(decoded(&second), [(1, place_range(b"home"), 9), (2, place_range(b"idle"), 9)]);
    }

    #[tokio::test]
    async fn positioned_change_pages_reuse_an_erased_events_receipt_without_returning_its_key() {

        let touch = |key, change, visible| rtdb_adapter_feeds::feeds::AdapterTouch {
            origin: PutOrigin::Unstated, transition_cut: None,
            at: 1, event_key: [key; 32], key: rtdb_storage_encoding::row_key::row_key(b"home", &[key]), change,
            before: Vec::new(), visible, withheld: false, latest_erasure: None,
        };
        let mut interests = InterestIndex::default();
        for id in [1, 2] {
            interests.register_scoped(id, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
        }
        interests.register_scoped(3, selection("items", &[b"elsewhere"]), ScopeFilter::Database, None).unwrap();
        let limits = ChangeLimits { events: 1, ..Default::default() };
        let database = DatabaseId([1; 16]);
        let mut readable = touch(1, AdapterChange::Delete, true);
        let first = Recording(Mutex::default(), vec![readable], Vec::new());
        let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: Some(limits) };
        let RowChangeResponse::Page(first) = project_typed_changes(&first, database, read).await.unwrap()
            else { panic!("expected first page") };
        let original = first.groups[0].events[0].writer_receipt.as_ref().unwrap();

        let mut unnamed = touch(1, AdapterChange::ErasedUnnamed, true);
        unnamed.key.clear();
        let every = Recording(Mutex::default(), vec![unnamed], Vec::new());
        let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: None };
        let RowChangeResponse::Page(page) = project_typed_changes(&every, database, read).await.unwrap()
            else { panic!("expected the page of an erase before it names its rows") };
        let told = page.groups.iter().flat_map(|group| &group.events).collect::<Vec<_>>();
        assert_eq!(told.iter().map(|event| event.interest.unwrap()).collect::<std::collections::BTreeSet<_>>(), [1, 2, 3].into(), "whatever place it follows");
        assert!(told.len() == 3 && told.iter().all(|event| event.rows_named_later
            && event.event == Some(proto::row_event::Event::ErasedAddress(proto::Empty {}))));

        let sample = Recording(Mutex::default(), vec![touch(1, AdapterChange::ErasedSample, true)], Vec::new());
        for event_pages in [None, Some(limits)] {
            let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages };
            let RowChangeResponse::Page(page) = project_typed_changes(&sample, database, read).await.unwrap()
                else { panic!("expected the page of an erased sample") };
            let events = page.groups.iter().flat_map(|group| &group.events).collect::<Vec<_>>();
            assert!(!events.is_empty());
            assert!(events.iter().all(|event| event.event == Some(proto::row_event::Event::ErasedAddress(proto::Empty {}))
                && !event.rows_named_later && event.primary_key.is_empty()));
        }

        let erased = Recording(Mutex::default(), vec![
            touch(1, AdapterChange::ErasedImage, true),
            touch(2, AdapterChange::ErasedImage, false),
        ], Vec::new());
        let after = first.through_event.as_ref().unwrap();
        let read = TypedChangesRead { interests: &interests, after: 1, through: None, limit_groups: 0, after_event: Some(after), event_pages: Some(limits) };
        let RowChangeResponse::Page(next) = project_typed_changes(&erased, database, read).await.unwrap()
            else { panic!("expected resumed page") };
        let [event] = next.groups[0].events.as_slice() else { panic!("expected only the second delivery") };
        assert_eq!(event.event, Some(proto::row_event::Event::ErasedAddress(proto::Empty {})));
        assert_eq!(event.interest, Some(2));
        let receipt = event.writer_receipt.as_ref().unwrap();
        assert_eq!((&receipt.commit, &receipt.event_key), (&original.commit, &original.event_key));
        assert!(event.primary_key.is_empty() && event.before.is_empty());
        assert!(next.rows.is_empty());
        assert!(next.through_event.is_none());
    }

    /// While the history names the row the event does too, on both kinds of page and only to an interest in its place. Once
    /// only the signed address is left, the event keeps its receipt and names no row.
    #[tokio::test]
    async fn a_masked_removal_names_its_row_until_only_its_signed_address_is_left() {
        let mut interests = InterestIndex::default();
        interests.register_scoped(1, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
        interests.register_scoped(2, selection("items", &[b"elsewhere"]), ScopeFilter::Database, None).unwrap();
        interests.register_scoped(3, selection("items", &[]), ScopeFilter::Database, None).unwrap();
        let named = Recording(Mutex::default(), vec![rtdb_adapter_feeds::feeds::AdapterTouch {
            origin: PutOrigin::Unstated, transition_cut: None,
            at: 1, event_key: [5; 32], key: rtdb_storage_encoding::row_key::row_key(b"home", b"gone"),
            change: AdapterChange::ErasedRemoval, before: Vec::new(), visible: true, withheld: false, latest_erasure: None,
        }], Vec::new());
        let unnamed = Recording(Mutex::default(), Vec::new(), vec![rtdb_adapter_feeds::feeds::events::Marker {
            position: rtdb_adapter_feeds::feeds::events::EventPosition { at: Version(1), key: [5; 32] },
            table: TableRef::new("app", "items"),
        }]);

        for event_pages in [None, Some(ChangeLimits::default())] {
            let read = || TypedChangesRead { interests: &interests, after: 0, through: Some(1), limit_groups: 0, after_event: None, event_pages };
            let RowChangeResponse::Page(page) = project_typed_changes(&named, DatabaseId([1; 16]), read()).await.unwrap()
                else { panic!("the change page") };
            let mut told = page.groups[0].events.iter().map(|event| event.interest.unwrap()).collect::<Vec<_>>();
            told.sort_unstable();
            assert_eq!(told, [1, 3]);
            for event in &page.groups[0].events {
                assert_eq!(event.event, Some(proto::row_event::Event::Erased(proto::Empty {})));
                assert_eq!(event.primary_key.as_ref(), rtdb_storage_encoding::row_key::row_key(b"home", b"gone").as_slice());
                assert!(event.before.is_empty());
            }
            assert!(page.rows.is_empty());
            let receipt = page.groups[0].events[0].writer_receipt.clone();

            let RowChangeResponse::Page(page) = project_typed_changes(&unnamed, DatabaseId([1; 16]), read()).await.unwrap()
                else { panic!("the page of signed addresses") };
            let [event] = page.groups[0].events.as_slice() else { panic!("only the whole-table interest") };
            assert_eq!((event.interest, &event.event), (Some(3), &Some(proto::row_event::Event::ErasedAddress(proto::Empty {}))));
            assert!(event.primary_key.is_empty() && event.before.is_empty() && !event.rows_named_later);
            assert_eq!(event.writer_receipt, receipt);
        }
    }

    #[tokio::test]
    async fn fully_purged_markers_resume_between_interests_without_row_material() {
        let mut interests = InterestIndex::default();
        for id in [1, 2] {
            interests.register_scoped(id, selection("items", &[]), ScopeFilter::Database, None).unwrap();
        }
        interests.register_scoped(3, selection("items", &[b"home"]), ScopeFilter::Database, None).unwrap();
        let marker = rtdb_adapter_feeds::feeds::events::Marker {
            position: rtdb_adapter_feeds::feeds::events::EventPosition { at: Version(1), key: [7; 32] },
            table: TableRef::new("app", "items"),
        };
        let source = Recording(Mutex::default(), Vec::new(), vec![marker]);
        let limits = ChangeLimits { events: 1, ..Default::default() };
        let db = DatabaseId([1; 16]);
        let read = TypedChangesRead { interests: &interests, after: 0, through: None, limit_groups: 0, after_event: None, event_pages: Some(limits) };
        let RowChangeResponse::Page(first) = project_typed_changes(&source, db, read).await.unwrap()
            else { panic!("expected first page") };
        let after = first.through_event.as_ref().unwrap();
        assert_eq!((after.event_key.as_ref(), after.interest), (&[7; 32][..], 1));

        let read = TypedChangesRead { interests: &interests, after: 1, through: None, limit_groups: 0, after_event: Some(after), event_pages: Some(limits) };
        let RowChangeResponse::Page(second) = project_typed_changes(&source, db, read).await.unwrap()
            else { panic!("expected second page") };
        let [event] = second.groups[0].events.as_slice() else { panic!("expected the second interest only") };
        assert_eq!(event.event, Some(proto::row_event::Event::ErasedAddress(proto::Empty {})));
        assert_eq!(event.interest, Some(2));
        assert_eq!(event.writer_receipt, first.groups[0].events[0].writer_receipt);
        assert!(event.primary_key.is_empty() && event.before.is_empty());
        assert!(second.rows.is_empty());
        assert!(second.through_event.is_none());

        let read = TypedChangesRead { interests: &interests, after: 0, through: Some(1), limit_groups: 0, after_event: None, event_pages: None };
        let RowChangeResponse::Page(whole) = project_typed_changes(&source, db, read).await.unwrap()
            else { panic!("expected a whole-commit page") };
        assert_eq!(whole.groups[0].events, [first.groups[0].events[0].clone(), event.clone()]);
        assert!(whole.rows.is_empty());
    }

    struct BoundedOwnerSource;

    #[async_trait::async_trait]
    impl TypedChangeSource for BoundedOwnerSource {
        async fn definition(&self, table: &TableName, after: u64, inside: bool) -> Outcome<FeedDefinition> {
            Recording::default().definition(table, after, inside).await
        }

        async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> {
            assert_eq!(request.scan_events, Some(1));
            let (through_event, markers) = match request.after_event {
                None => (Some([2; 32]), Vec::new()),
                Some(key) if key == [2; 32] => (Some([4; 32]), vec![rtdb_adapter_feeds::feeds::events::Marker {
                    position: rtdb_adapter_feeds::feeds::events::EventPosition { at: Version(1), key: [3; 32] },
                    table: request.table,
                }]),
                Some(key) if key == [3; 32] => (None, vec![rtdb_adapter_feeds::feeds::events::Marker {
                    position: rtdb_adapter_feeds::feeds::events::EventPosition { at: Version(1), key: [5; 32] },
                    table: request.table,
                }]),
                _ => panic!("unexpected source cursor"),
            };
            Ok(AdapterChanges::Touches {
                seen: 1, through: 1, through_event, touches: Vec::new(), markers, times: BTreeMap::from([(1, Timestamp(7))]),
                named_by: None,
                memory: Arc::new(rtdb_adapter_feeds::read_files::ReadBudget::new(1024).unwrap()),
            })
        }
        async fn seal_positioned_page(&self, _: &mut proto::RowChangePage) -> Outcome<()> { Ok(()) }
    }

    #[tokio::test]
    async fn latest_family_rows_share_a_cursor_with_ordinary_interests() {
        use rtdb_query::interest::PrefixRows;
        use rtdb_adapter_feeds::feeds::AdapterTouch;
        use rtdb_value::time::Interval;

        let put = |at, place: &[u8], id: &[u8]| AdapterTouch {
            origin: PutOrigin::Unstated, transition_cut: Some(rtdb_storage_encoding::coord::Cut::new([1; 16], at)),
            at, event_key: [at as u8; 32], key: rtdb_storage_encoding::row_key::row_key(place, id),
            change: AdapterChange::Put {
                cells: rtdb_storage_encoding::ordered::StructFields::from([(
                    rtdb_schema::model::KEY_PREFIX.to_owned(), rtdb_storage_encoding::value::Value::Binary(place.to_vec()),
                )]),
                valid: Interval::ALL,
            },
            before: Vec::new(), visible: true, withheld: false, latest_erasure: None,
        };
        let source = Recording(Mutex::new(Vec::new()), vec![
            put(1, b"seats\0a", b"head"),
            put(2, b"seats\0b", b"head"),
            put(3, b"seats\0a", b"head"),
            put(4, b"other\0a", b"head"),
        ], Vec::new());
        let mut interests = InterestIndex::default();
        assert!(interests.register_authority(0, Admission::request(ScopeFilter::Database), None));
        let ordinary = selection("items", &[b"seats\0a"]);
        let rows = PrefixRows::new(ordinary.table.clone(), b"seats".to_vec()).unwrap();
        interests.register(1, ordinary, 0, None).unwrap();
        interests.register_target(2, Target::LatestRows(rows), 0, None).unwrap();
        let read = |after| TypedChangesRead {
            interests: &interests, after, through: None, limit_groups: 0, after_event: None,
            event_pages: Some(ChangeLimits::default()),
        };
        let database = DatabaseId([1; 16]);
        let RowChangeResponse::Page(page) = project_typed_changes(&source, database, read(0)).await.unwrap()
            else { panic!("first page") };
        let delivered: Vec<_> = page.groups.iter().flat_map(|group| group.events.iter().map(|event| (group.at.unwrap(), event.interest.unwrap()))).collect();
        assert_eq!(delivered, [(1, 1), (2, 2), (3, 1), (3, 2)]);
        assert!(page.through_event.is_none());
        let through = page.through.unwrap().position.unwrap();
        assert_eq!(through, 4);
        let RowChangeResponse::Page(resumed) = project_typed_changes(&source, database, read(through)).await.unwrap()
            else { panic!("resumed page") };
        assert!(resumed.groups.is_empty());
    }

    #[tokio::test]
    async fn hosted_changes_only_publish_delivered_receipts_at_the_owner_frontier() {
        let mut interests = InterestIndex::default();
        interests.register_scoped(1, selection("items", &[]), ScopeFilter::Database, None).unwrap();
        let limits = ChangeLimits { events: 1, ..Default::default() };
        let database = DatabaseId([1; 16]);
        let read = |after, after_event| TypedChangesRead {
            interests: &interests, after, through: None, limit_groups: 0, after_event, event_pages: Some(limits),
        };
        let RowChangeResponse::Page(first) = project_typed_changes(&BoundedOwnerSource, database, read(0, None)).await.unwrap()
            else { panic!("expected first page") };
        let after = first.through_event.as_ref().unwrap();
        assert_eq!(after.event_key.as_ref(), &[3; 32]);
        assert_eq!(first.groups[0].events.len(), 1);
        assert_eq!(first.groups[0].events[0].writer_receipt.as_ref().unwrap().event_key, after.event_key);

        let RowChangeResponse::Page(next) = project_typed_changes(&BoundedOwnerSource, database, read(1, Some(after))).await.unwrap()
            else { panic!("expected resumed page") };
        assert_eq!(next.groups[0].events[0].writer_receipt.as_ref().unwrap().event_key.as_ref(), &[5; 32]);
        assert!(next.through_event.is_none());
    }

    #[test]
    fn an_expired_cursor_reports_the_restore_marker_and_a_marker_without_a_time_says_so() {
        use proto::{Reason, refusal::{cursor_expired::Restores}};
        use rtdb_adapter_feeds::feeds::ExpiredRestore;
        use rtdb_history::lineage::RestoreMark;
        use rtdb_value::timestamp::Timestamp;

        for (position, cap, expected) in [(0, 5, None), (3, i64::MIN, None), (3, 5, Some(5))] {
            let captured = ExpiredRestore::from(RestoreMark { position, cap: Timestamp(cap), at: 7 });
            let marker = proto::ChangesRestored { cap: Some(position), at: Some(7), cap_time_micros: expected };
            let refusal = cursor_expired(Default::default(), FeedEnd::Anew { at: 9 }, None, MissedRestores::Last(captured));
            let Reason::CursorExpired(expired) = refusal else { panic!("expected an expired cursor") };
            assert_eq!(expired.restores, Some(Restores::LastRestore(marker)));
        }
        // A refusal claims that no restore was missed only where the history was read.
        for (missed, expected) in [(MissedRestores::Never, Some(Restores::NoRestore(proto::Empty {}))), (MissedRestores::Unread, None)] {
            let Reason::CursorExpired(expired) = cursor_expired(Default::default(), FeedEnd::Anew { at: 9 }, None, missed) else { panic!("expected an expired cursor") };
            assert_eq!(expired.restores, expected);
        }
    }
}
