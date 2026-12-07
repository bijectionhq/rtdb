use std::collections::BTreeMap;

use bytes::Bytes;
use prost::Message;
use rtdb_auth::{CapabilityAdmission, Clock as _, VerifiedWorkloadGrant};
use rtdb_cell::pool_watch::{
    ChangeKind, PoolWatchLog,
    page::{self, Applied, Drain, Entry, PageSource, Position},
    row_feed::{RowChangesOutcome, RowDelta, RowKeySpace, RowOp, RowSelection, RowSnapshotCursor, matches_row_selections},
};
use rtdb_fold_persisted::row_deadlines::{FiredPosition, RowAddress};
use rtdb_identity::capability::Target;
use rtdb_log::head_feed::RowDueNotice;
use rtdb_log::feed_key::FeedInterval;
use rtdb_value::id::TableRef;
use uuid::Uuid;

use super::{*, subscription::store_interval};
use super::super::sealed_changes;

enum RowDrainError {
    Rescan,
    Refusal(Reason),
}

impl From<Reason> for RowDrainError {
    fn from(reason: Reason) -> Self {
        Self::Refusal(reason)
    }
}

pub(super) fn parse_selections(wire: &[proto::RowFeedSelection]) -> Reply<Vec<RowSelection>> {
    if wire.len() > rtdb_log::feed_key::MAX_ROW_SELECTIONS {
        return Err(Reason::Unsupported(proto::refusal::Unsupported {
            feature: "pool watch exceeds max_row_selections".into(),
        }));
    }
    wire.iter()
        .map(|selection| {
            if selection.key_space != proto::RowKeySpace::Data as i32 {
                return Err(Reason::Unsupported(proto::refusal::Unsupported {
                    feature: "unsupported row feed key space".into(),
                }));
            }
            let table = selection
                .table
                .as_ref()
                .map(|table| TableRef::new(&table.schema, &table.name));
            Ok(RowSelection {
                key_space: RowKeySpace::Data,
                table,
                prefix: selection.prefix.to_vec(),
            })
        })
        .collect()
}

fn wire_row_change(delta: RowDelta) -> proto::RowChange {
    let database_id = Bytes::copy_from_slice(delta.database.as_bytes());
    let op = match delta.op {
        RowOp::Put(bytes) => proto::row_change::Op::Put(Bytes::from(bytes)),
        RowOp::Delete => proto::row_change::Op::Delete(Empty {}),
        RowOp::Counter(counter) => proto::row_change::Op::Counter(counter),
    };
    proto::RowChange {
        database_id: database_id.clone(),
        key_space: proto::RowKeySpace::Data as i32,
        table: Some(proto::Table { schema: delta.table.schema, name: delta.table.table }),
        row_key: Bytes::from(delta.row_key),
        cut: Some(proto::Cut { database_id, position: delta.position, time_micros: delta.time_micros }),
        ordinal: delta.ordinal,
        op: Some(op),
        fired_pending: Vec::new(),
    }
}

fn encode_row_databases(cursors: &BTreeMap<Uuid, u64>) -> Vec<proto::RowDatabaseCursor> {
    cursors
        .iter()
        .map(|(db, through)| proto::RowDatabaseCursor {
            database_id: Bytes::copy_from_slice(db.as_bytes()),
            through: *through,
        })
        .collect()
}

fn decode_row_databases(cursors: &[proto::RowDatabaseCursor]) -> Reply<BTreeMap<Uuid, u64>> {
    let mut map = BTreeMap::new();
    for cursor in cursors {
        let db = Uuid::from_slice(&cursor.database_id).map_err(|_| incomplete())?;
        map.insert(db, cursor.through);
    }
    Ok(map)
}

impl PoolWatch {
    pub(super) async fn resolve_row_scope(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        intervals: &[proto::FeedKeyInterval],
        database_id: Option<&[u8]>,
    ) -> Reply<(Vec<FeedInterval>, Vec<proto::FeedKeyInterval>, Option<Uuid>)> {
        if let Some(db_bytes) = database_id {
            let db = Uuid::from_slice(db_bytes).map_err(|_| {
                Reason::Unsupported(proto::refusal::Unsupported { feature: "invalid database id".into() })
            })?;
            let db_interval = self.confirm_interval(node, principal, db).await.map_err(|error| refusal(&error))?;
            if intervals.is_empty() {
                let wire = vec![store_interval(db_interval.clone())];
                return Ok((vec![db_interval], wire, Some(db)));
            }
            let ranges: Vec<_> = intervals.iter().map(interval).collect();
            if !ranges.iter().any(|range| range.contains(&db_interval.start)) {
                return Err(Reason::Forbidden(Empty {}));
            }
            return Ok((ranges, intervals.to_vec(), Some(db)));
        }
        let ranges: Vec<_> = intervals.iter().map(interval).collect();
        Ok((ranges, intervals.to_vec(), None))
    }

    pub(super) async fn sample_row_baseline(
        &self,
        node: &NodeHeads,
        log: &PoolWatchLog,
        ranges: &[FeedInterval],
        wire_intervals: Vec<proto::FeedKeyInterval>,
        row_selections: Vec<proto::RowFeedSelection>,
        database_id: Option<Bytes>,
    ) -> Reply<proto::PoolWatchPosition> {
        let heads = log.head_tails(ranges).await.map_err(head_feed_refusal)?;
        let mut keeper_streams = Vec::new();
        let replayable = row_selections.is_empty() && database_id.is_none();
        if let Some(watch) = node.access.keeper_watch() {
            let (view, queries) = keeper_ranges::queries(watch, log.scope(), ranges, &[]).await?;
            let mut owners = stream::iter(queries)
                .map(|query| async move {
                    let cursor = watch.watch_owner_tail(&query.route, view).await
                        .map_err(|error| refusal(&keeper_refusal(error)))?;
                    let mut wire = keeper_ranges::wire_cursor(&query.interval, &cursor, &[]);
                    if replayable {
                        keeper_ranges::bind_vector(watch, &cursor, &mut wire, None).await
                            .map_err(|error| refusal(&keeper_refusal(error)))?;
                    }
                    Ok::<_, Reason>(wire)
                }).buffered(IN_FLIGHT);
            while let Some(cursor) = owners.next().await { keeper_streams.push(cursor?); }
        }
        Ok(proto::PoolWatchPosition {
            cell: node.access.cell().into(),
            pool: self.pool.clone(),
            intervals: wire_intervals,
            root_set_version: self.roots.version(),
            next_source: 0,
            keeper_streams,
            head_shards: heads
                .into_iter()
                .map(|tail| proto::HeadFeedCursor {
                    shard: tail.shard, sequence: tail.sequence, through: tail.sequence, replay_base: tail.base,
                })
                .collect(),
            row_selections,
            database_id,
            row_databases: Vec::new(),
            row_snapshot: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn snapshot_row_changes(
        &self, node: &NodeHeads, principal: &Principal, db: Uuid, page: rtdb_cell::pool_watch::row_feed::RowSnapshotPage,
    ) -> Reply<Vec<proto::RowChange>> {
        let mut rows = Vec::with_capacity(page.rows.len());
        let Some(reader) = node.sealed_changes_reader.get().filter(|_| !page.rows.is_empty()) else {
            return Ok(page.rows.into_iter().map(wire_row_change).collect());
        };
        let address = |delta: &RowDelta| RowAddress { table: delta.table.clone(), row_key: delta.row_key.clone() };
        let (epoch, mut pending) = node.access.snapshot_row_dues(
            reader, &self.pool, db, page.cut_position, page.rows.iter().map(address),
        ).await.map_err(sealed_changes::sealed_error)?;
        for delta in page.rows {
            let fired = pending.remove(&address(&delta)).unwrap_or_default();
            let mut wire = wire_row_change(delta);
            for row in fired {
                wire.fired_pending.push(self.wire_row_due(node, principal, db, epoch, row, None).await?);
            }
            rows.push(wire);
        }
        Ok(rows)
    }

    async fn snapshot_page(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        grant: &VerifiedWorkloadGrant,
        capability: &CapabilityAdmission,
        ranges: &[FeedInterval],
        database: Option<Uuid>,
        selections: &[RowSelection],
        mut position: proto::PoolWatchPosition,
        snapshot_reset: bool,
    ) -> Reply<ReadPage> {
        let reader = node.row_feed_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        let mut row_databases = decode_row_databases(&position.row_databases)?;
        let resume = match &position.row_snapshot {
            Some(resume) => {
                let db = Uuid::from_slice(&resume.database_id).map_err(|_| incomplete())?;
                let table = resume.table.as_ref().ok_or_else(incomplete)?;
                Some((
                    db,
                    RowSnapshotCursor {
                        table: TableRef::new(&table.schema, &table.name),
                        after_key: resume.after_key.to_vec(),
                    },
                ))
            }
            None => None,
        };
        let mut databases = reader
            .databases(&self.pool, ranges, database)
            .await
            .map_err(|error| refusal(&error))?;
        databases.sort_by_key(|(_, db)| *db);
        let mut row_changes: Vec<proto::RowChange> = Vec::new();
        let mut used_bytes = 0usize;
        let mut next_resume: Option<proto::RowSnapshotResume> = None;

        'dbs: for (feed_key, db) in databases {
            if let Some((resume_db, _)) = &resume
                && db < *resume_db
            {
                continue;
            }
            let now = (&self.clock).now();
            grant.admit_feed_change(&feed_key, now).map_err(|_| Reason::Forbidden(Empty {}))?;
            capability.check(now).map_err(|error| refusal(&error))?;
            let db_after = resume.as_ref().filter(|(resume_db, _)| *resume_db == db).map(|(_, cursor)| cursor);
            let remaining = CHANGE_BYTES.saturating_sub(used_bytes);
            let Some(page) = reader
                .snapshot(&self.pool, db, selections, db_after, remaining.max(1))
                .await
                .map_err(|error| refusal(&error))?
            else {
                continue;
            };
            row_databases.entry(db).or_insert(page.cut_position);
            let mut last_pushed: Option<(TableRef, Vec<u8>)> = None;
            let database_resume = page.resume.clone();
            for wire in self.snapshot_row_changes(node, principal, db, page).await? {
                let table = wire.table.as_ref().map(|table| TableRef::new(&table.schema, &table.name)).ok_or_else(incomplete)?;
                let key = wire.row_key.to_vec();
                let len = wire.encoded_len();
                let field_bytes = 1 + prost::length_delimiter_len(len) + len;
                if !row_changes.is_empty() && used_bytes.saturating_add(field_bytes) > CHANGE_BYTES {
                    if let Some((prev_table, prev_key)) = last_pushed {
                        next_resume = Some(proto::RowSnapshotResume {
                            database_id: Bytes::copy_from_slice(db.as_bytes()),
                            table: Some(proto::Table { schema: prev_table.schema, name: prev_table.table }),
                            after_key: Bytes::from(prev_key),
                        });
                    } else if let Some(prev) = row_changes.last() {
                        next_resume = Some(proto::RowSnapshotResume {
                            database_id: prev.database_id.clone(),
                            table: prev.table.clone(),
                            after_key: prev.row_key.clone(),
                        });
                    }
                    break 'dbs;
                }
                used_bytes = used_bytes.saturating_add(field_bytes);
                last_pushed = Some((table, key));
                row_changes.push(wire);
            }
            if let Some(db_resume) = database_resume {
                next_resume = Some(proto::RowSnapshotResume {
                    database_id: Bytes::copy_from_slice(db.as_bytes()),
                    table: Some(proto::Table { schema: db_resume.table.schema, name: db_resume.table.table }),
                    after_key: Bytes::from(db_resume.after_key),
                });
                break;
            }
        }

        position.row_databases = encode_row_databases(&row_databases);
        position.row_snapshot = next_resume;
        capability.check((&self.clock).now()).map_err(|error| refusal(&error))?;
        let snapshot_complete = position.row_snapshot.is_none();
        let page = proto::PoolWatchPage {
            changes: Vec::new(),
            position: Some(position),
            pool_lifecycle: Vec::new(),
            row_changes,
            snapshot_complete,
            snapshot_reset,
            row_dues: Vec::new(),
        };
        Ok(ReadPage { page, full: !snapshot_complete })
    }

    pub(super) async fn poll_row_feed(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        request: proto::PoolWatchRequest,
    ) -> Reply<ReadPage> {
        let grant = principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
        let selections = parse_selections(&request.row_selections)?;
        let (ranges, wire_intervals, database) = self
            .resolve_row_scope(node, principal, &request.intervals, request.database_id.as_deref())
            .await?;
        let target = database.map_or(Target::Feed(&ranges), |db| Target::Database(*db.as_bytes(), &ranges[0].start));
        let capability = self.admit(node, grant, &request.pool, &ranges, target).await?;
        let log = node.access.watch_log(&self.pool).map_err(|error| refusal(&error))?
            .ok_or(Reason::Unavailable(Empty {}))?;

        let Some(mut position) = request.position else {
            let baseline = self
                .sample_row_baseline(node, &log, &ranges, wire_intervals, request.row_selections, request.database_id)
                .await?;
            return self
                .snapshot_page(node, principal, grant, &capability, &ranges, database, &selections, baseline, true)
                .await;
        };

        if position.cell != node.access.cell()
            || position.pool != self.pool.as_str()
            || position.row_selections != request.row_selections
            || position.database_id != request.database_id
            || !ranges.iter().all(|range| position.intervals.iter().any(|existing| interval(existing).covers(range)))
        {
            return Err(Reason::Unsupported(proto::refusal::Unsupported {
                feature: "pool watch cursor does not cover the requested scope, intervals and row selections".into(),
            }));
        }

        if position.row_snapshot.is_some() {
            return self
                .snapshot_page(node, principal, grant, &capability, &ranges, database, &selections, position, false)
                .await;
        }

        let reader = node.row_feed_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        let prior_root_version = position.root_set_version;
        let mut row_databases = decode_row_databases(&position.row_databases)?;
        let mut row_changes: Vec<proto::RowChange> = Vec::new();
        let mut row_dues = Vec::new();
        let mut used_bytes = 0usize;
        let mut read_any = false;
        let mut full = false;

        loop {
            let mut sources = match self.sources(node, &log, &ranges, &position, false).await {
                Ok(sources) => sources,
                Err(Reason::CursorExpired(_)) => {
                    let baseline = self
                        .sample_row_baseline(
                            node, &log, &ranges, wire_intervals, request.row_selections, request.database_id,
                        )
                        .await?;
                    return self
                        .snapshot_page(node, principal, grant, &capability, &ranges, database, &selections, baseline, true)
                        .await;
                }
                Err(error) => return Err(error),
            };
            let mut context = (
                self,
                &log,
                reader.as_ref(),
                grant,
                &capability,
                ranges.as_slice(),
                database,
                selections.as_slice(),
                &mut row_databases,
                &mut row_changes,
                &mut used_bytes,
                &mut row_dues,
            );
            let drain = match page::drain(&mut sources, position.next_source, &mut context, |context, entry| {
                Box::pin(async move {
                    let (watch, log, reader, grant, capability, ranges, database, selections, row_databases, row_changes, used_bytes, row_dues) = context;
                    let reader: &dyn rtdb_cell::pool_watch::row_feed::RowFeedReader = *reader;
                    let used_bytes: &mut usize = &mut **used_bytes;
                    if !ranges.iter().any(|range| range.contains(entry.key())) {
                        return Ok::<_, RowDrainError>(Applied::Consumed);
                    }
                    let db = rtdb_log::log_address::database(entry.address());
                    if database.is_some_and(|target| target != db) {
                        return Ok(Applied::Consumed);
                    }
                    let now = (&watch.clock).now();
                    grant.admit_feed_change(entry.key(), now).map_err(|_| Reason::Forbidden(Empty {}))?;
                    capability.check(now).map_err(|error| refusal(&error))?;
                    match entry {
                        Entry::Head(change) => {
                            if let Some(observed) = &change.head
                                && !log.verify_head(&change.db, observed)
                            {
                                return Err(RowDrainError::Refusal(incomplete()));
                            }
                            match change.kind {
                                ChangeKind::RowDue => {
                                    let notice = RowDueNotice::decode(&change.detail).ok_or_else(incomplete)?;
                                    let storage = node.sealed_changes_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
                                    let key = FiredPosition { fired_at_millis: notice.fired_at_millis, event_id: notice.event_id };
                                    let due = node.access.visible_row_due(storage, &watch.pool, db, key).await.map_err(sealed_changes::sealed_error)?;
                                    let Some((epoch, row)) = due else { return Ok(Applied::Consumed); };
                                    if !matches_row_selections(selections, &row.row.table, &row.row.row_key) {
                                        return Ok(Applied::Consumed);
                                    }
                                    let wire = watch.wire_row_due(node, principal, db, epoch, row, Some((&change.shard, change.sequence))).await?;
                                    let len = wire.encoded_len();
                                    let bytes = 1 + prost::length_delimiter_len(len) + len;
                                    if used_bytes.saturating_add(bytes) > CHANGE_BYTES { return Ok(Applied::PageFull); }
                                    *used_bytes += bytes;
                                    row_dues.push(wire);
                                    Ok(Applied::Consumed)
                                }
                                ChangeKind::Restored => return Err(RowDrainError::Rescan),
                                ChangeKind::Forked if !row_databases.contains_key(&db) => {
                                    let remaining = CHANGE_BYTES.saturating_sub(*used_bytes);
                                    let Some(snap) = reader
                                        .snapshot(&watch.pool, db, selections, None, remaining.max(1))
                                        .await
                                        .map_err(|error| refusal(&error))?
                                    else {
                                        return Ok(Applied::Consumed);
                                    };
                                    if snap.resume.is_some() {
                                        return Err(RowDrainError::Rescan);
                                    }
                                    let cut = snap.cut_position;
                                    let encoded: Vec<(proto::RowChange, usize)> = watch.snapshot_row_changes(node, principal, db, snap).await?
                                        .into_iter()
                                        .map(|wire| {
                                            let len = wire.encoded_len();
                                            let bytes = 1 + prost::length_delimiter_len(len) + len;
                                            (wire, bytes)
                                        })
                                        .collect();
                                    let total: usize = encoded.iter().map(|(_, bytes)| *bytes).sum();
                                    if used_bytes.saturating_add(total) > CHANGE_BYTES {
                                        if row_changes.is_empty() {
                                            return Err(RowDrainError::Rescan);
                                        }
                                        return Ok(Applied::PageFull);
                                    }
                                    for (wire, bytes) in encoded {
                                        *used_bytes += bytes;
                                        row_changes.push(wire);
                                    }
                                    row_databases.insert(db, cut);
                                    Ok(Applied::Consumed)
                                }
                                ChangeKind::Created => {
                                    let after = *row_databases.entry(db).or_insert(0);
                                    if change.head.as_ref().is_some_and(|head| head.head.value.recorded().0 > after) {
                                        drain_database_deltas(
                                            reader, &watch.pool, db, selections, after, row_databases, row_changes, used_bytes,
                                        ).await
                                    } else {
                                        Ok(Applied::Consumed)
                                    }
                                }
                                ChangeKind::Dropped | ChangeKind::Lost | ChangeKind::Moved | ChangeKind::Split => {
                                    if let Some(after) = row_databases.get(&db).copied() {
                                        let applied = drain_database_deltas(
                                            reader, &watch.pool, db, selections, after, row_databases, row_changes, used_bytes,
                                        ).await?;
                                        if matches!(applied, Applied::PageFull) {
                                            return Ok(Applied::PageFull);
                                        }
                                    }
                                    row_databases.remove(&db);
                                    Ok(Applied::Consumed)
                                }
                                _ => {
                                    let after = row_databases.get(&db).copied().unwrap_or(0);
                                    drain_database_deltas(
                                        reader, &watch.pool, db, selections, after, row_databases, row_changes, used_bytes,
                                    ).await
                                }
                            }
                        }
                        Entry::Seal(change) => {
                            if !log.verify_keeper_entry(change) {
                                return Err(RowDrainError::Refusal(incomplete()));
                            }
                            let after = row_databases.get(&db).copied().unwrap_or(change.seal.previous_last.0);
                            drain_database_deltas(
                                reader, &watch.pool, db, selections, after, row_databases, row_changes, used_bytes,
                            ).await
                        }
                    }
                })
            })
            .await
            {
                Ok(drain) => drain,
                Err(RowDrainError::Rescan) => {
                    let baseline = self
                        .sample_row_baseline(
                            node, &log, &ranges, wire_intervals, request.row_selections, request.database_id,
                        )
                        .await?;
                    return self
                        .snapshot_page(node, principal, grant, &capability, &ranges, database, &selections, baseline, true)
                        .await;
                }
                Err(RowDrainError::Refusal(reason)) => return Err(reason),
            };

            let (offset, refill) = match drain {
                Some(Drain::Continue(next)) => (next, sources.iter().any(PageSource::needs_refill)),
                Some(Drain::Full(next)) => {
                    full = true;
                    (next, false)
                }
                None if read_any => break,
                None => return Err(incomplete()),
            };
            read_any = true;
            position.next_source = offset;
            position.head_shards.clear();
            position.keeper_streams.clear();
            for source in sources {
                match source.position() {
                    Some(Position::Head { shard, sequence, through }) => {
                        position.head_shards.push(proto::HeadFeedCursor { shard, sequence, through, replay_base: None });
                    }
                    Some(Position::Keeper { range, cursor, successors }) => {
                        position.keeper_streams.push(keeper_ranges::wire_cursor(&range, &cursor, &successors));
                    }
                    None => {}
                }
            }
            if keeper_ranges::advance_terminals(log.scope(), &ranges, &mut position.keeper_streams) {
                full = true;
                break;
            }
            if !refill {
                break;
            }
        }

        position.cell = node.access.cell().into();
        position.pool = self.pool.as_str().into();
        position.intervals = wire_intervals;
        position.row_selections = request.row_selections;
        position.database_id = request.database_id;
        position.row_databases = encode_row_databases(&row_databases);
        position.row_snapshot = None;
        capability.check((&self.clock).now()).map_err(|error| refusal(&error))?;
        let version = self.roots.version();
        let pool_lifecycle = (database.is_none() && version > prior_root_version)
            .then(|| proto::PoolWatchLifecycle {
                kind: ChangeKind::RootsRotated as i32,
                head: None,
                previous_scope: None,
                detail: Some(proto::pool_watch_lifecycle::Detail::RootsRotated(proto::PoolRootsRotated {
                    pool: self.pool.to_string(),
                    root_set_version: version,
                })),
            })
            .into_iter()
            .collect();
        position.root_set_version = version;
        let page = proto::PoolWatchPage {
            changes: Vec::new(),
            position: Some(position),
            pool_lifecycle,
            row_changes,
            snapshot_complete: true,
            snapshot_reset: false,
            row_dues,
        };
        Ok(ReadPage { page, full })
    }
}

#[allow(clippy::too_many_arguments)]
async fn drain_database_deltas(
    reader: &dyn rtdb_cell::pool_watch::row_feed::RowFeedReader,
    pool: &str,
    db: Uuid,
    selections: &[RowSelection],
    after: u64,
    row_databases: &mut BTreeMap<Uuid, u64>,
    row_changes: &mut Vec<proto::RowChange>,
    used_bytes: &mut usize,
) -> std::result::Result<Applied, RowDrainError> {
    match reader.deltas(pool, db, selections, after).await.map_err(|error| refusal(&error))? {
        RowChangesOutcome::Rescan => Err(RowDrainError::Rescan),
        RowChangesOutcome::Ended => {
            row_databases.remove(&db);
            Ok(Applied::Consumed)
        }
        RowChangesOutcome::Deltas { through, deltas, .. } => {
            let mut by_commit: BTreeMap<u64, Vec<RowDelta>> = BTreeMap::new();
            for delta in deltas {
                by_commit.entry(delta.position).or_default().push(delta);
            }
            let mut last_delivered = after;
            for (commit_pos, group) in by_commit {
                let encoded: Vec<(proto::RowChange, usize)> = group
                    .into_iter()
                    .map(|delta| {
                        let wire = wire_row_change(delta);
                        let len = wire.encoded_len();
                        let bytes = 1 + prost::length_delimiter_len(len) + len;
                        (wire, bytes)
                    })
                    .collect();
                let group_bytes: usize = encoded.iter().map(|(_, bytes)| *bytes).sum();
                if used_bytes.saturating_add(group_bytes) > CHANGE_BYTES {
                    if row_changes.is_empty() {
                        return Err(RowDrainError::Refusal(Reason::Unsupported(proto::refusal::Unsupported {
                            feature: "pool watch row change exceeds the page byte budget".into(),
                        })));
                    }
                    if last_delivered > after {
                        row_databases.insert(db, last_delivered);
                    }
                    return Ok(Applied::PageFull);
                }
                for (wire, bytes) in encoded {
                    *used_bytes = used_bytes.saturating_add(bytes);
                    row_changes.push(wire);
                }
                last_delivered = commit_pos;
            }
            row_databases.insert(db, through);
            Ok(Applied::Consumed)
        }
    }
}
