use rtdb_history::row_deadline::{FiredKey, RowAddress, RowRange};
use prost::Message;
use rtdb_cell::head_access::{PendingResume, PendingRowDuesError, PendingRowPosition, PendingScope, PendingWatermark, SealedChangesError};
use rtdb_cell::head_access::{ArmedDeadlinePosition, ArmedDueGate, Db, EventTimer, FiredDatabasePage, FiredDatabasePosition, FiredDue, FiredDueGate, FiredDuePosition, FiredRowDue, FiredSelection, FiredTables, HeadAccess, ListedDeadline, Pool, StandingDeadlines};
use rtdb_database::feeds::{ExpiredRestore, MissedRestores};
use rtdb_trust::trust_roots::AdmittedCapability;
use rtdb_typed::changes::FeedEnd;
use rtdb_value::{coord::WriterEpoch, id::TableRef, labels::ReaderScope, page::Cursor, timestamp::Timestamp};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_adapter_api::carried::{self, RestoredForm};
use crate::protocol::pages::{OpenedEnd, cursor_expired};
use crate::cell::row_due::RowDueStatement;
use crate::protocol::{PendingRowDuesResponse, decode::cell::{DecodedFiredSelection, FiredDeadlineTable}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_step;

use super::{page_step::{PENDING_CURSOR, PENDING_WATERMARK, Resumes, resumes, token_resumes}, told_step::{DuesTold, dues_told}, *};

impl NodeHeads {
    /// The listed deadlines whose rows stand now, each database judged once for the whole page.
    /// Only those whose resolved row passes `admits` are judged.
    pub(super) async fn clear_deadlines<D: ListedDeadline>(
        &self, pool: &str, listed: Vec<D>, admits: impl Fn(&RowAddress) -> bool + Send + Sync,
    ) -> Reply<Cleared<StandingDeadlines<D>>> {
        let reader = self.sealed_changes_reader.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        self.access.clear_deadlines(reader, pool, listed, admits).await.map_err(|error| refusal(&error))
    }
}

impl pool_watch::PoolWatch {
    pub(super) fn wire_row_due(
        &self, node: &NodeHeads, principal: &Principal, due: FiredRowDue, lineage: [u8; 16],
    ) -> Reply<proto::RowDueEvent> {
        let FiredRowDue { db: Db(database), id: _, writer_epoch, owner, row } = due;
        let armed = row.slot.armed;
        let statement = RowDueStatement {
            cell: node.access.cell().into(), pool: self.serving_pool().to_owned(), database: *database.as_bytes(), writer_epoch: writer_epoch.0,
            table: row.row.table, row_key: row.row.row_key, purpose: row.role, at_micros: armed.at_micros,
            fired_at_micros: row.slot.fired_at_micros, event_id: *armed.event_id.as_bytes(),
            edit_generation: *armed.event_id.as_bytes(),
            certificate: principal.capability().map(|cap| cap.subject_key()),
        };
        let ticket = self.sign_row_due(statement.clone())?;
        Ok(proto::RowDueEvent {
            scope: Some(proto::ServingScope::placed(
                proto::ScopeRef { database_id: Bytes::copy_from_slice(database.as_bytes()), writer_epoch: writer_epoch.0 },
                &statement.pool, &statement.cell,
            )),
            address: Some(proto::RowDeadlineAddress {
                table: Some(proto::Table { schema: statement.table.schema, name: statement.table.table }),
                row_key: statement.row_key.into(), purpose: statement.purpose,
            }),
            at_micros: statement.at_micros, fired_at_micros: statement.fired_at_micros,
            event_id: Bytes::copy_from_slice(&statement.event_id), edit_generation: Bytes::copy_from_slice(&statement.edit_generation),
            ticket, sequence: None,
            owner: Some(owner), lineage_id: Some(Bytes::copy_from_slice(&lineage)),
        })
    }
}

impl BoundHeads {
    pub async fn reaction_debt(&self, request: DecodedReactionDebt) -> Reply<(Cleared<proto::ReactionDebtObservation>, AnswerRelease)> {
        let database = request.database.uuid();
        let (admitted, pool, scope) = self.sealed_read_scope(database).await?;
        rtdb_typed::submit::reaction::require_read_scope(Some(&scope)).map_err(|_| Reason::Forbidden(Empty {}))?;
        let reader = self.heads.sealed_changes_reader.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let read = self.heads.access.reaction_debt(reader, &pool, admitted, &request.place).await
            .map_err(sealed_changes::sealed_error())?;
        if self.sealed_read_scope(database).await? != (admitted, pool, scope) { return Err(Reason::Unavailable(Empty {})); }
        let (read, closure) = read.split();
        let cut = read.through;
        let release = self.sealed_read_release(database).await?;
        Ok((closure.over(proto::ReactionDebtObservation {
            through: Some(proto::Cut {
                database_id: Bytes::copy_from_slice(read.holder.0.as_bytes()), position: Some(cut.basis.position()),
                time_micros: due_step::cut_time(cut.basis.position(), cut.system_time.0),
            }),
            slots_root: read.slots_root.map(|root| Bytes::copy_from_slice(&root)),
            armed: Some(read.debt.armed()),
            fired: Some(read.debt.fired()),
            earliest_armed_at_micros: read.debt.earliest_armed_at_micros(),
        }), release))
    }

    pub(super) async fn read_pending_row_dues(&self, request: DecodedPendingRowDues) -> Reply<(Cleared<PendingRowDuesResponse>, AnswerRelease)> {
        let database = Uuid::from_bytes(request.database.0);
        let (admitted, pool, reader_scope) = self.sealed_read_scope(database).await?;
        let raw_progress = reader_scope == ReaderScope::Unrestricted;
        let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        if !in_pool(watch.serving_pool(), &pool) { return Err(Reason::Unavailable(Empty {})); }
        let reader = self.heads.sealed_changes_reader.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let selection = RowRange {
            table: request.range.as_ref().and_then(|range| range.table.as_ref()),
            start: request.range.as_ref().map_or(&[], |range| range.start.as_ref()),
            end: request.range.as_ref().and_then(|range| range.end.as_deref()),
        };
        let scope = PendingScope { rows: selection, owner: request.owner, hashes: request.place_hash, reader: &reader_scope };
        let capture_error = |error| pending_capture_refusal(error, raw_progress);
        let capture = self.heads.access.open_pending_row_dues(reader, &pool, admitted, scope).await.map_err(capture_error)?;
        let tokens = capture.read_tokens();
        let selection = selection_binding(&request, &pool, self.heads.access.cell());
        let binding = Bytes::copy_from_slice(&Sha256::new_with_prefix(&selection).chain_update(capture.paging_context()).finalize());
        let resume = if let Some(bytes) = request.continuation.as_deref().or(request.watermark.as_deref()) {
            let payload = tokens.open_pending_dues(bytes).await.map_err(|_| reopen_pending_dues())?;
            let (tag, body) = payload.split_first().map_or((None, &[][..]), |(tag, body)| (Some(*tag), body));
            Some(match resumes(tag, request.continuation.is_some()) {
                Resumes::Cursor => PendingResume::Cursor(decode_cursor(body, &binding).map_err(|_| reopen_pending_dues())?),
                Resumes::Watermark => PendingResume::Watermark(decode_watermark(body, &binding).map_err(|_| reopen_pending_dues())?),
                Resumes::Refused => return Err(reopen_pending_dues()),
            })
        } else {
            None
        };
        let resumed_cut = match &resume {
            Some(PendingResume::Cursor(position)) => position.cut,
            Some(PendingResume::Watermark(watermark)) => watermark.cut,
            None => 0,
        };
        let database_id = Bytes::copy_from_slice(&request.database.0);
        let page = match capture.page(resume, request.limit).await {
            Ok(page) => page,
            Err(PendingRowDuesError::Restored(mark)) => {
                let restored = PendingRowDuesResponse::Restored(mark.map(|mark| (mark.cap, mark.at, mark.cap_time_micros)));
                let restored = capture.clear(restored).await.map_err(capture_error)?;
                if self.sealed_read_scope(database).await? != (admitted, pool, reader_scope) { return Err(Reason::Unavailable(Empty {})); }
                let release = self.sealed_read_release(database).await?;
                return Ok((restored, release));
            }
            Err(PendingRowDuesError::CursorExpired { last_restore }) => {
                capture.clear(()).await.map(drop).map_err(capture_error)?;
                if self.sealed_read_scope(database).await? != (admitted, pool, reader_scope) { return Err(Reason::Unavailable(Empty {})); }
                return Err(cursor_expired(database_id, FeedEnd::Anew { at: resumed_cut }, None,
                last_restore.map_or(MissedRestores::Never, |mark| MissedRestores::Last(ExpiredRestore {
                    cap: mark.cap.0, at: mark.at.0, cap_time: mark.cap_time_micros.map(Timestamp),
                }))));
            }
            Err(error) => return Err(capture_error(error)),
        };
        let through = raw_progress.then_some(proto::Cut { database_id, position: Some(page.cut), time_micros: page.time_micros });
        let (sealed, frame, inherited) = match through.as_ref().filter(|cut| due_step::cut_opens(cut.position)) {
            None => (None, None, None),
            Some(cut) => match OpenedEnd::of(page.opening, cut)? {
                OpenedEnd::Frame { sealed, frame } => (Some(sealed), Some(frame), None),
                OpenedEnd::Inherited(birth) => (None, None, Some(birth)),
            },
        };
        let mut dues = Vec::with_capacity(page.rows.len());
        for due in page.rows {
            dues.push(watch.wire_row_due(&self.heads, &self.principal, due, page.lineage)?);
        }
        let issuer = if due_step::issues_token(page.resume.is_some(), page.watermark.is_some()) {
            Some(tokens.issuer().await.map_err(|error| refusal(&error))?)
        } else {
            None
        };
        let seal = |tag, bytes: Bytes| -> Reply<Bytes> {
            let mut payload = Vec::with_capacity(due_step::token_room(bytes.len()));
            payload.push(tag);
            payload.extend_from_slice(&bytes);
            issuer.as_ref().ok_or(Reason::Unavailable(Empty {}))?
                .seal_pending_dues(&payload).map(Bytes::from).map_err(|error| refusal(&error))
        };
        let remainder = match page.resume {
            Some(resume) => proto::pending_row_dues_page::Remainder::Continuation(
                seal(PENDING_CURSOR, encode_cursor(resume, binding.clone()))?
            ),
            None => proto::pending_row_dues_page::Remainder::Complete(Empty {}),
        };
        let last_restore = page.last_restore.map(|mark| carried::restored_message(RestoredForm {
            cap: mark.cap.0, at: mark.at.0, cap_time: mark.cap_time_micros,
        }));
        let watermark = page.watermark.map(|watermark| seal(PENDING_WATERMARK, encode_watermark(watermark, binding))).transpose()?;
        if let Some(issuer) = &issuer {
            issuer.check_readable().await.map_err(|error| refusal(&error))?;
        }
        let page = PendingRowDuesResponse::Page(proto::PendingRowDuesPage {
            through, sealed, terminal: page.terminal, dues, remainder: Some(remainder), last_restore, watermark,
            inherited_restore: page.inherited_restore.map(|span| proto::InheritedRestore { cap: Some(span.cap), at: Some(span.marker) }),
            frame, inherited,
        });
        let page = capture.clear(page).await.map_err(capture_error)?;
        if self.sealed_read_scope(database).await? != (admitted, pool, reader_scope) { return Err(Reason::Unavailable(Empty {})); }
        let release = self.sealed_read_release(database).await?;
        Ok((page, release))
    }
}

fn reopen_pending_dues() -> Reason {
    Reason::CursorExpired(proto::refusal::CursorExpired { end: None, restores: None })
}

fn pending_capture_refusal(
    error: PendingRowDuesError,
    raw_progress: bool,
) -> Reason {
    match error {
        PendingRowDuesError::Read(error) => match dues_told(sealed_changes::unopened(&error), raw_progress) {
            DuesTold::Ended => gone(GoneCause::Ended),
            DuesTold::Gone | DuesTold::Error => sealed_changes::sealed_error()(error),
            DuesTold::AskAgain => Reason::Unavailable(Empty {}),
        },
        _ => Reason::Unavailable(Empty {}),
    }
}

pub(super) fn admit_deadline_disclosure(capability: &AdmittedCapability) -> Reply<()> {
    rtdb_auth::require_unrestricted_read(&capability.reader_scope())
        .map_err(|_| Reason::Unsupported(proto::refusal::Unsupported { feature: rtdb_auth::ROW_VISIBILITY.into() }))
}

/// Lists a due only where the capability reads the feed of its database, which covers every table and purpose there.
struct CapabilityGate<'a> {
    access: &'a HeadAccess,
    capability: &'a AdmittedCapability,
    member: Option<rtdb_domain::tenant::TenantMember<'a>>,
    now: logkeeper_contract::effects::WallTime,
    readable: std::collections::BTreeMap<Db, bool>,
}

impl CapabilityGate<'_> {
    async fn reads(&mut self, db: Db) -> rtdb_value::error::Result<bool> {
        if let Some(&known) = self.readable.get(&db) { return Ok(known); }
        let birth_key = self.access.admitted_birth_feed_key(db.0, self.member).await?;
        let reads = match &birth_key {
            Some((_, birth_key)) => self.capability.rights_on(AccessTarget::FeedOf { id: *db.0.as_bytes(), birth_key }, self.now)?.contains(Right::Read),
            None => false,
        };
        self.readable.insert(db, reads);
        Ok(reads)
    }
}

#[async_trait::async_trait]
impl FiredDueGate for CapabilityGate<'_> {
    // Read authority for the due's table is the same feed right as for an exact selection.
    async fn admits(&mut self, due: &FiredDue) -> rtdb_value::error::Result<bool> { self.reads(due.db).await }

    async fn admits_database(&mut self, db: Db) -> rtdb_value::error::Result<bool> { self.reads(db).await }
}

#[async_trait::async_trait]
impl ArmedDueGate for CapabilityGate<'_> {
    async fn admits(&mut self, db: Db) -> rtdb_value::error::Result<bool> { self.reads(db).await }
}

impl BoundHeads {
    fn admit_deadline_discovery(&self, pool: &Pool) -> Reply<(&pool_watch::PoolWatch, &AdmittedCapability)> {
        let watch = self.feed_watch()?;
        let capability = self.principal.capability();
        let reads = capability.map(|capability| Ok(capability.rights().contains(Right::Read)));
        watch.require_reach(&self.heads, pool.as_str(), capability, reads)?;
        let capability = capability.ok_or(Reason::Forbidden(Empty {}))?;
        capability.check(watch.wall.now()).map_err(|error| refusal(&error))?;
        admit_deadline_disclosure(capability)?;
        Ok((watch, capability))
    }

    async fn deadline_release(
        &self, pool: &Pool, databases: impl IntoIterator<Item = Uuid>,
    ) -> Reply<AnswerRelease> {
        let mut births = Vec::new();
        for database in databases {
            let (_, key) = self.heads.access.admitted_birth_feed_key(database, self.principal.tenant_member())
                .await.map_err(|error| refusal(&error))?.ok_or(Reason::Forbidden(Empty {}))?;
            births.push((*database.as_bytes(), key));
        }
        let (watch, _) = self.admit_deadline_discovery(pool)?;
        watch.release_directory(&self.heads, self.renewed().await?, DirectoryRead::Deadlines { pool: pool.as_str(), births: &births })
    }

    /// One page of the pool's armed row deadlines, selected by due time, table, row-key prefix and purpose.
    /// Each listed deadline's database feed must be readable by the admitted capability, and its row must stand. The page
    /// names each such database of which it could not judge a deadline.
    pub(super) async fn read_armed_deadlines(&self, request: DecodedArmedDeadlines) -> Reply<(Cleared<proto::ArmedDeadlinesPage>, AnswerRelease)> {
        let (watch, capability) = self.admit_deadline_discovery(&request.pool)?;
        let binding = armed_binding(&request, self.heads.access.cell());
        let resume = request.continuation.as_deref()
            .map(|bytes| decode_armed_cursor(bytes, &binding, &request.pool)).transpose()?;
        let selected = |_: Db, timer: &EventTimer| {
            due_step::timer_selected(timer.table == request.table, request.purpose.as_ref().map(|purpose| &timer.role == purpose))
        };
        let admits = CapabilityGate {
            access: &self.heads.access, capability, member: self.principal.tenant_member(), now: watch.wall.now(),
            readable: std::collections::BTreeMap::new(),
        };
        let page = self.heads.access
            .armed_row_deadlines(request.pool.as_str(), request.window, resume.as_ref(), request.limit, admits, selected)
            .await.map_err(|error| refusal(&error))?;
        let (standing, closure) = self.heads.clear_deadlines(request.pool.as_str(), page.deadlines, |row| {
            row.row_key.starts_with(&request.row_key_prefix)
        }).await?.split();
        let standing = standing.within_bound().map_err(|error| refusal(&error))?;
        let mut unjudged = standing.unjudged;
        unjudged.extend(page.unjudged);
        self.heads.unjudged.page(&unjudged, standing.deadlines.iter().map(|(armed, _, _)| armed.db), watch.monotonic.now());
        let disclosed: std::collections::BTreeSet<_> = standing.deadlines.iter().map(|(armed, _, _)| armed.db)
            .chain(unjudged.iter().copied()).map(|db| db.0).collect();
        let deadlines = standing.deadlines.into_iter().map(|(armed, named, _)| proto::ArmedDeadline {
            database_id: Bytes::copy_from_slice(armed.db.0.as_bytes()),
            address: Some(proto::RowDeadlineAddress {
                table: Some(proto::Table { schema: named.row.table.schema, name: named.row.table.table }),
                row_key: named.row.row_key.into(), purpose: named.role,
            }),
            at_micros: armed.timer.at_micros,
            due_at_micros: due_step::due_micros(armed.due_at),
            event_id: Bytes::copy_from_slice(named.slot.schedule().event_id.as_bytes()),
        }).collect();
        let remainder = match page.resume {
            Some(resume) => proto::armed_deadlines_page::Remainder::Continuation(encode_armed_cursor(&resume, binding, &request.pool)),
            None => proto::armed_deadlines_page::Remainder::Complete(Empty {}),
        };
        let unjudged_databases = database_ids(&unjudged);
        let unjudged_databases_count = Some(rtdb_value::needed::counted(&unjudged_databases));
        let release = self.deadline_release(&request.pool, disclosed).await?;
        Ok((closure.over(proto::ArmedDeadlinesPage {
            deadlines, remainder: Some(remainder), unjudged_databases, unjudged_databases_count, unnamed_entries: Some(page.unnamed),
        }), release))
    }

    /// One page of fired deadlines in the selected table or typed table prefix, or of one deadline per database.
    /// Every selection lists only dues whose database feeds the caller can read.
    pub(super) async fn read_fired_deadlines(&self, request: DecodedFiredDeadlines) -> Reply<(Cleared<proto::FiredDeadlinesPage>, AnswerRelease)> {
        let (watch, capability) = self.admit_deadline_discovery(&request.pool)?;
        let now = watch.wall.now();
        let binding = fired_binding(&request, self.heads.access.cell());
        let after = request.continuation.as_deref().map(|bytes| decode_fired_cursor(bytes, &binding)).transpose()?;
        let admits = CapabilityGate {
            access: &self.heads.access, capability, member: self.principal.tenant_member(), now,
            readable: std::collections::BTreeMap::new(),
        };
        let DecodedFiredSelection::Rows { table, purpose, row_key_prefix } = &request.selection else {
            let resume = after.map(|name| FiredDatabasePosition::from_name(&name).ok_or_else(invalid_cursor)).transpose()?;
            let FiredDatabasePage { dues, unjudged, unnamed, resume } = self.heads.access
                .fired_databases(request.pool.as_str(), resume.as_ref(), request.limit, admits)
                .await.map_err(|error| refusal(&error))?;
            let listed: Vec<_> = dues.iter().map(|due| (due.db, due.id)).collect();
            let (standing, closure) = self.heads.clear_deadlines(request.pool.as_str(), dues, |_| true).await?.split();
            let (mut standing, stopped) = standing.through_first_withheld(&listed);
            standing.unjudged.extend(unjudged);
            let remainder = fired_remainder(stopped.or(resume).map(|position| position.name()), binding);
            return self.fired_page(watch, &request.pool, standing, closure, remainder, unnamed).await;
        };
        let table = match table {
            FiredDeadlineTable::Exact(table) => FiredTables::Exact(table),
            FiredDeadlineTable::Prefix(table) => FiredTables::Prefix(table),
        };
        let selection = FiredSelection { table, purpose, row_key_prefix };
        let resume = after.map(|name| FiredDuePosition::from_name(name).ok_or_else(invalid_cursor)).transpose()?;
        let page = self.heads.access.fired_row_deadlines(request.pool.as_str(), &selection, resume.as_ref(), request.limit, admits)
            .await.map_err(|error| refusal(&error))?;
        let (standing, closure) = self.heads.clear_deadlines(request.pool.as_str(), page.dues, |_| true).await?.split();
        let mut standing = standing.within_bound().map_err(|error| refusal(&error))?;
        standing.unjudged.extend(page.unjudged);
        let remainder = fired_remainder(page.resume.map(|position| position.name().to_owned()), binding);
        self.fired_page(watch, &request.pool, standing, closure, remainder, page.unnamed).await
    }

    /// The page of what stands. It names the databases that `standing` could not judge, to which the caller added those that
    /// the listing passed, so a complete listing speaks of every other database that the capability reads. `unnamed` counts the
    /// keys that the listing passed without a database to name.
    async fn fired_page(
        &self, watch: &pool_watch::PoolWatch, pool: &Pool, standing: StandingDeadlines<FiredRowDue>, closure: Cleared<()>,
        remainder: proto::fired_deadlines_page::Remainder, unnamed: u64,
    ) -> Reply<(Cleared<proto::FiredDeadlinesPage>, AnswerRelease)> {
        let unjudged = standing.unjudged;
        self.heads.unjudged.page(&unjudged, standing.deadlines.iter().map(|(due, _, _)| due.db), watch.monotonic.now());
        let disclosed: std::collections::BTreeSet<_> = standing.deadlines.iter().map(|(due, _, _)| due.db)
            .chain(unjudged.iter().copied()).map(|db| db.0).collect();
        let dues = standing.deadlines.into_iter()
            .map(|(due, _, lineage)| watch.wire_row_due(&self.heads, &self.principal, due, lineage)).collect::<Reply<_>>()?;
        let unjudged_databases = database_ids(&unjudged);
        let unjudged_databases_count = Some(rtdb_value::needed::counted(&unjudged_databases));
        let release = self.deadline_release(pool, disclosed).await?;
        Ok((closure.over(proto::FiredDeadlinesPage {
            dues, remainder: Some(remainder), unjudged_databases, unjudged_databases_count, unnamed_entries: Some(unnamed),
        }), release))
    }
}

fn fired_remainder(resume: Option<String>, binding: Bytes) -> proto::fired_deadlines_page::Remainder {
    match resume {
        Some(after) => proto::fired_deadlines_page::Remainder::Continuation(encode_fired_cursor(after, binding)),
        None => proto::fired_deadlines_page::Remainder::Complete(Empty {}),
    }
}

/// The ids of `databases` as a page carries them, ascending and each once.
fn database_ids(databases: &std::collections::BTreeSet<Db>) -> Vec<Bytes> {
    databases.iter().map(|db| Bytes::copy_from_slice(db.0.as_bytes())).collect()
}

/// The digest a fired-deadline continuation is bound to: the cell, pool and row selection of its request.
fn fired_binding(request: &DecodedFiredDeadlines, cell: &str) -> Bytes {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.cell.v1/fired-deadlines\0");
    let (table, purpose, row_key_prefix) = match &request.selection {
        DecodedFiredSelection::Rows { table, purpose, row_key_prefix } => (Some(table), purpose.as_bytes(), row_key_prefix.as_ref()),
        DecodedFiredSelection::OnePerDatabase => (None, &b""[..], &b""[..]),
    };
    for part in [cell.as_bytes(), request.pool.as_str().as_bytes(), purpose, row_key_prefix] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    // Every other selection names a purpose, so its empty one already tells this selection apart.
    let Some(table) = table else { return Bytes::copy_from_slice(&digest.finalize()) };
    let table = match table {
        FiredDeadlineTable::Exact(table) => table,
        FiredDeadlineTable::Prefix(prefix) => {
            digest.update(b"table-prefix\0");
            prefix
        }
    };
    digest.update(deadline_table(table).encode_to_vec());
    Bytes::copy_from_slice(&digest.finalize())
}

fn encode_fired_cursor(after: String, binding: Bytes) -> Bytes {
    proto::FiredDeadlinesCursor { selection_digest: binding, after }.encode_to_vec().into()
}

/// The position a continuation of this very selection names, which the selection's own index parses.
fn decode_fired_cursor(bytes: &[u8], binding: &Bytes) -> Reply<String> {
    let cursor = proto::FiredDeadlinesCursor::decode(bytes).map_err(|_| invalid_cursor())?;
    Cursor { question: cursor.selection_digest, after: cursor.after }.open(binding).ok_or_else(invalid_cursor)
}

/// The digest an armed-deadline continuation is bound to: the cell, pool, window and row selection of its request.
fn armed_binding(request: &DecodedArmedDeadlines, cell: &str) -> Bytes {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.cell.v1/armed-deadlines\0");
    for part in [cell.as_bytes(), request.pool.as_str().as_bytes()] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(request.window.0.to_be_bytes());
    digest.update(request.window.1.to_be_bytes());
    digest.update(deadline_table(&request.table).encode_to_vec());
    digest.update((request.row_key_prefix.len() as u64).to_be_bytes());
    digest.update(&request.row_key_prefix);
    digest.update(request.purpose.as_deref().unwrap_or_default().as_bytes());
    Bytes::copy_from_slice(&digest.finalize())
}

fn deadline_table(table: &TableRef) -> proto::Table {
    proto::Table { schema: table.schema.clone(), name: table.table.clone() }
}

fn encode_armed_cursor(resume: &ArmedDeadlinePosition, binding: Bytes, pool: &Pool) -> Bytes {
    proto::ArmedDeadlinesCursor {
        selection_digest: binding, shard: resume.bucket().as_str().to_owned(), after: resume.suffix(pool).to_owned(),
    }.encode_to_vec().into()
}

fn decode_armed_cursor(bytes: &[u8], binding: &Bytes, pool: &Pool) -> Reply<ArmedDeadlinePosition> {
    let cursor = proto::ArmedDeadlinesCursor::decode(bytes).map_err(|_| invalid_cursor())?;
    let (shard, after) = Cursor { question: cursor.selection_digest, after: (cursor.shard, cursor.after) }
        .open(binding).ok_or_else(invalid_cursor)?;
    ArmedDeadlinePosition::from_parts(pool, shard, &after).ok_or_else(invalid_cursor)
}

fn selection_binding(request: &DecodedPendingRowDues, pool: &str, cell: &str) -> Bytes {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1/pending-row-dues\0");
    digest.update(cell.as_bytes());
    digest.update(b"\0");
    digest.update(pool.as_bytes());
    digest.update(b"\0");
    digest.update(request.database.0);
    if let Some(range) = &request.range {
        let wire_range = proto::KeyRange {
            table: range.table.as_ref().map(|table| proto::Table { schema: table.schema.clone(), name: table.table.clone() }),
            start: range.start.clone(), end: range.end.clone(),
        };
        digest.update(wire_range.encode_to_vec());
    }
    // The scope of SHARD-v2 R78 joins the digest only where it is set, so an unscoped read binds the bytes it always did.
    if let Some(window) = request.place_hash {
        digest.update(b"\0place-hash\0");
        digest.update(window.start().to_be_bytes());
        digest.update(window.end().to_be_bytes());
    }
    if let Some(owner) = request.owner {
        digest.update(b"\0owner\0");
        digest.update(owner.to_be_bytes());
    }
    Bytes::copy_from_slice(&digest.finalize())
}

fn encode_watermark(watermark: PendingWatermark, binding: Bytes) -> Bytes {
    proto::PendingRowDuesWatermark {
        selection_digest: binding, through: watermark.cut, after: Bytes::copy_from_slice(watermark.after.as_bytes()),
    }.encode_to_vec().into()
}

fn decode_watermark(bytes: &[u8], binding: &Bytes) -> Reply<PendingWatermark> {
    let watermark = proto::PendingRowDuesWatermark::decode(bytes).map_err(|_| invalid_cursor())?;
    if !token_resumes(&watermark.selection_digest == binding, watermark.after.len()) { return Err(invalid_cursor()); }
    Ok(PendingWatermark { cut: watermark.through, after: FiredKey::from_bytes(watermark.after.to_vec()) })
}

fn encode_cursor(resume: PendingRowPosition, binding: Bytes) -> Bytes {
    proto::PendingRowDuesCursor {
        selection_digest: binding, fired_root: Bytes::copy_from_slice(&resume.root), through: resume.cut,
        writer_epoch: resume.writer_epoch.0, terminal: resume.terminal, after: Bytes::copy_from_slice(resume.after.as_bytes()),
    }.encode_to_vec().into()
}

fn decode_cursor(bytes: &[u8], binding: &Bytes) -> Reply<PendingRowPosition> {
    let cursor = proto::PendingRowDuesCursor::decode(bytes).map_err(|_| invalid_cursor())?;
    if !token_resumes(&cursor.selection_digest == binding, cursor.after.len()) { return Err(invalid_cursor()); }
    Ok(PendingRowPosition {
        root: cursor.fired_root.as_ref().try_into().map_err(|_| invalid_cursor())?, cut: cursor.through,
        writer_epoch: WriterEpoch(cursor.writer_epoch), terminal: cursor.terminal,
        after: FiredKey::from_bytes(cursor.after.to_vec()),
    })
}

fn invalid_cursor() -> Reason {
    Reason::InvalidRequest(Default::default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pending_row_due_envelopes_authenticate_the_maximum_cursor_and_watermark() {
        use rtdb_history::row_deadline::{MAX_ROW_DEADLINE_KEY_BYTES, RowAddress};

        let database = Uuid::from_u128(71);
        let cell = crate::cell::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(100)));
        cell.create(database).await;
        let handle = rtdb_database::DatabaseHandle::open(Arc::new(cell.writer(database, 1).await));
        let tokens = handle.read_tokens();
        let issuer = tokens.issuer().await.unwrap();
        let row = RowAddress {
            table: TableRef::new("x".repeat(rtdb_typed::model::MAX_NAME_BYTES), "y".repeat(rtdb_typed::model::MAX_NAME_BYTES)),
            row_key: vec![0; MAX_ROW_DEADLINE_KEY_BYTES],
        };
        let after = FiredKey::new(&row, i64::MAX, Uuid::from_u128(1));
        let binding = Bytes::from_static(&[5; 32]);
        let wrong_scope = Bytes::from_static(&[6; 32]);
        let cursor = PendingRowPosition {
            root: [2; 32], cut: u64::MAX, writer_epoch: WriterEpoch(u64::MAX), terminal: true, after: after.clone(),
        };
        let watermark = PendingWatermark { cut: u64::MAX, after: after.clone() };
        for (tag, body) in [
            (PENDING_CURSOR, encode_cursor(cursor.clone(), binding.clone())),
            (PENDING_WATERMARK, encode_watermark(watermark.clone(), binding.clone())),
        ] {
            assert!(tokens.open_pending_dues(&body).await.is_err());
            let payload = [std::slice::from_ref(&tag), body.as_ref()].concat();
            let sealed = issuer.seal_pending_dues(&payload).unwrap();
            assert!(!sealed.windows(after.as_bytes().len()).any(|window| window == after.as_bytes()));
            let request = proto::PendingRowDuesRequest {
                database_id: Bytes::copy_from_slice(database.as_bytes()),
                continuation: (tag == PENDING_CURSOR).then(|| Bytes::from(sealed.clone())),
                watermark: (tag == PENDING_WATERMARK).then(|| Bytes::from(sealed.clone())),
                ..Default::default()
            };
            DecodedPendingRowDues::try_from(request).unwrap();
            let opened = tokens.open_pending_dues(&sealed).await.unwrap();
            let (opened_tag, body) = opened.split_first().unwrap();
            assert_eq!(*opened_tag, tag);
            if tag == PENDING_CURSOR {
                assert_eq!(decode_cursor(body, &binding), Ok(cursor.clone()));
                assert!(decode_cursor(body, &wrong_scope).is_err());
            } else {
                assert_eq!(decode_watermark(body, &binding), Ok(watermark.clone()));
                assert!(decode_watermark(body, &wrong_scope).is_err());
            }
            let mut tampered = sealed;
            *tampered.last_mut().unwrap() ^= 1;
            assert!(tokens.open_pending_dues(&tampered).await.is_err());
        }
    }

    #[test]
    fn pending_row_due_resume_fields_read_back_the_largest_escaped_row_address() {
        use rtdb_history::row_deadline::{MAX_ROW_DEADLINE_KEY_BYTES, RowAddress};

        let table = TableRef::new("app", "t".repeat(rtdb_typed::model::MAX_NAME_BYTES));
        let row = RowAddress { table, row_key: vec![0; MAX_ROW_DEADLINE_KEY_BYTES] };
        let after = FiredKey::new(&row, i64::MAX, Uuid::from_u128(1));
        let request = proto::PendingRowDuesRequest {
            database_id: Bytes::from_static(&[1; 16]), owner: Some(0), ..Default::default()
        };
        let binding = selection_binding(&DecodedPendingRowDues::try_from(request.clone()).unwrap(), "pool", "cell");
        let position = PendingRowPosition {
            root: [2; 32], cut: u64::MAX, writer_epoch: WriterEpoch(u64::MAX), terminal: true, after: after.clone(),
        };
        let continuation = encode_cursor(position.clone(), binding.clone());
        assert!(continuation.len() > 256);
        let decoded = DecodedPendingRowDues::try_from(proto::PendingRowDuesRequest {
            continuation: Some(continuation), ..request.clone()
        }).unwrap();
        assert_eq!(decode_cursor(&decoded.continuation.unwrap(), &binding), Ok(position));

        let position = PendingWatermark { cut: u64::MAX, after };
        let watermark = encode_watermark(position.clone(), binding.clone());
        assert!(watermark.len() > 256);
        let decoded = DecodedPendingRowDues::try_from(proto::PendingRowDuesRequest {
            watermark: Some(watermark), ..request
        }).unwrap();
        assert_eq!(decode_watermark(&decoded.watermark.unwrap(), &binding), Ok(position));
    }

    #[test]
    fn pending_row_due_continuations_bind_the_database_range_and_terminal_position() {
        let request = proto::PendingRowDuesRequest {
            database_id: Bytes::from_static(&[1; 16]),
            range: Some(proto::KeyRange {
                table: Some(proto::Table { schema: "public".into(), name: "seats".into() }),
                start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"d")),
            }),
            continuation: None, limit: 1,
            ..Default::default()
        };
        let resume = PendingRowPosition {
            root: [2; 32], cut: 7, writer_epoch: WriterEpoch(3), terminal: true,
            after: FiredKey::from_bytes(b"seats-row-then-firing".to_vec()),
        };
        let selection = |request| DecodedPendingRowDues::try_from(request).unwrap();
        let binding = selection_binding(&selection(request.clone()), "pool", "cell");
        assert_eq!(binding.as_ref(), [
            110, 156, 73, 115, 146, 117, 250, 38, 32, 217, 233, 205, 138, 131, 209, 30,
            16, 250, 58, 63, 35, 169, 241, 250, 228, 64, 75, 139, 133, 142, 252, 93,
        ]);
        let opaque = encode_cursor(resume.clone(), binding.clone());
        assert_eq!(decode_cursor(&opaque, &binding), Ok(resume));
        let other_database = proto::PendingRowDuesRequest { database_id: Bytes::from_static(&[2; 16]), ..request.clone() };
        let other_range = proto::PendingRowDuesRequest { range: None, ..request.clone() };
        assert!(decode_cursor(&opaque, &selection_binding(&selection(other_database), "pool", "cell")).is_err());
        assert!(decode_cursor(&opaque, &selection_binding(&selection(other_range), "pool", "cell")).is_err());
        assert!(decode_cursor(&opaque, &selection_binding(&selection(request), "elsewhere", "cell")).is_err());
    }
    /// SHARD-v2 R78 (written unrun): a watermark binds the selection alone, so it is read back at any cut and root; the owner
    /// and the coordinate window are part of the selection, and a scope that is unset leaves the binding as it was.
    #[test]
    fn pending_row_due_watermarks_bind_the_selection_including_its_owner_and_coordinate_window() {
        let request = proto::PendingRowDuesRequest {
            database_id: Bytes::from_static(&[1; 16]), limit: 1, ..Default::default()
        };
        let selection = |request| DecodedPendingRowDues::try_from(request).unwrap();
        let unscoped = selection_binding(&selection(request.clone()), "pool", "cell");
        let scoped = |owner, window: Option<(u32, u64)>| selection_binding(&selection(proto::PendingRowDuesRequest {
            owner, place_hash: window.map(|(start, end)| proto::PlaceHashRange { start: Some(start), end }), ..request.clone()
        }), "pool", "cell");
        let range = scoped(Some(2), Some((0, 1 << 31)));
        let watermark = PendingWatermark { cut: 9, after: FiredKey::from_bytes(b"row-then-firing".to_vec()) };
        let opaque = encode_watermark(watermark.clone(), range.clone());
        assert_eq!(decode_watermark(&opaque, &range), Ok(watermark));
        for other in [unscoped.clone(), scoped(Some(3), Some((0, 1 << 31))), scoped(Some(2), Some((0, 1 << 30))), scoped(None, Some((0, 1 << 31))), scoped(Some(2), None)] {
            assert!(decode_watermark(&opaque, &other).is_err());
        }
        assert_ne!(scoped(Some(0), None), unscoped, "owner 0 is a scope, as an owner of a database of one shard");
        assert!(decode_watermark(&encode_cursor(PendingRowPosition {
            root: [2; 32], cut: 7, writer_epoch: WriterEpoch(3), terminal: false, after: FiredKey::from_bytes(b"x".to_vec()),
        }, range.clone()), &range).is_err(), "a continuation is not a watermark");
    }

    #[test]
    fn fired_deadline_continuations_bind_the_cell_pool_and_selection() {
        let request = proto::FiredDeadlinesRequest {
            pool: "pool".into(), table: Some(proto::Table { schema: "app".into(), name: "ranges".into() }),
            purpose: "owner".into(), row_key_prefix: Bytes::from_static(b"range/"),
            ..Default::default()
        };
        let position = "k72616e67652f61.0123.4567".to_owned();
        let binding = fired_binding(&DecodedFiredDeadlines::try_from(request.clone()).unwrap(), "cell");
        assert_eq!(rtdb_value::ordered_hex::hex_bytes(&binding), "6895b95e4e0db28acfdba56f24473705ce0b605bab3bef4a6321654b314d272b");
        let opaque = encode_fired_cursor(position.clone(), binding.clone());
        assert_eq!(decode_fired_cursor(&opaque, &binding), Ok(position));
        for other in [
            proto::FiredDeadlinesRequest { row_key_prefix: Bytes::from_static(b"range/x"), ..request.clone() },
            proto::FiredDeadlinesRequest { purpose: "lease".into(), ..request.clone() },
            proto::FiredDeadlinesRequest { pool: "other".into(), ..request.clone() },
            proto::FiredDeadlinesRequest { table: Some(proto::Table { schema: "app".into(), name: "leases".into() }), ..request.clone() },
            proto::FiredDeadlinesRequest { pool: "pool".into(), one_per_database: true, ..Default::default() },
        ] {
            assert!(decode_fired_cursor(&opaque, &fired_binding(&DecodedFiredDeadlines::try_from(other.clone()).unwrap(), "cell")).is_err());
        }
        assert!(decode_fired_cursor(&opaque, &fired_binding(&DecodedFiredDeadlines::try_from(request.clone()).unwrap(), "elsewhere")).is_err());
        for forged in ["../due-item", "k/a"] {
            assert!(FiredDuePosition::from_name(forged.into()).is_none() && FiredDatabasePosition::from_name(forged).is_none());
        }
    }

    #[test]
    fn fired_deadline_prefix_continuation_binds_the_selection_mode_and_prefix() {
        let prefix = proto::Table { schema: "app".into(), name: "leases_".into() };
        let request = proto::FiredDeadlinesRequest {
            pool: "pool".into(), purpose: "owner".into(), table_prefix: Some(prefix.clone()), ..Default::default()
        };
        let position = "t6c65617365735f312e.k0a.0123.4567".to_owned();
        let binding = fired_binding(&DecodedFiredDeadlines::try_from(request.clone()).unwrap(), "cell");
        let opaque = encode_fired_cursor(position.clone(), binding.clone());
        assert_eq!(decode_fired_cursor(&opaque, &binding), Ok(position));
        let exact = proto::FiredDeadlinesRequest { table: Some(prefix), table_prefix: None, ..request.clone() };
        assert!(decode_fired_cursor(&opaque, &fired_binding(&DecodedFiredDeadlines::try_from(exact.clone()).unwrap(), "cell")).is_err());
        let sibling = proto::FiredDeadlinesRequest {
            table_prefix: Some(proto::Table { schema: "app".into(), name: "ranges_".into() }), ..request
        };
        assert!(decode_fired_cursor(&opaque, &fired_binding(&DecodedFiredDeadlines::try_from(sibling.clone()).unwrap(), "cell")).is_err());
    }

    #[test]
    fn armed_deadline_continuations_bind_the_cell_pool_window_and_selection() {
        let request = proto::ArmedDeadlinesRequest {
            pool: "pool".into(), not_before_micros: Some(0), through_micros: Some(10_000_000),
            table: Some(proto::Table { schema: "app".into(), name: "ranges".into() }),
            row_key_prefix: Bytes::from_static(b"timer/"), purpose: "owner".into(),
            ..Default::default()
        };
        let pool = rtdb_store::register::Pool::new("pool");
        let shard = rtdb_cell_due::due_queue::DueBucket::roots().remove(5);
        let position = ArmedDeadlinePosition::from_parts(&pool, shard.as_str().into(), "00000000000000000007/row_deadline/x/y").unwrap();
        let binding = armed_binding(&DecodedArmedDeadlines::try_from(request.clone()).unwrap(), "cell");
        assert_eq!(rtdb_value::ordered_hex::hex_bytes(&binding), "3f361a36c90c2083008cba76ffa621f18f4754b041a051b02d6763b0926bcf22");
        let opaque = encode_armed_cursor(&position, binding.clone(), &pool);
        assert_eq!(decode_armed_cursor(&opaque, &binding, &pool), Ok(position));
        for other in [
            proto::ArmedDeadlinesRequest { through_micros: Some(20_000_000), ..request.clone() },
            proto::ArmedDeadlinesRequest { row_key_prefix: Bytes::from_static(b"timer/x"), ..request.clone() },
            proto::ArmedDeadlinesRequest { purpose: "lease".into(), ..request.clone() },
            proto::ArmedDeadlinesRequest { pool: "other".into(), ..request.clone() },
        ] {
            assert!(decode_armed_cursor(&opaque, &armed_binding(&DecodedArmedDeadlines::try_from(other.clone()).unwrap(), "cell"), &Pool::new(other.pool.clone())).is_err());
        }
        assert!(decode_armed_cursor(&opaque, &armed_binding(&DecodedArmedDeadlines::try_from(request.clone()).unwrap(), "elsewhere"), &pool).is_err());
    }
}
