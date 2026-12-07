use prost::Message;
use rtdb_cell::head_access::{PendingRowDuesError, PendingRowPosition, PendingRowSelection, SealedChangesError};
use rtdb_fold_persisted::row_deadlines::{FiredPosition, FiredRow};
use rtdb_session::feeds::ExpiredRestore;
use rtdb_value::{id::TableRef, timestamp::Timestamp};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::adapter::{cursor_expired, sealed_exactly};
use crate::{protocol::PendingRowDuesResponse, row_due::RowDueStatement};

use super::*;

impl pool_watch::PoolWatch {
    pub(super) async fn wire_row_due(
        &self, node: &NodeHeads, principal: &Principal, database: Uuid, writer_epoch: u64,
        row: FiredRow, feed_position: Option<(&str, u64)>,
    ) -> Reply<proto::RowDueEvent> {
        let armed = row.slot.armed;
        let statement = RowDueStatement {
            cell: node.access.cell().into(), pool: self.serving_pool().to_owned(), database: *database.as_bytes(), writer_epoch,
            table: row.row.table, row_key: row.row.row_key, purpose: row.role, at_micros: armed.at_micros,
            fired_at_micros: row.slot.fired_at_micros, event_id: *armed.event_id.as_bytes(),
            edit_generation: *armed.event_id.as_bytes(),
            certificate: principal.workload_grant().and_then(VerifiedWorkloadGrant::client_certificate),
        };
        let ticket = self.sign_row_due(statement.clone()).await?;
        Ok(proto::RowDueEvent {
            scope: Some(proto::ServingScope::placed(
                proto::ScopeRef { database_id: Bytes::copy_from_slice(database.as_bytes()), writer_epoch },
                &statement.pool, &statement.cell,
            )),
            address: Some(proto::RowDeadlineAddress {
                table: Some(proto::Table { schema: statement.table.schema, name: statement.table.table }),
                row_key: statement.row_key.into(), purpose: statement.purpose,
            }),
            at_micros: statement.at_micros, fired_at_micros: statement.fired_at_micros,
            event_id: Bytes::copy_from_slice(&statement.event_id), edit_generation: Bytes::copy_from_slice(&statement.edit_generation),
            ticket, sequence: feed_position.map(|(_, sequence)| sequence), range_shard: feed_position.map(|(shard, _)| shard.to_owned()),
        })
    }
}

impl BoundHeads {
    pub(super) async fn read_pending_row_dues(&self, request: proto::PendingRowDuesRequest) -> Reply<PendingRowDuesResponse> {
        let database = Uuid::from_slice(&request.database_id).map_err(|_| invalid_cursor())?;
        let pool = self.sealed_changes_pool(database).await?;
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        let reader = self.heads.sealed_changes_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        let table = request.range.as_ref().and_then(|range| range.table.as_ref()).map(|table| TableRef::new(&table.schema, &table.name));
        let selection = PendingRowSelection {
            table: table.as_ref(),
            start: request.range.as_ref().map_or(&[], |range| range.start.as_ref()),
            end: request.range.as_ref().and_then(|range| range.end.as_deref()),
        };
        let binding = selection_binding(&request, &pool, self.heads.access.cell());
        let resume = request.continuation.as_deref().map(|bytes| decode_cursor(bytes, &binding)).transpose()?;
        let limit = if request.limit == 0 { 64 } else { request.limit as usize };
        let page = match self.heads.access.pending_row_dues(reader, &pool, database, selection, resume, limit).await {
            Ok(page) => page,
            Err(PendingRowDuesError::Restored(mark)) => {
                if self.sealed_changes_pool(database).await? != pool { return Err(Reason::Unavailable(Empty {})); }
                return Ok(PendingRowDuesResponse::Restored {
                    cap: mark.cap, at: mark.at, cap_time_micros: mark.cap_time_micros,
                });
            }
            Err(PendingRowDuesError::CursorExpired { last_restore }) => return Err(cursor_expired(
                proto::Cut {
                    database_id: request.database_id.clone(), position: resume.map_or(0, |resume| resume.cut), time_micros: None,
                },
                last_restore.map(|mark| ExpiredRestore {
                    cap: mark.cap, at: mark.at, cap_time: mark.cap_time_micros.map(Timestamp),
                }),
            )),
            Err(PendingRowDuesError::Read(SealedChangesError::HoldExpired | SealedChangesError::Disposed | SealedChangesError::NotSealed)) => {
                return Err(gone(GoneCause::Ended));
            }
            Err(PendingRowDuesError::Read(error)) => return Err(sealed_changes::sealed_error(error)),
        };
        let through = proto::Cut { database_id: request.database_id, position: page.cut, time_micros: page.time_micros };
        let sealed = if page.cut == 0 { None } else { Some(sealed_exactly(page.seal, &through)?) };
        let mut dues = Vec::with_capacity(page.rows.len());
        for row in page.rows {
            dues.push(watch.wire_row_due(&self.heads, &self.principal, database, page.writer_epoch, row, None).await?);
        }
        if page.terminal {
            self.heads.access.confirm_sealed_hold(reader, &pool, database).await.map_err(|error| match error {
                SealedChangesError::HoldExpired | SealedChangesError::Disposed | SealedChangesError::NotSealed => gone(GoneCause::Ended),
                error => sealed_changes::sealed_error(error),
            })?;
        }
        if self.sealed_changes_pool(database).await? != pool { return Err(Reason::Unavailable(Empty {})); }
        let remainder = match page.resume {
            Some(resume) => proto::pending_row_dues_page::Remainder::Continuation(encode_cursor(resume, binding)),
            None => proto::pending_row_dues_page::Remainder::Complete(Empty {}),
        };
        let last_restore = page.last_restore.map(|mark| proto::ChangesRestored {
            cap: Some(mark.cap), at: Some(mark.at), cap_time_micros: mark.cap_time_micros,
        });
        Ok(PendingRowDuesResponse::Page(proto::PendingRowDuesPage {
            through: Some(through), sealed, terminal: page.terminal, dues, remainder: Some(remainder), last_restore,
        }))
    }
}

fn selection_binding(request: &proto::PendingRowDuesRequest, pool: &str, cell: &str) -> Bytes {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1/pending-row-dues\0");
    digest.update(cell.as_bytes());
    digest.update(b"\0");
    digest.update(pool.as_bytes());
    digest.update(b"\0");
    digest.update(&request.database_id);
    if let Some(range) = &request.range { digest.update(range.encode_to_vec()); }
    Bytes::copy_from_slice(&digest.finalize())
}

fn encode_cursor(resume: PendingRowPosition, binding: Bytes) -> Bytes {
    proto::PendingRowDuesCursor {
        selection_digest: binding, fired_root: Bytes::copy_from_slice(&resume.root), through: resume.cut,
        writer_epoch: resume.writer_epoch, terminal: resume.terminal, fired_at_micros: resume.after.fired_at_micros,
        event_id: Bytes::copy_from_slice(resume.after.event_id.as_bytes()),
    }.encode_to_vec().into()
}

fn decode_cursor(bytes: &[u8], binding: &Bytes) -> Reply<PendingRowPosition> {
    let cursor = proto::PendingRowDuesCursor::decode(bytes).map_err(|_| invalid_cursor())?;
    if &cursor.selection_digest != binding || cursor.fired_at_micros < 0 { return Err(invalid_cursor()); }
    Ok(PendingRowPosition {
        root: cursor.fired_root.as_ref().try_into().map_err(|_| invalid_cursor())?, cut: cursor.through,
        writer_epoch: cursor.writer_epoch, terminal: cursor.terminal,
        after: FiredPosition {
            fired_at_micros: cursor.fired_at_micros,
            event_id: Uuid::from_slice(&cursor.event_id).map_err(|_| invalid_cursor())?,
        },
    })
}

fn invalid_cursor() -> Reason {
    Reason::InvalidRequest(Empty {})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_row_due_continuations_bind_the_database_range_and_terminal_position() {
        let request = proto::PendingRowDuesRequest {
            database_id: Bytes::from_static(&[1; 16]),
            range: Some(proto::KeyRange {
                table: Some(proto::Table { schema: "public".into(), name: "seats".into() }),
                start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"d")),
            }),
            continuation: None, limit: 1,
        };
        let resume = PendingRowPosition {
            root: [2; 32], cut: 7, writer_epoch: 3, terminal: true,
            after: FiredPosition { fired_at_micros: 8_000, event_id: Uuid::from_u128(9) },
        };
        let binding = selection_binding(&request, "pool", "cell");
        let opaque = encode_cursor(resume, binding.clone());
        assert_eq!(decode_cursor(&opaque, &binding), Ok(resume));
        let other_database = proto::PendingRowDuesRequest { database_id: Bytes::from_static(&[2; 16]), ..request.clone() };
        let other_range = proto::PendingRowDuesRequest { range: None, ..request.clone() };
        assert!(decode_cursor(&opaque, &selection_binding(&other_database, "pool", "cell")).is_err());
        assert!(decode_cursor(&opaque, &selection_binding(&other_range, "pool", "cell")).is_err());
        assert!(decode_cursor(&opaque, &selection_binding(&request, "elsewhere", "cell")).is_err());
    }
}
