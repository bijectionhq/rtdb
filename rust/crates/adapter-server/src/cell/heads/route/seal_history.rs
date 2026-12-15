use logkeeper_contract::Lsn;
use rtdb_cell_records::seal_history::{HistoryError, HistoryStart};
use rtdb_log::{feed_key, writer_seal::WriterSeal};

use super::*;

const PAGE_SEALS: usize = 32;
const PAGE_RESTORES: usize = 32;

impl BoundHeads {
    pub(super) async fn seal_history(&self, request: DecodedSealsAfter) -> Reply<(proto::SealsAfterPage, AnswerRelease)> {
        let id = uuid::Uuid::from_bytes(request.database.0);
        let (pool, key) = if self.principal.is_capability() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            let interval = watch.confirm_interval(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?;
            (watch.serving_pool().to_owned(), interval.start)
        } else {
            let Binding { database: db, pool, feed_key: key, .. } = self.heads.resolve_database(&self.principal, id)
                .await.map_err(|error| refusal(&error))??;
            (pool, feed_key::at_birth(&key, db))
        };
        let history = self.heads.seal_history.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let log = self.heads.access.seal_history_read(&pool, id).await.map_err(|error| refusal(&error))?;

        let through = request.through;
        let start = request.start.map_err(|_| invalid())?;
        if let HistoryStart::After(after) = &start {
            if after.seal.is_none_or(|seal| seal.last.0 > through.position)
                || !after.genesis.db.same_database(log.address()) || after.genesis.feed_key.as_bytes() != key.as_slice()
            {
                return Err(invalid());
            }
        }
        let result = log.page(history, start, Lsn(through.position), PAGE_SEALS).await;

        if self.principal.is_capability() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            watch.confirm_interval(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?;
        }
        let database_id = Bytes::copy_from_slice(&request.database.0);
        let entries = result.map_err(|error| match error {
            HistoryError::Retired(floor) => Reason::CutRetired(proto::refusal::CutRetired {
                cut: Some(proto::Cut { database_id, position: floor, time_micros: None }),
            }),
            HistoryError::Undone(mark) => {
                let time_micros = (mark.position > 0 && mark.cap != rtdb_value::timestamp::Timestamp::MIN).then_some(mark.cap.0);
                Reason::Undone(proto::refusal::Undone {
                    restored_marker: Some(proto::Cut { database_id: database_id.clone(), position: mark.at, time_micros }),
                    cap: Some(proto::Cut { database_id, position: mark.position, time_micros }),
                })
            }
            HistoryError::Moved { pool, route_generation } => crate::cell::heads::moved(pool, route_generation),
            HistoryError::Unsealable => Reason::CutUnsealable(proto::refusal::CutUnsealable {
                cut: Some(proto::Cut { database_id, position: through.position, time_micros: through.time_micros }),
            }),
            HistoryError::Discontinuous => Reason::IncompleteHistory(Empty {}),
            HistoryError::Read(error) => refusal(&error),
        })?;
        let continuation = entries.last().filter(|entry| entry.witness.seal.is_some_and(|seal| seal.last.0 < through.position))
            .map(|entry| wire(&entry.witness));
        let entries = entries.into_iter().map(|entry| {
            let frames = entry.frames.iter().map(crate::protocol::seal_evidence::frame_evidence)
                .collect::<std::result::Result<_, _>>().map_err(|error| refusal(&error))?;
            Ok::<_, Reason>(proto::SealedFrames { sealed: Some(wire(&entry.witness)), frames })
        }).collect::<std::result::Result<_, _>>()?;
        let release = self.directory_release(id, &pool).await?;
        Ok((proto::SealsAfterPage { entries, continuation }, release))
    }

    pub(super) async fn restore_chain_page(&self, request: DecodedRestoreChain) -> Reply<(proto::RestoreChainPage, AnswerRelease)> {
        let Binding { database: db, pool, .. } = self.heads.resolve_database(&self.principal, uuid::Uuid::from_bytes(request.database.0))
            .await.map_err(|error| refusal(&error))??;
        let from_marker = request.from_marker.map(std::num::NonZeroU64::get);
        let database_id = Bytes::copy_from_slice(&request.database.0);
        let history = self.heads.seal_history.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let page = self.heads.access
            .restore_chain(&pool, db, self.writer_epoch, history, from_marker, PAGE_RESTORES)
            .await
            .map_err(|error| chain_refusal(&database_id, from_marker, error))?;
        let entries = page.entries.iter()
            .map(|entry| crate::protocol::seal_evidence::sealed_restore(&database_id, entry))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|error| refusal(&error))?;
        let end = match page.end {
            rtdb_cell_records::seal_history::ChainEnd::More(next) => proto::restore_chain_page::End::NextMarker(next.0),
            rtdb_cell_records::seal_history::ChainEnd::Birth => proto::restore_chain_page::End::Birth(Empty {}),
            rtdb_cell_records::seal_history::ChainEnd::Floor(floor) => proto::restore_chain_page::End::Floor(
                crate::cell::heads::floor_evidence(&database_id, floor).map_err(|_| Reason::Unavailable(Empty {}))?,
            ),
            rtdb_cell_records::seal_history::ChainEnd::Succession(birth) => proto::restore_chain_page::End::Succession(
                crate::protocol::seal_evidence::fork_birth(&birth).map_err(|error| refusal(&error))?,
            ),
        };
        let release = self.directory_release(db, &pool).await?;
        Ok((proto::RestoreChainPage { entries, end: Some(end) }, release))
    }
}

/// The refusal a restore chain read meets, `from_marker` the marker it read back from (the newest when absent).
pub(super) fn chain_refusal(database_id: &bytes::Bytes, from_marker: Option<u64>, error: HistoryError) -> Reason {
    match error {
        HistoryError::Moved { pool, route_generation } => crate::cell::heads::moved(pool, route_generation),
        HistoryError::Retired(position) => Reason::CutRetired(proto::refusal::CutRetired {
            cut: Some(proto::Cut { database_id: database_id.clone(), position, time_micros: None }),
        }),
        HistoryError::Undone(mark) => {
            let time_micros = (mark.position > 0 && mark.cap != rtdb_value::timestamp::Timestamp::MIN).then_some(mark.cap.0);
            Reason::Undone(proto::refusal::Undone {
                restored_marker: Some(proto::Cut { database_id: database_id.clone(), position: mark.at, time_micros }),
                cap: Some(proto::Cut { database_id: database_id.clone(), position: mark.position, time_micros }),
            })
        }
        HistoryError::Unsealable => Reason::CutUnsealable(proto::refusal::CutUnsealable {
            cut: from_marker.map(|position| proto::Cut { database_id: database_id.clone(), position, time_micros: None }),
        }),
        HistoryError::Discontinuous => Reason::IncompleteHistory(Empty {}),
        HistoryError::Read(error) => refusal(&error),
    }
}

fn wire(entry: &WriterSeal) -> proto::SealEvidence {
    seal_evidence(&entry.genesis, entry.seal.as_ref(), proto::SealKind::Exact)
}

fn invalid() -> Reason {
    Reason::InvalidRequest(Empty {})
}
