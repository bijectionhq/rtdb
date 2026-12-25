use logkeeper_contract::Lsn;
use rtdb_cell_records::seal_history::{HistoryError, HistoryStart};
use rtdb_log::feed_key;

use super::{page_step::{history_goes_on, history_opens}, *};
use crate::protocol::seal_evidence::exact_evidence;

const PAGE_SEALS: usize = 32;
const PAGE_RESTORES: usize = 32;

impl BoundHeads {
    /// The proof, the pool and the birth key of `id`, once its audience and the caller's capability admit a read of all its
    /// rows. `None` for a configured principal, which the caller resolves by name.
    async fn confirmed_capability(&self, id: uuid::Uuid) -> Reply<Option<(AdmittedDatabase, String, Vec<u8>)>> {
        if !self.principal.is_capability() { return Ok(None); }
        let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let confirmed = watch.confirm_interval(&self.heads, &self.principal, id).await;
        let (admitted, interval) = self.heads.confirmed_or_end(watch, &self.principal, id, confirmed).await?;
        Ok(Some((admitted, watch.serving_pool().to_owned(), interval.start)))
    }

    pub(super) async fn seal_history(&self, request: DecodedSealsAfter) -> Reply<(proto::SealsAfterPage, AnswerRelease)> {
        let id = uuid::Uuid::from_bytes(request.database.0);
        let (admitted, pool, key) = if let Some(confirmed) = self.confirmed_capability(id).await? {
            confirmed
        } else {
            let Binding { database: admitted, pool, feed_key: key, .. } = self.heads.resolve_database(&self.principal, id)
                .await.map_err(|error| refusal(&error))??;
            (admitted, pool, feed_key::at_birth(&key, id))
        };
        let history = self.heads.seal_history.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let log = self.heads.access.seal_history_read(&pool, admitted).await.map_err(|error| refusal(&error))?;

        let through = request.through;
        let start = request.start.map_err(|_| invalid())?;
        if let HistoryStart::After(after) = &start {
            if !history_opens(
                after.seal.as_ref().map(|seal| seal.last.0), through.position,
                after.genesis.db.same_database(log.address()), after.genesis.feed_key.as_bytes() == key.as_slice(),
            ) {
                return Err(invalid());
            }
        }
        let result = log.page(history, start, Lsn(through.position), PAGE_SEALS).await;

        self.confirmed_capability(id).await?;
        let database_id = Bytes::copy_from_slice(&request.database.0);
        let entries = result.map_err(|error| match error {
            HistoryError::Retired(floor) => Reason::CutRetired(proto::refusal::CutRetired {
                cut: Some(proto::Cut { database_id, position: Some(floor), time_micros: None }),
            }),
            HistoryError::Undone(mark) => {
                let time_micros = mark.cap_time_micros();
                Reason::Undone(proto::refusal::Undone {
                    restored_marker: Some(proto::Cut { database_id: database_id.clone(), position: Some(mark.at), time_micros }),
                    cap: Some(proto::Cut { database_id, position: Some(mark.position), time_micros }),
                })
            }
            HistoryError::Moved { pool, route_generation } => crate::cell::heads::moved(pool, route_generation),
            HistoryError::Unsealable => Reason::CutUnsealable(proto::refusal::CutUnsealable {
                cut: Some(proto::Cut { database_id, position: Some(through.position), time_micros: through.time_micros }),
                inherited_through: None,
            }),
            HistoryError::Discontinuous => Reason::IncompleteHistory(Empty {}),
            HistoryError::Read(error) => refusal(&error),
        })?;
        let continuation = entries.last().filter(|entry| history_goes_on(entry.witness().seal.as_ref().map(|seal| seal.last.0), through.position))
            .map(|entry| exact_evidence(entry.witness())).transpose().map_err(|error| refusal(&error))?;
        let entries = entries.into_iter().map(|entry| {
            let frames = entry.frames().iter().map(crate::protocol::seal_evidence::frame_evidence)
                .collect::<std::result::Result<_, _>>().map_err(|error| refusal(&error))?;
            Ok::<_, Reason>(proto::SealedFrames { sealed: Some(exact_evidence(entry.witness()).map_err(|error| refusal(&error))?), frames })
        }).collect::<std::result::Result<_, _>>()?;
        let release = self.directory_release(id, &pool).await?;
        Ok((proto::SealsAfterPage { entries, continuation }, release))
    }

    pub(super) async fn restore_chain_page(&self, request: DecodedRestoreChain) -> Reply<(proto::RestoreChainPage, AnswerRelease)> {
        let id = uuid::Uuid::from_bytes(request.database.0);
        let (admitted, pool) = if let Some((admitted, pool, _)) = self.confirmed_capability(id).await? {
            (admitted, pool)
        } else {
            let Binding { database: admitted, pool, .. } = self.heads.resolve_database(&self.principal, id)
                .await.map_err(|error| refusal(&error))??;
            (admitted, pool)
        };
        let from_marker = request.from_marker.map(std::num::NonZeroU64::get);
        let database_id = Bytes::copy_from_slice(&request.database.0);
        let history = self.heads.seal_history.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let page = self.heads.access
            .restore_chain(&pool, admitted, self.writer_epoch, history, from_marker, PAGE_RESTORES)
            .await;
        self.confirmed_capability(id).await?;
        let page = page.map_err(|error| chain_refusal(&database_id, from_marker, error))?;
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
        };
        let release = self.directory_release(admitted.uuid(), &pool).await?;
        Ok((proto::RestoreChainPage { entries, end: Some(end) }, release))
    }
}

/// The refusal a restore chain read meets, `from_marker` the marker it read back from (the newest when absent).
pub(super) fn chain_refusal(database_id: &bytes::Bytes, from_marker: Option<u64>, error: HistoryError) -> Reason {
    match error {
        HistoryError::Moved { pool, route_generation } => crate::cell::heads::moved(pool, route_generation),
        HistoryError::Retired(position) => Reason::CutRetired(proto::refusal::CutRetired {
            cut: Some(proto::Cut { database_id: database_id.clone(), position: Some(position), time_micros: None }),
        }),
        HistoryError::Undone(mark) => {
            let time_micros = mark.cap_time_micros();
            Reason::Undone(proto::refusal::Undone {
                restored_marker: Some(proto::Cut { database_id: database_id.clone(), position: Some(mark.at), time_micros }),
                cap: Some(proto::Cut { database_id: database_id.clone(), position: Some(mark.position), time_micros }),
            })
        }
        HistoryError::Unsealable => Reason::CutUnsealable(proto::refusal::CutUnsealable {
            cut: from_marker.map(|position| proto::Cut { database_id: database_id.clone(), position: Some(position), time_micros: None }),
            inherited_through: None,
        }),
        HistoryError::Discontinuous => Reason::IncompleteHistory(Empty {}),
        HistoryError::Read(error) => refusal(&error),
    }
}

fn invalid() -> Reason {
    Reason::InvalidRequest(Default::default())
}
