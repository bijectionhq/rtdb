use rtdb_log::physical::Lsn;
use rtdb_cell_bridge::seal_history::{HistoryError, HistoryStart};
use rtdb_frame_evidence::retained::PAGE_RESTORES;
use rtdb_log::feed_key;
use rtdb_value::coord::TerminalCut;

use super::page_step::{
    HistoryAccess, HistoryQuestion, history_access, history_goes_on, history_opens, position_only, restored_cuts,
    unsealable_anchor,
};
use super::*;
use crate::protocol::seal_evidence::exact_evidence;

const PAGE_SEALS: usize = 32;

impl BoundHeads {
    /// The proof, the pool and the birth key of `id`, once its audience and the caller's capability admit a read of all its
    /// rows. `None` for a configured principal, which the caller resolves by name.
    async fn confirmed_capability(&self, id: uuid::Uuid) -> Reply<Option<(AdmittedDatabase, String, Vec<u8>)>> {
        let watch = match history_access(self.principal.is_capability(), self.heads.pool_watch.as_ref()) {
            HistoryAccess::Resolve => return Ok(None),
            HistoryAccess::Unavailable => return Err(Reason::Unavailable(Empty {})),
            HistoryAccess::Confirm(watch) => watch,
        };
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
        let history = self.heads.seal_history.get().ok_or(Reason::Unavailable(Empty {}))?;
        let log = self.heads.access.seal_history_read(&pool, admitted).await.map_err(|error| refusal(&error))?;

        let TerminalCut { position: through, time_micros } = request.through;
        let start = request.start.map_err(|_| invalid())?;
        if let HistoryStart::After(after) = &start {
            if !history_opens(
                after.seal.as_ref().map(|seal| seal.last.0), through,
                rtdb_log::log_address::names(&after.genesis.log_ref, log.address()), log.birth_feed_key().await.map_err(|_| Reason::Unavailable(Empty {}))? == key,
            ) {
                return Err(invalid());
            }
        }
        let result = log.page(history, start, Lsn(through), PAGE_SEALS).await;

        self.confirmed_capability(id).await?;
        let entries = result.map_err(|error| history_refusal(
            &Bytes::copy_from_slice(&request.database.0), HistoryQuestion::Seals { through, time_micros }, error,
        ))?;
        let continuation = entries.last().filter(|entry| history_goes_on(entry.witness().seal.as_ref().map(|seal| seal.last.0), through))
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
        let history = self.heads.seal_history.get().ok_or(Reason::Unavailable(Empty {}))?;
        let page = self.heads.access
            .restore_chain(&pool, admitted, self.writer_epoch, history, from_marker, PAGE_RESTORES)
            .await;
        self.confirmed_capability(id).await?;
        let page = page.map_err(|error| history_refusal(&database_id, HistoryQuestion::Restores { from_marker }, error))?;
        let entries = page.entries.iter()
            .map(|entry| crate::protocol::seal_evidence::sealed_restore(&database_id, entry))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|error| refusal(&error))?;
        let end = match page.end {
            rtdb_cell_bridge::seal_history::ChainEnd::More(next) => proto::restore_chain_page::End::NextMarker(next.0),
            rtdb_cell_bridge::seal_history::ChainEnd::Birth => proto::restore_chain_page::End::Birth(Empty {}),
            rtdb_cell_bridge::seal_history::ChainEnd::Floor(floor) => proto::restore_chain_page::End::Floor(
                crate::cell::heads::floor_evidence(&database_id, floor).map_err(|_| Reason::Unavailable(Empty {}))?,
            ),
        };
        let release = self.directory_release(admitted.uuid(), &pool).await?;
        Ok((proto::RestoreChainPage { entries, end: Some(end) }, release))
    }
}

/// Seals, restore chains and retained floors name the same database and restore coordinates.
pub(super) fn history_refusal(database_id: &Bytes, question: HistoryQuestion, error: HistoryError) -> Reason {
    let cut = |(position, time_micros)| proto::Cut {
        database_id: database_id.clone(), position: Some(position), time_micros,
    };
    match error {
        HistoryError::Moved { pool, route_generation } => crate::cell::heads::moved(pool, route_generation),
        HistoryError::Retired(position) => Reason::CutRetired(proto::refusal::CutRetired {
            cut: Some(cut(position_only(position))),
        }),
        HistoryError::Undone(mark) => {
            let (marker, cap) = restored_cuts(mark.at, mark.position, mark.cap_time_micros());
            Reason::Undone(proto::refusal::Undone {
                restored_marker: Some(cut(marker)),
                cap: Some(cut(cap)),
            })
        }
        HistoryError::Unsealable => Reason::CutUnsealable(proto::refusal::CutUnsealable {
            cut: unsealable_anchor(question).map(cut),
            inherited_through: None,
        }),
        HistoryError::Discontinuous => Reason::IncompleteHistory(Empty {}),
        HistoryError::Read(error) => refusal(&error),
    }
}

fn invalid() -> Reason {
    Reason::InvalidRequest(Default::default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_named_history_cut_is_returned_unsealable() {
        let database_id = Bytes::from_static(&[5; 16]);
        let cut = |position, time_micros| proto::Cut { database_id: database_id.clone(), position: Some(position), time_micros };
        for (question, expected) in [
            (HistoryQuestion::Seals { through: 0, time_micros: Some(-7) }, Some(cut(0, Some(-7)))),
            (HistoryQuestion::Restores { from_marker: Some(19) }, Some(cut(19, None))),
            (HistoryQuestion::Restores { from_marker: None }, None),
            (HistoryQuestion::Floors, None),
        ] {
            assert_eq!(history_refusal(&database_id, question, HistoryError::Unsealable),
                Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: expected, inherited_through: None }));
        }
    }

    #[test]
    fn both_restore_coordinates_carry_the_cap_instant_even_when_absent() {
        let database_id = Bytes::from_static(&[7; 16]);
        for (position, time_micros) in [(0, None), (3, Some(99))] {
            let mark = rtdb_history::lineage::RestoreMark { position, at: 9, cap: Timestamp(99) };
            let cut = |at| proto::Cut { database_id: database_id.clone(), position: Some(at), time_micros };
            assert_eq!(history_refusal(&database_id, HistoryQuestion::Floors, HistoryError::Undone(mark)),
                Reason::Undone(proto::refusal::Undone { restored_marker: Some(cut(9)), cap: Some(cut(position)) }));
        }
    }
}
