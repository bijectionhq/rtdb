use rtdb_storage_encoding::coord::Lsn;
use rtdb_log::CommittedPacket;
use rtdb_cell_records::seal_history::HistoryError;
use rtdb_frame_evidence::retained::PAGE_RESTORES;
use rtdb_storage_encoding::coord::TerminalCut;

use super::page_step::{
    HistoryAccess, HistoryQuestion, history_access, history_goes_on, position_only, restored_cuts, unsealable_anchor,
};
use super::*;
use crate::protocol::seal_evidence::{ExactFrame, exact_frame, sealed_restore};

const PAGE_SEALS: usize = 32;

impl BoundHeads {
    /// The proof and the pool of `id`, once its audience and the caller's capability admit a read of all its
    /// rows. `None` for a configured principal, which the caller resolves by name.
    async fn confirmed_capability(&self, id: uuid::Uuid) -> Reply<Option<(AdmittedDatabase, String)>> {
        let watch = match history_access(self.principal.has_role_session(), self.heads.pool_watch.as_ref()) {
            HistoryAccess::Resolve => return Ok(None),
            HistoryAccess::Unavailable => return Err(Reason::Unavailable(Empty {})),
            HistoryAccess::Confirm(watch) => watch,
        };
        let confirmed = watch.confirm_database(&self.heads, &self.principal, id).await;
        let (admitted, _) = self.heads.confirmed_or_end(watch, &self.principal, id, confirmed).await?;
        Ok(Some((admitted, watch.serving_pool().to_owned())))
    }

    async fn history_address(&self, id: uuid::Uuid) -> Reply<(AdmittedDatabase, String)> {
        if let Some(confirmed) = self.confirmed_capability(id).await? {
            return Ok(confirmed);
        }
        let Binding { database, pool, .. } = self.heads.resolve_database(&self.principal, id)
            .await.map_err(|error| refusal(&error))??;
        Ok((database, pool))
    }

    pub(super) async fn seal_history(&self, request: DecodedSealsAfter) -> Reply<proto::SealsAfterPage> {
        let id = uuid::Uuid::from_bytes(request.database.0);
        let (admitted, pool) = self.history_address(id).await?;
        let history = self.heads.seal_history.get().ok_or(Reason::Unavailable(Empty {}))?;
        let log = self.heads.access.seal_history_read(&pool, admitted).await.map_err(|error| refusal(&error))?;

        let TerminalCut { position: through, time_micros } = request.through;
        let result = log.page(history, request.after, Lsn(through), PAGE_SEALS).await;

        self.confirmed_capability(id).await?;
        let packets = result.map_err(|error| history_refusal(
            &Bytes::copy_from_slice(&request.database.0), HistoryQuestion::Seals { through, time_micros }, error,
        ))?;
        let goes_on = packets.last().is_some_and(|packet| history_goes_on(packet.last().0, through));
        let entries = packets.iter().map(sealed_frames).collect::<Result<Vec<_>>>().map_err(|error| refusal(&error))?;
        let continuation = page_step::continuation_seal(goes_on, entries.last()).and_then(|entry| entry.sealed.clone());
        self.directory_release(id, &pool).await?;
        Ok(proto::SealsAfterPage { entries, continuation })
    }

    pub(super) async fn restore_chain_page(&self, request: DecodedRestoreChain) -> Reply<proto::RestoreChainPage> {
        let id = uuid::Uuid::from_bytes(request.database.0);
        let (admitted, pool) = self.history_address(id).await?;
        let from_marker = request.from_marker.map(std::num::NonZeroU64::get);
        let database_id = Bytes::copy_from_slice(&request.database.0);
        let history = self.heads.seal_history.get().ok_or(Reason::Unavailable(Empty {}))?;
        let page = self.heads.access
            .restore_chain(&pool, admitted, self.writer_epoch, history, from_marker, PAGE_RESTORES)
            .await;
        self.confirmed_capability(id).await?;
        let page = page.map_err(|error| history_refusal(&database_id, HistoryQuestion::Restores { from_marker }, error))?;
        let entries = page.entries.iter()
            .map(|entry| sealed_restore(&database_id, &entry.packet, &entry.opening))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|error| refusal(&error))?;
        let end = match page.end {
            rtdb_cell_records::seal_history::ChainEnd::More(next) => proto::restore_chain_page::End::NextMarker(next.0),
            rtdb_cell_records::seal_history::ChainEnd::Birth => proto::restore_chain_page::End::Birth(Empty {}),
            rtdb_cell_records::seal_history::ChainEnd::Floor(floor) => proto::restore_chain_page::End::Floor(
                crate::cell::heads::floor_evidence(&database_id, floor).map_err(|_| Reason::Unavailable(Empty {}))?,
            ),
        };
        self.directory_release(admitted.uuid(), &pool).await?;
        Ok(proto::RestoreChainPage { entries, end: Some(end) })
    }
}

/// A committed batch with every frame that it holds.
fn sealed_frames(packet: &CommittedPacket) -> Result<proto::SealedFrames> {
    let mut entry = proto::SealedFrames::default();
    for at in packet.first().0..=packet.last().0 {
        let ExactFrame { sealed, frame, .. } = exact_frame(packet, Lsn(at))?;
        entry.sealed = Some(sealed);
        entry.frames.push(frame);
    }
    Ok(entry)
}

/// Seals, restore chains and retained floors name the same database and restore coordinates.
pub(super) fn history_refusal(database_id: &Bytes, question: HistoryQuestion, error: HistoryError<rtdb_cell_registers::records::RouteGeneration>) -> Reason {
    match error {
        HistoryError::Moved { pool, route_generation } => crate::cell::heads::moved(pool, route_generation),
        HistoryError::Retired(at) => Reason::CutRetired(proto::CutRetired { cut: Some(history_cut(database_id, position_only(at))) }),
        HistoryError::Undone(mark) => undone_history(database_id, mark),
        HistoryError::Unsealable | HistoryError::Discontinuous => missing_history(database_id, question, error),
        HistoryError::Read(error) => refusal(&error),
    }
}

fn history_cut(database_id: &Bytes, (position, time_micros): (u64, Option<i64>)) -> proto::Cut {
    proto::Cut { database_id: database_id.clone(), position: Some(position), time_micros }
}

fn undone_history(database_id: &Bytes, mark: rtdb_storage_encoding::restore_interval::RestoreMark) -> Reason {
    let (marker, cap) = restored_cuts(mark.at, mark.position, mark.cap_time_micros());
    Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(history_cut(database_id, marker)), cap: Some(history_cut(database_id, cap)),
    })
}

fn missing_history<G>(database_id: &Bytes, question: HistoryQuestion, error: HistoryError<G>) -> Reason {
    page_step::history_gap(matches!(error, HistoryError::Discontinuous), Reason::IncompleteHistory(Empty {}),
        Reason::CutUnsealable(proto::CutUnsealable {
            cut: unsealable_anchor(question).map(|point| history_cut(database_id, point)), inherited_through: None,
        }))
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
                Reason::CutUnsealable(proto::CutUnsealable { cut: expected, inherited_through: None }));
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
