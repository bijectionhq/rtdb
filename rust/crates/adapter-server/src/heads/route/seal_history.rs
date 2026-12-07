use rtdb_auth::GrantKind;
use logkeeper_contract::{Lsn, SegmentId};
use rtdb_cell::seal_history::{HistoryError, HistoryStart, SealHistory};
use rtdb_auth::{Clock, ServingGrantRoute, VerifiedWorkloadGrant};
use rtdb_log::{feed_key, writer_seal::WriterSeal};

use super::*;

const PAGE_SEALS: usize = 32;
const PAGE_RESTORES: usize = 32;

impl NodeHeads {
    pub fn attach_seal_history(&self, history: SealHistory) {
        let _ = self.seal_history.set(history);
    }
}

impl BoundHeads {
    pub(super) async fn seal_history(&self, request: proto::SealsAfterRequest) -> Reply<proto::SealsAfterPage> {
        let id = uuid::Uuid::from_slice(&request.database_id).map_err(|_| invalid())?;
        let (pool, key, serving) = match self.principal.workload_grant() {
            Some(grant) if matches!(grant.kind(), GrantKind::Feed | GrantKind::Direct) && self.writer_epoch.is_none() => {
                let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                let interval = watch.confirm_interval(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?;
                (watch.serving_pool().to_owned(), interval.start, None)
            }
            Some(grant) if matches!(grant.kind(), GrantKind::Serving | GrantKind::Provisioning | GrantKind::Direct) => {
                let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                let Binding { database: db, pool, feed_key: key } = self.heads.resolve(&self.principal, &request.database_id, Some(grant.database()))
                    .await.map_err(|error| refusal(&error))??;
                if !grant.admits_scope_confirmation(&request.database_id, pool.as_str()) { return Err(Reason::Forbidden(Empty {})); }
                let epoch = self.writer_epoch.ok_or(Reason::Forbidden(Empty {}))?;
                let admitted = VerifiedWorkloadGrant::admit_serving(&self.principal, Some(self.heads.as_ref()), grant.database(), epoch,
                    ServingGrantRoute::AdapterRead, &watch.clock).await.map_err(|error| refusal(&error))?;
                (pool, feed_key::at_birth(&key, db), Some((admitted, watch.clock)))
            }
            Some(_) => return Err(Reason::Forbidden(Empty {})),
            None => {
                let Binding { database: db, pool, feed_key: key } = self.heads.resolve(&self.principal, &request.database_id, None)
                    .await.map_err(|error| refusal(&error))??;
                (pool, feed_key::at_birth(&key, db), None)
            }
        };
        let history = self.heads.seal_history.get().ok_or(Reason::Unavailable(Empty {}))?;
        let log = self.heads.access.seal_history_read(&pool, id).map_err(|error| refusal(&error))?;

        let through = request.through.filter(|cut| cut.database_id == request.database_id).ok_or_else(invalid)?;
        use proto::seals_after_request::Start;
        let start = match request.start.ok_or_else(invalid)? {
            Start::After(after) => {
                let (genesis, seal) = crate::protocol::seal_evidence::decode(&after, None).map_err(|_| invalid())?;
                let seal = seal.filter(|seal| seal.last.0 <= through.position && &genesis.db == log.address()
                    && genesis.feed_key.as_bytes() == key.as_slice()).ok_or_else(invalid)?;
                HistoryStart::After(WriterSeal { genesis, seal: Some(seal) })
            }
            Start::Genesis(genesis) => HistoryStart::Genesis {
                segment: SegmentId(u128::from_be_bytes(genesis.segment_id.as_ref().try_into().map_err(|_| invalid())?)),
                chain: genesis.chain_base.as_ref().try_into().map_err(|_| invalid())?,
                position: Lsn(genesis.position),
            },
        };
        let result = log.page(history, start, Lsn(through.position), PAGE_SEALS).await;

        if let Some((admission, clock)) = serving {
            admission.check(*id.as_bytes(), (&clock).now()).map_err(|error| refusal(&error))?;
        }
        if self.principal.workload_grant().is_some_and(|grant| matches!(grant.kind(), GrantKind::Feed | GrantKind::Direct)) {
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            watch.confirm_interval(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?;
        }
        let entries = result.map_err(|error| match error {
            HistoryError::Retired(floor) => Reason::CutRetired(proto::refusal::CutRetired {
                cut: Some(proto::Cut { database_id: request.database_id, position: floor, time_micros: None }),
            }),
            HistoryError::Undone(mark) => {
                let time_micros = (mark.position > 0 && mark.cap != rtdb_value::timestamp::Timestamp::MIN).then_some(mark.cap.0);
                Reason::Undone(proto::refusal::Undone {
                    restored_marker: Some(proto::Cut { database_id: request.database_id.clone(), position: mark.at, time_micros }),
                    cap: Some(proto::Cut { database_id: request.database_id, position: mark.position, time_micros }),
                })
            }
            HistoryError::Moved(pool) => crate::heads::name_gone(NameGone::Moved(pool)),
            HistoryError::Unsealable => Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(through.clone()) }),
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
        Ok(proto::SealsAfterPage { entries, continuation })
    }

    pub(super) async fn restore_chain_page(&self, request: proto::RestoreChainRequest) -> Reply<proto::RestoreChainPage> {
        if request.from_marker == Some(0) {
            return Err(invalid());
        }
        let Binding { database: db, pool, .. } = self.heads.resolve(&self.principal, &request.database_id, None)
            .await.map_err(|error| refusal(&error))??;
        let history = self.heads.seal_history.get().ok_or(Reason::Unavailable(Empty {}))?;
        let page = self.heads.access
            .restore_chain(&pool, db, self.writer_epoch, history, request.from_marker, PAGE_RESTORES)
            .await
            .map_err(|error| match error {
                HistoryError::Moved(dest) => crate::heads::name_gone(NameGone::Moved(dest)),
                HistoryError::Retired(position) => Reason::CutRetired(proto::refusal::CutRetired {
                    cut: Some(proto::Cut { database_id: request.database_id.clone(), position, time_micros: None }),
                }),
                HistoryError::Undone(mark) => {
                    let time_micros = (mark.position > 0 && mark.cap != rtdb_value::timestamp::Timestamp::MIN).then_some(mark.cap.0);
                    Reason::Undone(proto::refusal::Undone {
                        restored_marker: Some(proto::Cut { database_id: request.database_id.clone(), position: mark.at, time_micros }),
                        cap: Some(proto::Cut { database_id: request.database_id.clone(), position: mark.position, time_micros }),
                    })
                }
                HistoryError::Unsealable => Reason::CutUnsealable(proto::refusal::CutUnsealable {
                    cut: request.from_marker.map(|position| proto::Cut {
                        database_id: request.database_id.clone(), position, time_micros: None,
                    }),
                }),
                HistoryError::Discontinuous => Reason::IncompleteHistory(Empty {}),
                HistoryError::Read(error) => refusal(&error),
            })?;
        let entries = page.entries.iter()
            .map(|entry| crate::protocol::seal_evidence::sealed_restore(&request.database_id, entry))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|error| refusal(&error))?;
        let end = match page.end {
            rtdb_cell::seal_history::ChainEnd::More(next) => proto::restore_chain_page::End::NextMarker(next),
            rtdb_cell::seal_history::ChainEnd::Birth => proto::restore_chain_page::End::Birth(Empty {}),
            rtdb_cell::seal_history::ChainEnd::Floor(floor) => proto::restore_chain_page::End::Floor(
                crate::heads::floor_evidence(&request.database_id, floor).map_err(|_| Reason::Unavailable(Empty {}))?,
            ),
        };
        Ok(proto::RestoreChainPage { entries, end: Some(end) })
    }
}

fn wire(entry: &WriterSeal) -> proto::SealEvidence {
    seal_evidence(&entry.genesis, entry.seal.as_ref(), proto::SealKind::Exact)
}

fn invalid() -> Reason {
    Reason::InvalidRequest(Empty {})
}
