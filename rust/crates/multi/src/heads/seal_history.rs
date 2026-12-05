use logkeeper_contract::{Lsn, SegmentId};
use rtdb_cell::seal_history::{HistoryError, HistoryStart, SealHistory};
use rtdb_keys::storage::ObjectStore;
use rtdb_session::auth::{Clock, ServingGrantRoute, VerifiedWorkloadGrant};
use rtdb_types::{feed_key, writer_seal::WriterSeal};

use super::*;

const PAGE_SEALS: usize = 32;

impl NodeHeads {
    pub(crate) fn attach_seal_history(&self, store: Arc<dyn ObjectStore>, domain: String) {
        let _ = self.seal_history.set(SealHistory::new(store, domain));
    }
}

impl BoundHeads {
    pub(super) async fn seal_history(&self, request: proto::SealsAfterRequest) -> Reply<proto::SealsAfterPage> {
        let id = uuid::Uuid::from_slice(&request.database_id).map_err(|_| invalid())?;
        let (pool, key, serving) = match self.principal.workload_grant() {
            Some(grant) if grant.is_feed_grant() && self.writer_epoch.is_none() => {
                let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                let interval = watch.confirm_interval(&self.heads, &self.principal, Db(id)).await.map_err(|error| refusal(&error))?;
                (watch.serving_pool().clone(), interval.start, None)
            }
            Some(grant) if grant.is_serving_grant() => {
                let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                let Binding { db, pool, feed_key: key } = self.heads.resolve(&self.principal, &request.database_id, Some(grant.database()))
                    .await.map_err(|error| refusal(&error))??;
                if !grant.admits_scope_confirmation(&request.database_id, pool.as_str()) { return Err(Reason::Forbidden(Empty {})); }
                let epoch = self.writer_epoch.ok_or(Reason::Forbidden(Empty {}))?;
                let admitted = VerifiedWorkloadGrant::admit_serving(&self.principal, Some(self.heads.as_ref()), grant.database(), epoch,
                    ServingGrantRoute::AdapterRead, &watch.clock).await.map_err(|error| refusal(&error))?;
                (pool, feed_key::at_birth(&key, db.0), Some((admitted, watch.clock)))
            }
            Some(_) => return Err(Reason::Forbidden(Empty {})),
            None => {
                let Binding { db, pool, feed_key: key } = self.heads.resolve(&self.principal, &request.database_id, None)
                    .await.map_err(|error| refusal(&error))??;
                (pool, feed_key::at_birth(&key, db.0), None)
            }
        };
        let history = self.heads.seal_history.get().ok_or(Reason::Unavailable(Empty {}))?;
        let log = self.heads.logs.of(&pool).map_err(|error| refusal(&error))?.database(id);

        let through = request.through.filter(|cut| cut.database_id == request.database_id).ok_or_else(invalid)?;
        use proto::seals_after_request::Start;
        let start = match request.start.ok_or_else(invalid)? {
            Start::After(after) => {
                let (genesis, seal) = rtdb_adapter_server::protocol::seal_evidence::decode(&after, None).map_err(|_| invalid())?;
                let seal = seal.filter(|seal| seal.last.0 <= through.position && genesis.db == log.db
                    && genesis.feed_key.as_bytes() == key.as_slice()).ok_or_else(invalid)?;
                HistoryStart::After(WriterSeal { genesis, seal: Some(seal) })
            }
            Start::Genesis(genesis) => HistoryStart::Genesis {
                segment: SegmentId(u128::from_be_bytes(genesis.segment_id.as_ref().try_into().map_err(|_| invalid())?)),
                chain: genesis.chain_base.as_ref().try_into().map_err(|_| invalid())?,
                position: Lsn(genesis.position),
            },
        };
        let result = history.page(&log, start, Lsn(through.position), PAGE_SEALS).await;

        if let Some((admission, clock)) = serving {
            admission.check(*id.as_bytes(), (&clock).now()).map_err(|error| refusal(&error))?;
        }
        if self.principal.workload_grant().is_some_and(VerifiedWorkloadGrant::is_feed_grant) {
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            watch.confirm_interval(&self.heads, &self.principal, Db(id)).await.map_err(|error| refusal(&error))?;
        }
        let entries = result.map_err(|error| match error {
            HistoryError::Retired(floor) => Reason::CutRetired(proto::refusal::CutRetired {
                cut: Some(proto::Cut { database_id: request.database_id, position: floor, time_micros: None }),
            }),
            HistoryError::Unsealable => Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(through.clone()) }),
            HistoryError::Discontinuous => Reason::IncompleteHistory(Empty {}),
            HistoryError::Read(error) => refusal(&error),
        })?;
        let continuation = entries.last().filter(|entry| entry.seal.is_some_and(|seal| seal.last.0 < through.position))
            .map(wire);
        Ok(proto::SealsAfterPage { entries: entries.iter().map(wire).collect(), continuation })
    }
}

fn wire(entry: &WriterSeal) -> proto::SealEvidence {
    seal_evidence(&entry.genesis, entry.seal.as_ref(), proto::SealKind::Exact)
}

fn invalid() -> Reason {
    Reason::Unsupported(proto::refusal::Unsupported { feature: "invalid seal history cut or anchor".into() })
}
