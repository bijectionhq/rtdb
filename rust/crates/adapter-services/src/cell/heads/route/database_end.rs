//! The signed answer to how a database ended.

use bytes::Bytes;
use rtdb_adapter_api::evidence::database_end::{EndStatedByPool, SharedCut, StatedCause, birth_key_digest, sign_database_end};
use rtdb_cell::head_access::ended::{END_DISAGREES_TOTAL, EndAnswer, StatedEnd, StatedLostCut};
use rtdb_cell_registers::{errors::TERMINAL_EVIDENCE_UNSETTLED, records::DatabaseEnd};
use rtdb_trust::authorization::DirectoryRead;
use rtdb_value::timestamp::Timestamp;

use super::{BoundHeads, covers, reach_step::CellRead};
use crate::cell::heads::address_step::end_micros;
use crate::protocol::{Outcome as Reply, decode::cell::DecodedDatabaseEnd, gone, lifecycle::refusal};
use crate::protocol::proto::{self, Empty, Reason, refusal::{GoneCause}};

/// How a database ended: the envelope that the pool signed, and beside it, unsigned, what a loss lost.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SignedEnd {
    pub(crate) statement: Bytes,
    pub(crate) lost_cut: Option<proto::LostCut>,
}

fn wire_cut(cut: StatedLostCut) -> proto::LostCut {
    let StatedLostCut { successor, end_version, sealed_at_end, pin_ids, complete } = cut;
    proto::LostCut {
        successor_database_id: Bytes::copy_from_slice(successor.as_bytes()), end_version: Some(end_version.0), sealed_at_end,
        pins_lost: Some(proto::PinsLost { pin_ids: pin_ids.iter().map(|id| Bytes::copy_from_slice(id)).collect(), complete }),
    }
}

enum Signable {
    Live(rtdb_cell::head_access::Pool),
    Ended(Box<StatedEnd>),
}

fn log_retry(db: uuid::Uuid, error: Option<rtdb_value::error::Anomaly>) {
    if let Some(error) = error { tracing::warn!(database = %db, code = error.code.name, "The head of a database could not be read for a signed end"); }
}

fn unsigned(answer: EndAnswer) -> Reason {
    super::route_step::unsigned_end(matches!(answer, EndAnswer::Unknown),
        Reason::Unauthorized(Default::default()), gone(GoneCause::Unspecified))
}

fn signable(answer: EndAnswer, db: uuid::Uuid, incidents: &dyn rtdb_observe::IncidentSink) -> Reply<Signable> {
    match answer {
        EndAnswer::Unknown | EndAnswer::Unexplained => return Err(unsigned(answer)),
        EndAnswer::AskAgain(error) => log_retry(db, error),
        EndAnswer::Disagreement(detail) => incidents.record(
            rtdb_observe::Incident::new(END_DISAGREES_TOTAL, TERMINAL_EVIDENCE_UNSETTLED.name, detail).with_database(db.to_string())),
        EndAnswer::NotEnded { pool } => return Ok(Signable::Live(pool)),
        EndAnswer::Ended(stated) => return Ok(Signable::Ended(stated)),
    }
    Err(Reason::Unavailable(Empty {}))
}

fn stated_cause(
    end: DatabaseEnd, unreadable_by_micros: Option<i64>, dropped_at_micros: Option<i64>,
    ordered: Option<rtdb_domain::end_order::DropOrdered>,
) -> StatedCause {
    match end {
        DatabaseEnd::Dropped => StatedCause::Dropped {
            unreadable_by: unreadable_by_micros.map(Timestamp), dropped_at: dropped_at_micros.map(Timestamp), ordered,
        },
        DatabaseEnd::Ended => StatedCause::Ended,
        DatabaseEnd::Lost(loss) => StatedCause::Lost {
            successor: loss.successor.0,
            shared: loss.surviving.map(|cut| SharedCut { position: cut.position, time: cut.time_micros.map(Timestamp) }),
        },
    }
}

impl BoundHeads {
    /// What this pool states of how the database ended, as a signed envelope, and `None` while it lives. A capability hears
    /// it where a route question would tell it the end. A node that cannot report a contradiction signs nothing.
    pub(crate) async fn database_end(&self, asked: DecodedDatabaseEnd) -> Reply<Option<SignedEnd>> {
        let DecodedDatabaseEnd { database, birth_key, challenge } = asked;
        let access = &self.heads.access;
        let capability = self.principal.role_session().ok_or(Reason::Unauthorized(Default::default()))?;
        self.heads.reaches_cell(CellRead::Database, Some(capability), false)?;
        let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let incidents = self.heads.incidents.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let signer = capability.pool_signer().ok_or(Reason::Unavailable(Empty {}))?;
        // The clock is read first, so nothing that the statement says is older than its time.
        let now = watch.wall.now();
        capability.check(now).map_err(|error| refusal(&error))?;
        let db = database.uuid();
        let answer = access.stated_end(db, self.principal.tenant_member(), covers(capability, db, now), &birth_key, self.heads.database_opener.as_ref())
            .await.map_err(|error| refusal(&error))?;
        let (pool, end) = match signable(answer, db, incidents.as_ref())? {
            Signable::Live(pool) => (pool, None),
            Signable::Ended(stated) => {
                let StatedEnd {
                    pool, end, head_version, position, unreadable_by_micros, dropped_at_micros, ordered, recorded_at_millis, lost_cut,
                } = *stated;
                let stated = EndStatedByPool {
                    cell: access.cell().to_owned(), pool: watch.serving_pool().to_owned(), database: db,
                    birth_key_digest: birth_key_digest(db, &birth_key),
                    cause: stated_cause(end, unreadable_by_micros, dropped_at_micros, ordered),
                    head_version, position, recorded_at: recorded_at_millis.map(|millis| Timestamp(end_micros(millis))),
                    challenge, observed_at: Timestamp(now.as_micros()),
                };
                let statement = sign_database_end(stated, &signer).map_err(|error| refusal(&error))?.into();
                (pool, Some(SignedEnd { statement, lost_cut: lost_cut.map(wire_cut) }))
            }
        };
        let pool = rtdb_domain::names::PoolName::try_from(pool.as_str().to_owned())
            .map_err(|_| Reason::Unauthorized(Default::default()))?;
        watch.release_directory(&self.heads, self.renewed().await?, DirectoryRead::Route { pool: &pool, id: database.0, birth_key: &birth_key })?;
        Ok(end)
    }
}
