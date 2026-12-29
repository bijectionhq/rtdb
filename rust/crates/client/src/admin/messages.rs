//! The orders and their answers as `rtdb.admin.v1` carries them.
//!
//! An answer about another database, or one without what the schema requires, settles nothing.
#[cfg(test)]
use rtdb_domain::names::CellName;
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::{error::Anomaly, timestamp::Timestamp};

use super::{
    CreateDatabase, DeleteDatabase, DatabaseHead, ErasureProof, FailoverRegion, ForkDatabase, Restored,
    RestoreDatabase, ResumeDatabase, Resumed, Rewind, Standing, SuspendDatabase, Suspension, proto,
};
use crate::answers::malformed;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod messages_w40_step;
use messages_w40_step as step;
pub use messages_w40_step::DatabaseStatus;

pub(super) fn status(database: DatabaseId, told: proto::DatabaseStatus) -> Result<DatabaseHead, Anomaly> {
    let state = step::status_for(&told.database_id, &database.0, told.state);
    let (state, head_version) = step::head_for(state, told.head_version).ok_or_else(malformed)?;
    Ok(DatabaseHead { state, head_version })
}

pub(super) fn create(order: &CreateDatabase) -> proto::CreateDatabaseRequest {
    proto::CreateDatabaseRequest {
        name: order.name.clone(), database_id: Some(order.database.0.to_vec()), statement: order.statement.to_vec(),
    }
}

pub(super) fn fork(order: &ForkDatabase) -> proto::ForkDatabaseRequest {
    proto::ForkDatabaseRequest {
        retry_key: order.key.as_bytes().to_vec(), parent_database_id: order.parent.0.to_vec(), at: Some(order.at.0),
        name: order.name.clone(), database_id: order.child.0.to_vec(),
    }
}

pub(super) fn suspend(order: &SuspendDatabase, writer_epoch: Option<u64>) -> proto::SuspendDatabaseRequest {
    proto::SuspendDatabaseRequest {
        writer_epoch, retry_key: order.key.as_bytes().to_vec(),
        database_id: order.database.0.to_vec(),
    }
}

pub(super) fn resume(order: &ResumeDatabase) -> proto::ResumeDatabaseRequest {
    proto::ResumeDatabaseRequest {
        retry_key: order.key.as_bytes().to_vec(), suspension: Some(suspension(&order.suspension)),
        expected_head: Some(cut(order.suspension.database, order.expected_head)),
    }
}

pub(super) fn restore(order: &RestoreDatabase) -> proto::RestoreDatabaseRequest {
    proto::RestoreDatabaseRequest {
        retry_key: order.key.as_bytes().to_vec(),
        database_id: order.database.0.to_vec(),
        to: Some(cut(order.database, order.to)),
        expected_head: order.expected_head.map(|head| cut(order.database, head)),
    }
}

pub(super) fn delete(order: &DeleteDatabase) -> proto::DeleteDatabaseRequest {
    proto::DeleteDatabaseRequest { database_id: order.database_id.0.to_vec(), expected_version: Some(order.expected_version) }
}

pub(super) fn read_cut(order: &FailoverRegion, challenge: [u8; 16]) -> proto::FailoverRegionRequest {
    proto::FailoverRegionRequest {
        lost_cell: order.lost_cell.to_string(),
        order: Some(proto::failover_region_request::Order::ReadCut(proto::ReadCertifiedCut { challenge: challenge.to_vec() })),
    }
}

pub(super) fn certified_cut(order: &FailoverRegion, reply: proto::FailoverRegionReply) -> Result<proto::CertifiedCut, Anomaly> {
    let Some(proto::failover_region_reply::Outcome::CertifiedCut(cut)) = reply.outcome else { return Err(malformed()) };
    if !step::is_same(cut.lost_cell.as_bytes(), order.lost_cell.as_str().as_bytes()) { return Err(malformed()); }
    Ok(cut)
}

pub(super) fn failover(order: &FailoverRegion, digest: [u8; 32]) -> proto::FailoverRegionRequest {
    proto::FailoverRegionRequest {
        lost_cell: order.lost_cell.to_string(),
        order: Some(proto::failover_region_request::Order::TakeOver(proto::TakeOverDatabases {
            operation_id: order.loss.to_vec(), manifest_digest: digest.to_vec(),
            databases: vec![proto::TakeOver {
                lost_database_id: order.lost.0.to_vec(), replacement_database_id: order.replacement.0.to_vec(),
            }],
        })),
    }
}

fn suspension(suspension: &Suspension) -> proto::Suspension {
    proto::Suspension {
        token: suspension.token.clone(), freeze: None,
        retry_key: suspension.key.as_bytes().to_vec(), fence: Some(cut(suspension.database, suspension.fence)),
    }
}

fn cut(database: DatabaseId, at: Standing) -> proto::Cut {
    proto::Cut { database_id: database.0.to_vec(), position: Some(at.version.0), time_micros: at.time.map(|time| time.0) }
}

pub(super) fn named(database: DatabaseId, name: &str, told: proto::NamedDatabase) -> Result<DatabaseId, Anomaly> {
    if !step::is_pair(told.name.as_bytes(), name.as_bytes(), &told.database_id, &database.0) { return Err(malformed()); }
    Ok(database)
}

pub(super) fn suspended(order: &SuspendDatabase, told: proto::Suspension) -> Result<Suspension, Anomaly> {
    if told.token.is_empty() || !step::is_same(&told.retry_key, order.key.as_bytes()) { return Err(malformed()); }
    Ok(Suspension {
        database: order.database, token: told.token, key: order.key.clone(), fence: standing(order.database, told.fence)?,
    })
}

pub(super) fn resumed(database: DatabaseId, told: proto::ResumedDatabase) -> Result<Resumed, Anomaly> {
    if !step::is_same(&told.database_id, &database.0) { return Err(malformed()); }
    Ok(Resumed { database_id: database, head: standing(database, told.head)? })
}

pub(super) fn restored(order: &RestoreDatabase, told: proto::RestoredDatabase) -> Result<Restored, Anomaly> {
    if !step::is_same(&told.database_id, &order.database.0) { return Err(malformed()); }
    Ok(Restored {
        database_id: order.database,
        rewind: told.rewind.map(|rewind| Rewind {
            through: Standing { version: Version(rewind.through), time: rewind.through_time_micros.map(Timestamp) }, at: Version(rewind.at),
        }),
    })
}

pub(super) fn deleted(order: &DeleteDatabase, told: proto::ErasureProof) -> Result<ErasureProof, Anomaly> {
    if !step::is_proof(&told.database_id, &order.database_id.0, told.proof.len()) { return Err(malformed()); }
    Ok(ErasureProof(told.proof))
}

/// The certificate that answers this order. Its signature is not checked yet.
pub(super) fn failed_over(
    order: &FailoverRegion, digest: [u8; 32], told: proto::FailoverRegionReply,
) -> Result<proto::FailoverCertificate, Anomaly> {
    let Some(proto::failover_region_reply::Outcome::Certificate(told)) = told.outcome else { return Err(malformed()) };
    let same = step::is_pair(&told.operation_id, &order.loss, &told.manifest_digest, &digest)
        && step::is_same(told.lost_cell.as_bytes(), order.lost_cell.as_str().as_bytes());
    if !step::ends_each(same, told.databases.len(), 1) { return Err(malformed()); }
    Ok(told)
}

pub(super) fn standing(database: DatabaseId, told: Option<proto::Cut>) -> Result<Standing, Anomaly> {
    let told = told.ok_or_else(malformed)?;
    if !step::is_same(&told.database_id, &database.0) { return Err(malformed()); }
    Ok(Standing { version: Version(told.position.ok_or_else(malformed)?), time: told.time_micros.map(Timestamp) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::OrderKey;

    const DB: DatabaseId = DatabaseId([7; 16]);

    fn key() -> OrderKey { OrderKey::from_bytes(vec![3; 24]).unwrap() }

    fn order() -> SuspendDatabase { SuspendDatabase { key: key(), database: DB } }

    fn answer() -> proto::Suspension {
        proto::Suspension { token: vec![42], freeze: None, retry_key: key().as_bytes().to_vec(), fence: Some(cut(DB, Standing { version: Version(0), time: None })) }
    }

    #[test]
    fn a_suspension_goes_back_as_it_was_answered() {
        let told = suspended(&order(), answer()).unwrap();
        assert_eq!(suspension(&told), answer());
        let head = Standing { version: Version(9), time: Some(Timestamp(-3)) };
        let sent = resume(&ResumeDatabase { key: key(), suspension: told, expected_head: head });
        assert_eq!(standing(DB, sent.expected_head), Ok(head));
        assert_eq!(sent.suspension, Some(answer()));
    }

    #[test]
    fn delete_carries_the_exact_database_and_revision() {
        let order = DeleteDatabase { database_id: DB, expected_version: 4 };
        assert_eq!(delete(&order), proto::DeleteDatabaseRequest { database_id: DB.0.to_vec(), expected_version: Some(4) });
        let proof = |id: DatabaseId, proof| proto::ErasureProof { database_id: id.0.to_vec(), proof };
        assert!(deleted(&order, proof(DB, vec![])).is_err());
        assert!(deleted(&order, proof(DatabaseId([8; 16]), vec![1])).is_err());
        assert_eq!(deleted(&order, proof(DB, vec![1])).unwrap().as_bytes(), &[1]);
    }

    #[test]
    fn an_answer_about_another_database_or_order_settles_nothing() {
        let other = DatabaseId([8; 16]);
        for told in [
            proto::Suspension { fence: Some(cut(other, Standing { version: Version(0), time: None })), ..answer() },
            proto::Suspension { token: vec![], ..answer() },
            proto::Suspension { retry_key: vec![4; 24], ..answer() }, proto::Suspension { fence: None, ..answer() },
            proto::Suspension { fence: Some(proto::Cut { position: None, ..cut(DB, Standing { version: Version(1), time: None }) }), ..answer() },
        ] {
            assert_eq!(suspended(&order(), told), Err(malformed()));
        }
        let named_as = |name: &str, id: DatabaseId| proto::NamedDatabase { name: name.into(), basis: None, birth: None, database_id: id.0.to_vec() };
        assert_eq!(named(DB, "app", named_as("app", DB)).unwrap(), DB);
        assert_eq!(named(DB, "app", named_as("app", other)), Err(malformed()));
        assert_eq!(named(DB, "app", named_as("other", DB)), Err(malformed()));
    }

    #[test]
    fn status_requires_a_known_state_of_the_requested_database() {
        use proto::database_status::State;

        let reply = |state| proto::DatabaseStatus { database_id: DB.0.to_vec(), state, terminal: None, head_version: Some(4) };
        for (wire, expected) in [
            (State::Serving, DatabaseStatus::Serving),
            (State::Suspending, DatabaseStatus::Suspending),
            (State::Suspended, DatabaseStatus::Suspended),
            (State::Resuming, DatabaseStatus::Resuming),
            (State::Quarantined, DatabaseStatus::Quarantined),
            (State::Ended, DatabaseStatus::Ended),
        ] {
            assert_eq!(status(DB, reply(wire as i32)), Ok(DatabaseHead { state: expected, head_version: 4 }));
            assert_eq!(status(DB, proto::DatabaseStatus { head_version: None, ..reply(wire as i32) }), Err(malformed()));
            assert_eq!(status(DatabaseId([8; 16]), reply(wire as i32)), Err(malformed()));
        }
        let genesis = proto::DatabaseStatus { head_version: Some(0), ..reply(State::Serving as i32) };
        assert_eq!(status(DB, genesis), Ok(DatabaseHead { state: DatabaseStatus::Serving, head_version: 0 }));
        for state in [State::Unspecified as i32, -1, 7, i32::MAX] {
            assert_eq!(status(DB, reply(state)), Err(malformed()));
        }
    }

    #[test]
    fn failover_uses_one_database_and_the_cut_of_the_lost_cell() {
        use proto::failover_region_reply::Outcome;
        let order = FailoverRegion {
            loss: [1; 16], lost_cell: CellName::try_from("lost".to_owned()).unwrap(),
            lost: DB, replacement: DatabaseId([4; 16]),
        };
        let reply = |outcome| proto::FailoverRegionReply { outcome: Some(outcome) };
        let cut = |cell: &str| reply(Outcome::CertifiedCut(proto::CertifiedCut {
            lost_cell: cell.into(), manifest_digest: vec![2; 32], ..Default::default()
        }));
        assert!(certified_cut(&order, cut("elsewhere")).is_err());
        let digest = certified_cut(&order, cut("lost")).unwrap().manifest_digest.try_into().unwrap();
        let Some(proto::failover_region_request::Order::TakeOver(sent)) = failover(&order, digest).order else { panic!() };
        assert_eq!(sent.manifest_digest, digest);
        assert_eq!(sent.databases, [proto::TakeOver { lost_database_id: DB.0.to_vec(), replacement_database_id: vec![4; 16] }]);
        let told = proto::FailoverCertificate {
            operation_id: sent.operation_id, lost_cell: "lost".into(), manifest_digest: sent.manifest_digest,
            databases: vec![Default::default()], ..Default::default()
        };
        let certificate = |told| reply(Outcome::Certificate(told));
        assert_eq!(failed_over(&order, digest, certificate(told.clone())).unwrap(), told);
        assert!(failed_over(&order, [7; 32], certificate(told.clone())).is_err());
        assert!(failed_over(&order, digest, cut("lost")).is_err());
        assert!(failed_over(&order, digest, certificate(proto::FailoverCertificate { databases: vec![], ..told })).is_err());
    }

}
