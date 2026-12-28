//! The orders and their answers as `rtdb.admin.v1` carries them.
//!
//! An answer about another database, or one without what the schema requires, settles nothing.
use rtdb_domain::names::{CellName, PoolName};
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::{error::Anomaly, timestamp::Timestamp};
use rtdb_wire::disposal::v1 as disposal;

use super::{
    CreateDatabase, DeleteDatabase, DropCoverage, DropStatement, ErasureProof, FailoverRegion, ForkDatabase, Restored,
    RestoreDatabase, ResumeDatabase, Resumed, Rewind, Standing, SuspendDatabase, Suspension, proto,
};
use crate::answers::malformed;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod messages_w40_step;
use messages_w40_step as step;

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

pub(super) fn suspend(order: &SuspendDatabase) -> proto::SuspendDatabaseRequest {
    proto::SuspendDatabaseRequest {
        retry_key: order.key.as_bytes().to_vec(),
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

pub(super) fn delete(order: &DeleteDatabase) -> Result<proto::DeleteDatabaseRequest, Anomaly> {
    if order.statement.dropped != order.suspension.database {
        return Err(crate::answers::invalid("The suspension belongs to another database"));
    }
    Ok(proto::DeleteDatabaseRequest {
        name: order.name.clone(), statement: Some(statement(&order.statement)), writer_epoch: order.suspension.scope.epoch,
        owed_counters_abandoned: order.owed_counters_abandoned,
    })
}

pub(super) fn read_cut(order: &FailoverRegion) -> proto::FailoverRegionRequest {
    proto::FailoverRegionRequest {
        lost_cell: order.lost_cell.to_string(),
        order: Some(proto::failover_region_request::Order::ReadCut(proto::ReadCertifiedCut {})),
    }
}

pub(super) fn certified_cut(order: &FailoverRegion, reply: proto::FailoverRegionReply) -> Result<[u8; 32], Anomaly> {
    let Some(proto::failover_region_reply::Outcome::CertifiedCut(cut)) = reply.outcome else { return Err(malformed()) };
    if cut.lost_cell != order.lost_cell.as_str() { return Err(malformed()); }
    cut.manifest_digest.try_into().map_err(|_| malformed())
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

fn statement(stated: &DropStatement) -> disposal::DropStatement {
    use disposal::drop_statement::{Coverage, EndedBranch, Family, TargetOnly};
    let coverage = match &stated.coverage {
        DropCoverage::Family { statement, fence } => Coverage::Family(Family {
            statement_digest: statement.to_vec(), fence_version: fence.map(|version| version.0),
        }),
        DropCoverage::TargetOnly => Coverage::TargetOnly(TargetOnly {}),
        DropCoverage::EndedBranch { parent } => Coverage::EndedBranch(EndedBranch { parent_database_id: parent.0.to_vec() }),
    };
    disposal::DropStatement {
        dropped_database_id: stated.dropped.0.to_vec(), listed_database_id: stated.listed.0.to_vec(),
        hidden_restore_id: stated.hidden_restore.map(|id| id.to_vec()), coverage: Some(coverage),
    }
}

/// Server-issued suspension scope, validated and echoed only by the admin codec.
#[derive(Clone, Eq, PartialEq)]
pub(super) struct Stopped {
    epoch: u64,
    pool: PoolName,
    cell: CellName,
}

fn suspension(suspension: &Suspension) -> proto::Suspension {
    let stopped = &suspension.scope;
    proto::Suspension {
        scope: Some(proto::ServingScope {
            r#ref: Some(proto::ScopeRef { database_id: suspension.database.0.to_vec(), writer_epoch: stopped.epoch }),
            pool: stopped.pool.to_string(), cell: stopped.cell.to_string(),
        }),
        retry_key: suspension.key.as_bytes().to_vec(), fence: Some(cut(suspension.database, suspension.fence)),
    }
}

fn cut(database: DatabaseId, at: Standing) -> proto::Cut {
    proto::Cut { database_id: database.0.to_vec(), position: Some(at.version.0), time_micros: at.time.map(|time| time.0) }
}

pub(super) fn named(database: DatabaseId, name: &str, told: proto::NamedDatabase) -> Result<DatabaseId, Anomaly> {
    if !step::is_pair(told.name.as_bytes(), name.as_bytes(), &told.database_id, &database.0) { return Err(malformed()); }
    serving(database, told.scope)?;
    Ok(database)
}

pub(super) fn suspended(order: &SuspendDatabase, told: proto::Suspension) -> Result<Suspension, Anomaly> {
    if !step::is_same(&told.retry_key, order.key.as_bytes()) { return Err(malformed()); }
    Ok(Suspension {
        database: order.database, scope: serving(order.database, told.scope)?, key: order.key.clone(), fence: standing(order.database, told.fence)?,
    })
}

pub(super) fn resumed(database: DatabaseId, told: proto::ResumedDatabase) -> Result<Resumed, Anomaly> {
    serving(database, told.scope)?;
    Ok(Resumed { database_id: database, head: standing(database, told.head)? })
}

pub(super) fn restored(order: &RestoreDatabase, told: proto::RestoredDatabase) -> Result<Restored, Anomaly> {
    serving(order.database, told.scope)?;
    Ok(Restored {
        database_id: order.database,
        rewind: told.rewind.map(|rewind| Rewind {
            through: Standing { version: Version(rewind.through), time: rewind.through_time_micros.map(Timestamp) }, at: Version(rewind.at),
        }),
    })
}

pub(super) fn deleted(order: &DeleteDatabase, told: proto::ErasureProof) -> Result<ErasureProof, Anomaly> {
    if !step::is_proof(told.name.as_bytes(), order.name.as_bytes(), told.proof.len()) { return Err(malformed()); }
    Ok(ErasureProof { record: told.proof, unreadable_by: told.unreadable_by_micros.map(Timestamp) })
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

fn serving(database: DatabaseId, told: Option<proto::ServingScope>) -> Result<Stopped, Anomaly> {
    let told = told.ok_or_else(malformed)?;
    let scope = told.r#ref.ok_or_else(malformed)?;
    if scope.writer_epoch == 0 || !step::is_same(&scope.database_id, &database.0) { return Err(malformed()); }
    Ok(Stopped {
        epoch: scope.writer_epoch,
        pool: PoolName::try_from(told.pool).map_err(|_| malformed())?, cell: CellName::try_from(told.cell).map_err(|_| malformed())?,
    })
}

fn standing(database: DatabaseId, told: Option<proto::Cut>) -> Result<Standing, Anomaly> {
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

    fn scope(database: DatabaseId) -> Option<proto::ServingScope> {
        Some(proto::ServingScope {
            r#ref: Some(proto::ScopeRef { database_id: database.0.to_vec(), writer_epoch: 4 }), pool: "pool-a".into(), cell: "cell-a".into(),
        })
    }

    fn order() -> SuspendDatabase { SuspendDatabase { key: key(), database: DB } }

    fn answer() -> proto::Suspension {
        proto::Suspension { scope: scope(DB), retry_key: key().as_bytes().to_vec(), fence: Some(cut(DB, Standing { version: Version(0), time: None })) }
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
    fn delete_uses_only_the_suspension_of_the_database_being_deleted() {
        let mut order = DeleteDatabase {
            name: "app".into(), suspension: suspended(&order(), answer()).unwrap(), owed_counters_abandoned: false,
            statement: DropStatement { dropped: DB, listed: DB, hidden_restore: None, coverage: DropCoverage::TargetOnly },
        };
        assert_eq!(delete(&order).unwrap().writer_epoch, 4);
        order.statement.dropped = DatabaseId([6; 16]);
        assert!(delete(&order).is_err());
    }

    #[test]
    fn an_answer_about_another_database_or_order_settles_nothing() {
        let other = DatabaseId([8; 16]);
        for told in [
            proto::Suspension { scope: scope(other), ..answer() }, proto::Suspension { scope: None, ..answer() },
            proto::Suspension { retry_key: vec![4; 24], ..answer() }, proto::Suspension { fence: None, ..answer() },
            proto::Suspension { fence: Some(proto::Cut { position: None, ..cut(DB, Standing { version: Version(1), time: None }) }), ..answer() },
        ] {
            assert_eq!(suspended(&order(), told), Err(malformed()));
        }
        let named_as = |name: &str, id: DatabaseId| proto::NamedDatabase { name: name.into(), basis: None, database_id: id.0.to_vec(), scope: scope(id) };
        assert_eq!(named(DB, "app", named_as("app", DB)).unwrap(), DB);
        assert_eq!(named(DB, "app", named_as("app", other)), Err(malformed()));
        assert_eq!(named(DB, "app", named_as("other", DB)), Err(malformed()));
    }

    #[test]
    fn a_new_writer_does_not_change_the_database_or_the_order() {
        let mut next = scope(DB).unwrap();
        next.r#ref.as_mut().unwrap().writer_epoch = 19;
        for scope in [scope(DB), Some(next)] {
            let named_db = proto::NamedDatabase { name: "app".into(), database_id: DB.0.to_vec(), scope, ..Default::default() };
            assert_eq!(named(DB, "app", named_db), Ok(DB));
        }
        assert_eq!(suspend(&order()).database_id, DB.0);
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
        let digest = certified_cut(&order, cut("lost")).unwrap();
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

    #[test]
    fn a_drop_statement_names_the_version_zero() {
        use rtdb_wire::disposal::v1::drop_statement::{Coverage, Family};
        let stated = |coverage| super::statement(&DropStatement { dropped: DB, listed: DB, hidden_restore: None, coverage });
        let family = stated(DropCoverage::Family { statement: [5; 32], fence: Some(Version(0)) });
        assert!(matches!(family.coverage, Some(Coverage::Family(Family { fence_version: Some(0), statement_digest })) if statement_digest == [5; 32]));
        assert!(matches!(stated(DropCoverage::TargetOnly).coverage, Some(Coverage::TargetOnly(_))));
    }
}
