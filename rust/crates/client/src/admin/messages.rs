//! The orders and their answers as `rtdb.admin.v1` carries them.
//!
//! An answer about another database, or one without what the schema requires, settles nothing.
use rtdb_domain::names::{CellName, PoolName};
use rtdb_value::{coord::{DatabaseId, Version}, error::Anomaly, timestamp::Timestamp};
use rtdb_wire::disposal::v1 as disposal;

use super::{
    CreateDatabase, DeleteDatabase, DropCoverage, DropStatement, ErasureProof, FailoverCertificate, FailoverRegion, ForkDatabase, Restored,
    RestoreDatabase, ResumeDatabase, Resumed, Rewind, Serving, Standing, SuspendDatabase, Suspension, TakeOverEnd, proto,
};
use crate::answers::malformed;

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
        scope: Some(proto::ScopeRef { database_id: order.database.0.to_vec(), writer_epoch: order.writer_epoch }),
    }
}

pub(super) fn resume(order: &ResumeDatabase) -> proto::ResumeDatabaseRequest {
    proto::ResumeDatabaseRequest {
        retry_key: order.key.as_bytes().to_vec(), suspension: Some(suspension(&order.suspension)),
        expected_head: Some(cut(order.suspension.stopped.database, order.expected_head)),
    }
}

pub(super) fn restore(order: &RestoreDatabase) -> proto::RestoreDatabaseRequest {
    proto::RestoreDatabaseRequest {
        retry_key: order.key.as_bytes().to_vec(),
        scope: Some(proto::ScopeRef { database_id: order.database.0.to_vec(), writer_epoch: order.writer_epoch }),
        to: Some(cut(order.database, order.to)), keep_undone_as: order.keep_undone_as.clone(),
        expected_head: order.expected_head.map(|head| cut(order.database, head)),
    }
}

pub(super) fn delete(order: &DeleteDatabase) -> proto::DeleteDatabaseRequest {
    proto::DeleteDatabaseRequest {
        name: order.name.clone(), statement: Some(statement(&order.statement)), writer_epoch: order.writer_epoch,
        owed_counters_abandoned: order.owed_counters_abandoned, cascade_forks: order.cascade_forks,
    }
}

pub(super) fn failover(order: &FailoverRegion) -> proto::FailoverRegionRequest {
    proto::FailoverRegionRequest {
        lost_cell: order.lost_cell.to_string(),
        order: Some(proto::failover_region_request::Order::TakeOver(proto::TakeOverDatabases {
            operation_id: order.loss.to_vec(), manifest_digest: order.cut.to_vec(),
            databases: order.databases.iter().map(|named| proto::TakeOver {
                lost_database_id: named.lost.0.to_vec(), replacement_database_id: named.replacement.0.to_vec(),
            }).collect(),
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

fn suspension(suspension: &Suspension) -> proto::Suspension {
    let stopped = &suspension.stopped;
    proto::Suspension {
        scope: Some(proto::ServingScope {
            r#ref: Some(proto::ScopeRef { database_id: stopped.database.0.to_vec(), writer_epoch: stopped.writer_epoch }),
            pool: stopped.pool.to_string(), cell: stopped.cell.to_string(),
        }),
        retry_key: suspension.key.as_bytes().to_vec(), fence: Some(cut(stopped.database, suspension.fence)),
    }
}

fn cut(database: DatabaseId, at: Standing) -> proto::Cut {
    proto::Cut { database_id: database.0.to_vec(), position: Some(at.version.0), time_micros: at.time.map(|time| time.0) }
}

pub(super) fn named(database: DatabaseId, name: &str, told: proto::NamedDatabase) -> Result<Serving, Anomaly> {
    if told.name != name || told.database_id != database.0 { return Err(malformed()); }
    serving(database, told.scope)
}

pub(super) fn suspended(order: &SuspendDatabase, told: proto::Suspension) -> Result<Suspension, Anomaly> {
    if told.retry_key != order.key.as_bytes() { return Err(malformed()); }
    Ok(Suspension {
        stopped: serving(order.database, told.scope)?, key: order.key.clone(), fence: standing(order.database, told.fence)?,
    })
}

pub(super) fn resumed(database: DatabaseId, told: proto::ResumedDatabase) -> Result<Resumed, Anomaly> {
    Ok(Resumed { serving: serving(database, told.scope)?, head: standing(database, told.head)? })
}

pub(super) fn restored(order: &RestoreDatabase, told: proto::RestoredDatabase) -> Result<Restored, Anomaly> {
    let kept = told.kept_database_id.map(|id| id.try_into().map(DatabaseId).map_err(|_| malformed())).transpose()?;
    // A head that was to be kept is not discarded without a word, and one that was to be discarded is not kept unnoticed.
    if told.rewind.is_some() && kept.is_some() != order.keep_undone_as.is_some() { return Err(malformed()); }
    Ok(Restored {
        serving: serving(order.database, told.scope)?,
        rewind: told.rewind.map(|rewind| Rewind {
            through: Standing { version: Version(rewind.through), time: rewind.through_time_micros.map(Timestamp) }, at: Version(rewind.at),
        }),
        kept,
    })
}

pub(super) fn deleted(order: &DeleteDatabase, told: proto::ErasureProof) -> Result<ErasureProof, Anomaly> {
    if told.name != order.name || told.proof.is_empty() { return Err(malformed()); }
    Ok(ErasureProof { record: told.proof, unreadable_by: told.unreadable_by_micros.map(Timestamp) })
}

pub(super) fn failed_over(order: &FailoverRegion, told: proto::FailoverRegionReply) -> Result<FailoverCertificate, Anomaly> {
    use proto::{failed_over_database::Outcome, failover_region_reply::Outcome as Answer};
    let Some(Answer::Certificate(told)) = told.outcome else { return Err(malformed()) };
    let same_loss = told.operation_id == order.loss && told.lost_cell == order.lost_cell.as_str() && told.manifest_digest == order.cut;
    if !same_loss || told.databases.len() != order.databases.len() { return Err(malformed()); }
    let databases = order.databases.iter().zip(&told.databases).map(|(named, ended)| {
        if ended.lost_database_id != named.lost.0 || ended.replacement_database_id != named.replacement.0 { return Err(malformed()); }
        Ok((*named, match ended.outcome.as_ref().ok_or_else(malformed)? {
            Outcome::Serves(serves) => TakeOverEnd::Serves { covered: Version(serves.covered_version) },
            Outcome::IdSpent(_) => TakeOverEnd::IdSpent,
        }))
    }).collect::<Result<_, Anomaly>>()?;
    Ok(FailoverCertificate {
        replacement_cell: CellName::try_from(told.replacement_cell.clone()).map_err(|_| malformed())?,
        partner_region: told.partner_region.clone(), images_readable_until: Timestamp(told.images_readable_until_micros), databases,
        signed: told,
    })
}

fn serving(database: DatabaseId, told: Option<proto::ServingScope>) -> Result<Serving, Anomaly> {
    let told = told.ok_or_else(malformed)?;
    let scope = told.r#ref.ok_or_else(malformed)?;
    if scope.database_id != database.0 { return Err(malformed()); }
    Ok(Serving {
        database, writer_epoch: scope.writer_epoch,
        pool: PoolName::try_from(told.pool).map_err(|_| malformed())?, cell: CellName::try_from(told.cell).map_err(|_| malformed())?,
    })
}

fn standing(database: DatabaseId, told: Option<proto::Cut>) -> Result<Standing, Anomaly> {
    let told = told.ok_or_else(malformed)?;
    if told.database_id != database.0 { return Err(malformed()); }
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

    fn order() -> SuspendDatabase { SuspendDatabase { key: key(), database: DB, writer_epoch: 4 } }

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
        assert_eq!(named(DB, "app", named_as("app", DB)).unwrap().writer_epoch, 4);
        assert_eq!(named(DB, "app", named_as("app", other)), Err(malformed()));
        assert_eq!(named(DB, "app", named_as("other", DB)), Err(malformed()));
    }

    #[test]
    fn a_restore_says_what_became_of_the_undone_head() {
        let restore = |keep: Option<&str>| RestoreDatabase {
            key: key(), database: DB, writer_epoch: 4, to: Standing { version: Version(2), time: None },
            expected_head: Some(Standing { version: Version(9), time: None }), keep_undone_as: keep.map(str::to_owned),
        };
        let sent = super::restore(&restore(None));
        assert_eq!((sent.scope.unwrap().writer_epoch, sent.expected_head.unwrap().position, sent.to.unwrap().position), (4, Some(9), Some(2)));
        let rewind = || Some(proto::restored_database::Rewind { through: 2, at: 12, through_time_micros: Some(5) });
        let told = |rewind, kept: Option<DatabaseId>| proto::RestoredDatabase { scope: scope(DB), rewind, kept_database_id: kept.map(|id| id.0.to_vec()) };
        let kept = DatabaseId([9; 16]);
        assert_eq!(restored(&restore(Some("undone")), told(rewind(), Some(kept))).unwrap().kept, Some(kept));
        assert_eq!(restored(&restore(None), told(rewind(), None)).unwrap().rewind.unwrap().at, Version(12));
        assert_eq!(restored(&restore(None), told(rewind(), Some(kept))), Err(malformed()));
        assert_eq!(restored(&restore(Some("undone")), told(rewind(), None)), Err(malformed()));
        assert_eq!(restored(&restore(Some("undone")), told(None, None)).unwrap().rewind, None);
    }

    #[test]
    fn a_failover_certificate_is_about_the_order_and_ends_every_database_of_it() {
        use proto::failed_over_database::{IdSpent, Outcome, Serves};
        use crate::admin::TakeOver;
        let id = |byte| DatabaseId([byte; 16]);
        let order = FailoverRegion {
            loss: [1; 16], lost_cell: CellName::try_from("lost".to_owned()).unwrap(), cut: [2; 32],
            databases: vec![TakeOver { lost: id(3), replacement: id(4) }, TakeOver { lost: id(5), replacement: id(6) }],
        };
        let sent = failover(&order);
        assert_eq!(sent.lost_cell, "lost");
        let Some(proto::failover_region_request::Order::TakeOver(sent)) = sent.order else { panic!("it takes over") };
        assert_eq!((sent.databases[1].lost_database_id.as_slice(), sent.databases[1].replacement_database_id.as_slice()), (&[5; 16][..], &[6; 16][..]));
        let ended = |lost: u8, replacement: u8, outcome| proto::FailedOverDatabase {
            lost_database_id: vec![lost; 16], replacement_database_id: vec![replacement; 16], outcome,
        };
        let serves = Some(Outcome::Serves(Serves { covered_version: 9, ..Default::default() }));
        let told = proto::FailoverCertificate {
            operation_id: vec![1; 16], lost_cell: "lost".into(), manifest_digest: vec![2; 32], replacement_cell: "partner".into(),
            databases: vec![ended(3, 4, serves), ended(5, 6, Some(Outcome::IdSpent(IdSpent {})))], ..Default::default()
        };
        let answer = |outcome| proto::FailoverRegionReply { outcome: Some(outcome) };
        let certificate = |told| answer(proto::failover_region_reply::Outcome::Certificate(told));
        let read = failed_over(&order, certificate(told.clone())).unwrap();
        assert_eq!(read.databases[0].1, TakeOverEnd::Serves { covered: Version(9) });
        assert_eq!(read.databases[1], (order.databases[1], TakeOverEnd::IdSpent));
        for other in [
            proto::FailoverCertificate { operation_id: vec![7; 16], ..told.clone() },
            proto::FailoverCertificate { manifest_digest: vec![7; 32], ..told.clone() },
            proto::FailoverCertificate { databases: told.databases[..1].to_vec(), ..told.clone() },
            proto::FailoverCertificate { databases: told.databases.iter().rev().cloned().collect(), ..told.clone() },
            proto::FailoverCertificate { databases: vec![told.databases[0].clone(), ended(5, 6, None)], ..told.clone() },
        ] {
            assert_eq!(failed_over(&order, certificate(other)), Err(malformed()));
        }
        let cut = answer(proto::failover_region_reply::Outcome::CertifiedCut(Default::default()));
        assert_eq!(failed_over(&order, cut), Err(malformed()), "it answers another order");
        assert_eq!(failed_over(&order, proto::FailoverRegionReply { outcome: None }), Err(malformed()));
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
