use std::sync::atomic::{AtomicUsize, Ordering};

use rtdb_adapter_api::AdminClient;
use rtdb_adapter_services::admin::{
    AdminRoutes,
    database::{DatabaseAdminAction, DatabaseAdminAuthority},
};
use rtdb_adapter_services::cell::lifecycle::DatabaseLifecycle;
use rtdb_adapter_services::protocol::decode::{admin::{DecodedDatabaseFork, DecodedDatabaseRestore, DecodedDatabaseSuspend}, cell::DecodedResume};
use rtdb_value::{error::{Anomaly, ForbiddenKind, Kind, NotFoundKind, Result}};
use rtdb_domain::{names::CellName, tenant::PrincipalIdentity};
use rtdb_wire::admin::v1 as proto;

use super::*;
use rtdb_cell_registers::{name::DatabaseName, records::Db};

#[derive(Debug, Default)]
struct DatabaseWork {
    admission: AtomicUsize,
    lookup: AtomicUsize,
    effect: AtomicUsize,
}

#[derive(Debug, PartialEq, Eq)]
struct WorkSnapshot {
    admission: usize,
    lookup: usize,
    effect: usize,
}

impl DatabaseWork {
    fn snapshot(&self) -> WorkSnapshot {
        WorkSnapshot {
            admission: self.admission.load(Ordering::Relaxed),
            lookup: self.lookup.load(Ordering::Relaxed),
            effect: self.effect.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug)]
struct AdminAuthority(Arc<DatabaseWork>);

impl DatabaseAdminAuthority for AdminAuthority {
    fn authorize(&self, actor: &PrincipalIdentity, _: DatabaseAdminAction<'_>) -> Result<()> {
        self.0.admission.fetch_add(1, Ordering::Relaxed);
        if !matches!(actor, PrincipalIdentity::Local { realm, subject, .. } if realm.as_str() == "cell" && subject == OWNER) {
            return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
                "Database administration is unavailable to this account"));
        }
        Ok(())
    }
}

struct AdministeredDatabase {
    present: bool,
    work: Arc<DatabaseWork>,
}

#[async_trait::async_trait]
impl DatabaseLifecycle for AdministeredDatabase {
    fn realm(&self) -> Result<CellName> { CellName::try_from("cell".to_owned()) }

    async fn database_status(&self, database: rtdb_cell_registers::records::Db, _: &PrincipalIdentity) -> Result<proto::DatabaseStatus> {
        self.work.lookup.fetch_add(1, Ordering::Relaxed);
        Ok(proto::DatabaseStatus { terminal: None, database_id: database.0.as_bytes().to_vec(), state: proto::database_status::State::Serving as i32, head_version: Some(1) })
    }

    async fn create_database(&self, request: proto::CreateDatabaseRequest, _: &PrincipalIdentity) -> Result<proto::NamedDatabase> {
        self.work.lookup.fetch_add(1, Ordering::Relaxed);
        self.work.effect.fetch_add(1, Ordering::Relaxed);
        Ok(proto::NamedDatabase { name: request.name, ..Default::default() })
    }

    async fn delete_name(&self, database: Db) -> Result<DatabaseName> {
        DatabaseName::parse(if database.0.as_bytes() == &[1; 16] { TENANT } else { MAIN })
    }

    async fn delete_database(&self, database: Db, _: DatabaseName, _: u64, actor: &PrincipalIdentity) -> Result<proto::ErasureProof> {
        assert!(matches!(actor, PrincipalIdentity::Local { realm, subject, .. } if realm.as_str() == "cell" && subject == OWNER));
        self.work.lookup.fetch_add(1, Ordering::Relaxed);
        if !self.present {
            return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::Database).code(), "The database is absent"));
        }
        self.work.effect.fetch_add(1, Ordering::Relaxed);
        Ok(proto::ErasureProof { database_id: database.0.as_bytes().to_vec(), proof: vec![1] })
    }

    async fn fork_database(&self, _: DecodedDatabaseFork, _: &PrincipalIdentity) -> Result<proto::NamedDatabase> {
        self.answer(proto::NamedDatabase::default())
    }

    async fn restore_database(&self, _: DecodedDatabaseRestore, _: &PrincipalIdentity) -> Result<proto::RestoredDatabase> {
        self.answer(proto::RestoredDatabase::default())
    }

    async fn suspend_database(&self, _: DecodedDatabaseSuspend, _: &PrincipalIdentity) -> Result<proto::Suspension> {
        self.answer(proto::Suspension::default())
    }

    async fn resume_database(&self, _: DecodedResume, _: &PrincipalIdentity) -> Result<proto::ResumedDatabase> {
        self.answer(proto::ResumedDatabase::default())
    }
}

impl AdministeredDatabase {
    fn answer<T>(&self, done: T) -> Result<T> {
        self.work.lookup.fetch_add(1, Ordering::Relaxed);
        if !self.present {
            return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::Database).code(), "The database is absent"));
        }
        self.work.effect.fetch_add(1, Ordering::Relaxed);
        Ok(done)
    }
}

#[tokio::test]
async fn denied_admin_requests_observe_the_same_reply_and_work_with_a_private_database() {
    async fn observe(present: bool) -> (Refusal, Refusal, Refusal, WorkSnapshot) {
        let work = Arc::new(DatabaseWork::default());
        let routes = AdminRoutes {
            retention: None,
            lifecycle: Some(Arc::new(AdministeredDatabase { present, work: Arc::clone(&work) })),
            authority: Some(Arc::new(AdminAuthority(Arc::clone(&work)))),
        };
        let AuthConfig::UserList { users, mut grants, rules } = auth_config() else { unreachable!() };
        grants.get_mut(OWNER).unwrap().insert(TENANT.into(), PolicyGrant::rights(RightSet::only(Right::Erase)));
        let running = Running::start_with_grpc(None, Default::default(), Default::default(), Grpc {
            auth: Some(AuthConfig::UserList { users, grants, rules }), admin: Some(routes), ..Default::default()
        }, &[]).await;
        let channel = running.server.channel().await;
        let mut client = AdminClient::new(channel);
        let create = proto::CreateDatabaseRequest { name: TENANT.into(), statement: vec![0x5a; 32], ..Default::default() };
        let delete = proto::DeleteDatabaseRequest { database_id: vec![1; 16], expected_version: Some(1) };
        let denied_create = client.create_database(authenticated(READER, create)).await.unwrap_err();
        let denied_delete = client.delete_database(authenticated(READER, delete.clone())).await.unwrap_err();
        let write_only = proto::DeleteDatabaseRequest { database_id: vec![2; 16], expected_version: Some(1) };
        let missing_erase = client.delete_database(authenticated(OWNER, write_only)).await.unwrap_err();
        assert_eq!(denied_create.code(), tonic::Code::PermissionDenied);
        assert_eq!(denied_delete.code(), tonic::Code::PermissionDenied);
        assert_eq!(missing_erase.code(), tonic::Code::PermissionDenied);
        let denied = work.snapshot();
        assert_eq!(denied, WorkSnapshot { admission: 3, lookup: 0, effect: 0 });
        let suspend = proto::SuspendDatabaseRequest {
            writer_epoch: None,
            retry_key: vec![7; 16], database_id: vec![3; 16],
        };
        let denied_suspend = client.suspend_database(authenticated(READER, suspend)).await.unwrap_err();
        assert_eq!(denied_suspend.code(), tonic::Code::PermissionDenied);
        let denied = work.snapshot();
        assert_eq!(denied, WorkSnapshot { admission: 4, lookup: 0, effect: 0 });

        let owner = client.delete_database(authenticated(OWNER, delete)).await;
        if present {
            assert_eq!(owner.unwrap().into_inner().proof, [1]);
        } else {
            assert_eq!(owner.unwrap_err().code(), tonic::Code::NotFound);
        }
        assert_eq!(work.snapshot(), WorkSnapshot { admission: 5, lookup: 1, effect: usize::from(present) });
        running.stop().await;
        (denied_create.into(), denied_delete.into(), missing_erase.into(), denied)
    }

    assert_eq!(observe(false).await, observe(true).await);
}
