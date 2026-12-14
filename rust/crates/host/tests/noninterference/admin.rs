use std::sync::atomic::{AtomicUsize, Ordering};

use rtdb_adapter_api::AdminClient;
use rtdb_adapter_server::admin::{
    AdminRoutes,
    installation::{InstallationAdminAction, InstallationAdminAuthority},
};
use rtdb_adapter_server::cell::lifecycle::InstallationLifecycle;
use rtdb_auth::Principal;
use rtdb_value::{error::{Anomaly, ForbiddenKind, Kind, NotFoundKind, Result}, tenant::TenantMember};
use rtdb_wire::admin::v1 as proto;

use super::*;

#[derive(Debug, Default)]
struct InstallationWork {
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

impl InstallationWork {
    fn snapshot(&self) -> WorkSnapshot {
        WorkSnapshot {
            admission: self.admission.load(Ordering::Relaxed),
            lookup: self.lookup.load(Ordering::Relaxed),
            effect: self.effect.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug)]
struct InstallationGrant(Arc<InstallationWork>);

impl InstallationAdminAuthority<Principal> for InstallationGrant {
    fn authorize(&self, principal: &Principal, _: InstallationAdminAction<'_>) -> Result<()> {
        self.0.admission.fetch_add(1, Ordering::Relaxed);
        if principal.user_id() != Some(OWNER) {
            return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
                "Installation administration is unavailable to this account"));
        }
        Ok(())
    }
}

struct Installation {
    present: bool,
    work: Arc<InstallationWork>,
}

#[async_trait::async_trait]
impl InstallationLifecycle for Installation {
    async fn create_installation(&self, request: proto::CreateInstallationRequest, _: &str, _: TenantMember<'_>) -> Result<proto::Installation> {
        self.work.lookup.fetch_add(1, Ordering::Relaxed);
        self.work.effect.fetch_add(1, Ordering::Relaxed);
        Ok(proto::Installation { installation: request.installation, ..Default::default() })
    }

    async fn delete_installation(&self, request: proto::DeleteInstallationRequest) -> Result<proto::ErasureProof> {
        self.work.lookup.fetch_add(1, Ordering::Relaxed);
        if !self.present {
            return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::Database).code(), "The installation is absent"));
        }
        self.work.effect.fetch_add(1, Ordering::Relaxed);
        Ok(proto::ErasureProof { installation: request.installation, ..Default::default() })
    }
}

#[tokio::test]
async fn denied_admin_requests_observe_the_same_reply_and_work_with_a_private_installation() {
    async fn observe(present: bool) -> (Refusal, Refusal, WorkSnapshot) {
        let work = Arc::new(InstallationWork::default());
        let routes = AdminRoutes {
            lifecycle: Some(Arc::new(Installation { present, work: Arc::clone(&work) })),
            authority: Some(Arc::new(InstallationGrant(Arc::clone(&work)))),
        };
        let running = Running::start_with_grpc(None, Default::default(), Default::default(), Grpc {
            auth: Some(auth_config()), admin: Some(routes), ..Default::default()
        }, &[]).await;
        let channel = Channel::from_shared(format!("http://{}", running.server.address())).unwrap().connect().await.unwrap();
        let mut client = AdminClient::new(channel);
        let create = proto::CreateInstallationRequest { installation: TENANT.into(), ..Default::default() };
        let delete = proto::DeleteInstallationRequest { installation: TENANT.into() };
        let denied_create = client.create_installation(authenticated(READER, create)).await.unwrap_err();
        let denied_delete = client.delete_installation(authenticated(READER, delete.clone())).await.unwrap_err();
        assert_eq!(denied_create.code(), tonic::Code::PermissionDenied);
        assert_eq!(denied_delete.code(), tonic::Code::PermissionDenied);
        let denied = work.snapshot();
        assert_eq!(denied, WorkSnapshot { admission: 2, lookup: 0, effect: 0 });

        let owner = client.delete_installation(authenticated(OWNER, delete)).await;
        if present {
            assert_eq!(owner.unwrap().into_inner().installation, TENANT);
        } else {
            assert_eq!(owner.unwrap_err().code(), tonic::Code::NotFound);
        }
        assert_eq!(work.snapshot(), WorkSnapshot { admission: 3, lookup: 1, effect: usize::from(present) });
        running.stop().await;
        (denied_create.into(), denied_delete.into(), denied)
    }

    assert_eq!(observe(false).await, observe(true).await);
}
