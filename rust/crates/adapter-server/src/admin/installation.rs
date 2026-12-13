use rtdb_grpc::status;
use std::fmt;

use bytes::Bytes;
use prost::Message;
use tonic::Status;

use rtdb_wire::admin::v1 as proto;

/// CreateInstallation and DeleteInstallation once admitted: the cell's lifecycle create and drop, which the control plane
/// decides under retry keys derived from the request.
#[async_trait::async_trait]
pub trait InstallationLifecycle: Send + Sync {
    async fn create_installation(
        &self, request: proto::CreateInstallationRequest, creator: &str, member: rtdb_value::tenant::TenantMember<'_>,
    ) -> rtdb_value::error::Result<proto::Installation>;

    async fn delete_installation(&self, request: proto::DeleteInstallationRequest) -> rtdb_value::error::Result<proto::ErasureProof>;
}

impl fmt::Debug for dyn InstallationLifecycle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("InstallationLifecycle")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstallationAdminAction<'a> {
    Create {
        installation: &'a str,
    },
    Delete {
        installation: &'a str,
    },
}

/// Installation authorization supplied by the host that serves `rtdb.admin.v1.Admin`.
pub trait InstallationAdminAuthority<P: ?Sized>: std::fmt::Debug + Send + Sync {
    fn authorize(
        &self,
        principal: &P,
        action: InstallationAdminAction<'_>,
    ) -> rtdb_value::error::Result<()>;
}

pub fn decode_admin_body<M: Message + Default>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|_| status::incorrect("Invalid administration request"))
}

pub fn database_id(bytes: &[u8]) -> Result<[u8; 16], Status> {
    uuid::Uuid::from_slice(bytes)
        .ok()
        .filter(|database_id| !database_id.is_nil())
        .map(uuid::Uuid::into_bytes)
        .ok_or_else(|| status::incorrect("A nonzero database id UUID is required"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_database_id_is_a_non_nil_uuid() {
        assert_eq!(database_id(&[3; 16]).unwrap(), [3; 16]);
        assert!(database_id(&[0; 16]).is_err());
        assert!(database_id(&[3; 15]).is_err());
    }
}
