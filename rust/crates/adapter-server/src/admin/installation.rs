use rtdb_grpc::status;

use bytes::Bytes;
use prost::Message;
use rtdb_domain::tenant::TenantSelector;
use tonic::Status;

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
pub trait InstallationAdminAuthority: std::fmt::Debug + Send + Sync {
    fn authorize(
        &self,
        actor: &TenantSelector,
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
