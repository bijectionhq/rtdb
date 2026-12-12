//! The request-level route on the cell ingress HTTP/2 endpoint.

use prost::Message;
use rtdb_value::names::PoolName;
use tonic::{Request, Status, metadata::{MetadataMap, MetadataValue}};

use crate::gateway::v1::PoolTarget;

pub const POOL_TARGET_HEADER: &str = "x-rtdb-pool-target-bin";
pub const OWNER_RELAY_FEATURE: &str = "changes.owner-relay";
pub const FAMILY_RELAY_FEATURE: &str = "typed.family-member-relay";
pub const FAMILY_RELAY_CAPABILITIES_PATH: &str = "/rtdb.data.v1.Data/FamilyRelayCapabilities";
pub const FAMILY_SCAN_PATH: &str = "/rtdb.data.v1.Data/FamilyScan";

/// Selects the pool for this RPC on a shared ingress channel.
pub fn target<T>(request: &mut Request<T>, pool: &PoolName) {
    set_target(request, pool, None);
}

/// Routes an owner-scoped Changes or SealedChanges RPC through its certificate-authorized home.
pub fn target_owner_feed<T>(request: &mut Request<T>, owner: &PoolName, home: &PoolName) {
    set_target(request, owner, Some(home));
}

/// Routes a family member page or point probe through the client's authorized root pool.
pub fn target_family_member<T>(request: &mut Request<T>, member_pool: &PoolName, root_pool: &PoolName) {
    set_target(request, member_pool, Some(root_pool));
}

fn set_target<T>(request: &mut Request<T>, pool: &PoolName, authorized_pool: Option<&PoolName>) {
    let target = PoolTarget {
        pool: pool.as_str().to_owned(),
        authorized_pool: authorized_pool.map(|pool| pool.as_str().to_owned()),
    };
    request.metadata_mut().insert_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(&target.encode_to_vec()));
}

#[derive(Debug, Eq, PartialEq)]
pub struct PoolRoute {
    pub pool: PoolName,
    pub authorized_pool: Option<PoolName>,
}

/// The feed RPC paths that can address a different pool through a certified home pool.
pub fn owner_feed_path(path: &str) -> bool {
    matches!(path, "/rtdb.data.v1.Data/Changes" | "/rtdb.data.v1.Data/SealedChanges")
}

/// The finite set of RPCs with target-side cross-pool admission.
pub fn authorized_pool_feature(path: &str) -> Option<&'static str> {
    if owner_feed_path(path) {
        return Some(OWNER_RELAY_FEATURE);
    }
    match path {
        FAMILY_RELAY_CAPABILITIES_PATH
        | "/rtdb.data.v1.Data/FamilyMemberPage" | "/rtdb.data.v1.Data/DescendantBindingProbe" => Some(FAMILY_RELAY_FEATURE),
        _ => None,
    }
}

/// Decodes and consumes the sole request selector before any pool is contacted.
pub fn take_target(metadata: &mut MetadataMap) -> Result<PoolRoute, Status> {
    let values = metadata.get_all_bin(POOL_TARGET_HEADER);
    let mut values = values.iter();
    let value = values.next().ok_or_else(|| Status::invalid_argument("The request must name one target pool"))?;
    if values.next().is_some() {
        return Err(Status::invalid_argument("The request repeats its target pool"));
    }
    let bytes = value.to_bytes().map_err(|_| Status::invalid_argument("Invalid target pool metadata"))?;
    let target = PoolTarget::decode(bytes).map_err(|_| Status::invalid_argument("Invalid target pool message"))?;
    let pool = PoolName::try_from(target.pool).map_err(super::anomaly)?;
    let authorized_pool = target.authorized_pool.map(PoolName::try_from).transpose().map_err(super::anomaly)?;
    metadata.remove_bin(POOL_TARGET_HEADER);
    Ok(PoolRoute { pool, authorized_pool })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_target_metadata_requires_one_valid_pool_and_is_consumed() {
        let pool = PoolName::try_from("orders".to_owned()).unwrap();
        let mut request = Request::new(());
        assert_eq!(take_target(request.metadata_mut()).unwrap_err().code(), tonic::Code::InvalidArgument);
        target(&mut request, &pool);
        assert_eq!(take_target(request.metadata_mut()).unwrap(), PoolRoute { pool: pool.clone(), authorized_pool: None });
        assert!(request.metadata().get_bin(POOL_TARGET_HEADER).is_none());

        target(&mut request, &pool);
        let duplicate = request.metadata().get_bin(POOL_TARGET_HEADER).unwrap().clone();
        request.metadata_mut().append_bin(POOL_TARGET_HEADER, duplicate);
        assert_eq!(take_target(request.metadata_mut()).unwrap_err().code(), tonic::Code::InvalidArgument);
        request.metadata_mut().insert_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(b"not protobuf"));
        assert_eq!(take_target(request.metadata_mut()).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn pool_target_metadata_carries_a_valid_owner_and_home_in_one_selector() {
        let owner = PoolName::try_from("owner".to_owned()).unwrap();
        let home = PoolName::try_from("home".to_owned()).unwrap();
        let mut request = Request::new(());
        target_owner_feed(&mut request, &owner, &home);
        assert_eq!(
            take_target(request.metadata_mut()).unwrap(),
            PoolRoute { pool: owner.clone(), authorized_pool: Some(home) },
        );
        assert!(request.metadata().get_bin(POOL_TARGET_HEADER).is_none());
        for invalid in ["", "OTHER", "ingress"] {
            let target = PoolTarget { pool: owner.as_str().to_owned(), authorized_pool: Some(invalid.to_owned()) };
            request.metadata_mut().insert_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(&target.encode_to_vec()));
            assert_eq!(take_target(request.metadata_mut()).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }
}
