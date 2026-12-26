//! The request-level route on the cell ingress HTTP/2 endpoint.

use prost::Message;
use rtdb_domain::names::PoolName;
use tonic::{Request, Status, metadata::{MetadataMap, MetadataValue}};

use crate::{gateway::v1::PoolTarget, pool_rule::{self, Selector, SoleHeaderFault}};

pub const POOL_TARGET_HEADER: &str = "x-rtdb-pool-target-bin";

/// Selects the pool for this RPC on a shared ingress channel.
pub fn target<T>(request: &mut Request<T>, pool: &PoolName) {
    set_target(request, Selector::Direct(pool));
}

/// Routes an owner-scoped Changes or SealedChanges RPC through its certificate-authorized home.
pub fn target_owner_feed<T>(request: &mut Request<T>, owner: &PoolName, home: &PoolName) {
    set_target(request, Selector::Through { destination: owner, home });
}

/// Routes a family member page or point probe through the client's authorized root pool.
pub fn target_family_member<T>(request: &mut Request<T>, member_pool: &PoolName, root_pool: &PoolName) {
    set_target(request, Selector::Through { destination: member_pool, home: root_pool });
}

fn set_target<T>(request: &mut Request<T>, selector: Selector<&PoolName>) {
    let (pool, authorized_pool) = pool_rule::selector_fields(selector);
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

/// Decodes and consumes the sole request selector before any pool is contacted.
pub fn take_target(metadata: &mut MetadataMap) -> Result<PoolRoute, Status> {
    let values = metadata.get_all_bin(POOL_TARGET_HEADER);
    let mut values = values.iter();
    let value = pool_rule::check_sole_header(values.next(), values.next()).map_err(|fault| match fault {
        SoleHeaderFault::Missing => Status::invalid_argument("The request must name one target pool"),
        SoleHeaderFault::Duplicate => Status::invalid_argument("The request repeats its target pool"),
    })?;
    let bytes = value.to_bytes().map_err(|_| Status::invalid_argument("Invalid target pool metadata"))?;
    let target = if rtdb_effects::buggify!("wire::fragment_pool_target") {
        let (first, rest) = bytes.split_at(bytes.len() / 2);
        PoolTarget::decode(bytes::Buf::chain(first, rest))
    } else {
        PoolTarget::decode(bytes)
    }.map_err(|_| Status::invalid_argument("Invalid target pool message"))?;
    let pool = PoolName::try_from(target.pool).map_err(super::anomaly)?;
    let authorized = target.authorized_pool.map(PoolName::try_from);
    let selector = pool_rule::read_selector(pool, authorized).map_err(super::anomaly)?;
    let (pool, authorized_pool) = pool_rule::selector_fields(selector);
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
        assert_eq!(request.metadata().get_all_bin(POOL_TARGET_HEADER).iter().count(), 2);
        request.metadata_mut().insert_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(b"not protobuf"));
        assert_eq!(take_target(request.metadata_mut()).unwrap_err().code(), tonic::Code::InvalidArgument);
        assert!(request.metadata().get_bin(POOL_TARGET_HEADER).is_some());
    }

    #[test]
    fn pool_target_metadata_carries_a_valid_owner_and_home_in_one_selector() {
        let owner = PoolName::try_from("owner".to_owned()).unwrap();
        let home = PoolName::try_from("home".to_owned()).unwrap();
        let mut request = Request::new(());
        target_owner_feed(&mut request, &owner, &home);
        assert_eq!(
            take_target(request.metadata_mut()).unwrap(),
            PoolRoute { pool: owner.clone(), authorized_pool: Some(home.clone()) },
        );
        assert!(request.metadata().get_bin(POOL_TARGET_HEADER).is_none());
        target_family_member(&mut request, &home, &owner);
        assert_eq!(
            take_target(request.metadata_mut()).unwrap(),
            PoolRoute { pool: home.clone(), authorized_pool: Some(owner.clone()) },
        );
        target_family_member(&mut request, &home, &home);
        assert_eq!(
            take_target(request.metadata_mut()).unwrap(),
            PoolRoute { pool: home.clone(), authorized_pool: Some(home) },
        );
        for invalid in ["", "OTHER", "ingress"] {
            let target = PoolTarget { pool: owner.as_str().to_owned(), authorized_pool: Some(invalid.to_owned()) };
            request.metadata_mut().insert_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(&target.encode_to_vec()));
            assert_eq!(take_target(request.metadata_mut()).unwrap_err().code(), tonic::Code::InvalidArgument);
            assert!(request.metadata().get_bin(POOL_TARGET_HEADER).is_some());
        }
        let invalid = PoolTarget { pool: String::new(), authorized_pool: Some(owner.as_str().to_owned()) };
        request.metadata_mut().insert_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(&invalid.encode_to_vec()));
        assert_eq!(take_target(request.metadata_mut()).unwrap_err().code(), tonic::Code::InvalidArgument);
        assert!(request.metadata().get_bin(POOL_TARGET_HEADER).is_some());

        target_owner_feed(&mut request, &owner, &owner);
        target(&mut request, &owner);
        assert_eq!(take_target(request.metadata_mut()).unwrap(), PoolRoute { pool: owner, authorized_pool: None });
        assert!(request.metadata().get_bin(POOL_TARGET_HEADER).is_none());
    }
}
