//! The request-level route on the cell ingress HTTP/2 endpoint.

use prost::Message;
use rtdb_value::names::PoolName;
use tonic::{Request, Status, metadata::{MetadataMap, MetadataValue}};

use crate::gateway::v1::PoolTarget;

pub const POOL_TARGET_HEADER: &str = "x-rtdb-pool-target-bin";

/// Selects the pool for this RPC on a shared ingress channel.
pub fn target<T>(request: &mut Request<T>, pool: &PoolName) {
    let target = PoolTarget { pool: pool.as_str().to_owned(), authorized_pool: None };
    request.metadata_mut().insert_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(&target.encode_to_vec()));
}

/// The feed RPC paths that can address a different pool through a certified home pool.
pub fn owner_feed_path(path: &str) -> bool {
    matches!(path, "/rtdb.data.v1.Data/Changes" | "/rtdb.data.v1.Data/SealedChanges")
}

/// Decodes and consumes the sole request selector before any pool is contacted.
pub fn take_target(metadata: &mut MetadataMap) -> Result<PoolName, Status> {
    let values = metadata.get_all_bin(POOL_TARGET_HEADER);
    let mut values = values.iter();
    let value = values.next().ok_or_else(|| Status::invalid_argument("The request must name one target pool"))?;
    if values.next().is_some() {
        return Err(Status::invalid_argument("The request repeats its target pool"));
    }
    let bytes = value.to_bytes().map_err(|_| Status::invalid_argument("Invalid target pool metadata"))?;
    let target = PoolTarget::decode(bytes).map_err(|_| Status::invalid_argument("Invalid target pool message"))?;
    let pool = PoolName::try_from(target.pool).map_err(super::anomaly)?;
    metadata.remove_bin(POOL_TARGET_HEADER);
    Ok(pool)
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
        assert_eq!(take_target(request.metadata_mut()).unwrap(), pool);
        assert!(request.metadata().get_bin(POOL_TARGET_HEADER).is_none());

        target(&mut request, &pool);
        let duplicate = request.metadata().get_bin(POOL_TARGET_HEADER).unwrap().clone();
        request.metadata_mut().append_bin(POOL_TARGET_HEADER, duplicate);
        assert_eq!(take_target(request.metadata_mut()).unwrap_err().code(), tonic::Code::InvalidArgument);
        request.metadata_mut().insert_bin(POOL_TARGET_HEADER, MetadataValue::from_bytes(b"not protobuf"));
        assert_eq!(take_target(request.metadata_mut()).unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}
