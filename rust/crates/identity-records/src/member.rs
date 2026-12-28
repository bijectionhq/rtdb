use rtdb_crypto::KeyDigest;
use rtdb_domain::names::NodeId;

use crate::PoolAddress;

/// Where a member of the caller's own pool serves, as the pool's membership states it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemberAddress {
    pub node: NodeId,
    pub address: String,
    pub key: Option<KeyDigest>,
}

/// Evidence selected by the pool's membership owner for this dial.
pub struct NamedMember<'a> {
    pub scope: &'a PoolAddress,
    pub node: NodeId,
    pub address: &'a str,
    pub key: Option<KeyDigest>,
}
