#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]
#![forbid(unsafe_code)]

//! Compiled protobuf wire messages for every RTDB protocol (`rtdb.error.v1`, `rtdb.session.v1`,
//! `rtdb.gateway.v1`, `rtdb.operator.v1`, `rtdb.v1`, `rtdb.admin.v1`, `rtdb.peer.v1` and `rtdb.history` birth)
//! and the single canonical `rtdb.error.v1.Error` <-> `Anomaly` codec.

/// The schema of every message here except `rtdb.history`, for the check of a message's bytes before Prost drops a field ([`fields`]).
pub const DESCRIPTOR: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/core-descriptor.bin"));

include!(concat!(env!("OUT_DIR"), "/message-sizes.rs"));

pub mod analytical;
pub mod basis;
pub mod error {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.error.v1.rs"));
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod admission_rule;

pub mod session {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.session.v1.rs"));
    }
}

pub mod gateway {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.gateway.v1.rs"));
    }
}

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.v1.rs"));

    impl From<rtdb_storage_encoding::coord::Cut> for Basis {
        fn from(cut: rtdb_storage_encoding::coord::Cut) -> Self {
            Self { value: cut.to_bytes().to_vec() }
        }
    }
}

pub mod idle_owner {
    pub const SERVICE: &str = "rtdb.peer.v1.PeerPort";
    pub const IDLE_OWNER_TIME_PATH: &str = "/rtdb.peer.v1.PeerPort/Mark";
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.peer.v1.rs"));
    }
}

#[cfg(feature = "operator")]
pub mod operator {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.operator.v1.rs"));
    }
}

#[cfg(feature = "operator-grpc")]
pub mod operator_client;
#[cfg(feature = "operator-grpc")]
pub mod reply;
#[cfg(feature = "operator-grpc")]
pub use operator_client::{operator_paths, region_admin_paths};
#[cfg(feature = "operator-grpc")]
pub type OperatorClient<T> = operator_client::OperatorClient<T, reply::WireFields>;
#[cfg(feature = "operator-grpc")]
pub type RegionAdminClient<T> = operator_client::RegionAdminClient<T, reply::WireFields>;

pub mod admin {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.admin.v1.rs"));
    }
}

pub mod error_codec;
pub mod fields;
pub mod limits;
pub mod requirement;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod fields_rule;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod pool_rule;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod told;

#[cfg(feature = "grpc")]
pub mod grpc;
mod plain;
pub mod status;

#[cfg(feature = "grpc")]
pub mod whole_stream;
pub mod pool_relay;

/// gRPC paths of `rtdb.v1.Rtdb`.
pub mod rtdb_paths {
    pub const SERVICE: &str = "rtdb.v1.Rtdb";
    pub const QUERY: &str = crate::requirement::QUERY_PATH;
    pub const TX_STATUS: &str = "/rtdb.v1.Rtdb/TxStatus";
    pub const TRANSACT: &str = "/rtdb.v1.Rtdb/Transact";
    pub const CHANGES: &str = "/rtdb.v1.Rtdb/Changes";
    pub const CAPABILITIES: &str = "/rtdb.v1.Rtdb/Capabilities";
}


/// Directory calls on the authenticated ingress connection.
pub mod peer_paths {
    pub const SERVICE: &str = crate::idle_owner::SERVICE;
    pub const DIRECTORY: [&str; 6] = [FEED_POSITION, POOL_WATCH, ROUTE, ROUTE_CHANGES, ROUTE_SNAPSHOT, POOL_ENVELOPE];
    pub const FEED_POSITION: &str = "/rtdb.peer.v1.PeerPort/FeedPosition";
    pub const POOL_WATCH: &str = "/rtdb.peer.v1.PeerPort/PoolWatch";
    pub const ROUTE: &str = "/rtdb.peer.v1.PeerPort/Route";
    pub const ROUTE_CHANGES: &str = "/rtdb.peer.v1.PeerPort/RouteChanges";
    pub const ROUTE_SNAPSHOT: &str = "/rtdb.peer.v1.PeerPort/RouteSnapshot";
    pub const POOL_ENVELOPE: &str = "/rtdb.peer.v1.PeerPort/PoolEnvelope";
}
