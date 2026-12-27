#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]
#![forbid(unsafe_code)]

//! Compiled protobuf wire messages for every RTDB protocol (`rtdb.error.v1`, `rtdb.session.v1`,
//! `rtdb.gateway.v1`, `rtdb.v1`, `rtdb.admin.v1`, `rtdb.disposal.v1`, `rtdb.peer.v1` and `rtdb.history` birth)
//! and the single canonical `rtdb.error.v1.Error` <-> `Anomaly` codec.

/// The schema of every message here except `rtdb.history`, for the check of a message's bytes before Prost drops a field ([`fields`]).
pub const DESCRIPTOR: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/core-descriptor.bin"));

include!(concat!(env!("OUT_DIR"), "/message-sizes.rs"));

pub mod basis;
pub mod error {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.error.v1.rs"));
    }
}

pub mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod admission_rule;

pub mod disposal {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.disposal.v1.rs"));
    }
}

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

    impl From<rtdb_value::coord::Cut> for Basis {
        fn from(cut: rtdb_value::coord::Cut) -> Self {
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
pub mod status;

#[cfg(feature = "grpc")]
pub mod whole_stream;
pub mod pool_relay;

/// gRPC paths of `rtdb.data.v1.Data`.
pub mod data_paths {
    pub const SERVICE: &str = "rtdb.data.v1.Data";
    pub const READ: &str = crate::requirement::DATA_READ_PATH;
    pub const READ_INDEX: &str = "/rtdb.data.v1.Data/ReadIndex";
    pub const PLACE: &str = "/rtdb.data.v1.Data/Place";
    pub const SUBMIT: &str = "/rtdb.data.v1.Data/Submit";
    pub const CHANGES: &str = "/rtdb.data.v1.Data/Changes";
    pub const PENDING_ROW_DUES: &str = "/rtdb.data.v1.Data/PendingRowDues";
    pub const PIN_FEED: &str = "/rtdb.data.v1.Data/PinFeed";
    pub const RELEASE_FEED_PIN: &str = "/rtdb.data.v1.Data/ReleaseFeedPin";
    pub const READ_PIN_REGISTER: &str = "/rtdb.data.v1.Data/ReadPinRegister";
    pub const ERASE_STATUS: &str = "/rtdb.data.v1.Data/EraseStatus";
    pub const READ_RECOVERY_CERTIFICATE: &str = "/rtdb.data.v1.Data/ReadRecoveryCertificate";
    pub const RETAINED_FOOTPRINT: &str = "/rtdb.data.v1.Data/RetainedFootprint";
    pub const RETAINED_FLOOR: &str = "/rtdb.data.v1.Data/RetainedFloor";
    pub const RESTORABLE_FLOORS: &str = "/rtdb.data.v1.Data/RestorableFloors";
    pub const RAISE_FLOOR: &str = "/rtdb.data.v1.Data/RaiseFloor";
    pub const TABLE_STORAGE_TOTALS: &str = "/rtdb.data.v1.Data/TableStorageTotals";
    pub const PLACE_CENSUS: &str = "/rtdb.data.v1.Data/PlaceCensus";
    pub const CAPABILITIES: &str = "/rtdb.data.v1.Data/Capabilities";
}

/// gRPC paths of `rtdb.peer.family.v1.Family`, which only the nodes of one pool call.
pub mod family_paths {
    pub const SERVICE: &str = "rtdb.peer.family.v1.Family";
    pub const DESCENDANT_BINDING_PROBE: &str = "/rtdb.peer.family.v1.Family/DescendantBindingProbe";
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
