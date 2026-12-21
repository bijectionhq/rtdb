#![forbid(unsafe_code)]

//! Compiled protobuf wire messages for every RTDB protocol (`rtdb.error.v1`, `rtdb.session.v1`,
//! `rtdb.gateway.v1`, `rtdb.v1`, `rtdb.admin.v1`, `rtdb.peer.v1` and `rtdb.history` birth)
//! and the single canonical `rtdb.error.v1.Error` <-> `Anomaly` codec.

/// Borrow an internal co-located reply directly from its transport lease.
pub fn aligned_reply(bytes: &[u8]) -> Result<rtdb_value::aligned::AlignedFrameRef<'_>, rtdb_value::aligned::FrameError> {
    rtdb_value::aligned::AlignedFrameRef::parse(bytes)
}

pub mod error {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.error.v1.rs"));
    }
}

pub mod admission;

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

pub mod birth {
    include!(concat!(env!("OUT_DIR"), "/rtdb.history.rs"));
}

pub mod error_codec;

#[cfg(feature = "grpc")]
pub mod grpc;
