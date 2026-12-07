#![forbid(unsafe_code)]

//! Compiled protobuf wire messages for every RTDB protocol (`rtdb.error.v1`, `rtdb.session.v1`,
//! `rtdb.gateway.v1`, `rtdb.v1`, `rtdb.admin.v1`, `rtdb.data.v1`, `rtdb.cell.v1`) and the
//! single canonical `rtdb.error.v1.Error` <-> `Anomaly` codec.

pub mod error {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.error.v1.rs"));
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
}

pub mod admin {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.admin.v1.rs"));
    }
}

pub mod data {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.data.v1.rs"));

        impl ServingScope {
            pub fn placed(scope: ScopeRef, pool: impl Into<String>, cell: impl Into<String>) -> Self {
                Self {
                    r#ref: Some(scope),
                    pool: pool.into(),
                    cell: cell.into(),
                }
            }
        }
    }
}

pub mod cell {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.cell.v1.rs"));

        impl From<&seal_terminal_request::Cause> for terminal_sealed::Cause {
            fn from(cause: &seal_terminal_request::Cause) -> Self {
                match cause {
                    seal_terminal_request::Cause::SuccessorDatabaseId(id) => {
                        Self::SuccessorDatabaseId(id.clone())
                    }
                    seal_terminal_request::Cause::Split(split) => Self::Split(split.clone()),
                }
            }
        }
    }
}

pub mod error_codec;
