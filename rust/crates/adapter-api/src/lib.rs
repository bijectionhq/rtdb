#![forbid(unsafe_code)]

//! Wire messages and passive Flight framing codec for `rtdb.data.v1` and `rtdb.cell.v1`.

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

pub mod codec;

pub use codec::{
    FrameError, Row, Rows, Verb, check_schema, decode_control, decode_frame, encode_frame,
    encode_request_frames, schema_frame,
};
