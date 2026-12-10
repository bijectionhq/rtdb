#![forbid(unsafe_code)]

//! Compiled protobuf wire messages for every RTDB protocol (`rtdb.error.v1`, `rtdb.session.v1`,
//! `rtdb.gateway.v1`, `rtdb.v1`, `rtdb.admin.v1`, `rtdb.shard.v1`, `rtdb.data.v1`, `rtdb.cell.v1`, `rtdb.history` birth)
//! and the single canonical `rtdb.error.v1.Error` <-> `Anomaly` codec.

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

    impl From<rtdb_value::coord::Cut> for Basis {
        fn from(cut: rtdb_value::coord::Cut) -> Self {
            Self { value: cut.to_bytes().to_vec() }
        }
    }
}

pub mod shard {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.shard.v1.rs"));
    }
}

pub mod admin {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.admin.v1.rs"));
    }
}

pub mod data {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.data.v1.rs"));

        /// Whether a refused adapter operation may have mutated durable state.
        ///
        /// Cannot represent `EFFECT_UNSPECIFIED`, making unspecified wire refusals unconstructible.
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum RefusalEffect {
            NotApplied,
            MayHaveApplied,
        }

        impl From<RefusalEffect> for refusal::Effect {
            fn from(effect: RefusalEffect) -> Self {
                match effect {
                    RefusalEffect::NotApplied => Self::NotApplied,
                    RefusalEffect::MayHaveApplied => Self::MayHaveApplied,
                }
            }
        }

        impl Refusal {
            /// Construct a wire refusal with an explicit non-unspecified effect.
            pub fn new(reason: refusal::Reason, effect: RefusalEffect) -> Self {
                Self {
                    reason: Some(reason),
                    recorded_cut: None,
                    effect: refusal::Effect::from(effect).into(),
                }
            }

            /// Construct a durably recorded Submit refusal (DEFINITE: no mutation applied).
            pub fn recorded(cut: Cut, reason: refusal::Reason) -> Self {
                Self {
                    reason: Some(reason),
                    recorded_cut: Some(cut),
                    effect: refusal::Effect::NotApplied.into(),
                }
            }
        }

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

pub mod birth {
    include!(concat!(env!("OUT_DIR"), "/rtdb.history.rs"));
}

pub mod error_codec;

#[cfg(feature = "grpc")]
pub mod grpc;
