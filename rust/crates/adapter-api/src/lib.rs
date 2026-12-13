#![forbid(unsafe_code)]

//! The RTDB adapter's `rtdb.data.v1` and `rtdb.cell.v1` wire messages with gRPC clients and receipt evidence.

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
                    work: Vec::new(),
                    edep_evidence: None,
                    registry_owners: Vec::new(),
                }
            }

            /// Construct a durably recorded Submit refusal (DEFINITE: no mutation applied).
            pub fn recorded(cut: Cut, reason: refusal::Reason) -> Self {
                Self {
                    reason: Some(reason),
                    recorded_cut: Some(cut),
                    effect: refusal::Effect::NotApplied.into(),
                    work: Vec::new(),
                    edep_evidence: None,
                    registry_owners: Vec::new(),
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

    #[cfg(test)]
    #[test]
    fn replay_exposes_no_separate_continuation_message() {
        let schema = include_str!("../../../proto/rtdb.cell.v1.proto");
        let tokens: Vec<_> = schema.split_whitespace().collect();
        assert!(tokens.windows(2).any(|declaration| declaration == ["message", "PoolHeadReplayPage"]));
        assert!(!tokens.windows(2).any(|declaration| declaration == ["message", "PoolHeadReplayContinuation"]));
    }
}

pub mod changes;
pub mod client;
pub mod evidence;
pub mod status;
pub mod typed;

pub use client::{AdminClient, CellClient, DataClient, RootAdminClient, admin_paths, cell_paths, data_paths};
