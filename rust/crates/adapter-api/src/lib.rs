#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

//! The RTDB adapter's `rtdb.data.v1` and `rtdb.cell.v1` wire messages with gRPC clients and receipt evidence.

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod message_step;

/// The count that these messages state of their lists, because an empty list there means less duty or more right.
macro_rules! listed {
    ($($message:ident { $($list:ident),* }, $field:literal;)*) => {$(
        impl $message {
            fn entries(&self) -> u64 { [$(self.$list.len()),*].into_iter().fold(0, crate::message_step::with_list) }

            /// The message with the count of its lists. Its sender calls this last.
            pub fn counted(mut self) -> Self {
                self.listed = Some(self.entries());
                self
            }

            /// Refuses a message that does not count its lists, and one that holds another number of entries than it counts.
            pub fn whole(&self) -> Result<(), rtdb_value::needed::Refused> {
                rtdb_value::needed::agrees($field, rtdb_value::needed::present($field, self.listed)?, self.entries())
            }
        }
    )*};
}

pub mod data {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.data.v1.rs"));

        use rtdb_wire::told::{field::Refused, reach::{Reach, limit_of, reach}};

        impl Cut {
            /// The cut that this message names, for every reader. A cut that lost its position names nothing.
            pub fn told(&self) -> Result<rtdb_wire::told::cut::Named, Refused> {
                rtdb_wire::told::cut::said(rtdb_wire::told::cut::NamedForm {
                    database: &self.database_id, position: self.position, time_micros: self.time_micros,
                })
            }
        }

        listed! {
            Hold { on, rows }, "hold.listed";
            EraseUnits { units, generation_units }, "erase.listed";
            EraseUnproven { missing, may_remain }, "unproven.listed";
            LineageStamp { sealed_ids }, "lineage_stamp.listed";
            SwapFenceLineageRequest { sealed_ids }, "swap_fence_lineage.listed";
            FencePage { confirmed, sealed, fences }, "fence_page.listed";
        }

        macro_rules! conditions_held {
            ($message:ident) => {
                impl $message {
                    /// The sender states this count after adding the last guard, fence claim or global expectation.
                    pub fn held_conditions(&self) -> u64 {
                        crate::message_step::conditions(self.guards.len(), self.fence_claims.len(), self.expect_global.len())
                    }
                }
            };
        }
        conditions_held!(SubmitRequest);
        conditions_held!(PublicationPart);

        impl HistoryWindow {
            /// The window from `not_before` on and until `before`. An end without a limit is said to have none.
            pub fn between(not_before: Option<i64>, before: Option<i64>) -> Self { crate::carried::window_message(not_before, before) }

            /// The window of a write that may land at any time.
            pub fn open() -> Self { Self::between(None, None) }

            /// The two limits of `window`. A window that was left out is refused, and so is one that leaves out an end.
            pub fn limits(window: Option<&Self>) -> Result<(Option<i64>, Option<i64>), Refused> {
                let window = rtdb_wire::told::field::present("within", window)?;
                let crate::carried::Ends { from, to } = crate::carried::window(window);
                Ok((limit_of("within.start", from)?, limit_of("within.end", to)?))
            }
        }

        /// Which database a call is for: the one of an id, or whichever one has the name. A call that says neither is refused.
        macro_rules! identities {
            ($($module:ident, $field:literal;)*) => {$(
                impl $module::Identity {
                    /// The choice of a caller that knows the id of its database, or knows only the name.
                    pub fn of(database_id: Option<prost::bytes::Bytes>) -> Self {
                        match database_id { Some(id) => Self::DatabaseId(id), None => Self::ByName(Empty {}) }
                    }

                    /// The id that the call named, or none for a call by name.
                    pub fn told(identity: Option<&Self>) -> Result<Option<&prost::bytes::Bytes>, Refused> {
                        limit_of($field, identity.map(|identity| match identity {
                            Self::DatabaseId(id) => Reach::To(id),
                            Self::ByName(_) => Reach::Everything,
                        }))
                    }
                }
            )*};
        }
        identities! {
            read_request, "read.identity";
            read_index_request, "read_index.identity";
            place_request, "place.identity";
        }

        /// Under which condition on what is there a write goes ahead: the one of a value, or none, which the caller has to say.
        macro_rules! conditions {
            ($($module:ident :: $choice:ident, $named:ident, $none:ident, $value:ty, $field:literal;)*) => {$(
                impl $module::$choice {
                    /// The condition on `value`, or the choice of none.
                    pub fn of(value: Option<$value>) -> Self {
                        match value { Some(value) => Self::$named(value), None => Self::$none(Empty {}) }
                    }

                    /// The value that the call named, or none for a call that goes ahead without the condition.
                    pub fn told(choice: Option<&Self>) -> Result<Option<&$value>, Refused> {
                        limit_of($field, choice.map(|choice| match choice {
                            Self::$named(value) => Reach::To(value),
                            Self::$none(_) => Reach::Everything,
                        }))
                    }
                }
            )*};
        }
        conditions! {
            submit_request::Bound, WriterEpoch, AnyEpoch, u64, "submit.bound";
            submit_request::Incarnation, ExpectedIncarnation, AnyIncarnation, prost::bytes::Bytes, "submit.incarnation";
            publication_target::Bound, WriterEpoch, AnyEpoch, u64, "publication_target.bound";
            publication_target::Incarnation, ExpectedIncarnation, AnyIncarnation, prost::bytes::Bytes, "publication_target.incarnation";
            admit_publication_part_request::Replaces, ExpectedPart, NewPart, prost::bytes::Bytes, "admit_publication_part.replaces";
        }

        impl ReadRequest {
            /// The id in the request. It doesn't tell a read by name from one that says nothing: `Identity::told` does.
            pub fn named_database(&self) -> Option<&[u8]> {
                match &self.identity { Some(read_request::Identity::DatabaseId(id)) => Some(id.as_ref()), _ => None }
            }
        }

        impl changes_open::Until {
            /// The end of a feed at `through`, or of one that follows the database.
            pub fn of(through: Option<u64>) -> Self {
                match reach(through) { Reach::Everything => Self::Live(Empty {}), Reach::To(version) => Self::Through(version) }
            }
        }

        impl sealed_changes_request::Until {
            /// The end of a sealed read at `through`, or at the terminal cut.
            pub fn of(through: Option<u64>) -> Self {
                match reach(through) { Reach::Everything => Self::Terminal(Empty {}), Reach::To(version) => Self::Through(version) }
            }
        }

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
                Self::said(reason, None, effect == RefusalEffect::MayHaveApplied)
            }

            /// Construct a durably recorded Submit refusal (DEFINITE: no mutation applied).
            pub fn recorded(cut: Cut, reason: refusal::Reason) -> Self {
                Self::said(reason, Some(cut), false)
            }

            fn said(reason: refusal::Reason, recorded_cut: Option<Cut>, uncertain: bool) -> Self {
                let effect = if crate::message_step::may_have_applied(recorded_cut.is_some(), uncertain) {
                    RefusalEffect::MayHaveApplied
                } else {
                    RefusalEffect::NotApplied
                };
                Self {
                    reason: Some(reason),
                    recorded_cut,
                    effect: refusal::Effect::from(effect).into(),
                    work: Vec::new(),
                    edep_evidence: None,
                    registry_owners: Vec::new(),
                    appended_nothing: false,
                }
            }
        }

        /// A hold's id tells that a person is under a hold, so a reply logged whole prints none.
        impl std::fmt::Debug for held_losses::Loss {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("Loss").field("kind", &self.kind).field("versions", &self.versions).finish_non_exhaustive()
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

        listed! {
            RouteSnapshotPage { routes, closed_pools, draining_pools, unread }, "route_snapshot.listed";
            PoolWatchPage {
                changes, pool_lifecycle, row_dues, clipped_row_due_databases, not_covered, shard_horizons
            }, "pool_watch.listed";
            OwnerCounterWakes { wakes, clipped_databases }, "owner_counters.listed";
        }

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
        use prost::Message;
        use prost_types::FileDescriptorSet;

        let descriptor = include_bytes!(concat!(env!("OUT_DIR"), "/adapter-descriptor.bin"));
        let files = FileDescriptorSet::decode(descriptor.as_slice()).unwrap();
        let messages: Vec<_> = files.file.iter()
            .filter(|file| file.package() == "rtdb.cell.v1")
            .flat_map(|file| file.message_type.iter().map(|message| message.name()))
            .collect();
        assert!(messages.contains(&"PoolHeadReplayPage"));
        assert!(!messages.contains(&"PoolHeadReplayContinuation"));
    }
}

pub mod maintenance {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.maintenance.v1.rs"));
    }
}

pub mod operator {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/rtdb.operator.v1.rs"));

        impl RegionHoldDecision {
            /// The message that says `ruling`.
            pub fn of(ruling: &rtdb_wire::told::holds::RegionRuling) -> Self {
                use region_hold_decision::{Decision, NoInstallation, NoneStands, Released};
                use rtdb_wire::told::holds::{RegionForm, region_form};
                Self { decision: Some(match region_form(ruling) {
                    RegionForm::NoneStands { readings, read_micros } =>
                        Decision::NoneStands(NoneStands { readings_digest: readings.to_vec(), read_micros }),
                    RegionForm::Released { statement } => Decision::Released(Released { statement_digest: statement.to_vec() }),
                    RegionForm::NoInstallation => Decision::NoInstallation(NoInstallation {}),
                }) }
            }
        }
    }
}

pub mod carried;
pub mod client;
pub mod evidence;
pub mod pool_relay;
pub mod requirement;
pub mod status;
pub mod typed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod typed_step;
pub mod whole_stream;

pub use rtdb_wire::told;
pub use client::{AdminClient, CellClient, DataClient, OperatorClient, operator_paths, admin_paths, cell_paths, data_paths};

/// Co-located RPC contract. Evaluators are installed only by the shard host.
pub use rtdb_typed::procedure::{ExecProcedure, ProcedureDigest, Refusal as ProcedureRefusal};
