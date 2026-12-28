#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

//! The RTDB adapter's `rtdb.v1.tables` and `rtdb.peer.observation.v1` wire messages, their codecs and receipt evidence.
//!
//! The feature `grpc` adds the gRPC clients. Without it this crate links no transport, so an embedded database takes its codecs.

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

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.v1.rs"));

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum QueryProgram {
        Statement,
        Structured,
    }

    impl QueryRequest {
        /// Every field participates in admission so adding an option requires choosing its scope.
        pub fn program(&self) -> Option<QueryProgram> {
            let Self {
                database: _, identity, selector, queries, require_cut_evidence, writer_epoch, wait_millis,
                report_work, require_audit_proof, max_page_bytes, request_query_witnesses, signed_cut, unwitnessed,
                join, expect_versions, lookup, sql, params_ipc, track, page, require_clear_rank_input,
                observe_applied_position, verify_ranked_artefacts, ranked_ivf, scoped_hold,
            } = self;
            let structured = !queries.is_empty() || *require_cut_evidence
                || writer_epoch.is_some() || *wait_millis != 0 || *report_work || *require_audit_proof
                || max_page_bytes.is_some() || *request_query_witnesses || signed_cut.is_some() || *unwitnessed
                || join.is_some() || expect_versions.is_some() || lookup.is_some();
            let statement = !sql.is_empty() || params_ipc.is_some() || *track || page.is_some()
                || require_clear_rank_input.is_some() || *observe_applied_position || verify_ranked_artefacts.is_some()
                || ranked_ivf.is_some() || scoped_hold.is_some();
            use query_request::Selector;
            match (structured, statement, selector) {
                (true, true, _) | (_, true, Some(Selector::Speculative(_))) => None,
                (_, false, Some(Selector::Latest(_) | Selector::AsOfMicros(_))) => None,
                (false, true, _) => Some(QueryProgram::Statement),
                (false, false, None) if identity.is_none() => None,
                (_, false, _) => Some(QueryProgram::Structured),
            }
        }
    }

    #[test]
    fn query_rejects_mixed_programs_before_admission() {
        let mut query = QueryRequest { database: "db".into(), ..Default::default() };
        assert_eq!(query.program(), None);
        query.identity = Some(query_request::Identity::ByName(tables::Empty {}));
        assert_eq!(query.program(), Some(QueryProgram::Structured));
        query.selector = Some(query_request::Selector::Latest(tables::Empty {}));
        assert_eq!(query.program(), None);
        query.sql = "select 1".into();
        assert_eq!(query.program(), Some(QueryProgram::Statement));
        query.queries.push(tables::Query::default());
        assert_eq!(query.program(), None);
        query.selector = Some(query_request::Selector::At(4));
        query.sql.clear();
        assert_eq!(query.program(), Some(QueryProgram::Structured));
        query.params_ipc = Some(Vec::new());
        assert_eq!(query.program(), None);
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum TransactionProgram {
        Statement,
        Structured,
        HistoryPin,
    }

    impl TransactRequest {
        /// Check the submitted count before deduplicating prerequisites.
        pub fn held_conditions(&self) -> u64 {
            crate::message_step::guard_count(&self.guards)
                + crate::message_step::guard_count(&self.requires)
                + crate::message_step::guard_count(&self.require)
        }

        /// Check every field before routing, including options that would otherwise be ignored.
        pub fn program(&self) -> Option<TransactionProgram> {
            let Self {
                database, database_id, guards, mutations, within, rows, bound, basis_generation, report_work,
                incarnation, retry_identity, blinding, conditions, require_keeper_quorum,
                expect_versions, require, otherwise, requires, anchor, history_pin,
            } = self;
            use tables::{guard::Guard, mutation::Op};
            let mut structured = !database_id.is_empty() || !rows.is_empty() || bound.is_some()
                || basis_generation.is_some() || *report_work || incarnation.is_some() || blinding.is_some()
                || *require_keeper_quorum || expect_versions.is_some();
            let mut statement = !require.is_empty() || !otherwise.is_empty() || !requires.is_empty() || anchor.is_some();
            for condition in guards.iter().chain(requires) {
                match condition.guard.as_ref()? {
                    Guard::Unchanged(_) | Guard::Absent(_) | Guard::Witnessed(_) | Guard::Query(_) => structured = true,
                    Guard::Claim(_) | Guard::Version(_) | Guard::CountAtMost(_) => statement = true,
                }
            }
            for mutation in mutations.iter().chain(otherwise) {
                match mutation.op.as_ref()? {
                    Op::Define(_) | Op::DropTable(_) | Op::Put(_) | Op::AtomicAdd(_) | Op::Erase(_) | Op::Floor(_)
                    | Op::Retract(_) | Op::RequireUnique(_) | Op::DeleteRow(_) | Op::InstantSeries(_) => structured = true,
                    Op::PutRows(_) | Op::DeleteRows(_) | Op::EraseRows(_) | Op::Declare(_) => statement = true,
                }
            }
            let common = !database.is_empty() || within.is_some() || retry_identity.is_some() || *conditions != 0;
            match (structured, statement, history_pin.is_some()) {
                (false, false, true) if !common => Some(TransactionProgram::HistoryPin),
                (true, false, false) => Some(TransactionProgram::Structured),
                (false, true, false) => Some(TransactionProgram::Statement),
                (false, false, false) if common => Some(TransactionProgram::Statement),
                _ => None,
            }
        }
    }

    #[test]
    fn transaction_never_discards_a_guard_or_mutation() {
        let mut request = TransactRequest::default();
        assert_eq!(request.program(), None);
        request.history_pin = Some(Default::default());
        assert_eq!(request.program(), Some(TransactionProgram::HistoryPin));
        request.within = Some(tables::HistoryWindow::open());
        assert_eq!(request.program(), None);
        request.history_pin = None;
        use tables::{guard::Guard, mutation::Op};
        request.mutations.push(tables::Mutation { op: Some(Op::PutRows(Default::default())) });
        assert_eq!(request.program(), Some(TransactionProgram::Statement));
        request.guards.push(tables::Guard { guard: Some(Guard::Absent(Default::default())) });
        assert_eq!(request.program(), None);
        request.mutations.clear();
        assert_eq!(request.program(), Some(TransactionProgram::Structured));
        request.guards.push(tables::Guard { guard: Some(Guard::Version(Default::default())) });
        assert_eq!(request.program(), None);
        request.requires.push(tables::Guard { guard: Some(Guard::Claim(Default::default())) });
        request.require.extend(["a".into(), "a".into()]);
        assert_eq!(request.held_conditions(), 5);
        request.guards.clear();
        assert_eq!(request.program(), Some(TransactionProgram::Statement));
        request.otherwise.push(tables::Mutation { op: Some(Op::AtomicAdd(Default::default())) });
        assert_eq!(request.program(), None);
    }

    pub mod tables {
        #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
        pub(crate) mod causes_w50_step;

        include!("data_rules.rs");
        include!("causes.rs");

        use rtdb_wire::told::field::Refused;
        use rtdb_storage_encoding::reach::{Reach, limit_of, reach};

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
        use super::{query_request, transact_request};
        identities! {
            query_request, "read.identity";
            indexed_query, "indexed.identity";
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
            transact_request::Bound, WriterEpoch, AnyEpoch, u64, "submit.bound";
            transact_request::Incarnation, ExpectedIncarnation, AnyIncarnation, prost::bytes::Bytes, "submit.incarnation";
        }

        impl super::QueryRequest {
            /// The id in the request. It doesn't tell a read by name from one that says nothing: `Identity::told` does.
            pub fn named_database(&self) -> Option<&[u8]> {
                match &self.identity { Some(query_request::Identity::DatabaseId(id)) => Some(id.as_ref()), _ => None }
            }
        }

        impl changes_open::Until {
            /// The end of a feed at `through`, or of one that follows the database.
            pub fn of(through: Option<u64>) -> Self {
                match reach(through) { Reach::Everything => Self::Live(Empty {}), Reach::To(version) => Self::Through(version) }
            }
        }

        impl sealed_range::Until {
            /// The end of a sealed range at `through`, or at the terminal cut.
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

        const _: () = assert!(
            refusal::Effect::NotApplied as i32 == 1 && refusal::Effect::MayHaveApplied as i32 == 2
        );

        impl Refusal {
            /// Construct a wire refusal with an explicit non-unspecified effect.
            pub fn new(reason: Reason, effect: RefusalEffect) -> Self {
                Self::said(reason, None, effect == RefusalEffect::MayHaveApplied)
            }

            /// Construct a durably recorded Submit refusal (DEFINITE: no mutation applied).
            pub fn recorded(cut: Cut, reason: Reason) -> Self {
                Self::said(reason, Some(cut), false)
            }

            fn said(reason: Reason, recorded_cut: Option<Cut>, uncertain: bool) -> Self {
                let effect = crate::message_step::effect_tag(recorded_cut.is_some(), uncertain);
                Self { recorded_cut, ..Self::from_reason(reason, effect) }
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

pub mod peer {
    pub mod observation {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/rtdb.peer.observation.v1.rs"));
        }
    }
    pub mod directory {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/rtdb.peer.directory.v1.rs"));

            listed! {
                RouteSnapshotPage { routes, closed_pools, draining_pools, unread }, "route_snapshot.listed";
                PoolWatchPage {
                    changes, pool_lifecycle, not_covered, shard_horizons
                }, "pool_watch.listed";
            }
        }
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
    }
}

pub mod carried;
#[cfg(feature = "grpc")]
pub mod client;
#[cfg(feature = "grpc")]
pub mod rpc;
pub mod evidence;
pub mod founder;
pub mod status;
pub mod typed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod typed_step;
#[cfg(all(test, feature = "grpc"))]
mod whole_stream_tests;

pub use rtdb_wire::{admin::v1 as admin_v1, requirement, told};
#[cfg(feature = "grpc")]
pub use client::{
    AdminClient, RtdbClient, OperatorClient, PeerPortClient, RegionAdminClient, admin_paths, operator_paths, region_admin_paths,
};

/// Co-located RPC contract. Evaluators are installed only by the shard host.

mod proof;
