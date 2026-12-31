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
            pub fn whole(&self) -> Result<(), rtdb_storage_encoding::needed::Refused> {
                rtdb_storage_encoding::needed::agrees($field, rtdb_storage_encoding::needed::present($field, self.listed)?, self.entries())
            }
        }
    )*};
}

pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/rtdb.v1.rs"));

    pub use crate::message_step::{QueryProgram, TransactionProgram};
    use crate::message_step::{self, Operation, Programs, QueryFields, TransactionFields};

    // Keep the oneof projection exhaustive and preserve each variant's name.
    macro_rules! tag {
        ($value:expr, $wire:ident => $tag:ident, $($arm:ident),+ $(,)?) => {
            match $value { $($wire::$arm(_) => $tag::$arm,)+ }
        };
    }

    impl tables::Query {
        pub fn statement(sql: impl Into<String>) -> Self {
            Self { shape: Some(tables::query::Shape::Sql(sql.into())), ..Default::default() }
        }

        pub fn statement_text(queries: &[Self]) -> Option<&str> {
            let item = queries.first()?;
            let tables::query::Shape::Sql(sql) = item.shape.as_ref()? else { return None };
            message_step::statement_alone(
                queries.len(), sql.len(), item.predicate.is_some(), item.staged.is_some(), item.section_after.is_some(),
            ).then_some(sql.as_str())
        }
    }

    impl QueryRequest {
        /// Every field participates in admission so adding an option requires choosing its scope.
        pub fn program(&self) -> Option<QueryProgram> {
            let Self {
                database: _, identity, selector, queries, require_cut_evidence, writer_epoch, wait_millis,
                report_work, require_audit_proof, max_page_bytes, request_query_witnesses, signed_cut, unwitnessed,
                expect_versions, lookup, params_ipc, track, page, require_clear_rank_input,
                observe_applied_position, verify_ranked_artefacts, scoped_hold,
            } = self;
            let list = message_step::query_list(
                queries.len(),
                queries.iter().any(|q| matches!(q.shape, Some(tables::query::Shape::Sql(_)))),
                tables::Query::statement_text(queries).is_some(),
            )?;
            use query_request::Selector;
            use message_step::Selector as CutSelector;
            message_step::query_program(QueryFields {
                identity: identity.is_some(),
                selector: selector.as_ref().map(|cut| tag!(cut, Selector => CutSelector, At, MinCut, Speculative, Latest, AsOfMicros)),
                list, require_cut_evidence: *require_cut_evidence,
                writer_epoch: writer_epoch.is_some(), wait_millis: *wait_millis, report_work: *report_work,
                require_audit_proof: *require_audit_proof, max_page_bytes: max_page_bytes.is_some(),
                request_query_witnesses: *request_query_witnesses, signed_cut: signed_cut.is_some(),
                unwitnessed: *unwitnessed, expect_versions: expect_versions.is_some(),
                lookup: lookup.is_some(), params_ipc: params_ipc.is_some(),
                track: *track, page: page.is_some(), require_clear_rank_input: require_clear_rank_input.is_some(),
                observe_applied_position: *observe_applied_position, verify_ranked_artefacts: verify_ranked_artefacts.is_some(),
                scoped_hold: scoped_hold.is_some(),
            })
        }
    }

    #[test]
    fn a_later_sql_item_cannot_turn_sections_into_a_statement() {
        let mut query = QueryRequest { queries: vec![tables::Query::default()], ..Default::default() };
        assert_eq!(query.program(), Some(QueryProgram::Structured));
        query.queries.push(tables::Query::statement("select 1"));
        assert_eq!(tables::Query::statement_text(&query.queries), None);
        assert_eq!(query.program(), None);
        query.queries.remove(0);
        assert_eq!(tables::Query::statement_text(&query.queries), Some("select 1"));
        assert_eq!(query.program(), Some(QueryProgram::Statement));
        query.queries.push(tables::Query::statement("select 2"));
        assert_eq!(query.program(), None);
    }

    #[test]
    fn sql_is_the_only_query_and_carries_no_section_inputs() {
        for item in [
            tables::Query::statement(""),
            tables::Query { predicate: Some(Default::default()), ..tables::Query::statement("select 1") },
            tables::Query { staged: Some(Default::default()), ..tables::Query::statement("select 1") },
            tables::Query { section_after: Some(Default::default()), ..tables::Query::statement("select 1") },
        ] {
            let query = QueryRequest { queries: vec![item], ..Default::default() };
            assert_eq!(query.program(), None);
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
        query.queries.push(tables::Query::statement("select 1"));
        assert_eq!(query.program(), Some(QueryProgram::Statement));
        query.selector = Some(query_request::Selector::Speculative(tables::Empty {}));
        assert_eq!(query.program(), None);
        query.selector = Some(query_request::Selector::MinCut(0));
        assert_eq!(query.program(), Some(QueryProgram::Statement));
        query.queries.push(tables::Query::default());
        assert_eq!(query.program(), None);
        query.selector = Some(query_request::Selector::At(4));
        query.queries.remove(0);
        assert_eq!(query.program(), Some(QueryProgram::Structured));
        query.params_ipc = Some(Vec::new());
        assert_eq!(query.program(), None);
    }

    impl TransactRequest {
        /// Check the submitted count before deduplicating prerequisites.
        pub fn held_conditions(&self) -> u64 {
            [self.guards.len(), self.requires.len(), self.require.len()].into_iter().fold(0, message_step::with_list)
        }

        /// Check every field before routing, including options that would otherwise be ignored.
        pub fn program(&self) -> Option<TransactionProgram> {
            let Self {
                database, database_id, guards, mutations, within, rows, bound, basis_generation, report_work,
                incarnation, retry_identity, blinding, conditions, require_keeper_quorum,
                expect_versions, require, otherwise, requires, anchor, history_pin,
            } = self;
            use tables::{guard::Guard, mutation::Op};
            let mut seen = Programs { structured: false, statement: false };
            for condition in guards.iter().chain(requires) {
                let op = tag!(condition.guard.as_ref()?, Guard => Operation,
                    Unchanged, Absent, Witnessed, Query, Claim, Version, CountAtMost);
                seen = message_step::include_operation(seen, op);
            }
            for mutation in mutations.iter().chain(otherwise) {
                let op = tag!(mutation.op.as_ref()?, Op => Operation,
                    Define, DropTable, Put, AtomicAdd, Erase, Floor, Retract, RequireUnique, DeleteRow, InstantSeries,
                    PutRows, DeleteRows, EraseRows, Declare);
                seen = message_step::include_operation(seen, op);
            }
            message_step::transaction_program(TransactionFields {
                database: !database.is_empty(), database_id: !database_id.is_empty(), within: within.is_some(),
                rows: !rows.is_empty(), bound: bound.is_some(), basis_generation: basis_generation.is_some(),
                report_work: *report_work, incarnation: incarnation.is_some(), retry_identity: retry_identity.is_some(),
                blinding: blinding.is_some(), conditions: *conditions, require_keeper_quorum: *require_keeper_quorum,
                expect_versions: expect_versions.is_some(), require: !require.is_empty(), otherwise: !otherwise.is_empty(),
                requires: !requires.is_empty(), anchor: anchor.is_some(), history_pin: history_pin.is_some(),
            }, seen)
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
        assert_eq!(request.program(), Some(TransactionProgram::Statement));
        request.guards.push(tables::Guard::default());
        assert_eq!(request.program(), None);
        request.guards.clear();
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
        pub use rtdb_wire::operator::v1::{
            AcceptQuarantineRequest, AccountEdit, Accounts, Completed, CreateRequest, Creation, DeclareLossRequest,
            DrainRequest, DropRequest, Empty, FinishBlockReply, FinishBlockRequest, ForkRequest, FounderRequest,
            HistoryResult, KekOrder, ListAccountsRequest, LostErasesResult, MembersRequest, Membership,
            MovePoolRequest, MoveRequest, NameRequest, NodeTarget, PointsResult, PoolDraining, PoolKek, PoolRequest,
            PoolRetired, PoolRetirementMode, PoolSignerRequest, QuarantineResult, RaiseBoundRequest, Resolved,
            Restoration, RestoreRequest, RetirePoolRequest, RotatePoolKekRequest, RotateTrustRequest, RouteRequest,
            RouteResult, SetAccountRequest, SetHistoryWindowRequest, SetStoreAdmissionRequest, SettleMemberRequest,
            SettledMember, Signer, StaleWorkBound, StoreAdmission, TrustRotated,
        };
        include!(concat!(env!("OUT_DIR"), "/rtdb.operator.v1.rs"));
    }
}

pub mod carried;
#[cfg(feature = "grpc")]
pub mod client;
#[cfg(feature = "grpc")]
pub mod rpc;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod certificate_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reply_step;
pub mod evidence;
pub mod founder;
pub mod status;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_name;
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

/// Maximum number of queries in one read request.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const MAX_QUERIES: usize = 64;
