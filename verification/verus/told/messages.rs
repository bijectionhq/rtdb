//! The declarations of the messages that `carried.rs`, `native_fields.rs`, `kept_fields.rs`, `folded_fields.rs`,
//! `said_limits.rs`, `hold_and_mask_fields.rs`, `root_fields.rs`, `restore_fields.rs`, `publication_fields.rs`,
//! `cold_summary_fields.rs` and `row_times.rs` take apart.
//!
//! prost makes the shipped ones from the .proto files. Each reader names every field of its message and leaves none out
//! with `..`, so it compiles against these declarations and against the generated ones only while both have the same field
//! names, and each field that it carries has the type of its form. `u8` stands for a field that no reader carries. A field
//! of bytes is a `Vec<u8>` here, and `Bytes` in some of the generated ones.

pub mod data {
    pub mod v1 {
        #[derive(Clone, Copy)]
        pub struct Empty {}
        pub struct Lineage { pub generation: Option<u64>, pub lineage: Vec<u8>, pub store_epoch: Option<u64> }
        pub struct NamedCut { pub database_id: Vec<u8>, pub position: Option<u64>, pub time_micros: Option<i64> }
        pub struct Cut { pub database_id: Vec<u8>, pub position: Option<u64>, pub time_micros: Option<i64> }
        pub struct HistoryWindow { pub start: Option<history_window::Start>, pub end: Option<history_window::End> }
        pub mod history_window {
            use super::Empty;
            #[derive(Clone, Copy)]
            pub enum Start { NotBefore(i64), FromAny(Empty) }
            #[derive(Clone, Copy)]
            pub enum End { Before(i64), ToAny(Empty) }
        }
        #[derive(Clone, Copy)]
        pub struct ValidTimeBound { pub bound: Option<valid_time_bound::Bound> }
        pub mod valid_time_bound {
            use super::Empty;
            #[derive(Clone, Copy)]
            pub enum Bound { AtMicros(i64), CommitTimePlusMicros(i64), Unbounded(Empty) }
        }
        pub struct Retract { pub row: u8, pub from: Option<ValidTimeBound>, pub to: Option<ValidTimeBound>, pub units: u8 }
        pub struct ChangesOpen {
            pub database_id: u8, pub after: u64, pub limit_groups: u8, pub require_seal_evidence: u8, pub database: u8,
            pub event_pages: u8, pub cursor_pin_id: Option<u64>, pub cursor_account: u8, pub owner_scope: u8,
            pub pin_id: Option<u64>, pub holds_nothing: u8, pub until: Option<changes_open::Until>,
        }
        pub mod changes_open {
            use super::Empty;
            #[derive(Clone, Copy)]
            pub enum Until { Through(u64), Live(Empty) }
        }
        pub struct SealedChangesRequest {
            pub database_id: u8, pub after: u64, pub limit_groups: u8, pub interests: u8, pub writer_epoch: Option<u64>,
            pub expected_registry_digest: u8, pub owner_scope: u8, pub pin_id: Option<u64>,
            pub until: Option<sealed_changes_request::Until>,
        }
        pub mod sealed_changes_request {
            use super::Empty;
            #[derive(Clone, Copy)]
            pub enum Until { Through(u64), Terminal(Empty) }
        }
        pub struct PinFeedRequest {
            pub database_id: u8, pub pin_id: Option<u64>, pub after: Option<u64>, pub until_micros: u8, pub database: u8,
            pub pin_class: u8, pub settlement: u8, pub account: u8,
        }
        pub struct RaiseFloorRequest { pub database_id: u8, pub database: u8, pub writer_epoch: Option<u64>, pub floor: Option<u64> }
        pub struct FenceId { pub namespace: Vec<u8>, pub key: Vec<u8> }
        pub struct SealFenceRange { pub from: Vec<u8>, pub issued_under: u8, pub upper: Option<seal_fence_range::Upper> }
        pub mod seal_fence_range {
            use super::Empty;
            pub enum Upper { To(Vec<u8>), IdEnd(Empty) }
        }
        pub mod index_def {
            pub struct Total {
                pub group_by: u8, pub sums: u8, pub keeps_erased: Option<bool>, pub overflow: Option<i32>, pub on_expire: Option<i32>,
                pub limit: Option<total::Limit>,
            }
            pub mod total {
                use crate::messages::data::v1::Empty;
                /// Carried whole.
                pub struct Bound { pub sum: Option<String>, pub max: Option<u64> }
                pub enum Limit { Bound(Bound), Unbounded(Empty) }
            }
        }
        pub mod instant_series_edit {
            pub struct Span { pub from_micros: Option<i64>, pub end: Option<span::End> }
            pub mod span {
                use crate::messages::data::v1::Empty;
                #[derive(Clone, Copy)]
                pub enum End { ToMicros(i64), Unbounded(Empty) }
            }
        }
        /// Carried whole. What is in it is the matter of `told/holds.rs`.
        pub struct Hold { pub id: Vec<u8> }
        pub struct EraseUnits {
            pub units: u8, pub permit_digest: u8, pub generation_units: u8, pub requested_micros: u8,
            pub spared: Option<erase_units::Spared>, pub listed: Option<u64>,
        }
        pub mod erase_units {
            use super::{Empty, Hold};
            pub enum Spared { Hold(Hold), NoHold(Empty) }
        }
        pub struct UnitBindingRef {
            pub place: u8, pub subject: u8, pub proposed_unit: u8, pub must_exist: Option<bool>, pub descendant: u8,
            pub attach_only: Option<bool>,
        }
        pub struct BoundedAdd {
            pub table: u8, pub place: u8, pub id: u8, pub column: u8, pub delta: Option<i64>, pub min: Option<i64>,
            pub max: Option<i64>, pub overflow: u8, pub expires_at_micros: u8, pub units_on_create: u8, pub bound_debits: u8, pub bindings: u8,
        }
        pub struct FieldDelta {
            pub table: u8, pub place: u8, pub id: u8, pub column: u8, pub delta: Option<i64>, pub min_bound: Option<i64>,
            pub max_bound: Option<i64>,
        }
        /// Carried whole.
        pub struct Table { pub schema: String, pub name: String }
        pub struct ValidSelect { pub select: u8 }
        pub struct Filter { pub filter: u8 }
        pub struct ChangeColumns { pub names: Vec<String> }
        pub struct Predicate {
            pub table: Option<Table>, pub places: Vec<Vec<u8>>, pub families: Vec<Vec<u8>>, pub valid: Option<ValidSelect>,
            pub filter: Option<Filter>,
        }
        pub struct Selection {
            pub table: Option<Table>, pub places: Vec<Vec<u8>>, pub families: Vec<Vec<u8>>, pub filter: Option<Filter>,
            pub ids_only: bool, pub columns: Option<ChangeColumns>,
        }
        pub struct EdepEvidence { pub evidence: u8 }
        pub struct ReadFootprint {
            pub table: Option<Table>, pub places: Vec<Vec<u8>>, pub families: Vec<Vec<u8>>, pub text_statistics_partition_limit: Option<bool>,
            pub count_contributor_digest: Option<Vec<u8>>, pub aggregate_contributor_digest: Option<Vec<u8>>,
            pub edep_evidence: Option<EdepEvidence>, pub text_scores_may_be_sampled: Option<bool>,
            pub dependency: Option<read_footprint::Dependency>,
        }
        pub mod read_footprint {
            use super::Empty;
            pub enum Dependency { Derived(Vec<u8>), PlaceWide(Empty), Unwitnessed(Empty) }
        }
        pub mod scoped_unique {
            pub struct Holder {
                pub id: Vec<u8>, pub database: Vec<u8>, pub position: u64, pub valid_from: i64, pub valid_to: Option<i64>,
                pub custody: Vec<u8>,
            }
        }
        pub struct ChangesRestored { pub cap: Option<u64>, pub at: Option<u64>, pub cap_time_micros: Option<i64> }
    }
}

pub mod operator {
    pub mod v1 {
        pub struct RegionRecoveryImportRequest {
            pub fence: u8, pub certificate: u8, pub source_database_id: Vec<u8>, pub replacement_database_id: Vec<u8>,
        }
    }
}

pub mod cell {
    pub mod v1 {
        use crate::messages::data::v1::{Cut, Empty, NamedCut};
        pub struct RestoreRequest {
            pub scope: u8, pub retry_key: Vec<u8>, pub to: Option<NamedCut>, pub keep_undone: u8, pub custody_edep: u8,
            pub suspension_retry_key: Vec<u8>, pub fence_cut: Option<NamedCut>, pub holds: u8, pub mode: u8,
        }
        pub struct ForkRequest {
            pub retry_key: u8, pub mode: u8, pub parent_cut: Option<Cut>, pub parent_seal: u8, pub child_database_id: Vec<u8>,
            pub feed_key: u8, pub inherits: Option<fork_request::Inherits>, pub custody_edep: u8, pub statement: u8,
            pub bound_to: Option<fork_request::BoundTo>, pub purpose: u8,
        }
        pub mod fork_request {
            use super::{Empty, ForkFilter};
            pub enum Inherits { Filter(ForkFilter), EveryRow(Empty) }
            pub enum BoundTo { Audience(Vec<u8>), ParentsAudience(Empty) }
        }
        /// Carried whole. Its entries are read one by one.
        pub struct ForkFilter { pub entries: Vec<ForkFilterEntry> }
        pub struct ForkFilterEntry { pub table: u8, pub selector: u8, pub ids: Option<fork_filter_entry::Ids> }
        pub mod fork_filter_entry {
            use super::{Empty, IdRange};
            pub enum Ids { Range(IdRange), EveryId(Empty) }
        }
        pub struct IdRange { pub start: Option<Vec<u8>>, pub end: Option<id_range::End> }
        pub mod id_range {
            use super::Empty;
            pub enum End { Before(Vec<u8>), Unbounded(Empty) }
        }
        pub struct SealTerminalRequest {
            pub database_id: Vec<u8>, pub expected_head: u8, pub capture_digest: u8, pub retry_key: u8, pub mode: u8,
            pub retain_for: u8, pub cause: Option<seal_terminal_request::Cause>,
        }
        pub mod seal_terminal_request {
            pub enum Cause { SuccessorDatabaseId(Vec<u8>), Split(u8) }
        }
        pub struct LossNamed {
            pub cell: String, pub lost_database_id: Vec<u8>, pub successor_database_id: Vec<u8>, pub end_version: Option<u64>,
        }
        pub struct RegionLoss {
            pub operation_id: Vec<u8>, pub source_cell: String, pub replacement_cell: String, pub partner_region: String,
            pub manifest_digest: Vec<u8>, pub expected_writer_generation: u64,
        }
    }
}

pub mod admission {
    pub mod v1 {
        pub struct HoldDecision {
            pub dropped_database_id: Vec<u8>, pub listed_database_id: Vec<u8>, pub hidden_restore_id: Option<Vec<u8>>,
            pub decision: Option<hold_decision::Decision>,
        }
        pub mod hold_decision {
            pub struct NoneStands { pub database_id: Vec<u8>, pub position: Option<u64>, pub fence_version: Option<u64> }
            pub struct Released { pub statement_digest: Vec<u8>, pub fence_version: Option<u64> }
            pub struct NoInstallation {}
            pub struct BranchRetired { pub database_id: Vec<u8>, pub position: Option<u64> }
            pub enum Decision {
                NoneStands(NoneStands), Released(Released), NoInstallation(NoInstallation), BranchRetired(BranchRetired),
            }
        }
    }
}

pub mod submit {
    /// `rtdb_typed::submit::Instant`. The area `valid_selection` proves what it means.
    #[derive(Clone, Copy)]
    pub enum Instant { At(i64), CommitTime { plus_micros: i64 } }
}

/// `rtdb.tx`.
pub mod kept {
    use super::folded::{KeyBound, ValidAt};
    #[derive(Clone, Copy)]
    pub struct Empty {}
    #[derive(Clone, Copy)]
    pub struct Instant { pub kind: Option<instant::Kind> }
    pub mod instant {
        #[derive(Clone, Copy)]
        pub enum Kind { At(i64), CommitTimePlusMicros(i64) }
    }
    #[derive(Clone, Copy)]
    pub struct RetractBound { pub kind: Option<retract_bound::Kind> }
    pub mod retract_bound {
        use super::Empty;
        #[derive(Clone, Copy)]
        pub enum Kind { At(i64), CommitTimePlusMicros(i64), Unbounded(Empty) }
    }
    pub mod typed_index_def {
        pub struct Total {
            pub group_by: u8, pub sums: u8, pub keeps_erased: Option<bool>, pub overflow: Option<i32>, pub on_expire: Option<i32>,
            pub limit: Option<total::Limit>,
        }
        pub mod total {
            use crate::messages::kept::Empty;
            /// Carried whole.
            pub struct Bound { pub sum: Option<String>, pub max: Option<u64> }
            pub enum Limit { Bound(Bound), Unbounded(Empty) }
        }
    }
    pub struct TypedValidTime { pub from: Option<i64>, pub end: Option<typed_valid_time::End> }
    pub mod typed_valid_time {
        use super::Empty;
        #[derive(Clone, Copy)]
        pub enum End { To(i64), Unbounded(Empty) }
    }
    /// Carried whole.
    pub struct LegalHold { pub id: Option<Vec<u8>> }
    pub struct EraseUnits { pub units: u8, pub permit: u8, pub requested_at: u8, pub spared: Option<erase_units::Spared> }
    pub mod erase_units {
        use super::{Empty, LegalHold};
        pub enum Spared { Hold(LegalHold), NoHold(Empty) }
    }
    pub mod mutation {
        use super::RetractBound;
        pub struct Retract {
            pub table: u8, pub place: u8, pub id: u8, pub from: Option<RetractBound>, pub to: Option<RetractBound>, pub units: u8,
        }
        pub struct BindingRef {
            pub place: u8, pub subject: u8, pub proposed_unit: u8, pub must_exist: Option<bool>, pub descendant: u8,
            pub attach_only: Option<bool>,
        }
    }
    pub struct PutRow {
        pub id: u8, pub place: u8, pub units: u8, pub valid_from: Option<Instant>, pub valid_to: Option<Instant>,
        pub expires: Option<Instant>, pub columns: u8,
    }
    pub struct BoundedAdd {
        pub table: u8, pub place: u8, pub id: u8, pub column: u8, pub delta: Option<i64>, pub min: Option<i64>,
        pub max: Option<i64>, pub overflow: u8, pub expires: Option<i64>, pub units_on_create: u8, pub bound_debits: u8,
        pub bindings: u8,
    }
    pub struct FieldDelta {
        pub table: u8, pub place: u8, pub id: u8, pub column: u8, pub delta: Option<i64>, pub min_bound: Option<i64>,
        pub max_bound: Option<i64>,
    }
    pub struct HeldErasureLosses {
        pub ordinal: u8, pub counted: u8, pub lines: u8, pub omitted: Option<u64>, pub copies: Option<u64>,
        pub outside: Option<u64>, pub unfound: u8, pub unfound_omitted: Option<u64>,
    }
    /// Carried whole.
    pub struct TableRef { pub schema: Option<String>, pub table: Option<String> }
    /// These five are carried whole.
    pub struct Cut { pub database: Option<Vec<u8>>, pub version: Option<u64> }
    pub struct EntityId { pub kind: u8 }
    pub struct Guard { pub guard: u8 }
    pub struct Effects { pub catalog: u8, pub rows: u8 }
    pub struct AdapterSubmission { pub principal: u8 }
    #[derive(Clone, Copy)]
    pub struct Window { pub not_before: Option<i64>, pub before: Option<i64> }
    pub struct GuardedWrite {
        pub key: Option<Vec<u8>>, pub require: Vec<String>, pub window: Option<Window>, pub guards: Vec<Guard>,
        pub then: Option<Effects>, pub otherwise: Option<Effects>, pub requires: Vec<Guard>, pub adapter: Option<AdapterSubmission>,
    }
    /// Carried whole.
    pub struct TypedTable { pub schema: Option<String>, pub name: Option<String> }
    pub struct ValidSelect { pub kind: u8 }
    pub struct Filter { pub kind: u8 }
    pub struct Predicate {
        pub table: Option<TypedTable>, pub places: Vec<Vec<u8>>, pub families: Vec<Vec<u8>>, pub valid: Option<ValidSelect>,
        pub filter: Option<Filter>,
    }
    pub mod scoped_unique {
        pub struct Holder {
            pub id: Option<Vec<u8>>, pub database: Option<Vec<u8>>, pub position: Option<u64>, pub valid_from: Option<i64>,
            pub valid_to: Option<i64>, pub custody: Option<Vec<u8>>,
        }
    }
    pub struct HoldRetain {
        pub id: Option<Vec<u8>>, pub owner: Option<Vec<u8>>, pub basis: Option<Cut>, pub valid_at: Option<i64>,
        pub expires_at: Option<i64>, pub table: Option<TableRef>, pub row: Option<EntityId>, pub publication_written: Option<Cut>,
    }
    pub struct HoldRelease { pub id: Option<Vec<u8>>, pub owner: Option<Vec<u8>> }
    pub struct HoldStep { pub observed_at: Option<i64>, pub floor: Option<i64>, pub command: Option<hold_step::Command> }
    pub mod hold_step {
        use super::{HoldRelease, HoldRetain};
        pub enum Command { Retain(HoldRetain), Release(HoldRelease) }
    }
    pub struct CountRange {
        pub table: Option<TableRef>, pub index: Option<String>, pub n: Option<u64>, pub lower: Option<KeyBound>,
        pub upper: Option<KeyBound>, pub valid_at: Option<ValidAt>,
    }
}

/// `rtdb.fold`, and the restore section of `rtdb.history`.
pub mod folded {
    #[derive(Clone, Copy)]
    pub struct EmptyType {}
    pub struct KeyBound { pub bound: Option<key_bound::Bound> }
    pub mod key_bound {
        use super::EmptyType;
        pub enum Bound { Key(Vec<u8>), Unbounded(EmptyType) }
    }
    pub struct ValidAt { pub at: Option<valid_at::At> }
    pub mod valid_at {
        use super::EmptyType;
        pub enum At { Micros(i64), TransactionTime(EmptyType) }
    }
    pub struct GroupWidth { pub width: Option<group_width::Width> }
    pub mod group_width {
        use super::EmptyType;
        pub enum Width { PrefixBytes(u32), WholeValue(EmptyType) }
    }
    pub struct CountRangeEntry {
        pub key: Option<String>, pub table_schema: Option<String>, pub table_name: Option<String>, pub index: Option<String>,
        pub n: Option<u64>, pub lower: Option<KeyBound>, pub upper: Option<KeyBound>, pub valid_at: Option<ValidAt>,
    }
    /// These two are carried whole.
    pub struct BasisEntry { pub database_id: Option<Vec<u8>>, pub version: Option<u64> }
    pub struct PublicationAddressEntry { pub table: Option<u32>, pub iid: Option<Vec<u8>> }
    pub struct ForkCapEntry {
        pub at: Option<u64>, pub position: Option<u64>, pub system_time: Option<i64>,
    }
    pub struct ForkEdgeEntry {
        pub predecessor: Option<Vec<u8>>, pub through: Option<u64>, pub evidence: Option<Vec<u8>>, pub frontier:
        Option<u64>,
    }
    pub struct RestoreEntry {
        pub position: Option<u64>, pub cap: Option<i64>, pub at: Option<u64>, pub through: Option<u64>, pub root:
        Option<Vec<u8>>, pub kept: Option<Vec<u8>>, pub scope_change: Option<Vec<u8>>, pub previous_marker:
        Option<u64>, pub marker_commit_micros: Option<i64>,
    }
    pub struct RestoreMarkEntry {
        pub position: Option<u64>, pub cap: Option<i64>, pub at: Option<u64>, pub marker_commit_micros: Option<i64>,
        pub previous_marker: Option<u64>,
    }
    pub struct ScopedHoldEntry {
        pub id: Option<Vec<u8>>, pub owner: Option<Vec<u8>>, pub basis: Option<BasisEntry>, pub valid_at: Option<i64>,
        pub expires_at: Option<i64>, pub publication: Option<PublicationAddressEntry>, pub publication_written:
        Option<BasisEntry>, pub floor: Option<i64>,
    }
    pub struct HistoryPin {
        pub name: Option<String>, pub time: Option<i64>, pub expires: Option<i64>, pub after: Option<u64>, pub
        original_at: Option<u64>, pub cursor_started_at_micros: Option<i64>, pub pin_class: Option<i32>, pub
        settling_request: Option<Vec<u8>>, pub settles_on: Option<i32>, pub settling_fence: Option<i64>, pub account:
        Option<Vec<u8>>, pub account_quota: Option<u32>,
    }
    /// Carried whole.
    pub struct KeptFork { pub child: Option<Vec<u8>>, pub name: Option<String> }
    pub struct RestoreScopeChange {
        pub database: Option<Vec<u8>>, pub retry_digest: Option<Vec<u8>>, pub predecessor_epoch: Option<u64>,
        pub successor_epoch: Option<u64>, pub pool: Option<String>, pub cell: Option<String>, pub cut_time_micros: Option<i64>,
        pub kept_database: Option<Vec<u8>>, pub proof: Option<restore_scope_change::Proof>,
    }
    pub mod restore_scope_change {
        /// Carried whole.
        pub struct RestoredCutSeal { pub frame_digest: u8 }
        pub enum Proof { Genesis(u8), Exact(RestoredCutSeal), ForkBirth(Vec<u8>), DeclaredLoss(u8) }
    }
    pub struct Restored {
        pub cap: Option<i64>, pub position: Option<u64>, pub at: Option<u64>, pub root: Option<Vec<u8>>, pub kept: Option<KeptFork>,
        pub scope_change: Option<RestoreScopeChange>, pub previous_marker: Option<u64>, pub marker_commit_micros: Option<i64>,
    }
    /// Carried whole.
    pub struct HoldPublicationRow { pub table_schema: Option<String>, pub table_name: Option<String>, pub id: Option<Vec<u8>> }
    pub struct ScopedHoldRetain {
        pub id: Option<Vec<u8>>, pub owner: Option<Vec<u8>>, pub basis: Option<BasisEntry>, pub valid_at: Option<i64>,
        pub expires_at: Option<i64>, pub row: Option<HoldPublicationRow>, pub address: Option<PublicationAddressEntry>,
        pub publication_written: Option<BasisEntry>,
    }
    pub struct ScopedHoldRelease { pub id: Option<Vec<u8>>, pub owner: Option<Vec<u8>> }
    pub struct ScopedHoldEdit { pub observed_at: Option<i64>, pub floor: Option<i64>, pub command: Option<scoped_hold_edit::Command> }
    pub mod scoped_hold_edit {
        use super::{ScopedHoldRelease, ScopedHoldRetain};
        pub enum Command { Retain(ScopedHoldRetain), Release(ScopedHoldRelease) }
    }
    /// Carried whole.
    pub struct MaskedGroupEntry { pub projection: Option<Vec<u8>> }
    pub struct MaskedRowEntry {
        pub schema: Option<String>, pub table: Option<String>, pub generation: Option<u64>, pub place: Option<Vec<u8>>,
        pub cell: Option<u64>, pub row: Option<Vec<u8>>, pub version_time: Option<i64>, pub version_ordinal: Option<u64>,
        pub deadline: Option<i64>, pub projections: Vec<Vec<u8>>, pub groups: Vec<MaskedGroupEntry>, pub version_position: Option<u64>,
    }
    pub struct MaskedVersionMark { pub time: Option<i64>, pub ordinal: Option<u64>, pub version: Option<u64> }
    pub struct MaskedSubjectEntry {
        pub schema: Option<String>, pub table: Option<String>, pub row: Option<Vec<u8>>, pub through_time: Option<i64>,
        pub through_ordinal: Option<u64>, pub exact: Vec<MaskedVersionMark>, pub through_version: Option<u64>, pub issuer_slot: Option<u32>,
        pub exact_count: Option<u64>,
    }
    pub mod grouped_expiry_carries {
        pub struct Admission {
            pub schema: Option<String>, pub table: Option<String>, pub projection: Option<Vec<u8>>, pub generation: Option<u64>,
            pub ordered_group: Option<Vec<u8>>, pub admitted_micros: Option<i64>, pub rows: Option<u64>, pub sums: Vec<Vec<u8>>,
            pub live_erase: Option<bool>, pub admitted_version: Option<u64>, pub absorbed_shard: Option<u32>,
            pub absorbed_place: Option<u64>,
        }
    }
    pub mod cold_archive_index {
        /// Carried whole.
        pub struct SectionKey { pub identity: Vec<u8>, pub generation: Option<u64> }
        pub struct Summary {
            pub manifest_key: String, pub min_system_from: Option<i64>, pub max_system_from: Option<i64>, pub min_recency: Option<i64>,
            pub max_recency: Option<i64>, pub run_count: Option<u32>, pub byte_len: Option<u64>, pub erase_settled_through: Option<u64>,
            pub compartment: Option<Vec<u8>>, pub max_through: Option<u64>, pub manifest_sha256: Vec<u8>, pub sections: Vec<SectionKey>,
        }
    }
    /// `rtdb.fold.catalog`, as `publication_fields.rs` names it.
    pub struct Publication {
        pub table_oid: u8, pub base: Option<u64>, pub inputs: u8, pub tail: u8, pub outputs: u8,
        pub absorbs_erase: Option<u64>, pub derivations: u8, pub retirements: u8, pub horizon: Option<i64>, pub pruning_horizon: Option<i64>,
        pub rows: u8, pub retry_floor: Option<i64>, pub dropped_below: Option<u64>, pub masked: u8, pub cold_replacement: u8,
        pub cold_successor: u8,
    }
    pub mod publication {
        /// Carried whole.
        pub struct PlannedMark { pub ledgers: u8 }
        pub struct ColdRunBackfill { pub trie_key: Option<String> }
        pub struct ColdEraseSettlement { pub through: Option<u64> }
        pub struct ColdReplacement {
            pub database: Option<Vec<u8>>, pub schema: Option<String>, pub table: Option<String>, pub root: Option<Vec<u8>>,
            pub through: Option<u64>, pub frontier: Option<u64>, pub manifest_key: Option<String>, pub manifest: Option<Vec<u8>>,
            pub planned: Option<PlannedMark>, pub asked: Option<ColdEraseSettlement>,
        }
        pub struct ColdSuccessor {
            pub database: Option<Vec<u8>>, pub schema: Option<String>, pub table: Option<String>, pub root: Option<Vec<u8>>,
            pub through: Option<u64>, pub frontier: Option<u64>, pub manifest_key: Option<String>, pub manifest: Option<Vec<u8>>,
            pub successor_key: Option<String>, pub runs: Vec<ColdRunBackfill>, pub settled: Option<ColdEraseSettlement>,
        }
    }
    pub struct RootPublish {
        pub through: Option<u64>, pub root: Option<Vec<u8>>, pub codec: Option<u64>, pub chain: Option<Vec<u8>>, pub fold: Option<Vec<u8>>,
        pub t_through: Option<i64>, pub reader_lease_floor: Option<i64>, pub writer_history_floor: Option<u64>, pub frontier: Option<u64>,
    }
    pub mod fence_floors {
        pub struct Issuer { pub generation: Option<u64>, pub lineage: u8, pub store_epoch: Option<u64> }
    }
    pub mod instant_series_edit {
        pub struct Span { pub from_micros: Option<i64>, pub end: Option<span::End> }
        pub mod span {
            #[derive(Clone, Copy)]
            pub struct Unbounded {}
            #[derive(Clone, Copy)]
            pub enum End { ToMicros(i64), Unbounded(Unbounded) }
        }
    }
    pub mod erasure_snapshot {
        pub struct HeldCopies { pub unit: u8, pub first: Option<u64>, pub ended: Option<u64>, pub state: u8 }
        pub struct SettledEvent {
            pub schema: Option<String>, pub table: Option<String>, pub generation: Option<u64>, pub projection: Option<Vec<u8>>,
            pub place: Option<Vec<u8>>, pub event: Option<Vec<u8>>, pub time: Option<i64>, pub admitted_version: Option<u64>,
        }
    }
}

/// `rtdb.v1`. The empty message of Google is `()` in the generated ones.
pub mod v1 {
    pub struct Window { pub start: Option<window::Start>, pub end: Option<window::End> }
    pub mod window {
        pub enum Start { NotBefore(i64), FromAny(()) }
        pub enum End { Before(i64), ToAny(()) }
    }
    /// These four are carried whole.
    pub struct Guard { pub guard: u8 }
    pub struct Op { pub op: u8 }
    pub struct RetryKey { pub kind: u8 }
    pub struct Anchor { pub group: u8, pub locality: u8 }
    pub struct TransactRequest {
        pub require: Vec<String>, pub window: Option<Window>, pub guards: Vec<Guard>, pub ops: Vec<Op>, pub otherwise: Vec<Op>,
        pub requires: Vec<Guard>, pub anchor: Option<Anchor>, pub database: u8, pub client_admission_tag: u8, pub retry_key: Option<RetryKey>,
        pub conditions: u64,
    }
    /// These two are carried whole.
    pub struct Cell { pub value: u8 }
    pub struct Basis { pub value: Vec<u8> }
    pub struct ValidAt { pub at: Option<valid_at::At> }
    pub mod valid_at { pub enum At { Micros(i64), TransactionTime(()) } }
    pub struct CountBound { pub bound: Option<count_bound::Bound> }
    pub mod count_bound { pub enum Bound { Cell(super::Cell), Unbounded(()) } }
    pub struct GroupWidth { pub width: Option<group_width::Width> }
    pub mod group_width { pub enum Width { PrefixBytes(u32), WholeValue(()) } }
    pub struct CountAtMost {
        pub table: String, pub index: String, pub n: u64, pub when: i32, pub lower: Option<CountBound>,
        pub upper: Option<CountBound>, pub valid_at: Option<ValidAt>,
    }
    pub struct CountRangeConstraint {
        pub index: String, pub n: u64, pub lower: Option<CountBound>, pub upper: Option<CountBound>, pub valid_at: Option<ValidAt>,
    }
    pub struct ChangesRestored { pub position: Option<Basis>, pub cap_micros: i64, pub at: Option<Basis> }
}

/// `rtdb.format.trie`.
pub mod trie {
    pub struct TemporalMetadata {
        pub min_valid_from: Option<i64>, pub max_valid_from: Option<i64>, pub min_valid_to: Option<i64>, pub max_valid_to: Option<i64>,
        pub min_system_from: Option<i64>, pub max_system_from: Option<i64>,
    }
}
