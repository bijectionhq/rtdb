//! The operator's admin API on the control process: its requests and their answers, as an
//! operator writes them and `rtdb.operator.v1` carries them.

use std::num::NonZeroU64;
use std::time::Duration;

use rtdb_catalog::{IndexBuildCheckpoint, IndexBuildPhase};
use rtdb_maintenance::online_index::BackfillPacing;
use rtdb_store::register::{Db, Pool};
use rtdb_tx::founder_authority::{FounderAuthority, StaleWorkBound};
use rtdb_domain::tenant::TenantSelectors;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use rtdb_cell_records::restore_points::RestorePoints;
use rtdb_cell_records::extension::ExtensionPayload;

/// An operator's admin request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// A new, empty database named `name` in `pool`, keeping `window_secs` of history
    /// (default and cap governed by the pool's `HistoryPolicy`).
    Create {
        name: String,
        pool: Pool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stale_work_bound_micros: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "TenantSelectors::deserialize_present")]
        tenant_grants: Option<TenantSelectors>,
        /// Explicit Erase and Export extensions, each `{identity, rights}` naming a capability key of the audience.
        #[serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty")]
        explicit_ceilings: rtdb_domain::tenant::ExplicitCeilings,
    },
    /// End the database `name` binds; disposal follows from its timer.
    Drop { name: String },
    /// A new database `child`, forked from `parent` as of `(as_of_micros, valid_time_micros)` or at its head.
    /// `window_secs` defaults to the parent's window, capped by the pool's `HistoryPolicy`.
    Fork {
        parent: String,
        child: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        as_of_micros: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        valid_time_micros: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
    },
    /// Resolve `as_of_micros` to a surviving cut and restore `name` in place.
    /// With `keep_undone`, the undone head is first kept as a fork bound to that name in the same pool.
    Restore {
        name: String,
        as_of_micros: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keep_undone: Option<String>,
    },
    /// Move `name` to `to_pool`, in the same storage domain: a pool in another domain is refused `rtdb.multi/move-domain`.
    /// Answers `Routed`, stamped with the route generation that names `to_pool`.
    Move { name: String, to_pool: Pool },
    /// Declare `name`'s awake database lost (two of its segment's three keepers gone). Operator only: `keepers` names
    /// at least two lost members of the segment (keeper ids in hex), `terminated` their instances, `statement` how the
    /// termination was established, and `confirmed` says they are terminated, not merely unreachable.
    DeclareLoss {
        name: String,
        keepers: Vec<String>,
        terminated: Vec<String>,
        statement: String,
        confirmed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custody_edep: Option<u64>,
    },
    /// Point `name`'s route at `pool`, which must bind it: repairs a route a crashed create or move left. Answers `Routed`.
    Route { name: String, pool: Pool },
    /// Keep `name`'s superseded versions for `window_secs` of system time: more than 0 and at most the pool's
    /// `HistoryPolicy::max_window`. Widening applies only going forward: history the old window already let go stays gone.
    SetHistoryWindow { name: String, window_secs: u64 },
    EditCensusRegister { name: String, declaration: rtdb_format::census::CensusRegister },
    /// `name`'s readable floor and restorable range. A parked database wakes to answer.
    RestorePoints { name: String },
    /// Read the current database bound by a name without waking it.
    Resolve { name: String },
    ReadStaleWorkBound { founder: Db },
    RaiseStaleWorkBound {
        founder: Db,
        expected_revision: NonZeroU64,
        bound_micros: u64,
        retry_key: [u8; 32],
    },
    RotateFounderTrust { expected_revision: NonZeroU64, roots_der: Vec<Vec<u8>> },
    /// Read the equivocation that quarantined the database without waking it.
    ReadQuarantine { name: String },
    /// Accept the verified held seal for a particular database.
    AcceptQuarantine { name: String, db: Db, seal: Vec<u8> },
    /// The pool-signer entry of `pool`'s current grant root set, which verifies the pool's signed births, restore
    /// markers and purge receipts. `name` is the database the operator binds under it; the answer echoes it.
    PoolSigner { name: String, pool: Pool },
    /// Initiate an online, zero-stall resumable index build on `table` in database `name`.
    CreateOnlineIndex {
        name: String,
        index_id: String,
        table: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_rows_per_chunk: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_bytes_per_chunk: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        min_inter_chunk_delay_millis: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint_every_chunks: Option<u64>,
    },
    /// Inspect the durable checkpoint phase, progress, and live execution state of an online index build.
    OnlineIndexStatus {
        name: String,
        index_id: String,
    },
    /// Resume an interrupted online index build from its persisted checkpoint cursor without restarting from zero.
    ResumeOnlineIndex {
        name: String,
        index_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_rows_per_chunk: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_bytes_per_chunk: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        min_inter_chunk_delay_millis: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint_every_chunks: Option<u64>,
    },
    /// Abort a non-terminal online index build, persist `Aborted`, and clean up staged artefacts.
    AbortOnlineIndex {
        name: String,
        index_id: String,
        reason: String,
    },
    /// A critical operation interpreted by the installed operator extension.
    Extension(ExtensionPayload),
}

impl Request {
    pub(crate) fn mutates(&self) -> bool {
        match self {
            Self::RestorePoints { .. } | Self::Resolve { .. } | Self::ReadQuarantine { .. } | Self::PoolSigner { .. }
            | Self::ReadStaleWorkBound { .. } | Self::OnlineIndexStatus { .. } => false,
            Self::Create { .. } | Self::Drop { .. } | Self::Fork { .. }
            | Self::Restore { .. } | Self::Move { .. } | Self::DeclareLoss { .. } | Self::Route { .. }
            | Self::SetHistoryWindow { .. } | Self::EditCensusRegister { .. } | Self::AcceptQuarantine { .. }
            | Self::RotateFounderTrust { .. } | Self::RaiseStaleWorkBound { .. }
            | Self::CreateOnlineIndex { .. } | Self::ResumeOnlineIndex { .. } | Self::AbortOnlineIndex { .. }
            | Self::Extension(_) => true,
        }
    }
}

/// The answer to an admin request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Reply {
    Done,
    /// A new database (create, fork, a declared loss's successor) exists and `name` binds it.
    Created { name: String, db: Db, scope: rtdb_cell_records::records::ServingScope },
    /// The restore landed; `kept` holds the undone head when `keep_undone` was given.
    Restored {
        name: String,
        receipt: rtdb_cell_records::records::RestoreReceipt,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kept: Option<Db>,
    },
    /// The readable floor and restorable range of `name`.
    RestorePoints { name: String, points: RestorePoints },
    /// The name no longer binds a database.
    Gone,
    /// `name` routes to `pool` at RTDB's route generation `route_generation`: a move's or a route repair's receipt.
    /// A client's pool hint takes it and is replaced only by a higher generation.
    Routed { name: String, pool: Pool, route_generation: rtdb_cell_records::records::RouteGeneration },
    /// The name and its database, when it has a current binding.
    Resolved { name: String, db: Option<Db> },
    StaleWorkBound {
        founder: Db,
        revision: NonZeroU64,
        #[serde(skip_serializing_if = "Option::is_none")]
        bound_micros: Option<u64>,
    },
    FounderTrustRotated { revision: NonZeroU64 },
    Quarantine {
        db: Db,
        incident: Option<rtdb_cell_records::records::QuarantineRecord>,
    },
    /// The pool-signer entry of a pool's current grant root set, for the database `name`.
    PoolSigner { name: String, pool_signer: PublishedPoolSigner },
    /// Durable checkpoint status and live execution state of an online index build.
    OnlineIndex { name: String, status: OnlineIndexStatusView },
    Extension(ExtensionPayload),
}

impl From<FounderAuthority> for Reply {
    fn from(authority: FounderAuthority) -> Self {
        Self::StaleWorkBound {
            founder: Db(uuid::Uuid::from_bytes(authority.founder())),
            revision: authority.entry_revision(),
            bound_micros: match authority.stale_work_bound() {
                StaleWorkBound::Undeclared => None,
                StaleWorkBound::Declared(micros) => Some(micros),
            },
        }
    }
}

/// The pool-signer entry of a pool's published grant root set: its cell, pool, activation version and key
/// (base64 DER SubjectPublicKeyInfo), as a standalone installation's binding names it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedPoolSigner {
    pub cell: String,
    pub pool: String,
    pub activation: u64,
    pub key: String,
}

impl PublishedPoolSigner {
    pub fn new(cell: &str, pool: &str, slot: &rtdb_trust::capability::PoolSignerSlot) -> Self {
        use base64::Engine as _;
        Self {
            cell: cell.to_owned(),
            pool: pool.to_owned(),
            activation: slot.version(),
            key: base64::engine::general_purpose::STANDARD.encode(slot.key().spki()),
        }
    }
}

/// Resolves optional operator pacing overrides onto [`BackfillPacing::default`] and validates every bound.
pub fn online_index_pacing(
    max_rows_per_chunk: Option<usize>,
    max_bytes_per_chunk: Option<usize>,
    min_inter_chunk_delay_millis: Option<u64>,
    checkpoint_every_chunks: Option<u64>,
) -> Result<BackfillPacing> {
    let mut pacing = BackfillPacing::default();
    if let Some(rows) = max_rows_per_chunk {
        pacing.max_rows_per_chunk = rows;
    }
    if let Some(bytes) = max_bytes_per_chunk {
        pacing.max_bytes_per_chunk = bytes;
    }
    if let Some(delay_millis) = min_inter_chunk_delay_millis {
        pacing.min_inter_chunk_delay = Duration::from_millis(delay_millis);
    }
    if let Some(every) = checkpoint_every_chunks {
        pacing.checkpoint_every_chunks = every;
    }
    pacing.validate()?;
    Ok(pacing)
}

/// Serializable status snapshot of one online index build derived from its durable [`IndexBuildCheckpoint`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OnlineIndexStatusView {
    pub index_id: String,
    pub schema: String,
    pub table: String,
    pub phase: String,
    pub checkpoint_seq: u64,
    pub start_cut: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_cut: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_since_cut: Option<u64>,
    pub has_cursor: bool,
    pub rows_indexed: u64,
    pub bytes_indexed: u64,
    pub chunks_completed: u64,
    pub delta_events_applied: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<String>,
    pub running: bool,
}

impl OnlineIndexStatusView {
    pub fn from_checkpoint(checkpoint: &IndexBuildCheckpoint, running: bool) -> Self {
        let active_since_cut = match &checkpoint.phase {
            IndexBuildPhase::Active { active_since_cut, .. } => Some(active_since_cut.0),
            _ => None,
        };
        let abort_reason = match &checkpoint.phase {
            IndexBuildPhase::Aborted { reason, .. } => Some(reason.clone()),
            _ => None,
        };
        Self {
            index_id: checkpoint.phase.index_id().as_str().to_owned(),
            schema: checkpoint.table.schema.clone(),
            table: checkpoint.table.table.clone(),
            phase: checkpoint.phase.phase_name().to_owned(),
            checkpoint_seq: checkpoint.checkpoint_seq,
            start_cut: checkpoint.start_cut.0,
            tail_cut: checkpoint.phase.tail_cut().map(|cut| cut.0),
            active_since_cut,
            has_cursor: checkpoint.phase.cursor().is_some(),
            rows_indexed: checkpoint.rows_indexed,
            bytes_indexed: checkpoint.bytes_indexed,
            chunks_completed: checkpoint.chunks_completed,
            delta_events_applied: checkpoint.delta_events_applied,
            abort_reason,
            running,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_the_retired_bulk_root_operation() {
        let request = serde_json::json!({ "operation": "set_grant_roots", "pool": "pool", "version": 1, "roots": {} });
        assert!(serde_json::from_value::<Request>(request).is_err());
    }

    #[test]
    fn the_framed_fence_register_rebuild_is_retired_to_the_operator_listener() {
        let rebuild = uuid::Uuid::from_u128(7);
        for retired in [
            serde_json::json!({ "operation": "rebuild_fence_registers", "actor": vec![5u8; 32], "lineage": "installation-a", "rebuild": rebuild }),
            serde_json::json!({ "operation": "rebuild_fence_registers", "namespace": vec![5u8; 32], "rebuild": rebuild }),
        ] {
            assert!(serde_json::from_value::<Request>(retired).is_err(), "the operator listener is the one rebuild surface");
        }
        let reply = serde_json::json!({ "outcome": "fence_registers_rebuilt", "issuer": {} });
        assert!(serde_json::from_value::<Reply>(reply).is_err());
    }

    use rtdb_cell_records::restore_points::{ReadableFloor, RestorableRange};

    #[test]
    fn admin_requests_read_as_operators_write_them() {
        let request: Request = serde_json::from_str(r#"{"operation":"restore","name":"orders","as_of_micros":5,"keep_undone":"orders-undone"}"#).unwrap();
        assert_eq!(request, Request::Restore { name: "orders".into(), as_of_micros: 5, keep_undone: Some("orders-undone".into()) });
        let wire = r#"{"operation":"declare_loss","name":"orders","keepers":["1","2"],"terminated":["i-1"],"statement":"console","confirmed":true}"#;
        let request: Request = serde_json::from_str(wire).unwrap();
        assert!(matches!(request, Request::DeclareLoss { confirmed: true, .. }));
        assert_eq!(serde_json::to_string(&request).unwrap(), wire);
        assert!(serde_json::from_str::<Request>(r#"{"operation":"declare_loss","name":"orders","keepers":["1","2"],"terminated":["i-1"],"statement":"console","confirmed":true,"shard":2}"#).is_err());
        assert!(serde_json::from_str::<Request>(r#"{"operation":"create","name":"x"}"#).is_err(), "a create names its pool");
        let request: Request = serde_json::from_str(r#"{"operation":"set_history_window","name":"orders","window_secs":86400}"#).unwrap();
        assert_eq!(request, Request::SetHistoryWindow { name: "orders".into(), window_secs: 86_400 });
        let request: Request = serde_json::from_str(r#"{"operation":"restore_points","name":"orders"}"#).unwrap();
        assert_eq!(request, Request::RestorePoints { name: "orders".into() });
        assert!(serde_json::from_str::<Request>(r#"{"operation":"set_tier","name":"orders","tier":"free"}"#).is_err());
        let request: Request = serde_json::from_str(r#"{"operation":"create","name":"x","pool":"p"}"#).unwrap();
        assert_eq!(request, Request::Create {
            name: "x".into(), pool: Pool::new("p"), window_secs: None, stale_work_bound_micros: None, tenant_grants: None, explicit_ceilings: Default::default(),
        });
        let request: Request = serde_json::from_str(r#"{"operation":"fork","parent":"x","child":"y","window_secs":60}"#).unwrap();
        assert_eq!(request, Request::Fork { parent: "x".into(), child: "y".into(), as_of_micros: None, valid_time_micros: None, window_secs: Some(60) });
        let bitemporal: Request = serde_json::from_str(r#"{"operation":"fork","parent":"x","child":"y","as_of_micros":100,"valid_time_micros":250}"#).unwrap();
        assert_eq!(bitemporal, Request::Fork { parent: "x".into(), child: "y".into(), as_of_micros: Some(100), valid_time_micros: Some(250), window_secs: None });
        let request: Request = serde_json::from_str(r#"{"operation":"pool_signer","name":"x","pool":"p"}"#).unwrap();
        assert_eq!(request, Request::PoolSigner { name: "x".into(), pool: Pool::new("p") });
    }

    #[test]
    fn operator_create_spells_explicit_ceilings_as_exact_rights_of_one_capability_key() {
        let key = "07".repeat(32);
        let wire = format!(r#"{{"operation":"create","name":"orders","pool":"p","tenant_grants":[{{"kind":"capability_key","cell":"cell","key_digest":"{key}"}}],"explicit_ceilings":[{{"identity":{{"kind":"capability_key","cell":"cell","key_digest":"{key}"}},"rights":["erase","export"]}}]}}"#);
        let request: Request = serde_json::from_str(&wire).unwrap();
        let Request::Create { explicit_ceilings, .. } = &request else { panic!("a create") };
        let [ceiling] = explicit_ceilings.entries() else { panic!("one extension") };
        assert!(ceiling.rights.erase && ceiling.rights.export);
        assert_eq!(serde_json::to_string(&request).unwrap(), wire);
        for refused in [r#"["all"]"#, r#"["read"]"#, r#"["erase","erase"]"#, "[]"] {
            let wire = wire.replace(r#"["erase","export"]"#, refused);
            assert!(serde_json::from_str::<Request>(&wire).is_err(), "{refused}");
        }
        let local = wire.replace(&format!(r#"{{"identity":{{"kind":"capability_key","cell":"cell","key_digest":"{key}"}}"#),
            r#"{"identity":{"kind":"local","realm":"cell","subject":"alice"}"#);
        assert!(serde_json::from_str::<Request>(&local).is_err(), "an account takes Erase and Export from configured grants");
    }

    #[test]
    fn operator_create_accepts_an_initial_stale_work_bound() {
        let wire = r#"{"operation":"create","name":"orders","pool":"p","stale_work_bound_micros":2592000000000}"#;
        let request: Request = serde_json::from_str(wire).unwrap();
        assert!(matches!(request, Request::Create { stale_work_bound_micros: Some(2_592_000_000_000), .. }));
        assert_eq!(serde_json::to_string(&request).unwrap(), wire);
    }

    #[test]
    fn founder_raise_requires_the_exact_revision_and_stamped_key_shape() {
        let founder = Db(uuid::Uuid::from_u128(5));
        let retry_key = [1u8; 32];
        let mut wire = serde_json::json!({
            "operation": "raise_stale_work_bound",
            "founder": founder,
            "expected_revision": 1,
            "bound_micros": 40,
            "retry_key": retry_key,
        });
        assert_eq!(serde_json::from_value::<Request>(wire.clone()).unwrap(), Request::RaiseStaleWorkBound {
            founder, expected_revision: NonZeroU64::MIN, bound_micros: 40, retry_key,
        });
        wire["expected_revision"] = 0.into();
        assert!(serde_json::from_value::<Request>(wire.clone()).is_err());
        wire["expected_revision"] = 1.into();
        wire["retry_key"].as_array_mut().unwrap().pop();
        assert!(serde_json::from_value::<Request>(wire).is_err());
    }

    #[test]
    fn founder_trust_rotation_names_the_predecessor_and_the_exact_anchors() {
        let wire = r#"{"operation":"rotate_founder_trust","expected_revision":1,"roots_der":[[1,2,3]]}"#;
        let request = Request::RotateFounderTrust { expected_revision: NonZeroU64::MIN, roots_der: vec![vec![1, 2, 3]] };
        assert_eq!(serde_json::from_str::<Request>(wire).unwrap(), request);
        assert_eq!(serde_json::to_string(&request).unwrap(), wire);
        let absent = r#"{"operation":"rotate_founder_trust","expected_revision":0,"roots_der":[[1,2,3]]}"#;
        assert!(serde_json::from_str::<Request>(absent).is_err());
    }

    #[test]
    fn extension_envelopes_preserve_opaque_bytes_and_refuse_retired_operations() {
        let payload = ExtensionPayload::new("example/v1", vec![0, 255]);
        let request = r#"{"operation":"extension","family":"example/v1","payload":"AP8="}"#;
        let reply = r#"{"outcome":"extension","family":"example/v1","payload":"AP8="}"#;
        assert_eq!(serde_json::to_string(&Request::Extension(payload.clone())).unwrap(), request);
        assert_eq!(serde_json::from_str::<Request>(request).unwrap(), Request::Extension(payload.clone()));
        assert_eq!(serde_json::to_string(&Reply::Extension(payload.clone())).unwrap(), reply);
        assert_eq!(serde_json::from_str::<Reply>(reply).unwrap(), Reply::Extension(payload));

        for retired in [
            r#"{"operation":"split","name":"orders","receiver":1,"ranges":[]}"#,
            r#"{"operation":"merge","name":"orders","shard":1}"#,
        ] {
            assert!(serde_json::from_str::<Request>(retired).is_err());
        }
    }

    #[test]
    fn a_move_receipt_names_the_pool_and_its_route_generation() {
        let reply = Reply::Routed { name: "orders".into(), pool: Pool::new("p2"), route_generation: rtdb_cell_records::records::RouteGeneration(3) };
        assert_eq!(serde_json::to_value(&reply).unwrap(), serde_json::json!({
            "outcome": "routed", "name": "orders", "pool": "p2", "route_generation": 3,
        }));
    }

    #[test]
    fn pool_signer_answers_the_published_entry() {
        let slot = rtdb_trust::capability::PoolSigner::new(3, &[7; 32]).slot();
        let signer = PublishedPoolSigner::new("cell", "local", &slot);
        let wire = serde_json::to_value(Reply::PoolSigner { name: "x".into(), pool_signer: signer.clone() }).unwrap();
        assert_eq!(wire["outcome"], "pool_signer");
        assert_eq!(wire["name"], "x");
        assert_eq!(wire["pool_signer"]["activation"], 3);
        assert_eq!(wire["pool_signer"]["pool"], "local");
        use base64::Engine as _;
        let der = base64::engine::general_purpose::STANDARD.decode(&signer.key).unwrap();
        assert_eq!(der, slot.key().spki());
    }

    #[test]
    fn restore_points_answer_the_floor_and_range_apart() {
        let points = RestorePoints {
            readable_floor: ReadableFloor { system_time_micros: 1, history_window_secs: 604_800 },
            restorable: RestorableRange { from_micros: 2, through_micros: 3 },
        };
        let wire = serde_json::to_value(Reply::RestorePoints { name: "orders".into(), points }).unwrap();
        assert_eq!(wire, serde_json::json!({
            "outcome": "restore_points", "name": "orders",
            "points": {"readable_floor": {"system_time_micros": 1, "history_window_secs": 604_800},
                       "restorable": {"from_micros": 2, "through_micros": 3}},
        }));
    }
    #[test]
    fn declare_loss_accepts_present_zero_and_rejects_the_retired_object() {
        let request = r#"{"operation":"declare_loss","name":"orders","keepers":[],"terminated":[],"statement":"","confirmed":true"#;
        let decode = |field| serde_json::from_str::<Request>(&format!("{request}{field}}}"));
        assert!(matches!(decode(r#","custody_edep":0"#).unwrap(), Request::DeclareLoss { custody_edep: Some(0), .. }));
        assert!(matches!(decode("").unwrap(), Request::DeclareLoss { custody_edep: None, .. }));
        assert!(decode(r#","edep_stamp":{"c":0,"entries":[]}"#).is_err());
        assert!(decode(r#","custody_edep":-1"#).is_err());
    }

    #[test]
    fn online_index_admin_requests_and_status_replies_round_trip() {
        let create_wire = r#"{"operation":"create_online_index","name":"orders","index_id":"idx_orders_sku","table":"sales.orders","max_rows_per_chunk":64,"checkpoint_every_chunks":2}"#;
        let create: Request = serde_json::from_str(create_wire).unwrap();
        assert!(create.mutates());
        assert_eq!(serde_json::to_string(&create).unwrap(), create_wire);

        let status_wire = r#"{"operation":"online_index_status","name":"orders","index_id":"idx_orders_sku"}"#;
        let status: Request = serde_json::from_str(status_wire).unwrap();
        assert!(!status.mutates());
        assert_eq!(serde_json::to_string(&status).unwrap(), status_wire);

        let resume_wire = r#"{"operation":"resume_online_index","name":"orders","index_id":"idx_orders_sku"}"#;
        let resume: Request = serde_json::from_str(resume_wire).unwrap();
        assert!(resume.mutates());
        assert_eq!(serde_json::to_string(&resume).unwrap(), resume_wire);

        let abort_wire = r#"{"operation":"abort_online_index","name":"orders","index_id":"idx_orders_sku","reason":"operator cancelled"}"#;
        let abort: Request = serde_json::from_str(abort_wire).unwrap();
        assert!(abort.mutates());
        assert_eq!(serde_json::to_string(&abort).unwrap(), abort_wire);

        let reply = Reply::OnlineIndex {
            name: "orders".into(),
            status: OnlineIndexStatusView {
                index_id: "idx_orders_sku".into(),
                schema: "sales".into(),
                table: "orders".into(),
                phase: "Active".into(),
                checkpoint_seq: 9,
                start_cut: 10,
                tail_cut: Some(15),
                active_since_cut: Some(15),
                has_cursor: false,
                rows_indexed: 500,
                bytes_indexed: 24_000,
                chunks_completed: 8,
                delta_events_applied: 12,
                abort_reason: None,
                running: false,
            },
        };
        let encoded = serde_json::to_value(&reply).unwrap();
        assert_eq!(encoded["outcome"], "online_index");
        assert_eq!(encoded["status"]["phase"], "Active");
        assert_eq!(encoded["status"]["active_since_cut"], 15);
        assert_eq!(serde_json::from_value::<Reply>(encoded).unwrap(), reply);
    }
}
