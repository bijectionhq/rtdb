//! Shared wire codec and strict validation for `rtdb.data.v1.Data/PlanJoinOrder`.
//!
//! Both `rtdb-adapter-server` and remote clients (`crates/rtdb`) share these
//! encoders, decoders, and structural/receipt checks so bounded request size,
//! closed enum validation, permutation legality, and scope safety match
//! identically across embedded and remote paths.

use rtdb_typed::{
    algebra::{ScopeAdmission, ValidTime},
    model::TableName,
    planning::{
        IndexShape, JoinOrderPlanRequest, JoinOrderStepSpec, JoinOrderTarget, PlanChoice,
        validate_join_order_choice, validate_join_order_request,
    },
    query::{
        equijoin::{MAX_JOIN_KEYS, Mode},
        join_chain::MAX_RELATIONSHIPS,
    },
};
use rtdb_wire::status::Status;

use super::{
    invalid, proto, table, table_to_wire,
    work::{plan_receipt_from_wire, plan_receipt_to_wire},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod planning_step;

/// Capability feature advertised when `rtdb.data.v1.Data/PlanJoinOrder` is served.
pub use rtdb_typed::planning::PLAN_JOIN_ORDER_FEATURE;

/// Maximum encoded protobuf byte budget for one `PlanJoinOrderRequest` (64 KiB,
/// strictly within `READ_ENVELOPE_BYTES`).
pub const PLAN_JOIN_ORDER_MAX_BYTES: usize = 64 * 1024;

/// Maximum byte length for any table/index/column identifier in a join-order plan request.
pub const MAX_PLAN_IDENTIFIER_BYTES: usize = 256;

/// Maximum bounded replica wait in milliseconds (matches `ReadRequest.wait_millis`).
pub const MAX_PLAN_WAIT_MILLIS: u32 = 30_000;

/// The committed cut selected by a `PlanJoinOrderRequest`.
/// Speculative reads are unrepresentable on the join-order planning wire.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlanSelector {
    Head,
    Exact(u64),
    AtLeast(u64),
}

impl PlanSelector {
    pub fn from_wire(selector: Option<&proto::plan_join_order_request::Selector>) -> Self {
        use proto::plan_join_order_request::Selector;
        match selector {
            None => Self::Head,
            Some(Selector::At(position)) => Self::Exact(*position),
            Some(Selector::MinCut(position)) => Self::AtLeast(*position),
        }
    }

    pub fn to_wire(self) -> Option<proto::plan_join_order_request::Selector> {
        use proto::plan_join_order_request::Selector;
        match self {
            Self::Head => None,
            Self::Exact(position) => Some(Selector::At(position)),
            Self::AtLeast(position) => Some(Selector::MinCut(position)),
        }
    }

    pub const fn exact(self) -> Option<u64> {
        if let Self::Exact(position) = self { Some(position) } else { None }
    }

    pub const fn at_least(self) -> Option<u64> {
        if let Self::AtLeast(position) = self { Some(position) } else { None }
    }
}

/// Decoded, structurally validated `PlanJoinOrderAnswer`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedPlanJoinOrderAnswer {
    pub cut: proto::Cut,
    pub choice: PlanChoice<Vec<usize>>,
    pub served_by_replica: Option<bool>,
}

fn check_identifier(value: &str, label: &'static str) -> Result<(), Status> {
    if planning_step::identifier_fits(value.len(), MAX_PLAN_IDENTIFIER_BYTES) { Ok(()) } else { Err(invalid(label)) }
}

fn check_optional_identifier(value: Option<&String>, label: &'static str) -> Result<(), Status> {
    if planning_step::optional_fits(value.map(String::len), MAX_PLAN_IDENTIFIER_BYTES) { Ok(()) } else { Err(invalid(label)) }
}

fn check_table_bounds(wire: &proto::Table) -> Result<(), Status> {
    check_identifier(&wire.schema, "invalid join plan table schema length")?;
    check_identifier(&wire.name, "invalid join plan table name length")
}

fn check_target_columns(key_columns: &[String], filter_column: Option<&String>) -> Result<(), Status> {
    for column in key_columns {
        check_identifier(column, "invalid join plan key column name")?;
    }
    check_optional_identifier(filter_column, "invalid join plan filter column name")
}

fn check_wait(wait_millis: u32) -> Result<(), Status> {
    if planning_step::wait_fits(wait_millis, MAX_PLAN_WAIT_MILLIS) { Ok(()) } else { Err(invalid("join plan wait exceeds 30 seconds")) }
}

fn check_dependencies(parents: usize, barriers: usize) -> Result<(), Status> {
    if planning_step::dependencies_fit(parents, barriers, MAX_RELATIONSHIPS) {
        Ok(())
    } else {
        Err(invalid("join plan step exceeds relationship dependency bound"))
    }
}

fn check_request(request: &JoinOrderPlanRequest) -> Result<(), Status> {
    validate_join_order_request(request).map_err(|_| invalid("invalid join order plan request"))
}

fn ordinals_to_wire(places: &[usize], label: &'static str) -> Result<Vec<u32>, Status> {
    planning_step::ordinals(places).ok_or_else(|| invalid(label))
}

fn admission_to_wire(admission: ScopeAdmission) -> proto::JoinOrderDisclosure {
    proto::JoinOrderDisclosure {
        per_row_admitted: Some(admission.per_row_admitted),
        clear_fields_only: Some(admission.clear_fields_only),
        erasure_unit_sensitive: Some(admission.erasure_unit_sensitive),
        expiry_enforced: Some(admission.expiry_enforced),
    }
}

fn admission_from_wire(wire: Option<&proto::JoinOrderDisclosure>) -> Result<ScopeAdmission, Status> {
    let lost = || invalid("missing join order scope admission");
    let wire = wire.ok_or_else(lost)?;
    planning_step::all_said(wire.per_row_admitted, wire.clear_fields_only, wire.erasure_unit_sensitive, wire.expiry_enforced)
        .map(|(per_row_admitted, clear_fields_only, erasure_unit_sensitive, expiry_enforced)| ScopeAdmission {
            per_row_admitted,
            clear_fields_only,
            erasure_unit_sensitive,
            expiry_enforced,
        })
        .ok_or_else(lost)
}

fn valid_time_to_wire(valid_time: ValidTime) -> proto::JoinOrderValidTime {
    use proto::JoinOrderValidTime as Wire;
    match valid_time {
        ValidTime::Atemporal => Wire::Atemporal,
        ValidTime::FixedInstant => Wire::FixedInstant,
        ValidTime::MovingPresent => Wire::MovingPresent,
        ValidTime::Interval { closed: false } => Wire::IntervalOpen,
        ValidTime::Interval { closed: true } => Wire::IntervalClosed,
    }
}

fn valid_time_from_wire(wire: i32) -> Result<ValidTime, Status> {
    use proto::JoinOrderValidTime as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown join order valid time"))? {
        Wire::Unspecified => Err(invalid("unspecified join order valid time")),
        Wire::Atemporal => Ok(ValidTime::Atemporal),
        Wire::FixedInstant => Ok(ValidTime::FixedInstant),
        Wire::MovingPresent => Ok(ValidTime::MovingPresent),
        Wire::IntervalOpen => Ok(ValidTime::Interval { closed: false }),
        Wire::IntervalClosed => Ok(ValidTime::Interval { closed: true }),
    }
}

fn mode_to_wire(mode: Mode) -> proto::JoinOrderMode {
    use proto::JoinOrderMode as Wire;
    match mode {
        Mode::Inner => Wire::Inner,
        Mode::Left => Wire::Left,
        Mode::Semi => Wire::Semi,
        Mode::Anti => Wire::Anti,
    }
}

fn mode_from_wire(wire: i32) -> Result<Mode, Status> {
    use proto::JoinOrderMode as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown join order mode"))? {
        Wire::Unspecified => Err(invalid("unspecified join order mode")),
        Wire::Inner => Ok(Mode::Inner),
        Wire::Left => Ok(Mode::Left),
        Wire::Semi => Ok(Mode::Semi),
        Wire::Anti => Ok(Mode::Anti),
    }
}

fn index_shape_to_wire(shape: IndexShape) -> proto::JoinOrderIndexShape {
    use proto::JoinOrderIndexShape as Wire;
    match shape {
        IndexShape::None => Wire::None,
        IndexShape::UniqueExactKey => Wire::UniqueExactKey,
        IndexShape::OrderedFullKey => Wire::OrderedFullKey,
        IndexShape::OrderedPrefixKey => Wire::OrderedPrefixKey,
        IndexShape::MaterializedKeyed => Wire::MaterializedKeyed,
        IndexShape::MaterializedUnkeyed => Wire::MaterializedUnkeyed,
    }
}

fn index_shape_from_wire(wire: i32) -> Result<IndexShape, Status> {
    use proto::JoinOrderIndexShape as Wire;
    match Wire::try_from(wire).map_err(|_| invalid("unknown join order index shape"))? {
        Wire::Unspecified => Err(invalid("unspecified join order index shape")),
        Wire::None => Ok(IndexShape::None),
        Wire::UniqueExactKey => Ok(IndexShape::UniqueExactKey),
        Wire::OrderedFullKey => Ok(IndexShape::OrderedFullKey),
        Wire::OrderedPrefixKey => Ok(IndexShape::OrderedPrefixKey),
        Wire::MaterializedKeyed => Ok(IndexShape::MaterializedKeyed),
        Wire::MaterializedUnkeyed => Ok(IndexShape::MaterializedUnkeyed),
    }
}

fn checked_table_to_wire(named: &TableName) -> Result<proto::Table, Status> {
    let wire = table_to_wire(named);
    check_table_bounds(&wire)?;
    Ok(wire)
}

fn checked_table_from_wire(wire: &proto::Table) -> Result<TableName, Status> {
    check_table_bounds(wire)?;
    table(Some(wire))
}

fn target_to_wire(target: &JoinOrderTarget) -> Result<proto::join_order_step_spec::Target, Status> {
    use proto::join_order_step_spec::Target;
    match target {
        JoinOrderTarget::Table { table: named, index, key_columns, index_shape, filter_column, has_residual_filter } => {
            let table = checked_table_to_wire(named)?;
            check_identifier(index, "invalid join plan index name")?;
            check_target_columns(key_columns, filter_column.as_ref())?;
            Ok(Target::Table(proto::JoinOrderTableTarget {
                table: Some(table),
                index: index.clone(),
                key_columns: key_columns.clone(),
                index_shape: index_shape_to_wire(*index_shape) as i32,
                filter_column: filter_column.clone(),
                has_residual_filter: Some(*has_residual_filter),
            }))
        }
        JoinOrderTarget::Materialized { rows, distinct_keys, max_key_fanout, index_shape } => {
            Ok(Target::Materialized(proto::JoinOrderMaterializedTarget {
                rows: Some(*rows),
                distinct_keys: *distinct_keys,
                max_key_fanout: *max_key_fanout,
                index_shape: index_shape_to_wire(*index_shape) as i32,
            }))
        }
    }
}

fn step_to_wire(step: &JoinOrderStepSpec) -> Result<proto::JoinOrderStepSpec, Status> {
    check_dependencies(step.parents.len(), step.must_precede_by.len())?;
    check_optional_identifier(step.base_key_column.as_ref(), "invalid join plan base key column")?;
    let target = target_to_wire(&step.target)?;
    Ok(proto::JoinOrderStepSpec {
        parents: ordinals_to_wire(&step.parents, "join plan parent ordinal out of range")?,
        must_precede_by: ordinals_to_wire(&step.must_precede_by, "join plan barrier ordinal out of range")?,
        commutes: step.commutes,
        mode: mode_to_wire(step.mode) as i32,
        unique: step.unique,
        right_disclosure: Some(admission_to_wire(step.right_admission)),
        right_valid_time: valid_time_to_wire(step.right_valid_time) as i32,
        staged: Some(step.staged),
        base_key_column: step.base_key_column.clone(),
        target: Some(target),
    })
}

/// Encode a validated [`JoinOrderPlanRequest`] into its wire [`proto::PlanJoinOrderRequest`].
#[allow(clippy::too_many_arguments)]
pub fn plan_join_order_request_to_wire(
    database: String,
    database_id: bytes::Bytes,
    writer_epoch: Option<u64>,
    selector: PlanSelector,
    wait_millis: u32,
    request: &JoinOrderPlanRequest,
) -> Result<proto::PlanJoinOrderRequest, Status> {
    check_wait(wait_millis)?;
    check_request(request)?;
    let base_table = request.base_table.as_ref().map(checked_table_to_wire).transpose()?;
    let steps = request.steps.iter().map(step_to_wire).collect::<Result<Vec<_>, _>>()?;
    Ok(proto::PlanJoinOrderRequest {
        database,
        database_id,
        writer_epoch,
        selector: selector.to_wire(),
        wait_millis,
        base_table,
        base_disclosure: Some(admission_to_wire(request.base_admission)),
        base_valid_time: valid_time_to_wire(request.base_valid_time) as i32,
        base_staged: Some(request.base_staged),
        protected_order_fixed: Some(request.protected_order_fixed),
        allow_cost_alternatives: request.allow_cost_alternatives,
        steps,
    })
}

fn table_target_from_wire(wire: &proto::JoinOrderTableTarget) -> Result<JoinOrderTarget, Status> {
    let named = wire.table.as_ref().ok_or_else(|| invalid("missing join plan target table"))?;
    let named = checked_table_from_wire(named)?;
    check_identifier(&wire.index, "invalid join plan index name")?;
    if !planning_step::names_some(wire.key_columns.len(), MAX_JOIN_KEYS) {
        return Err(invalid("join plan table target names 1 to 8 key columns"));
    }
    check_target_columns(&wire.key_columns, wire.filter_column.as_ref())?;
    Ok(JoinOrderTarget::Table {
        table: named,
        index: wire.index.clone(),
        key_columns: wire.key_columns.clone(),
        index_shape: index_shape_from_wire(wire.index_shape)?,
        filter_column: wire.filter_column.clone(),
        has_residual_filter: wire.has_residual_filter.ok_or_else(|| invalid("a join plan target must say whether a filter is left over"))?,
    })
}

fn materialized_target_from_wire(wire: &proto::JoinOrderMaterializedTarget) -> Result<JoinOrderTarget, Status> {
    let index_shape = index_shape_from_wire(wire.index_shape)?;
    Ok(JoinOrderTarget::Materialized {
        rows: wire.rows.ok_or_else(|| invalid("a materialized join plan target must say its rows"))?,
        distinct_keys: wire.distinct_keys,
        max_key_fanout: wire.max_key_fanout,
        index_shape,
    })
}

fn target_from_wire(wire: Option<&proto::join_order_step_spec::Target>) -> Result<JoinOrderTarget, Status> {
    use proto::join_order_step_spec::Target;
    match wire {
        Some(Target::Table(wire)) => table_target_from_wire(wire),
        Some(Target::Materialized(wire)) => materialized_target_from_wire(wire),
        None => Err(invalid("missing join plan step target")),
    }
}

fn step_from_wire(wire: &proto::JoinOrderStepSpec) -> Result<JoinOrderStepSpec, Status> {
    check_dependencies(wire.parents.len(), wire.must_precede_by.len())?;
    let mode = mode_from_wire(wire.mode)?;
    let right_admission = admission_from_wire(wire.right_disclosure.as_ref())?;
    let right_valid_time = valid_time_from_wire(wire.right_valid_time)?;
    check_optional_identifier(wire.base_key_column.as_ref(), "invalid join plan base key column")?;
    let target = target_from_wire(wire.target.as_ref())?;
    Ok(JoinOrderStepSpec {
        parents: planning_step::places(&wire.parents),
        must_precede_by: planning_step::places(&wire.must_precede_by),
        commutes: wire.commutes,
        mode,
        unique: wire.unique,
        right_admission,
        right_valid_time,
        staged: wire.staged.ok_or_else(|| invalid("a join plan step must say whether it reads staged rows"))?,
        base_key_column: wire.base_key_column.clone(),
        target,
    })
}

/// Decode and strictly validate the planner portion of a wire [`proto::PlanJoinOrderRequest`].
pub fn plan_join_order_request_from_wire(
    wire: &proto::PlanJoinOrderRequest,
) -> Result<JoinOrderPlanRequest, Status> {
    check_wait(wire.wait_millis)?;
    if !planning_step::names_some(wire.steps.len(), MAX_RELATIONSHIPS) {
        return Err(invalid("join plan names 1 to 7 relationships"));
    }
    let base_table = wire.base_table.as_ref().map(checked_table_from_wire).transpose()?;
    let base_admission = admission_from_wire(wire.base_disclosure.as_ref())?;
    let base_valid_time = valid_time_from_wire(wire.base_valid_time)?;
    let steps = wire.steps.iter().map(step_from_wire).collect::<Result<Vec<_>, _>>()?;
    let request = JoinOrderPlanRequest {
        base_table,
        base_admission,
        base_valid_time,
        base_staged: wire.base_staged.ok_or_else(|| invalid("a join plan must say whether its base reads staged rows"))?,
        protected_order_fixed: wire.protected_order_fixed.ok_or_else(|| invalid("a join plan must say whether its protected order is fixed"))?,
        allow_cost_alternatives: wire.allow_cost_alternatives,
        steps,
    };
    check_request(&request)?;
    Ok(request)
}

/// Encode a server-validated join-order [`PlanChoice`] into [`proto::PlanJoinOrderAnswer`].
pub fn plan_join_order_answer_to_wire(
    request: &JoinOrderPlanRequest,
    cut: proto::Cut,
    choice: &PlanChoice<Vec<usize>>,
    served_by_replica: Option<bool>,
    edep_evidence: Option<proto::EdepEvidence>,
) -> Result<proto::PlanJoinOrderAnswer, Status> {
    validate_join_order_choice(request, choice)
        .map_err(|_| invalid("server produced an invalid join order plan choice"))?;
    Ok(proto::PlanJoinOrderAnswer {
        cut: Some(cut),
        order: ordinals_to_wire(&choice.plan, "join order step ordinal out of range")?,
        receipt: Some(plan_receipt_to_wire(&choice.receipt)),
        served_by_replica,
        edep_evidence,
    })
}

/// The cut of an answer, which has to name a database.
fn answer_cut(wire: &proto::PlanJoinOrderAnswer) -> Result<&proto::Cut, Status> {
    let cut = wire.cut.as_ref().ok_or_else(|| invalid("join plan answer omitted cut"))?;
    if cut.told().is_ok_and(|told| planning_step::names_database(&told.database)) {
        Ok(cut)
    } else {
        Err(invalid("join plan answer cut carries invalid database id"))
    }
}

/// Decode and strictly validate a wire [`proto::PlanJoinOrderAnswer`] against `request`.
pub fn plan_join_order_answer_from_wire(
    request: &JoinOrderPlanRequest,
    wire: &proto::PlanJoinOrderAnswer,
) -> Result<DecodedPlanJoinOrderAnswer, Status> {
    let cut = answer_cut(wire)?;
    if !planning_step::orders_each(wire.order.len(), request.steps.len()) {
        return Err(invalid("join plan answer order length does not match request"));
    }
    let plan = planning_step::places(&wire.order);
    let receipt_wire = wire
        .receipt
        .as_ref()
        .ok_or_else(|| invalid("join plan answer omitted plan receipt"))?;
    let receipt = plan_receipt_from_wire(receipt_wire)?;
    let choice = PlanChoice { plan, receipt };
    validate_join_order_choice(request, &choice)
        .map_err(|_| invalid("join plan answer failed permutation or receipt validation"))?;
    Ok(DecodedPlanJoinOrderAnswer {
        cut: cut.clone(),
        choice,
        served_by_replica: wire.served_by_replica,
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use prost::Message as _;
    use rtdb_typed::{
        algebra::{ScopeAdmission, ValidTime},
        model::TableName,
        planning::{
            IndexShape, JoinOrderPlanRequest, JoinOrderStepSpec, JoinOrderTarget,
            PhysicalStrategy, PlanChoice, PlanDomain, PlanReceipt, RejectedCandidate,
            RejectionReason, SelectionBasis,
        },
        query::equijoin::Mode,
    };

    use super::*;

    fn sample_request() -> JoinOrderPlanRequest {
        JoinOrderPlanRequest {
            base_table: Some(TableName::new("app", "orders").unwrap()),
            base_admission: ScopeAdmission::PUBLIC,
            base_valid_time: ValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            steps: vec![
                JoinOrderStepSpec {
                    parents: vec![0],
                    must_precede_by: Vec::new(),
                    commutes: true,
                    mode: Mode::Inner,
                    unique: false,
                    right_admission: ScopeAdmission::PUBLIC,
                    right_valid_time: ValidTime::Atemporal,
                    staged: false,
                    base_key_column: Some("customer_id".into()),
                    target: JoinOrderTarget::Table {
                        table: TableName::new("app", "customers").unwrap(),
                        index: "by_id".into(),
                        key_columns: vec!["id".into()],
                        index_shape: IndexShape::OrderedFullKey,
                        filter_column: Some("tier".into()),
                        has_residual_filter: false,
                    },
                },
                JoinOrderStepSpec {
                    parents: vec![0],
                    must_precede_by: Vec::new(),
                    commutes: true,
                    mode: Mode::Left,
                    unique: true,
                    right_admission: ScopeAdmission::PUBLIC,
                    right_valid_time: ValidTime::Atemporal,
                    staged: false,
                    base_key_column: Some("sku".into()),
                    target: JoinOrderTarget::Materialized {
                        rows: 20,
                        distinct_keys: Some(20),
                        max_key_fanout: Some(1),
                        index_shape: IndexShape::MaterializedKeyed,
                    },
                },
            ],
        }
    }

    #[test]
    fn plan_join_order_request_and_answer_round_trip_losslessly() {
        let req = sample_request();
        let db_id = Bytes::from_static(&[9; 16]);
        let wire_req = plan_join_order_request_to_wire(
            "orders".into(),
            db_id.clone(),
            Some(7),
            PlanSelector::Exact(42),
            5_000,
            &req,
        )
        .unwrap();
        let encoded = wire_req.encode_to_vec();
        assert!(encoded.len() <= PLAN_JOIN_ORDER_MAX_BYTES);
        let decoded_wire = proto::PlanJoinOrderRequest::decode(encoded.as_slice()).unwrap();
        assert_eq!(PlanSelector::from_wire(decoded_wire.selector.as_ref()), PlanSelector::Exact(42));
        let decoded_req = plan_join_order_request_from_wire(&decoded_wire).unwrap();
        assert_eq!(decoded_req, req);

        let choice = PlanChoice {
            plan: vec![1, 0],
            receipt: PlanReceipt::with_rejected(
                PlanDomain::JoinOrder,
                PhysicalStrategy::JoinOrderCosted,
                SelectionBasis::CostEstimated,
                [RejectedCandidate::new(
                    PhysicalStrategy::JoinOrderStatic,
                    RejectionReason::HigherEstimatedCost,
                )],
            ),
        };
        let cut = proto::Cut { database_id: db_id, position: Some(42), time_micros: Some(1234) };
        let wire_ans =
            plan_join_order_answer_to_wire(&req, cut.clone(), &choice, Some(false), None).unwrap();
        let ans_bytes = wire_ans.encode_to_vec();
        let decoded_ans_wire = proto::PlanJoinOrderAnswer::decode(ans_bytes.as_slice()).unwrap();
        let decoded_ans = plan_join_order_answer_from_wire(&req, &decoded_ans_wire).unwrap();
        assert_eq!(decoded_ans.cut, cut);
        assert_eq!(decoded_ans.choice, choice);
        assert_eq!(decoded_ans.served_by_replica, Some(false));
    }

    #[test]
    fn plan_join_order_wire_rejects_unknown_enums_bad_steps_and_contradictory_answers() {
        let req = sample_request();
        let db_id = Bytes::from_static(&[9; 16]);
        let valid_req = plan_join_order_request_to_wire(
            "orders".into(),
            db_id.clone(),
            None,
            PlanSelector::Head,
            0,
            &req,
        )
        .unwrap();

        // Unknown / unspecified enums in request fail closed.
        for bad in [
            proto::PlanJoinOrderRequest { base_valid_time: 0, ..valid_req.clone() },
            proto::PlanJoinOrderRequest { base_valid_time: 99, ..valid_req.clone() },
            proto::PlanJoinOrderRequest { base_disclosure: None, ..valid_req.clone() },
            proto::PlanJoinOrderRequest { wait_millis: MAX_PLAN_WAIT_MILLIS + 1, ..valid_req.clone() },
            proto::PlanJoinOrderRequest { steps: Vec::new(), ..valid_req.clone() },
        ] {
            assert!(plan_join_order_request_from_wire(&bad).is_err());
        }

        let mut bad_mode = valid_req.clone();
        bad_mode.steps[0].mode = 99;
        assert!(plan_join_order_request_from_wire(&bad_mode).is_err());

        let mut bad_shape = valid_req.clone();
        if let Some(proto::join_order_step_spec::Target::Table(ref mut t)) = bad_shape.steps[0].target {
            t.index_shape = 99;
        }
        assert!(plan_join_order_request_from_wire(&bad_shape).is_err());

        let mut bad_mat = valid_req.clone();
        if let Some(proto::join_order_step_spec::Target::Materialized(ref mut m)) = bad_mat.steps[1].target {
            m.distinct_keys = Some(25);
        }
        assert!(plan_join_order_request_from_wire(&bad_mat).is_err());

        // Malformed / contradictory answers fail closed.
        let valid_choice = PlanChoice {
            plan: vec![1, 0],
            receipt: PlanReceipt::with_rejected(
                PlanDomain::JoinOrder,
                PhysicalStrategy::JoinOrderCosted,
                SelectionBasis::CostEstimated,
                [RejectedCandidate::new(
                    PhysicalStrategy::JoinOrderStatic,
                    RejectionReason::HigherEstimatedCost,
                )],
            ),
        };
        let cut = proto::Cut { database_id: db_id, position: Some(7), time_micros: Some(10) };
        let valid_ans =
            plan_join_order_answer_to_wire(&req, cut, &valid_choice, Some(false), None).unwrap();

        // Missing cut, missing receipt, duplicate step, omitted step, unknown enum in receipt, contradictory receipt.
        let mut unknown_enum_receipt = valid_ans.clone();
        unknown_enum_receipt.receipt.as_mut().unwrap().chosen = 999;

        let mut wrong_domain_receipt = valid_ans.clone();
        wrong_domain_receipt.receipt.as_mut().unwrap().domain =
            proto::plan_receipt::PlanDomain::Scan as i32;

        let mut contradictory_basis = valid_ans.clone();
        contradictory_basis.receipt.as_mut().unwrap().basis =
            proto::plan_receipt::SelectionBasis::DeterministicFallback as i32;

        for bad_ans in [
            proto::PlanJoinOrderAnswer { cut: None, ..valid_ans.clone() },
            proto::PlanJoinOrderAnswer { receipt: None, ..valid_ans.clone() },
            proto::PlanJoinOrderAnswer { order: vec![0, 0], ..valid_ans.clone() },
            proto::PlanJoinOrderAnswer { order: vec![0], ..valid_ans.clone() },
            proto::PlanJoinOrderAnswer { order: vec![0, 9], ..valid_ans.clone() },
            unknown_enum_receipt,
            wrong_domain_receipt,
            contradictory_basis,
        ] {
            assert!(plan_join_order_answer_from_wire(&req, &bad_ans).is_err());
        }
    }
}
