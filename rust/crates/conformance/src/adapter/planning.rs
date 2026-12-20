use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_adapter_api::typed::planning::{
    PLAN_JOIN_ORDER_FEATURE, PLAN_JOIN_ORDER_MAX_BYTES, PlanSelector,
    plan_join_order_answer_from_wire, plan_join_order_request_to_wire,
};
use rtdb_typed::{
    algebra::{Disclosure, ValidTime as AlgebraValidTime},
    model::{TableDef, TableName},
    planning::{
        IndexShape, JoinOrderPlanRequest, JoinOrderStepSpec, JoinOrderTarget, PhysicalStrategy,
        RejectedCandidate, RejectionReason, SelectionBasis,
    },
    query::equijoin::Mode,
    submit::{Mutation, PutRow},
};
use rtdb_value::labels::Visibility;

use super::{Adapter, Result, now, wire};
use crate::{Batch, Decision};
use wire::refusal::{Effect, LimitKind, Reason};

const PLACE: &[u8] = b"tenant\0plan";

impl Adapter {
    /// Verifies remote `PlanJoinOrder` over a live adapter: opposite skews, dependent joins,
    /// historical staleness, disclosure precedence over staleness, `AtLeast` cut selection,
    /// unknown enum rejection, and the 64 KiB request ceiling.
    pub(super) async fn plan_join_order(&mut self) -> Result<()> {
        let suffix = self.scope.simple().to_string();
        let orders = TableName::new("app", &format!("plan_orders_{suffix}"))
            .ok_or("invalid orders table name")?;
        let wide = TableName::new("app", &format!("plan_wide_{suffix}"))
            .ok_or("invalid wide table name")?;
        let narrow = TableName::new("app", &format!("plan_narrow_{suffix}"))
            .ok_or("invalid narrow table name")?;
        let governed = TableName::new("app", &format!("plan_gov_{suffix}"))
            .ok_or("invalid governed table name")?;

        let def_of = |table: &TableName| TableDef {
            table: table.clone(),
            columns: vec![],
            indexes: vec![],
            instant_series: false,
            valid_time: false,
            expires: false,
            place_by: None,
            domain: None,
        };
        let put = |table: &TableName, id: String| Mutation::Put {
            table: table.clone(),
            row: PutRow {
                id: id.into_bytes(),
                place: PLACE.to_vec(),
                units: BTreeSet::new(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: BTreeMap::new(),
                bound_debits: Default::default(),
            },
        };

        let mut ops = vec![
            Mutation::Define(def_of(&orders)),
            Mutation::Define(def_of(&wide)),
            Mutation::Define(def_of(&narrow)),
            Mutation::DefineGoverned {
                def: def_of(&governed),
                visibility: Visibility { column: rtdb_typed::model::PLACE.into() },
            },
        ];
        for i in 0..32u32 {
            ops.push(put(&orders, format!("o{i}")));
            ops.push(put(&wide, format!("w{i}")));
        }
        ops.push(put(&narrow, "n0".into()));
        ops.push(put(&governed, "g0".into()));

        let cut1 = match self
            .submit_batch(&Batch {
                at: now(),
                retry: 1,
                guards: vec![],
                ops,
                alternative: None,
                within: None,
                generation_lease: None,
            })
            .await?
        {
            Decision::Applied(cut) => cut.position,
            other => return Err(format!("plan_join_order setup did not apply: {other:?}").into()),
        };

        let step = |right: &TableName, parents: Vec<usize>| JoinOrderStepSpec {
            parents,
            must_precede_by: Vec::new(),
            commutes: true,
            mode: Mode::Inner,
            unique: true,
            right_disclosure: Disclosure::PUBLIC,
            right_valid_time: AlgebraValidTime::Atemporal,
            staged: false,
            base_key_column: Some("_id".into()),
            target: JoinOrderTarget::Table {
                table: right.clone(),
                index: "_id".into(),
                key_columns: vec!["_id".into()],
                index_shape: IndexShape::UniqueExactKey,
                filter_column: None,
                has_residual_filter: false,
            },
        };
        let req = JoinOrderPlanRequest {
            base_table: Some(orders.clone()),
            base_disclosure: Disclosure::PUBLIC,
            base_valid_time: AlgebraValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            steps: vec![step(&wide, vec![0]), step(&narrow, vec![0])],
        };

        // 1. Opposite skews at Head flip the chosen permutation.
        let head = self.call_plan_join_order(PlanSelector::Head, 0, &req).await?;
        assert!(head.cut.position >= cut1);
        assert_eq!(head.choice.plan, vec![1, 0]);
        assert_eq!(head.choice.receipt.chosen, PhysicalStrategy::JoinOrderCosted);
        assert_eq!(head.choice.receipt.basis, SelectionBasis::CostEstimated);

        let flipped_req = JoinOrderPlanRequest {
            steps: vec![step(&narrow, vec![0]), step(&wide, vec![0])],
            ..req.clone()
        };
        let flipped = self.call_plan_join_order(PlanSelector::Head, 0, &flipped_req).await?;
        assert_eq!(flipped.choice.plan, vec![0, 1]);
        assert_eq!(flipped.choice.receipt.chosen, PhysicalStrategy::JoinOrderCosted);

        // 2. Dependent join preserves parent order `[0, 1]`.
        let dep_req = JoinOrderPlanRequest {
            steps: vec![step(&wide, vec![0]), step(&narrow, vec![1])],
            ..req.clone()
        };
        let dep = self.call_plan_join_order(PlanSelector::Head, 0, &dep_req).await?;
        assert_eq!(dep.choice.plan, vec![0, 1]);

        // 3. Advance head; historical Exact(cut1) fails closed with StatisticsStale,
        //    governed right table at Exact(cut1) reports DisallowedByDisclosure,
        //    and AtLeast(cut2) succeeds at >= cut2.
        let cut2 = match self
            .submit_batch(&Batch {
                at: now(),
                retry: 2,
                guards: vec![],
                ops: vec![put(&orders, "o_extra".into())],
                alternative: None,
                within: None,
                generation_lease: None,
            })
            .await?
        {
            Decision::Applied(cut) => cut.position,
            other => return Err(format!("plan_join_order advance did not apply: {other:?}").into()),
        };
        assert!(cut2 > cut1);

        let hist = self.call_plan_join_order(PlanSelector::Exact(cut1), 0, &req).await?;
        assert_eq!(hist.cut.position, cut1);
        assert_eq!(hist.choice.plan, vec![0, 1]);
        assert_eq!(hist.choice.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert!(hist.choice.receipt.rejected.contains(&RejectedCandidate {
            strategy: PhysicalStrategy::JoinOrderCosted,
            reason: RejectionReason::StatisticsStale,
        }));

        let gov_req = JoinOrderPlanRequest {
            steps: vec![step(&wide, vec![0]), step(&governed, vec![0])],
            ..req.clone()
        };
        let gov_hist = self.call_plan_join_order(PlanSelector::Exact(cut1), 0, &gov_req).await?;
        assert_eq!(gov_hist.choice.plan, vec![0, 1]);
        assert!(gov_hist.choice.receipt.rejected.contains(&RejectedCandidate {
            strategy: PhysicalStrategy::JoinOrderCosted,
            reason: RejectionReason::DisallowedByDisclosure,
        }));

        let at_least = self.call_plan_join_order(PlanSelector::AtLeast(cut2), 5_000, &req).await?;
        assert!(at_least.cut.position >= cut2);
        assert_eq!(at_least.choice.plan, vec![1, 0]);

        // 4. Unknown enum is rejected with InvalidArgument.
        let mut bad_enum = plan_join_order_request_to_wire(
            self.target.name.clone(),
            Bytes::copy_from_slice(&self.target.id),
            self.target.writer_epoch,
            PlanSelector::Head,
            0,
            &req,
        )?;
        bad_enum.base_valid_time = 99;
        let enum_status = self.data.plan_join_order(self.request(bad_enum)).await.unwrap_err();
        assert_eq!(enum_status.code(), tonic::Code::InvalidArgument);

        // 5. Oversized 64 KiB body is refused with LimitExceeded(ReadRequestBytes).
        let oversized = wire::PlanJoinOrderRequest {
            database: "x".repeat(PLAN_JOIN_ORDER_MAX_BYTES + 1),
            database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: self.target.writer_epoch,
            ..Default::default()
        };
        let size_status = self.data.plan_join_order(self.request(oversized)).await.unwrap_err();
        let size_refusal = rtdb_adapter_api::status::decode_refusal(&size_status)?
            .ok_or_else(|| format!("expected typed refusal, got {size_status:?}"))?;
        assert_eq!(size_refusal.effect(), Effect::NotApplied);
        assert!(matches!(
            size_refusal.reason,
            Some(Reason::LimitExceeded(limit))
                if limit.kind() == LimitKind::ReadRequestBytes
                    && limit.limit == Some(PLAN_JOIN_ORDER_MAX_BYTES as u64)
        ));

        Ok(())
    }

    async fn call_plan_join_order(
        &mut self,
        selector: PlanSelector,
        wait_millis: u32,
        plan_request: &JoinOrderPlanRequest,
    ) -> Result<rtdb_adapter_api::typed::planning::DecodedPlanJoinOrderAnswer> {
        let body = plan_join_order_request_to_wire(
            self.target.name.clone(),
            Bytes::copy_from_slice(&self.target.id),
            self.target.writer_epoch,
            selector,
            wait_millis,
            plan_request,
        )?;
        let mut request = self.request(body);
        if !request.metadata().contains_key("x-rtdb-require") {
            request.metadata_mut().insert(
                "x-rtdb-require",
                PLAN_JOIN_ORDER_FEATURE.parse()?,
            );
        }
        let reply = self.data.plan_join_order(request).await?.into_inner();
        assert_eq!(reply.database_id.as_ref(), self.target.id);
        match reply.outcome {
            Some(wire::plan_join_order_reply::Outcome::Plan(answer)) => {
                Ok(plan_join_order_answer_from_wire(plan_request, &answer)?)
            }
            Some(wire::plan_join_order_reply::Outcome::Refusal(refusal)) => {
                Err(format!("plan_join_order refused: {refusal:?}").into())
            }
            None => Err("plan_join_order returned empty outcome".into()),
        }
    }
}
