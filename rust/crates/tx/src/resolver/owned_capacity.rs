use std::{collections::BTreeSet, num::NonZeroUsize};

use rtdb_types::{EntityId, OwnedRelation};
use rtdb_fold::{OwnedSchema, WorldShadow};

use super::{
    owned_unique::{MAX_KEY_BYTES, occupancy_value_at, unique_id},
    positioned_control::{ControlCell, control_record},
    replay_constraints::{ConstraintMember, ConstraintMembers},
    *,
};

use crate::hosted_control::ReplayConstraintKind;

mod protected_membership;
mod sample_membership;
use protected_membership::{PROTECTED_MEMBERSHIP, ProtectedProjection};
pub(super) use sample_membership::{SAMPLE_MEMBERSHIP, SamplePopulation, SampleProjection};

const RULE: &str = "!rule";
const MAX_RULES: usize = 16;
const MAX_PREDICATES: usize = 4;
const MAX_PREDICATE_BYTES: usize = 2052;

#[derive(Default)]
pub(super) struct OwnedCapacityChanges {
    relations: BTreeMap<OwnedRelation, Option<TouchedRule>>,
    reservations: Vec<Arc<MemoryReservation>>,
}

struct TouchedRule {
    policy: CapacityPolicy,
    declarations: Vec<RuleDeclaration>,
    ids: BTreeSet<EntityId>,
    writes: i64,
}

struct RuleDeclaration {
    column: String,
    when: Vec<u8>,
    previous_cap: Option<i64>,
}

impl RuleDeclaration {
    fn matches(&self, rule: &CapacityRule) -> bool {
        rule.identity() == (self.column.as_str(), self.when.as_slice())
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct CapacityRule {
    column: String,
    prefix_bytes: Option<NonZeroUsize>,
    pub(super) cap: i64,
    pub(super) when: Vec<u8>,
}

impl CapacityRule {
    fn new(column: String, prefix_bytes: i64, cap: i64, when: Vec<u8>) -> Result<Self> {
        let prefix_bytes = usize::try_from(prefix_bytes)
            .ok()
            .filter(|n| *n <= MAX_KEY_BYTES)
            .ok_or_else(invalid_rule)?;
        if !valid_column(&column) || cap <= 0 {
            return Err(invalid_rule());
        }
        predicates(&when)?;
        Ok(Self {
            column,
            prefix_bytes: NonZeroUsize::new(prefix_bytes),
            cap,
            when,
        })
    }

    fn value(&self) -> Value {
        Value::Struct(StructFields::from([
            ("column".into(), Value::Utf8(self.column.clone())),
            (
                "prefix_bytes".into(),
                Value::I64(self.prefix_bytes.map_or(0, NonZeroUsize::get) as i64),
            ),
            ("cap".into(), Value::I64(self.cap)),
            ("when".into(), Value::Binary(self.when.clone())),
        ]))
    }

    pub(super) fn matches_prefix_assertion(&self, column: &str, prefix: &[u8]) -> bool {
        self.column == column && self.when.is_empty() && self.bucket(prefix) == Some(prefix)
    }

    fn bucket<'a>(&self, key: &'a [u8]) -> Option<&'a [u8]> {
        if key.len() > MAX_KEY_BYTES {
            return None;
        }
        key.get(..self.prefix_bytes.map_or(key.len(), NonZeroUsize::get))
    }

    fn bucket_id(&self, key: &[u8]) -> EntityId {
        let mut bytes = Vec::with_capacity(3 + self.column.len() + self.when.len() + key.len());
        bytes.push(self.column.len() as u8);
        bytes.extend_from_slice(self.column.as_bytes());
        bytes.extend_from_slice(&(self.when.len() as u16).to_be_bytes());
        bytes.extend_from_slice(&self.when);
        bytes.extend_from_slice(key);
        unique_id(&bytes)
    }

    fn identity(&self) -> (&str, &[u8]) {
        (&self.column, &self.when)
    }

    pub(super) fn admits(&self, schema: &rtdb_fold::OwnedSchema) -> Result<bool> {
        Ok(
            schema.path_column_type(&self.column) == Some(ScalarType::Binary)
                && predicates(&self.when)?
                    .into_iter()
                    .all(|(column, _)| schema.path_column_type(column) == Some(ScalarType::Binary)),
        )
    }

    pub(super) fn columns<'a>(&'a self, qualifiers: &[(&'a str, &[u8])]) -> Vec<&'a str> {
        std::iter::once(self.column.as_str())
            .chain(
                qualifiers
                    .iter()
                    .map(|(name, _)| *name)
                    .filter(|&name| name != self.column.as_str()),
            )
            .collect()
    }

    pub(super) fn key(
        &self, qualifiers: &[(&str, &[u8])], mut value: impl FnMut(&str) -> Result<Value>,
    ) -> Result<Option<Vec<u8>>> {
        for &(column, expected) in qualifiers {
            if !matches_predicate(&value(column)?, expected)? {
                return Ok(None);
            }
        }
        let Value::Binary(mut key) = value(&self.column)? else {
            return Err(invalid_key());
        };
        let length = self.bucket(&key).ok_or_else(invalid_key)?.len();
        key.truncate(length);
        Ok(Some(key))
    }

    pub(super) fn borrowed_key<'a>(
        &self, qualifiers: &[(&str, &[u8])], binary: impl Fn(&str) -> Result<Option<&'a [u8]>>,
    ) -> Result<Option<&'a [u8]>> {
        for &(column, expected) in qualifiers {
            if binary(column)? != Some(expected) { return Ok(None); }
        }
        let key = binary(&self.column)?.ok_or_else(invalid_key)?;
        self.bucket(key).map(Some).ok_or_else(invalid_key)
    }

    fn decode(value: &Value) -> Option<Self> {
        let Value::Struct(rule) = value else {
            return None;
        };
        let (
            Some(Value::Utf8(column)),
            Some(Value::I64(prefix_bytes)),
            Some(Value::I64(cap)),
            Some(Value::Binary(when)),
        ) = (
            rule.get("column"),
            rule.get("prefix_bytes"),
            rule.get("cap"),
            rule.get("when"),
        )
        else {
            return None;
        };
        if rule.len() != 4 {
            return None;
        }
        Self::new(column.clone(), *prefix_bytes, *cap, when.clone()).ok()
    }
}

fn valid_column(column: &str) -> bool {
    !column.is_empty() && column.len() <= 96 && !column.starts_with('_')
}

pub(super) fn predicates(mut encoded: &[u8]) -> Result<Vec<(&str, &[u8])>> {
    let mut result = Vec::new();
    while let Some((&name_len, body)) = encoded.split_first() {
        let (name, body) = body
            .split_at_checked(usize::from(name_len))
            .ok_or_else(invalid_rule)?;
        let name = std::str::from_utf8(name).map_err(|_| invalid_rule())?;
        let (value_len, body) = body.split_first_chunk::<2>().ok_or_else(invalid_rule)?;
        let (value, tail) = body
            .split_at_checked(usize::from(u16::from_be_bytes(*value_len)))
            .ok_or_else(invalid_rule)?;
        if result.len() >= MAX_PREDICATES
            || !valid_column(name)
            || !(1..=MAX_PREDICATE_BYTES).contains(&value.len())
            || result.last().is_some_and(|&(prior, _)| prior >= name)
        {
            return Err(invalid_rule());
        }
        result.push((name, value));
        encoded = tail;
    }
    Ok(result)
}

fn matches_predicate(value: &Value, expected: &[u8]) -> Result<bool> {
    match value {
        Value::Binary(bytes) => Ok(bytes.as_slice() == expected),
        Value::Null | Value::Undefined => Ok(false),
        _ => Err(invalid_key()),
    }
}

fn shadow_charges(row: &StructFields<Value>, qualifiers: &[(&str, &[u8])]) -> Result<bool> {
    if WorldShadow::is_tombstone(row) {
        return Ok(false);
    }
    for &(column, expected) in qualifiers {
        if !matches_predicate(row.get(column).unwrap_or(&Value::Undefined), expected)? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(Clone, Default)]
pub(super) struct CapacityPolicy {
    pub(super) rules: Vec<CapacityRule>,
    pub(super) through_events: i64,
    positioned_rules: Option<ArrayRef>,
}

impl CapacityPolicy {
    fn document(&self) -> StructFields<Value> {
        StructFields::from([
            ("_id".into(), Value::Utf8(RULE.into())),
            (
                "policy".into(),
                Value::Struct(StructFields::from([
                    (
                        "rules".into(),
                        Value::list(self.rules.iter().map(CapacityRule::value).collect()),
                    ),
                    ("through_events".into(), Value::I64(self.through_events)),
                ])),
            ),
        ])
    }

    fn decode(value: Value) -> Option<Self> {
        let Value::Struct(policy) = value else {
            return None;
        };
        let (Some(Value::List(rules)), Some(Value::I64(through_events))) =
            (policy.get("rules"), policy.get("through_events"))
        else {
            return None;
        };
        if policy.len() != 2 || !(1..=MAX_RULES).contains(&rules.len()) || *through_events < 0 {
            return None;
        }
        let rules = rules
            .iter()
            .map(|value| CapacityRule::decode(value.as_ref()))
            .collect::<Option<Vec<_>>>()?;
        if rules
            .windows(2)
            .any(|pair| pair[0].identity() >= pair[1].identity())
        {
            return None;
        }
        Some(Self {
            rules,
            through_events: *through_events,
            positioned_rules: None,
        })
    }

    pub(super) fn retained_bytes(&self) -> usize {
        1024 + self
            .rules
            .iter()
            .map(|rule| 256 + rule.when.capacity())
            .sum::<usize>()
    }
}

fn canonical_rules(batch: &RecordBatch) -> Option<ArrayRef> {
    use arrow_array::{ListArray, StructArray};
    use arrow_schema::Field;

    let policy = batch.column_by_name("policy")?.as_any().downcast_ref::<StructArray>()?;
    let rules = policy.column_by_name("rules")?;
    let rules_field = policy.fields().iter().find(|field| field.name() == "rules")?;
    let list = rules.as_any().downcast_ref::<ListArray>()?;
    let DataType::List(item) = rules_field.data_type() else { return None; };
    let expected = Field::new("$data$", DataType::Struct(vec![
        Field::new("column", DataType::Utf8, false),
        Field::new("prefix_bytes", DataType::Int64, false),
        Field::new("cap", DataType::Int64, false),
        Field::new("when", DataType::Binary, false),
    ].into()), false);
    if !rules_field.metadata().is_empty() || item.as_ref() != &expected || policy.is_null(0) || list.is_null(0) {
        return None;
    }
    let items = list.value(0);
    let items = items.as_struct();
    (items.null_count() == 0 && items.columns().iter().all(|column| column.null_count() == 0))
        .then(|| rules.slice(0, 1))
}

fn capacity_frontier_document(
    memory: &Arc<MemoryBudget>, id: &EntityId, rules: &ArrayRef, through: i64,
) -> Result<ArrayRef> {
    let policy = control_record(memory, &[
        ("rules", ControlCell::Funded(rules)),
        ("through_events", ControlCell::Value(Value::I64(through))),
    ])?;
    control_record(memory, &[
        ("_id", ControlCell::Value(id.as_value())),
        ("policy", ControlCell::Funded(&policy)),
    ])
}

#[derive(Default)]
struct Delta {
    releases: i64,
    claims: i64,
}

/// The hosted FactStore period layout uses its complete owned valid-time
/// membership. Ordinary capacity paths still use their installed counters.
pub(super) const PERIOD_MEMBERSHIP: &str = "period_membership";

pub(super) fn count_bound_exceeded() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.owned/count-bound-exceeded",
        "The final owned population exceeds its transaction bound",
    )
}

pub(super) struct CapacityCondition<'a> {
    pub(super) relation: &'a OwnedRelation,
    pub(super) column: &'a str,
    pub(super) prefix: &'a [u8],
    pub(super) at_most: i64,
}

pub(super) fn capacity_conditions(operations: &[Operation]) -> impl Iterator<Item = CapacityCondition<'_>> {
    operations.iter().filter_map(capacity_condition)
}

fn capacity_condition(operation: &Operation) -> Option<CapacityCondition<'_>> {
    match operation {
        Operation::Public(TxOp::OwnedCheckCapacity {
            relation,
            column,
            prefix,
            at_most,
        }) => Some(CapacityCondition {
            relation,
            column,
            prefix,
            at_most: *at_most,
        }),
        _ => None,
    }
}

pub(super) async fn period_population(
    context: Arc<QueryContext>,
    owner: &str,
    relation: &OwnedRelation,
    ordered: Timestamp,
    masked: &BTreeSet<EntityId>,
) -> Result<i64> {
    let mut count = 0i64;
    if let Some(mut cursor) = rtdb_query::open_owned_root_projection(
        Arc::clone(&context), owner, relation, ordered, &["_id"],
    ).await? {
        while let Some(batch) = cursor.next_batch().await? {
            let rows = batch.batch();
            for row in 0..rows.num_rows() {
                context.check_cancelled_at(row)?;
                let id = occupancy_value_at(&context.memory, rows, row, "_id", uncovered)?.owned_entity_id()?;
                if !masked.contains(&id) {
                    count = count.checked_add(1).ok_or_else(overflow)?;
                }
            }
        }
    }
    Ok(count)
}

impl OpenTransaction<'_> {
    pub(super) async fn require_noncharging_world_write(
        &self, owner: &str, root: &OwnedRelation, schema: &OwnedSchema, rows: &[StructFields<Value>],
    ) -> Result<()> {
        self.require_noncharging_world_rows(owner, root, schema, rows.iter().all(WorldShadow::is_tombstone),
            rows.len(), |row, qualifiers| shadow_charges(&rows[row], qualifiers)).await
    }

    pub(super) async fn require_noncharging_world_rows(
        &self, owner: &str, root: &OwnedRelation, schema: &OwnedSchema, all_deleted: bool, rows: usize,
        charges: impl Fn(usize, &[(&str, &[u8])]) -> Result<bool>,
    ) -> Result<()> {
        // A shadow outside every current bucket can only release occupancy,
        // regardless of whether it displaces an archived or local fact.
        if all_deleted {
            return Ok(());
        }
        let base = self.buffer.base_snapshot();
        let stored;
        let policy = match self.capacity_changes.relations.get(root).and_then(Option::as_ref) {
            Some(touched) => &touched.policy,
            None => {
                stored = self.capacity_policy(base.clone(), owner, root).await?;
                &stored
            }
        };
        if !policy.rules.is_empty() && base.relation_event_frontier(&root.table(owner))? != policy.through_events {
            return Err(uncovered());
        }
        for rule in &policy.rules {
            if !rule.admits(schema)? {
                return Err(uncovered());
            }
            let qualifiers = predicates(&rule.when)?;
            for row in 0..rows {
                self.context.check_cancelled()?;
                if charges(row, &qualifiers)? {
                    return Err(Anomaly::incorrect(
                        "rtdb.owned/world-capacity-uncovered",
                        "The world charge requires inherited capacity accounting",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) async fn hosted_capacity_writer(&self) -> Result<Timestamp> {
        let unavailable = || Anomaly::new(
            AnomalyCategory::Forbidden,
            "rtdb.hosted/control-scope",
            "Hosted capacity declarations require the installed placed writer",
        );
        if self.context.owned_witness_scope.is_none() || !self.options.user.as_deref()
            .is_some_and(|user| self.context.authorization.is_hosted_control_owner(user))
        {
            return Err(unavailable());
        }
        if self.options.system_time.is_some() {
            return Err(Anomaly::incorrect(
                "rtdb.owned/supplied-system-time",
                "Hosted capacity publication takes the resolver's system time",
            ));
        }
        let context = self.context.query_context(
            self.buffer.base_snapshot(), self.tx_key().system_time, &self.options.default_tz, self.trace_parent,
        )?;
        let point = rtdb_query::read_hosted_control_point(
            context, TableRef::new("public", "bj_installation"), &EntityId::String("authority".into()), false,
        ).await?;
        point.row.map(|(_, at)| at).ok_or_else(unavailable)
    }

    pub(super) async fn stage_hosted_capacity_declarations(
        &mut self, mut cursor: QueryCursor, writer: Timestamp,
    ) -> Result<()> {
        let mut remaining = MAX_RULES;
        let ordered = self.tx_key().system_time;
        while let Some(batch) = cursor.next_batch().await? {
            let batch = batch.batch();
            remaining = remaining.checked_sub(batch.num_rows()).ok_or_else(invalid_rule)?;
            let documents = super::mutation_column(batch, "doc")?;
            let from = super::mutation_column(batch, "_valid_from")?;
            let to = super::mutation_column(batch, "_valid_to")?;
            for row in 0..batch.num_rows() {
                self.context.check_cancelled()?;
                let Value::Struct(document) = documents.read(row)? else { return Err(invalid_rule()); };
                let (relation, column, cap, when, expected) = hosted_capacity_declaration(&document)?;
                if from.time(row, ordered)? != ordered || to.time(row, Timestamp::MAX)? != Timestamp::MAX {
                    return Err(invalid_rule());
                }
                if expected != writer {
                    return Err(Anomaly::new(
                        AnomalyCategory::Conflict,
                        "rtdb.hosted/stale-control",
                        "The observed installation writer changed before capacity publication",
                    ));
                }
                self.declare_owned_capacity(&relation, column, 0, cap, when).await?;
            }
        }
        if remaining == MAX_RULES {
            return Err(invalid_rule());
        }
        Ok(())
    }

    pub(super) async fn check_capacity_source(
        &self,
        operations: &[Operation],
        proposal_overlay: Option<rtdb_types::Iid>,
        signed_root: bool,
    ) -> Result<()> {
        if capacity_conditions(operations).next().is_none() {
            return Ok(());
        }
        let has_deadline = operations
            .iter()
            .any(|op| matches!(op, Operation::Public(TxOp::OwnedDeadline { .. })));
        let base = self.buffer.base_snapshot();
        for operation in operations {
            let Some(CapacityCondition { relation, column, prefix, at_most }) =
                capacity_condition(operation)
            else {
                continue;
            };
            let world = relation.world();
            if (at_most < 0 && (!signed_root || world.is_some()))
                || world.is_some_and(|world| Some(world) != proposal_overlay)
                || relation.is_world_catalog()
                || !has_deadline
            {
                return Err(Anomaly::incorrect(
                    "rtdb.owned/count-bound",
                    "Expected a count bound on a declared Root or held Proposal prefix with a deadline",
                ));
            }
            let root = relation.root_relation();
            let root = root.as_ref().unwrap_or(relation);
            if matches!(column, PERIOD_MEMBERSHIP | SAMPLE_MEMBERSHIP | PROTECTED_MEMBERSHIP) {
                let owner = self.options.user.as_deref().ok_or_else(no_owned_principal)?;
                if !root.is_root_data() || !root.name().starts_with("fact_")
                    || !self.context.authorization.is_hosted_control_owner(owner)
                    || self.context.owned_witness_scope.is_none()
                    || !operations.iter().any(|op| matches!(op, Operation::Public(TxOp::HostedControl(control))
                        if control.is_check() && control.name() == "bj_installation" && control.expected().is_some()
                            && matches!(control.id(), EntityId::String(id) if id == "authority"))
                    )
                {
                    return Err(count_bound_uncovered());
                }
                let (schema, _) = self.read_owned_schema(owner, root).await?
                    .ok_or_else(uncovered)?;
                if column == PROTECTED_MEMBERSHIP {
                    if world.is_some() || !schema.has_acceptance_validity() {
                        return Err(uncovered());
                    }
                    match ProtectedProjection::decode(prefix)? {
                        ProtectedProjection::Rows(_) => {
                            let carriers = OwnedRelation::new(rtdb_types::ROOT_ROW_CARRIERS)?;
                            if schema.path_column_type("membership_until") != Some(ScalarType::Binary)
                                || !self.read_owned_schema(owner, &carriers).await?
                                    .is_some_and(|(schema, _)| schema.is_opaque_root_carrier())
                            {
                                return Err(uncovered());
                            }
                        }
                        ProtectedProjection::SharedUnit { .. } => {
                            let carriers = OwnedRelation::new(rtdb_types::SHARED_COLUMN_CARRIERS)?;
                            if !self.read_owned_schema(owner, &carriers).await?
                                .is_some_and(|(schema, _)| schema.is_opaque_root_carrier())
                            {
                                return Err(uncovered());
                            }
                        }
                    }
                } else if schema.has_opaque_columns() {
                    return Err(uncovered());
                } else if column == PERIOD_MEMBERSHIP {
                    if !prefix.is_empty() || !schema.requires_bounded_period() { return Err(uncovered()); }
                } else {
                    let sample = SampleProjection::decode(prefix)?;
                    if schema.lifetime_micros().is_some() || !schema.has_acceptance_validity()
                        || sample.fields.iter().any(|name| schema.path_column_type(name) != Some(ScalarType::Binary))
                    {
                        return Err(uncovered());
                    }
                    sample.require_suffix(root, operations, signed_root)?;
                }
            } else {
                self.declared_prefix_count(base.clone(), root, column, prefix).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn check_final_constraints(&self, operations: &[Operation]) -> Result<()> {
        if let Some(archive) = self.context.world_constraints.as_deref() {
            self.check_world_constraints(operations, archive).await?;
        } else if capacity_conditions(operations).any(|condition| condition.relation.world().is_some()) {
            return Err(count_bound_uncovered());
        }
        if !capacity_conditions(operations).any(|condition| condition.relation.world().is_none()) {
            return Ok(());
        }
        let snapshot = self.snapshot()?;
        for operation in operations {
            let Some(CapacityCondition { relation, column, prefix, at_most }) =
                capacity_condition(operation)
            else {
                continue;
            };
            if relation.world().is_some() { continue; }
            let count = if matches!(column, PERIOD_MEMBERSHIP | SAMPLE_MEMBERSHIP | PROTECTED_MEMBERSHIP) {
                let owner = self.options.user.as_deref().ok_or_else(no_owned_principal)?;
                let ordered = self.tx_key().system_time;
                let context = self.context.query_context(
                    snapshot.clone(), ordered, &self.options.default_tz, self.trace_parent,
                )?;
                if column == PERIOD_MEMBERSHIP {
                    period_population(context, owner, relation, ordered, &BTreeSet::new()).await?
                } else if column == PROTECTED_MEMBERSHIP {
                    ProtectedProjection::decode(prefix)?.count(context, owner, relation, ordered).await?
                } else {
                    let projection = SampleProjection::decode(prefix)?;
                    let mut population = SamplePopulation::default();
                    population.collect(Arc::clone(&context), owner, relation, ordered, &projection).await?;
                    population.count(&context)?
                }
            } else {
                self.declared_prefix_count(snapshot.clone(), relation, column, prefix).await?
            };
            if count > at_most {
                return Err(count_bound_exceeded());
            }
        }
        Ok(())
    }

    async fn declared_prefix_count(
        &self,
        snapshot: Snapshot,
        relation: &OwnedRelation,
        column: &str,
        prefix: &[u8],
    ) -> Result<i64> {
        let owner = self
            .options
            .user
            .as_deref()
            .filter(|owner| !owner.is_empty())
            .ok_or_else(no_owned_principal)?;
        if !snapshot.contains_table(&relation.capacity_table(owner)) {
            return Err(Anomaly::incorrect(
                "rtdb.owned/count-bound",
                "The count bound requires a previously declared capacity rule",
            ));
        }
        let policy = self
            .capacity_policy_with(snapshot.clone(), owner, relation, count_bound_uncovered, false)
            .await?;
        let rule = policy.rules.iter().find(|rule| {
            rule.column == column && rule.when.is_empty() && rule.bucket(prefix) == Some(prefix)
        });
        let Some(rule) = rule else {
            return Err(Anomaly::incorrect(
                "rtdb.owned/count-bound",
                "The count interval must identify one declared Binary partition",
            ));
        };
        if snapshot.relation_event_frontier(&relation.table(owner))? != policy.through_events {
            return Err(count_bound_uncovered());
        }
        let _key = self.context.memory.reserve(prefix.len() * 4 + 512)?;
        match self
            .capacity_cell_with(snapshot, owner, relation, &rule.bucket_id(prefix), "count", count_bound_uncovered)
            .await?
        {
            None => Ok(0),
            Some(Value::I64(count)) if (1..=rule.cap).contains(&count) => Ok(count),
            Some(_) => Err(count_bound_uncovered()),
        }
    }

    pub(super) async fn declare_owned_capacity(
        &mut self,
        relation: &OwnedRelation,
        column: &str,
        prefix_bytes: i64,
        cap: i64,
        when: &[u8],
    ) -> Result<()> {
        OwnedRelation::new(relation.name())?;
        if !relation.is_root_data() {
            return Err(invalid_rule());
        }
        let owner = self
            .options
            .user
            .as_deref()
            .filter(|owner| !owner.is_empty())
            .ok_or_else(no_owned_principal)?;
        let rule = CapacityRule::new(column.into(), prefix_bytes, cap, when.to_vec())?;
        let target = relation.table(owner);
        let base = self.buffer.base_snapshot();
        let base_frontier = base.relation_event_frontier(&target)?;
        let snapshot = self.snapshot()?;
        let frontier = snapshot.relation_event_frontier(&target)?;
        let mut policy = match self
            .capacity_changes
            .relations
            .get(relation)
            .and_then(Option::as_ref)
        {
            Some(touched) => touched.policy.clone(),
            None => self.capacity_policy(base, owner, relation).await?,
        };
        if !policy.rules.is_empty() && policy.through_events != base_frontier {
            return Err(uncovered());
        }
        let (index, previous_cap) = match policy
            .rules
            .binary_search_by(|prior| prior.identity().cmp(&rule.identity()))
        {
            Ok(index) if policy.rules[index] == rule => {
                return Ok(());
            }
            Ok(index) if policy.rules[index].prefix_bytes == rule.prefix_bytes => {
                (index, Some(policy.rules[index].cap))
            }
            Ok(_) => {
                return Err(Anomaly::new(
                    AnomalyCategory::Conflict,
                    "rtdb.owned/capacity-exists",
                    "A declared capacity projection retains its prefix width",
                ));
            }
            Err(index) => (index, None),
        };
        let schema = self.read_owned_schema(owner, relation).await?;
        if let Some((schema, _)) = &schema
            && (schema.lifetime_micros().is_some() || !rule.admits(schema)?)
        {
            return Err(invalid_rule());
        }
        // Existing caps already require acceptance-valid mutations. Otherwise
        // the immutable relation declaration must rule out scheduled changes.
        if policy.rules.is_empty()
            && (frontier != 0 || !snapshot.trie_entries(&target).is_empty())
            && !schema
                .as_ref()
                .is_some_and(|(schema, _)| schema.has_acceptance_validity())
        {
            return Err(Anomaly::incorrect(
                "rtdb.owned/capacity-bootstrap",
                "A populated relation needs acceptance validity to declare its first capacity rule",
            ));
        }
        if previous_cap.is_none() && policy.rules.len() >= MAX_RULES {
            return Err(invalid_rule());
        }
        let declaration = RuleDeclaration {
            column: rule.column.clone(),
            when: rule.when.clone(),
            previous_cap,
        };
        if previous_cap.is_some() {
            policy.rules[index] = rule;
        } else {
            policy.rules.insert(index, rule);
        }
        policy.through_events = base_frontier;
        policy.positioned_rules = None;
        let bytes = policy.retained_bytes()
            + declaration.column.capacity() + declaration.when.capacity() + 128;
        self.capacity_changes
            .reservations
            .push(self.context.memory.reserve(bytes)?);
        let writes = frontier
            .checked_sub(base_frontier)
            .filter(|writes| *writes >= 0)
            .ok_or_else(uncovered)?;
        let slot = self
            .capacity_changes
            .relations
            .entry(relation.clone())
            .or_default();
        if let Some(touched) = slot {
            if touched.writes != writes {
                return Err(uncovered());
            }
            if touched.declarations.iter().any(|prior| prior.matches(&policy.rules[index])) {
                return Err(Anomaly::incorrect(
                    "rtdb.owned/capacity-repeat",
                    "An owned capacity projection can change once per transaction",
                ));
            }
            touched.policy = policy;
            touched.declarations.push(declaration);
        } else {
            *slot = Some(TouchedRule {
                policy,
                declarations: vec![declaration],
                ids: BTreeSet::new(),
                writes,
            });
        }
        Ok(())
    }

    pub(super) fn has_staged_capacity(&self, relation: &OwnedRelation) -> bool {
        self.capacity_changes
            .relations
            .get(relation)
            .is_some_and(Option::is_some)
    }

    pub(super) async fn track_capacity_mutation(
        &mut self,
        owner: &str,
        relation: &OwnedRelation,
        id: &EntityId,
        valid: Interval,
    ) -> Result<()> {
        if relation.world().is_some() {
            return Ok(());
        }
        if !self.capacity_changes.relations.contains_key(relation) {
            let snapshot = self.buffer.base_snapshot();
            let policy = self.capacity_policy_with(snapshot, owner, relation, uncovered, true).await?;
            self.capacity_changes
                .reservations
                .push(self.context.memory.reserve(policy.retained_bytes())?);
            let rule = (!policy.rules.is_empty()).then_some(TouchedRule {
                policy,
                declarations: Vec::new(),
                ids: BTreeSet::new(),
                writes: 0,
            });
            self.capacity_changes
                .relations
                .insert(relation.clone(), rule);
        }
        let valid_at = self.owned_constraint_present();
        let Some(touched) = self
            .capacity_changes
            .relations
            .get_mut(relation)
            .and_then(Option::as_mut)
        else {
            return Ok(());
        };
        if valid.lower() != valid_at || valid.upper() != Timestamp::MAX {
            return Err(Anomaly::incorrect(
                "rtdb.owned/capacity-valid-time",
                "Capacity writes require validity from ordered present without an end",
            ));
        }
        touched.writes = touched.writes.checked_add(1).ok_or_else(overflow)?;
        if !touched.ids.contains(id) {
            let bytes = id
                .as_value()
                .retained_bytes()?
                .checked_add(1024)
                .ok_or_else(overflow)?;
            self.capacity_changes
                .reservations
                .push(self.context.memory.reserve(bytes)?);
            touched.ids.insert(id.clone());
        }
        Ok(())
    }

    pub(super) async fn finish_owned_capacity(&mut self) -> Result<()> {
        let changes = std::mem::take(&mut self.capacity_changes);
        if changes
            .relations
            .values()
            .flatten()
            .all(|touched| touched.writes == 0 && touched.declarations.is_empty())
        {
            return Ok(());
        }
        let owner = self
            .options
            .user
            .as_deref()
            .filter(|owner| !owner.is_empty())
            .ok_or_else(no_owned_principal)?
            .to_owned();
        let base = self.buffer.base_snapshot();
        let next = self.snapshot()?;
        for (relation, touched) in changes.relations {
            let Some(TouchedRule {
                mut policy,
                declarations,
                ids,
                writes,
            }) = touched
            else {
                continue;
            };
            if writes == 0 && declarations.is_empty() {
                continue;
            }
            let target = relation.table(&owner);
            let through = policy
                .through_events
                .checked_add(writes)
                .ok_or_else(overflow)?;
            if base.relation_event_frontier(&target)? != policy.through_events
                || next.relation_event_frontier(&target)? != through
            {
                return Err(uncovered());
            }
            let _locators = self
                .context
                .memory
                .reserve(64 + ids.len() * policy.rules.len() * 128)?;
            let capacity_iids = self.buffer.iids(&relation.capacity_table(&owner));
            let mut locators = BTreeSet::from([capacity_iids.of(&EntityId::String(RULE.into()))]);
            let mut proof = self.hosted_replay.as_ref().map(|_| ConstraintMembers::default());
            for rule in &policy.rules {
                let previous_cap = match declarations.iter().find(|declaration| declaration.matches(rule)) {
                    Some(RuleDeclaration { previous_cap: None, .. }) => {
                        let counts = self.scan_capacity_counts(&owner, &relation, rule, &next).await?;
                        let storage = relation.capacity_table(&owner);
                        for (id, (count, _charge)) in counts {
                            if !locators.insert(capacity_iids.of(&id)) {
                                return Err(uncovered());
                            }
                            if let Some(proof) = proof.as_mut() {
                                proof.insert(&id, ConstraintMember::Count(count), &self.context.memory)?;
                            }
                            self.buffer.put(storage.clone(), count_document(&id, count), Interval::ALL)?;
                        }
                        continue;
                    }
                    Some(RuleDeclaration { previous_cap: Some(cap), .. }) => {
                        if rule.cap < *cap {
                            self.scan_capacity_counts(&owner, &relation, rule, &next).await?;
                        }
                        *cap
                    }
                    None => rule.cap,
                };
                if writes != 0 {
                    self.apply_capacity_rule(
                        &owner,
                        &relation,
                        rule,
                        previous_cap,
                        &ids,
                        &base,
                        &next,
                        &mut locators,
                        proof.as_mut(),
                    )
                    .await?;
                }
            }
            if let (Some(replay), Some(proof)) = (&mut self.hosted_replay, proof) {
                replay.match_constraint(
                    &relation,
                    ReplayConstraintKind::Capacity,
                    writes,
                    through,
                    proof.finish(),
                    declarations.len(),
                )?;
            }
            policy.through_events = through;
            let table = relation.capacity_table(&owner);
            let id = EntityId::String(RULE.into());
            let iid = self.buffer.iids(&table).of(&id);
            if !(declarations.is_empty() && policy.positioned_rules.as_ref().is_some_and(|rules| {
                capacity_frontier_document(&self.context.memory, &id, rules, through)
                    .is_ok_and(|document| self.try_stage_control_put(&table, iid, Interval::ALL, document))
            })) {
                self.buffer.put(table, policy.document(), Interval::ALL)?;
            }
        }
        Ok(())
    }

    async fn scan_capacity_counts(
        &self,
        owner: &str,
        relation: &OwnedRelation,
        rule: &CapacityRule,
        snapshot: &Snapshot,
    ) -> Result<BTreeMap<EntityId, (i64, Arc<MemoryReservation>)>> {
        let qualifiers = predicates(&rule.when)?;
        let columns = rule.columns(&qualifiers);
        let context = self
            .context
            .query_context(
                snapshot.clone(),
                self.tx_key().system_time,
                &self.options.default_tz,
                self.trace_parent,
            )?
            .with_accelerators(Arc::from([]));
        let Some(mut rows) = rtdb_query::open_owned_root_projection(
            context,
            owner,
            relation,
            self.owned_constraint_present(),
            &columns,
        )
        .await?
        else {
            return Ok(BTreeMap::new());
        };
        let mut counts = BTreeMap::new();
        while let Some(rows) = rows.next_batch().await? {
            let rows = rows.batch();
            for row in 0..rows.num_rows() {
                self.context.check_cancelled()?;
                let Some(prefix) = self.capacity_key(rows, row, rule, &qualifiers)? else {
                    continue;
                };
                let id = rule.bucket_id(&prefix);
                let count = match counts.entry(id) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let charge = self.context.memory.reserve(
                            (prefix.len() + rule.column.len() + rule.when.len()) * 4 + 512,
                        )?;
                        entry.insert((0i64, charge))
                    }
                };
                if count.0 == rule.cap {
                    return Err(Anomaly::new(
                        AnomalyCategory::Conflict,
                        "rtdb.owned/capacity-already-exceeded",
                        "An owned prefix already exceeds its declared capacity",
                    ));
                }
                count.0 += 1;
            }
        }
        Ok(counts)
    }

    async fn apply_capacity_rule(
        &mut self,
        owner: &str,
        relation: &OwnedRelation,
        rule: &CapacityRule,
        previous_cap: i64,
        ids: &BTreeSet<EntityId>,
        base: &Snapshot,
        next: &Snapshot,
        locators: &mut BTreeSet<rtdb_types::Iid>,
        mut proof: Option<&mut ConstraintMembers>,
    ) -> Result<()> {
        let qualifiers = predicates(&rule.when)?;
        let columns = rule.columns(&qualifiers);
        let valid = Interval::at(self.owned_constraint_present())?;
        let mut deltas = BTreeMap::<EntityId, Delta>::new();
        let mut allocations = Vec::new();
        for id in ids {
            for (snapshot, final_state) in [(base, false), (next, true)] {
                let context = self.context.query_context(
                    snapshot.clone(),
                    self.tx_key().system_time,
                    &self.options.default_tz,
                    self.trace_parent,
                )?;
                let cursor = rtdb_query::open_owned_point(
                    context,
                    owner,
                    relation,
                    id,
                    Some(valid),
                    Some(&columns),
                )
                .await?;
                let Some(row) = self.read_occupancy_row(cursor, id, uncovered).await? else {
                    continue;
                };
                let Some(prefix) = self.capacity_key(row.batch(), 0, rule, &qualifiers)? else {
                    continue;
                };
                allocations.push(
                    self.context
                        .memory
                        .reserve((prefix.len() + rule.column.len() + rule.when.len()) * 4 + 512)?,
                );
                let delta = deltas.entry(rule.bucket_id(&prefix)).or_default();
                let count = if final_state {
                    &mut delta.claims
                } else {
                    &mut delta.releases
                };
                *count = count.checked_add(1).ok_or_else(overflow)?;
            }
        }
        let storage = relation.capacity_table(owner);
        let storage_iids = self.buffer.iids(&storage);
        for (id, delta) in deltas {
            self.context.check_cancelled()?;
            if !locators.insert(storage_iids.of(&id)) {
                return Err(uncovered());
            }
            let count = match self
                .capacity_cell(base.clone(), owner, relation, &id, "count")
                .await?
            {
                None => 0,
                Some(Value::I64(count)) if (1..=previous_cap).contains(&count) => count,
                Some(_) => return Err(uncovered()),
            };
            if delta.releases > count {
                return Err(uncovered());
            }
            let final_count = (count - delta.releases)
                .checked_add(delta.claims)
                .ok_or_else(overflow)?;
            if final_count > rule.cap {
                return Err(Anomaly::new(
                    AnomalyCategory::Conflict,
                    "rtdb.owned/capacity-exceeded",
                    "An owned prefix exceeds its capacity",
                ));
            }
            if final_count == count {
                continue;
            }
            if let Some(proof) = proof.as_deref_mut() {
                let member = if final_count == 0 {
                    ConstraintMember::Removed
                } else {
                    ConstraintMember::Count(final_count)
                };
                proof.insert(&id, member, &self.context.memory)?;
            }
            if final_count == 0 {
                self.buffer.delete(storage.clone(), &id, Interval::ALL)?;
            } else {
                self.buffer.put(
                    storage.clone(),
                    count_document(&id, final_count),
                    Interval::ALL,
                )?;
            }
        }
        Ok(())
    }

    fn capacity_key(
        &self,
        rows: &RecordBatch,
        row: usize,
        rule: &CapacityRule,
        qualifiers: &[(&str, &[u8])],
    ) -> Result<Option<Vec<u8>>> {
        rule.key(qualifiers, |column| self.read_occupancy_value_at(rows, row, column, uncovered))
    }

    pub(super) async fn check_capacity_schema(
        &self,
        snapshot: Snapshot,
        owner: &str,
        relation: &OwnedRelation,
        schema: &rtdb_fold::OwnedSchema,
    ) -> Result<()> {
        let stored;
        let policy = match self
            .capacity_changes
            .relations
            .get(relation)
            .and_then(Option::as_ref)
        {
            Some(touched) => &touched.policy,
            None => {
                stored = self.capacity_policy(snapshot, owner, relation).await?;
                &stored
            }
        };
        for rule in &policy.rules {
            if schema.lifetime_micros().is_some() || !rule.admits(schema)? {
                return Err(invalid_rule());
            }
        }
        Ok(())
    }

    pub(super) async fn capacity_policy(
        &self,
        snapshot: Snapshot,
        owner: &str,
        relation: &OwnedRelation,
    ) -> Result<CapacityPolicy> {
        self.capacity_policy_with(snapshot, owner, relation, uncovered, false).await
    }

    async fn capacity_policy_with(
        &self,
        snapshot: Snapshot,
        owner: &str,
        relation: &OwnedRelation,
        on_uncovered: fn() -> Anomaly,
        retain_rules: bool,
    ) -> Result<CapacityPolicy> {
        if !snapshot.contains_table(&relation.capacity_table(owner)) {
            return Ok(CapacityPolicy::default());
        }
        let id = EntityId::String(RULE.into());
        let row = self.capacity_row_with(snapshot, owner, relation, &id, "policy", on_uncovered)
            .await?.ok_or_else(on_uncovered)?;
        let value = self.read_occupancy_value(row.batch(), "policy", on_uncovered)?;
        let mut policy = CapacityPolicy::decode(value).ok_or_else(on_uncovered)?;
        if retain_rules {
            policy.positioned_rules = canonical_rules(row.batch());
        }
        Ok(policy)
    }

    async fn capacity_cell(
        &self,
        snapshot: Snapshot,
        owner: &str,
        relation: &OwnedRelation,
        id: &EntityId,
        column: &str,
    ) -> Result<Option<Value>> {
        self.capacity_cell_with(snapshot, owner, relation, id, column, uncovered).await
    }

    async fn capacity_cell_with(
        &self,
        snapshot: Snapshot,
        owner: &str,
        relation: &OwnedRelation,
        id: &EntityId,
        column: &str,
        on_uncovered: fn() -> Anomaly,
    ) -> Result<Option<Value>> {
        self.capacity_row_with(snapshot, owner, relation, id, column, on_uncovered)
            .await?.map(|row| self.read_occupancy_value(row.batch(), column, on_uncovered)).transpose()
    }

    async fn capacity_row_with(
        &self,
        snapshot: Snapshot,
        owner: &str,
        relation: &OwnedRelation,
        id: &EntityId,
        column: &str,
        on_uncovered: fn() -> Anomaly,
    ) -> Result<Option<OwnedBatch>> {
        let context = self.context.query_context(
            snapshot,
            self.tx_key().system_time,
            &self.options.default_tz,
            self.trace_parent,
        )?;
        let cursor =
            rtdb_query::open_owned_capacity_point(context, owner, relation, id, &[column]).await?;
        self.read_occupancy_row(cursor, id, on_uncovered).await
    }
}

fn hosted_capacity_declaration(document: &StructFields<Value>) -> Result<(OwnedRelation, &str, i64, &[u8], Timestamp)> {
    let (
        Some(Value::Utf8(id)),
        Some(Value::Utf8(relation)),
        Some(Value::Utf8(column)),
        Some(Value::I64(cap)),
        Some(Value::Binary(when)),
        Some(Value::I64(writer)),
    ) = (
        document.get("_id"), document.get("relation"), document.get("column"),
        document.get("cap"), document.get("predicate"), document.get("writer_micros"),
    ) else {
        return Err(invalid_rule());
    };
    let relation = OwnedRelation::new(relation.as_str())?;
    if document.len() != 6 || id != column || !relation.is_root_data() || *writer <= 0 {
        return Err(invalid_rule());
    }
    Ok((relation, column, *cap, when, Timestamp(*writer)))
}

fn count_document(id: &EntityId, count: i64) -> StructFields<Value> {
    StructFields::from([
        ("_id".into(), id.as_value()),
        ("count".into(), Value::I64(count)),
    ])
}

fn invalid_rule() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.owned/capacity-rule",
        "A capacity rule requires a Binary column, a whole key or bounded prefix, and a positive cap",
    )
}

pub(super) fn invalid_key() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.owned/capacity-key",
        "A capacity key must contain its declared Binary partition within 4096 bytes",
    )
}

pub(super) fn uncovered() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.owned/capacity-uncovered",
        "The owned relation cannot verify its capacity accounting",
    )
}

fn count_bound_uncovered() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.owned/count-bound-uncovered",
        "The declared prefix cannot prove its exact count at the ordered cut",
    )
}

#[cfg(test)]
mod positioned_policy_tests {
    use super::*;

    #[test]
    fn a_capacity_frontier_keeps_the_prior_rule_order_and_predicate_bytes() -> Result<()> {
        let memory = MemoryBudget::new(1 << 20);
        let mut policy = CapacityPolicy {
            rules: vec![
                CapacityRule::new("a".into(), 2, 5, vec![1, b'p', 0, 2, 0, 0xff])?,
                CapacityRule::new("b".into(), 0, 3, Vec::new())?,
            ],
            through_events: 7,
            positioned_rules: None,
        };
        let prior = Value::Struct(policy.document());
        let arrow = rtdb_columnar::build_array(&prior.logical_type(), &[prior])?;
        let arrow = rtdb_columnar::retain_array(arrow, &memory.reserve(1 << 16)?)?;
        let batch = RecordBatch::from(arrow.as_struct().clone());
        let rules = canonical_rules(&batch).expect("canonical rules");
        policy.through_events = 11;
        let id = EntityId::String(RULE.into());
        let positioned = capacity_frontier_document(&memory, &id, &rules, policy.through_events)?;
        super::super::positioned_control::assert_control_bytes(
            &memory, &OwnedRelation::new("facts")?.capacity_table("owner"), policy.document(), positioned,
            Some(count_document(&EntityId::String("counter".into()), 2)),
        )?;
        Ok(())
    }
}
