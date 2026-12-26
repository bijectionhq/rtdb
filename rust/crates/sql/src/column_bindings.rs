use std::collections::{BTreeMap, BTreeSet};

use rtdb_plan::{ColumnId, Expr, Field, Identifier, Schema, Unresolved};
use rtdb_value::error::{Anomaly, Result};

use crate::bind::error;
use crate::plan_ids::PlanIds;
use crate::scoping::{Lookup, Scoping, scoping};

#[path = "column_bindings_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_bindings_step;

pub(crate) use column_bindings_step::HiddenColumn;
use column_bindings_step::{BehindGroup, GroupedInput};

struct CorrelationScope { schema: Schema, group_input: Option<Schema>, captures: BTreeMap<ColumnId, (usize, Expr)>, visible: bool }
impl CorrelationScope {
    fn new(schema: Schema, group_input: Option<Schema>) -> Self {
        Self { schema, group_input, captures: BTreeMap::new(), visible: true }
    }
    fn from(schema: Schema) -> Self { Self { schema, group_input: None, captures: BTreeMap::new(), visible: false } }
    fn arguments(self) -> Vec<(usize, Expr)> { self.captures.into_values().collect() }
}

struct InferredGroupScope {
    source: BTreeSet<ColumnId>,
    required: BTreeSet<ColumnId>,
}

pub(crate) struct OuterVisibility(Vec<bool>);

#[derive(Default)]
pub(crate) struct ColumnBindings {
    hidden_columns: BTreeMap<ColumnId, HiddenColumn>,
    outer_scopes: Vec<CorrelationScope>,
    inferred_group_scopes: Vec<InferredGroupScope>,
}

impl ColumnBindings {
    pub(crate) fn hide(&mut self, id: ColumnId, hidden: HiddenColumn) {
        self.hidden_columns.insert(id, hidden);
    }

    pub(crate) fn hidden(&self, id: ColumnId) -> Option<HiddenColumn> {
        self.hidden_columns.get(&id).copied()
    }

    pub(crate) fn outer_depth(&self) -> usize {
        self.outer_scopes.len()
    }

    pub(crate) fn push_lateral(&mut self, schema: Schema) {
        self.outer_scopes.push(CorrelationScope::from(schema));
    }

    pub(crate) fn push_correlated(&mut self, schema: Schema, group_input: Option<Schema>) {
        self.outer_scopes.push(CorrelationScope::new(schema, group_input));
    }

    pub(crate) fn take_captures(&mut self, unavailable: &str) -> Result<Vec<(usize, Expr)>> {
        Ok(self.outer_scopes.pop().ok_or_else(|| error(unavailable))?.arguments())
    }

    pub(crate) fn show_outer_from(&mut self, start: usize) -> OuterVisibility {
        let previous = self.outer_scopes.iter().map(|scope| scope.visible).collect();
        for (index, scope) in self.outer_scopes.iter_mut().enumerate() {
            scope.visible = column_bindings_step::shows_from(index, start);
        }
        OuterVisibility(previous)
    }

    pub(crate) fn restore_outer_visibility(&mut self, previous: OuterVisibility) {
        for (scope, visible) in self.outer_scopes.iter_mut().zip(previous.0) {
            scope.visible = visible;
        }
    }

    pub(crate) fn push_inferred_group(&mut self, source: &Schema) {
        self.inferred_group_scopes.push(InferredGroupScope {
            source: source.ids(),
            required: BTreeSet::new(),
        });
    }

    pub(crate) fn take_inferred_group_demand(&mut self) -> Result<BTreeSet<ColumnId>> {
        Ok(self.inferred_group_scopes.pop().ok_or_else(|| error("Group inference scope is unavailable"))?.required)
    }

    fn record_column_demand(&mut self, id: ColumnId) {
        for scope in &mut self.inferred_group_scopes {
            if scope.source.contains(&id) {
                scope.required.insert(id);
            }
        }
    }

    /// The column `names` refers to in `schema` or a visible outer scope, or `None` when none has it.
    /// Scopes are searched from `schema` outward, and the first that has the name settles it (`scoping`):
    /// an inner column shadows every outer one, and an ambiguous or ungrouped name is an error.
    pub(crate) fn resolve_column(&mut self, names: &[Identifier], schema: &Schema, group_input: Option<&Schema>, ids: &mut PlanIds) -> Result<Option<Expr>> {
        let (lookup, field) = self.lookup(names, schema, group_input)?;
        match scoping(lookup) {
            Scoping::Resolve => {
                let field = field.ok_or_else(|| error("A found name has no column"))?;
                self.record_column_demand(field.id);
                return Ok(Some(field.expression()));
            }
            Scoping::Refuse => return Err(refusal(lookup, names)),
            Scoping::Next => {}
        }
        let mut before = self.outer_scopes.len();
        while let Some((scope, outer)) = self.next_scope(before) {
            before = scope;
            let (lookup, field) = self.lookup(names, &outer.schema, outer.group_input.as_ref())?;
            match scoping(lookup) {
                Scoping::Resolve => {
                    let field = field.ok_or_else(|| error("A found name has no column"))?;
                    return self.capture_outer(scope, &field, ids).map(Some);
                }
                Scoping::Refuse => return Err(refusal(lookup, names)),
                Scoping::Next => {}
            }
        }
        Ok(None)
    }

    /// What one scope says about `names`: `schema` holds its visible columns and `group_input` the input it groups.
    /// Internal columns are invisible in both.
    fn lookup(&self, names: &[Identifier], schema: &Schema, group_input: Option<&Schema>) -> Result<(Lookup, Option<Field>)> {
        let visible = self.named_columns(schema)?;
        Ok(match visible.lookup(names) {
            Ok(field) => (Lookup::Found, Some(field.clone())),
            Err(Unresolved::Ambiguous) => (Lookup::Ambiguous, None),
            Err(Unresolved::Missing) => (self.lookup_grouped(names, group_input), None),
        })
    }

    /// What a scope says about `names` that only its grouped input can have.
    fn lookup_grouped(&self, names: &[Identifier], group_input: Option<&Schema>) -> Lookup {
        let input = match group_input.map(|input| input.lookup(names)) {
            Some(Ok(field)) => GroupedInput::Has(self.hidden(field.id)),
            Some(Err(Unresolved::Ambiguous)) => GroupedInput::Ambiguous,
            Some(Err(Unresolved::Missing)) | None => GroupedInput::Lacks,
        };
        match column_bindings_step::behind_group(input) {
            BehindGroup::Missing => Lookup::Missing,
            BehindGroup::Ambiguous => Lookup::Ambiguous,
            BehindGroup::Ungrouped => Lookup::Ungrouped,
        }
    }

    /// The columns of `schema` that a name can find.
    fn named_columns(&self, schema: &Schema) -> Result<Schema> {
        Schema::new(schema.fields().iter().filter(|field| column_bindings_step::is_named(self.hidden(field.id))).cloned().collect())
    }

    /// The next visible scope outward from `before`, and its place.
    fn next_scope(&self, before: usize) -> Option<(usize, &CorrelationScope)> {
        let shown: Vec<_> = self.outer_scopes.iter().map(|scope| scope.visible).collect();
        let place = column_bindings_step::next_outward(&shown, before)?;
        self.outer_scopes.get(place).map(|scope| (place, scope))
    }

    fn capture_outer(&mut self, scope: usize, field: &Field, ids: &mut PlanIds) -> Result<Expr> {
        self.record_column_demand(field.id);
        let outer = self.outer_scopes.get_mut(scope).ok_or_else(|| error("Subquery correlation scope is unavailable"))?;
        let index = match outer.captures.get(&field.id) {
            Some((index, _)) => *index,
            None => {
                let index = ids.internal_parameter()?;
                ids.allocate_symbol()?;
                outer.captures.insert(field.id, (index, field.expression()));
                index
            }
        };
        Ok(Expr::Parameter { index, data_type: field.data_type.clone() })
    }

    pub(crate) fn wildcard_columns(&mut self, schema: &Schema, qualifier: Option<&str>, excludes: &BTreeSet<String>, ids: &mut PlanIds) -> Result<Vec<(Field, Expr)>> {
        let selected = wildcard_fields(schema, qualifier, excludes, &self.hidden_columns);
        if column_bindings_step::settles_wildcard(selected.len()) {
            return Ok(selected.into_iter().map(|field| {
                self.record_column_demand(field.id);
                let expr = field.expression();
                (field, expr)
            }).collect());
        }
        let mut before = self.outer_scopes.len();
        while let Some((scope, outer)) = self.next_scope(before) {
            before = scope;
            let selected = wildcard_fields(&outer.schema, qualifier, excludes, &self.hidden_columns);
            if column_bindings_step::settles_wildcard(selected.len()) { return selected.into_iter().map(|field| { let expr = self.capture_outer(scope, &field, ids)?; Ok((field, expr)) }).collect(); }
        }
        Ok(Vec::new())
    }

    pub(crate) fn wildcard_source_id(&mut self, names: &[Identifier], schema: &Schema) -> Result<Option<ColumnId>> {
        let mut id = self.source_in(schema, names)?;
        let mut before = self.outer_scopes.len();
        while id.is_none() && let Some((scope, outer)) = self.next_scope(before) {
            before = scope;
            id = self.source_in(&outer.schema, names)?;
        }
        if let Some(id) = id {
            self.record_column_demand(id);
        }
        Ok(id)
    }

    fn source_in(&self, schema: &Schema, names: &[Identifier]) -> Result<Option<ColumnId>> {
        match self.named_columns(schema)?.lookup(names) {
            Ok(field) => Ok(Some(field.id)),
            Err(Unresolved::Missing) => Ok(None),
            Err(unresolved) => Err(unresolved.into_anomaly(names)),
        }
    }
}

fn wildcard_fields(schema: &Schema, qualifier: Option<&str>, excludes: &BTreeSet<String>, hidden: &BTreeMap<ColumnId, HiddenColumn>) -> Vec<Field> {
    schema.fields().iter().filter(|field| {
        let qualified = qualifier.map(|qualifier| field.qualifier.as_ref().is_some_and(|scope| scope.alias() == qualifier));
        column_bindings_step::is_starred(hidden.contains_key(&field.id), excludes.contains(&field.name), qualified)
    }).cloned().collect()
}

/// The error of a name that a scope refuses.
fn refusal(lookup: Lookup, names: &[Identifier]) -> Anomaly {
    match lookup {
        Lookup::Ungrouped => {
            let name = names.iter().map(Identifier::normalized).collect::<Vec<_>>().join(".");
            error(format!("Column {name} must appear in GROUP BY or be used in an aggregate"))
        }
        _ => Unresolved::Ambiguous.into_anomaly(names),
    }
}
