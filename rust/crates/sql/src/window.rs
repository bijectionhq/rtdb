use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{ColumnId, Expr, Field, NamedExpr, Relation, RelationNode, Schema, SortExpr, WindowExpr, WindowFunction};
use rtdb_sql_syntax::ast;
use rtdb_value::error::{Anomaly, Result};

use crate::bind::{error, grammar_rejected, identifier, identifiers, unsupported};
use crate::expression::{ExpressionBinder, Replacements};
use crate::sql_step::{self, DerivedWindowVerdict, Direction, OrderRefusal, WindowCall, WindowKind, WindowModifiers, WindowRefusal};
use crate::subquery::ExpressionInput;

pub(crate) struct BoundWindow {
    keys: Vec<NamedExpr>,
    partition_by: Vec<ColumnId>,
    order_by: Vec<SortExpr>,
    expressions: Vec<WindowExpr>,
}

impl BoundWindow {
    pub(crate) fn try_append(&mut self, next: Self) -> std::result::Result<(), Self> {
        let same_partition = self.partition_by == next.partition_by;
        let same_order_len = self.order_by.len() == next.order_by.len();
        let all_orders_match = self.order_by.iter().zip(&next.order_by).all(|(left, right)| {
            left.descending == right.descending && left.nulls_first == right.nulls_first
        });
        let all_keys_match = self.keys.iter().zip(&next.keys).all(|(left, right)| left.expr == right.expr);
        if sql_step::window_append_compatible(same_partition, same_order_len, all_orders_match, all_keys_match) {
            self.expressions.extend(next.expressions);
            Ok(())
        } else {
            Err(next)
        }
    }

    pub(crate) fn output_schema(&self) -> Result<Schema> {
        Schema::new(
            self.keys
                .iter()
                .map(|key| key.field.clone())
                .chain(self.expressions.iter().map(|expression| expression.field.clone()))
                .collect(),
        )
    }

    pub(crate) fn bind(self, input: Arc<Relation>) -> Result<Arc<Relation>> {
        let input = if self.keys.is_empty() {
            input
        } else {
            Arc::new(input.extend(self.keys)?)
        };
        let output = Schema::new(self.expressions.iter().map(|expression| expression.field.clone()).collect())?;
        let schema = input.schema().concat(&output)?;
        Ok(Arc::new(Relation::new(
            schema,
            RelationNode::Window {
                input,
                partition_by: self.partition_by,
                order_by: self.order_by,
                expressions: self.expressions,
            },
        )?))
    }
}

/// A SELECT's definitions in declaration order, with inheritance resolved within that SELECT.
pub(crate) struct NamedWindows<'a>(BTreeMap<String, WindowSpecification<'a>>);

#[derive(Clone, Copy)]
struct WindowSpecification<'a> {
    partition_by: &'a [ast::Expr],
    order_by: &'a [ast::OrderByExpr],
    has_frame: bool,
}

impl<'a> NamedWindows<'a> {
    pub(crate) fn resolve(definitions: &'a [ast::NamedWindow]) -> Result<Self> {
        let mut windows = Self(BTreeMap::new());
        for definition in definitions {
            let name = identifier(&definition.name).normalized();
            let specification = windows.inline(&definition.spec)?;
            if windows.0.insert(name.clone(), specification).is_some() {
                return Err(error(format!("Duplicate window {name}")));
            }
        }
        Ok(windows)
    }

    fn specification<'spec>(&self, reference: &'spec ast::WindowRef) -> Result<WindowSpecification<'spec>>
    where
        'a: 'spec,
    {
        match reference {
            ast::WindowRef::Named(name) => self.named(name),
            ast::WindowRef::Inline(specification) => self.inline(specification),
        }
    }

    pub(crate) fn aggregate_calls(&self, call: &ast::Expr, output: &mut Vec<(rtdb_sql_syntax::Span, ast::Expr)>) -> Result<()> {
        let ast::ExprKind::Call { name, over: Some(reference), .. } = &call.kind else {
            return Err(error("Expected a window function call"));
        };
        grammar_window_name(name)?;
        let specification = self.specification(reference)?;
        for key in specification.partition_by.iter().chain(specification.order_by.iter().map(|order| &order.expr)) {
            crate::expression::aggregate_calls(key, output)?;
        }
        Ok(())
    }

    fn named(&self, name: &ast::Ident) -> Result<WindowSpecification<'a>> {
        let name = identifier(name).normalized();
        self.0.get(&name).copied().ok_or_else(|| error(format!("Unknown window {name}")))
    }

    fn inline<'spec>(&self, spec: &'spec ast::WindowSpec) -> Result<WindowSpecification<'spec>>
    where
        'a: 'spec,
    {
        let mut specification = WindowSpecification {
            partition_by: &spec.partition_by,
            order_by: &spec.order_by,
            has_frame: spec.frame.is_some(),
        };
        if let Some(base) = &spec.base_window {
            let base = self.named(base)?;
            match sql_step::derived_window_valid(
                !specification.partition_by.is_empty(),
                !specification.order_by.is_empty(),
                !base.order_by.is_empty(),
                base.has_frame,
            ) {
                DerivedWindowVerdict::HasPartitionBy => return Err(error("A derived window cannot specify PARTITION BY")),
                DerivedWindowVerdict::OverridesOrderBy => return Err(error("A derived window cannot override ORDER BY")),
                DerivedWindowVerdict::BaseHasFrame => return Err(error("A window with a frame cannot be inherited")),
                DerivedWindowVerdict::Ok => {}
            }
            specification.partition_by = base.partition_by;
            if specification.order_by.is_empty() {
                specification.order_by = base.order_by;
            }
        }
        Ok(specification)
    }
}

pub(crate) fn select_calls<'a>(projection: &'a [ast::SelectItem], order_by: Option<&'a [ast::OrderByExpr]>) -> Vec<&'a ast::Expr> {
    let mut windows = Vec::new();
    for item in projection {
        if let ast::SelectItem::Expr { expr, .. } = item {
            crate::expression::window_calls(expr, &mut windows);
        }
    }
    for order in order_by.into_iter().flatten() {
        crate::expression::window_calls(&order.expr, &mut windows);
    }
    windows
}

/// Binds one window call, with the field its value takes.
pub(crate) fn bind_window(
    expressions: &mut ExpressionBinder<'_, '_>,
    input: &mut ExpressionInput<'_>,
    call: &ast::Expr,
    replacements: &Replacements,
    definitions: &NamedWindows<'_>,
) -> Result<(Field, BoundWindow)> {
    let ast::ExprKind::Call {
        name: fn_name,
        distinct,
        args,
        units,
        order_by: arg_order_by,
        within_group,
        filter,
        null_treatment,
        over,
    } = &call.kind
    else {
        return Err(error("Expected a window function call"));
    };
    let name = grammar_window_name(fn_name)?;
    let aggregate = AGGREGATE_WINDOW_FUNCTIONS.contains(&name.as_str());
    let specification = definitions.specification(over.as_ref().ok_or_else(|| error("Expected an OVER clause"))?)?;
    let modifiers = sql_step::window_modifiers(
        aggregate,
        specification.has_frame,
        filter.is_some(),
        !within_group.is_empty(),
        distinct.is_some(),
        units.is_some(),
        !arg_order_by.is_empty(),
    );
    check_modifiers(&name, modifiers)?;
    let application = window_arguments(&name, args, null_treatment.is_some())?;
    let function = bind_function(expressions, input, replacements, application)?;
    let result_name = format!("xt${name}_{}", expressions.allocate_symbol()?);
    // Inline specifications occupy a symbol between the window result and the projected sort keys.
    expressions.allocate_symbol()?;
    bind_specification(expressions, input, replacements, specification, result_name, function)
}

fn check_modifiers(name: &str, modifiers: WindowModifiers) -> Result<()> {
    match modifiers {
        WindowModifiers::Frame => Err(unsupported("Window frames are unsupported")),
        WindowModifiers::UnsupportedCall => Err(unsupported("Window function modifiers")),
        WindowModifiers::InvalidCall => Err(grammar_rejected(format!("Window function modifiers on {name}"))),
        WindowModifiers::UnsupportedArguments => Err(unsupported("Window argument modifiers")),
        WindowModifiers::InvalidArguments => Err(grammar_rejected(format!("Window argument modifiers on {name}"))),
        WindowModifiers::Plain => Ok(()),
    }
}

fn window_arguments<'a>(name: &str, args: &'a [ast::CallArg], treatment: bool) -> Result<WindowCall<&'a ast::Expr>> {
    let arguments = args
        .iter()
        .map(|argument| {
            let value = match argument {
                ast::CallArg::Expr(expr) => Some(expr),
                ast::CallArg::Wildcard => None,
            };
            sql_step::window_argument(value, name == "count").map_err(|refusal| window_refusal(name, refusal))
        })
        .collect::<Result<Vec<_>>>()?;
    let kind = match name {
        "row_number" => WindowKind::RowNumber,
        "lead" => WindowKind::Offset(Direction::Lead),
        "lag" => WindowKind::Offset(Direction::Lag),
        _ => WindowKind::Unsupported,
    };
    sql_step::window_call(kind, &arguments, treatment).map_err(|refusal| window_refusal(name, refusal))
}

fn window_refusal(name: &str, refusal: WindowRefusal) -> Anomaly {
    match refusal {
        WindowRefusal::Wildcard => grammar_rejected("A named or wildcard window function argument"),
        WindowRefusal::BadArity => grammar_rejected("LEAD/LAG without one to three arguments"),
        WindowRefusal::HasDefault => Anomaly::from_code(crate::errors::LEAD_LAG_DEFAULT_EXPR, "LEAD/LAG default expressions are not currently supported"),
        WindowRefusal::HasNullTreatment => Anomaly::from_code(crate::errors::LEAD_LAG_IGNORE_NULLS, "LEAD/LAG IGNORE NULLS is not currently supported"),
        WindowRefusal::RowNumberArguments => grammar_rejected(format!("Window function {name}")),
        WindowRefusal::Unsupported => unsupported(format!("Window function {name}")),
    }
}

fn bind_function(
    expressions: &mut ExpressionBinder<'_, '_>,
    input: &ExpressionInput<'_>,
    replacements: &Replacements,
    application: WindowCall<&ast::Expr>,
) -> Result<WindowFunction> {
    Ok(match application {
        WindowCall::RowNumber => WindowFunction::RowNumber,
        WindowCall::Offset { direction, value, offset: written } => {
            let offset = offset(written)?;
            let Expr::Column { id: column, .. } = expressions.expr_in(value, input.scope(), replacements)? else {
                return Err(Anomaly::from_code(crate::errors::LEAD_LAG_EXPR, "LEAD/LAG currently only supports column references, not arbitrary expressions"));
            };
            match direction {
                Direction::Lead => WindowFunction::Lead { column, offset },
                Direction::Lag => WindowFunction::Lag { column, offset },
            }
        }
    })
}

fn order_flags(order: &ast::OrderByExpr) -> Result<(bool, bool)> {
    let ordinal = matches!(
        &order.expr.kind,
        ast::ExprKind::Literal(ast::Literal::Number(value)) if crate::types::numeric_shape(value) == sql_step::NumericShape::Integer
    );
    sql_step::window_order(ordinal, crate::expression::contains_subquery(&order.expr), order.descending, order.nulls_first)
        .map_err(|refusal| match refusal {
            OrderRefusal::Ordinal => error("Window ORDER BY has no output ordinal positions"),
            OrderRefusal::Subquery => error("Subqueries are not allowed in this context"),
        })
}

fn bind_specification(
    expressions: &mut ExpressionBinder<'_, '_>,
    input: &mut ExpressionInput<'_>,
    replacements: &Replacements,
    specification: WindowSpecification<'_>,
    result_name: String,
    function: WindowFunction,
) -> Result<(Field, BoundWindow)> {
    let partition_by = specification
        .partition_by
        .iter()
        .map(|column| {
            if !matches!(column.kind, ast::ExprKind::Ident(_) | ast::ExprKind::CompoundIdent(_)) {
                return Err(grammar_rejected("A non-column-reference window partition key"));
            }
            match expressions.expr_in(column, input.scope(), replacements)? {
                Expr::Column { id, .. } => Ok(id),
                _ => Err(error("Window partitions require column references")),
            }
        })
        .collect::<Result<Vec<ColumnId>>>()?;
    let mut keys = Vec::new();
    let order_by = specification
        .order_by
        .iter()
        .map(|order| {
            let (descending, nulls_first) = order_flags(order)?;
            let expr = expressions.projected_expr(&order.expr, input, replacements)?;
            let name = format!("_ob{}", expressions.allocate_symbol()?);
            let field = expressions.internal_field(name, expr.data_type())?;
            let key = field.expression();
            keys.push(NamedExpr { field, expr });
            Ok(SortExpr { expr: key, descending, nulls_first })
        })
        .collect::<Result<Vec<_>>>()?;
    let field = expressions.internal_field(result_name, function.result_type(input.relational_schema()?)?)?;
    let expressions = vec![WindowExpr { field: field.clone(), function }];
    Ok((field, BoundWindow { keys, partition_by, order_by, expressions }))
}

const REFERENCE_WINDOW_FUNCTIONS: &[&str] = &[
    "rank",
    "dense_rank",
    "percent_rank",
    "cume_dist",
    "ntile",
    "first_value",
    "last_value",
    "nth_value",
];
const AGGREGATE_WINDOW_FUNCTIONS: &[&str] = &[
    "count",
    "array_agg",
    "st_extent",
    "st_collect",
    "st_union",
    "avg",
    "max",
    "min",
    "sum",
    "every",
    "bool_and",
    "bool_or",
    "stddev_pop",
    "stddev_samp",
    "var_samp",
    "var_pop",
    "percentile_cont",
    "percentile_disc",
];

pub(crate) fn grammar_window_name(name: &ast::ObjectName) -> Result<String> {
    let names = identifiers(name);
    let [single] = names.as_slice() else {
        return Err(grammar_rejected("A qualified window function name"));
    };
    let normalized = single.normalized();
    if sql_step::window_name_allowed(
        single.quoted,
        matches!(normalized.as_str(), "row_number" | "lead" | "lag"),
        REFERENCE_WINDOW_FUNCTIONS.contains(&normalized.as_str()),
        AGGREGATE_WINDOW_FUNCTIONS.contains(&normalized.as_str()),
    ) {
        Ok(normalized)
    } else {
        Err(grammar_rejected(format!("Window function {normalized}")))
    }
}

fn offset(expression: Option<&ast::Expr>) -> Result<u64> {
    let overflow = || error("Window offset exceeds signed 64 bits");
    let written = expression.map(offset_literal).transpose()?
        .map(str::parse::<u64>).transpose().map_err(|_| overflow())?;
    sql_step::window_offset(written).ok_or_else(overflow)
}

pub(crate) fn offset_literal(expression: &ast::Expr) -> Result<&str> {
    if let ast::ExprKind::Literal(ast::Literal::Number(value)) = &expression.kind
        && value.bytes().all(|byte| byte.is_ascii_digit())
    {
        Ok(value)
    } else {
        Err(grammar_rejected("A window offset other than an unsigned integer literal"))
    }
}
