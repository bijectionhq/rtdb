use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{ColumnId, Expr, Field, NamedExpr, Relation, RelationNode, Schema, SortExpr, WindowExpr, WindowFunction};
use rtdb_sql_syntax::ast;
use rtdb_value::error::{Anomaly, Result};

use crate::bind::{error, grammar_rejected, identifiers, unsupported};
use crate::expression::{ExpressionBinder, Replacements};

pub(crate) struct BoundWindow {
    keys: Vec<NamedExpr>,
    partition_by: Vec<ColumnId>,
    order_by: Vec<SortExpr>,
    expression: WindowExpr,
}

impl BoundWindow {
    pub(crate) fn output(&self) -> &Field {
        &self.expression.field
    }

    pub(crate) fn output_schema(&self) -> Result<Schema> {
        Schema::new(
            self.keys
                .iter()
                .map(|key| key.field.clone())
                .chain([self.expression.field.clone()])
                .collect(),
        )
    }

    pub(crate) fn bind(self, input: Arc<Relation>) -> Result<Arc<Relation>> {
        let input = if self.keys.is_empty() {
            input
        } else {
            Arc::new(input.extend(self.keys)?)
        };
        let schema = input.schema().concat(&Schema::new(vec![self.expression.field.clone()])?)?;
        Ok(Arc::new(Relation::new(
            schema,
            RelationNode::Window {
                input,
                partition_by: self.partition_by,
                order_by: self.order_by,
                expressions: vec![self.expression],
            },
        )?))
    }
}

pub(crate) fn bind_window(
    expressions: &mut ExpressionBinder<'_, '_>,
    schema: &Schema,
    call: &ast::Expr,
    replacements: &Replacements,
) -> Result<BoundWindow> {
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
    let modifier = |construct: &str| {
        if aggregate {
            unsupported(construct)
        } else {
            grammar_rejected(format!("{construct} on {name}"))
        }
    };
    let Some(ast::WindowRef::Inline(specification)) = over else {
        return Err(unsupported("TODO: Window names currently not supported!"));
    };
    if specification.frame.is_some() {
        return Err(unsupported("TODO: Window frames currently not supported!"));
    }
    if filter.is_some() || !within_group.is_empty() {
        return Err(modifier("Window function modifiers"));
    }
    if distinct.is_some() || units.is_some() || !arg_order_by.is_empty() {
        return Err(modifier("Window argument modifiers"));
    }
    let arguments = args
        .iter()
        .map(|argument| match argument {
            ast::CallArg::Expr(expr) => Ok(expr),
            ast::CallArg::Wildcard if name == "count" => Err(unsupported("Window function count")),
            _ => Err(grammar_rejected("A named or wildcard window function argument")),
        })
        .collect::<Result<Vec<_>>>()?;
    let function = match name.as_str() {
        "row_number" if arguments.is_empty() && null_treatment.is_none() => WindowFunction::RowNumber,
        "lead" | "lag" => {
            if !(1..=3).contains(&arguments.len()) {
                return Err(grammar_rejected("LEAD/LAG without one to three arguments"));
            }
            let offset = arguments.get(1).map(|argument| offset(argument)).transpose()?.unwrap_or(1);
            if arguments.len() == 3 {
                return Err(Anomaly::unsupported(
                    "rtdb.sql/lead-lag-default-expr",
                    "LEAD/LAG default expressions are not currently supported",
                ));
            }
            if null_treatment.is_some() {
                return Err(Anomaly::unsupported(
                    "rtdb.sql/lead-lag-ignore-nulls",
                    "LEAD/LAG IGNORE NULLS is not currently supported",
                ));
            }
            let Expr::Column { id: column, .. } = expressions.expr(arguments[0], schema, replacements)? else {
                return Err(Anomaly::unsupported(
                    "rtdb.sql/lead-lag-expr",
                    "LEAD/LAG currently only supports column references, not arbitrary expressions",
                ));
            };
            if name == "lead" {
                WindowFunction::Lead { column, offset }
            } else {
                WindowFunction::Lag { column, offset }
            }
        }
        _ if REFERENCE_WINDOW_FUNCTIONS.contains(&name.as_str()) || aggregate => {
            return Err(unsupported(format!("Window function {name}")));
        }
        _ => return Err(grammar_rejected(format!("Window function {name}"))),
    };
    let result_name = format!("xt${name}_{}", expressions.allocate_symbol()?);
    // Inline specifications occupy a symbol between the window result and the projected sort keys.
    expressions.allocate_symbol()?;
    let partition_by = specification
        .partition_by
        .iter()
        .map(|column| {
            if !matches!(column.kind, ast::ExprKind::Ident(_) | ast::ExprKind::CompoundIdent(_)) {
                return Err(grammar_rejected("A non-column-reference window partition key"));
            }
            match expressions.expr(column, schema, replacements)? {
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
            if matches!(
                &order.expr.kind,
                ast::ExprKind::Literal(ast::Literal::Number(value)) if !value.contains(['.', 'e', 'E'])
            ) {
                return Err(error("Window ORDER BY has no output ordinal positions"));
            }
            let expr = expressions.expr(&order.expr, schema, &BTreeMap::new())?;
            let descending = order.descending.unwrap_or(false);
            let name = format!("_ob{}", expressions.allocate_symbol()?);
            let field = expressions.internal_field(name, expr.data_type())?;
            let key = field.expression();
            keys.push(NamedExpr { field, expr });
            Ok(SortExpr { expr: key, descending, nulls_first: order.nulls_first.unwrap_or(descending) })
        })
        .collect::<Result<Vec<_>>>()?;
    let field = expressions.internal_field(result_name, function.result_type(schema)?)?;
    Ok(BoundWindow { keys, partition_by, order_by, expression: WindowExpr { field, function } })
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
    if !single.quoted
        && (matches!(normalized.as_str(), "row_number" | "lead" | "lag")
            || REFERENCE_WINDOW_FUNCTIONS.contains(&normalized.as_str())
            || AGGREGATE_WINDOW_FUNCTIONS.contains(&normalized.as_str()))
    {
        Ok(normalized)
    } else {
        Err(grammar_rejected(format!("Window function {normalized}")))
    }
}

fn offset(expression: &ast::Expr) -> Result<u64> {
    offset_literal(expression)?
        .parse::<i64>()
        .map(|offset| offset as u64)
        .map_err(|_| error("Window offset exceeds signed 64 bits"))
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
