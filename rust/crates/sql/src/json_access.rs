use rtdb_plan::{CastTarget, Expr, SubscriptBase};
use rtdb_sql_syntax::ast;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    value::Value,
}};

use crate::infix_step::JsonAccess;
use crate::sql_step::{IndexSigns, PathRefusal, PathStep, minimum_magnitude, path_minus, signed_path};

impl JsonAccess {
    pub(crate) fn lower(self, mut object: Expr, argument: &ast::Expr) -> Result<Expr> {
        for step in self.steps(argument)? {
            object = match step {
                PathStep::Field(name) => {
                    let data_type = rtdb_plan::field_type(&object.data_type(), name);
                    Expr::Field { expr: Box::new(object), name: name.to_owned(), data_type }
                }
                PathStep::Index(index) => {
                    let index = Expr::Literal(Value::I64(index));
                    Expr::subscript(object, index, SubscriptBase::Zero)?
                }
            };
        }
        Ok(if self.returns_text() {
            Expr::cast_target(object, CastTarget::sql(LogicalType::Scalar(ScalarType::Utf8)))
        } else {
            object
        })
    }

    fn steps(self, argument: &ast::Expr) -> Result<Vec<PathStep<&str>>> {
        if !self.takes_path() {
            return Ok(vec![step(argument)?]);
        }
        let ast::ExprKind::Array(elements) = &unwrap(argument).kind else {
            return Err(Anomaly::from_code(crate::errors::NON_LITERAL_JSON_PATH, format!(
                    "PostgreSQL {} operator currently only supports literal array paths",
                    crate::sql_step::path_operator(self.returns_text())
                )));
        };
        elements.iter().map(step).collect()
    }
}

fn unwrap(mut expression: &ast::Expr) -> &ast::Expr {
    while let ast::ExprKind::Nested(inner)
    | ast::ExprKind::Unary { op: ast::UnaryOp::Plus, expr: inner } = &expression.kind
    {
        expression = inner;
    }
    expression
}

fn step(mut expression: &ast::Expr) -> Result<PathStep<&str>> {
    let mut signs = IndexSigns::Bare;
    let literal = loop {
        let kind = &unwrap(expression).kind;
        let ast::ExprKind::Unary { op: ast::UnaryOp::Minus, expr } = kind else {
            break path_literal(kind)?;
        };
        let minimum = immediate_minimum(&expr.kind);
        let Some(next) = path_minus(signs, minimum) else {
            break Some(PathStep::Index(i64::MIN));
        };
        signs = next;
        expression = expr;
    };
    signed_path(signs, literal).map_err(path_error)
}

fn immediate_minimum(kind: &ast::ExprKind) -> bool {
    matches!(kind, ast::ExprKind::Literal(ast::Literal::Number(raw)) if minimum_magnitude(raw))
}

fn path_error(refusal: PathRefusal) -> Anomaly {
    match refusal {
        PathRefusal::NonLiteral => nonliteral(),
        PathRefusal::Overflow => crate::errors::error("Integer literal exceeds signed 64 bits"),
    }
}

fn path_literal(kind: &ast::ExprKind) -> Result<Option<PathStep<&str>>> {
    Ok(match kind {
        ast::ExprKind::Literal(ast::Literal::String(value)) => Some(PathStep::Field(value.as_str())),
        ast::ExprKind::Literal(lit @ ast::Literal::Number(_)) => match crate::types::literal(lit)? {
            Value::I64(value) => Some(PathStep::Index(value)),
            _ => None,
        },
        _ => None,
    })
}

fn nonliteral() -> Anomaly {
    Anomaly::from_code(crate::errors::NON_LITERAL_FIELD_ACCESS, "PostgreSQL JSON operators currently only support string/integer literal field names")
}
