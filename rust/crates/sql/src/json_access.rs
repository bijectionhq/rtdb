use rtdb_plan::{CastTarget, Expr};
use rtdb_sql_syntax::ast;
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    value::Value,
};

#[derive(Clone, Copy)]
pub(crate) enum JsonAccess {
    Field,
    FieldText,
    Path,
    PathText,
}

enum PathStep {
    Field(String),
    Index(i64),
}

impl JsonAccess {
    pub(crate) fn operator(operator: ast::BinaryOp) -> Option<Self> {
        Some(match operator {
            ast::BinaryOp::JsonArrow => Self::Field,
            ast::BinaryOp::JsonArrowText => Self::FieldText,
            ast::BinaryOp::JsonPath => Self::Path,
            ast::BinaryOp::JsonPathText => Self::PathText,
            _ => return None,
        })
    }

    pub(crate) fn lower(self, mut object: Expr, argument: &ast::Expr) -> Result<Expr> {
        for step in self.steps(argument)? {
            object = match step {
                PathStep::Field(name) => {
                    let data_type = rtdb_plan::field_type(&object.data_type(), &name);
                    Expr::Field { expr: Box::new(object), name, data_type }
                }
                PathStep::Index(index) => {
                    let index = Expr::Literal(Value::I64(index));
                    let data_type = rtdb_plan::BuiltinFunction::Nth.signature(&[object.data_type(), index.data_type()])?;
                    Expr::Subscript { expr: Box::new(object), index: Box::new(index), data_type }
                }
            };
        }
        Ok(if matches!(self, Self::FieldText | Self::PathText) {
            Expr::Cast {
                expr: Box::new(object),
                target: CastTarget::fixed(LogicalType::Scalar(ScalarType::Utf8)),
            }
        } else {
            object
        })
    }

    fn steps(self, argument: &ast::Expr) -> Result<Vec<PathStep>> {
        if matches!(self, Self::Field | Self::FieldText) {
            return Ok(vec![step(argument)?]);
        }
        let ast::ExprKind::Array(elements) = &unwrap(argument).kind else {
            return Err(Anomaly::unsupported(
                "xtdb.sql/non-literal-json-path",
                format!(
                    "PostgreSQL {} operator currently only supports literal array paths",
                    if matches!(self, Self::Path) { "#>" } else { "#>>" }
                ),
            ));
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

fn step(expression: &ast::Expr) -> Result<PathStep> {
    let expression = unwrap(expression);
    if let ast::ExprKind::Literal(ast::Literal::String(value)) = &expression.kind {
        return Ok(PathStep::Field(value.clone()));
    }
    integer(expression)?.map(PathStep::Index).ok_or_else(nonliteral)
}

fn integer(expression: &ast::Expr) -> Result<Option<i64>> {
    let expression = unwrap(expression);
    if let ast::ExprKind::Unary { op: ast::UnaryOp::Minus, expr } = &expression.kind {
        if matches!(
            &expr.kind,
            ast::ExprKind::Literal(ast::Literal::Number(value)) if value == "9223372036854775808"
        ) {
            return Ok(Some(i64::MIN));
        }
        return integer(expr)?
            .map(|value| {
                value
                    .checked_neg()
                    .ok_or_else(|| crate::bind::error("Integer literal exceeds signed 64 bits"))
            })
            .transpose();
    }
    if let ast::ExprKind::Literal(lit @ ast::Literal::Number(_)) = &expression.kind {
        return Ok(match crate::types::literal(lit)? {
            Value::I64(value) => Some(value),
            _ => None,
        });
    }
    Ok(None)
}

fn nonliteral() -> Anomaly {
    Anomaly::unsupported(
        "xtdb.sql/non-literal-field-access",
        "PostgreSQL JSON operators currently only support string/integer literal field names",
    )
}
