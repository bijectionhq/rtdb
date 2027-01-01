use crate::{Edn, EdnKind, bind_step::subquery_arity_valid, error, literal};
use {
    rtdb_budget::memory::MemoryBudget,
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::{id::TableRef, value::Value},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "ast_step.rs"]
mod ast_step;

use ast_step::{self as step, BindingSpec, Choice, Slot};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Expr {
    Literal(Value),
    /// Resolves a function parameter before an in-scope logic variable.
    Variable(String),
    /// Binding shorthand always names a logic variable, including inside a query function.
    LogicVariable(String),
    Call { function: String, arguments: Vec<Expr> },
    Cast { expr: Box<Expr>, target: rtdb_plan::CastTarget },
    Get { object: Box<Expr>, field: String }, List(Vec<Expr>), Set(Vec<Expr>), Map(Vec<(String, Expr)>),
    Subquery { kind: SubqueryKind, query: Box<Query>, arguments: Option<Vec<Expr>> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubqueryKind { Scalar, Exists, Pull, PullMany }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Binding { pub name: String, pub expression: Expr }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TemporalFilter { All, At(Expr), In { from: Option<Expr>, to: Option<Expr> } }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct From {
    pub database: Option<String>, pub table: TableRef, pub bindings: Vec<Binding>, pub star: bool,
    pub valid_time: Option<TemporalFilter>, pub system_time: Option<TemporalFilter>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RelationInput { Documents(Vec<Vec<(String, Expr)>>), Parameter(String) }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Query {
    Function { parameters: Vec<String>, body: Box<Query> },
    Pipeline { head: Box<Query>, tails: Vec<Tail> },
    From(From), Rel { input: RelationInput, bindings: Vec<Binding> }, Unify(Vec<Clause>), UnionAll(Vec<Query>),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Clause {
    Source(Query), Where(Vec<Expr>), With(Vec<Binding>), Unnest(Binding),
    Join { left: bool, query: Query, arguments: Option<Vec<Expr>>, bindings: Vec<Binding> },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OrderSpec { pub expression: Expr, pub descending: bool, pub nulls_first: Option<bool> }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Tail {
    Where(Vec<Expr>), With(Vec<Binding>), Without(Vec<String>), Return(Vec<Binding>), Aggregate(Vec<Binding>),
    Unnest(Binding), OrderBy(Vec<OrderSpec>), Limit(Expr), Offset(Expr),
}

/// Parses query syntax; no catalog is read.
pub fn parse_query_in(form: &Edn, _memory: &std::sync::Arc<MemoryBudget>) -> Result<Query> {
    Syntax { anonymous: false }.parse_query(form)
}

#[derive(Clone, Copy)]
struct Syntax { anonymous: bool }

use step::{QueryOp, Source};

/// The calls with a syntax of their own. Every other name calls a function.
#[derive(Clone, Copy)]
enum CallOp { Interval { multiple: bool }, Get, Query(SubqueryKind) }

const CALL_OPS: &[(&str, CallOp)] = &[
    ("single-field-interval", CallOp::Interval { multiple: false }), ("single_field_interval", CallOp::Interval { multiple: false }),
    ("multi-field-interval", CallOp::Interval { multiple: true }), ("multi_field_interval", CallOp::Interval { multiple: true }),
    (".", CallOp::Get), ("q", CallOp::Query(SubqueryKind::Scalar)), ("exists?", CallOp::Query(SubqueryKind::Exists)),
    ("pull", CallOp::Query(SubqueryKind::Pull)), ("pull*", CallOp::Query(SubqueryKind::PullMany)),
];

/// The tails that bind columns differ only in what they make of the bindings.
#[derive(Clone, Copy)]
enum TailOp { Where, Bindings(fn(Vec<Binding>) -> Tail), Without, Unnest }

const TAIL_OPS: &[(&str, TailOp)] = &[
    ("where", TailOp::Where), ("with", TailOp::Bindings(Tail::With)), ("return", TailOp::Bindings(Tail::Return)),
    ("aggregate", TailOp::Bindings(Tail::Aggregate)), ("without", TailOp::Without), ("unnest", TailOp::Unnest),
];

#[derive(Clone, Copy)]
enum ClauseOp { Source, Where, With, Unnest, Join { left: bool } }

const CLAUSE_OPS: &[(&str, ClauseOp)] = &[
    ("from", ClauseOp::Source), ("rel", ClauseOp::Source), ("where", ClauseOp::Where), ("with", ClauseOp::With),
    ("unnest", ClauseOp::Unnest), ("join", ClauseOp::Join { left: false }), ("left-join", ClauseOp::Join { left: true }),
];

/// The operator that `symbol` names in `operators`.
fn operator<T: Copy>(operators: &[(&str, T)], symbol: &str) -> Option<T> {
    operators.iter().find(|(name, _)| *name == symbol).map(|(_, operator)| *operator)
}

fn unknown_query(op: &str) -> Anomaly { error(crate::errors::UNKNOWN_QUERY_OP, format!("Unknown query op: {op}")) }

fn is_nil(form: &Edn) -> bool { matches!(form.kind, EdnKind::Nil) }

/// A form that Clojure takes for false, and so for one that is not there.
fn is_falsy(form: &Edn) -> bool { matches!(form.kind, EdnKind::Nil | EdnKind::Bool(false)) }

/// The option `key` of `form`, where it is stated and not nil.
fn stated_option<'a>(form: &'a Edn, key: &str) -> Option<&'a Edn> { form.option(key).filter(|value| !is_nil(value)) }

impl Syntax {
fn symbol_name(&self, name: &str) -> Result<String> {
    if step::placeholder(self.anonymous, name.starts_with('%')) {
        return Ok(format!("%{}", anonymous_index(name)?));
    }
    Ok(name.to_owned())
}

fn parse_query(&self, form: &Edn) -> Result<Query> {
    if let EdnKind::AnonymousFunction(body) = &form.kind { return self.anonymous_function(body); }
    let (op, args) = form_list(form, crate::errors::MALFORMED_QUERY)?;
    self.query_operator(op, args)
}

fn query_operator(&self, op: &str, args: &[Edn]) -> Result<Query> {
    let kind = step::query_op(op == "quote", matches!(op, "fn" | "fn*"), op == "->",
        op == "from", op == "rel", op == "unify", op == "union-all");
    match kind.ok_or_else(|| unknown_query(op))? {
        QueryOp::Quote => self.quoted(args),
        QueryOp::Function => self.query_function(args),
        QueryOp::Pipeline => self.pipeline(args),
        QueryOp::Source(source) => self.parse_source(source, args),
    }
}

fn parse_source(&self, source: Source, args: &[Edn]) -> Result<Query> {
    match source {
        Source::From => self.parse_from(args).map(Query::From),
        Source::Rel => self.relation(args),
        Source::Unify => self.unify(args),
        Source::UnionAll => self.union_all(args),
    }
}

fn anonymous_function(&self, body: &Edn) -> Result<Query> {
    let mut maximum = 0;
    anonymous_parameters(body, &mut maximum)?;
    let parameters = (1..=maximum).map(|index| format!("%{index}")).collect();
    let syntax = Syntax { anonymous: true, ..*self };
    Ok(Query::Function { parameters, body: Box::new(syntax.parse_query(body)?) })
}

fn quoted(&self, args: &[Edn]) -> Result<Query> {
    let [query] = args else { return Err(unknown_query("quote")); };
    self.parse_query(query)
}

fn query_function(&self, args: &[Edn]) -> Result<Query> {
    let [parameters, body] = args else { return Err(error(crate::errors::MALFORMED_FN_PARAMS, "Query functions require a parameter vector and one body")); };
    let parameters = parameters.vector().ok_or_else(malformed_parameters)?
        .iter().map(|value| self.parameter(value)).collect::<Result<Vec<_>>>()?;
    if !step::distinct(parameters.iter().collect::<BTreeSet<_>>().len(), parameters.len()) {
        return Err(error(crate::errors::MALFORMED_FN_PARAMS, "Function parameters must be distinct"));
    }
    Ok(Query::Function { parameters, body: Box::new(self.parse_query(body)?) })
}

fn parameter(&self, form: &Edn) -> Result<String> { self.symbol_name(form.symbol().ok_or_else(malformed_parameters)?) }

fn pipeline(&self, args: &[Edn]) -> Result<Query> {
    let Some((head, tails)) = args.split_first() else { return Err(error(crate::errors::MALFORMED_PIPELINE, "Pipeline must contain at least one operator")); };
    Ok(Query::Pipeline { head: Box::new(self.parse_query(head)?), tails: tails.iter().map(|tail| self.parse_tail(tail)).collect::<Result<_>>()? })
}

fn relation(&self, args: &[Edn]) -> Result<Query> {
    let [relation, bindings] = args else { return Err(error(crate::errors::REL, "rel takes a relation and a binding vector")); };
    let input = match &relation.kind {
        EdnKind::Symbol(name) => RelationInput::Parameter(self.symbol_name(name)?),
        EdnKind::Vector(documents) => RelationInput::Documents(documents.iter().map(|document| self.document(document)).collect::<Result<_>>()?),
        _ => return Err(error(crate::errors::REL, "rel takes a parameter or explicit relation")),
    };
    Ok(Query::Rel { input, bindings: self.output_bindings(bindings)? })
}

fn document(&self, form: &Edn) -> Result<Vec<(String, Expr)>> {
    form.map().ok_or_else(|| error(crate::errors::REL, "Explicit relation entries must be maps"))?.iter()
        .map(|(key, value)| Ok((keyword(key, crate::errors::REL)?.to_owned(), self.parse_expr(value)?))).collect()
}

fn unify(&self, args: &[Edn]) -> Result<Query> {
    if args.is_empty() { return Err(error(crate::errors::MALFORMED_UNIFY, "Unify must contain at least one sub clause")); }
    Ok(Query::Unify(args.iter().map(|clause| self.parse_clause(clause)).collect::<Result<_>>()?))
}

fn union_all(&self, args: &[Edn]) -> Result<Query> {
    if args.is_empty() { return Err(error(crate::errors::MALFORMED_UNION, "Union must contain at least one sub query")); }
    Ok(Query::UnionAll(args.iter().map(|query| self.parse_query(query)).collect::<Result<_>>()?))
}

fn parse_exprs(&self, forms: &[Edn]) -> Result<Vec<Expr>> { forms.iter().map(|form| self.parse_expr(form)).collect() }

fn parse_expr(&self, form: &Edn) -> Result<Expr> {
    match &form.kind {
        EdnKind::Symbol(name) => self.symbol(name),
        EdnKind::List(_) => self.call(form),
        _ => self.collection_expr(form),
    }
}

fn collection_expr(&self, form: &Edn) -> Result<Expr> {
    match &form.kind {
        EdnKind::Vector(values) => self.parse_exprs(values).map(Expr::List),
        EdnKind::Set(values) => self.parse_exprs(values).map(Expr::Set),
        EdnKind::Map(entries) => self.map_expr(entries),
        _ => literal::value(form).map(Expr::Literal),
    }
}

fn symbol(&self, name: &str) -> Result<Expr> {
    if name == "rtdb.xtql/end-of-time" {
        return Ok(Expr::Literal(Value::instant(i64::MAX, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC")));
    }
    self.symbol_name(name).map(Expr::Variable)
}

fn call(&self, form: &Edn) -> Result<Expr> {
    let (op, args) = form_list(form, crate::errors::MALFORMED_CALL)?;
    if let Some(kind) = step::conversion(op == "str", op == "cast",
        ["cast-tstz", "cast_tstz"].contains(&op), ["cast-interval", "cast_interval"].contains(&op)) {
        return self.convert(kind, args);
    }
    self.function_call(op, args)
}

fn function_call(&self, op: &str, args: &[Edn]) -> Result<Expr> {
    let Some(call) = operator(CALL_OPS, op) else {
        return Ok(Expr::Call { function: op.into(), arguments: self.parse_exprs(args)? });
    };
    match call {
        CallOp::Interval { multiple } => self.interval(args, multiple),
        CallOp::Get => self.field_access(args),
        CallOp::Query(kind) => self.subquery(args, kind),
    }
}

fn convert(&self, kind: step::Conversion, args: &[Edn]) -> Result<Expr> {
    use step::Conversion;
    match kind {
        Conversion::Text => self.text_call(args),
        Conversion::Cast => self.cast(args),
        Conversion::Session => self.temporal_cast(args, crate::cast::session_timestamp),
        Conversion::Interval => self.temporal_cast(args, crate::cast::interval_alias),
    }
}

fn text_call(&self, args: &[Edn]) -> Result<Expr> {
    let arguments = args.iter().map(|value| match literal::rational_text(value)? {
        Some(text) => Ok(Expr::Literal(Value::Utf8(text))),
        None => self.parse_expr(value),
    }).collect::<Result<_>>()?;
    Ok(Expr::Call { function: "str".into(), arguments })
}

fn cast(&self, args: &[Edn]) -> Result<Expr> {
    let ([value, target] | [value, target, _]) = args else { return Err(error(crate::errors::RTDB_LANG_ARITY_ERROR, "cast requires an expression, target type, and optional cast options")); };
    Ok(Expr::Cast { expr: Box::new(self.parse_expr(value)?), target: crate::cast::target(target, args.get(2))? })
}

fn temporal_cast(&self, args: &[Edn], target: fn(Option<&Edn>) -> Result<rtdb_plan::CastTarget>) -> Result<Expr> {
    let ([value] | [value, _]) = args else { return Err(error(crate::errors::RTDB_LANG_ARITY_ERROR, "Temporal cast requires an expression and optional cast options")); };
    let target = target(args.get(1))?;
    Ok(Expr::Cast { expr: Box::new(self.parse_expr(value)?), target })
}

fn interval(&self, args: &[Edn], multiple: bool) -> Result<Expr> {
    match crate::cast::interval_constructor(args, multiple)?.zip(args.first()) {
        Some((target, value)) => Ok(Expr::Cast { expr: Box::new(self.parse_expr(value)?), target }),
        None => Ok(Expr::Literal(Value::Null)),
    }
}

fn field_access(&self, args: &[Edn]) -> Result<Expr> {
    let malformed = || error(crate::errors::MALFORMED_GET, "Malformed get");
    let [object, field] = args else { return Err(malformed()); };
    if is_falsy(object) { return Err(malformed()); }
    let field = field.symbol().ok_or_else(malformed)?;
    Ok(Expr::Get { object: Box::new(self.parse_expr(object)?), field: field.into() })
}

fn subquery(&self, args: &[Edn], kind: SubqueryKind) -> Result<Expr> {
    let malformed = || error(crate::errors::MALFORMED_SUBQUERY, "Malformed subquery");
    let ([query] | [query, _]) = args else { return Err(malformed()); };
    if !step::optional_stands(args.get(1).map(|options| (is_nil(options), options.map().is_some()))) { return Err(malformed()); }
    let (query, arguments) = self.query_arguments(query)?;
    Ok(Expr::Subquery { kind, query: Box::new(query), arguments })
}

/// The fields of a map expression. A repeated key keeps its first place and takes its last value.
fn map_expr(&self, entries: &[(Edn, Edn)]) -> Result<Expr> {
    let mut fields = Vec::<(String, Expr)>::new();
    for (key, value) in entries {
        let name = expression_map_key(key)?;
        let value = self.parse_expr(value)?;
        if let Some((_, previous)) = fields.iter_mut().find(|(key, _)| key.as_str() == name.as_str()) {
            *previous = value;
        } else {
            fields.push((name, value));
        }
    }
    Ok(Expr::Map(fields))
}

fn parse_from(&self, args: &[Edn]) -> Result<From> {
    let Some(table_form) = args.first() else { return Err(error(crate::errors::MALFORMED_FROM, "`table` must be a keyword or map")); };
    if step::excess_options(args.len()) { return Err(error(crate::errors::MALFORMED_TABLE_OPTS, "Malformed table opts")); }
    let (database, table) = source_table(table_form)?;
    self.from_bindings(database, table, args.get(1))
}

fn from_bindings(&self, database: Option<String>, table: TableRef, options: Option<&Edn>) -> Result<From> {
    let options = options.filter(|form| !is_nil(form)).ok_or_else(missing_bind)?;
    let (bindings, valid_time, system_time) = self.source_options(options)?;
    let star = bindings.iter().any(is_star);
    let bindings = self.binding_forms(bindings.iter().filter(|value| !is_star(value)), BindingSpec::Output)?;
    Ok(From { database, table, bindings, star, valid_time, system_time })
}

fn source_options<'a>(&self, options: &'a Edn) -> Result<(&'a [Edn], Option<TemporalFilter>, Option<TemporalFilter>)> {
    if options.map().is_some() { return self.table_options(options); }
    let bindings = options.vector().ok_or_else(|| error(crate::errors::MALFORMED_TABLE_OPTS, "Malformed table opts"))?;
    Ok((bindings, None, None))
}

/// The binding vector of an option map, and its filters of valid time and of system time.
fn table_options<'a>(&self, options: &'a Edn) -> Result<(&'a [Edn], Option<TemporalFilter>, Option<TemporalFilter>)> {
    check_options(options, &["bind", "for-valid-time", "for-system-time"])?;
    let bindings = stated_option(options, "bind").ok_or_else(missing_bind)?.vector().ok_or_else(malformed_bind)?;
    let temporal = |key| stated_option(options, key).map(|form| self.parse_temporal(form)).transpose();
    Ok((bindings, temporal("for-valid-time")?, temporal("for-system-time")?))
}
}

fn missing_bind() -> Anomaly { error(crate::errors::MISSING_BIND, "Missing bind") }

fn malformed_bind() -> Anomaly { error(crate::errors::MALFORMED_BIND, "Malformed bind") }

fn malformed_parameters() -> Anomaly { error(crate::errors::MALFORMED_FN_PARAMS, "Malformed fn params") }

fn is_star(form: &Edn) -> bool { form.symbol() == Some("*") }

/// The database and the table that an option map names.
fn source_table(form: &Edn) -> Result<(Option<String>, TableRef)> {
    if form.map().is_some() { return named_table(form); }
    Ok((None, table_ref(form, false)?))
}

fn named_table(form: &Edn) -> Result<(Option<String>, TableRef)> {
    let table = form.option("table").filter(|table| !is_falsy(table))
        .ok_or_else(|| error(crate::errors::MALFORMED_FROM, "`table` key must be present in `table` map"))?;
    let database = stated_option(form, "db").map(database_name).transpose()?;
    Ok((database, table_ref(table, true)?))
}

/// XTQL lexical identifier normalization: kebab-to-snake and `xt/` system prefix (Pass I M5, §3.5).
pub(crate) fn normalize_xtql_ident(name: &str) -> String {
    let text = name.replace('-', "_");
    let text = text.strip_prefix("xt/").map_or_else(|| text.clone(), |rest| format!("_{rest}"));
    text.replace(['.', '/', '$'], "$").to_lowercase()
}

fn database_name(form: &Edn) -> Result<String> {
    match &form.kind {
        EdnKind::String(name) => Ok(name.clone()),
        EdnKind::Keyword(name) | EdnKind::Symbol(name) => Ok(normalize_xtql_ident(name)),
        _ => Err(error(crate::errors::MALFORMED_FROM, "Database name must be a string, keyword or symbol")),
    }
}

/// The schema and the table of a name. A name without a schema lies in `public`.
fn schema_and_table(name: &str) -> (&str, &str) { name.split_once('/').unwrap_or(("public", name)) }

pub(crate) fn table_ref(form: &Edn, in_options: bool) -> Result<TableRef> {
    match &form.kind {
        EdnKind::Keyword(name) => {
            let (schema, table) = schema_and_table(name);
            Ok(TableRef::new(schema.to_lowercase().replace('-', "_"), table.to_lowercase().replace('-', "_")))
        }
        EdnKind::Tagged { tag, value } if tag == "xt/table" => table_ref(value, true),
        other => option_table(other, in_options),
    }
}

fn option_table(kind: &EdnKind, in_options: bool) -> Result<TableRef> {
    match kind {
        EdnKind::String(name) | EdnKind::Symbol(name) if in_options => {
            let (schema, table) = schema_and_table(name);
            Ok(TableRef::new(schema, table))
        }
        _ => Err(error(crate::errors::MALFORMED_FROM, "table must be a keyword, table reference, or option map")),
    }
}

impl Syntax {
fn parse_tail(&self, form: &Edn) -> Result<Tail> {
    let (op, args) = form_list(form, crate::errors::MALFORMED_QUERY_TAIL)?;
    if let Some(window) = step::row_window(op == "order-by", op == "limit", op == "offset") {
        return self.window(window, args);
    }
    self.column_tail(op, args)
}

fn column_tail(&self, op: &str, args: &[Edn]) -> Result<Tail> {
    match operator(TAIL_OPS, op).ok_or_else(|| error(crate::errors::UNKNOWN_QUERY_TAIL, format!("Unknown query tail: {op}")))? {
        TailOp::Where => self.predicates(args).map(Tail::Where),
        TailOp::Bindings(tail) => self.binding_forms(args.iter(), BindingSpec::Column).map(tail),
        TailOp::Without => args.iter().map(dropped_column).collect::<Result<_>>().map(Tail::Without),
        TailOp::Unnest => self.unnest(args, BindingSpec::Column).map(Tail::Unnest),
    }
}

fn window(&self, window: step::Window, args: &[Edn]) -> Result<Tail> {
    match window {
        step::Window::Order => args.iter().map(|arg| self.order_spec(arg)).collect::<Result<_>>().map(Tail::OrderBy),
        step::Window::Limit => self.row_count(args, || error(crate::errors::LIMIT, "Limit can only take a single value")).map(Tail::Limit),
        step::Window::Offset => self.row_count(args, || error(crate::errors::OFFSET, "Offset can only take a single value")).map(Tail::Offset),
    }
}

fn row_count(&self, args: &[Edn], malformed: fn() -> Anomaly) -> Result<Expr> {
    let [count] = args else { return Err(malformed()); };
    self.parse_expr(count)
}

fn order_spec(&self, form: &Edn) -> Result<OrderSpec> {
    if form.map().is_none() { return Ok(OrderSpec { expression: self.parse_expr(form)?, descending: false, nulls_first: None }); }
    check_options(form, &["val", "dir", "nulls"])?;
    let expression = form.option("val").ok_or_else(|| error(crate::errors::ORDER_BY_VAL_MISSING, "order-by :val missing"))?;
    let descending = step::descends(option_choice(form, "dir", "asc", "desc"))
        .ok_or_else(|| error(crate::errors::MALFORMED_ORDER_BY_DIRECTION, "Malformed order-by direction"))?;
    let nulls_first = step::nulls_first(option_choice(form, "nulls", "first", "last"))
        .ok_or_else(|| error(crate::errors::MALFORMED_ORDER_BY_NULLS, "Malformed order-by nulls"))?;
    Ok(OrderSpec { expression: self.parse_expr(expression)?, descending, nulls_first })
}

fn parse_clause(&self, form: &Edn) -> Result<Clause> {
    let (op, args) = form_list(form, crate::errors::MALFORMED_UNIFY_CLAUSE)?;
    match operator(CLAUSE_OPS, op).ok_or_else(|| error(crate::errors::UNKNOWN_UNIFY_CLAUSE, format!("Unknown unify clause: {op}")))? {
        ClauseOp::Source => self.parse_query(form).map(Clause::Source),
        ClauseOp::Where => self.predicates(args).map(Clause::Where),
        ClauseOp::With => self.binding_forms(args.iter(), BindingSpec::Variable).map(Clause::With),
        ClauseOp::Unnest => self.unnest(args, BindingSpec::Variable).map(Clause::Unnest),
        ClauseOp::Join { left } => self.join(args, left),
    }
}

fn join(&self, args: &[Edn], left: bool) -> Result<Clause> {
    let ([query] | [query, _]) = args else { return Err(error(crate::errors::MALFORMED_BIND, "Join requires a query and optional binding vector")); };
    let bind = args.get(1);
    if !step::optional_stands(bind.map(|form| (is_nil(form), form.vector().is_some()))) { return Err(malformed_bind()); }
    let (query, arguments) = self.query_arguments(query)?;
    let bindings = match bind.filter(|form| !is_nil(form)) {
        Some(form) => self.output_bindings(form)?,
        None => Vec::new(),
    };
    Ok(Clause::Join { left, query, arguments, bindings })
}

fn query_arguments(&self, form: &Edn) -> Result<(Query, Option<Vec<Expr>>)> {
    let (query, arguments) = self.query_application(form)?;
    let (function, count) = match &query {
        Query::Function { parameters, .. } => (true, parameters.len()),
        _ => (false, 0),
    };
    if !subquery_arity_valid(function, count, arguments.as_ref().map(Vec::len)) { return Err(error(crate::errors::SUBQUERY_ARITY_ERROR, "Subquery arity error")); }
    Ok((query, arguments))
}

fn query_application(&self, form: &Edn) -> Result<(Query, Option<Vec<Expr>>)> {
    let (query, arguments) = if let Some(forms) = form.vector() {
        let Some((query, arguments)) = forms.split_first() else { return Err(error(crate::errors::MALFORMED_SUBQUERY, "Empty query application")); };
        (self.parse_query(query)?, Some(arguments.iter().map(|argument| self.parse_expr(argument)).collect::<Result<Vec<_>>>()?))
    } else { (self.parse_query(form)?, None) };
    Ok((query, arguments))
}

fn predicates(&self, args: &[Edn]) -> Result<Vec<Expr>> {
    if args.is_empty() { return Err(error(crate::errors::MALFORMED_WHERE, "Where must contain at least one predicate")); }
    self.parse_exprs(args)
}

fn output_bindings(&self, form: &Edn) -> Result<Vec<Binding>> {
    self.binding_forms(form.vector().ok_or_else(malformed_bind)?.iter(), BindingSpec::Output)
}

fn symbol_binding(&self, name: &str, spec: BindingSpec) -> Result<Binding> {
    if !step::takes_symbol(spec) { return Err(malformed_spec(spec)); }
    let name = self.symbol_name(name)?;
    Ok(Binding { expression: Expr::LogicVariable(name.clone()), name })
}

fn map_bindings(&self, entries: &[(Edn, Edn)], spec: BindingSpec, result: &mut Vec<Binding>) -> Result<()> {
    for (key, value) in entries {
        result.push(Binding { name: self.bound_name(key, spec)?, expression: self.parse_expr(value)? });
    }
    Ok(())
}

fn binding_forms<'a>(&self, forms: impl IntoIterator<Item = &'a Edn>, spec: BindingSpec) -> Result<Vec<Binding>> {
    let mut result = Vec::new();
    for form in forms {
        match &form.kind {
            EdnKind::Symbol(name) => result.push(self.symbol_binding(name, spec)?),
            EdnKind::Map(entries) => self.map_bindings(entries, spec, &mut result)?,
            _ => return Err(malformed_spec(spec)),
        }
    }
    Ok(result)
}

fn bound_name(&self, key: &Edn, spec: BindingSpec) -> Result<String> {
    match spec {
        BindingSpec::Variable => self.symbol_name(key.symbol()
            .ok_or_else(|| error(crate::errors::MALFORMED_VAR_SPEC, "Attribute in var spec must be symbol"))?),
        BindingSpec::Column => key.keyword().map(str::to_owned)
            .ok_or_else(|| error(crate::errors::MALFORMED_COL_SPEC, "Attribute in col spec must be keyword")),
        BindingSpec::Output => key.keyword().map(str::to_owned)
            .ok_or_else(|| error(crate::errors::MALFORMED_BIND_SPEC, "Attribute in bind spec must be keyword")),
    }
}

fn unnest(&self, args: &[Edn], spec: BindingSpec) -> Result<Binding> {
    let entries = args.first().and_then(Edn::map).map(<[_]>::len);
    if !step::single_binding(args.len(), entries) { return Err(error(crate::errors::UNNEST, "Unnest takes only a single binding")); }
    self.binding_forms(args.iter(), spec)?.pop().ok_or_else(|| error(crate::errors::UNNEST, "Missing unnest binding"))
}

fn parse_temporal(&self, form: &Edn) -> Result<TemporalFilter> {
    if form.keyword() == Some("all-time") { return Ok(TemporalFilter::All); }
    let (op, args) = form_list(form, crate::errors::MALFORMED_TEMPORAL_FILTER)?;
    if let ("at", [at]) = (op, args) {
        return Ok(TemporalFilter::At(self.temporal_time(at)?.unwrap_or_else(current_time)));
    }
    self.temporal_range(op, args)
}

fn temporal_range(&self, op: &str, args: &[Edn]) -> Result<TemporalFilter> {
    Ok(match (op, args) {
        ("in", [from, to]) => TemporalFilter::In { from: self.temporal_time(from)?, to: self.temporal_time(to)? },
        ("from", [from]) => TemporalFilter::In { from: self.temporal_time(from)?, to: None },
        ("to", [to]) => TemporalFilter::In { from: None, to: self.temporal_time(to)? },
        _ => return Err(error(crate::errors::MALFORMED_TEMPORAL_FILTER, "Malformed temporal filter")),
    })
}

/// A temporal filter bound; `:now` is the query's current time, as the reference scan reads it.
fn temporal_time(&self, form: &Edn) -> Result<Option<Expr>> {
    if form.keyword() == Some("now") { return Ok(Some(current_time())); }
    self.optional_expr(form)
}

fn optional_expr(&self, form: &Edn) -> Result<Option<Expr>> { if is_nil(form) { Ok(None) } else { self.parse_expr(form).map(Some) } }
}

fn malformed_spec(spec: BindingSpec) -> Anomaly {
    match spec {
        BindingSpec::Variable => error(crate::errors::MALFORMED_VAR_SPEC, "Var specs must be pairs of bindings"),
        BindingSpec::Column => error(crate::errors::MALFORMED_COL_SPEC, "Short form of col spec must be a symbol"),
        BindingSpec::Output => error(crate::errors::MALFORMED_BIND_SPEC, "Bind spec must be a symbol or a map"),
    }
}

fn dropped_column(form: &Edn) -> Result<String> {
    form.keyword().map(str::to_owned).ok_or_else(|| error(crate::errors::MALFORMED_WITHOUT, "Columns must be keywords in without"))
}

/// What the option `key` of `form` says, as a keyword that is `first` or `second`.
fn option_choice(form: &Edn, key: &str, first: &str, second: &str) -> Choice {
    let stated = stated_option(form, key);
    let word = stated.and_then(Edn::keyword);
    step::choice(stated.is_none(), word == Some(first), word == Some(second))
}

fn current_time() -> Expr { Expr::Call { function: "current-timestamp".into(), arguments: Vec::new() } }
fn expression_map_key(form: &Edn) -> Result<String> {
    if let Some(name) = form.keyword() { return Ok(name.to_owned()); }
    let text = crate::cast::field_name(form)?;
    let mut chars = text.chars();
    if !step::leading_unit(chars.next().map(char::len_utf16)) {
        return Err(error(crate::errors::MALFORMED_COL_SPEC, "Expression map key must have a removable leading UTF-16 code unit"));
    }
    Ok(chars.as_str().to_owned())
}

fn keyword<'a>(form: &'a Edn, code: rtdb_value::error::Code) -> Result<&'a str> { form.keyword().ok_or_else(|| error(code, "Expected a keyword")) }
fn check_options(form: &Edn, allowed: &[&str]) -> Result<()> {
    let Some(options) = form.map() else { return Ok(()); };
    for (key, _) in options {
        if !key.keyword().is_some_and(|key| allowed.contains(&key)) { return Err(error(crate::errors::INVALID_OPT_KEYS, "Invalid keys provided to option map")); }
    }
    Ok(())
}
fn form_list<'a>(form: &'a Edn, code: rtdb_value::error::Code) -> Result<(&'a str, &'a [Edn])> {
    if let EdnKind::List(values) = &form.kind {
        if let Some((head, rest)) = values.split_first() {
            if let Some(symbol) = head.symbol() { return Ok((symbol, rest)); }
        }
    }
    Err(error(code, "Expected a nonempty list beginning with an operator symbol"))
}
fn anonymous_parameters(form: &Edn, maximum: &mut usize) -> Result<()> {
    match &form.kind {
        EdnKind::Symbol(name) if name.starts_with('%') => *maximum = step::needed(*maximum, anonymous_index(name)?),
        EdnKind::List(values) | EdnKind::Vector(values) | EdnKind::Set(values) => for value in values { anonymous_parameters(value, maximum)?; },
        _ => return nested_parameters(form, maximum),
    }
    Ok(())
}

fn nested_parameters(form: &Edn, maximum: &mut usize) -> Result<()> {
    match &form.kind {
        EdnKind::Map(entries) => for (key, value) in entries { anonymous_parameters(key, maximum)?; anonymous_parameters(value, maximum)?; },
        EdnKind::Tagged { value, .. } => anonymous_parameters(value, maximum)?,
        EdnKind::AnonymousFunction(_) => return Err(error(crate::errors::MALFORMED_FN_PARAMS, "Nested anonymous query functions are not supported by the EDN reader")),
        _ => {}
    }
    Ok(())
}

fn anonymous_index(name: &str) -> Result<usize> {
    let stated = name.strip_prefix('%').and_then(|index| index.parse::<usize>().ok());
    match step::slot(name == "%", stated) {
        Slot::At(place) => Ok(place),
        Slot::NotPositional => Err(error(crate::errors::MALFORMED_FN_PARAMS, "Anonymous query parameters must be positional")),
        Slot::Outside => Err(error(crate::errors::MALFORMED_FN_PARAMS, "Anonymous parameter index is outside 1..1024")),
    }
}
