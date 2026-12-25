use crate::{Edn, EdnKind, error, literal};
use {rtdb_budget::memory::MemoryBudget, rtdb_value::{error::Result, id::TableRef, value::Value}};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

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

#[derive(Clone, Copy)]
enum BindingSpec { Output, Column, Variable }

impl Syntax {
fn symbol_name(&self, name: &str) -> Result<String> {
    if self.anonymous && name.starts_with('%') {
        return Ok(format!("%{}", anonymous_index(name)?));
    }
    Ok(name.to_owned())
}

fn parse_query(&self, form: &Edn) -> Result<Query> {
    if let EdnKind::AnonymousFunction(body) = &form.kind {
        let mut maximum = 0;
        anonymous_parameters(body, &mut maximum)?;
        let parameters = (1..=maximum).map(|index| format!("%{index}")).collect();
        let syntax = Syntax { anonymous: true, ..*self };
        return Ok(Query::Function { parameters, body: Box::new(syntax.parse_query(body)?) });
    }
    let (op, args) = form_list(form, crate::errors::MALFORMED_QUERY)?;
    if op == "quote" && let [query] = args { return self.parse_query(query); }
    Ok(match op {
        "fn" | "fn*" => {
            let [parameters, body] = args else { return Err(error(crate::errors::MALFORMED_FN_PARAMS, "Query functions require a parameter vector and one body")); };
            let parameters = parameters.vector().ok_or_else(|| error(crate::errors::MALFORMED_FN_PARAMS, "Malformed fn params"))?
                .iter().map(|value| value.symbol().map(|name| self.symbol_name(name)).transpose()?.ok_or_else(|| error(crate::errors::MALFORMED_FN_PARAMS, "Malformed fn params"))).collect::<Result<Vec<_>>>()?;
            if parameters.iter().collect::<BTreeSet<_>>().len() != parameters.len() { return Err(error(crate::errors::MALFORMED_FN_PARAMS, "Function parameters must be distinct")); }
            Query::Function { parameters, body: Box::new(self.parse_query(body)?) }
        }
        "->" => {
            let Some((head, tails)) = args.split_first() else { return Err(error(crate::errors::MALFORMED_PIPELINE, "Pipeline must contain at least one operator")); };
            Query::Pipeline { head: Box::new(self.parse_query(head)?), tails: tails.iter().map(|tail| self.parse_tail(tail)).collect::<Result<_>>()? }
        }
        "from" => Query::From(self.parse_from(args)?),
        "rel" => {
            let [relation, bindings] = args else { return Err(error(crate::errors::REL, "rel takes a relation and a binding vector")); };
            let input = match &relation.kind {
                EdnKind::Symbol(name) => RelationInput::Parameter(self.symbol_name(name)?),
                EdnKind::Vector(documents) => RelationInput::Documents(documents.iter().map(|document| {
                    let entries = document.map().ok_or_else(|| error(crate::errors::REL, "Explicit relation entries must be maps"))?;
                    entries.iter().map(|(key, value)| Ok((keyword(key, crate::errors::REL)?.to_owned(), self.parse_expr(value)?))).collect::<Result<_>>()
                }).collect::<Result<_>>()?),
                _ => return Err(error(crate::errors::REL, "rel takes a parameter or explicit relation")),
            };
            Query::Rel { input, bindings: self.output_bindings(bindings)? }
        }
        "unify" => {
            if args.is_empty() { return Err(error(crate::errors::MALFORMED_UNIFY, "Unify must contain at least one sub clause")); }
            Query::Unify(args.iter().map(|clause| self.parse_clause(clause)).collect::<Result<_>>()?)
        }
        "union-all" => {
            if args.is_empty() { return Err(error(crate::errors::MALFORMED_UNION, "Union must contain at least one sub query")); }
            Query::UnionAll(args.iter().map(|query| self.parse_query(query)).collect::<Result<_>>()?)
        }
        _ => return Err(error(crate::errors::UNKNOWN_QUERY_OP, format!("Unknown query op: {op}"))),
    })
}

fn parse_expr(&self, form: &Edn) -> Result<Expr> { stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || self.parse_expr_form(form)) }

fn parse_expr_form(&self, form: &Edn) -> Result<Expr> {
    Ok(match &form.kind {
        EdnKind::Symbol(name) if name == "rtdb.xtql/end-of-time" => Expr::Literal(Value::instant(i64::MAX, rtdb_value::logical::TimeUnit::Microsecond, "UTC")),
        EdnKind::Symbol(name) => Expr::Variable(self.symbol_name(name)?),
        EdnKind::List(_) => {
            let (op, args) = form_list(form, crate::errors::MALFORMED_CALL)?;
            match op {
                "str" => Expr::Call {
                    function: op.into(),
                    arguments: args.iter().map(|value| match literal::rational_text(value)? {
                        Some(text) => Ok(Expr::Literal(Value::Utf8(text))),
                        None => self.parse_expr(value),
                    }).collect::<Result<_>>()?,
                },
                "cast" => {
                    let ([value, target] | [value, target, _]) = args else { return Err(error(crate::errors::RTDB_LANG_ARITY_ERROR, "cast requires an expression, target type, and optional cast options")); };
                    Expr::Cast { expr: Box::new(self.parse_expr(value)?), target: crate::cast::target(target, args.get(2))? }
                }
                "cast-tstz" | "cast_tstz" | "cast-interval" | "cast_interval" => {
                    let ([value] | [value, _]) = args else { return Err(error(crate::errors::RTDB_LANG_ARITY_ERROR, "Temporal cast requires an expression and optional cast options")); };
                    let target = if matches!(op,"cast-tstz" | "cast_tstz") { crate::cast::session_timestamp(args.get(1))? } else { crate::cast::interval_alias(args.get(1))? };
                    Expr::Cast { expr: Box::new(self.parse_expr(value)?), target }
                }
                "single-field-interval" | "single_field_interval" | "multi-field-interval" | "multi_field_interval" => {
                    let multiple = matches!(op, "multi-field-interval" | "multi_field_interval");
                    match crate::cast::interval_constructor(args, multiple)?.zip(args.first()) {
                        Some((target, value)) => Expr::Cast { expr: Box::new(self.parse_expr(value)?), target },
                        None => Expr::Literal(Value::Null),
                    }
                }
                "." => {
                    let malformed = || error(crate::errors::MALFORMED_GET, "Malformed get");
                    let [object, field] = args else { return Err(malformed()); };
                    if matches!(object.kind,EdnKind::Nil | EdnKind::Bool(false)) { return Err(malformed()); }
                    let field = field.symbol().ok_or_else(malformed)?;
                    Expr::Get { object: Box::new(self.parse_expr(object)?), field: field.into() }
                }
                "q" | "exists?" | "pull" | "pull*" => {
                    let malformed = || error(crate::errors::MALFORMED_SUBQUERY, "Malformed subquery");
                    let ([query] | [query, _]) = args else { return Err(malformed()); };
                    if args.get(1).is_some_and(|options| options.map().is_none() && !matches!(options.kind, EdnKind::Nil)) {
                        return Err(malformed());
                    }
                    let (query, arguments) = self.query_arguments(query)?;
                    let kind = match op { "q" => SubqueryKind::Scalar, "exists?" => SubqueryKind::Exists, "pull" => SubqueryKind::Pull, _ => SubqueryKind::PullMany };
                    Expr::Subquery { kind, query: Box::new(query), arguments }
                }
                _ => Expr::Call { function: op.into(), arguments: args.iter().map(|value| self.parse_expr(value)).collect::<Result<_>>()? },
            }
        }
        EdnKind::Vector(values) => Expr::List(values.iter().map(|value| self.parse_expr(value)).collect::<Result<_>>()?),
        EdnKind::Set(values) => Expr::Set(values.iter().map(|value| self.parse_expr(value)).collect::<Result<_>>()?),
        EdnKind::Map(entries) => {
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
            Expr::Map(fields)
        }
        _ => Expr::Literal(literal::value(form)?),
    })
}

fn parse_from(&self, args: &[Edn]) -> Result<From> {
    let Some(table_form) = args.first() else { return Err(error(crate::errors::MALFORMED_FROM, "`table` must be a keyword or map")); };
    if args.len() > 2 { return Err(error(crate::errors::MALFORMED_TABLE_OPTS, "Malformed table opts")); }
    let (database, table) = if table_form.map().is_some() {
        let table = table_form.option("table").filter(|form| !matches!(form.kind, EdnKind::Nil | EdnKind::Bool(false)))
            .ok_or_else(|| error(crate::errors::MALFORMED_FROM, "`table` key must be present in `table` map"))?;
        let database = table_form.option("db").filter(|form| !matches!(form.kind, EdnKind::Nil)).map(|db| match &db.kind {
            EdnKind::String(name) => Ok(name.clone()),
            EdnKind::Keyword(name) | EdnKind::Symbol(name) => Ok(crate::bind::normalize_xtql_ident(name)),
            _ => Err(error(crate::errors::MALFORMED_FROM, "Database name must be a string, keyword or symbol")),
        }).transpose()?;
        (database, table_ref(table, true)?)
    } else { (None, table_ref(table_form, false)?) };
    let options = args.get(1).filter(|form| !matches!(form.kind, EdnKind::Nil)).ok_or_else(|| error(crate::errors::MISSING_BIND, "Missing bind"))?;
    let (bindings, valid_time, system_time) = if options.map().is_some() {
        check_options(options, &["bind", "for-valid-time", "for-system-time"])?;
        let bind = options.option("bind").filter(|form| !matches!(form.kind, EdnKind::Nil))
            .ok_or_else(|| error(crate::errors::MISSING_BIND, "Missing bind"))?;
        let bindings = bind.vector().ok_or_else(|| error(crate::errors::MALFORMED_BIND, "Malformed bind"))?;
        let temporal = |key| options.option(key).filter(|form| !matches!(form.kind, EdnKind::Nil))
            .map(|form| self.parse_temporal(form)).transpose();
        (bindings, temporal("for-valid-time")?, temporal("for-system-time")?)
    } else {
        let bindings = options.vector().ok_or_else(|| error(crate::errors::MALFORMED_TABLE_OPTS, "Malformed table opts"))?;
        (bindings, None, None)
    };
    let star = bindings.iter().any(|value| value.symbol() == Some("*"));
    let bindings = self.binding_forms(bindings.iter().filter(|value| value.symbol() != Some("*")), BindingSpec::Output)?;
    Ok(From { database, table, bindings, star, valid_time, system_time })
}
}

pub(crate) fn table_ref(form: &Edn, in_options: bool) -> Result<TableRef> {
    match &form.kind {
        EdnKind::Keyword(name) => {
            let (schema, table) = name.split_once('/').unwrap_or(("public", name));
            Ok(TableRef::new(schema.to_lowercase().replace('-', "_"), table.to_lowercase().replace('-', "_")))
        }
        EdnKind::Tagged { tag, value } if tag == "xt/table" => table_ref(value, true),
        EdnKind::String(name) | EdnKind::Symbol(name) if in_options => {
            let (schema, table) = name.split_once('/').unwrap_or(("public", name));
            Ok(TableRef::new(schema, table))
        }
        _ => Err(error(crate::errors::MALFORMED_FROM, "table must be a keyword, table reference, or option map")),
    }
}

impl Syntax {
fn parse_tail(&self, form: &Edn) -> Result<Tail> {
    let (op, args) = form_list(form, crate::errors::MALFORMED_QUERY_TAIL)?;
    Ok(match op {
        "where" => Tail::Where(self.predicates(args)?),
        "with" => Tail::With(self.binding_forms(args.iter(), BindingSpec::Column)?),
        "return" => Tail::Return(self.binding_forms(args.iter(), BindingSpec::Column)?),
        "aggregate" => Tail::Aggregate(self.binding_forms(args.iter(), BindingSpec::Column)?),
        "without" => Tail::Without(args.iter().map(|arg| arg.keyword().map(str::to_owned)
            .ok_or_else(|| error(crate::errors::MALFORMED_WITHOUT, "Columns must be keywords in without"))).collect::<Result<_>>()?),
        "unnest" => Tail::Unnest(self.unnest(args, BindingSpec::Column)?),
        "order-by" => Tail::OrderBy(args.iter().map(|arg| {
            let (expression, descending, nulls_first) = if arg.map().is_some() {
                check_options(arg, &["val", "dir", "nulls"])?;
                let expression = arg.option("val").ok_or_else(|| error(crate::errors::ORDER_BY_VAL_MISSING, "order-by :val missing"))?;
                let descending = match arg.option("dir").map(|value| &value.kind) {
                    None | Some(EdnKind::Nil) => false,
                    Some(EdnKind::Keyword(value)) if value == "asc" => false,
                    Some(EdnKind::Keyword(value)) if value == "desc" => true,
                    _ => return Err(error(crate::errors::MALFORMED_ORDER_BY_DIRECTION, "Malformed order-by direction")),
                };
                let nulls_first = match arg.option("nulls").map(|value| &value.kind) {
                    None | Some(EdnKind::Nil) => None,
                    Some(EdnKind::Keyword(value)) if value == "first" => Some(true),
                    Some(EdnKind::Keyword(value)) if value == "last" => Some(false),
                    _ => return Err(error(crate::errors::MALFORMED_ORDER_BY_NULLS, "Malformed order-by nulls")),
                };
                (self.parse_expr(expression)?, descending, nulls_first)
            } else { (self.parse_expr(arg)?, false, None) };
            Ok(OrderSpec { expression, descending, nulls_first })
        }).collect::<Result<_>>()?),
        "limit" | "offset" => {
            let [count] = args else {
                return Err(if op == "limit" { error(crate::errors::LIMIT, "Limit can only take a single value") }
                    else { error(crate::errors::OFFSET, "Offset can only take a single value") });
            };
            if op == "limit" { Tail::Limit(self.parse_expr(count)?) } else { Tail::Offset(self.parse_expr(count)?) }
        }
        _ => return Err(error(crate::errors::UNKNOWN_QUERY_TAIL, format!("Unknown query tail: {op}"))),
    })
}

fn parse_clause(&self, form: &Edn) -> Result<Clause> {
    let (op, args) = form_list(form, crate::errors::MALFORMED_UNIFY_CLAUSE)?;
    Ok(match op {
        "from" | "rel" => Clause::Source(self.parse_query(form)?),
        "where" => Clause::Where(self.predicates(args)?),
        "with" => Clause::With(self.binding_forms(args.iter(), BindingSpec::Variable)?),
        "unnest" => Clause::Unnest(self.unnest(args, BindingSpec::Variable)?),
        "join" | "left-join" => {
            let ([query] | [query, _]) = args else { return Err(error(crate::errors::MALFORMED_BIND, "Join requires a query and optional binding vector")); };
            let bind = args.get(1).filter(|form| !matches!(form.kind, EdnKind::Nil));
            if bind.is_some_and(|form| form.vector().is_none()) {
                return Err(error(crate::errors::MALFORMED_BIND, "Malformed bind"));
            }
            let (query, arguments) = self.query_arguments(query)?;
            let bindings = bind.map(|form| self.output_bindings(form)).transpose()?.unwrap_or_default();
            Clause::Join { left: op == "left-join", query, arguments, bindings }
        }
        _ => return Err(error(crate::errors::UNKNOWN_UNIFY_CLAUSE, format!("Unknown unify clause: {op}"))),
    })
}

fn query_arguments(&self, form: &Edn) -> Result<(Query, Option<Vec<Expr>>)> {
    let (query, arguments) = if let Some(forms) = form.vector() {
        let Some((query, arguments)) = forms.split_first() else { return Err(error(crate::errors::MALFORMED_SUBQUERY, "Empty query application")); };
        (self.parse_query(query)?, Some(arguments.iter().map(|argument| self.parse_expr(argument)).collect::<Result<Vec<_>>>()?))
    } else { (self.parse_query(form)?, None) };
    let arity = if let Query::Function { parameters, .. } = &query { parameters.len() } else { 0 };
    if arguments.as_ref().is_some_and(|arguments| arguments.len() != arity) { return Err(error(crate::errors::SUBQUERY_ARITY_ERROR, "Subquery arity error")); }
    Ok((query, arguments))
}

fn predicates(&self, args: &[Edn]) -> Result<Vec<Expr>> {
    if args.is_empty() { return Err(error(crate::errors::MALFORMED_WHERE, "Where must contain at least one predicate")); }
    args.iter().map(|value| self.parse_expr(value)).collect()
}

fn output_bindings(&self, form: &Edn) -> Result<Vec<Binding>> {
    self.binding_forms(form.vector().ok_or_else(|| error(crate::errors::MALFORMED_BIND, "Malformed bind"))?.iter(), BindingSpec::Output)
}

fn binding_forms<'a>(&self, forms: impl IntoIterator<Item = &'a Edn>, spec: BindingSpec) -> Result<Vec<Binding>> {
    let mut result = Vec::new();
    for form in forms {
        match &form.kind {
            EdnKind::Symbol(name) if !matches!(spec, BindingSpec::Variable) => {
                let name = self.symbol_name(name)?;
                result.push(Binding { expression: Expr::LogicVariable(name.clone()), name });
            }
            EdnKind::Map(entries) => for (key, value) in entries {
                let name = match spec {
                    BindingSpec::Variable => key.symbol().map(|name| self.symbol_name(name)).transpose()?
                        .ok_or_else(|| error(crate::errors::MALFORMED_VAR_SPEC, "Attribute in var spec must be symbol")),
                    BindingSpec::Column => key.keyword().map(str::to_owned)
                        .ok_or_else(|| error(crate::errors::MALFORMED_COL_SPEC, "Attribute in col spec must be keyword")),
                    BindingSpec::Output => key.keyword().map(str::to_owned)
                        .ok_or_else(|| error(crate::errors::MALFORMED_BIND_SPEC, "Attribute in bind spec must be keyword")),
                }?;
                result.push(Binding { name, expression: self.parse_expr(value)? });
            },
            _ => return Err(match spec {
                BindingSpec::Variable => error(crate::errors::MALFORMED_VAR_SPEC, "Var specs must be pairs of bindings"),
                BindingSpec::Column => error(crate::errors::MALFORMED_COL_SPEC, "Short form of col spec must be a symbol"),
                BindingSpec::Output => error(crate::errors::MALFORMED_BIND_SPEC, "Bind spec must be a symbol or a map"),
            }),
        }
    }
    Ok(result)
}

fn unnest(&self, args: &[Edn], spec: BindingSpec) -> Result<Binding> {
    if !matches!(args, [binding] if binding.map().is_some_and(|entries| entries.len() == 1)) { return Err(error(crate::errors::UNNEST, "Unnest takes only a single binding")); }
    self.binding_forms(args.iter(), spec)?.pop().ok_or_else(|| error(crate::errors::UNNEST, "Missing unnest binding"))
}

fn parse_temporal(&self, form: &Edn) -> Result<TemporalFilter> {
    if form.keyword() == Some("all-time") { return Ok(TemporalFilter::All); }
    let (op, args) = form_list(form, crate::errors::MALFORMED_TEMPORAL_FILTER)?;
    Ok(match (op, args) {
        ("at", [at]) => TemporalFilter::At(self.temporal_time(at)?.unwrap_or_else(current_time)),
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

fn optional_expr(&self, form: &Edn) -> Result<Option<Expr>> { if matches!(form.kind, EdnKind::Nil) { Ok(None) } else { self.parse_expr(form).map(Some) } }
}
fn current_time() -> Expr { Expr::Call { function: "current-timestamp".into(), arguments: Vec::new() } }
fn expression_map_key(form: &Edn) -> Result<String> {
    if let Some(name) = form.keyword() { return Ok(name.to_owned()); }
    let text = crate::cast::field_name(form)?;
    let mut chars = text.chars();
    if !chars.next().is_some_and(|first| first.len_utf16() == 1) {
        return Err(error(crate::errors::MALFORMED_COL_SPEC, "Expression map key must have a removable leading UTF-16 code unit"));
    }
    Ok(chars.as_str().to_owned())
}

fn keyword<'a>(form: &'a Edn, code: rtdb_value::error::Code) -> Result<&'a str> { form.keyword().ok_or_else(|| error(code, "Expected a keyword")) }
fn check_options(form: &Edn, allowed: &[&str]) -> Result<()> {
    for (key, _) in form.map().unwrap_or_default() {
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
        EdnKind::Symbol(name) if name.starts_with('%') => {
            let index = anonymous_index(name)?;
            *maximum = (*maximum).max(index);
        }
        EdnKind::List(values) | EdnKind::Vector(values) | EdnKind::Set(values) => for value in values { anonymous_parameters(value, maximum)?; },
        EdnKind::Map(entries) => for (key, value) in entries { anonymous_parameters(key, maximum)?; anonymous_parameters(value, maximum)?; },
        EdnKind::Tagged { value, .. } => anonymous_parameters(value, maximum)?,
        EdnKind::AnonymousFunction(_) => return Err(error(crate::errors::MALFORMED_FN_PARAMS, "Nested anonymous query functions are not supported by the EDN reader")),
        _ => {}
    }
    Ok(())
}

fn anonymous_index(name: &str) -> Result<usize> {
    if name == "%" { return Ok(1); }
    let index = name.strip_prefix('%').and_then(|index| index.parse::<usize>().ok()).ok_or_else(|| error(crate::errors::MALFORMED_FN_PARAMS, "Anonymous query parameters must be positional"))?;
    if !(1..=1024).contains(&index) { return Err(error(crate::errors::MALFORMED_FN_PARAMS, "Anonymous parameter index is outside 1..1024")); }
    Ok(index)
}
