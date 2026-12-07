use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::derived::{BuiltDerived, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy};
use rtdb_format::derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern};
use rtdb_plan::{AccessClaim, BoundParameters, BuiltinFunction, ClaimContext, ClaimProvider, ClaimShape, Expr, Fixed, ParameterIndex};
use rtdb_query::{Decline, IndexReader, PartitionReadContext, ReadOutcome, SideIndexPlugin};
use rtdb_text::Analyzer;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, value::Value};
use tokio_util::sync::CancellationToken;

pub const SEARCH_KIND: KindId = KindId::literal("search");
pub const SEARCH_FORMAT: FormatGeneration = FormatGeneration::new(17).unwrap();

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: SEARCH_KIND,
    format: SEARCH_FORMAT,
    owner: OwnerPolicy::Trie,
};

/// Validated search declaration spec stored as opaque bytes on [`IndexDeclaration::spec`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchSpec {
    pub analyzer: Analyzer,
    pub history: bool,
}

impl SearchSpec {
    pub fn encode(&self) -> Vec<u8> {
        let analyzer = self.analyzer.name().as_bytes();
        let mut out = Vec::with_capacity(3 + analyzer.len());
        out.push(1); // spec version
        out.push(u8::from(self.history));
        out.push(analyzer.len() as u8);
        out.extend_from_slice(analyzer);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 3 || bytes[0] != 1 {
            return Err(Anomaly::incorrect("rtdb.search/invalid-spec", "Malformed search index specification"));
        }
        let history = match bytes[1] {
            0 => false,
            1 => true,
            _ => return Err(Anomaly::incorrect("rtdb.search/invalid-spec", "Invalid search history flag")),
        };
        let len = usize::from(bytes[2]);
        if bytes.len() != 3 + len {
            return Err(Anomaly::incorrect("rtdb.search/invalid-spec", "Truncated search analyzer specification"));
        }
        let name = std::str::from_utf8(&bytes[3..])
            .map_err(|_| Anomaly::incorrect("rtdb.search/invalid-spec", "Search analyzer name is not UTF-8"))?;
        let analyzer = Analyzer::require(name)?;
        Ok(Self { analyzer, history })
    }
}

/// Statistics carried by a search `Ordered` claim over pass I's `Fixed<T>` (cross-pass X3r''').
///
/// Only absent, literal, and bare bound-parameter statistics admit an ordered claim; computed
/// expressions, casts, and scalar subqueries stay on the exact `Union` route with no decline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClaimStatistics {
    Unit,
    Supplied {
        documents: Fixed<i64>,
        tokens: Fixed<i64>,
        frequencies: Fixed<Vec<i64>>,
    },
}

/// Resolved scorer statistics computed solely from `SEARCH_SCORE`'s arguments, never from the cut's corpus (X3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScorerStatistics {
    Unit,
    Supplied {
        documents: u64,
        tokens: u64,
        frequencies: Vec<u64>,
    },
}

impl ClaimStatistics {
    pub fn from_score_args(args: &[Expr]) -> Option<Self> {
        match args {
            [_, _] | [_, _, _] => Some(Self::Unit),
            [_, _, documents, tokens, frequencies] => {
                let documents = fixed_i64(documents)?;
                let tokens = fixed_i64(tokens)?;
                let frequencies = fixed_i64_list(frequencies)?;
                Some(Self::Supplied { documents, tokens, frequencies })
            }
            _ => None,
        }
    }

    pub fn resolve(&self, parameters: &BoundParameters) -> Result<Option<ScorerStatistics>> {
        match self {
            Self::Unit => Ok(Some(ScorerStatistics::Unit)),
            Self::Supplied { documents, tokens, frequencies } => {
                let docs = parameters.resolve_fixed_i64(documents)?;
                let toks = parameters.resolve_fixed_i64(tokens)?;
                if docs <= 0 || toks <= 0 {
                    return Ok(None);
                }
                let freqs = match frequencies {
                    Fixed::Literal(values) => values.clone(),
                    Fixed::Parameter(idx) => decode_i64_list(parameters.get(*idx)?)?,
                };
                if freqs.iter().any(|&f| f < 0) {
                    return Ok(None);
                }
                Ok(Some(ScorerStatistics::Supplied {
                    documents: docs as u64,
                    tokens: toks as u64,
                    frequencies: freqs.into_iter().map(|v| v as u64).collect(),
                }))
            }
        }
    }

    pub fn is_admitted_literal_domain(&self) -> bool {
        match self {
            Self::Unit => true,
            Self::Supplied { documents, tokens, frequencies } => {
                let docs_ok = documents.as_literal().is_none_or(|&d| d > 0);
                let toks_ok = tokens.as_literal().is_none_or(|&t| t > 0);
                let freqs_ok = frequencies.as_literal().is_none_or(|list| list.iter().all(|&f| f >= 0));
                docs_ok && toks_ok && freqs_ok
            }
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Unit => out.push(0),
            Self::Supplied { documents, tokens, frequencies } => {
                out.push(1);
                encode_fixed_i64(&mut out, documents);
                encode_fixed_i64(&mut out, tokens);
                match frequencies {
                    Fixed::Literal(values) => {
                        out.push(0);
                        out.extend_from_slice(&(values.len() as u32).to_be_bytes());
                        for value in values {
                            out.extend_from_slice(&value.to_be_bytes());
                        }
                    }
                    Fixed::Parameter(index) => {
                        out.push(1);
                        out.extend_from_slice(&(index.0 as u64).to_be_bytes());
                    }
                }
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid = || Anomaly::incorrect("rtdb.search/invalid-claim", "Malformed search claim statistics");
        let (&tag, mut rest) = bytes.split_first().ok_or_else(invalid)?;
        match tag {
            0 if rest.is_empty() => Ok(Self::Unit),
            1 => {
                let documents = decode_fixed_i64(&mut rest).ok_or_else(invalid)?;
                let tokens = decode_fixed_i64(&mut rest).ok_or_else(invalid)?;
                let (&list_tag, tail) = rest.split_first().ok_or_else(invalid)?;
                rest = tail;
                let frequencies = match list_tag {
                    0 => {
                        if rest.len() < 4 { return Err(invalid()); }
                        let count = u32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
                        rest = &rest[4..];
                        if rest.len() != count.saturating_mul(8) { return Err(invalid()); }
                        let mut values = Vec::with_capacity(count);
                        for chunk in rest.chunks_exact(8) {
                            values.push(i64::from_be_bytes(chunk.try_into().unwrap()));
                        }
                        Fixed::Literal(values)
                    }
                    1 => {
                        if rest.len() != 8 { return Err(invalid()); }
                        Fixed::Parameter(ParameterIndex(u64::from_be_bytes(rest.try_into().unwrap()) as usize))
                    }
                    _ => return Err(invalid()),
                };
                Ok(Self::Supplied { documents, tokens, frequencies })
            }
            _ => Err(invalid()),
        }
    }
}

fn fixed_i64(expr: &Expr) -> Option<Fixed<i64>> {
    match expr {
        Expr::Literal(value) => rtdb_value::numeric::integer(value)
            .and_then(|v| i64::try_from(v).ok())
            .map(Fixed::Literal),
        Expr::Parameter { index, .. } => Some(Fixed::Parameter(ParameterIndex(*index))),
        _ => None,
    }
}

fn fixed_i64_list(expr: &Expr) -> Option<Fixed<Vec<i64>>> {
    match expr {
        Expr::Parameter { index, .. } => Some(Fixed::Parameter(ParameterIndex(*index))),
        Expr::Literal(value) => decode_i64_list(value).ok().map(Fixed::Literal),
        Expr::List(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                let Expr::Literal(value) = item else { return None; };
                let number = rtdb_value::numeric::integer(value).and_then(|v| i64::try_from(v).ok())?;
                values.push(number);
            }
            Some(Fixed::Literal(values))
        }
        _ => None,
    }
}

fn decode_i64_list(value: &Value) -> Result<Vec<i64>> {
    let invalid = || Anomaly::incorrect("rtdb.search/invalid-statistics", "Term frequency statistics must be an integer list");
    let list = value.list_view().ok_or_else(invalid)?;
    let mut values = Vec::with_capacity(list.len());
    for index in 0..list.len() {
        let item = list.get(index).ok_or_else(invalid)?;
        let number = rtdb_value::numeric::integer(item.as_ref())
            .and_then(|v| i64::try_from(v).ok())
            .ok_or_else(invalid)?;
        values.push(number);
    }
    Ok(values)
}

fn encode_fixed_i64(out: &mut Vec<u8>, value: &Fixed<i64>) {
    match value {
        Fixed::Literal(v) => {
            out.push(0);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Fixed::Parameter(idx) => {
            out.push(1);
            out.extend_from_slice(&(idx.0 as u64).to_be_bytes());
        }
    }
}

fn decode_fixed_i64(input: &mut &[u8]) -> Option<Fixed<i64>> {
    let (&tag, rest) = input.split_first()?;
    if rest.len() < 8 { return None; }
    let raw: [u8; 8] = rest[..8].try_into().ok()?;
    *input = &rest[8..];
    match tag {
        0 => Some(Fixed::Literal(i64::from_be_bytes(raw))),
        1 => Some(Fixed::Parameter(ParameterIndex(u64::from_be_bytes(raw) as usize))),
        _ => None,
    }
}

pub struct SearchSpecCodec;

impl IndexSpec for SearchSpecCodec {
    fn kind(&self) -> KindId { SEARCH_KIND }

    fn validate(
        &self,
        _table: &TableRef,
        name: &str,
        columns: &[String],
        partition_columns: &[String],
        options: &BTreeMap<String, Value>,
    ) -> Result<Vec<u8>> {
        IndexDeclaration::validate_name(name)?;
        if !(1..=16).contains(&columns.len()) || columns.iter().collect::<BTreeSet<_>>().len() != columns.len() {
            return Err(Anomaly::incorrect("rtdb.search/invalid-columns", "A search index requires 1 to 16 distinct columns"));
        }
        if !partition_columns.is_empty() {
            return Err(Anomaly::incorrect("rtdb.search/invalid-partition", "A search index does not support partition columns"));
        }
        let mut analyzer = Analyzer::Simple;
        let mut history = false;
        for (key, value) in options {
            match key.as_str() {
                "analyzer" => {
                    let Value::Utf8(name) = value else {
                        return Err(Anomaly::incorrect("rtdb.search/invalid-option", "Search analyzer option must be a string"));
                    };
                    analyzer = Analyzer::require(name)?;
                }
                "history" => {
                    let Value::Bool(flag) = value else {
                        return Err(Anomaly::incorrect("rtdb.search/invalid-option", "Search history option must be a boolean"));
                    };
                    history = *flag;
                }
                unknown => {
                    return Err(Anomaly::incorrect("rtdb.search/unknown-option", format!("Unknown search index option: {unknown}")));
                }
            }
        }
        Ok(SearchSpec { analyzer, history }.encode())
    }

    fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>> {
        let decoded = SearchSpec::decode(spec)?;
        Ok(BTreeMap::from([
            ("analyzer".into(), decoded.analyzer.name().into()),
            ("history".into(), decoded.history.to_string()),
        ]))
    }
}

pub struct SearchClaimProvider;

impl ClaimProvider for SearchClaimProvider {
    fn kind(&self) -> KindId { SEARCH_KIND }

    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
        let mut claims = Vec::new();
        for declaration in context.declarations {
            if declaration.kind != SEARCH_KIND || declaration.table != context.table.name.table {
                continue;
            }
            let Ok(spec) = SearchSpec::decode(&declaration.spec) else { continue; };
            if let Some([first, ..]) = context.order_by
                && first.descending
                && let Expr::Call { name, args, .. } = &first.expr
                && name.is(BuiltinFunction::SearchScore)
                && let Some(Expr::Column { name: col_name, .. }) = args.first()
                && declaration.columns.iter().any(|c| c == col_name)
                && args.get(1).is_some_and(|query| matches!(query, Expr::Literal(_) | Expr::Parameter { .. }))
                && rtdb_plan::call_analyzer(name, args).ok() == Some(spec.analyzer)
                && let Some(stats) = ClaimStatistics::from_score_args(args)
                && stats.is_admitted_literal_domain()
            {
                claims.push(AccessClaim {
                    kind: SEARCH_KIND,
                    declaration_name: declaration.name.clone(),
                    declaration_generation: declaration.generation,
                    shape: ClaimShape::Ordered {
                        order_key: first.expr.clone(),
                        descending: first.descending,
                        nulls_first: first.nulls_first,
                    },
                    cost: 10,
                    payload: stats.encode(),
                });
            }
            if context.predicates.iter().any(|predicate| matches_search_predicate(predicate, &declaration.columns, spec.analyzer)) {
                claims.push(AccessClaim {
                    kind: SEARCH_KIND,
                    declaration_name: declaration.name.clone(),
                    declaration_generation: declaration.generation,
                    shape: ClaimShape::Narrow,
                    cost: 20,
                    payload: Vec::new(),
                });
            }
        }
        claims
    }
}

fn matches_search_predicate(expr: &Expr, columns: &[String], analyzer: Analyzer) -> bool {
    match expr {
        Expr::Binary { op: rtdb_plan::BinaryOp::And, left, right } => {
            matches_search_predicate(left, columns, analyzer) || matches_search_predicate(right, columns, analyzer)
        }
        Expr::Call { name, args, .. } if name.is(BuiltinFunction::Match) => {
            matches!(args.first(), Some(Expr::Column { name: col, .. }) if columns.iter().any(|c| c == col))
                && args.get(1).is_some_and(|query| matches!(query, Expr::Literal(_) | Expr::Parameter { .. }))
                && rtdb_plan::call_analyzer(name, args).ok() == Some(analyzer)
        }
        _ => false,
    }
}

pub struct SearchReader;

#[async_trait]
impl IndexReader for SearchReader {
    fn kind(&self) -> KindId { SEARCH_KIND }

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome> {
        let _spec = SearchSpec::decode(&declaration.spec)?;
        if matches!(claim.shape, ClaimShape::Ordered { .. }) {
            let stats = ClaimStatistics::decode(&claim.payload)?;
            if stats.resolve(partition.parameters)?.is_none() {
                return Ok(ReadOutcome::Decline(Decline::NotCovered));
            }
        }
        Ok(ReadOutcome::Decline(Decline::NotCovered))
    }
}

pub struct SearchDerivedBuilder;

#[async_trait]
impl DerivedBuilder for SearchDerivedBuilder {
    fn descriptor(&self) -> KindDescriptor { DESCRIPTOR }

    async fn build(
        &self,
        declaration: Option<&IndexDeclaration>,
        owner: &OwnerEvents,
        stager: &dyn DerivedStager,
        cancellation: &CancellationToken,
    ) -> Result<BuiltDerived> {
        let declaration = declaration.ok_or_else(|| {
            Anomaly::incorrect("rtdb.search/missing-declaration", "Search builder requires an index declaration")
        })?;
        let spec = SearchSpec::decode(&declaration.spec)?;
        if cancellation.is_cancelled() {
            return Err(Anomaly::interrupted("rtdb.search/cancelled", "Search build cancelled"));
        }
        let mut payload = Vec::new();
        payload.extend_from_slice(b"RTDBSRCH");
        payload.extend_from_slice(&SEARCH_FORMAT.get().to_be_bytes());
        payload.extend_from_slice(&spec.encode());
        payload.extend_from_slice(&(owner.pages.len() as u32).to_be_bytes());
        let object = stager.stage_bytes(&payload)?;
        Ok(BuiltDerived { object, read: ReadPattern::Ranged, receipt: Vec::new() })
    }
}

pub fn search_plugin() -> SideIndexPlugin {
    SideIndexPlugin {
        descriptor: DESCRIPTOR,
        spec: Arc::new(SearchSpecCodec),
        claims: Arc::new(SearchClaimProvider),
        reader: Arc::new(SearchReader),
        builder: Arc::new(SearchDerivedBuilder),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_plan::{ColumnId, FunctionId, QualifiedTable, SortExpr, TableBinding};
    use rtdb_value::{logical::{LogicalType, ScalarType}, ordered::StructFields};

    #[test]
    fn search_spec_codec_validates_and_renders_options() {
        let codec = SearchSpecCodec;
        let table = TableRef::new("public", "docs");
        let options = BTreeMap::from([
            ("analyzer".into(), Value::Utf8("english_stop".into())),
            ("history".into(), Value::Bool(true)),
        ]);
        let bytes = codec.validate(&table, "docs_body", &["body".into()], &[], &options).unwrap();
        let rendered = codec.render(&bytes).unwrap();
        assert_eq!(rendered.get("analyzer").map(String::as_str), Some("english_stop"));
        assert_eq!(rendered.get("history").map(String::as_str), Some("true"));

        let unknown = BTreeMap::from([("bogus".into(), Value::Bool(true))]);
        assert!(codec.validate(&table, "docs_body", &["body".into()], &[], &unknown).is_err());
    }

    #[test]
    fn claim_statistics_admits_unit_literal_and_bare_parameter_only() {
        let col = Expr::Column { id: ColumnId(0), name: "body".into(), data_type: LogicalType::Scalar(ScalarType::Utf8) };
        let q = Expr::Literal(Value::Utf8("rust".into()));
        assert_eq!(ClaimStatistics::from_score_args(&[col.clone(), q.clone()]), Some(ClaimStatistics::Unit));

        let lit_stats = ClaimStatistics::from_score_args(&[
            col.clone(),
            q.clone(),
            Expr::Literal(Value::I64(100)),
            Expr::Literal(Value::I64(500)),
            Expr::List(vec![Expr::Literal(Value::I64(7))]),
        ]).unwrap();
        assert!(lit_stats.is_admitted_literal_domain());
        assert_eq!(ClaimStatistics::decode(&lit_stats.encode()).unwrap(), lit_stats);

        let param_stats = ClaimStatistics::from_score_args(&[
            col.clone(),
            q.clone(),
            Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) },
            Expr::Parameter { index: 1, data_type: LogicalType::Scalar(ScalarType::I64) },
            Expr::Parameter { index: 2, data_type: LogicalType::list(LogicalType::Scalar(ScalarType::I64)) },
        ]).unwrap();
        let bound = BoundParameters::bind(&[], vec![
            Value::I64(10),
            Value::I64(50),
            Value::list(vec![Value::I64(3)]),
        ]).unwrap();
        assert_eq!(
            param_stats.resolve(&bound).unwrap(),
            Some(ScorerStatistics::Supplied { documents: 10, tokens: 50, frequencies: vec![3] })
        );

        // Computed expression in statistics slot must admit no ordered claim (X3r''').
        let computed = Expr::Binary {
            op: rtdb_plan::BinaryOp::Add,
            left: Box::new(Expr::Literal(Value::I64(1))),
            right: Box::new(Expr::Literal(Value::I64(2))),
        };
        assert_eq!(
            ClaimStatistics::from_score_args(&[col, q, computed, Expr::Literal(Value::I64(50)), Expr::List(vec![])]),
            None
        );
    }

    #[test]
    fn search_claim_provider_proposes_ordered_claim_for_fixed_stats_and_declines_out_of_domain_literals() {
        let table = TableBinding::new(
            QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") },
            None,
            StructFields::from([("body".into(), LogicalType::Scalar(ScalarType::Utf8))]),
        );
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "docs_body".into(),
            kind: SEARCH_KIND,
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: 4,
            spec: SearchSpec { analyzer: Analyzer::Simple, history: false }.encode(),
        };
        let col = Expr::Column { id: ColumnId(0), name: "body".into(), data_type: LogicalType::Scalar(ScalarType::Utf8) };
        let order_ok = SortExpr {
            expr: Expr::Call {
                name: FunctionId::Builtin(BuiltinFunction::SearchScore),
                args: vec![col.clone(), Expr::Literal(Value::Utf8("hello".into()))],
                return_type: LogicalType::Scalar(ScalarType::F64),
            },
            descending: true,
            nulls_first: false,
        };
        let context = ClaimContext {
            table: &table,
            predicates: &[],
            order_by: Some(&[order_ok]),
            declarations: std::slice::from_ref(&declaration),
        };
        let claims = SearchClaimProvider.propose(&context);
        assert_eq!(claims.len(), 1);
        assert!(matches!(claims[0].shape, ClaimShape::Ordered { .. }));

        // Negative document count literal is outside admitted weight domain -> no claim.
        let order_bad = SortExpr {
            expr: Expr::Call {
                name: FunctionId::Builtin(BuiltinFunction::SearchScore),
                args: vec![
                    col,
                    Expr::Literal(Value::Utf8("hello".into())),
                    Expr::Literal(Value::I64(-1)),
                    Expr::Literal(Value::I64(10)),
                    Expr::List(vec![Expr::Literal(Value::I64(1))]),
                ],
                return_type: LogicalType::Scalar(ScalarType::F64),
            },
            descending: true,
            nulls_first: false,
        };
        let bad_context = ClaimContext {
            table: &table,
            predicates: &[],
            order_by: Some(&[order_bad]),
            declarations: std::slice::from_ref(&declaration),
        };
        assert!(SearchClaimProvider.propose(&bad_context).is_empty());
    }
}
