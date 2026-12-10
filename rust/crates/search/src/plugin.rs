use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::derived::{BuiltDerived, CancelCheck, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy};
use rtdb_fold_persisted::index::sql::{SEARCH_KIND, captured_sections};
use rtdb_format::derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern};
use rtdb_plan::{AccessClaim, ClaimContext, ClaimProvider, ClaimShape, Expr, Fixed, ParameterIndex, ScalarId};
use rtdb_query_scan::side_index::{IndexAnswer, IndexReader, OrderedEntry, PartitionReadContext, SideIndexPlugin};
use rtdb_query_scan::CandidateIids;
use rtdb_typed::index::{
    projection::{TEXT_DOCUMENT, TEXT_TERM, VersionId},
    section::{IndexRead, ScanDirection, SignedEntry},
};
use rtdb_text::{Analyzer, query::Query, score::{Scorer, Statistics}, spec::SearchSpec};
use rtdb_value::{
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    index_key::{ordered_bytes, ordered_place, prefix_range},
    order::{Direction, OrderBound, OrderKey, OwnedOrderKey, TotalF64},
    time::TemporalBounds,
    value::Value,
};

pub const SEARCH_FORMAT: FormatGeneration = FormatGeneration::new(17).unwrap();

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: SEARCH_KIND,
    format: SEARCH_FORMAT,
    owner: OwnerPolicy::Trie,
};

/// Opaque payload carried on a search [`AccessClaim`] so [`SearchReader::read`] resolves every parameter
/// directly from the bound parameters without evaluating expressions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchClaimPayload {
    pub column: String,
    pub query: Fixed<String>,
}

impl SearchClaimPayload {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.push(2); // payload version
        out.extend_from_slice(&(self.column.len() as u32).to_be_bytes());
        out.extend_from_slice(self.column.as_bytes());
        match &self.query {
            Fixed::Literal(text) => {
                out.push(0);
                out.extend_from_slice(&(text.len() as u32).to_be_bytes());
                out.extend_from_slice(text.as_bytes());
            }
            Fixed::Parameter(idx) => {
                out.push(1);
                out.extend_from_slice(&(idx.0 as u64).to_be_bytes());
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid = || Anomaly::from_code(crate::errors::INVALID_CLAIM, "Malformed search claim payload");
        let (&version, mut rest) = bytes.split_first().ok_or_else(invalid)?;
        if version != 2 || rest.len() < 4 {
            return Err(invalid());
        }
        let col_len = u32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
        rest = &rest[4..];
        if rest.len() < col_len {
            return Err(invalid());
        }
        let column = std::str::from_utf8(&rest[..col_len]).map_err(|_| invalid())?.to_owned();
        rest = &rest[col_len..];

        let (&query_tag, tail) = rest.split_first().ok_or_else(invalid)?;
        rest = tail;
        let query = match query_tag {
            0 => {
                if rest.len() < 4 { return Err(invalid()); }
                let len = u32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
                rest = &rest[4..];
                if rest.len() < len { return Err(invalid()); }
                let text = std::str::from_utf8(&rest[..len]).map_err(|_| invalid())?.to_owned();
                rest = &rest[len..];
                Fixed::Literal(text)
            }
            1 => {
                if rest.len() < 8 { return Err(invalid()); }
                let idx = u64::from_be_bytes(rest[..8].try_into().unwrap()) as usize;
                rest = &rest[8..];
                Fixed::Parameter(ParameterIndex(idx))
            }
            _ => return Err(invalid()),
        };

        if !rest.is_empty() { return Err(invalid()); }
        Ok(Self { column, query })
    }
}

fn fixed_text(expr: &Expr) -> Option<Fixed<String>> {
    match expr {
        Expr::Literal(Value::Utf8(text)) => Some(Fixed::Literal(text.clone())),
        Expr::Parameter { index, .. } => Some(Fixed::Parameter(ParameterIndex(*index))),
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
        if !(1..=16).contains(&columns.len())
            || columns.iter().collect::<BTreeSet<_>>().len() != columns.len()
            || columns.iter().any(|col| rtdb_format::SystemColumn::is_reserved_name(col) || col == "_id")
        {
            return Err(Anomaly::from_code(crate::errors::INVALID_COLUMNS, "A search index requires 1 to 16 distinct stored columns"));
        }
        if !partition_columns.is_empty() {
            return Err(Anomaly::from_code(crate::errors::INVALID_PARTITION, "A search index does not support partition columns"));
        }
        let mut analyzer = Analyzer::Simple;
        let mut history = false;
        for (key, value) in options {
            match key.as_str() {
                "analyzer" => {
                    let Value::Utf8(name) = value else {
                        return Err(Anomaly::from_code(crate::errors::INVALID_OPTION, "Search analyzer option must be a string"));
                    };
                    analyzer = Analyzer::require(name)?;
                }
                "history" => {
                    let Value::Bool(flag) = value else {
                        return Err(Anomaly::from_code(crate::errors::INVALID_OPTION, "Search history option must be a boolean"));
                    };
                    history = *flag;
                }
                unknown => {
                    return Err(Anomaly::from_code(crate::errors::UNKNOWN_OPTION, format!("Unknown search index option: {unknown}")));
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
                && let Expr::Call { dispatch, args, .. } = &first.expr
                && dispatch.scalar_id() == ScalarId::SearchScore
                && let Some(Expr::Column { id, .. }) = args.first()
                && let Some(col_name) = context.column_name(*id)
                && declaration.columns.iter().any(|c| c == col_name)
                && let Some(query) = args.get(1).and_then(fixed_text)
                && rtdb_plan::call_analyzer(dispatch.scalar_id(), args).ok() == Some(spec.analyzer)
                && matches!(args.len(), 2 | 3)
            {
                let payload = SearchClaimPayload {
                    column: col_name.to_owned(),
                    query,
                };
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
                    payload: payload.encode(),
                });
            }
            if let Some((col_name, query)) = context
                .predicates
                .iter()
                .find_map(|predicate| find_search_predicate(predicate, &declaration.columns, spec.analyzer, context))
            {
                let payload = SearchClaimPayload {
                    column: col_name.to_owned(),
                    query,
                };
                claims.push(AccessClaim {
                    kind: SEARCH_KIND,
                    declaration_name: declaration.name.clone(),
                    declaration_generation: declaration.generation,
                    shape: ClaimShape::Narrow,
                    cost: 20,
                    payload: payload.encode(),
                });
            }
        }
        claims
    }
}

fn find_search_predicate<'a>(
    expr: &'a Expr,
    columns: &[String],
    analyzer: Analyzer,
    context: &ClaimContext<'a>,
) -> Option<(&'a str, Fixed<String>)> {
    match expr {
        Expr::Binary { op: rtdb_plan::BinaryOp::And, left, right } => {
            find_search_predicate(left, columns, analyzer, context)
                .or_else(|| find_search_predicate(right, columns, analyzer, context))
        }
        Expr::Call { dispatch, args, .. } if dispatch.scalar_id() == ScalarId::Match => {
            let Expr::Column { id, .. } = args.first()? else { return None; };
            let col = context.column_name(*id)?;
            if !columns.iter().any(|c| c == col) {
                return None;
            }
            if rtdb_plan::call_analyzer(dispatch.scalar_id(), args).ok() != Some(analyzer) {
                return None;
            }
            let query = args.get(1).and_then(fixed_text)?;
            Some((col, query))
        }
        _ => None,
    }
}

pub struct SearchReader;

fn term_entries<'read, 'section>(
    read: &'read IndexRead<'section>, term: &str, bounds: TemporalBounds, now: i64,
) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
    let mut prefix = ordered_place(b"");
    prefix.push(TEXT_TERM);
    ordered_bytes(term.as_bytes(), &mut prefix);
    read.entries_bitemporal(&prefix_range(prefix), ScanDirection::Forward, bounds, now)
}

fn document_entries<'read, 'section>(
    read: &'read IndexRead<'section>, bounds: TemporalBounds, now: i64,
) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
    let mut prefix = ordered_place(b"");
    prefix.push(TEXT_DOCUMENT);
    read.entries_bitemporal(&prefix_range(prefix), ScanDirection::Forward, bounds, now)
}

fn document_candidates(read: &IndexRead<'_>, partition: &PartitionReadContext<'_>, now: i64) -> Result<IndexAnswer> {
    let mut charge = partition.memory.reserve(0)?;
    let admission = Arc::get_mut(&mut charge).expect("the reader owns the document reservation");
    let mut iids = BTreeSet::new();
    for entry in document_entries(read, partition.bounds, now) {
        check_cancellation(partition)?;
        let iid = Iid(entry.version.iid);
        if !iids.contains(&iid) {
            admission.grow_to(admission.bytes().saturating_add(64))?;
            iids.insert(iid);
        }
    }
    Ok(IndexAnswer::Candidates(CandidateIids::from_set(iids, partition.memory)?))
}

fn term_counts(entry: &SignedEntry) -> Result<(u32, u32)> {
    let ([frequency, length, _, _], []) = entry.payload.as_chunks::<4>() else {
        return Err(Anomaly::from_code(rtdb_typed::errors::CORRUPT_SECTION, "Invalid SQL search section payload"));
    };
    Ok((u32::from_be_bytes(*frequency), u32::from_be_bytes(*length)))
}

fn check_cancellation(partition: &PartitionReadContext<'_>) -> Result<()> {
    if partition.cancellation.is_cancelled() {
        return Err(Anomaly::from_code(crate::errors::CANCELLED, "Search read cancelled"));
    }
    Ok(())
}

#[async_trait]
impl IndexReader for SearchReader {
    fn kind(&self) -> KindId { SEARCH_KIND }

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<IndexAnswer> {
        let spec = SearchSpec::decode(&declaration.spec)?;
        let payload = SearchClaimPayload::decode(&claim.payload)?;
        let ordinal = declaration.columns.iter().position(|column| column == &payload.column)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_CLAIM, "The search claim names an undeclared column"))?;
        let text = partition.parameters.resolve_fixed_text(&payload.query)?;
        check_cancellation(partition)?;
        let range = prefix_range(ordered_place(b""));
        let held = captured_sections(
            partition.partition.read(), partition.storage, partition.memory, declaration, ordinal, &range,
        ).await?;
        let read = held.read();
        let now = partition.partition.read().cut().system_time.0;
        let query = Query::analyzed(spec.analyzer, text).ok().filter(Query::supports_postings_intersection);
        let Some(query) = query else { return document_candidates(&read, partition, now); };
        let mut charge = partition.memory.reserve(0)?;
        let allocation = Arc::get_mut(&mut charge).expect("the reader owns the posting reservation");
        match &claim.shape {
            ClaimShape::Narrow => {
                let mut hits = BTreeMap::<VersionId, usize>::new();
                for (offset, term) in query.terms().iter().enumerate() {
                    for entry in term_entries(&read, term, partition.bounds, now) {
                        check_cancellation(partition)?;
                        if offset == 0 {
                            allocation.grow_to(allocation.bytes().saturating_add(96))?;
                            hits.insert(entry.version, 1);
                        } else if let Some(seen) = hits.get_mut(&entry.version).filter(|seen| **seen == offset) {
                            *seen += 1;
                        }
                    }
                }
                let iids = hits.into_iter().filter(|(_, hits)| *hits == query.terms().len())
                    .map(|(version, _)| Iid(version.iid)).collect();
                Ok(IndexAnswer::Candidates(CandidateIids::from_set(iids, partition.memory)?))
            }
            ClaimShape::Ordered { descending: true, nulls_first, .. } => {
                // SQL's scalar has the same row-local weights as the bound.
                let scorer = Arc::new(Scorer::new(query, Statistics::Unit));
                let Some(rank) = scorer.for_ranking() else { return document_candidates(&read, partition, now); };
                let direction = Direction::new(true, *nulls_first);
                let mut scores = BTreeMap::<VersionId, f64>::new();
                for (offset, term) in scorer.query().terms().iter().enumerate() {
                    for entry in term_entries(&read, term, partition.bounds, now) {
                        check_cancellation(partition)?;
                        let (frequency, length) = term_counts(entry)?;
                        let bound = rank.term_bound(offset, frequency, length);
                        if !scores.contains_key(&entry.version) {
                            allocation.grow_to(allocation.bytes().saturating_add(96))?;
                        }
                        *scores.entry(entry.version).or_default() += bound;
                    }
                }

                let mut leading = BTreeMap::<Iid, OwnedOrderKey>::new();
                for document in document_entries(&read, partition.bounds, now) {
                    check_cancellation(partition)?;
                    let key = document_bound(
                        scores.remove(&document.version).unwrap_or_default(),
                        document.summary.length, *nulls_first,
                    );
                    let iid = Iid(document.version.iid);
                    if let Some(prior) = leading.get_mut(&iid) {
                        if direction.compare_key(&key, prior).is_lt() { *prior = key; }
                    } else {
                        allocation.grow_to(allocation.bytes().saturating_add(96))?;
                        leading.insert(iid, key);
                    }
                }

                let mut entries: Vec<_> = leading.into_iter().collect();
                entries.sort_by(|(left_iid, left), (right_iid, right)| direction.compare_row(left, *left_iid, right, *right_iid));
                let stream = futures::stream::iter(entries.into_iter().map(move |(iid, key)| {
                    let _held = &charge;
                    Ok(OrderedEntry { iid, bound: OrderBound::new(key, Some(iid), direction) })
                }));
                Ok(IndexAnswer::Ordered(Box::pin(stream)))
            }
            ClaimShape::Ordered { .. } => Err(Anomaly::from_code(crate::errors::INVALID_CLAIM, "Search bounds require descending scores")),
        }
    }
}

fn document_bound(score: f64, length: i64, nulls_first: bool) -> OwnedOrderKey {
    if length == 0 && nulls_first {
        OrderKey::Null
    } else {
        OrderKey::Float(TotalF64::new(score))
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
        cancellation: &dyn CancelCheck,
    ) -> Result<BuiltDerived> {
        let declaration = declaration.ok_or_else(|| {
            Anomaly::from_code(crate::errors::MISSING_DECLARATION, "Search builder requires an index declaration")
        })?;
        let spec = SearchSpec::decode(&declaration.spec)?;
        let (bytes, receipt) = crate::file::build_packed_search_tree(
            &declaration.columns,
            &declaration.spec,
            spec.analyzer,
            &owner.pages,
            &owner.memory,
            cancellation,
        )
        .await?;
        let object = stager.stage_bytes(&bytes)?;
        Ok(BuiltDerived {
            object,
            read: ReadPattern::Ranged,
            receipt: receipt.encode(),
        })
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
    use rtdb_plan::{ColumnId, Field, QualifiedTable, SortExpr, TableBinding};
    use rtdb_value::{logical::{LogicalType, ScalarType}, ordered::StructFields};

    #[test]
    fn signed_postings_retract_an_old_version_and_zero_scores_keep_a_sound_bound() {
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_typed::index::section::{EraseMask, Section};
        use rtdb_value::{position::TxId, time::{EventPosition, Interval}, timestamp::Timestamp};

        let declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "by_body".into(),
            kind: SEARCH_KIND,
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: 1,
            spec: SearchSpec::named("simple", true).unwrap().encode(),
        };
        let targets = rtdb_fold_persisted::index::sql::targets(&declaration, 0).unwrap();
        let put = |at, text: &str| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([1; 16]),
            system_from: Timestamp(10 * at),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("body".into(), Value::Utf8(text.into()))])),
            recency: None,
        };
        let events = [put(1, "fox fox dog"), put(2, "")];
        let mut delta = rtdb_fold_persisted::index::sql::write_entries(&targets, &events, &[], 0).unwrap();
        let sections = [Section::new(delta.remove(&targets[0].key).unwrap())];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 2, &mask);
        let at = |time| TemporalBounds {
            system_time: Interval::from_micros(time, time + 1).unwrap(),
            valid_time: Interval::ALL,
        };
        assert_eq!(term_entries(&read, "fox", at(10), 20).map(|entry| term_counts(entry).unwrap()).collect::<Vec<_>>(), [(2, 3)]);
        assert!(term_entries(&read, "fox", at(20), 20).next().is_none());
        assert!(!Query::analyzed(Analyzer::Simple, "NOT fox").unwrap().supports_postings_intersection());
        assert_eq!(document_entries(&read, at(20), 20).map(|entry| (entry.version.system_from, entry.summary.length)).collect::<Vec<_>>(), [(20, 0)]);
        assert_eq!(document_bound(0.0, 0, true), OrderKey::Null);
        assert_eq!(document_bound(0.0, 0, false), OrderKey::Float(TotalF64::new(0.0)));
    }

    fn body_field() -> Field {
        Field {
            id: ColumnId(0),
            name: "body".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::Utf8),
        }
    }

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
    fn search_claim_payload_refuses_a_legacy_statistics_payload() {
        let payload = SearchClaimPayload {
            column: "body".into(),
            query: Fixed::Literal("rust".into()),
        };
        let encoded = payload.encode();
        assert_eq!(SearchClaimPayload::decode(&encoded).unwrap(), payload);
        let mut legacy = encoded;
        legacy[0] = 1;
        legacy.extend([1, 0]);
        assert!(SearchClaimPayload::decode(&legacy).is_err());
    }

    #[test]
    fn search_claim_provider_proposes_an_ordered_claim_for_the_row_scalar() {
        let table = TableBinding::new(
            QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") },
            None,
            StructFields::from([("body".into(), LogicalType::Scalar(ScalarType::Utf8))]),
        );
        let columns = vec![body_field()];
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "docs_body".into(),
            kind: SEARCH_KIND,
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: 4,
            spec: SearchSpec { analyzer: Analyzer::Simple, history: false }.encode(),
        };
        let col = body_field().expression();
        let order_ok = SortExpr {
            expr: Expr::call(
                ScalarId::SearchScore,
                vec![
                    col.clone(),
                    Expr::Literal(Value::Utf8("hello".into())),
                    Expr::Literal(Value::Utf8("simple".into())),
                ],
            ).unwrap(),
            descending: true,
            nulls_first: false,
        };
        let context = ClaimContext {
            table: &table,
            columns: &columns,
            predicates: &[],
            order_by: Some(&[order_ok]),
            top_k: None,
            declarations: std::slice::from_ref(&declaration),
        };
        let claims = SearchClaimProvider.propose(&context);
        assert_eq!(claims.len(), 1);
        assert!(matches!(claims[0].shape, ClaimShape::Ordered { .. }));
        let decoded = SearchClaimPayload::decode(&claims[0].payload).unwrap();
        assert_eq!(decoded.column, "body");
        assert_eq!(decoded.query, Fixed::Literal("hello".into()));
    }
}
