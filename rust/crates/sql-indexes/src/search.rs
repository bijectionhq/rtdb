use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_schema_vocab::index_declaration::{IndexDeclaration, IndexSpec, KindId, SEARCH_KIND};
use rtdb_plan::{AccessClaim, BoundParameters, ClaimContext, ClaimProvider, ClaimShape, Expr, Fixed, ScalarId};
use rtdb_plan::index_read::{HeldSections, IndexAnswer, IndexReader, PartitionReadContext, ReadCharge, SideIndexPlugin};
use rtdb_index::{projection::{TEXT_DOCUMENT, TEXT_TERM, VersionId}, section::{IndexRead, SignedEntry}};
use rtdb_text::{Analyzer, query::Query, score::weights::stored_length, spec::SearchSpec};
use rtdb_storage_encoding::{id::Iid, index_key::{ordered_bytes, ordered_component, prefix_range}};
use {rtdb_value::{
    error::{Anomaly, Result},
    time::TemporalBounds,
}, rtdb_storage_encoding::{
    id::TableRef,
    order::{Direction, OrderKey, OwnedOrderKey, TotalF64},
    value::Value,
}};

use crate::common::{
    Candidates, OrderedCandidates, capture, check_cancellation, claim, declarations, decode_fixed,
    conjuncts, encode_fixed, fixed_operand, invalid_claim, ordered_shape, place_entries,
    read_array, read_text, write_bytes,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod search_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod term_walk;
use search_step::Narrowing;
use term_walk::{Posting, posting_of, terms_met};

/// Opaque payload carried on a search [`AccessClaim`] so [`SearchReader::read`] resolves every parameter
/// directly from the bound parameters without evaluating expressions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchClaimPayload {
    pub column: String,
    pub query: Fixed<String>,
}

impl SearchClaimPayload {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![2];
        write_bytes(self.column.as_bytes(), &mut out);
        encode_fixed(&self.query, &mut out, |text, out| write_bytes(text.as_bytes(), out));
        out
    }

    pub fn decode(mut bytes: &[u8]) -> Result<Self> {
        let [format] = read_array::<1>(&mut bytes)?;
        if !search_step::knows_payload(format) {
            return Err(invalid_claim());
        }
        let column = read_text(&mut bytes)?;
        let query = decode_fixed(&mut bytes, read_text)?;
        if !search_step::ends_here(bytes.len()) {
            return Err(invalid_claim());
        }
        Ok(Self { column, query })
    }
}

fn fixed_text(expr: &Expr) -> Option<Fixed<String>> {
    fixed_operand(expr, |value| match value {
        Value::Utf8(text) => Some(text.clone()),
        _ => None,
    })
}

fn validate_columns(columns: &[String]) -> Result<()> {
    let distinct = columns.iter().collect::<BTreeSet<_>>().len();
    let refused = columns.iter().any(|col| col.is_empty() || rtdb_schema_vocab::SystemColumn::is_reserved_name(col));
    if search_step::columns_fit(columns.len(), distinct, refused) {
        return Ok(());
    }
    Err(Anomaly::from_code(crate::errors::search::INVALID_COLUMNS, "A search index requires 1 to 16 distinct stored columns"))
}

/// What the options of an index say. Without one, it has the simple analyzer and keeps no history.
fn spec_of(options: &BTreeMap<String, Value>) -> Result<SearchSpec> {
    let mut spec = SearchSpec { analyzer: Analyzer::Simple, history: false };
    for (key, value) in options {
        match key.as_str() {
            "analyzer" => spec.analyzer = analyzer_option(value)?,
            "history" => spec.history = history_option(value)?,
            unknown => {
                return Err(Anomaly::from_code(crate::errors::search::UNKNOWN_OPTION, format!("Unknown search index option: {unknown}")));
            }
        }
    }
    Ok(spec)
}

fn analyzer_option(value: &Value) -> Result<Analyzer> {
    let Value::Utf8(name) = value else {
        return Err(Anomaly::from_code(crate::errors::search::INVALID_OPTION, "Search analyzer option must be a string"));
    };
    Analyzer::require(name)
}

fn history_option(value: &Value) -> Result<bool> {
    let Value::Bool(flag) = value else {
        return Err(Anomaly::from_code(crate::errors::search::INVALID_OPTION, "Search history option must be a boolean"));
    };
    Ok(*flag)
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
        validate_columns(columns)?;
        if !partition_columns.is_empty() {
            return Err(Anomaly::from_code(crate::errors::search::INVALID_PARTITION, "A search index does not support partition columns"));
        }
        Ok(spec_of(options)?.encode())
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
        for declaration in declarations(context, SEARCH_KIND) {
            let Ok(spec) = SearchSpec::decode(&declaration.spec) else { continue; };
            claims.extend(order_claim(context, declaration, spec.analyzer));
            claims.extend(narrow_claim(context, declaration, spec.analyzer));
        }
        claims
    }
}

/// Whether the postings of an index over `columns`, which reads its text by `analyzer`, answer a call of `scalar` on `column`.
fn answers_call(
    dispatch: &rtdb_plan::ComputeDispatch, args: &[Expr], scalar: ScalarId, column: &str, columns: &[String], analyzer: Analyzer,
) -> bool {
    let analyzed = rtdb_plan::call_analyzer(dispatch.scalar_id(), args).ok() == Some(analyzer);
    search_step::answers_call(dispatch.scalar_id() == scalar, columns.iter().any(|held| held == column), analyzed)
}

/// The claim of an index that bounds the first key of the order.
fn order_claim(context: &ClaimContext<'_>, declaration: &IndexDeclaration, analyzer: Analyzer) -> Option<AccessClaim> {
    let first = context.order_by?.first()?;
    let Expr::Call { dispatch, args, .. } = &first.expr else { return None; };
    let Expr::Column { id, .. } = args.first()? else { return None; };
    let col = context.column_name(*id)?;
    let answered = answers_call(dispatch, args, ScalarId::SearchScore, col, &declaration.columns, analyzer);
    if !search_step::bounds_order(first.descending, answered, args.len()) {
        return None;
    }
    let payload = SearchClaimPayload { column: col.to_owned(), query: args.get(1).and_then(fixed_text)? };
    Some(claim(declaration, ordered_shape(first), 10, payload.encode()))
}

/// The claim of an index that narrows the rows by the first condition that its postings answer.
fn narrow_claim(context: &ClaimContext<'_>, declaration: &IndexDeclaration, analyzer: Analyzer) -> Option<AccessClaim> {
    let (col, query) = conjuncts(context.predicates)
        .find_map(|expr| find_search_predicate(expr, &declaration.columns, analyzer, context))?;
    let payload = SearchClaimPayload { column: col.to_owned(), query };
    Some(claim(declaration, ClaimShape::Narrow, 20, payload.encode()))
}

fn find_search_predicate<'a>(
    expr: &'a Expr,
    columns: &[String],
    analyzer: Analyzer,
    context: &ClaimContext<'a>,
) -> Option<(&'a str, Fixed<String>)> {
    let Expr::Call { dispatch, args, .. } = expr else { return None; };
    let Expr::Column { id, .. } = args.first()? else { return None; };
    let col = context.column_name(*id)?;
    if !answers_call(dispatch, args, ScalarId::Match, col, columns, analyzer) {
        return None;
    }
    Some((col, args.get(1).and_then(fixed_text)?))
}

pub struct SearchReader;

fn term_entries<'read, 'section>(
    read: &'read IndexRead<'section>, places: &'read [Vec<u8>], term: &'read str, bounds: TemporalBounds, now: i64,
) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
    place_entries(read, places, bounds, now, move |place| {
        let mut prefix = ordered_component(place);
        prefix.push(TEXT_TERM);
        ordered_bytes(term.as_bytes(), &mut prefix);
        [prefix_range(prefix)]
    })
}

fn document_entries<'read, 'section>(
    read: &'read IndexRead<'section>, places: &'read [Vec<u8>], bounds: TemporalBounds, now: i64,
) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
    place_entries(read, places, bounds, now, move |place| {
        let mut prefix = ordered_component(place);
        prefix.push(TEXT_DOCUMENT);
        [prefix_range(prefix)]
    })
}

fn document_candidates(
    read: &IndexRead<'_>, places: &[Vec<u8>], partition: &PartitionReadContext<'_>, now: i64,
) -> Result<IndexAnswer> {
    let entries = document_entries(read, places, partition.bounds, now);
    Candidates::from_entries(entries, partition.partition.admission()?, || check_cancellation(partition))
}

/// SQL projections store raw token counts. The scalar uses the BM25 length grid.
fn term_counts(entry: &SignedEntry) -> Result<(u32, u32)> {
    let ([frequency, length, _, _], []) = entry.payload.as_chunks::<4>() else {
        return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid SQL search section payload"));
    };
    Ok((u32::from_be_bytes(*frequency), stored_length(u32::from_be_bytes(*length) as usize)))
}

/// The score of one version so far. [`posting_of`] says which posting adds to it.
struct VersionScore {
    last_term: usize,
    frequency: u32,
    length: u32,
    total: f64,
}

impl VersionScore {
    fn add(&mut self, rank: &rtdb_text::score::Scorer, offset: usize, frequency: u32, length: u32) -> Result<()> {
        match posting_of(self.last_term, self.frequency, self.length, offset, frequency, length) {
            Posting::New => {
                self.total += rank.term_score(offset, frequency, length);
                self.last_term = offset;
                self.frequency = frequency;
            }
            Posting::Repeated => {}
            Posting::Inconsistent =>
                return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Inconsistent SQL search version counts")),
        }
        Ok(())
    }
}

/// The candidates of a narrowing query, by the postings where these say which versions can match.
fn narrow_candidates(
    held: &dyn HeldSections, partition: &PartitionReadContext<'_>, now: i64, admission: Box<dyn ReadCharge>, analyzer: Analyzer,
    query: &Fixed<String>,
) -> Result<IndexAnswer> {
    let read = held.read();
    let asked = narrow_query(query, partition.parameters)?;
    let query = analyzed_query(&asked, analyzer);
    let required = query.as_ref().and_then(Query::posting_requirements);
    match (search_step::narrowing(asked == NarrowQuery::Null, required.is_some()), required) {
        (Narrowing::Nothing, _) => Candidates::new(partition.partition.admission()?).finish(),
        (Narrowing::Postings, Some(required)) =>
            posting_candidates(&read, held.places(), partition, now, admission, required),
        (Narrowing::Postings | Narrowing::Documents, _) => document_candidates(&read, held.places(), partition, now),
    }
}

/// The terms of a text. One that the analyzer refuses names none, so every document stays a candidate.
fn analyzed_query(asked: &NarrowQuery<'_>, analyzer: Analyzer) -> Option<Query> {
    Query::analyzed(analyzer, asked.text()?).ok()
}

/// The versions that hold each of the `required` terms as often as the query needs it.
fn posting_candidates<'query>(
    read: &IndexRead<'_>, places: &[Vec<u8>], partition: &PartitionReadContext<'_>, now: i64, mut admission: Box<dyn ReadCharge>,
    required: impl ExactSizeIterator<Item = (&'query str, u32)>,
) -> Result<IndexAnswer> {
    let width = required.len();
    let hits = terms_held(read, places, partition, now, admission.as_mut(), required)?;
    let mut candidates = Candidates::new(partition.partition.admission()?);
    for (version, count) in hits {
        check_cancellation(partition)?;
        if search_step::met_all(count, width) {
            candidates.insert(Iid(version.iid))?;
        }
    }
    candidates.finish()
}

/// How many of the `required` terms each version holds as often as the query needs it, charged to `admission`.
fn terms_held<'query>(
    read: &IndexRead<'_>, places: &[Vec<u8>], partition: &PartitionReadContext<'_>, now: i64, admission: &mut dyn ReadCharge,
    required: impl Iterator<Item = (&'query str, u32)>,
) -> Result<BTreeMap<VersionId, usize>> {
    let mut hits = BTreeMap::new();
    for (offset, (term, minimum)) in required.enumerate() {
        for entry in term_entries(read, places, term, partition.bounds, now) {
            check_cancellation(partition)?;
            if search_step::often_enough(term_counts(entry)?.0, minimum) {
                meet_term(&mut hits, entry.version, offset, admission)?;
            }
        }
    }
    Ok(hits)
}

/// Counts the term at `offset` for a version, which is charged when it is first met.
fn meet_term(hits: &mut BTreeMap<VersionId, usize>, version: VersionId, offset: usize, admission: &mut dyn ReadCharge) -> Result<()> {
    let held = hits.get_mut(&version);
    match (terms_met(held.as_deref().copied(), offset), held) {
        (Some(met), Some(held)) => *held = met,
        (Some(met), None) => {
            admission.charge(search_step::version_charge(0, 0))?;
            hits.insert(version, met);
        }
        (None, _) => {}
    }
    Ok(())
}

/// The documents in the order of their scores, or all of them where the postings do not give each its score.
fn ordered_candidates(
    held: &dyn HeldSections, partition: &PartitionReadContext<'_>, now: i64, mut admission: Box<dyn ReadCharge>, nulls_first: bool,
) -> Result<IndexAnswer> {
    let (read, places) = (held.read(), held.places());
    let Some(rank) = partition.text_scorer.filter(|scorer| !scorer.query().has_patterns()) else {
        return document_candidates(&read, places, partition, now);
    };
    let scores = version_scores(&read, places, partition, now, admission.as_mut(), rank)?;
    if let Some(candidates) = scored_documents(&read, places, partition, now, &scores, nulls_first)? {
        return Ok(candidates.finish());
    }
    drop(scores);
    drop(admission);
    document_candidates(&read, places, partition, now)
}

/// The score of each version that holds a term of the query, charged to `admission`.
fn version_scores(
    read: &IndexRead<'_>, places: &[Vec<u8>], partition: &PartitionReadContext<'_>, now: i64,
    admission: &mut dyn ReadCharge, rank: &rtdb_text::score::Scorer,
) -> Result<BTreeMap<VersionId, VersionScore>> {
    let mut scores = BTreeMap::<VersionId, VersionScore>::new();
    for (offset, term) in rank.query().terms().iter().enumerate() {
        for entry in term_entries(read, places, term, partition.bounds, now) {
            check_cancellation(partition)?;
            score_posting(&mut scores, entry, rank, offset, admission)?;
        }
    }
    Ok(scores)
}

/// Adds the posting of the term at `offset` to the score of its version, which is charged when it is first met.
fn score_posting(
    scores: &mut BTreeMap<VersionId, VersionScore>, entry: &SignedEntry, rank: &rtdb_text::score::Scorer, offset: usize,
    admission: &mut dyn ReadCharge,
) -> Result<()> {
    let (frequency, length) = term_counts(entry)?;
    match scores.entry(entry.version) {
        std::collections::btree_map::Entry::Vacant(slot) => {
            admission.charge(search_step::version_charge(size_of::<VersionScore>() as u64, size_of::<f64>() as u64))?;
            slot.insert(VersionScore {
                last_term: offset, frequency, length,
                total: rank.term_score(offset, frequency, length),
            });
        }
        std::collections::btree_map::Entry::Occupied(mut slot) => {
            slot.get_mut().add(rank, offset, frequency, length)?;
        }
    }
    Ok(())
}

/// Every document under the bound of its score, or none where a score is not finite and so bounds nothing.
fn scored_documents(
    read: &IndexRead<'_>, places: &[Vec<u8>], partition: &PartitionReadContext<'_>, now: i64,
    scores: &BTreeMap<VersionId, VersionScore>, nulls_first: bool,
) -> Result<Option<OrderedCandidates>> {
    let mut candidates = OrderedCandidates::new(Direction::new(true, nulls_first), partition.partition.admission()?);
    for document in document_entries(read, places, partition.bounds, now) {
        check_cancellation(partition)?;
        let score = scores.get(&document.version).map_or(0.0, |score| score.total);
        if !score.is_finite() { return Ok(None); }
        let key = document_bound(score, document.summary.length, nulls_first);
        candidates.insert(Iid(document.version.iid), key, 0)?;
    }
    Ok(Some(candidates))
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
        let range = prefix_range(ordered_component(b""));
        let held = capture(partition, declaration, ordinal, &range).await?;
        let now = partition.index_clock();
        let admission = partition.partition.admission()?;
        match &claim.shape {
            ClaimShape::Narrow => narrow_candidates(&*held, partition, now, admission, spec.analyzer, &payload.query),
            ClaimShape::Ordered { descending: true, nulls_first, .. } =>
                ordered_candidates(&*held, partition, now, admission, *nulls_first),
            ClaimShape::Ordered { .. } => Err(Anomaly::from_code(crate::errors::INVALID_CLAIM, "Search bounds require descending scores")),
        }
    }
}

fn document_bound(score: f64, length: i64, nulls_first: bool) -> OwnedOrderKey {
    if search_step::bounds_as_null(length, nulls_first) {
        OrderKey::Null
    } else {
        OrderKey::Float(TotalF64::new(score))
    }
}

#[derive(Debug, PartialEq, Eq)]
enum NarrowQuery<'a> {
    Text(&'a str),
    Null,
    NonText,
}

impl<'a> NarrowQuery<'a> {
    fn text(&self) -> Option<&'a str> {
        match self { Self::Text(text) => Some(*text), Self::Null | Self::NonText => None }
    }
}

fn narrow_query<'a>(query: &'a Fixed<String>, parameters: &'a BoundParameters) -> Result<NarrowQuery<'a>> {
    match query {
        Fixed::Literal(text) => Ok(NarrowQuery::Text(text.as_str())),
        Fixed::Parameter(index) => match parameters.get(*index)? {
            Value::Utf8(text) => Ok(NarrowQuery::Text(text.as_str())),
            Value::Null | Value::Undefined => Ok(NarrowQuery::Null),
            _ => Ok(NarrowQuery::NonText),
        },
    }
}

pub fn search_plugin() -> SideIndexPlugin {
    SideIndexPlugin {
        spec: Arc::new(SearchSpecCodec),
        claims: Arc::new(SearchClaimProvider),
        reader: Arc::new(SearchReader),
    }
}

/// Row-local text scalars supplied by the language catalog.
#[cfg(feature = "eval")]
pub fn scalar_defs() -> Vec<rtdb_lang::FunctionDef> {
    rtdb_lang::functions::search::defs()
        .into_iter()
        .filter(|def| matches!(def.id, ScalarId::Match | ScalarId::SearchLength | ScalarId::SearchTokenCount | ScalarId::SearchTerms | ScalarId::SearchTermMatches))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_plan::{ColumnId, Field, QualifiedTable, SortExpr, TableBinding};
    use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, ordered::StructFields};

    fn wrote(events: &[rtdb_format::event::StoredEvent], before: &[rtdb_format::event::StoredEvent]) -> rtdb_fold_persisted::index::sql::WrittenRows {
        rtdb_fold_persisted::index::sql::WrittenRows::read(events.to_vec(), rtdb_value::timestamp::Timestamp::MIN, |iid, _, _| {
            Ok(before.iter().filter(|event| event.iid == iid).cloned().collect())
        }).unwrap()
    }

    #[test]
    fn signed_postings_retract_an_old_version_and_zero_scores_keep_a_sound_bound() {
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_index::section::{EraseMask, Section};
        use rtdb_storage_encoding::{position::TxId, time::EventPosition};
        use rtdb_value::{time::Interval, timestamp::Timestamp};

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
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(1)), ("body".into(), Value::Utf8(text.into())),
            ])),
            recency: None,
        };
        let body = format!("fox fox {}", "dog ".repeat(39));
        let events = [put(1, &body), put(2, "")];
        let mut delta = rtdb_fold_persisted::index::sql::write_entries(&targets, &wrote(&events, &[]), &rtdb_storage_encoding::id::PlacementClass::Home).unwrap();
        let sections = [Section::new(delta.remove(&targets[0].key).unwrap())];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 2, &mask);
        let at = |time| TemporalBounds {
            system_time: Interval::from_micros(time, time + 1).unwrap(),
            valid_time: Interval::ALL,
        };
        let scorer = rtdb_text::score::Scorer::new(Query::parse("fox").unwrap(), ["fox".to_owned()],
            &rtdb_text::score::stability::TextStatistics { documents: 1, length: 41, frequencies: vec![1] });
        let places = [Vec::new()];
        let mut postings = term_entries(&read, &places, "fox", at(10), 20);
        let (frequency, length) = term_counts(postings.next().unwrap()).unwrap();
        assert!(postings.next().is_none());
        assert_eq!((frequency, length), (2, 40));
        assert_eq!(scorer.term_score(0, frequency, length).to_bits(), scorer.bm25_text(&body).to_bits());
        let mut score = VersionScore {
            last_term: 0, frequency, length, total: scorer.term_score(0, frequency, length),
        };
        score.add(&scorer, 0, frequency, length).unwrap();
        assert_eq!(score.total.to_bits(), scorer.bm25_text(&body).to_bits());
        assert!(score.add(&scorer, 0, 1, length).is_err());
        let both = rtdb_text::score::Scorer::new(Query::parse("fox dog").unwrap(),
            ["fox".to_owned(), "dog".to_owned()],
            &rtdb_text::score::stability::TextStatistics { documents: 1, length: 41, frequencies: vec![1, 1] });
        let mut pair = VersionScore {
            last_term: 0, frequency, length, total: both.term_score(0, frequency, length),
        };
        pair.add(&both, 1, 39, length).unwrap();
        pair.add(&both, 1, 39, length).unwrap();
        assert_eq!(pair.total.to_bits(), both.bm25_text(&body).to_bits());
        let changed = rtdb_text::score::Scorer::new(Query::parse("fox").unwrap(), ["fox".to_owned()],
            &rtdb_text::score::stability::TextStatistics { documents: 2, length: 82, frequencies: vec![1] });
        assert_ne!(score.total.to_bits(), changed.bm25_text(&body).to_bits());
        assert_eq!(changed.term_score(0, frequency, length).to_bits(), changed.bm25_text(&body).to_bits());
        assert!(scorer.term_score(0, frequency, 41) < scorer.bm25_text(&body));
        assert!(term_entries(&read, &[Vec::new()], "fox", at(20), 20).next().is_none());
        assert!(!Query::analyzed(Analyzer::Simple, "NOT fox").unwrap().supports_postings_intersection());
        assert_eq!(document_entries(&read, &[Vec::new()], at(20), 20).map(|entry| (entry.version.system_from, entry.summary.length)).collect::<Vec<_>>(), [(20, 0)]);
        assert_eq!(document_bound(0.0, 0, true), OrderKey::Null);
        assert_eq!(document_bound(0.0, 0, false), OrderKey::Float(TotalF64::new(0.0)));
    }

    #[test]
    fn search_replay_nominates_by_version_before_phrase_refinement_and_masking() {
        use rtdb_fold_persisted::index::{derive::version_of, sql::{derive_target, targets, write_entries}};
        use rtdb_format::event::{DeleteUnits, StoredEvent, StoredOperation};
        use rtdb_index::section::{EraseMask, Section};
        use rtdb_storage_encoding::{id::PlacementClass, position::TxId, time::EventPosition};
        use rtdb_value::{time::Interval, timestamp::Timestamp};

        let targets = targets(&IndexDeclaration {
            table: TableRef::new("public", "docs"), name: "by_body".into(), kind: SEARCH_KIND,
            columns: vec!["body".into()], partition_columns: vec![], generation: 1,
            spec: SearchSpec::named("simple", true).unwrap().encode(),
        }, 0).unwrap();
        let target = &targets[0];
        let put = |body: &str| StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(1)), ("body".into(), Value::Utf8(body.into())),
        ]));
        let event = |at, operation, valid_time| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(10 * at),
            commit_position: 0, valid_time, operation, recency: None,
        };
        let middle = Interval::from_micros(10, 20).unwrap();
        let events = [
            event(1, put("fox fox dog"), Interval::ALL),
            event(2, put("dog fox fox"), middle),
            event(3, StoredOperation::Delete(DeleteUnits::NONE), middle),
            event(4, StoredOperation::Erase, Interval::ALL),
            event(5, put("fox dog"), Interval::ALL),
        ];
        let class = PlacementClass::Home;
        let history = BTreeMap::from([(events[0].iid, events.iter().rev().cloned().collect())]);
        let mut sections = Vec::new();
        for (i, edit) in events.iter().enumerate() {
            let file = std::slice::from_ref(edit);
            let section = derive_target(target, &class, file, &history).unwrap();
            let delta = write_entries(&targets, &wrote(file, &events[..i]), &class).unwrap();
            assert_eq!(section, Section::new(delta[&target.key].clone()));
            sections.push(section);
        }
        let unmasked = EraseMask::default();
        let repaired = IndexRead::new(&sections, 2, &unmasked);
        let wide = TemporalBounds {
            system_time: Interval::from_micros(20, 21).unwrap(),
            valid_time: Interval::ALL,
        };
        let mut sources = term_entries(&repaired, &[Vec::new()], "fox", wide, 20)
            .map(|entry| (entry.version, term_counts(entry).unwrap().0)).collect::<Vec<_>>();
        sources.sort_unstable();
        assert_eq!(sources, [(version_of(&events[0]), 2), (version_of(&events[1]), 2)]);
        let repeated = vec![events[0].clone(), events[0].clone()];
        assert!(write_entries(&targets, &wrote(&repeated, &[]), &class).is_err());
        assert!(write_entries(&targets, &wrote(&events[1..], &events), &class).is_err());
        let conflicting = event(1, put("cat"), Interval::ALL);
        let duplicate_prior = BTreeMap::from([(events[0].iid, [vec![conflicting], events.to_vec()].concat())]);
        assert!(derive_target(target, &class, &events[1..], &duplicate_prior).is_err());

        let phrase = Query::parse(r#""fox fox dog""#).unwrap();
        assert!(phrase.supports_postings_intersection());
        assert!(phrase.matches_text("fox fox dog"));
        assert!(!phrase.matches_text("dog fox fox"));
        let mask = EraseMask::default();
        let erased = EraseMask::new(events[..2].iter().map(version_of));
        let places = [Vec::new()];
        let nominations = |cut, time, valid, mask: &EraseMask| {
            let read = IndexRead::new(&sections, cut, mask);
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(time, time + 1).unwrap(),
                valid_time: Interval::from_micros(valid, valid + 1).unwrap(),
            };
            let docs = document_entries(&read, &places, bounds, 40).map(|e| e.version).collect::<Vec<_>>();
            for term in phrase.terms() {
                assert_eq!(term_entries(&read, &places, term, bounds, 40).map(|e| e.version).collect::<Vec<_>>(), docs);
            }
            docs
        };
        assert_eq!(nominations(1, 10, 15, &mask), [version_of(&events[0])]);
        assert_eq!(nominations(2, 20, 15, &mask), [version_of(&events[1])]);
        assert!(nominations(3, 30, 15, &mask).is_empty());
        assert_eq!(nominations(3, 30, 20, &mask), [version_of(&events[0])]);
        assert!(nominations(4, 40, 20, &mask).is_empty());
        assert!(nominations(4, 10, 15, &erased).is_empty());
        assert!(nominations(4, 20, 15, &erased).is_empty());
        assert_eq!(nominations(5, 50, 15, &erased), [version_of(&events[4])]);
        let read = IndexRead::new(&sections, 5, &erased);
        let bounds = TemporalBounds {
            system_time: Interval::from_micros(50, 51).unwrap(),
            valid_time: middle,
        };
        let (term, minimum) = phrase.posting_requirements().unwrap().next().unwrap();
        let entry = term_entries(&read, &places, term, bounds, 50).next().unwrap();
        assert!(term_counts(entry).unwrap().0 < minimum);
        assert!(!phrase.matches_text("fox dog"));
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
        assert!(codec.validate(&table, "docs_body", &["".into()], &[], &BTreeMap::new()).is_err());
    }

    #[test]
    fn narrow_query_preserves_null_and_non_text_parameter_parity() {
        let param = Fixed::Parameter(rtdb_plan::ParameterIndex(0));
        let bind = |value| BoundParameters::bind(&[], vec![value]).unwrap();
        let text = bind(Value::Utf8("fox".into()));
        let null = bind(Value::Null);
        let undefined = bind(Value::Undefined);
        let int = bind(Value::I64(7));
        assert_eq!(narrow_query(&param, &text).unwrap(), NarrowQuery::Text("fox"));
        assert_eq!(narrow_query(&param, &null).unwrap(), NarrowQuery::Null);
        assert_eq!(narrow_query(&param, &undefined).unwrap(), NarrowQuery::Null);
        assert_eq!(narrow_query(&param, &int).unwrap(), NarrowQuery::NonText);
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
            bounded_sort: false, top_k: None, points: false,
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
