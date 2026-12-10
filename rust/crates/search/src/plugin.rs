use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::derived::{BuiltDerived, CancelCheck, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy};
use rtdb_format::{
    derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern},
    event::PutText,
};
use rtdb_plan::{AccessClaim, ClaimContext, ClaimProvider, ClaimShape, Expr, Fixed, ParameterIndex, ScalarId};
use rtdb_query::{Decline, IndexAnswer, IndexReader, OrderedEntry, PartitionReadContext, ReadOutcome, SideIndexPlugin};
use rtdb_query_scan::CandidateIids;
use rtdb_text::{Analyzer, query::Query, score::{Scorer, Statistics}};
use rtdb_value::{
    error::{Anomaly, BusyKind, Kind, Result},
    id::{Iid, TableRef},
    order::{Direction, OrderBound, OrderKey, TotalF64},
    value::Value,
};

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
    pub fn named(analyzer: &str, history: bool) -> Result<Self> {
        Ok(Self { analyzer: Analyzer::require(analyzer)?, history })
    }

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
            return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Malformed search index specification"));
        }
        let history = match bytes[1] {
            0 => false,
            1 => true,
            _ => return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Invalid search history flag")),
        };
        let len = usize::from(bytes[2]);
        if bytes.len() != 3 + len {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Truncated search analyzer specification"));
        }
        let name = std::str::from_utf8(&bytes[3..])
            .map_err(|_| Anomaly::from_code(crate::errors::INVALID_SPEC, "Search analyzer name is not UTF-8"))?;
        let analyzer = Analyzer::require(name)?;
        Ok(Self { analyzer, history })
    }
}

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

#[async_trait]
impl IndexReader for SearchReader {
    fn kind(&self) -> KindId { SEARCH_KIND }

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome> {
        let spec = SearchSpec::decode(&declaration.spec)?;
        let payload = SearchClaimPayload::decode(&claim.payload)?;
        let Some(col_idx) = declaration
            .columns
            .iter()
            .position(|c| c == &payload.column)
            .and_then(|idx| u16::try_from(idx).ok())
        else {
            return Ok(ReadOutcome::Decline(Decline::NotCovered));
        };
        if partition.snapshot.trie_catalog().fork_capped() {
            return Ok(ReadOutcome::Decline(Decline::NotCovered));
        }

        let query_text = partition.parameters.resolve_fixed_text(&payload.query)?;
        let Ok(query) = Query::analyzed(spec.analyzer, query_text) else {
            return Ok(ReadOutcome::Decline(Decline::NotCovered));
        };
        if !query.supports_postings_intersection() {
            return Ok(ReadOutcome::Decline(Decline::NotCovered));
        }

        let ordered_scorer = match &claim.shape {
            ClaimShape::Ordered { descending, nulls_first, .. } => {
                let scorer = Arc::new(Scorer::new(query.clone(), Statistics::Unit));
                let Some(rank_scorer) = scorer.for_ranking() else {
                    return Ok(ReadOutcome::Decline(Decline::NotCovered));
                };
                Some((rank_scorer, Direction::new(*descending, *nulls_first)))
            }
            ClaimShape::Narrow => None,
        };

        if query.terms().is_empty() {
            return match ordered_scorer {
                None => Ok(ReadOutcome::Answer(IndexAnswer::Candidates(
                    CandidateIids::from_set(BTreeSet::new(), partition.memory)?,
                ))),
                Some(_) => Ok(ReadOutcome::Answer(IndexAnswer::Ordered(Box::pin(
                    futures::stream::empty(),
                )))),
            };
        }

        let Some(table_entry) = partition.snapshot.table_catalog().entry(&declaration.table) else {
            return Ok(ReadOutcome::Decline(Decline::NotCovered));
        };
        let expected_digest = crate::file::spec_digest(&declaration.columns, &declaration.spec);
        let tries = partition.snapshot.trie_catalog().current_tries(&declaration.table);

        // Verify complete Format 17 + OwnerView coverage across every live trie of this partition.
        let mut owners = Vec::with_capacity(tries.len());
        for trie in tries {
            let resolved_view = trie.owner_view();
            let Some(record) = trie.artefacts.iter().find(|record| {
                record.kind() == SEARCH_KIND.as_str()
                    && record.typed_format_generation() == Some(SEARCH_FORMAT)
                    && record.definition_version() == declaration.generation as i64
                    && record.typed_owner_view() == resolved_view
            }) else {
                return Ok(ReadOutcome::Decline(Decline::NotCovered));
            };
            let object = trie.artefact_key(&table_entry.slug, record)?;
            let receipt = match crate::file::SearchReceipt::decode(record.stats()) {
                Ok(receipt) if receipt.spec_digest == expected_digest => receipt,
                _ => return Ok(ReadOutcome::Decline(Decline::corrupt(&object))),
            };
            owners.push((object, receipt));
        }

        let mut narrow_iids: BTreeSet<Iid> = BTreeSet::new();
        let mut ordered_bounds: BTreeMap<Iid, f64> = BTreeMap::new();
        let mut candidate_charge = partition.memory.reserve(0)?;
        let allocation = Arc::get_mut(&mut candidate_charge).expect("the reader owns the candidate reservation");
        let mut charge_candidate = || allocation.grow_to(allocation.bytes().saturating_add(96));

        for (object, receipt) in owners {
            if partition.cancellation.is_cancelled() {
                return Err(Anomaly::from_code(crate::errors::CANCELLED, "Search read cancelled"));
            }
            let Some(root) = &receipt.root else {
                continue;
            };

            // Read headers first to order intersection by ascending doc_freq (never a scorer input).
            let mut headers = Vec::with_capacity(query.terms().len());
            let mut missing_term = false;
            for (term_idx, term) in query.terms().iter().enumerate() {
                match crate::file::read_term_header(
                    partition.storage,
                    object.clone(),
                    root,
                    col_idx,
                    term,
                    partition.memory,
                )
                .await
                {
                    Ok(Some(header)) => headers.push((term_idx, term.as_str(), header)),
                    Ok(None) => {
                        missing_term = true;
                        if ordered_scorer.is_none() {
                            break;
                        }
                    }
                    Err(error) => return Ok(ReadOutcome::Decline(Decline::of_read_error(&object, error)?)),
                }
            }
            if ordered_scorer.is_none() && missing_term {
                continue;
            }
            headers.sort_by_key(|(_, _, header)| header.doc_freq);
            let mut work_charge = partition.memory.reserve(0)?;
            let work = Arc::get_mut(&mut work_charge).expect("the reader owns the posting reservation");
            let map_bytes = match (&ordered_scorer, headers.first()) {
                (None, Some((_, _, rarest))) => (rarest.doc_freq as usize).saturating_mul(
                    96 + query.terms().len().saturating_mul(size_of::<Option<&crate::file::Posting>>()),
                ),
                (Some(_), _) => headers.iter().map(|(_, _, header)| header.doc_freq as usize)
                    .fold(0usize, usize::saturating_add).saturating_mul(112),
                _ => 0,
            };
            if work.grow_to(map_bytes).is_err() {
                return Ok(ReadOutcome::Decline(Decline::OverBudget));
            }

            let mut loaded_terms: Vec<(usize, crate::file::TermPostings)> = Vec::with_capacity(headers.len());
            for (term_idx, term, _) in headers {
                match crate::file::read_term_postings(
                    partition.storage,
                    object.clone(),
                    root,
                    col_idx,
                    term,
                    partition.memory,
                )
                .await
                {
                    Ok(Some(postings)) => loaded_terms.push((term_idx, postings)),
                    Ok(None) => {}
                    Err(error) => return Ok(ReadOutcome::Decline(Decline::of_read_error(&object, error)?)),
                }
            }

            match &ordered_scorer {
                None => {
                    if loaded_terms.len() != query.terms().len() {
                        continue;
                    }
                    // Group postings per IID across all terms for intersection & phrase verification.
                    let mut by_iid: BTreeMap<Iid, Vec<Option<&crate::file::Posting>>> = BTreeMap::new();
                    let (_, first_postings) = &loaded_terms[0];
                    for posting in &first_postings.postings {
                        if !crate::file::posting_meets_bounds(posting, partition.bounds) {
                            continue;
                        }
                        let slots = by_iid
                            .entry(posting.iid)
                            .or_insert_with(|| vec![None; query.terms().len()]);
                        slots[loaded_terms[0].0] = Some(posting);
                    }
                    for (term_idx, postings) in &loaded_terms[1..] {
                        for posting in &postings.postings {
                            if !crate::file::posting_meets_bounds(posting, partition.bounds) {
                                continue;
                            }
                            if let Some(slots) = by_iid.get_mut(&posting.iid) {
                                slots[*term_idx] = Some(posting);
                            }
                        }
                    }
                    for (iid, slots) in by_iid {
                        if slots.iter().any(Option::is_none) {
                            continue;
                        }
                        let phrase_ok = query.phrases().iter().all(|phrase| {
                            let phrase_postings: Option<Vec<&crate::file::Posting>> = phrase
                                .iter()
                                .map(|&term| slots[term])
                                .collect();
                            phrase_postings.is_some_and(|list| crate::file::match_phrase(&list))
                        });
                        if phrase_ok && !narrow_iids.contains(&iid) {
                            if charge_candidate().is_err() {
                                return Ok(ReadOutcome::Decline(Decline::OverBudget));
                            }
                            narrow_iids.insert(iid);
                        }
                    }
                }
                Some((rank_scorer, _)) => {
                    // For each IID, sum per-term read-time bounds from `(tf, stored_len)` across matched terms.
                    let mut owner_bounds: BTreeMap<Iid, BTreeMap<usize, f64>> = BTreeMap::new();
                    for (term_idx, postings) in &loaded_terms {
                        for posting in &postings.postings {
                            if !crate::file::posting_meets_bounds(posting, partition.bounds) {
                                continue;
                            }
                            let bound = crate::file::term_bound(
                                rank_scorer,
                                *term_idx,
                                posting.tf,
                                posting.stored_len,
                            );
                            let entry = owner_bounds
                                .entry(posting.iid)
                                .or_default()
                                .entry(*term_idx)
                                .or_insert(0.0);
                            if bound > *entry {
                                *entry = bound;
                            }
                        }
                    }
                    for (iid, per_term) in owner_bounds {
                        let sum: f64 = per_term.into_values().sum();
                        if !ordered_bounds.contains_key(&iid) && charge_candidate().is_err() {
                            return Ok(ReadOutcome::Decline(Decline::OverBudget));
                        }
                        let entry = ordered_bounds.entry(iid).or_insert(0.0);
                        if sum > *entry {
                            *entry = sum;
                        }
                    }
                }
            }
        }

        // Cover live segments in the captured snapshot.
        for segment in partition.snapshot.iter_segments(&declaration.table) {
            for (batch, start) in segment.batches_from(0) {
                let col = batch.view().put_text_column(&payload.column);
                for offset in start..batch.len() {
                    if offset % 128 == 0 && partition.cancellation.is_cancelled() {
                        return Err(Anomaly::from_code(crate::errors::CANCELLED, "Search read cancelled"));
                    }
                    let (event, PutText::Utf8(text)) = col.read(offset)? else {
                        continue;
                    };
                    let header = event.header();
                    if header.valid_time.lower().0 >= partition.bounds.valid_time.upper().0
                        || header.valid_time.upper().0 <= partition.bounds.valid_time.lower().0
                        || header.system_from.0 >= partition.bounds.system_time.upper().0
                    {
                        continue;
                    }
                    match &ordered_scorer {
                        None => {
                            if query.matches_text(text) && !narrow_iids.contains(&header.iid) {
                                if charge_candidate().is_err() {
                                    return Ok(ReadOutcome::Decline(Decline::OverBudget));
                                }
                                narrow_iids.insert(header.iid);
                            }
                        }
                        Some((rank_scorer, _)) => {
                            let score = rank_scorer.scorer().bm25_text(text);
                            if score > 0.0 {
                                let bound = score * (1.0 + 16.0 * f64::EPSILON);
                                if !ordered_bounds.contains_key(&header.iid) && charge_candidate().is_err() {
                                    return Ok(ReadOutcome::Decline(Decline::OverBudget));
                                }
                                let entry = ordered_bounds.entry(header.iid).or_insert(0.0);
                                if bound > *entry {
                                    *entry = bound;
                                }
                            }
                        }
                    }
                }
            }
        }

        match ordered_scorer {
            None => match CandidateIids::from_set(narrow_iids, partition.memory) {
                Ok(candidates) => Ok(ReadOutcome::Answer(IndexAnswer::Candidates(candidates))),
                Err(error) if error.kind == Kind::Busy(BusyKind::ResourceExhausted) => Ok(ReadOutcome::Decline(Decline::OverBudget)),
                Err(error) => Err(error),
            },
            Some((_, direction)) => {
                let mut entries: Vec<(TotalF64, Iid)> = ordered_bounds
                    .into_iter()
                    .map(|(iid, score)| (TotalF64::new(score), iid))
                    .collect();
                entries.sort_by(|(a_score, a_iid), (b_score, b_iid)| {
                    b_score.cmp(a_score).then_with(|| a_iid.cmp(b_iid))
                });
                let stream = futures::stream::iter(entries.into_iter().map(move |(score, iid)| {
                    let _funded = &candidate_charge;
                    Ok(OrderedEntry {
                        iid,
                        bound: OrderBound::new(OrderKey::Float(score), Some(iid), direction),
                    })
                }));
                Ok(ReadOutcome::Answer(IndexAnswer::Ordered(Box::pin(stream))))
            }
        }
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
            top_k: false,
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
