//! Statement admission of the scorer shared by SQL evaluation and ordered claims.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::{
    index::{section_missing, sql::{CapturedSections, captured_sections, captured_target}},
    persisted::label_index_versions,
    read::{Partition, published_text_statistics_at_clock},
};
use rtdb_plan::{ColumnId, Expr, Relation, RelationNode, ScalarId, Scan, TemporalFilter};
use rtdb_text::{
    Analyzer, query::Query,
    score::Scorer,
    spec::SearchSpec,
};
use rtdb_index::{projection::{TEXT_DOCUMENT, TEXT_TERM, VersionId}, section::{IndexRead, ScanDirection, SectionKey, SignedEntry}};
use rtdb_text_epochs::{epochs, text_corpus_admission_error};
use {rtdb_storage_encoding::index_key::{ordered_bytes, ordered_component, prefix_range, split_ordered_component}, rtdb_value::{error::{Anomaly, Result}, id::TableRef, time::TemporalBounds, value::Value}, rtdb_domain::scope::RowAccess};

use crate::{execution::Execution, scan_admission::ScanAdmission, text_scores::{TextBindings, TextStatisticsFootprint, requires_index}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod score_step;

pub(crate) fn has_search_score(relation: &Relation) -> bool {
    let mut found = false;
    relation.for_each_expression(|expr| {
        if !found {
            expr.visit(&mut |node| {
                if matches!(node, Expr::Call { dispatch, .. } if dispatch.scalar_id() == ScalarId::SearchScore) {
                    found = true;
                }
            });
        }
    });
    if found {
        return true;
    }
    relation.for_each_child(|child| {
        if !found && has_search_score(child) {
            found = true;
        }
    });
    found
}

#[cold]
pub(crate) fn open_boxed<'a>(
    relation: &'a Relation,
    execution: &'a Execution,
) -> futures::future::BoxFuture<'a, Result<Option<TextBindings>>> {
    Box::pin(open(relation, execution))
}

pub(crate) async fn open(relation: &Relation, execution: &Execution) -> Result<Option<TextBindings>> {
    let statement = ScoredStatement::of(relation);
    if statement.scores.is_empty() { return Ok(None); }

    let mut bindings = TextBindings {
        scorers: BTreeMap::new(), footprint: TextStatisticsFootprint::default(), _memory: execution.context.memory.reserve(0)?,
    };
    for args in &statement.scores {
        execution.context.check_cancelled()?;
        let [Expr::Column { id, .. }, probe, ..] = *args else { return Err(requires_index()); };
        let Some(probe) = probe_text(execution, probe)? else { continue; };
        let analyzer = rtdb_plan::call_analyzer(ScalarId::SearchScore, args)?;
        let origin = statement.origin(*id)?;
        let (scan, column) = statement.scans.get(&origin).ok_or_else(requires_index)?;
        let scorer = bindings.bound(execution, scan, column, (origin, analyzer), probe).await?;
        if score_step::is_alias(id.0, origin.0) { bindings.share((*id, analyzer), probe, scorer)?; }
    }
    Ok(Some(bindings))
}

/// The scores that a statement asks for, and the columns that they can name.
#[derive(Default)]
struct ScoredStatement<'a> {
    /// The arguments of each score.
    scores: Vec<&'a [Expr]>,
    scans: BTreeMap<ColumnId, (&'a Scan, &'a str)>,
    /// Another name of a column, to the column.
    aliases: BTreeMap<ColumnId, ColumnId>,
}

impl<'a> ScoredStatement<'a> {
    fn of(relation: &'a Relation) -> Self {
        let mut statement = Self::default();
        let mut pending = vec![relation];
        while let Some(node) = pending.pop() {
            statement.add_columns(node);
            statement.add_scores(node.expressions());
            pending.extend(node.children().into_iter().map(Arc::as_ref));
        }
        statement
    }

    fn add_columns(&mut self, node: &'a Relation) {
        match node.node() {
            RelationNode::Scan(scan) => {
                self.scans.extend(scan.columns.iter().map(|column| (column.id, (scan, column.name.as_str()))));
            }
            RelationNode::Project { expressions, .. } | RelationNode::Rename { expressions, .. }
            | RelationNode::Extend { expressions, .. } => {
                for item in expressions {
                    if let Expr::Column { id, .. } = &item.expr && score_step::is_alias(item.field.id.0, id.0) {
                        self.aliases.insert(item.field.id, *id);
                    }
                }
            }
            _ => {}
        }
    }

    fn add_scores(&mut self, mut expressions: Vec<&'a Expr>) {
        while let Some(expression) = expressions.pop() {
            if let Expr::Call { dispatch, args, .. } = expression
                && dispatch.scalar_id() == ScalarId::SearchScore
            {
                self.scores.push(args.as_slice());
            }
            expressions.extend(expression.children());
        }
    }

    /// The column that `id` stands for. Aliases that come round name none.
    fn origin(&self, id: ColumnId) -> Result<ColumnId> {
        let mut origin = id;
        let mut remaining = self.aliases.len();
        while let Some(next) = self.aliases.get(&origin) {
            remaining = score_step::aliases_left(remaining).ok_or_else(requires_index)?;
            origin = *next;
        }
        Ok(origin)
    }
}

/// The text that a score asks for, or none for a null.
fn probe_text<'a>(execution: &'a Execution, probe: &'a Expr) -> Result<Option<&'a str>> {
    let probe = match probe {
        Expr::Literal(value) => value,
        Expr::Parameter { index, .. } => execution.parameters.as_parameters().get(*index)?.ok_or_else(requires_index)?,
        _ => return Err(requires_index()),
    };
    match probe {
        Value::Utf8(text) => Ok(Some(text.as_str())),
        Value::Null | Value::Undefined => Ok(None),
        _ => Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "SEARCH_SCORE query must be a string")),
    }
}

impl TextBindings {
    /// The scorer of `probe` over the column of a scan. The first call binds it, and later ones share it.
    async fn bound(
        &mut self, execution: &Execution, scan: &Scan, column: &str, of: (ColumnId, Analyzer), probe: &str,
    ) -> Result<Arc<Scorer>> {
        if let Some(scorer) = self.scorer(of.0, probe, of.1) { return Ok(Arc::clone(scorer)); }
        crate::owned_charge(&mut self._memory)?.extend(score_step::scorer_bytes(probe.len()))?;
        let (scorer, used) = bind(execution, scan, column, of.1, probe).await?;
        self.footprint.exact_statistics |= used.exact_statistics;
        self.footprint.text_statistics_partition_limit |= used.text_statistics_partition_limit;
        let scorer = Arc::new(scorer);
        self.scorers.entry(of).or_default().insert(probe.into(), Arc::clone(&scorer));
        Ok(scorer)
    }

    /// Gives the scorer to another name of its column.
    fn share(&mut self, of: (ColumnId, Analyzer), probe: &str, scorer: Arc<Scorer>) -> Result<()> {
        crate::owned_charge(&mut self._memory)?.extend(score_step::entry_bytes(probe.len()))?;
        self.scorers.entry(of).or_default().insert(probe.into(), scorer);
        Ok(())
    }
}

async fn bind(
    execution: &Execution, scan: &Scan, column: &str, analyzer: Analyzer, probe: &str,
) -> Result<(Scorer, TextStatisticsFootprint)> {
    let context = &execution.context;
    ScanAdmission::require_table(&context.catalog, scan)?;
    let table = &scan.table.name.table;
    let database = context.catalog.database(&scan.table.name.database)?;
    let first = database.partitions().first()
        .ok_or_else(|| section_missing(table))?;
    let (declaration, ordinal) = first.declarations(table).into_iter()
        .filter(|declaration| declaration.kind == rtdb_schema_vocab::index_declaration::SEARCH_KIND)
        .find_map(|declaration| {
            let spec = SearchSpec::decode(&declaration.spec).ok()?;
            if spec.analyzer != analyzer { return None; }
            let ordinal = declaration.columns.iter().position(|name| name == column)?;
            Some((declaration, ordinal))
        }).ok_or_else(requires_index)?;
    let key = captured_target(first, &declaration, ordinal)?.key;
    let query = Query::analyzed(analyzer, probe)?;
    let visibility = context.visibility();
    let label_column = first.snapshot().label_column(table);
    visibility.admit_table(label_column.is_some())?;
    let access = visibility.row_access(label_column.is_some());
    let hidden = access == RowAccess::Hidden && visibility.filters_table(true);
    let corpus_error = |error| text_corpus_admission_error(access, error);

    let range = prefix_range(ordered_component(b""));
    let mut sources = Vec::new();
    // Epoch availability can change with an out-of-scope write. The exact corpus has no epoch dependency.
    let mut epoch_eligible = access == RowAccess::All
        && matches!(scan.system_time, TemporalFilter::Default)
        && matches!(scan.valid_time, TemporalFilter::Default);
    // Published statistics and SQL postings count an expired document until the sweep removes it.
    let may_expire = !scan.includes_expired && database.partitions().iter().any(|owner| owner.read().snapshot().may_expire(table));
    epoch_eligible &= !may_expire;
    for owner in database.partitions() {
        let read = owner.read();
        if owner.cut() != first.cut() || read.snapshot().label_column(table) != label_column
            || captured_target(owner, &declaration, ordinal)?.key != key
        {
            return Err(section_missing(table));
        }
        let system_limit = database.system_limit(read.snapshot().system_time_cap());
        let bounds = rtdb_query_scan::basis::bounds_at(scan, read.snapshot(), system_limit, execution).await?;
        // The corpus holds no document of an earlier table of the name, so it gives none a score.
        if !rtdb_query_scan::index_holds_shown_rows(read.snapshot(), scan, bounds, key.generation) { return Err(requires_index()); }
        epoch_eligible &= score_step::reads_epoch(
            owner.cut().recorded_time.map(|time| time.0), bounds.system_time.lower().0, bounds.valid_time.lower().0,
            read.snapshot().has_overlays(),
        );
        let held = if score_step::reads_sections_first(hidden, read.snapshot().placement(table).is_home()) {
            Some(captured_sections(owner, &database.storage, &context.memory, &declaration, ordinal, &range)
                .await.map_err(corpus_error)?)
        } else {
            None
        };
        sources.push(CorpusSource { owner, bounds, held, admitted: None });
    }
    if hidden {
        return Ok((Scorer::new(query, std::iter::empty(), &epochs::TextStatistics::default()), TextStatisticsFootprint::default()));
    }

    let mut terms: BTreeSet<String> = query.literal_terms().filter(|(_, scoring)| *scoring)
        .map(|(term, _)| term.to_owned()).collect();
    let mut scratch = context.memory.reserve(0).map_err(corpus_error)?;
    let allocation = crate::owned_charge(&mut scratch)?;
    let mut published = if epoch_eligible && !query.has_patterns() {
        select_epochs(&sources, &key, &terms)
    } else {
        Ok(None)
    };
    if !matches!(published, Ok(Some(_))) {
        for source in &mut sources {
            if source.held.is_none() {
                source.held = Some(captured_sections(source.owner, &database.storage, &context.memory, &declaration, ordinal, &range)
                    .await.map_err(corpus_error)?);
            }
            if score_step::admits_each(access == RowAccess::All, may_expire) {
                let held = source.held.as_ref().ok_or_else(|| section_missing(table))?;
                let section = held.read();
                let mut versions = BTreeSet::new();
                for entry in corpus_entries(&section, source, TEXT_DOCUMENT, None) {
                    context.check_cancelled()?;
                    allocation.extend(96).map_err(corpus_error)?;
                    versions.insert(entry.version);
                }
                let labels = label_index_versions(source.owner.snapshot(), &database.storage, &context.memory,
                    table, label_column, rtdb_query_scan::expiry_instant(source.owner.snapshot(), scan, source.bounds),
                    versions, visibility, &context.cancellation).await.map_err(corpus_error)?;
                source.admitted = Some(labels.into_keys().collect());
            }
            if query.has_patterns() {
                let section = source.read(table)?;
                for entry in corpus_entries(&section, source, TEXT_TERM, None) {
                    context.check_cancelled()?;
                    let (_, key) = split_ordered_component(&entry.key).ok_or_else(|| section_missing(table))?;
                    let key = key.strip_prefix(&[TEXT_TERM]).ok_or_else(|| section_missing(table))?;
                    let (term, _) = split_ordered_component(key).ok_or_else(|| section_missing(table))?;
                    let term = String::from_utf8(term).map_err(|_| section_missing(table))?;
                    if score_step::joins_query(query.pattern_match(&term), terms.contains(&term)) {
                        allocation.extend(score_step::entry_bytes(term.len())).map_err(corpus_error)?;
                        terms.insert(term);
                    }
                }
            }
        }
        if query.has_patterns() && epoch_eligible && first.snapshot().placement(table).is_home() {
            published = select_epochs(&sources, &key, &terms);
        }
    }
    let footprint = TextStatisticsFootprint {
        exact_statistics: !matches!(published, Ok(Some(_))),
        text_statistics_partition_limit: published.is_err(),
    };
    let mut totals = epochs::TextStatistics { documents: 0, length: 0, frequencies: vec![0; terms.len()] };
    match published {
        Ok(Some(statistics)) => {
            for (source, statistics) in sources.iter_mut().zip(statistics) {
                let has_rare = statistics.iter().any(|part| part.rare.iter().any(epochs::RareTerm::needs_postings));
                if has_rare && source.held.is_none() {
                    source.held = Some(captured_sections(source.owner, &database.storage, &context.memory, &declaration, ordinal, &range).await?);
                }
                let mixed = statistics.iter().any(|part| part.rare.iter().any(|mode| matches!(mode, epochs::RareTerm::Except(_))));
                let labels = if mixed {
                    let label_column = label_column.ok_or_else(|| section_missing(table))?;
                    let section = source.read(table)?;
                    let mut versions = BTreeSet::new();
                    for (place, part) in source.places().iter().zip(&statistics) {
                        for (term, mode) in terms.iter().zip(&part.rare) {
                            if !mode.needs_postings() { continue; }
                            for entry in place_entries(&section, source, place, TEXT_TERM, Some(term)) {
                                context.check_cancelled()?;
                                allocation.extend(96)?;
                                versions.insert(entry.version);
                            }
                        }
                    }
                    let labels = label_index_versions(source.owner.snapshot(), &database.storage, &context.memory,
                        table, Some(label_column), None, versions, visibility, &context.cancellation).await?;
                    source.admitted = Some(labels.keys().copied().collect());
                    labels
                } else {
                    BTreeMap::new()
                };
                for (place, part) in source.places().iter().zip(statistics) {
                    let mut stats = part.statistics;
                    for ((term, count), mode) in terms.iter().zip(&mut stats.frequencies).zip(part.rare) {
                        if mode.needs_postings() {
                            let section = source.read(table)?;
                            for entry in place_entries(&section, source, place, TEXT_TERM, Some(term)) {
                                context.check_cancelled()?;
                                let label = match &mode {
                                    epochs::RareTerm::Except(_) => labels.get(&entry.version).copied().ok_or_else(|| section_missing(table))?,
                                    _ => None,
                                };
                                if mode.admits(label) { *count += 1; }
                            }
                        }
                    }
                    totals.accumulate(stats);
                }
            }
        }
        Ok(None) | Err(epochs::PartitionLimit) => {
            for source in &sources {
                let section = source.read(table)?;
                let exact = exact_statistics(execution, source, &section, &terms)?;
                totals.accumulate(exact);
            }
        }
    }
    Ok((bind_corpus(query, terms, &totals, table)?, footprint))
}

fn bind_corpus(query: Query, terms: BTreeSet<String>, totals: &epochs::TextStatistics, table: &TableRef) -> Result<Scorer> {
    if !score_step::are_counts(totals.documents, totals.length, &totals.frequencies) { return Err(section_missing(table)); }
    Ok(Scorer::new(query, terms, totals))
}

fn exact_statistics(
    execution: &Execution, source: &CorpusSource<'_>, section: &IndexRead<'_>, terms: &BTreeSet<String>,
) -> Result<epochs::TextStatistics> {
    let mut documents = 0;
    let mut length = 0;
    for entry in corpus_entries(section, source, TEXT_DOCUMENT, None) {
        execution.context.check_cancelled()?;
        documents += 1;
        length += i128::from(entry.summary.length);
    }
    let frequencies = terms.iter().map(|term| {
        let mut frequency = 0;
        for _ in corpus_entries(section, source, TEXT_TERM, Some(term)) {
            execution.context.check_cancelled()?;
            frequency += 1;
        }
        Ok(frequency)
    }).collect::<Result<_>>()?;
    Ok(epochs::TextStatistics { documents, length, frequencies })
}

struct CorpusSource<'a> {
    owner: &'a Partition,
    bounds: TemporalBounds,
    held: Option<CapturedSections>,
    admitted: Option<BTreeSet<VersionId>>,
}

impl CorpusSource<'_> {
    fn places(&self) -> &[Vec<u8>] {
        const HOME: &[Vec<u8>] = &[Vec::new()];
        self.held.as_ref().map_or(HOME, CapturedSections::places)
    }

    fn read(&self, table: &TableRef) -> Result<IndexRead<'_>> {
        let held = self.held.as_ref().ok_or_else(|| section_missing(table))?;
        Ok(held.read().with_admitted_versions(self.admitted.as_ref()))
    }
}

fn corpus_entries<'read, 'section>(
    section: &'read IndexRead<'section>, source: &'read CorpusSource<'_>, kind: u8, term: Option<&'read str>,
) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
    source.places().iter().flat_map(move |place| place_entries(section, source, place, kind, term))
}

fn place_entries<'read, 'section>(
    section: &'read IndexRead<'section>, source: &'read CorpusSource<'_>, place: &[u8], kind: u8, term: Option<&str>,
) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
    let mut prefix = ordered_component(place);
    prefix.push(kind);
    if let Some(term) = term { ordered_bytes(term.as_bytes(), &mut prefix); }
    let now = source.owner.cut().recorded_time.unwrap_or(source.bounds.system_time.lower()).0;
    section.entries_bitemporal(&prefix_range(prefix), ScanDirection::Forward, source.bounds, now)
}

fn select_epochs(
    sources: &[CorpusSource<'_>], key: &SectionKey, terms: &BTreeSet<String>,
) -> std::result::Result<Option<Vec<Vec<epochs::PublishedStatistics>>>, epochs::PartitionLimit> {
    let place_count = sources.iter().map(|source| source.places().len()).sum();
    let mut budget = epochs::PartitionBudget::new(RowAccess::All, place_count)?;
    let terms: Vec<_> = terms.iter().map(|term| term.as_bytes()).collect();
    let mut images = Vec::new();
    for source in sources {
        let owner = source.owner;
        let read = owner.read();
        let cut = owner.cut();
        let Some(time) = cut.recorded_time else { return Ok(None) };
        let valid_at = source.bounds.valid_time.lower();
        let mut local = Vec::new();
        for place in source.places() {
            let Some(published) = published_text_statistics_at_clock(
                read.head(), read.snapshot().lineage_erasures(), key, place, &terms, RowAccess::All,
                cut.basis.version(), time, valid_at, budget.remaining(),
            )? else { return Ok(None); };
            budget.spend(&published.epochs)?;
            local.push(published);
        }
        images.push(local);
    }
    Ok(Some(images))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scorer_binds_sorted_corpus_frequencies_to_query_order() -> Result<()> {
        let totals = epochs::TextStatistics { documents: 73, length: 1095, frequencies: vec![69, 7] };
        let table = TableRef::new("public", "docs");
        let scorer = bind_corpus(Query::parse("rare common")?, ["common".into(), "rare".into()].into(), &totals, &table)?;
        let expected = Scorer::for_postings(&epochs::TextStatistics {
            frequencies: vec![7, 69], ..totals.clone()
        }, [true, true]);
        assert_eq!(scorer.bm25_text("rare rare common").to_bits(), expected.score(&[2, 1], 3).to_bits());
        let wide = epochs::TextStatistics {
            length: i128::from(u64::MAX) + 1, frequencies: vec![7], ..totals
        };
        let scorer = bind_corpus(Query::parse("rare")?, ["rare".into()].into(), &wide, &table)?;
        let expected = Scorer::for_postings(&wide, [true]);
        assert_eq!(scorer.bm25_text("rare rare common").to_bits(), expected.score(&[2], 3).to_bits());
        assert!(bind_corpus(Query::parse("rare")?, ["rare".into()].into(), &epochs::TextStatistics {
            length: -1, ..wide
        }, &table).is_err());
        Ok(())
    }
}
