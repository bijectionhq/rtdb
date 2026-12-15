//! Statement admission of the scorer shared by SQL evaluation and ordered claims.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use rtdb_fold_persisted::{
    index::{section_missing, sql::{CapturedSections, SEARCH_KIND, captured_sections, captured_target}},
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
use rtdb_value::{
    error::{Anomaly, Result},
    id::TableRef,
    index_key::{ordered_bytes, ordered_place, prefix_range, split_ordered_place},
    labels::RowAccess,
    time::TemporalBounds,
    value::Value,
};

use crate::{execution::Execution, scan_admission::ScanAdmission};

/// Statistics used by the cursor's SQL text expressions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TextStatisticsFootprint {
    pub exact_statistics: bool,
    pub text_statistics_partition_limit: bool,
}

pub(crate) struct TextBindings {
    scorers: BTreeMap<(ColumnId, Analyzer), BTreeMap<String, Arc<Scorer>>>,
    pub footprint: TextStatisticsFootprint,
    _memory: Arc<MemoryReservation>,
}

impl TextBindings {
    pub async fn open(relation: &Relation, execution: &Execution) -> Result<Option<Self>> {
        let mut pending = vec![relation];
        let mut scores = Vec::new();
        let mut scans = BTreeMap::new();
        let mut aliases = BTreeMap::new();
        while let Some(node) = pending.pop() {
            match node.node() {
                RelationNode::Scan(scan) => {
                    for column in &scan.columns {
                        scans.insert(column.id, (scan, column.name.as_str()));
                    }
                }
                RelationNode::Project { expressions, .. } | RelationNode::Rename { expressions, .. }
                | RelationNode::Extend { expressions, .. } => {
                    for item in expressions {
                        if let Expr::Column { id, .. } = &item.expr && item.field.id != *id {
                            aliases.insert(item.field.id, *id);
                        }
                    }
                }
                _ => {}
            }
            let mut expressions = node.expressions();
            while let Some(expression) = expressions.pop() {
                if let Expr::Call { dispatch, args, .. } = expression
                    && dispatch.scalar_id() == ScalarId::SearchScore
                {
                    scores.push(args.as_slice());
                }
                expressions.extend(expression.children());
            }
            pending.extend(node.children().into_iter().map(Arc::as_ref));
        }
        if scores.is_empty() { return Ok(None); }

        let mut memory = execution.context.memory.reserve(0)?;
        let mut scorers = BTreeMap::<_, BTreeMap<_, _>>::new();
        let mut footprint = TextStatisticsFootprint::default();
        for args in &scores {
            execution.context.check_cancelled()?;
            let [Expr::Column { id, .. }, probe, ..] = *args else { return Err(requires_index()); };
            let probe = match probe {
                Expr::Literal(value) => value,
                Expr::Parameter { index, .. } => execution.parameters.as_parameters().get(*index)?.ok_or_else(requires_index)?,
                _ => return Err(requires_index()),
            };
            let probe = match probe {
                Value::Utf8(text) => text.as_str(),
                Value::Null | Value::Undefined => continue,
                _ => return Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "SEARCH_SCORE query must be a string")),
            };
            let analyzer = rtdb_plan::call_analyzer(ScalarId::SearchScore, args)?;
            let mut origin = *id;
            let mut remaining = aliases.len();
            while let Some(next) = aliases.get(&origin) {
                remaining = remaining.checked_sub(1).ok_or_else(requires_index)?;
                origin = *next;
            }
            let (scan, column) = scans.get(&origin).ok_or_else(requires_index)?;
            let scorer = if let Some(scorer) = scorers.get(&(origin, analyzer)).and_then(|by_probe| by_probe.get(probe)) {
                Arc::clone(scorer)
            } else {
                let admission = Arc::get_mut(&mut memory).expect("statement opening owns its reservation");
                admission.grow_to(admission.bytes().saturating_add(probe.len().saturating_mul(32)).saturating_add(512))?;
                let (scorer, used) = bind(execution, scan, column, analyzer, probe).await?;
                footprint.exact_statistics |= used.exact_statistics;
                footprint.text_statistics_partition_limit |= used.text_statistics_partition_limit;
                let scorer = Arc::new(scorer);
                scorers.entry((origin, analyzer)).or_default().insert(probe.into(), Arc::clone(&scorer));
                scorer
            };
            if origin != *id {
                let admission = Arc::get_mut(&mut memory).expect("statement opening owns its reservation");
                admission.grow_to(admission.bytes().saturating_add(probe.len()).saturating_add(128))?;
                scorers.entry((*id, analyzer)).or_default().insert(probe.into(), scorer);
            }
        }
        Ok(Some(Self { scorers, footprint, _memory: memory }))
    }

    pub fn scorer(&self, column: ColumnId, probe: &str, analyzer: Analyzer) -> Option<&Arc<Scorer>> {
        self.scorers.get(&(column, analyzer))?.get(probe)
    }
}

impl rtdb_lang::context::TextScores for TextBindings {
    fn score(&self, column: u32, probe: &str, analyzer: &str, document: &str) -> Result<f64> {
        let scorer = self.scorer(ColumnId(column), probe, Analyzer::require(analyzer)?).ok_or_else(requires_index)?;
        Ok(scorer.bm25_text(document))
    }
}

fn requires_index() -> Anomaly {
    Anomaly::from_code(rtdb_lang::errors::REQUIRES_INDEX,
        "SEARCH_SCORE requires a stored column with an admitted search index, and a literal or bound text probe")
}

async fn bind(
    execution: &Execution, scan: &Scan, column: &str, analyzer: Analyzer, probe: &str,
) -> Result<(Scorer, TextStatisticsFootprint)> {
    let context = &execution.context;
    ScanAdmission::require_table(&context.catalog, scan)?;
    let table = &scan.table.name.table;
    let database = context.catalog.database(&scan.table.name.database)?;
    let owns_table = |partition: &Partition| {
        let placement = partition.snapshot().placement(table);
        partition.share().of_table(placement).is_some()
    };
    let first = database.partitions().iter().find(|partition| owns_table(partition))
        .ok_or_else(|| section_missing(table))?;
    first.require_pinned(table)?;
    let (declaration, ordinal) = first.declarations(table).into_iter()
        .filter(|declaration| declaration.kind == SEARCH_KIND)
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
    let access = visibility.row_access(label_column.is_some());
    let hidden = access == RowAccess::Hidden && visibility.filters_table(true);
    let corpus_error = |error| text_corpus_admission_error(access, error);

    let range = prefix_range(ordered_place(b""));
    let mut sources = Vec::new();
    // Epoch availability can change with an out-of-scope write. The exact corpus has no epoch dependency.
    let mut epoch_eligible = access == RowAccess::All
        && matches!(scan.system_time, TemporalFilter::Default)
        && matches!(scan.valid_time, TemporalFilter::Default);
    for owner in database.partitions() {
        if !owns_table(owner) { continue; }
        owner.require_pinned(table)?;
        let read = owner.read();
        if owner.cut() != first.cut() || read.snapshot().label_column(table) != label_column
            || captured_target(owner, &declaration, ordinal)?.key != key
        {
            return Err(section_missing(table));
        }
        let system_limit = database.partition_system_limit(owner, table);
        let bounds = rtdb_query_scan::basis::bounds_at(scan, system_limit, execution).await?;
        epoch_eligible &= owner.cut().recorded_time.is_some_and(|time| {
            bounds.system_time.lower() == time && bounds.valid_time.lower() >= time
        }) && !read.snapshot().has_overlays();
        let held = if hidden || read.snapshot().placement(table).is_home() {
            None
        } else {
            Some(captured_sections(owner, &database.storage, &context.memory, &declaration, ordinal, &range)
                .await.map_err(corpus_error)?)
        };
        sources.push(CorpusSource { owner, bounds, held, admitted: None });
    }
    if hidden {
        return Ok((Scorer::new(query, std::iter::empty(), &epochs::TextStatistics::default()), TextStatisticsFootprint::default()));
    }

    let mut terms: BTreeSet<String> = query.literal_terms().filter(|(_, scoring)| *scoring)
        .map(|(term, _)| term.to_owned()).collect();
    let mut scratch = context.memory.reserve(0).map_err(corpus_error)?;
    let allocation = Arc::get_mut(&mut scratch).expect("opening a scorer owns its scratch");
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
            if let Some(label_column) = label_column && access != RowAccess::All {
                let held = source.held.as_ref().expect("opened section");
                let section = held.read();
                let mut versions = BTreeSet::new();
                for entry in corpus_entries(&section, source, TEXT_DOCUMENT, None) {
                    context.check_cancelled()?;
                    allocation.grow_to(allocation.bytes().saturating_add(96)).map_err(corpus_error)?;
                    versions.insert(entry.version);
                }
                let labels = label_index_versions(source.owner.snapshot(), &database.storage, &context.memory,
                    table, label_column, versions, visibility, &context.cancellation).await.map_err(corpus_error)?;
                source.admitted = Some(labels.into_keys().collect());
            }
            if query.has_patterns() {
                let section = source.read();
                for entry in corpus_entries(&section, source, TEXT_TERM, None) {
                    context.check_cancelled()?;
                    let (_, key) = split_ordered_place(&entry.key).ok_or_else(|| section_missing(table))?;
                    let key = key.strip_prefix(&[TEXT_TERM]).ok_or_else(|| section_missing(table))?;
                    let (term, _) = split_ordered_place(key).ok_or_else(|| section_missing(table))?;
                    let term = String::from_utf8(term).map_err(|_| section_missing(table))?;
                    if query.pattern_match(&term).is_some_and(|scoring| scoring) && !terms.contains(&term) {
                        allocation.grow_to(allocation.bytes().saturating_add(term.len()).saturating_add(128)).map_err(corpus_error)?;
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
                    let section = source.read();
                    let mut versions = BTreeSet::new();
                    for (place, part) in source.places().iter().zip(&statistics) {
                        for (term, mode) in terms.iter().zip(&part.rare) {
                            if !mode.needs_postings() { continue; }
                            for entry in place_entries(&section, source, place, TEXT_TERM, Some(term)) {
                                context.check_cancelled()?;
                                allocation.grow_to(allocation.bytes().saturating_add(96))?;
                                versions.insert(entry.version);
                            }
                        }
                    }
                    let labels = label_index_versions(source.owner.snapshot(), &database.storage, &context.memory,
                        table, label_column, versions, visibility, &context.cancellation).await?;
                    source.admitted = Some(labels.keys().copied().collect());
                    labels
                } else {
                    BTreeMap::new()
                };
                for (place, part) in source.places().iter().zip(statistics) {
                    let mut stats = part.statistics;
                    for ((term, count), mode) in terms.iter().zip(&mut stats.frequencies).zip(part.rare) {
                        if mode.needs_postings() {
                            let section = source.read();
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
                let section = source.read();
                let exact = exact_statistics(execution, source, &section, &terms)?;
                totals.accumulate(exact);
            }
        }
    }
    for source in &sources { source.owner.require_pinned(table)?; }
    Ok((bind_corpus(query, terms, &totals, table)?, footprint))
}

fn bind_corpus(query: Query, terms: BTreeSet<String>, totals: &epochs::TextStatistics, table: &TableRef) -> Result<Scorer> {
    let counts = [totals.documents, totals.length].into_iter().chain(totals.frequencies.iter().copied());
    if counts.into_iter().any(|count| count < 0) { return Err(section_missing(table)); }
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

    fn read(&self) -> IndexRead<'_> {
        self.held.as_ref().expect("exact statistics opened the section").read().with_admitted_versions(self.admitted.as_ref())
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
    let mut prefix = ordered_place(place);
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
            budget.spend(&published.epochs);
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
