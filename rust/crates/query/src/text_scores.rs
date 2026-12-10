//! Statement admission of the scorer shared by SQL evaluation and ordered claims.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use rtdb_fold_persisted::{
    index::{section_missing, sql::{SEARCH_KIND, captured_sections, captured_target}},
    persisted::admit_index_versions,
    read::{Partition, published_text_statistics_at_clock},
};
use rtdb_plan::{ColumnId, Expr, Relation, RelationNode, ScalarId, Scan, TemporalFilter};
use rtdb_text::{
    Analyzer, query::Query,
    score::{Corpus, Scorer, Statistics},
    spec::SearchSpec,
};
use rtdb_typed::{
    index::{projection::{TEXT_DOCUMENT, TEXT_TERM}, section::ScanDirection},
    text::epochs,
};
use rtdb_value::{
    error::{Anomaly, Result},
    index_key::{ordered_bytes, ordered_place, prefix_range, split_ordered_place},
    labels::RowAccess,
    value::Value,
};

use crate::{context::Execution, scan::admission::ScanAdmission};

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
    // A placed table read across shards is ranked over every owner, each under its pin (SHARD-v2 ix-stats).
    let mut shards = BTreeSet::new();
    let placed: Vec<&Partition> = database.partitions().iter().filter(|partition| {
        let placement = partition.snapshot().placement(table);
        !placement.is_home() && partition.owner().is_some() && partition.share().of_table(placement).is_some()
    }).filter(|partition| shards.insert(partition.owner())).collect();
    if !placed.is_empty() { return bind_placed(execution, scan, column, analyzer, probe, &placed).await; }
    let mut owners = database.partitions().iter().filter(|partition| {
        let placement = partition.snapshot().placement(table);
        placement.is_home() && partition.share().of_table(placement) == Some(None)
    });
    let partition = owners.next().ok_or_else(|| section_missing(table))?;
    if owners.next().is_some() { return Err(section_missing(table)); }
    let read = partition.read();
    let definition = read.definition(table).ok_or_else(requires_index)?;
    let (declaration, ordinal) = definition.side_indexes.values()
        .filter(|declaration| declaration.kind == SEARCH_KIND)
        .find_map(|declaration| {
            let spec = SearchSpec::decode(&declaration.spec).ok()?;
            if spec.analyzer != analyzer { return None; }
            Some((declaration, declaration.columns.iter().position(|name| name == column)?))
        }).ok_or_else(requires_index)?;
    let section_key = captured_target(read, declaration, ordinal)?.key;
    let query = Query::analyzed(analyzer, probe)?;
    let bounds = rtdb_query_scan::basis::bounds(scan, read.snapshot(), execution).await?;
    let place: &[u8] = b"";
    let cut = read.cut();
    let visibility = context.visibility();
    let label_column = read.snapshot().label_column(table);
    let access = visibility.row_access(label_column.is_some());
    if access == RowAccess::Hidden && visibility.filters_table(true) {
        return Ok((Scorer::new(query, Statistics::Corpus(&Corpus::default())), TextStatisticsFootprint::default()));
    }

    let mut terms: BTreeSet<String> = query.literal_terms().map(|(term, _)| term.to_owned()).collect();
    let range = prefix_range(ordered_place(place));
    let mut held = None;
    let mut admitted = None;
    let mut scratch = context.memory.reserve(0)?;
    let allocation = Arc::get_mut(&mut scratch).expect("opening a scorer owns its scratch");
    let epoch_eligible = matches!(scan.system_time, TemporalFilter::Default)
        && matches!(scan.valid_time, TemporalFilter::Default)
        && bounds.system_time.lower() == cut.system_time
        && bounds.valid_time.lower() >= cut.system_time
        && !read.snapshot().has_overlays()
        && !visibility.requires_inspection(label_column.is_some());

    // Pattern expansion needs the same admitted dictionary even on the published path.
    let mut published = if epoch_eligible && !query.has_patterns() {
        select_epochs(read, &section_key, place, &terms, access, bounds.valid_time.lower())
    } else {
        Ok(None)
    };
    if !matches!(published, Ok(Some(_))) {
        held = Some(captured_sections(read, &database.storage, &context.memory, declaration, ordinal, &range).await?);
        if let Some(label_column) = label_column && visibility.restricts_table(true) {
            let documents = text_range(TEXT_DOCUMENT, None);
            let section = held.as_ref().expect("opened section").read();
            let mut versions = BTreeSet::new();
            for entry in section.entries_bitemporal(&documents, ScanDirection::Forward, bounds, cut.system_time.0) {
                allocation.grow_to(allocation.bytes().saturating_add(96))?;
                versions.insert(entry.version);
            }
            admitted = Some(admit_index_versions(read.snapshot(), &database.storage, &context.memory,
                table, label_column, versions, visibility, &context.cancellation).await?);
        }
        if query.has_patterns() {
            let section = held.as_ref().expect("opened section").read().with_admitted_versions(admitted.as_ref());
            for entry in section.entries_bitemporal(&text_range(TEXT_TERM, None), ScanDirection::Forward, bounds, cut.system_time.0) {
                context.check_cancelled()?;
                let (_, key) = split_ordered_place(&entry.key).ok_or_else(|| section_missing(table))?;
                let key = key.strip_prefix(&[TEXT_TERM]).ok_or_else(|| section_missing(table))?;
                let (term, _) = split_ordered_place(key).ok_or_else(|| section_missing(table))?;
                let term = String::from_utf8(term).map_err(|_| section_missing(table))?;
                if query.pattern_match(&term).is_some_and(|scoring| scoring) && !terms.contains(&term) {
                    allocation.grow_to(allocation.bytes().saturating_add(term.len()).saturating_add(128))?;
                    terms.insert(term);
                }
            }
            if epoch_eligible {
                published = select_epochs(read, &section_key, place, &terms, access, bounds.valid_time.lower());
            }
        }
    }
    let footprint = TextStatisticsFootprint {
        exact_statistics: !matches!(published, Ok(Some(_))),
        text_statistics_partition_limit: published.is_err(),
    };
    let corpus = match published {
        Ok(Some(statistics)) => {
            let mut corpus = Corpus::default();
            for (_, part) in statistics {
                let stats = part.statistics;
                corpus.documents += u64::try_from(stats.documents).map_err(|_| section_missing(table))?;
                corpus.tokens += u64::try_from(stats.length).map_err(|_| section_missing(table))?;
                for (term, count) in terms.iter().zip(stats.frequencies) {
                    *corpus.frequencies.entry(term.clone()).or_default() += u64::try_from(count).map_err(|_| section_missing(table))?;
                }
            }
            corpus
        }
        Ok(None) | Err(epochs::PartitionLimit) => {
            let section = held.as_ref().expect("exact statistics opened the section").read()
                .with_admitted_versions(admitted.as_ref());
            let mut corpus = Corpus::default();
            for entry in section.entries_bitemporal(&text_range(TEXT_DOCUMENT, None), ScanDirection::Forward, bounds, cut.system_time.0) {
                context.check_cancelled()?;
                corpus.documents += 1;
                corpus.tokens += u64::try_from(entry.summary.length).map_err(|_| section_missing(table))?;
            }
            for term in terms {
                let mut frequency = 0;
                for _ in section.entries_bitemporal(&text_range(TEXT_TERM, Some(&term)), ScanDirection::Forward, bounds, cut.system_time.0) {
                    context.check_cancelled()?;
                    frequency += 1;
                }
                corpus.frequencies.insert(term, frequency);
            }
            corpus
        }
    };
    Ok((Scorer::new(query, Statistics::Corpus(&corpus)), footprint))
}

/// The scorer of a placed table's text column, its corpus statistics summed over every owner (SHARD-v2 ix-stats, ix-cut).
///
/// Every input is the pinned owner's, taken at the cut and its one time: the declaration in force there
/// ([`Partition::declaration`]), the owner's label epochs at each place it holds ([`rtdb_fold_persisted::read::published_text_statistics_at_clock`]
/// at the pinned version and time) summed under the one [`epochs::PartitionBudget`] the whole read spends, never a head's later
/// declaration or epoch. Evidence that is missing refuses: an owner with no pin, a statement the published epochs cannot answer
/// (patterns, an overlay, a historical or inspected read, a place without a checkpoint, a spent budget) refuses
/// `rtdb.index/section-missing` rather than summing a head's.
async fn bind_placed(
    execution: &Execution, scan: &Scan, column: &str, analyzer: Analyzer, probe: &str, owners: &[&Partition],
) -> Result<(Scorer, TextStatisticsFootprint)> {
    let context = &execution.context;
    let table = &scan.table.name.table;
    let query = Query::analyzed(analyzer, probe)?;
    let visibility = context.visibility();
    let label_column = owners[0].snapshot().label_column(table);
    let access = visibility.row_access(label_column.is_some());
    if access == RowAccess::Hidden && visibility.filters_table(true) {
        return Ok((Scorer::new(query, Statistics::Corpus(&Corpus::default())), TextStatisticsFootprint::default()));
    }
    let terms: BTreeSet<String> = query.literal_terms().map(|(term, _)| term.to_owned()).collect();
    if query.has_patterns() { return Err(section_missing(table)); }
    let mut keyed = Vec::with_capacity(owners.len());
    for owner in owners {
        owner.require_pinned(table)?;
        let read = owner.read();
        let bounds = rtdb_query_scan::basis::bounds(scan, read.snapshot(), execution).await?;
        let time = owner.cut_time();
        let eligible = matches!(scan.system_time, TemporalFilter::Default)
            && matches!(scan.valid_time, TemporalFilter::Default)
            && bounds.system_time.lower() == time
            && bounds.valid_time.lower() >= time
            && !read.snapshot().has_overlays()
            && !visibility.requires_inspection(label_column.is_some());
        if !eligible { return Err(section_missing(table)); }
        let (declaration, ordinal) = owner.declarations(table).into_iter()
            .filter(|declaration| declaration.kind == SEARCH_KIND)
            .find_map(|declaration| {
                let spec = SearchSpec::decode(&declaration.spec).ok()?;
                if spec.analyzer != analyzer { return None; }
                let ordinal = declaration.columns.iter().position(|name| name == column)?;
                Some((declaration, ordinal))
            }).ok_or_else(requires_index)?;
        let generation = read.head().meta.definition_at(table, time).map(|definition| definition.generation)
            .ok_or_else(|| section_missing(table))?;
        let key = rtdb_fold_persisted::index::sql::targets(&declaration, generation)?.into_iter().nth(ordinal)
            .ok_or_else(|| section_missing(table))?.key;
        keyed.push((*owner, key, bounds.valid_time.lower()));
    }
    let places: Vec<(usize, Vec<u8>)> = keyed.iter().enumerate()
        .flat_map(|(index, (owner, key, _))| owner.read().head().meta.text_epoch_places(key).into_iter().map(move |place| (index, place)))
        .collect();
    let mut budget = epochs::PartitionBudget::new(access, places.len()).map_err(|_| section_missing(table))?;
    let term_bytes: Vec<&[u8]> = terms.iter().map(|term| term.as_bytes()).collect();
    let mut corpus = Corpus::default();
    for (index, place) in places {
        context.check_cancelled()?;
        let (owner, key, valid_at) = &keyed[index];
        let read = owner.read();
        let cut = owner.cut();
        let Some(published) = published_text_statistics_at_clock(
            read.head(), read.snapshot().lineage_erasures(), key, &place, &term_bytes, access,
            cut.basis.version(), cut.system_time, *valid_at, budget.remaining(),
        ).map_err(|_| section_missing(table))? else { return Err(section_missing(table)); };
        budget.spend(&published.epochs);
        let stats = published.statistics;
        corpus.documents += u64::try_from(stats.documents).map_err(|_| section_missing(table))?;
        corpus.tokens += u64::try_from(stats.length).map_err(|_| section_missing(table))?;
        for (term, count) in terms.iter().zip(stats.frequencies) {
            *corpus.frequencies.entry(term.clone()).or_default() += u64::try_from(count).map_err(|_| section_missing(table))?;
        }
    }
    Ok((Scorer::new(query, Statistics::Corpus(&corpus)), TextStatisticsFootprint::default()))
}

fn text_range(kind: u8, term: Option<&str>) -> rtdb_value::index_key::KeyRange {
    let mut prefix = ordered_place(b"");
    prefix.push(kind);
    if let Some(term) = term { ordered_bytes(term.as_bytes(), &mut prefix); }
    prefix_range(prefix)
}

fn select_epochs<'a>(
    read: &rtdb_fold_persisted::read::Read, key: &rtdb_typed::index::section::SectionKey,
    place: &'a [u8], terms: &BTreeSet<String>, access: RowAccess<'_>, valid_at: rtdb_value::timestamp::Timestamp,
) -> std::result::Result<Option<Vec<(&'a [u8], epochs::PublishedStatistics)>>, epochs::PartitionLimit> {
    let terms: Vec<_> = terms.iter().map(|term| term.as_bytes()).collect();
    let cut = read.cut();
    epochs::admit(access, std::iter::once(place), |place, access, limit| {
        published_text_statistics_at_clock(read.head(), read.snapshot().lineage_erasures(), key, place,
            &terms, access, cut.basis.version(), cut.system_time, valid_at, limit)
    })
}
