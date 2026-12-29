//! Pure SQL index-declaration target derivation and text-section diffs.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format_keys::{
    ordered_index_key::ORDERED_KIND,
    spatial_index_spec::{SPATIAL_KIND, SpatialSpec},
    vector_index_spec::{VECTOR_KIND, VectorSpec},
};
use rtdb_index::{
    derive::IndexTarget,
    projection::{Kind, Ordered, Projection, RouterScheme, SpatialEncoding, VectorEncoding},
    router::invalid_record,
    section::SectionKey,
};
use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId, SEARCH_KIND};
use rtdb_storage_encoding::id::TableRef;
use rtdb_text::spec::SearchSpec;
use rtdb_value::error::Result;

use crate::sql_step::{self, Maintained};

pub fn maintained_kind(kind: &KindId) -> bool {
    sql_step::is_kept(projection_of(kind))
}

fn projection_of(kind: &KindId) -> Maintained {
    sql_step::maintained(*kind == ORDERED_KIND, *kind == SEARCH_KIND, *kind == VECTOR_KIND, *kind == SPATIAL_KIND)
}

/// The signed-section projections a SQL declaration maintains under a table incarnation.
pub fn targets(declaration: &IndexDeclaration, generation: u64) -> Result<Vec<IndexTarget<'static>>> {
    let (kinds, filters) = match projection_of(&declaration.kind) {
        Maintained::Ordered => (vec![Kind::Ordered(Ordered::SqlRows { columns: declaration.columns.clone() })], Vec::new()),
        Maintained::Search => (text_projections(declaration)?, Vec::new()),
        Maintained::Vector => (vec![vector_projection(declaration)?], Vec::new()),
        Maintained::Spatial => (vec![spatial_projection(declaration)?], declaration.partition_columns.clone()),
        Maintained::Nothing => return Ok(Vec::new()),
    };
    kinds.into_iter().map(|kind| {
        let projection = Projection { kind, filters: filters.clone(), partitions: Vec::new(), sums: Vec::new(), typed_recipe: None };
        projection.validate()?;
        Ok(IndexTarget::unrouted(declaration.table.clone(), generation, projection))
    }).collect()
}

fn text_projections(declaration: &IndexDeclaration) -> Result<Vec<Kind>> {
    let analyzer = SearchSpec::decode(&declaration.spec)?.analyzer;
    Ok(declaration.columns.iter().map(|column| Kind::SqlText { column: column.clone(), analyzer }).collect())
}

fn vector_projection(declaration: &IndexDeclaration) -> Result<Kind> {
    VectorSpec::validate_partition_columns(&declaration.partition_columns)?;
    let spec = VectorSpec::decode(&declaration.spec)?;
    let column = sql_step::single_column(&declaration.columns).ok_or_else(invalid_record)?;
    let dimensions = sql_step::vector_width(spec.dimensions).ok_or_else(invalid_record)?;
    Ok(Kind::Vector {
        column: column.clone(), dimensions, encoding: VectorEncoding::SqlCosine, router: RouterScheme::LearnedPerPartition,
    })
}

pub(super) fn spatial_projection(declaration: &IndexDeclaration) -> Result<Kind> {
    SpatialSpec::validate_partition_columns(&declaration.partition_columns)?;
    SpatialSpec::decode(&declaration.spec)?;
    let column = sql_step::single_column(&declaration.columns).ok_or_else(invalid_record)?;
    Ok(Kind::Spatial { column: column.clone(), encoding: SpatialEncoding::SqlCover { spec: declaration.spec.clone() } })
}

/// Sections maintained for this SQL table, including hidden stages with a live lease.
pub fn maintained_targets(
    table: &TableRef, definition: &crate::branch_table::BranchTable, time: i64,
) -> Result<Vec<IndexTarget<'static>>> {
    let generation = definition.generation;
    let mut result = Vec::new();
    for index in definition.indexes.values() {
        result.extend(targets(&index.declaration(table, generation), generation)?);
    }
    for declaration in definition.maintained_sql_indexes(time) {
        result.extend(targets(declaration, generation)?);
    }
    Ok(result)
}

/// The text projections of `table` that `next` maintains at `time` and `previous`, the definition it replaces, did not: the
/// statistics held of one stopped at some earlier write ([`crate::history::DbHead::begin_text_statistics`]). Each comes with
/// the names that other builds give to it, because a record of such a build begins it under its own name. A declaration
/// that does not decode maintains nothing.
pub fn begun_text_sections(
    previous: Option<&crate::branch_table::BranchTable>, next: &crate::branch_table::BranchTable, time: i64,
) -> BTreeSet<SectionKey> {
    let begun = text_sections(next, time);
    if begun.is_empty() { return BTreeSet::new(); }
    let kept = previous.map(|definition| text_sections(definition, time)).unwrap_or_default();
    let mut names = BTreeSet::new();
    for (key, projection) in begun {
        let shared = kept.contains_key(&key);
        let Some(key) = sql_step::unshared(key, shared) else { continue };
        names.extend(projection.other_identities().into_iter().filter_map(|identity| {
            let other = SectionKey { identity, ..key.clone() };
            let shared = kept.contains_key(&other);
            sql_step::unshared(other, shared)
        }));
        names.insert(key);
    }
    names
}

fn text_sections(definition: &crate::branch_table::BranchTable, time: i64) -> BTreeMap<SectionKey, Projection> {
    definition.maintained_sql_indexes(time)
        .filter(|declaration| sql_step::holds_text(definition.dropped, declaration.kind == SEARCH_KIND))
        .flat_map(|declaration| sql_step::text_targets(targets(declaration, definition.generation)))
        .map(|target| (target.key, target.projection)).collect()
}

/// The text projections that `previous` declares and `next`, the definition that replaces it, does not, by every name that a
/// build gives to them. No later write or erase corrects the statistics held of one
/// ([`crate::history::DbHead::begin_text_statistics`]). A stage is declared until a definition leaves it out, whatever its lease.
pub fn ended_text_sections(
    previous: Option<&crate::branch_table::BranchTable>, next: &crate::branch_table::BranchTable,
) -> BTreeSet<SectionKey> {
    let names = |definition: &crate::branch_table::BranchTable| definition.maintained_sql_indexes(i64::MIN)
        .filter(|declaration| sql_step::holds_text(definition.dropped, declaration.kind == SEARCH_KIND))
        .flat_map(|declaration| sql_step::text_targets(targets(declaration, definition.generation)))
        .flat_map(|target| target.projection.other_identities().into_iter().chain([target.key.identity])
            .map(|identity| SectionKey { identity, ..target.key.clone() }).collect::<Vec<_>>())
        .collect::<BTreeSet<_>>();
    let Some(previous) = previous else { return BTreeSet::new() };
    let before = names(previous);
    if before.is_empty() { return before; }
    let after = names(next);
    before.into_iter().filter_map(|key| {
        let shared = after.contains(&key);
        sql_step::unshared(key, shared)
    }).collect()
}
