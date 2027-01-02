use std::{borrow::Borrow, collections::{BTreeMap, btree_map::Entry}, ops::Range, sync::Arc};

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, ListArray, NullArray, StructArray, UnionArray,
};
use arrow_schema::{DataType, Field as ArrowField};
use arrow_select::filter::FilterBuilder;
use crate::{CellReadCheck, copy_selected_cells, read_execution_value, read_execution_value_as};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_budget::paid::PaidHashSet;
use crate::memory::{cover_built, sole_charge};
use crate::picks::{NullFilled, by_first_use, by_page, place_of};
use crate::row_runs::RowRuns;
use crate::row_window::{repeated_rows, row_below, rows_below};
use crate::union_legs::{LegMap, LegPicks, only_one};
use crate::unnest_runs::{UnnestPiece, UnnestRuns};
use {rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType}, value::Value}, rtdb_value::{error::Result, timestamp::Timestamp}};

use crate::{
    BatchWork, PackedFloatColumn, PredicateSelection, ProbeRuns, ProbeRunSpans, batch_step,
    can_interleave_layout, flat, float_vector_kind, invalid, nested_layout,
    pack_float_vectors, readable_numeric_union, scalar_layout, size_error,
};

#[doc(hidden)]
pub trait ApplyOuterSpans: Send + Sync {
    fn reservation(&self) -> &Arc<MemoryReservation>;
    fn outer(&self, row: usize) -> usize;
    fn outer_range(&self, rows: Range<usize>) -> Option<Range<usize>>;
}

#[doc(hidden)]
pub trait NullableSpanRuns: Send + Sync {
    fn reservation(&self) -> &Arc<MemoryReservation>;
    fn position(&self, row: usize) -> (usize, usize);
    fn contains(&self, run: usize, end: usize) -> bool;
    fn iter(&self, rows: Range<usize>) -> Box<dyn Iterator<Item = (usize, usize)> + '_>;
}

#[doc(hidden)]
pub trait ApplyRowSelection: Send + Sync {
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool { crate::selection_step::selects_none(self.len()) }
    fn retained_bytes(&self) -> Result<usize>;
    fn owners(&self) -> Box<dyn Iterator<Item = &Arc<MemoryReservation>> + '_>;
    fn slice(&self, rows: &Range<usize>) -> Option<Arc<dyn ApplyRowSelection>>;
    fn get(&self, row: usize) -> Option<(usize, usize)>;
    fn iter(&self) -> Box<dyn Iterator<Item = (usize, usize)> + '_>;
    fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)>;
}

/// One output field of a page (Arrow-only; Pass J §3.4).
pub enum Column {
    /// Cells read through the source field and the put child's logical type, exactly as a row read takes them.
    Arrow { array: ArrayRef, field: Arc<ArrowField>, logical: Option<LogicalType> },
    Selected(SelectedColumn),
}

impl Column {
    /// A zero-row nullable Arrow column placeholder.
    pub fn empty() -> Self {
        Self::Arrow {
            array: Arc::new(arrow_array::NullArray::new(0)),
            field: Arc::new(ArrowField::new("null", DataType::Null, true)),
            logical: Some(LogicalType::Null),
        }
    }
}

pub type ArrowVector = (ArrayRef, Arc<ArrowField>, Option<LogicalType>);
pub type StoredVector = (ArrayRef, Arc<ArrowField>, Option<LogicalType>, Option<Arc<MemoryReservation>>);

#[derive(Clone, Copy)]
pub struct FundedArrowCell<'a> {
    pub array: &'a ArrayRef,
    pub field: &'a Arc<ArrowField>,
    pub logical: Option<&'a LogicalType>,
    pub owner: &'a Arc<MemoryReservation>,
    pub row: usize,
}

#[derive(Clone)]
pub struct SelectedColumn {
    pub sources: Arc<Vec<Option<StoredVector>>>,
    pub cells: SelectedRows,
}

#[derive(Clone)]
pub enum SelectedRows {
    Picks(Arc<Vec<(usize, usize)>>),
    Span(Range<usize>),
    Apply(Arc<dyn ApplyRowSelection>),
    Expanded {
        expansion: RowExpansion,
        rows: Range<usize>,
        input: Option<Arc<ExpansionInput>>,
    },
}

pub struct ExpansionInput {
    rows: SelectedRows,
    owner: Arc<MemoryReservation>,
}

#[derive(Clone)]
struct JoinProbeRows<'a> {
    spans: ProbeRunSpans<'a>,
    input: Option<&'a ExpansionInput>,
    current: std::iter::RepeatN<Option<(usize, usize)>>,
}

impl Iterator for JoinProbeRows<'_> {
    type Item = Option<(usize, usize)>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(cell) = self.current.next() { return Some(cell); }
        let (row, count) = self.spans.next()?;
        let cell = self.input.map_or(Some((0, row)), |input| input.rows.get(row));
        self.current = std::iter::repeat_n(cell, count - 1);
        Some(cell)
    }
}

#[derive(Clone)]
pub enum RowExpansion {
    ApplyOuter(Arc<dyn ApplyOuterSpans>),
    RepeatEach(usize),
    RepeatPage(usize),
    JoinProbe(Arc<ProbeRuns>),
    PageSpans(Arc<PageSpans>),
    NullableSpans(Arc<dyn NullableSpanRuns>),
    UnnestParents(Arc<UnnestRows>),
    UnnestGroups(Arc<UnnestRows>),
    UnnestChildren(Arc<UnnestRows>),
}

impl RowExpansion {
    pub fn get(&self, row: usize) -> (usize, usize) {
        match self {
            Self::ApplyOuter(spans) => (0, spans.outer(row)),
            Self::RepeatEach(width) => (0, batch_step::repeat_position(true, *width, row)),
            Self::RepeatPage(width) => (0, batch_step::repeat_position(false, *width, row)),
            Self::JoinProbe(runs) => (0, runs.input_row(row)),
            _ => self.span_position(row),
        }
    }

    fn span_position(&self, row: usize) -> (usize, usize) {
        match self {
            Self::PageSpans(spans) => spans.pages.place(row),
            Self::NullableSpans(spans) => spans.position(row),
            _ => self.get_unnest(row),
        }
    }

    fn get_unnest(&self, row: usize) -> (usize, usize) {
        match self {
            Self::UnnestParents(runs) => (0, runs.groups.read(row).parent),
            Self::UnnestGroups(runs) => (0, runs.groups.at(row)),
            Self::UnnestChildren(runs) => runs.groups.read(row).child.map_or((0, 0), |c| c),
            _ => (0, 0),
        }
    }

    pub fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)> {
        let (source, start) = self.get(rows.start);
        match self {
            Self::ApplyOuter(spans) => spans.outer_range(rows).map(|rows| (0, rows)),
            Self::RepeatPage(width) => repeated_rows(*width, &rows).map(|rows| (0, rows)),
            _ => self.contiguous_span(source, start, rows),
        }
    }

    fn contiguous_span(&self, source: usize, start: usize, rows: Range<usize>) -> Option<(usize, Range<usize>)> {
        let children = match self { Self::UnnestChildren(runs) => Some(runs), _ => None };
        if let Some(runs) = batch_step::child_span(source, children) {
            return runs.groups.elements(rows.start, rows.end);
        }
        if self.is_unit_step_contiguous(source, &rows) {
            return Some((source, start..start.checked_add(rows.len())?));
        }
        None
    }

    fn is_unit_step_contiguous(&self, source: usize, rows: &Range<usize>) -> bool {
        match self {
            Self::RepeatEach(1) => true,
            Self::JoinProbe(runs) => runs.contiguous(rows),
            Self::PageSpans(spans) => spans.pages.reaches(source, rows.end),
            Self::NullableSpans(spans) => spans.contains(source, rows.end),
            _ => rows.len() == 1,
        }
    }

    fn owner(&self) -> Option<&Arc<MemoryReservation>> {
        match self {
            Self::ApplyOuter(spans) => Some(spans.reservation()),
            Self::PageSpans(spans) => Some(&spans.reservation),
            Self::NullableSpans(spans) => Some(spans.reservation()),
            Self::JoinProbe(runs) => runs.owner(),
            _ => self.unnest_owner(),
        }
    }

    fn unnest_owner(&self) -> Option<&Arc<MemoryReservation>> {
        match self {
            Self::UnnestParents(runs) | Self::UnnestGroups(runs) | Self::UnnestChildren(runs) => Some(&runs.reservation),
            _ => None,
        }
    }
}

pub struct PageSpans {
    pages: RowRuns<()>,
    reservation: Arc<MemoryReservation>,
}

impl PageSpans {
    /// The memory of `pages` pages.
    pub fn bytes(pages: usize) -> Result<usize> {
        pages.checked_mul(RowRuns::<()>::RUN_BYTES).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)
    }

    /// The rows of `pages` pages, one page after another, from the number of rows of each.
    pub fn new(pages: usize, lengths: impl Iterator<Item = usize>, reservation: Arc<MemoryReservation>) -> Result<Self> {
        let mut spans = RowRuns::with_capacity(pages);
        for rows in lengths {
            if !spans.push(rows, ()) { return Err(size_error()); }
        }
        Ok(Self { pages: spans, reservation })
    }
}

pub struct UnnestRows {
    groups: UnnestRuns,
    reservation: Arc<MemoryReservation>,
}

pub struct UnnestRun {
    pub parent: usize,
    pub child: Option<(usize, usize)>,
    pub ordinal_start: usize,
    pub len: usize,
}

impl UnnestRows {
    pub fn runs(&self) -> impl Iterator<Item = UnnestRun> + '_ {
        self.groups.runs().map(|(UnnestPiece { parent, child, ordinal_start }, len)| UnnestRun { parent, child, ordinal_start, len })
    }

    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { groups: UnnestRuns::new(), reservation: memory.reserve(256)? })
    }

    pub fn push(&mut self, parent: usize, child: Option<(usize, Range<usize>)>, ordinality: bool,
        memory: &Arc<MemoryBudget>) -> Result<()> {
        let count = child.as_ref().map_or(1, |(_, rows)| rows.len());
        if !batch_step::unnest_ordinal_fits(ordinality, child.is_some(), count) {
            return Err(invalid(crate::errors::ORDINALITY_OVERFLOW, "List ordinal exceeds signed32 bits"));
        }
        self.push_run(count, UnnestPiece { parent, child: child.map(|(source, rows)| (source, rows.start)), ordinal_start: 0 }, memory)
    }

    fn push_run(&mut self, count: usize, piece: UnnestPiece, memory: &Arc<MemoryBudget>) -> Result<()> {
        if let Some(current) = self.groups.full_capacity() {
            let capacity = batch_step::unnest_next_capacity(current).ok_or_else(size_error)?;
            let bytes = batch_step::column_batch_capacity_bytes(capacity, UnnestRuns::RUN_BYTES).ok_or_else(size_error)?;
            let reservation = memory.reserve(bytes)?;
            self.groups.reserve_to(capacity);
            self.reservation = reservation;
        }
        if self.groups.push(count, piece) { Ok(()) } else { Err(size_error()) }
    }

    pub fn len(&self) -> usize { self.groups.rows() }

    pub fn group_count(&self) -> usize { self.groups.count() }

    /// The part of `run` among the rows `rows`, where the run has list elements.
    fn cut(&self, run: usize, rows: Range<usize>) -> Result<(UnnestPiece, usize)> {
        let (piece, count) = self.groups.cut(run, rows.start, rows.end);
        if piece.child.is_none() {
            return Err(invalid(crate::errors::COLUMN_LIST, "Candidate runs contain real list elements"));
        }
        Ok((piece, count))
    }

    pub fn candidate_window(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let mut window = Self::new(memory)?;
        for index in self.groups.at(rows.start)..self.groups.count() {
            let (piece, count) = self.cut(index, rows.clone())?;
            window.push_run(count, piece, memory)?;
            if self.groups.end(index) >= rows.end { break; }
        }
        Ok(Arc::new(window))
    }

    pub fn fill_unmatched_until(&mut self, end: usize, context: &dyn BatchWork) -> Result<()> {
        let start = self.groups.last().map_or(0, |last| last.parent + 1);
        for parent in start..end {
            context.check_cancelled_at(parent)?;
            self.push_run(1, UnnestPiece { parent, child: None, ordinal_start: 0 }, context.memory())?;
        }
        Ok(())
    }

    pub fn append_survivors(&mut self, candidates: &Self, selection: &PredicateSelection,
        context: &dyn BatchWork) -> Result<()> {
        let mut selected = selection.mask().values().set_slices().peekable();
        for index in 0..candidates.groups.count() {
            if !self.append_group(candidates, index, &mut selected, context)? { break; }
        }
        Ok(())
    }

    fn append_group(&mut self, candidates: &Self, index: usize,
        selected: &mut std::iter::Peekable<impl Iterator<Item = (usize, usize)>>, context: &dyn BatchWork) -> Result<bool> {
        use batch_step::SliceTurn;
        let boundary = candidates.groups.end(index);
        while let Some(&(start, end)) = selected.peek() {
            let turn = batch_step::survivor_turn(start, end, boundary);
            if turn == SliceTurn::Later { return Ok(true); }
            let (piece, count) = candidates.cut(index, start..end)?;
            self.fill_unmatched_until(piece.parent, context)?;
            self.push_surviving_run(count, piece, context.memory())?;
            if turn == SliceTurn::Split { return Ok(true); }
            selected.next().ok_or_else(row_error)?;
        }
        Ok(false)
    }

    fn push_surviving_run(&mut self, count: usize, piece: UnnestPiece, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.groups.goes_on(piece) {
            return if self.groups.lengthen(count, piece) { Ok(()) } else { Err(size_error()) };
        }
        self.push_run(count, piece, memory)
    }
}


impl SelectedRows {
    pub fn len(&self) -> usize {
        match self {
            Self::Picks(cells) => cells.len(),
            Self::Span(rows) | Self::Expanded { rows, .. } => rows.len(),
            Self::Apply(selection) => selection.len(),
        }
    }

    pub fn get(&self, row: usize) -> Option<(usize, usize)> {
        match self {
            Self::Picks(cells) => cells.get(row).copied(),
            Self::Span(rows) => row_below(rows, row).map(|row| (0, row)),
            Self::Apply(selection) => selection.get(row),
            Self::Expanded { expansion, rows, input } => {
                let cell = expansion.get(row_below(rows, row)?);
                input.as_ref().map_or(Some(cell), |input| input.rows.get(cell.1))
            }
        }
    }

    #[allow(clippy::expect_used, reason = "An expansion covers every row of its selection, and a missing row must not shorten the column.")]
    pub fn iter(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let probe = self.join_probe_rows(0..self.len());
        let (picks, span, apply) = match self {
            Self::Picks(cells) => (cells.as_slice(), 0..0, None),
            Self::Span(rows) => (&[][..], rows.clone(), None),
            Self::Apply(selection) => (&[][..], 0..0, Some(selection)),
            Self::Expanded { .. } => (&[][..], 0..0, None),
        };
        let (expanded, window) = self.expanded_iter();
        probe.into_iter().flatten().map(|cell| cell.expect("The expansion covers the selection"))
            .chain(picks.iter().copied())
            .chain(span.map(|row| (0, row)))
            .chain(expanded.map(|row| self.get(row).expect("The expansion covers the selection")))
            .chain(apply.into_iter().flat_map(|selection| selection.iter()))
            .chain(window.into_iter().flat_map(|(spans, rows)| spans.iter(rows.clone())))
    }

    fn expanded_iter(&self) -> (Range<usize>, Option<(&Arc<dyn NullableSpanRuns>, &Range<usize>)>) {
        match self {
            Self::Expanded { expansion: RowExpansion::NullableSpans(spans), rows, input: None } => (0..0, Some((spans, rows))),
            Self::Expanded { expansion: RowExpansion::JoinProbe(_), .. } => (0..0, None),
            Self::Expanded { rows, .. } => (0..rows.len(), None),
            Self::Picks(_) | Self::Span(_) | Self::Apply(_) => (0..0, None),
        }
    }

    fn join_probe_rows(&self, rows: Range<usize>) -> Option<JoinProbeRows<'_>> {
        let Self::Expanded { expansion: RowExpansion::JoinProbe(runs), rows: span, input } = self else {
            return None;
        };
        Some(JoinProbeRows {
            spans: runs.spans(rows_below(span, &rows)?),
            input: input.as_deref(),
            current: std::iter::repeat_n(None, 0),
        })
    }

    /// These rows alone. Rows that are not all there are refused, since a shorter column would misplace those after it.
    pub fn slice(&self, rows: Range<usize>) -> Result<Self> {
        self.window(rows).ok_or_else(row_error)
    }

    fn window(&self, rows: Range<usize>) -> Option<Self> {
        Some(match self {
            Self::Picks(cells) => Self::Picks(Arc::new(cells.get(rows)?.to_vec())),
            Self::Span(span) => Self::Span(rows_below(span, &rows)?),
            Self::Apply(selection) => Self::Apply(selection.slice(&rows)?),
            Self::Expanded { expansion, rows: span, input } => Self::Expanded {
                expansion: expansion.clone(), rows: rows_below(span, &rows)?, input: input.clone(),
            },
        })
    }

    pub fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)> {
        if !batch_step::selected_rows_contiguous_precheck(rows.start, rows.end, self.len()) { return None; }
        match self {
            Self::Span(span) => rows_below(span, &rows).map(|rows| (0, rows)),
            Self::Picks(cells) => crate::picks::run_of(cells.get(rows)?),
            Self::Apply(selection) => selection.contiguous(rows),
            Self::Expanded { expansion, rows: span, input } =>
                Self::expanded_span(expansion, rows_below(span, &rows)?, input.as_deref()),
        }
    }

    fn expanded_span(expansion: &RowExpansion, rows: Range<usize>, input: Option<&ExpansionInput>) -> Option<(usize, Range<usize>)> {
        let (source, rows) = expansion.contiguous(rows)?;
        match input { Some(input) => input.rows.contiguous(rows), None => Some((source, rows)) }
    }

    pub(crate) fn expansion_owners(&self) -> impl Iterator<Item = &Arc<MemoryReservation>> {
        std::iter::successors(Some(self), |rows| match *rows {
            Self::Expanded { input: Some(input), .. } => Some(&input.rows),
            _ => None,
        }).flat_map(|rows| match rows {
            Self::Expanded { expansion, input, .. } => [expansion.owner(), input.as_ref().map(|input| &input.owner)],
            _ => [None, None],
        }.into_iter().flatten().chain(match rows {
            Self::Apply(selection) => Some(selection),
            _ => None,
        }.into_iter().flat_map(|selection| selection.owners())))
    }
}

impl SelectedColumn {
    pub fn new(sources: Vec<Option<StoredVector>>, cells: Arc<Vec<(usize, usize)>>) -> Self {
        Self { sources: Arc::new(sources), cells: SelectedRows::Picks(cells) }
    }

    /// The vector that a cell names, or `None` where it is absent.
    #[allow(clippy::indexing_slicing, reason = "The cells of a column name its own sources, and one that does not must not read as absent.")]
    pub(crate) fn vector(&self, source: usize) -> Option<&StoredVector> { self.sources[source].as_ref() }

    pub fn source(&self, row: usize) -> Result<Option<(&StoredVector, usize)>> {
        let (source, offset) = self.cells.get(row).ok_or_else(row_error)?;
        Ok(self.vector(source).map(|source| (source, offset)))
    }

    pub fn source_layouts(&self) -> impl Iterator<Item = (&dyn Array, &ArrowField, Option<&LogicalType>)> {
        self.sources.iter().flatten().map(|(array, field, logical, _)| (array.as_ref(), field.as_ref(), logical.as_ref()))
    }

    pub fn arrow_cells(&self) -> impl Iterator<Item = Option<(&dyn Array, &ArrowField, Option<&LogicalType>, usize)>> {
        self.cells.iter().map(|(source, row)| {
            self.vector(source).map(|(array, field, logical, _)| {
                (array.as_ref(), field.as_ref(), logical.as_ref(), row)
            })
        })
    }

    fn select(self, selection: &PredicateSelection, span: Option<&Range<usize>>) -> Result<Self> {
        let cells = if let Some(rows) = span {
            self.cells.slice(rows.clone())?
        } else {
            let mut cells = Vec::with_capacity(selection.count());
            for row in selection.mask().values().set_indices() { cells.push(self.cells.get(row).ok_or_else(row_error)?); }
            SelectedRows::Picks(Arc::new(cells))
        };
        Ok(Self { sources: self.sources, cells })
    }

    pub fn fragment_boundaries(&self, boundaries: &mut [bool]) {
        if batch_step::scan_fragments(self.sources.len(), matches!(&self.cells, SelectedRows::Span(_))) {
            self.mark_boundaries(boundaries);
        }
    }

    fn mark_boundaries(&self, boundaries: &mut [bool]) {
        let layout = |source: usize| self.vector(source).map(|(_, field, logical, _)| (field, logical));
        let mut cells = self.cells.iter().map(|(source, _)| source);
        let Some(mut left) = cells.next() else { return; };
        for (boundary, right) in boundaries.iter_mut().skip(1).zip(cells) {
            if batch_step::fragment_boundary_needed(*boundary, left == right, layout(left) == layout(right)) {
                *boundary = true;
            }
            left = right;
        }
    }

    pub fn list_values(&self, name: &str, memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<ArrowField>, Arc<MemoryReservation>)> {
        let _inventory = memory.reserve(self.cells.len().checked_mul(96).ok_or_else(size_error)?)?;
        let mut boundaries = vec![false; self.cells.len()];
        self.fragment_boundaries(&mut boundaries);
        let ends = boundaries.into_iter().enumerate().filter_map(|(index, boundary)| boundary.then_some(index))
            .chain(std::iter::once(self.cells.len()));
        let mut legs = Vec::new();
        let mut start = 0;
        for end in ends {
            legs.push(self.list_value_leg(start..end, memory)?);
            start = end;
        }
        reduce_list_value_legs(name, legs, memory)
    }

    fn list_value_leg(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<ArrowField>, Arc<MemoryReservation>)> {
        let ((array, field, _), charge) = self.fragment_vector(rows, memory)?;
        let logical = crate::from_field(&field)?;
        if logical.is_unencoded() {
            return Ok((array, field, charge));
        }
        let target = crate::to_field(field.name(), &logical.unencoded())?;
        let _relayout = memory.reserve(crate::arrow_relayout_bound(array.as_ref(), &field, &target)?)?;
        let (field, array) = crate::relayout_arrow_column(array, &field, &target)?;
        let bytes = crate::charge_step::retained_column(array.get_array_memory_size(), field.size()).ok_or_else(size_error)?;
        let retained = memory.reserve(bytes)?;
        Ok((array, Arc::new(field), retained))
    }

    pub fn fragment_source(&self, rows: Range<usize>) -> Option<(ArrowVector, Range<usize>)> {
        let ((array, field, logical, _), rows) = self.contiguous_source(rows)?;
        Some(((Arc::clone(array), Arc::clone(field), logical.clone()), rows))
    }

    pub fn contiguous_source(&self, rows: Range<usize>) -> Option<(&StoredVector, Range<usize>)> {
        let (source, span) = self.cells.contiguous(rows)?;
        let vector = self.sources.get(source)?.as_ref()?;
        (span.end <= vector.0.len()).then_some((vector, span))
    }

    pub fn fragment_vector(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>)
        -> Result<(ArrowVector, Arc<MemoryReservation>)> {
        self.uniform_fragment_vector(rows, memory)?.ok_or_else(|| invalid(crate::errors::FRAGMENT_LAYOUT, "Fragment rows differ in layout"))
    }

    /// As `fragment_vector`, `Ok(None)` where the rows' sources differ in layout.
    #[allow(clippy::expect_used, reason = "A fragment lies within the rows of this column, and a missing row must not read as null.")]
    pub fn uniform_fragment_vector(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrowVector, Arc<MemoryReservation>)>> {
        let mut probe = self.cells.join_probe_rows(rows.clone());
        let cells = rows.clone().map(move |row| {
            match &mut probe {
                Some(probe) => probe.next().flatten(),
                None => self.cells.get(row),
            }.expect("A fragment has this row")
        });
        if !self.uniform_sources(cells.clone()) { return Ok(None); }
        let Some((_, field, logical, _)) = cells.clone().next().and_then(|(source, _)| self.vector(source)) else {
            return self.empty_fragment_null_vector(rows.len(), memory).map(Some);
        };
        self.copy_fragment(field, logical, cells, memory).map(Some)
    }

    fn uniform_sources(&self, mut cells: impl Iterator<Item = (usize, usize)>) -> bool {
        let layout = |source: usize| self.vector(source).map(|(_, field, logical, _)| (field, logical));
        let Some((first, _)) = cells.next() else { return true; };
        cells.all(|(source, _)| layout(source) == layout(first))
    }

    fn copy_fragment(&self, field: &Arc<ArrowField>, logical: &Option<LogicalType>,
        cells: impl ExactSizeIterator<Item = (usize, usize)> + Clone, memory: &Arc<MemoryBudget>,
    ) -> Result<(ArrowVector, Arc<MemoryReservation>)> {
        let bound = self.uniform_fragment_bound(field, cells.clone())?;
        let mut reservation = memory.reserve(bound)?;
        let (used, picks) = by_first_use(&cells.collect::<Vec<_>>());
        let inputs = used.into_iter().map(|source| {
            let (array, ..) = self.vector(source).ok_or_else(|| invalid(crate::errors::FRAGMENT_LAYOUT, "Fragment rows differ in layout"))?;
            Ok(array.as_ref())
        }).collect::<Result<Vec<&dyn Array>>>()?;
        let output = copy_selected_cells(&inputs, &picks)?;
        sole_charge(&mut reservation)?.settle_to(output.get_array_memory_size())?;
        Ok(((output, Arc::clone(field), logical.clone()), reservation))
    }

    fn empty_fragment_null_vector(&self, len: usize, memory: &Arc<MemoryBudget>) -> Result<(ArrowVector, Arc<MemoryReservation>)> {
        let name = self.sources.iter().flatten().next().map_or("", |(_, field, ..)| field.name());
        let array = Arc::new(arrow_array::NullArray::new(len)) as ArrayRef;
        let field = Arc::new(ArrowField::new(name, DataType::Null, true));
        let reservation = memory.reserve(array.get_array_memory_size())?;
        Ok(((array, field, Some(LogicalType::Null)), reservation))
    }

    fn uniform_fragment_bound(&self, field: &ArrowField, mut cells: impl ExactSizeIterator<Item = (usize, usize)>) -> Result<usize> {
        let sources = self.sources.len().min(cells.len());
        let base = sources.checked_mul(64)
            .and_then(|bytes| field.size().checked_mul(8).and_then(|schema| bytes.checked_add(schema)))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        cells.try_fold(base, |bytes, (source, row)| {
            let (array, field, ..) = self.vector(source).ok_or_else(|| invalid(crate::errors::FRAGMENT_LAYOUT, "Fragment rows differ in layout"))?;
            let cell = crate::estimate_copy_cell_bytes(field, array.as_ref(), row)?;
            batch_step::cell_copy_bound_step(bytes, cell).ok_or_else(size_error)
        })
    }

    pub fn null_test(&self, is_null: bool) -> Option<Vec<Option<bool>>> {
        if !self.sources.iter().flatten().all(|(_, field, logical, _)| logical.as_ref().is_some_and(|ty| stable_read_layout(ty, field))) {
            return None;
        }
        self.arrow_cells().map(|cell| {
            let null = cell.map_or(Some(true), |(array, field, _, row)| arrow_cell_is_null(field, array, row))?;
            Some(Some(null == is_null))
        }).collect()
    }
}

pub fn arrow_cell_is_null(field: &ArrowField, array: &dyn Array, row: usize) -> Option<bool> {
    match field.data_type() {
        DataType::Null => field.is_nullable().then_some(true),
        DataType::Union(fields, arrow_schema::UnionMode::Dense) => {
            crate::parts::leg(fields, array, row).map_or(None, |leg| arrow_cell_is_null(leg.field, leg.array, leg.row))
        }
        _ => Some(array.is_null(row)),
    }
}

fn arrow_value(array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>, row: usize) -> Result<Value> {
    let value = match logical {
        Some(logical) => read_execution_value_as(logical, field, array, row)?,
        None => read_execution_value(field, array, row)?,
    };
    Ok(if matches!(value, Value::Undefined) { Value::Null } else { value })
}

fn arrow_value_bound(array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>, row: usize) -> Result<usize> {
    if logical.is_some() { crate::estimate_read_cell_bytes(field, array, row) }
    else { crate::estimate_read_value_bytes(field, array, row) }
}

impl Column {
    fn needs_filter_picks(&self) -> bool {
        batch_step::filter_needs_picks(
            matches!(self, Self::Selected(_)),
            matches!(self, Self::Selected(SelectedColumn { cells: SelectedRows::Picks(_), .. })),
        )
    }

    pub fn borrow_plain_arrow(array: &ArrayRef, field: &Arc<ArrowField>) -> Self {
        let supported = matches!(field.data_type(),
            DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary
            | DataType::Date32 | DataType::Timestamp(_, _) | DataType::Null);
        let logical = batch_step::borrowable_field(field.metadata().is_empty(), supported)
            .then(|| resolved_field_type(field, None)).flatten().filter(|ty| *ty != LogicalType::Nothing);
        Self::Arrow { array: Arc::clone(array), field: Arc::clone(field), logical }
    }

    pub fn funded_arrow_cell<'a>(&'a self, row: usize, owner: &'a Arc<MemoryReservation>)
        -> Option<Option<FundedArrowCell<'a>>> {
        match self {
            Self::Arrow { array, field, logical } => Some(Some(FundedArrowCell { array, field, logical: logical.as_ref(), owner, row })),
            Self::Selected(column) => Some(column.source(row).ok()?.map(|((array, field, logical, custody), row)| {
                let owner = match custody { Some(charge) => charge, None => owner };
                FundedArrowCell { array, field, logical: logical.as_ref(), owner, row }
            })),
        }
    }

    pub fn arrow_cell(&self, row: usize) -> Option<Option<(&dyn Array, &ArrowField, Option<&LogicalType>, usize)>> {
        match self {
            Self::Arrow { array, field, logical } => Some(Some((array.as_ref(), field, logical.as_ref(), row))),
            Self::Selected(column) => Some(column.source(row).ok()?.map(|((array, field, logical, _), offset)| {
                (array.as_ref(), field.as_ref(), logical.as_ref(), offset)
            })),
        }
    }

    pub fn validate_readable_cell(&self, row: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        if let Some(Some((array, field, logical, offset))) = self.arrow_cell(row) {
            admit_cell_read(field, array, logical, offset, memory)?;
        }
        Ok(())
    }

    pub fn null_at(&self, row: usize) -> Option<bool> {
        match self.arrow_cell(row)? {
            Some((array, field, Some(logical), offset)) if stable_read_layout(logical, field) => arrow_cell_is_null(field, array, offset),
            None => Some(true),
            _ => None,
        }
    }

    pub fn execution_value(&self, row: usize, admit_dates: bool) -> Result<Value> {
        let mut value = self.value(row)?;
        if admit_dates { value.admit_expression_dates()?; }
        Ok(value)
    }

    pub fn value(&self, row: usize) -> Result<Value> {
        match self {
            Self::Arrow { array, field, logical } => arrow_value(array.as_ref(), field, logical.as_ref(), row),
            Self::Selected(column) => column.source(row)?.map_or(Ok(Value::Null), |((array, field, logical, _), offset)| {
                arrow_value(array.as_ref(), field, logical.as_ref(), offset)
            }),
        }
    }
    pub fn bound(&self, row: usize) -> Result<usize> {
        match self {
            Self::Arrow { array, field, logical } => arrow_value_bound(array.as_ref(), field, logical.as_ref(), row),
            Self::Selected(column) => column.source(row)?.map_or(Ok(std::mem::size_of::<Value>()), |((array, field, logical, _), offset)| {
                arrow_value_bound(array.as_ref(), field, logical.as_ref(), offset)
            }),
        }
    }
    pub fn retained_bytes(&self) -> Result<usize> {
        match self {
            Self::Arrow { array, .. } => Ok(array.get_array_memory_size()),
            Self::Selected(column) => Self::selected_bytes(column),
        }
    }

    fn selected_bytes(column: &SelectedColumn) -> Result<usize> {
        let cells = match &column.cells {
            SelectedRows::Picks(cells) => cells.capacity().checked_mul(size_of::<(usize, usize)>()).ok_or_else(size_error)?,
            SelectedRows::Span(_) | SelectedRows::Expanded { .. } => 0,
            SelectedRows::Apply(selection) => selection.retained_bytes()?,
        };
        let sources = column.sources.capacity().checked_mul(size_of::<Option<StoredVector>>()).ok_or_else(size_error)?;
        let base = cells.checked_add(sources).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        column.sources.iter().flatten().try_fold(base, Self::source_bytes)
    }

    fn source_bytes(bytes: usize, (array, _, logical, owner): &StoredVector) -> Result<usize> {
        let owned = if owner.is_none() { array.get_array_memory_size() } else { 0 };
        let metadata = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
        bytes.checked_add(owned).and_then(|bytes| bytes.checked_add(metadata)).ok_or_else(size_error)
    }
}

/// A page of columns sharing one row count, charged for every column it retains.
pub struct ColumnBatch {
    pub columns: Vec<Column>,
    pub len: usize,
    reservation: Arc<MemoryReservation>,
    appended: Vec<Arc<MemoryReservation>>,
}

impl ColumnBatch {
    pub fn with_column_capacity(len: usize, width: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(projection_page_bytes(width)?)?;
        Ok(Self { columns: Vec::with_capacity(width), len, reservation, appended: Vec::with_capacity(width) })
    }

    pub fn append_column(&mut self, column: Column, mut reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<()> {
        use std::mem::size_of;
        let metadata = match &column {
            Column::Arrow { field, logical, .. } => field.size().checked_add(
                logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?,
            ).ok_or_else(size_error)?,
            _ => 0,
        };
        let bytes = column.retained_bytes()?
            .checked_add(metadata)
            .and_then(|bytes| bytes.checked_add(size_of::<Column>() + size_of::<Arc<MemoryReservation>>() + 256))
            .ok_or_else(size_error)?;
        let lease = sole_charge(&mut reservation)?;
        lease.settle_to(bytes)?;
        self.append_funded_column(column, reservation, memory)
    }

    pub fn append_funded_column(&mut self, column: Column, reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let grow_columns = self.columns.len() == self.columns.capacity();
        let grow_leases = self.appended.len() == self.appended.capacity();
        if grow_columns || grow_leases {
            let columns = if grow_columns { std::mem::size_of_val(self.columns.as_slice()) } else { 0 };
            let leases = if grow_leases { std::mem::size_of_val(self.appended.as_slice()) } else { 0 };
            let bytes = columns.checked_add(leases).ok_or_else(size_error)?;
            let _scratch = (bytes != 0).then(|| memory.reserve(bytes)).transpose()?;
            self.columns.reserve_exact(1);
            self.appended.reserve_exact(1);
        }
        self.columns.push(column);
        self.appended.push(reservation);
        Ok(())
    }

    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.reservation }

    pub fn remove_column(&mut self, position: usize) -> (Column, Option<Arc<MemoryReservation>>) {
        let appended = batch_step::appended_slot_index(position, self.columns.len(), self.appended.len());
        (self.columns.remove(position), appended.map(|index| self.appended.remove(index)))
    }

    /// Drop temporary columns and their trailing charges, retaining the shared prefix and the space for another column.
    pub fn truncate_columns(&mut self, width: usize) {
        let removed = self.columns.len().saturating_sub(width);
        self.columns.truncate(width);
        self.appended.truncate(self.appended.len().saturating_sub(removed));
    }

    pub fn from_funded_parts(
        columns: Vec<Column>, len: usize, reservation: Arc<MemoryReservation>, appended: Vec<Arc<MemoryReservation>>,
    ) -> Self {
        debug_assert!(appended.len() <= columns.len());
        Self { columns, len, reservation, appended }
    }

    /// The column at `position`, refusing a position past the page's columns.
    pub(crate) fn column_at(&self, position: usize) -> Result<&Column> {
        self.columns.get(position).ok_or_else(|| invalid(crate::errors::COLUMN_INDEX, "Column index exceeds batch width"))
    }

    #[allow(clippy::indexing_slicing, reason = "The appended charges belong to the last columns, so a position among the columns is among them.")]
    pub fn column_reservation(&self, position: usize) -> &Arc<MemoryReservation> {
        batch_step::appended_slot_index(position, self.columns.len(), self.appended.len())
            .map_or(&self.reservation, |index| &self.appended[index])
    }

    pub fn sharing(columns: Vec<Column>, len: usize, reservation: Arc<MemoryReservation>) -> Self {
        Self { columns, len, reservation, appended: Vec::new() }
    }

    /// A page of columns allocated under `reservation`, whose charge becomes exactly what they retain.
    pub fn settled(columns: Vec<Column>, len: usize, mut reservation: Arc<MemoryReservation>) -> Result<Self> {
        let base = batch_step::column_batch_capacity_bytes(columns.capacity(), size_of::<Column>()).ok_or_else(size_error)?;
        let bytes = columns.iter().try_fold(base, |bytes, column| bytes.checked_add(column.retained_bytes()?).ok_or_else(size_error))?;
        let lease = Arc::get_mut(&mut reservation).ok_or_else(|| invalid(crate::errors::COLUMN_SIZE, "A column page's charge is shared"))?;
        lease.settle_to(bytes)?;
        Ok(Self { columns, len, reservation, appended: Vec::new() })
    }
    pub fn try_clone(&self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let width = self.columns.len();
        let base = projection_page_bytes(width)?;
        let bytes = self.columns.iter().try_fold(base, |bytes, column| {
            let copied = match column {
                Column::Arrow { logical, .. } => logical.as_ref().map_or(Ok(0), |logical| {
                    logical.retained_bytes()?.checked_sub(size_of::<LogicalType>()).ok_or_else(size_error)
                })?,
                Column::Selected(_) => 0,
            };
            bytes.checked_add(copied).ok_or_else(size_error)
        })?;
        let reservation = memory.reserve(bytes)?;
        let mut columns = Vec::with_capacity(width);
        let mut appended = Vec::with_capacity(width);
        for (position, column) in self.columns.iter().enumerate() {
            columns.push(column.duplicate());
            appended.push(Arc::clone(self.column_reservation(position)));
        }
        Ok(Self { columns, len: self.len, reservation, appended })
    }

    pub fn page_charges(&self) -> impl Iterator<Item = &Arc<MemoryReservation>> {
        std::iter::once(&self.reservation).chain(&self.appended)
    }

    pub fn validate_readable(&self, context: &dyn BatchWork) -> Result<()> {
        if self.len == 0 { return Ok(()); }
        context.check_cancelled_at(0)?;
        let (mut checks, _scratch) = self.build_read_checks(context.memory())?;
        if checks.is_empty() { return Ok(()); }
        for row in 1..self.len {
            context.check_cancelled_at(row)?;
            for check in &mut checks { check.validate(row, context.memory())?; }
        }
        Ok(())
    }

    fn build_read_checks(&self, memory: &Arc<MemoryBudget>) -> Result<(Vec<BatchReadCheck<'_>>, Option<Arc<MemoryReservation>>)> {
        let mut checks = Vec::<BatchReadCheck<'_>>::new();
        let mut scratch = None;
        for column in &self.columns {
            let Some(check) = prepare_column_read_check(column, self.len, memory)? else { continue; };
            if scratch.is_none() {
                let bytes = self.columns.len().checked_mul(size_of::<BatchReadCheck<'_>>()).ok_or_else(size_error)?;
                scratch = Some(memory.reserve(bytes)?);
                checks.reserve_exact(self.columns.len());
            }
            checks.push(check);
        }
        Ok((checks, scratch))
    }

    pub fn working_set_bytes(&self, memory: &Arc<MemoryBudget>) -> Result<usize> {
        let selections = self.columns.iter().filter_map(|column| match column {
            Column::Selected(selected) => Some(selected),
            _ => None,
        });
        let sources = selections.flat_map(|selected| {
            let vector_owners = selected.sources.iter().flatten().filter_map(|(_, _, _, owner)| owner.as_ref());
            vector_owners.chain(selected.cells.expansion_owners())
        });
        distinct_charges(self.page_charges().chain(sources), memory)
    }
    /// Converts a [`crate::FundedBatch`] into a [`ColumnBatch`], linking all buffer and schema
    /// reservations so downstream working-set and detachment checks count shared backing once.
    pub fn from_funded(batch: crate::FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let schema = batch.schema();
        let mut columns = Vec::with_capacity(batch.num_columns());
        let mut metadata = projection_page_bytes(batch.num_columns())?;
        for (field, column) in schema.fields().iter().zip(batch.columns()) {
            let logical = crate::from_field(field)?;
            metadata = metadata
                .checked_add(logical.retained_bytes()?)
                .ok_or_else(size_error)?;
            columns.push(Column::Arrow {
                array: Arc::clone(column.array()),
                field: Arc::clone(field),
                logical: Some(logical),
            });
        }
        let reservation = match batch.schema_reservation() {
            Some(schema_res) => memory.reserve_with_backing(metadata, std::iter::once(Arc::clone(schema_res)))?,
            None => memory.reserve(metadata)?,
        };
        let appended = Self::funded_owners(&batch, &reservation, memory)?;
        Ok(Self { columns, len: batch.num_rows(), reservation, appended })
    }

    fn funded_owners(batch: &crate::FundedBatch, reservation: &Arc<MemoryReservation>, memory: &Arc<MemoryBudget>)
        -> Result<Vec<Arc<MemoryReservation>>> {
        let mut appended = Vec::with_capacity(batch.num_columns());
        for column in batch.columns() {
            let charge = if column.owners().is_empty() {
                Arc::clone(reservation)
            } else {
                column.retain_backing(memory, 0)?
            };
            appended.push(charge);
        }
        Ok(appended)
    }

    /// Builds a batch from rows of values, packing each column into Arrow and charging it to `memory`.
    pub fn from_rows(rows: &[Vec<Value>], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let width = rows.first().map_or(0, Vec::len);
        let bound = projection_page_bytes(width)?;
        let reservation = memory.reserve(bound)?;
        let mut columns = Vec::with_capacity(width);
        let mut appended = Vec::with_capacity(width);
        for position in 0..width {
            let cells = rows.len().checked_mul(std::mem::size_of::<&Value>()).ok_or_else(size_error)?;
            let _scratch = memory.reserve(cells)?;
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                let value = row.get(position).ok_or_else(|| invalid(crate::errors::COLUMN_ROW, "A row is narrower than its page"))?;
                values.push(value);
            }
            let (column, charge) = pack_evaluated_cells(&values, memory)?;
            columns.push(column);
            appended.push(charge);
        }
        Ok(Self { columns, len: rows.len(), reservation, appended })
    }

    pub fn empty_with_width(width: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = batch_step::column_batch_capacity_bytes(width, size_of::<Column>() + 512).ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
        Self::settled((0..width).map(|_| Column::empty()).collect(), 0, reservation)
    }

    /// Materialises every row into `Vec<Vec<Value>>`, charging the scratch allocation to `memory`.
    pub fn to_rows(&self, memory: &Arc<MemoryBudget>) -> Result<Vec<Vec<Value>>> {
        let mut bound = batch_step::column_batch_capacity_bytes(self.len, size_of::<Vec<Value>>()).ok_or_else(size_error)?;
        for row in 0..self.len {
            let row_bound = self.columns.iter().try_fold(256usize, |bound, column| bound.checked_add(column.bound(row)?).ok_or_else(size_error))?;
            bound = bound.checked_add(row_bound).ok_or_else(size_error)?;
        }
        let _reservation = memory.reserve(bound)?;
        let mut out = Vec::with_capacity(self.len);
        for row in 0..self.len {
            let mut values = Vec::with_capacity(self.columns.len());
            for column in &self.columns {
                values.push(column.value(row)?);
            }
            out.push(values);
        }
        Ok(out)
    }
}

enum BatchReadCheck<'a> {
    Arrow { array: &'a dyn Array, rows: Range<usize>, check: CellReadCheck<'a> },
    Selected {
        column: &'a SelectedColumn,
        probe: Option<JoinProbeRows<'a>>,
        checks: Vec<Option<CellReadCheck<'a>>>,
        _reservation: Arc<MemoryReservation>,
    },
}

impl BatchReadCheck<'_> {
    fn validate(&mut self, row: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        match self {
            Self::Arrow { array, rows, check } => check.validate(*array, row_below(rows, row).ok_or_else(row_error)?),
            Self::Selected { column, probe, checks, .. } => {
                let column = *column;
                let cell = match probe {
                    Some(probe) => probe.next().flatten(),
                    None => column.cells.get(row),
                };
                let Some((source, offset)) = cell else { return Ok(()); };
                Self::validate_selected(column, checks, source, offset, memory)
            }
        }
    }

    fn validate_selected<'a>(column: &'a SelectedColumn, checks: &mut [Option<CellReadCheck<'a>>],
        source: usize, offset: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        let Some((array, field, logical, _)) = column.vector(source) else { return Ok(()); };
        let slot = checks.get_mut(source).ok_or_else(row_error)?;
        if let Some(check) = slot {
            check.validate(array.as_ref(), offset)
        } else {
            *slot = Some(admit_cell_read(field, array.as_ref(), logical.as_ref(), offset, memory)?);
            Ok(())
        }
    }
}

fn admit_cell_read<'a>(field: &'a ArrowField, array: &dyn Array, logical: Option<&LogicalType>, row: usize,
    memory: &Arc<MemoryBudget>) -> Result<CellReadCheck<'a>> {
    let derived;
    let _schema;
    let logical = match logical {
        Some(logical) => logical,
        None => {
            _schema = memory.reserve(field.size().checked_mul(8).ok_or_else(size_error)?)?;
            derived = crate::from_field(field)?;
            &derived
        }
    };
    if logical == &LogicalType::Nothing {
        return Err(rtdb_value::error::Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"));
    }
    CellReadCheck::admit(field, array, logical, row, memory)
}

struct SeenCharges {
    inline: [usize; 16],
    used: usize,
    extra: PaidHashSet<usize>,
}

impl SeenCharges {
    fn count(&mut self, lease: &Arc<MemoryReservation>) -> Result<usize> {
        let address = Arc::as_ptr(lease) as usize;
        let (seen, free) = self.inline.split_at_mut(self.used);
        if !crate::charge_step::is_new(seen, address) { return Ok(0); }
        if let Some(slot) = free.first_mut() {
            *slot = address;
            self.used += 1;
        } else if !self.extra.insert(address)? {
            return Ok(0);
        }
        lease.backing().iter().try_fold(lease.bytes(), |bytes, source| {
            bytes.checked_add(self.count(source)?).ok_or_else(size_error)
        })
    }
}

/// Count a page's reservations and all shared backing once, including zero-byte links.
pub fn distinct_charges<'a>(leases: impl IntoIterator<Item = &'a Arc<MemoryReservation>>, memory: &Arc<MemoryBudget>) -> Result<usize> {
    let mut leases = leases.into_iter().peekable();
    let Some(first) = leases.next() else { return Ok(0); };
    if first.backing().is_empty() && leases.peek().is_none() { return Ok(first.bytes()); }
    let mut seen = SeenCharges { inline: [0; 16], used: 0, extra: PaidHashSet::new(memory, 1) };
    let first = seen.count(first)?;
    leases.try_fold(first, |bytes, lease| bytes.checked_add(seen.count(lease)?).ok_or_else(size_error))
}

fn row_error() -> rtdb_value::error::Anomaly { invalid(crate::errors::COLUMN_ROW, "Column row is outside its page") }

pub fn expansion_source(array: &ArrayRef, field: &Arc<ArrowField>, logical: &Option<LogicalType>, owner: &Arc<MemoryReservation>) -> Option<StoredVector> {
    let absent = batch_step::is_absent_null_source(
        array.data_type() == &DataType::Null, field.is_nullable(), logical.as_ref() == Some(&LogicalType::Nothing),
    );
    (!absent).then(|| (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner))))
}

fn expand_selected_sources(
    selected: &SelectedColumn, owner: &Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
) -> Result<(Arc<Vec<Option<StoredVector>>>, Arc<MemoryReservation>)> {
    let unfunded = selected.sources.iter().flatten().any(|(_, _, _, owner)| owner.is_none());
    if !unfunded {
        return Ok((Arc::clone(&selected.sources), memory.reserve(512)?));
    }
    let charge = memory.reserve(expansion_bytes(selected)?)?;
    let sources = Arc::new(selected.sources.iter().map(|source| source.as_ref().map(|(array, field, logical, custody)| {
        let owner = match custody { Some(custody) => custody, None => owner };
        (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner)))
    })).collect());
    Ok((sources, charge))
}

fn expansion_bytes(selected: &SelectedColumn) -> Result<usize> {
    let base = selected.sources.len().checked_mul(size_of::<Option<StoredVector>>())
        .and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
    let bytes = selected.sources.iter().flatten().try_fold(base, |bytes, (_, _, logical, _)| {
        bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?).ok_or_else(size_error)
    })?;
    Ok(bytes)
}

pub fn expanded_column(column: &Column, owner: &Arc<MemoryReservation>, expansion: &RowExpansion, rows: usize, memory: &Arc<MemoryBudget>)
    -> Result<(Column, Arc<MemoryReservation>)> {
    let (sources, input, charge) = match column {
        Column::Arrow { array, field, logical } => {
            let bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?.checked_add(512).ok_or_else(size_error)?;
            (Arc::new(vec![expansion_source(array, field, logical, owner)]), None, memory.reserve(bytes)?)
        }
        Column::Selected(selected) => {
            let (sources, charge) = expand_selected_sources(selected, owner, memory)?;
            let input = Arc::new(ExpansionInput { rows: selected.cells.clone(), owner: Arc::clone(owner) });
            (sources, Some(input), charge)
        }
    };
    let cells = SelectedRows::Expanded { expansion: expansion.clone(), rows: 0..rows, input };
    Ok((Column::Selected(SelectedColumn { sources, cells }), charge))
}

pub fn ordinal_column(len: usize, start: i64, name: &str, context: &dyn BatchWork)
    -> Result<(Column, Arc<MemoryReservation>)> {
    if let Some(last) = len.checked_sub(1) {
        i64::try_from(last).ok().and_then(|last| start.checked_add(last)).ok_or_else(size_error)?;
    }
    ordinal_column_by(len, name, context, |index| start + index as i64)
}

pub fn ordinal_column_by(len: usize, name: &str, context: &dyn BatchWork, mut ordinal: impl FnMut(usize) -> i64)
    -> Result<(Column, Arc<MemoryReservation>)> {
    let bound = len.checked_mul(std::mem::size_of::<i64>())
        .and_then(|bytes| bytes.checked_add(name.len())).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
    let reservation = context.memory().reserve(bound)?;
    let mut values = Vec::with_capacity(len);
    for index in 0..len {
        context.check_cancelled_at(index)?;
        values.push(ordinal(index));
    }
    let array = Arc::new(arrow_array::Int64Array::from(values));
    let field = Arc::new(ArrowField::new(name, DataType::Int64, false));
    let logical = Some(LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64));
    Ok((Column::Arrow { array, field, logical }, reservation))
}

pub fn gather_column_rows_iter<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: impl ExactSizeIterator<Item = (usize, usize)> + Clone,
    position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let count = rows.len();
    gather_column_cells(source, rows.map(Some), count, position, false, memory)
}

fn list_page_matches_layout(
    page: &ColumnBatch, field: &Arc<ArrowField>, logical: &Option<LogicalType>,
) -> Option<Option<StoredVector>> {
    let [Column::Arrow { array, field: other, logical: other_type }] = page.columns.as_slice() else { return None; };
    if !batch_step::list_page_layout(
        other == field, other_type == logical, array.data_type() == field.data_type(), array.len(), page.len,
    ) {
        return None;
    }
    Some(expansion_source(array, other, other_type, page.column_reservation(0)))
}

pub async fn retain_list_spans<F: std::future::Future<Output = Result<()>>>(
    pages: &[ColumnBatch], memory: &Arc<MemoryBudget>, pause: impl Fn() -> F,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some([Column::Arrow { field, logical, .. }]) = pages.first().map(|page| page.columns.as_slice()) else { return Ok(None); };
    let Some((charge, reservation)) = reserve_spans(pages.len(), logical, memory)? else { return Ok(None); };
    let column = collect_spans(pages, field, logical, reservation, pause).await?;
    Ok(column.map(|column| (column, charge)))
}

async fn collect_spans<F: std::future::Future<Output = Result<()>>>(
    pages: &[ColumnBatch], field: &Arc<ArrowField>, logical: &Option<LogicalType>, reservation: Arc<MemoryReservation>,
    pause: impl Fn() -> F,
) -> Result<Option<Column>> {
    let mut spans = RowRuns::with_capacity(pages.len());
    let mut sources = Vec::with_capacity(pages.len());
    for (index, page) in pages.iter().enumerate() {
        if crate::batch_work_step::check_due(index) { pause().await?; }
        if !append_span(page, field, logical, &mut sources, &mut spans)? { return Ok(None); }
    }
    let rows = 0..spans.rows();
    let expansion = RowExpansion::PageSpans(Arc::new(PageSpans { pages: spans, reservation }));
    let cells = SelectedRows::Expanded { expansion, rows, input: None };
    Ok(Some(Column::Selected(SelectedColumn { sources: Arc::new(sources), cells })))
}

fn reserve_spans(pages: usize, logical: &Option<LogicalType>, memory: &Arc<MemoryBudget>)
    -> Result<Option<(Arc<MemoryReservation>, Arc<MemoryReservation>)>> {
    let span_bytes = PageSpans::bytes(pages)?;
    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let total = batch_step::list_span_reservation(pages, size_of::<Option<StoredVector>>(), logical_bytes, span_bytes)
        .ok_or_else(size_error)?;
    let Some(mut charge) = memory.try_reserve(total) else { return Ok(None); };
    let reservation = sole_charge(&mut charge)?.split_off(span_bytes)?;
    Ok(Some((charge, reservation)))
}

fn append_span(page: &ColumnBatch, field: &Arc<ArrowField>, logical: &Option<LogicalType>,
    sources: &mut Vec<Option<StoredVector>>, spans: &mut RowRuns<()>) -> Result<bool> {
    let Some(source) = list_page_matches_layout(page, field, logical) else { return Ok(false); };
    if !spans.push(page.len, ()) { return Err(size_error()); }
    sources.push(source);
    Ok(true)
}

pub fn gather_list_pages(
    pages: &[ColumnBatch], rows: usize, context: &dyn BatchWork,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let columns = pages.iter().map(|page| page.column_at(0)).collect::<Result<Vec<_>>>()?;
    let positions = pages.iter().zip(columns).flat_map(|(page, column)| {
        let owner = page.column_reservation(0);
        (0..page.len).map(move |row| Some((column, owner, row)))
    });
    take_arrow_rows(positions, rows, false, context.memory(), Some(context))
}

pub fn gather_nullable_column<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: &[Option<(usize, usize)>], position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    gather_nullable_column_iter(source, rows.iter().copied(), position, memory)
}

pub fn gather_nullable_column_iter<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: impl ExactSizeIterator<Item = Option<(usize, usize)>> + Clone,
    position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let count = rows.len();
    let (column, mut reservation) = gather_column_cells(source, rows, count, position, true, memory)?;
    let bytes = column.retained_bytes()?;
    let lease = sole_charge(&mut reservation)?;
    lease.settle_to(bytes)?;
    Ok((column, reservation))
}

pub fn gather_join_probe(
    probe: Option<(&ColumnBatch, ProbeRuns)>, count: usize, width: usize,
    columns: &mut Vec<Column>, lease: &mut MemoryReservation,
) -> Result<()> {
    if width == 0 { return Ok(()); }
    let memory = Arc::clone(lease.budget());
    let probe = probe.map(|(batch, runs)| (batch, RowExpansion::JoinProbe(Arc::new(runs))));
    for position in 0..width {
        let (column, mut charge) = probe_column(probe.as_ref(), position, count, &memory)?;
        let bytes = column.retained_bytes()?;
        let charge = sole_charge(&mut charge)?;
        charge.settle_to(bytes)?;
        lease.absorb(charge)?;
        columns.push(column);
    }
    Ok(())
}
fn probe_column(probe: Option<&(&ColumnBatch, RowExpansion)>, position: usize, count: usize, memory: &Arc<MemoryBudget>)
    -> Result<(Column, Arc<MemoryReservation>)> {
    if let Some((batch, expansion)) = probe {
        return expanded_column(batch.column_at(position)?, batch.column_reservation(position), expansion, count, memory);
    }
    let charge = memory.reserve(512)?;
    let cells = SelectedRows::Span(0..count);
    let sources = Arc::new(vec![None]);
    Ok((Column::Selected(SelectedColumn { sources, cells }), charge))
}


#[allow(clippy::indexing_slicing, reason = "The plan bound each position to the schema of the batches it gathers.")]
pub fn gather_column_cells<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: impl Iterator<Item = Option<(usize, usize)>> + Clone, count: usize,
    position: usize, retain_sources: bool, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let picks = rows.map(|cell| cell.map(|(index, row)| {
        let batch = source(index);
        (&batch.columns[position], batch.column_reservation(position), row)
    }));
    take_arrow_rows(picks, count, retain_sources, memory, None)
}

type BorrowedVector<'a> = (&'a ArrayRef, &'a Arc<ArrowField>, &'a Option<LogicalType>);

fn resolve_take_cell<'a>(
    column: &'a Column, reservation: &'a Arc<MemoryReservation>, row: usize,
    name: &mut &'a str, keep_selection: &mut bool,
) -> Result<(usize, usize, Option<BorrowedVector<'a>>, Option<&'a Arc<MemoryReservation>>)> {
    match column {
        Column::Arrow { array, field, logical } => {
            *name = field.name();
            let null = array.data_type() == &DataType::Null;
            let absent = batch_step::is_absent_null_source(null, field.is_nullable(), logical.as_ref() == Some(&LogicalType::Nothing));
            *keep_selection = batch_step::take_row_keeps_selection(*keep_selection, nested_layout(array.data_type()), null, absent);
            *keep_selection = batch_step::keep_payload(*keep_selection, null_var_binary_has_bytes(field, array.as_ref(), row)?);
            Ok((0, row, (!absent).then_some((array, field, logical)), Some(reservation)))
        }
        Column::Selected(column) => {
            *keep_selection = true;
            resolve_selected_cell(column, reservation, row, name)
        }
    }
}

fn resolve_selected_cell<'a>(column: &'a SelectedColumn, reservation: &'a Arc<MemoryReservation>, row: usize, name: &mut &'a str)
    -> Result<(usize, usize, Option<BorrowedVector<'a>>, Option<&'a Arc<MemoryReservation>>)> {
    let (source, offset) = column.cells.get(row).ok_or_else(row_error)?;
    match column.vector(source) {
        Some((array, field, logical, owner)) => {
            *name = field.name();
            let custody = match owner { Some(owner) => owner, None => reservation };
            Ok((source, offset, Some((array, field, logical)), Some(custody)))
        }
        None => Ok((source, offset, None, None)),
    }
}

fn null_var_binary_has_bytes(field: &ArrowField, array: &dyn Array, row: usize) -> Result<bool> {
    if !array.is_null(row) { return Ok(false); }
    let is_var = matches!(array.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary);
    Ok(is_var && flat_copy_bytes(field, array, row)? != 0)
}

fn register_take_source(
    vector: Option<BorrowedVector<'_>>, custody: Option<&Arc<MemoryReservation>>,
    lease: &mut MemoryReservation, sources: &mut Vec<Option<StoredVector>>,
) -> Result<()> {
    let mut bytes = lease.bytes().checked_add(384).ok_or_else(size_error)?;
    if let Some((_, field, logical)) = vector {
        let schema = field.size().checked_mul(8).ok_or_else(size_error)?;
        let logical_size = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
        bytes = bytes.checked_add(schema).and_then(|bytes| bytes.checked_add(logical_size)).ok_or_else(size_error)?;
    }
    lease.cover(bytes)?;
    sources.push(vector.map(|(array, field, logical)| (Arc::clone(array), Arc::clone(field), logical.clone(), custody.cloned())));
    Ok(())
}

fn materialize_taken_rows(
    sources: Vec<Option<StoredVector>>, cells: Arc<Vec<(usize, usize)>>,
    keep_selection: bool, name: &str, mut scratch: Arc<MemoryReservation>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    if retain_taken_rows(&sources, keep_selection) {
        return Ok((Column::Selected(SelectedColumn::new(sources, cells)), scratch));
    }
    let lease = sole_charge(&mut scratch)?;
    let base = cells.len().checked_mul(64).and_then(|bytes| lease.bytes().checked_add(bytes)).ok_or_else(size_error)?;
    let bound = taken_rows_bound(&sources, &cells, base)?;
    lease.cover(bound)?;
    let column = gather_cells(sources, &cells, name)?;
    if let Column::Arrow { array, .. } = &column { cover_built(&mut scratch, base, array.as_ref(), &[])?; }
    Ok((column, scratch))
}

fn retain_taken_rows(sources: &[Option<StoredVector>], keep_selection: bool) -> bool {
    let has_none = sources.iter().any(Option::is_none);
    let has_fixed_binary = sources.iter().flatten().any(|(array, ..)| matches!(array.data_type(), DataType::FixedSizeBinary(_)));
    batch_step::take_arrow_output_mode(keep_selection, has_none, has_fixed_binary)
}

fn taken_rows_bound(sources: &[Option<StoredVector>], cells: &[(usize, usize)], base: usize) -> Result<usize> {
    cells.iter().try_fold(base, |bound, &(source, row)| {
        let Some((array, field, ..)) = sources.get(source).ok_or_else(row_error)? else { return Ok(bound) };
        let cell = flat_copy_bytes(field, array.as_ref(), row)?;
        batch_step::cell_copy_bound_step(bound, cell).ok_or_else(size_error)
    })
}

pub fn take_arrow_rows<'a>(
    rows: impl Iterator<Item = Option<(&'a Column, &'a Arc<MemoryReservation>, usize)>>, count: usize,
    retain_sources: bool, memory: &Arc<MemoryBudget>, context: Option<&dyn BatchWork>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let mut scratch = reserve_take(count, memory)?;
    let lease = sole_charge(&mut scratch)?;
    let (mut sources, mut positions, mut named) = (Vec::new(), BTreeMap::new(), Vec::new());
    let (mut cells, mut keep_selection, mut name, mut missing) = (Vec::with_capacity(count), retain_sources, "", None);
    for (row, cell) in rows.enumerate() {
        check_take_row(context, row)?;
        let Some((column, reservation, row)) = cell else {
            let input = missing_source(&mut named, &mut missing, &mut sources);
            cells.push((input, 0));
            continue;
        };
        let (source, offset, vector, custody) = resolve_take_cell(column, reservation, row, &mut name, &mut keep_selection)?;
        let key = (std::ptr::from_ref(column).addr(), source);
        let input = take_source(key, &mut named, &mut positions, vector, custody, lease, &mut sources)?;
        cells.push((input, offset));
    }
    materialize_taken_rows(sources, Arc::new(cells), keep_selection, name, scratch)
}

fn reserve_take(count: usize, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    let base = count.checked_mul(std::mem::size_of::<(usize, usize)>())
        .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
    memory.reserve(base)
}

fn take_source(key: (usize, usize), named: &mut Vec<Option<(usize, usize)>>, positions: &mut BTreeMap<(usize, usize), usize>,
    vector: Option<BorrowedVector<'_>>, custody: Option<&Arc<MemoryReservation>>,
    lease: &mut MemoryReservation, sources: &mut Vec<Option<StoredVector>>) -> Result<usize> {
    let (input, new) = place_of(named, Some(key), positions.get(&key).copied(), |a, b| a == b);
    if new {
        register_take_source(vector, custody, lease, sources)?;
        positions.insert(key, input);
    }
    Ok(input)
}

fn check_take_row(context: Option<&dyn BatchWork>, row: usize) -> Result<()> {
    if let Some(context) = context { context.check_cancelled_at(row)?; }
    Ok(())
}

fn missing_source(named: &mut Vec<Option<(usize, usize)>>, missing: &mut Option<usize>, sources: &mut Vec<Option<StoredVector>>) -> usize {
    let (input, new) = place_of(named, None, *missing, |a, b| a == b);
    if new {
        sources.push(None);
        *missing = Some(input);
    }
    input
}

pub fn flat_copy_bytes(field: &ArrowField, array: &dyn Array, row: usize) -> Result<usize> {
    match array.data_type() {
        DataType::Boolean => Ok(1),
        DataType::Utf8 => Ok(crate::parts::bytes::<arrow_array::types::Utf8Type>(array, row)?.len()),
        DataType::Binary => Ok(crate::parts::bytes::<arrow_array::types::BinaryType>(array, row)?.len()),
        _ => wide_copy_bytes(field, array, row),
    }
}

fn wide_copy_bytes(field: &ArrowField, array: &dyn Array, row: usize) -> Result<usize> {
    match array.data_type() {
        DataType::LargeUtf8 => Ok(crate::parts::long_bytes::<arrow_array::types::LargeUtf8Type>(array, row)?.len()),
        DataType::LargeBinary => Ok(crate::parts::long_bytes::<arrow_array::types::LargeBinaryType>(array, row)?.len()),
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| size_error()),
        ty => ty.primitive_width().map_or_else(|| crate::estimate_copy_cell_bytes(field, array, row), Ok),
    }
}

/// A temporal column as microsecond UTC timestamps; an upper bound at the end of time reads as null.
pub fn times(name: &str, times: impl Iterator<Item = Timestamp>, upper: bool) -> Column {
    let array = arrow_array::TimestampMicrosecondArray::from_iter(times.map(|time| (!(upper && time == Timestamp::MAX)).then_some(time.0))).with_timezone("UTC");
    let logical = LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Timestamp { unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()) });
    Column::Arrow { array: Arc::new(array), field: Arc::new(ArrowField::new(name, DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), upper)),
        logical: Some(if upper { logical.maybe() } else { logical }) }
}

fn interleave_or_fallback(arrays: &[&dyn Array], cells: &[(usize, usize)], data_type: &DataType) -> Result<Option<ArrayRef>> {
    match crate::interleave(arrays, cells) {
        Ok(array) => Ok(Some(array)),
        Err(error) => if flat(data_type) { Err(error) } else { Ok(None) },
    }
}

/// Materializes a uniform column from borrowed Arrow arrays without cloning per-source `Arc`s.
/// When `trusted` is true, the caller guarantees every `(source, row)` in `cells` lies within `arrays[source]`.
pub fn materialize_borrowed_uniform(
    arrays: &[&dyn Array],
    field: &Arc<ArrowField>,
    logical: Option<&LogicalType>,
    cells: &[(usize, usize)],
    trusted: bool,
) -> Result<Option<Column>> {
    if !flat(field.data_type()) && !arrays.iter().all(|array| can_interleave_layout(*array, false)) {
        return Ok(None);
    }
    let result = if trusted {
        crate::interleave_trusted(arrays, cells)
    } else {
        crate::interleave(arrays, cells)
    };
    let interleaved = match result {
        Ok(array) => Some(array),
        Err(error) => if flat(field.data_type()) { return Err(error); } else { None },
    };
    Ok(interleaved.map(|array| Column::Arrow {
        array,
        field: Arc::clone(field),
        logical: logical.cloned(),
    }))
}

fn try_interleave_uniform(
    children: &[Option<StoredVector>], cells: &[(usize, usize)], field: &Arc<ArrowField>, logical: &Option<LogicalType>,
) -> Result<Option<Column>> {
    let arrays: Vec<&dyn Array> = children.iter().flatten().map(|(array, ..)| array.as_ref()).collect();
    materialize_borrowed_uniform(&arrays, field, logical.as_ref(), cells, false)
}

fn all_null_column(len: usize, name: &str) -> Column {
    Column::Arrow {
        array: Arc::new(arrow_array::NullArray::new(len)),
        field: Arc::new(ArrowField::new(name, DataType::Null, true)),
        logical: Some(LogicalType::Null),
    }
}

fn children_are_uniform(children: &[Option<StoredVector>], field: &Arc<ArrowField>, logical: &Option<LogicalType>) -> bool {
    children.iter().all(|child| child.as_ref().is_some_and(|(_, other, other_logical, _)| other == field && other_logical == logical))
}

pub fn gather_cells(children: Vec<Option<StoredVector>>, cells: &Arc<Vec<(usize, usize)>>, name: &str) -> Result<Column> {
    if let Some(column) = materialize_cells(&children, cells, name)? { return Ok(column); }
    Ok(Column::Selected(SelectedColumn::new(children, Arc::clone(cells))))
}

/// Tries to build an Arrow column while the caller owns the inputs. A selection that needs to
/// retain its source buffers returns `None`, so the caller can attach their reservations then.
pub fn materialize_cells(children: &[Option<StoredVector>], cells: &[(usize, usize)], name: &str) -> Result<Option<Column>> {
    use batch_step::Materialization;

    let first = children.iter().flatten().next().map(|(_, field, logical, _)| {
        ((field, logical), children_are_uniform(children, field, logical))
    });
    match batch_step::materialization(first) {
        Materialization::AllNull => Ok(Some(all_null_column(cells.len(), name))),
        Materialization::Interleave((field, logical)) => try_interleave_uniform(children, cells, field, logical),
        Materialization::Join((field, logical)) => join_children(children, cells, name, field, logical),
    }
}

fn join_children(children: &[Option<StoredVector>], cells: &[(usize, usize)], name: &str,
    field: &Arc<ArrowField>, logical: &Option<LogicalType>) -> Result<Option<Column>> {
    if let Some(column) = joined_nullable(children, cells, field, logical)? { return Ok(Some(column)); }
    joined_union(children, cells, name)
}

fn nullable_children_compatible(children: &[Option<StoredVector>], field: &ArrowField, nullable: &LogicalType) -> bool {
    children.iter().flatten().all(|(array, other_field, other_logical, _)| {
        batch_step::joined_nullable_child_compatible(
            other_field.data_type() == field.data_type(),
            other_field.metadata() == field.metadata(),
            other_logical.as_ref().is_some_and(|other| other.clone().maybe() == *nullable),
            can_interleave_layout(array.as_ref(), false),
        )
    })
}

pub(crate) fn joined_nullable(children: &[Option<StoredVector>], cells: &[(usize, usize)],
    field: &ArrowField, logical: &Option<LogicalType>) -> Result<Option<Column>> {
    let Some(logical) = logical else { return Ok(None) };
    if matches!(field.data_type(), DataType::Union(..)) { return Ok(None); }
    let nullable = logical.clone().maybe();
    if !nullable_children_compatible(children, field, &nullable) { return Ok(None); }
    interleave_nullable(children, cells, field, nullable)
}

fn interleave_nullable(children: &[Option<StoredVector>], cells: &[(usize, usize)], field: &ArrowField, nullable: LogicalType) -> Result<Option<Column>> {
    let (selected, absent) = build_null_filled_picks(children, cells)?;
    let nulls = arrow_array::new_null_array(field.data_type(), usize::from(absent));
    let arrays: Vec<_> = children.iter().map(|child| child.as_ref().map_or(nulls.as_ref(), |(array, ..)| array.as_ref()))
        .chain(std::iter::once(nulls.as_ref())).collect();
    Ok(interleave_or_fallback(&arrays, &selected, field.data_type())?
        .map(|array| Column::Arrow { array, field: Arc::new(field.clone().with_nullable(true)), logical: Some(nullable) }))
}

fn build_null_filled_picks(children: &[Option<StoredVector>], cells: &[(usize, usize)]) -> Result<(Vec<(usize, usize)>, bool)> {
    let mut selected = NullFilled::new(children.len(), cells.len());
    for &(source, row) in cells {
        let child = children.get(source).ok_or_else(row_error)?;
        if !selected.push(child.as_ref().map(|_| (source, row))) { return Err(row_error()); }
    }
    Ok(selected.finish())
}

enum UnionSourceLayout<'a> {
    Missing,
    Scalar(i8, &'a dyn Array),
    Union(&'a UnionArray, LegMap),
}

fn collect_flat_logicals(children: &[Option<StoredVector>]) -> Option<Vec<&LogicalType>> {
    let mut logicals = Vec::with_capacity(children.len());
    for child in children {
        match child {
            None => logicals.push(&LogicalType::Null),
            Some((_, field, Some(logical), _)) if flat(field.data_type()) => logicals.push(logical),
            _ => return None,
        }
    }
    Some(logicals)
}

fn find_target_leg(ids: &[(i8, &Arc<ArrowField>)], field: &ArrowField) -> Option<i8> {
    let one = only_one(ids.len(), |at| ids.get(at).is_some_and(|(_, leg)| {
        batch_step::union_leg_matches(leg.data_type() == field.data_type(), leg.metadata() == field.metadata())
    }))?;
    ids.get(one).map(|(id, _)| *id)
}

fn map_union_source_layouts<'a>(
    children: &'a [Option<StoredVector>], ids: &[(i8, &Arc<ArrowField>)],
) -> Result<Option<Vec<UnionSourceLayout<'a>>>> {
    let mut layouts = Vec::with_capacity(children.len());
    for child in children {
        let Some((array, field, ..)) = child else { layouts.push(UnionSourceLayout::Missing); continue; };
        let Some(layout) = build_one_union_source_layout(array.as_ref(), field, ids)? else { return Ok(None); };
        layouts.push(layout);
    }
    Ok(Some(layouts))
}

fn build_one_union_source_layout<'a>(
    array: &'a dyn Array, field: &ArrowField, ids: &[(i8, &Arc<ArrowField>)],
) -> Result<Option<UnionSourceLayout<'a>>> {
    let DataType::Union(source_legs, _) = field.data_type() else {
        return Ok(find_target_leg(ids, field).map(|leg| UnionSourceLayout::Scalar(leg, array)));
    };
    let union = array.as_any().downcast_ref::<UnionArray>()
        .ok_or_else(|| invalid(crate::errors::COLUMN_GATHER, "A union source is not a union"))?;
    Ok(map_legs(source_legs, ids).map(|map| UnionSourceLayout::Union(union, map)))
}

fn map_legs(source_legs: &arrow_schema::UnionFields, ids: &[(i8, &Arc<ArrowField>)]) -> Option<LegMap> {
    let mut map = LegMap::new();
    for (id, leg) in source_legs.iter() {
        let target = find_target_leg(ids, leg)?;
        if !map.tell(id, target) { return None; }
    }
    Some(map)
}

#[allow(clippy::indexing_slicing, reason = "Each cell names one of the children layouts.")]
fn collect_union_leg_picks(
    layouts: &[UnionSourceLayout<'_>], cells: &[(usize, usize)], id_count: usize, null_leg: Option<i8>,
) -> Result<Option<(Vec<Vec<(usize, usize)>>, Vec<i8>, Vec<i32>)>> {
    let mut picks = LegPicks::new(id_count, cells.len());
    for &(source, row) in cells {
        let Some((leg, offset)) = resolve_union_cell_pick(&layouts[source], row, null_leg)? else { return Ok(None); };
        if !picks.push(leg, (source, offset)) {
            return Err(invalid(crate::errors::COLUMN_GATHER, "A union cell names no leg, or its leg exceeds i32 offsets"));
        }
    }
    Ok(Some(picks.finish()))
}

fn resolve_union_cell_pick(layout: &UnionSourceLayout<'_>, row: usize, null_leg: Option<i8>) -> Result<Option<(i8, usize)>> {
    match layout {
        UnionSourceLayout::Scalar(leg, array) => {
            Ok(batch_step::scalar_union_leg(*leg, array.is_null(row), null_leg).map(|id| (id, row)))
        }
        UnionSourceLayout::Missing => Ok(null_leg.map(|leg| (leg, row))),
        UnionSourceLayout::Union(union, map) => {
            let (id, offset) = crate::parts::union_row(union, row)?;
            Ok(Some((map.there(id).ok_or_else(|| invalid(crate::errors::COLUMN_GATHER, "A union cell names no leg"))?, offset)))
        }
    }
}

fn interleave_union_leg(
    id: i8, leg: &ArrowField, picked: &[(usize, usize)], layouts: &[UnionSourceLayout<'_>],
) -> Result<ArrayRef> {
    if leg.data_type() == &DataType::Null { return Ok(Arc::new(arrow_array::NullArray::new(picked.len()))); }
    let empty = arrow_array::new_empty_array(leg.data_type());
    let arrays: Vec<&dyn Array> = layouts.iter().map(|layout| match layout {
        UnionSourceLayout::Scalar(source, array) if *source == id => *array,
        UnionSourceLayout::Missing | UnionSourceLayout::Scalar(..) => empty.as_ref(),
        UnionSourceLayout::Union(union, map) => leg_array(union, map, id, empty.as_ref()),
    }).collect();
    crate::interleave(&arrays, picked).map_err(|error| invalid(crate::errors::COLUMN_GATHER, error.to_string()))
}

fn leg_array<'a>(union: &'a UnionArray, map: &LegMap, id: i8, empty: &'a dyn Array) -> &'a dyn Array {
    match map.back(id) { Some(source) => union.child(source).as_ref(), None => empty }
}

pub(crate) fn joined_union(children: &[Option<StoredVector>], cells: &[(usize, usize)], name: &str) -> Result<Option<Column>> {
    let Some(logicals) = collect_flat_logicals(children) else { return Ok(None); };
    let logical = LogicalType::join_all(logicals);
    let target = crate::to_field(name, &logical)?;
    let DataType::Union(legs, arrow_schema::UnionMode::Dense) = target.data_type() else { return Ok(None); };
    let Some(array) = build_joined_union(children, cells, legs)? else { return Ok(None); };
    Ok(Some(Column::Arrow { array: Arc::new(array), field: Arc::new(target), logical: Some(logical) }))
}

fn build_joined_union(children: &[Option<StoredVector>], cells: &[(usize, usize)], legs: &arrow_schema::UnionFields)
    -> Result<Option<UnionArray>> {
    let ids = legs.iter().collect::<Vec<_>>();
    let Some(layouts) = map_union_source_layouts(children, &ids)? else { return Ok(None); };
    let null_leg = legs.iter().find(|(_, leg)| leg.data_type() == &DataType::Null).map(|(id, _)| id);
    let Some((picks, ids, offsets)) = collect_union_leg_picks(&layouts, cells, crate::parts::id_count(legs), null_leg)? else { return Ok(None); };
    let children = legs.iter().map(|(id, leg)| {
        let picked = picks.get(id as usize).ok_or_else(row_error)?;
        interleave_union_leg(id, leg, picked, &layouts)
    }).collect::<Result<Vec<_>>>()?;
    let array = UnionArray::try_new(legs.clone(), arrow_buffer::ScalarBuffer::from(ids), Some(arrow_buffer::ScalarBuffer::from(offsets)), children)
        .map_err(|error| invalid(crate::errors::COLUMN_GATHER, error.to_string()))?;
    Ok(Some(array))
}



pub fn fragment_column(array: ArrayRef, field: Arc<ArrowField>, logical: Option<LogicalType>,
    owner: &Arc<MemoryReservation>) -> Column {
    if !nested_layout(array.data_type()) {
        return Column::Arrow { array, field, logical };
    }
    let cells = SelectedRows::Span(0..array.len());
    let sources = Arc::new(vec![Some((array, field, logical, Some(Arc::clone(owner))))]);
    Column::Selected(SelectedColumn { sources, cells })
}

/// The scalar a column's cells read as, where its logical type is one scalar, nullable or not: a nullable column's
/// cells read as its scalar's or as null, so the kernels treat the two alike.
pub fn plain_scalar(logical: &LogicalType) -> Option<&rtdb_storage_encoding::logical::ScalarType> {
    match logical {
        LogicalType::Scalar(scalar) => Some(scalar),
        LogicalType::Maybe(inner) => match inner.as_ref() { LogicalType::Scalar(scalar) => Some(scalar), _ => None },
        _ => None,
    }
}

/// Scalars whose cells survive a copy through their own Arrow layout unchanged, with no admission or validation on the way.
pub fn copyable(scalar: &rtdb_storage_encoding::logical::ScalarType) -> bool {
    use rtdb_storage_encoding::logical::ScalarType as S;
    matches!(scalar, S::Bool | S::I8 | S::I16 | S::I32 | S::I64 | S::F32 | S::F64 | S::Utf8 | S::Binary | S::Uuid | S::U8 | S::U16 | S::U32 | S::U64 | S::FixedSizeBinary(_) | S::Timestamp { .. })
}

/// The column's array where it already holds exactly what copying its cells into `field`, the layout of `target`,
/// would build; `None` where the cells must be copied.
pub fn conform_column(column: &Column, target: &LogicalType, field: &ArrowField) -> Option<ArrayRef> {
    let Column::Arrow { array, field: source, logical: Some(logical) } = column else { return None };
    if lend_single_run(array, source, field, logical == target) {
        return Some(Arc::clone(array));
    }
    conform_array(array, logical, target, field)
}

fn lend_single_run(array: &ArrayRef, source: &ArrowField, field: &ArrowField, same: bool) -> bool {
    let DataType::RunEndEncoded(_, child) = field.data_type() else { return false; };
    batch_step::conform_single_ree_eligible(
        array.len(), same, array.data_type() == field.data_type(),
        source.metadata().is_empty(), field.metadata().is_empty(), child.metadata().is_empty(),
        matches!(child.data_type(), DataType::Utf8 | DataType::Binary), first_present(source, array),
    )
}

fn first_present(source: &ArrowField, array: &ArrayRef) -> bool {
    (crate::ArrowCell { field: source, array: array.as_ref(), row: 0 }).is_null().is_ok_and(|null| !null)
}

fn arrow_relayout_bound_or_none(array: &dyn Array, source: &ArrowField, field: &ArrowField, stable: bool) -> Result<Option<usize>> {
    match crate::arrow_relayout_bound(array, source, field) {
        Ok(bound) => Ok(Some(bound)),
        Err(error) => if stable { Err(error) } else { Ok(None) },
    }
}

pub fn relayout_output(column: &Column, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
    -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    if let Column::Selected(column) = column {
        return column.relayout_result(target, field, memory, false);
    }
    let Column::Arrow { array, field: source, logical: Some(logical) } = column else { return Ok(None) };
    relayout_arrow_output(array, source, logical, target, field, memory)
}

fn relayout_arrow_output(array: &ArrayRef, source: &ArrowField, logical: &LogicalType, target: &LogicalType,
    field: &ArrowField, memory: &Arc<MemoryBudget>) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    let stable = stable_read_layout(logical, source);
    let eligible = batch_step::relayout_source_eligible(
        false, stable, true, array.data_type() == source.data_type(), stable_encoded_result_layout(logical, source),
    );
    if !batch_step::relayout_target(eligible, logical.unencoded().join(target) == *target) { return Ok(None); }
    let Some(bound) = arrow_relayout_bound_or_none(array.as_ref(), source, field, stable)? else { return Ok(None); };
    finish_arrow_relayout(array, source, target, field, bound, memory)
}

fn finish_arrow_relayout(
    given: &ArrayRef, source: &ArrowField, target: &LogicalType, field: &ArrowField,
    bound: usize, memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    let Ok(mut scratch) = memory.reserve(bound) else { return Ok(None) };
    let Ok((physical, array)) = crate::relayout_arrow_column(Arc::clone(given), source, field) else { return Ok(None) };
    if cover_built(&mut scratch, 0, array.as_ref(), &[given.as_ref()]).is_err() { return Ok(None) }
    if !batch_step::relayout_matches(physical.data_type() == field.data_type(),
        batch_step::relayout_nulls_permitted(target.nullable(), array.logical_null_count())) {
        return Ok(None);
    }
    Ok(Some((array, scratch)))
}

pub fn relayout_spatial_probe_output(
    column: &Column, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    match column {
        Column::Selected(column) => column.relayout_result(target, field, memory, true),
        _ => relayout_output(column, target, field, memory),
    }
}

fn can_widen_mixed_source(
    vector: Option<&StoredVector>, target: &LogicalType, field: &ArrowField,
) -> bool {
    if !matches!(target, LogicalType::Union(_)) { return false; }
    let Some((_, source, Some(logical), _)) = vector else { return false; };
    scalar_widens_to(logical, source, target) || exact_nested_result_leg(logical, source, target, field)
}

fn scalar_widens_to(logical: &LogicalType, source: &ArrowField, target: &LogicalType) -> bool {
    let Some(scalar) = plain_scalar(logical) else { return false; };
    batch_step::scalar_widen_candidate(copyable(scalar), stable_read_layout(logical, source)) && logical.join(target) == *target
}

fn accumulate_array_copy_bytes(field: &ArrowField, array: &dyn Array, mut bytes: usize) -> Result<usize> {
    for row in 0..array.len() {
        let size = crate::estimate_copy_cell_bytes(field, array, row)?;
        bytes = batch_step::cell_copy_bound_step(bytes, size).ok_or_else(size_error)?;
    }
    Ok(bytes)
}

impl SelectedColumn {
    pub fn copy_mixed_result(&self, column: &Column, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        let base = batch_step::result_scratch_bytes(self.cells.len(), field.size()).ok_or_else(size_error)?;
        let mut scratch = memory.reserve(base)?;
        let (arrays, picks, declined, widen, bytes) = self.partition_mixed_cells(target, field, base, memory)?;
        if !batch_step::mixed_result_worthwhile(!arrays.is_empty(), !widen.is_empty(), !declined.is_empty()) { return Ok(None); }
        let widened = if widen.is_empty() { None } else {
            let selected = Self { sources: Arc::clone(&self.sources), cells: SelectedRows::Picks(Arc::new(widen)) };
            let Some(output) = selected.relayout(target, field, memory, true, false)? else { return Ok(None); };
            Some(output)
        };
        let (adapted, _adapted_charge) = adapt_declined(column, &declined, target, memory)?;
        let widened_array = widened_input(widened.as_ref(), &adapted);
        let bytes = mixed_copy_bytes(field, &adapted, widened.as_ref(), bytes)?;
        let all_arrays = [adapted.as_ref(), widened_array].into_iter().chain(arrays).collect::<Vec<_>>();
        sole_charge(&mut scratch)?.cover(bytes)?;
        let array = copy_selected_cells(&all_arrays, &picks)?;
        cover_built(&mut scratch, base, array.as_ref(), &[])?;
        Ok(Some((array, scratch)))
    }

    #[allow(clippy::type_complexity)]
    fn partition_mixed_cells<'a>(
        &'a self, target: &LogicalType, field: &ArrowField, mut bytes: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<(Vec<&'a dyn Array>, Vec<(usize, usize)>, Vec<usize>, Vec<(usize, usize)>, usize)> {
        let (mut arrays, mut inputs) = (Vec::new(), BTreeMap::new());
        let (mut picks, mut declined, mut widen) = (Vec::with_capacity(self.cells.len()), Vec::new(), Vec::new());
        for (row, (source, offset)) in self.cells.iter().enumerate() {
            let vector = self.vector(source);
            let direct = direct_cell(vector, offset, target, field, memory);
            if let Some(cell) = direct {
                let idx = *inputs.entry(std::ptr::from_ref(cell.array).addr()).or_insert_with(|| { arrays.push(cell.array); arrays.len() + 1 });
                bytes = batch_step::cell_copy_bound_step(bytes, crate::estimate_copy_cell_bytes(field, cell.array, cell.row)?).ok_or_else(size_error)?;
                picks.push((idx, cell.row));
            } else {
                picks.push(indirect_pick(vector, target, field, (source, offset), row, &mut widen, &mut declined));
            }
        }
        Ok((arrays, picks, declined, widen, bytes))
    }

    fn relayout_result(&self, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>, compact_sources: bool)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        if let Some(output) = self.relayout(target, field, memory, compact_sources, false)? {
            return Ok(Some(output));
        }
        if self.has_encoded_sources()
            && let Ok(Some(output)) = self.relayout(target, field, memory, compact_sources, true)
        {
            return Ok(Some(output));
        }
        self.gather_scalar_result(target, field, memory)
    }

    fn has_encoded_sources(&self) -> bool {
        self.cells.iter().any(|(source, _)| self.vector(source).is_some_and(|(_, field, _, _)| has_run_end_child(field)))
    }

    fn gather_scalar_result(&self, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        let Some(scalar) = copyable_scalar(target) else { return Ok(None); };
        let base = batch_step::result_scratch_bytes(self.cells.len(), field.size()).ok_or_else(size_error)?;
        let Ok(mut scratch) = memory.reserve(base) else { return Ok(None); };
        let Some((arrays, picks, bound)) = self.collect_scalar_picks(scalar, target, field, base)? else { return Ok(None); };
        if sole_charge(&mut scratch)?.cover(bound).is_err() { return Ok(None); }
        Ok(finish_scalar_nullable_copy(arrays, &picks, field, base, scratch))
    }

    #[allow(clippy::type_complexity)]
    fn collect_scalar_picks<'a>(
        &'a self, scalar: &ScalarType, target: &LogicalType, field: &ArrowField, base: usize,
    ) -> Result<Option<(Vec<&'a dyn Array>, Vec<Option<(usize, usize)>>, usize)>> {
        let (mut layouts, mut arrays, mut picks) = (BTreeMap::new(), Vec::new(), Vec::with_capacity(self.cells.len()));
        let null_bytes = crate::estimate_null_copy_cell_bytes(field)?;
        let mut bound = base;
        for (source, row) in self.cells.iter() {
            let Some((pick, bytes)) = self.resolve_scalar_cell(source, row, scalar, field, null_bytes, &mut layouts, &mut arrays) else { return Ok(None); };
            if !batch_step::scalar_pick(pick.is_some(), target.nullable()) { return Ok(None); }
            bound = batch_step::cell_copy_bound_step(bound, bytes).ok_or_else(size_error)?;
            picks.push(pick);
        }
        Ok(Some((arrays, picks, bound)))
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn resolve_scalar_cell<'a>(
        &'a self, source: usize, row: usize, scalar: &ScalarType, field: &ArrowField, null_bytes: usize,
        layouts: &mut BTreeMap<(usize, *const ArrowField, usize), Option<usize>>,
        arrays: &mut Vec<&'a dyn Array>,
    ) -> Option<(Option<(usize, usize)>, usize)> {
        let Some((array, source_field, logical, _)) = self.vector(source) else { return Some((None, null_bytes)); };
        let logical = logical.as_ref()?;
        let cell = crate::ArrowCell { field: source_field, array: array.as_ref(), row };
        let active = cell.physical().ok()?;
        let input = lookup_scalar_input(source, cell, active, logical, scalar, field, layouts, arrays)?;
        scalar_pick_size(input, active, null_bytes, field)
    }

    pub fn relayout(&self, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>, compact_sources: bool, allow_encoded: bool)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        let base = self.relayout_scratch(field)?;
        let Ok(mut scratch) = memory.reserve(base) else { return Ok(None); };
        let (used, cells) = by_first_use(&self.cells.iter().collect::<Vec<_>>());
        let (mut split, mut compacted, mut arrays) = (None, vec![false; used.len()], Vec::with_capacity(used.len()));
        let null = ArrowField::new(field.name(), DataType::Null, true);
        for (position, &number) in used.iter().enumerate() {
            let Some(array) = self.relayout_one_source(
                position, number, &used, &cells, &null, target, field, compact_sources, allow_encoded,
                &mut scratch, &mut split, &mut compacted,
            )? else { return Ok(None); };
            arrays.push(array);
        }
        self.finish_relayout_copy(&used, &cells, &arrays, split.as_ref(), &compacted, target, field, scratch)
    }

    fn relayout_scratch(&self, field: &ArrowField) -> Result<usize> {
        const SOURCE_ENTRY_BYTES: usize = size_of::<usize>() * 2 + size_of::<ArrayRef>() + 32;
        self.cells.len().checked_mul(64).and_then(|bytes| self.sources.len().checked_mul(SOURCE_ENTRY_BYTES).and_then(|extra| bytes.checked_add(extra)))
            .and_then(|bytes| field.size().checked_mul(8).and_then(|extra| bytes.checked_add(extra))).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn relayout_one_source(
        &self, position: usize, number: usize, used: &[usize], cells: &[(usize, usize)],
        null: &ArrowField, target: &LogicalType, field: &ArrowField, compact_sources: bool, allow_encoded: bool,
        scratch: &mut Arc<MemoryReservation>, split: &mut Option<(Vec<Vec<usize>>, Vec<usize>)>, compacted: &mut [bool],
    ) -> Result<Option<ArrayRef>> {
        let Some((source, mut array, logical)) = self.eligible_relayout_source(number, null, allow_encoded) else { return Ok(None); };
        if batch_step::needs_retype(source.data_type() == field.data_type(), logical.clone().maybe() == target.clone().maybe()) {
            let Some(next) = self.retype_relayout_source(
                position, number, used.len(), cells, source, array, logical, target, field,
                compact_sources, allow_encoded, scratch, split, compacted,
            )? else { return Ok(None); };
            array = next;
        }
        Ok(can_interleave_layout(array.as_ref(), true).then_some(array))
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn retype_relayout_source(
        &self, position: usize, number: usize, used_len: usize, cells: &[(usize, usize)],
        source: &ArrowField, array: ArrayRef, logical: &LogicalType, target: &LogicalType, field: &ArrowField,
        compact_sources: bool, allow_encoded: bool,
        scratch: &mut Arc<MemoryReservation>, split: &mut Option<(Vec<Vec<usize>>, Vec<usize>)>, compacted: &mut [bool],
    ) -> Result<Option<ArrayRef>> {
        if logical.unencoded().join(target) != *target { return Ok(None); }
        let missing = self.vector(number).is_none();
        let before = scratch.bytes();
        let compact = batch_step::relayout_should_compact(compact_sources, allow_encoded, has_run_end_child(source), missing);
        if !compact && try_reserve_relayout(scratch, array.as_ref(), source, field)? {
            return Ok(convert_relayout_array(array, source, field, before, scratch));
        }
        let Some(array) = compact_relayout_source(position, used_len, cells, source, array.as_ref(), compact, missing, before, scratch, split, compacted)? else { return Ok(None); };
        convert_compacted(array, source, field, scratch)
    }


    fn eligible_relayout_source<'a>(&'a self, number: usize, null: &'a ArrowField, allow_encoded: bool) -> Option<(&'a ArrowField, ArrayRef, &'a LogicalType)> {
        match self.sources.get(number)? {
            Some((array, source, Some(logical), _))
                if batch_step::relayout_source_eligible(
                    *logical == LogicalType::Nothing,
                    stable_read_layout(logical, source),
                    allow_encoded,
                    array.data_type() == source.data_type(),
                    stable_encoded_result_layout(logical, source),
                ) => Some((source.as_ref(), Arc::clone(array), logical)),
            Some(_) => None,
            None => Some((null, Arc::new(arrow_array::NullArray::new(1)) as ArrayRef, &LogicalType::Null)),
        }
    }

    #[allow(clippy::indexing_slicing, reason = "position/index come from used and cells.")]
    fn build_relayout_picks(
        &self, used: &[usize], cells: &[(usize, usize)],
        split: Option<&(Vec<Vec<usize>>, Vec<usize>)>, compacted: &[bool],
    ) -> Vec<(usize, usize)> {
        cells.iter().enumerate().map(|(index, &(position, row))| {
            let row = match split {
                _ if self.vector(used[position]).is_none() => 0,
                Some((_, places)) if compacted[position] => places[index],
                _ => row,
            };
            (position, row)
        }).collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_relayout_copy(
        &self, used: &[usize], cells: &[(usize, usize)], arrays: &[ArrayRef],
        split: Option<&(Vec<Vec<usize>>, Vec<usize>)>, compacted: &[bool],
        target: &LogicalType, field: &ArrowField, mut scratch: Arc<MemoryReservation>,
    ) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        if arrays.is_empty() { return Ok(None); }
        let picks = self.build_relayout_picks(used, cells, split, compacted);
        let before = scratch.bytes();
        let bound = picks.iter().try_fold(before, |bytes, &(source, row)| {
            let cell = crate::estimate_copy_cell_bytes(field, arrays.get(source).ok_or_else(row_error)?.as_ref(), row)?;
            batch_step::cell_copy_bound_step(bytes, cell).ok_or_else(size_error)
        })?;
        if sole_charge(&mut scratch)?.cover(bound).is_err() { return Ok(None); }
        Ok(copy_relayout(arrays, &picks, target, before, scratch))
    }
}

fn copy_relayout(arrays: &[ArrayRef], picks: &[(usize, usize)], target: &LogicalType, before: usize, mut scratch: Arc<MemoryReservation>)
    -> Option<(ArrayRef, Arc<MemoryReservation>)> {
    let refs = arrays.iter().map(Arc::as_ref).collect::<Vec<_>>();
    let Ok(array) = copy_selected_cells(&refs, picks) else { return None; };
    if cover_built(&mut scratch, before, array.as_ref(), &[]).is_err() { return None; }
    batch_step::relayout_nulls_permitted(target.nullable(), array.logical_null_count()).then_some((array, scratch))
}

fn convert_compacted(array: ArrayRef, source: &ArrowField, field: &ArrowField, scratch: &mut Arc<MemoryReservation>)
    -> Result<Option<ArrayRef>> {
    let before = scratch.bytes();
    if !try_reserve_relayout(scratch, array.as_ref(), source, field)? { return Ok(None); }
    Ok(convert_relayout_array(array, source, field, before, scratch))
}

fn adapt_declined(column: &Column, declined: &[usize], target: &LogicalType, memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let declined_row = |row: usize| declined.get(row).copied().ok_or_else(row_error);
    crate::copy_evaluated_cells(target, declined.len(), memory,
        |row| column.bound(declined_row(row)?), |row| column.value(declined_row(row)?))
}

fn widened_input<'a>(widened: Option<&'a (ArrayRef, Arc<MemoryReservation>)>, adapted: &'a ArrayRef) -> &'a dyn Array {
    match widened { Some((array, _)) => array.as_ref(), None => adapted.as_ref() }
}

fn copyable_scalar(target: &LogicalType) -> Option<&ScalarType> {
    plain_scalar(target).filter(|scalar| copyable(scalar))
}

fn scalar_pick_size(input: Option<usize>, active: crate::ArrowCell<'_>, null_bytes: usize, field: &ArrowField)
    -> Option<(Option<(usize, usize)>, usize)> {
    let Some(input) = input else { return Some((None, null_bytes)); };
    if !active.array.is_valid(active.row) { return Some((None, null_bytes)); }
    let size = crate::estimate_copy_cell_bytes(field, active.array, active.row).ok()?;
    Some((Some((input, active.row)), size))
}

fn direct_cell<'a>(vector: Option<&'a StoredVector>, row: usize, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
    -> Option<crate::ArrowCell<'a>> {
    let (array, source, logical, _) = vector?;
    exact_result_cell(crate::ArrowCell { array: array.as_ref(), field: source, row }, logical.as_ref(), target, field, memory)
}

fn indirect_pick(vector: Option<&StoredVector>, target: &LogicalType, field: &ArrowField, cell: (usize, usize),
    row: usize, widen: &mut Vec<(usize, usize)>, declined: &mut Vec<usize>) -> (usize, usize) {
    if can_widen_mixed_source(vector, target, field) {
        let index = widen.len();
        widen.push(cell);
        (1, index)
    } else {
        let index = declined.len();
        declined.push(row);
        (0, index)
    }
}

fn mixed_copy_bytes(field: &ArrowField, adapted: &ArrayRef, widened: Option<&(ArrayRef, Arc<MemoryReservation>)>, bytes: usize) -> Result<usize> {
    let bytes = accumulate_array_copy_bytes(field, adapted.as_ref(), bytes)?;
    match widened {
        Some((array, _)) => accumulate_array_copy_bytes(field, array.as_ref(), bytes),
        None => Ok(bytes),
    }
}

fn finish_scalar_nullable_copy(
    arrays: Vec<&dyn Array>, picks: &[Option<(usize, usize)>], field: &ArrowField,
    base: usize, mut scratch: Arc<MemoryReservation>,
) -> Option<(ArrayRef, Arc<MemoryReservation>)> {
    let array = copy_scalar_cells(&arrays, picks, field).ok()?;
    cover_built(&mut scratch, base, array.as_ref(), &[]).ok()?;
    Some((array, scratch))
}

fn copy_scalar_cells(arrays: &[&dyn Array], picks: &[Option<(usize, usize)>], field: &ArrowField) -> Result<ArrayRef> {
    if arrays.is_empty() {
        let empty = arrow_array::new_empty_array(field.data_type());
        crate::copy_nullable_cells(&[empty.as_ref()], picks)
    } else {
        crate::copy_nullable_cells(arrays, picks)
    }
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn lookup_scalar_input<'a>(
    source: usize, cell: crate::ArrowCell<'a>, active: crate::ArrowCell<'a>,
    logical: &LogicalType, scalar: &ScalarType, field: &ArrowField,
    layouts: &mut BTreeMap<(usize, *const ArrowField, usize), Option<usize>>,
    arrays: &mut Vec<&'a dyn Array>,
) -> Option<Option<usize>> {
    let key = (source, std::ptr::from_ref(active.field), std::ptr::from_ref(active.array).addr());
    match layouts.entry(key) {
        Entry::Occupied(entry) => Some(*entry.get()),
        Entry::Vacant(entry) => {
            let (_, actual) = cell.logical_position(Some(logical)).ok()?;
            let index = classify_scalar_active_array(&actual, active, scalar, field, arrays)?;
            Some(*entry.insert(index))
        }
    }
}

fn classify_scalar_active_array<'a>(
    actual: &LogicalType, active: crate::ArrowCell<'a>, scalar: &ScalarType, field: &ArrowField,
    arrays: &mut Vec<&'a dyn Array>,
) -> Option<Option<usize>> {
    if batch_step::is_absent_null_source(active.field.data_type() == &DataType::Null, active.field.is_nullable(), *actual != LogicalType::Null) {
        return Some(None);
    }
    if batch_step::active_scalar_matches(
        plain_scalar(actual) == Some(scalar), crate::execution_type(actual) == *actual,
        active.field.data_type() == field.data_type(), active.field.metadata() == field.metadata(),
    ) {
        let index = arrays.len();
        arrays.push(active.array);
        return Some(Some(index));
    }
    None
}

fn try_reserve_relayout(scratch: &mut Arc<MemoryReservation>, array: &dyn Array, source: &ArrowField, field: &ArrowField) -> Result<bool> {
    let bound = crate::arrow_relayout_bound(array, source, field)?;
    Ok(sole_charge(scratch)?.extend(bound).is_ok())
}

fn compact_relayout_bound(start: usize, source: &ArrowField, array: &dyn Array, picks: &[(usize, usize)]) -> Result<usize> {
    picks.iter().try_fold(start, |bytes, &(_, row)| {
        let cell = crate::estimate_copy_cell_bytes(source, array, row)?;
        batch_step::cell_copy_bound_step(bytes, cell).ok_or_else(size_error)
    })
}

fn copy_and_cover_compact(array: &dyn Array, picks: &[(usize, usize)], before: usize, scratch: &mut Arc<MemoryReservation>) -> Option<ArrayRef> {
    let compact_arr = copy_selected_cells(&[array], picks).ok()?;
    cover_built(scratch, before, compact_arr.as_ref(), &[]).ok()?;
    Some(compact_arr)
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn compact_relayout_source(
    position: usize, used_len: usize, cells: &[(usize, usize)],
    source: &ArrowField, array: &dyn Array, compact: bool, missing: bool, before: usize,
    scratch: &mut Arc<MemoryReservation>, split: &mut Option<(Vec<Vec<usize>>, Vec<usize>)>, compacted: &mut [bool],
) -> Result<Option<ArrayRef>> {
    if split.is_none() { *split = Some(by_page(cells, used_len).ok_or_else(row_error)?); }
    let (parts, _) = split.as_ref().ok_or_else(row_error)?;
    let part = parts.get(position).ok_or_else(row_error)?;
    if !batch_step::compact_part(missing, compact, part.len(), array.len()) { return Ok(None); }
    let picks = part.iter().map(|&row| (0, row)).collect::<Vec<_>>();
    *compacted.get_mut(position).ok_or_else(row_error)? = true;
    let lease = sole_charge(scratch)?;
    let bound = compact_relayout_bound(lease.bytes(), source, array, &picks)?;
    if lease.cover(bound).is_err() { return Ok(None); }
    Ok(copy_and_cover_compact(array, &picks, before, scratch))
}

fn convert_relayout_array(
    array: ArrayRef, source: &ArrowField, field: &ArrowField, before: usize, scratch: &mut Arc<MemoryReservation>,
) -> Option<ArrayRef> {
    let given = Arc::clone(&array);
    let Ok((physical, array)) = crate::relayout_arrow_column(array, source, field) else { return None; };
    if physical.data_type() != field.data_type() { return None; }
    if cover_built(scratch, before, array.as_ref(), &[given.as_ref()]).is_err() { return None; }
    Some(array)
}

fn exact_logical_compatible(actual: &LogicalType, target: &LogicalType) -> bool {
    actual == target || actual.clone().maybe() == *target
        || plain_scalar(actual).is_some_and(|a| plain_scalar(target) == Some(a))
}

fn exact_result_cell<'a>(cell: crate::ArrowCell<'a>, logical: Option<&LogicalType>, target: &LogicalType,
    field: &ArrowField, memory: &Arc<MemoryBudget>) -> Option<crate::ArrowCell<'a>> {
    let scalar = plain_scalar(target).is_some_and(copyable);
    let (selected, actual) = resolve_exact_cell_type(cell, logical, scalar)?;
    if !exact_layout(selected, &actual, target, field) { return None; }
    if !scalar && admit_cell_read(selected.field, selected.array, Some(&actual), selected.row, memory).is_err() { return None; }
    Some(selected)
}

fn exact_layout(selected: crate::ArrowCell<'_>, actual: &LogicalType, target: &LogicalType, field: &ArrowField) -> bool {
    let exact = batch_step::exact_cell_layout_matches(
        selected.field.data_type() == field.data_type(),
        selected.field.metadata() == field.metadata(),
        selected.array.data_type() == field.data_type(),
        selected.row, selected.array.len(),
        *actual == LogicalType::Nothing,
        stable_read_layout(actual, selected.field),
        exact_logical_compatible(actual, target),
    );
    exact && batch_step::visible_exact_cell(target.nullable(), selected.array.is_null(selected.row))
}

fn resolve_exact_cell_type<'a>(
    cell: crate::ArrowCell<'a>, logical: Option<&LogicalType>, scalar: bool,
) -> Option<(crate::ArrowCell<'a>, LogicalType)> {
    if scalar { return cell.logical_position(logical).ok(); }
    resolved_field_type(cell.field, logical).map(|actual| (cell, actual))
}

fn resolved_field_type(field: &ArrowField, logical: Option<&LogicalType>) -> Option<LogicalType> {
    logical.cloned().or_else(|| crate::from_field(field).ok())
}

fn exact_nested_result_leg(logical: &LogicalType, source: &ArrowField, target: &LogicalType, field: &ArrowField) -> bool {
    let (LogicalType::Union(legs), DataType::Union(layouts, arrow_schema::UnionMode::Dense)) = (target, field.data_type())
        else { return false; };
    if !nested_leg_candidate(logical, legs.contains(logical), source) { return false; }
    crate::leg_name(logical).is_ok_and(|name| layouts.iter().any(|(_, leg)| {
        batch_step::exact_leg_field(*leg.name() == name, leg.data_type() == source.data_type(), leg.metadata() == source.metadata())
    }))
}

fn nested_leg_candidate(logical: &LogicalType, member: bool, source: &ArrowField) -> bool {
    let nested = matches!(logical, LogicalType::Struct(_) | LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), .. });
    batch_step::exact_nested_leg_precheck(nested, member, plain_result_children(logical), source.is_nullable())
}

fn plain_result_children(logical: &LogicalType) -> bool {
    match logical {
        LogicalType::Scalar(scalar) => batch_step::plain_result_scalar(
            copyable(scalar), matches!(scalar, ScalarType::U8 | ScalarType::U16 | ScalarType::U32 | ScalarType::U64),
        ),
        LogicalType::Null => true,
        ty => plain_result_container(ty),
    }
}

fn plain_result_container(logical: &LogicalType) -> bool {
    match logical {
        LogicalType::Maybe(inner) => plain_result_children(inner),
        LogicalType::Struct(fields) => fields.values().all(plain_result_children),
        LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } => plain_result_children(element),
        LogicalType::List { .. } | LogicalType::Nothing | LogicalType::Null | LogicalType::Scalar(_)
        | LogicalType::Union(_) | LogicalType::RunEndEncoded { .. } => false,
    }
}

fn has_run_end_child(field: &ArrowField) -> bool {
    match field.data_type() {
        DataType::RunEndEncoded(..) => true,
        DataType::Struct(fields) => fields.iter().any(|field| has_run_end_child(field)),
        DataType::List(field) | DataType::FixedSizeList(field, _) => has_run_end_child(field),
        _ => false,
    }
}

pub fn stable_encoded_result_layout(logical: &LogicalType, field: &ArrowField) -> bool {
    if !has_run_end_child(field) || logical.is_unencoded() { return false; }
    let plain = logical.unencoded();
    plain_result_children(&plain)
        && crate::to_field(field.name(), logical).is_ok_and(|canonical| canonical == *field)
}

pub fn stable_read_layout(logical: &LogicalType, field: &ArrowField) -> bool {
    stable_values(logical) && crate::execution_type(logical) == *logical && crate::from_field(field).is_ok_and(|ty| ty == *logical)
}

pub fn readable_list_type(logical: &LogicalType, field: &ArrowField, numeric_unions: bool) -> bool {
    fn readable(field: &ArrowField) -> bool {
        match field.data_type() {
            DataType::Null => field.is_nullable(),
            DataType::Union(..) => false,
            DataType::Struct(fields) => readable_fields(fields),
            DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => readable(child),
            _ => true,
        }
    }
    fn readable_fields(fields: &arrow_schema::Fields) -> bool {
        fields.iter().all(|child| readable(child))
    }
    let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    match (logical, field.data_type()) {
        (LogicalType::Null, DataType::Null) => true,
        (LogicalType::List { kind: kind @ (ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set), .. },
         DataType::List(child) | DataType::FixedSizeList(child, _)) => batch_step::readable_list_kind_allowed(
            *kind == ListKind::Set, numeric_unions, readable(child), readable_numeric_union(child),
        ),
        _ => false,
    }
}

/// Scalars whose cells read back as they were written.
fn stable_scalar(scalar: &ScalarType) -> bool {
    use ScalarType as S;
    copyable(scalar) || matches!(scalar, S::F16 | S::DateDay | S::DateMilli | S::Decimal { .. } | S::Time { .. } | S::Duration(_)
        | S::Interval(_) | S::IntervalMonthDayMicro | S::Keyword | S::Oid | S::RegClass | S::RegProc)
}

fn stable_values(logical: &LogicalType) -> bool {
    match logical {
        LogicalType::Null | LogicalType::Nothing => true,
        LogicalType::Scalar(scalar) => stable_scalar(scalar),
        LogicalType::Maybe(ty) => stable_values(ty),
        ty => stable_container(ty),
    }
}

fn stable_container(logical: &LogicalType) -> bool {
    match logical {
        LogicalType::Struct(fields) => stable_children(fields.values()),
        LogicalType::List { kind, element } => stable_list_values(kind, element),
        LogicalType::Union(legs) => stable_children(legs.iter()),
        LogicalType::RunEndEncoded { .. } | LogicalType::Maybe(_) | LogicalType::Scalar(_) | LogicalType::Nothing | LogicalType::Null => false,
    }
}

fn stable_children<'a>(mut children: impl Iterator<Item = &'a LogicalType>) -> bool {
    children.all(stable_values)
}

fn stable_list_values(kind: &ListKind, element: &LogicalType) -> bool {
    let supported = matches!(kind, ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set | ListKind::Map { .. });
    batch_step::stable_list_child(supported, *element == LogicalType::Nothing) && stable_values(element)
}

fn strip_maybe(logical: &LogicalType) -> &LogicalType {
    match logical { LogicalType::Maybe(inner) => inner.as_ref(), other => other }
}

fn conform_array(array: &ArrayRef, logical: &LogicalType, target: &LogicalType, field: &ArrowField) -> Option<ArrayRef> {
    if !batch_step::relayout_nulls_permitted(field.is_nullable(), array.null_count()) { return None; }
    match (strip_maybe(logical), strip_maybe(target)) {
        (LogicalType::Null | LogicalType::Nothing, LogicalType::Null | LogicalType::Nothing) => conform_null_array(array, field),
        (LogicalType::Scalar(scalar), LogicalType::Scalar(expected)) => conform_scalar_array(array, scalar, expected, field),
        (source, target) => conform_container(array, source, target, field),
    }
}

fn conform_container(array: &ArrayRef, logical: &LogicalType, target: &LogicalType, field: &ArrowField) -> Option<ArrayRef> {
    match (logical, target) {
        (LogicalType::Union(legs), LogicalType::Union(expected)) => conform_union_array(array, legs, expected, field),
        (LogicalType::Struct(children), LogicalType::Struct(expected)) => conform_struct_array(array, children, expected, field),
        (LogicalType::List { kind, element }, LogicalType::List { kind: expected_kind, element: expected }) => {
            conform_list_array(array, kind, element, expected_kind, expected, field)
        }
        _ => None,
    }
}

fn conform_null_array(array: &ArrayRef, field: &ArrowField) -> Option<ArrayRef> {
    (array.data_type() == &DataType::Null && field.data_type() == &DataType::Null).then(|| Arc::clone(array))
}

fn conform_scalar_array(array: &ArrayRef, scalar: &ScalarType, expected: &ScalarType, field: &ArrowField) -> Option<ArrayRef> {
    let kept = copyable(scalar) || *scalar == ScalarType::DateDay;
    (scalar == expected && kept && array.data_type() == field.data_type()).then(|| Arc::clone(array))
}

fn conform_union_array(
    array: &ArrayRef,
    legs: &rtdb_storage_encoding::ordered::OrderedSet<LogicalType>,
    expected: &rtdb_storage_encoding::ordered::OrderedSet<LogicalType>,
    field: &ArrowField,
) -> Option<ArrayRef> {
    let stable = legs.iter().all(stable_union_leg);
    batch_step::union_reusable(stable, legs == expected, array.data_type() == field.data_type()).then(|| Arc::clone(array))
}

fn stable_union_leg(leg: &LogicalType) -> bool {
    match leg {
        LogicalType::Scalar(scalar) => stable_scalar(scalar),
        LogicalType::Null => true,
        ty => batch_step::nested_result_stable(stable_values(ty), crate::execution_type(ty) == *ty),
    }
}

fn conform_struct_array(
    array: &ArrayRef, children: &rtdb_storage_encoding::ordered::StructFields<LogicalType>,
    expected: &rtdb_storage_encoding::ordered::StructFields<LogicalType>, field: &ArrowField,
) -> Option<ArrayRef> {
    let (DataType::Struct(fields), Some(structs)) = (field.data_type(), array.as_any().downcast_ref::<StructArray>()) else { return None };
    if !batch_step::conform_struct_widths_match(structs.num_columns(), fields.len(), children.len(), expected.len()) { return None; }
    let columns = fields.iter().map(|target| {
        let name = target.name();
        let index = only_one(structs.num_columns(), |at| structs.fields().get(at).is_some_and(|source| source.name() == name))?;
        conform_array(structs.column(index), children.get(name)?, expected.get(name)?, target)
    }).collect::<Option<Vec<_>>>()?;
    rebuilt_struct(structs, fields, columns)
}

fn rebuilt_struct(source: &StructArray, fields: &arrow_schema::Fields, columns: Vec<ArrayRef>) -> Option<ArrayRef> {
    StructArray::try_new_with_length(fields.clone(), columns, source.nulls().cloned(), source.len())
        .ok().map(|array| Arc::new(array) as ArrayRef)
}

fn conform_list_array(
    array: &ArrayRef, kind: &ListKind, element: &LogicalType,
    expected_kind: &ListKind, expected: &LogicalType, field: &ArrowField,
) -> Option<ArrayRef> {
    match (kind, expected_kind) {
        (ListKind::List, ListKind::List) => conform_var_list_array(array, element, expected, field),
        (ListKind::FixedSizeList(width), ListKind::FixedSizeList(expected_width)) => {
            conform_fixed_list_array(array, *width, *expected_width, element, expected, field)
        }
        _ => None,
    }
}

fn conform_var_list_array(array: &ArrayRef, element: &LogicalType, expected: &LogicalType, field: &ArrowField) -> Option<ArrayRef> {
    let (DataType::List(target_item), Some(lists)) = (field.data_type(), array.as_any().downcast_ref::<ListArray>()) else { return None; };
    let values = conform_array(lists.values(), element, expected, target_item)?;
    ListArray::try_new(Arc::clone(target_item), lists.offsets().clone(), values, lists.nulls().cloned())
        .ok().map(|array| Arc::new(array) as ArrayRef)
}

fn conform_fixed_list_array(
    array: &ArrayRef, width: i32, expected_width: i32,
    element: &LogicalType, expected: &LogicalType, field: &ArrowField,
) -> Option<ArrayRef> {
    let (DataType::FixedSizeList(target_item, target_width), Some(lists)) = (field.data_type(), array.as_any().downcast_ref::<FixedSizeListArray>()) else { return None; };
    if !batch_step::conform_fixed_list_valid(width, expected_width, *target_width, lists.value_length()) { return None; }
    let values = conform_array(lists.values(), element, expected, target_item)?;
    FixedSizeListArray::try_new(Arc::clone(target_item), width, values, lists.nulls().cloned())
        .ok().map(|array| Arc::new(array) as ArrayRef)
}

/// A batch source: a scan, or an operator that keeps its input's columns.
impl ColumnBatch {
    pub fn slice(mut self, start: usize, count: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let rows = start.checked_add(count).and_then(|end| rows_below(&(0..self.len), &(start..end))).ok_or_else(row_error)?;
        if count == self.len { return Ok(self); }
        let scratch = self.slice_scratch(count)?;
        let _selection = memory.reserve(scratch)?;
        for column in &mut self.columns {
            match column {
                Column::Arrow { array, .. } => *array = array.slice(start, count),
                Column::Selected(column) => column.cells = column.cells.slice(rows.clone())?,
            }
        }
        self.len = count;
        Ok(self)
    }

    fn slice_scratch(&self, count: usize) -> Result<usize> {
        self.columns.iter().filter(|column| matches!(column, Column::Selected(SelectedColumn { cells: SelectedRows::Picks(_), .. }))).count()
            .checked_mul(count).and_then(|cells| cells.checked_mul(size_of::<(usize, usize)>())).ok_or_else(size_error)
    }

    /// Keeps the rows `mask` selects, column by column.
    pub fn select(self, mask: &[bool], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if mask.len() == self.len && mask.iter().all(|&keep| keep) { return Ok(self); }
        let selection = PredicateSelection::from_bits(mask.iter().copied(), memory)?;
        self.select_predicate(&selection, memory)
    }

    fn all_columns_filter_sliceable(&self) -> bool {
        self.columns.iter().all(|column| match column {
            Column::Arrow { array, field, .. } => batch_step::filter_arrow_column_sliceable(
                array.len(), self.len, array.data_type() == field.data_type(),
                scalar_layout(array.data_type()), array.data_type() == &DataType::Null, array.nulls().is_some(),
            ),
            Column::Selected(_) => true,
        })
    }

    /// Whether a nonempty run of survivors can retain its original buffers within the filter's backing allowance.
    pub fn filter_slice_fits(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> bool {
        if !batch_step::selected_rows_contiguous_precheck(rows.start, rows.end, self.len)
            || !self.all_columns_filter_sliceable() { return false; }
        let Ok(_scratch) = memory.reserve(256) else { return false; };
        let Ok(mut backing) = distinct_charges(self.page_charges(), memory) else { return false; };
        let mut visible = 0usize;
        for column in &self.columns {
            let Column::Arrow { array, .. } = column else { continue; };
            let view = array.slice(rows.start, rows.len());
            let Ok(size) = view.to_data().get_slice_memory_size() else { return false; };
            let Some(bytes) = visible.checked_add(size) else { return false; };
            visible = bytes;
            backing = backing.max(view.get_buffer_memory_size());
        }
        batch_step::filter_slice_within_budget(backing, visible)
    }

    pub fn select_predicate(self, selection: &PredicateSelection, memory: &Arc<MemoryBudget>) -> Result<Self> {
        selection.validate_len(self.len)?;
        let selected = selection.count();
        if selected == self.len { return Ok(self); }
        let span = selection.contiguous_span();
        if let Some(rows) = &span && self.filter_slice_fits(rows.clone(), memory) {
            return self.slice(rows.start, rows.len(), memory);
        }
        let reservation = self.reserve_filter_output(selected, span.is_some(), memory)?;
        let scratch = self.filter_index_scratch(selected, memory);
        let builder = FilterBuilder::new(selection.mask());
        let builder = if scratch.is_some() { builder.optimize() } else { builder };
        let predicate = builder.build();
        let columns = self.columns.into_iter().map(|column| {
            filter_one_column(column, &predicate, selection, span.as_ref())
        }).collect::<Result<Vec<_>>>()?;
        drop((predicate, scratch));
        Self::settled(columns, selected, reservation)
    }

    /// Arrow can share a materialized selection across arrays.
    /// Its other strategy walks the same mask lazily and needs no index storage.
    fn filter_index_scratch(&self, selected: usize, memory: &Arc<MemoryBudget>) -> Option<Arc<MemoryReservation>> {
        let runs = batch_step::filter_run_bound(self.len, selected)?;
        let mut arrays = self.columns.iter().filter_map(|column| match column {
            Column::Arrow { array, .. } => Some(array),
            Column::Selected(_) => None,
        });
        let first = arrays.next()?;
        let shared = arrays.next().is_some();
        let beneficial = !shared && FilterBuilder::is_optimize_beneficial(first.data_type());

        // Arrow 60 allocates either exactly one index per survivor or a growing vector of (start, end) runs.
        // Cover old and doubled storage during growth.
        let bytes = batch_step::filter_index_bytes(
            shared, beneficial, selected, runs, size_of::<usize>(), 3 * size_of::<(usize, usize)>(),
        )?;
        memory.try_reserve(bytes)
    }

    fn reserve_filter_output(&self, selected: usize, has_span: bool, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
        let compact = if has_span { 0 } else {
            self.columns.iter().filter(|column| column.needs_filter_picks()).count()
        };
        let picks = compact.checked_mul(selected).and_then(|cells| cells.checked_mul(size_of::<(usize, usize)>())).ok_or_else(size_error)?;
        let bytes = distinct_charges(self.page_charges(), memory)?;
        memory.reserve(bytes.saturating_add(picks))
    }
}

fn filter_one_column(
    column: Column, predicate: &arrow_select::filter::FilterPredicate,
    selection: &PredicateSelection, span: Option<&Range<usize>>,
) -> Result<Column> {
    Ok(match column {
        Column::Arrow { array, field, logical } => Column::Arrow {
            array: predicate.filter(array.as_ref()).map_err(|error| invalid(crate::errors::COLUMN_FILTER, crate::arrow_error(error).to_string()))?,
            field, logical,
        },
        Column::Selected(column) => Column::Selected(column.select(selection, span)?),
    })
}

fn prepare_column_read_check<'a>(column: &'a Column, batch_len: usize, memory: &Arc<MemoryBudget>) -> Result<Option<BatchReadCheck<'a>>> {
    let (array, field, logical, rows) = match column {
        Column::Arrow { array, field, logical } => (array, field, logical, 0..batch_len),
        Column::Selected(column) => {
            let Some((source, rows)) = column.cells.contiguous(0..batch_len).filter(|(_, rows)| rows.len() == batch_len) else {
                let bytes = column.sources.len().checked_mul(size_of::<Option<CellReadCheck<'_>>>()).ok_or_else(size_error)?;
                let reservation = memory.reserve(bytes)?;
                let mut check = BatchReadCheck::Selected {
                    column, probe: column.cells.join_probe_rows(0..column.cells.len()),
                    checks: std::iter::repeat_with(|| None).take(column.sources.len()).collect(), _reservation: reservation,
                };
                check.validate(0, memory)?;
                return Ok(Some(check));
            };
            let Some((array, field, logical, _)) = column.sources.get(source).ok_or_else(row_error)? else { return Ok(None); };
            (array, field, logical, rows)
        }
    };
    let check = admit_cell_read(field, array.as_ref(), logical.as_ref(), rows.start, memory)?;
    if array.len() >= rows.end && !check.requires_cell_validation() { return Ok(None); }
    Ok(Some(BatchReadCheck::Arrow { array: array.as_ref(), rows, check }))
}

type ListValueLeg = (ArrayRef, Arc<ArrowField>, Arc<MemoryReservation>);

fn reduce_list_value_legs(name: &str, mut legs: Vec<ListValueLeg>, memory: &Arc<MemoryBudget>) -> Result<ListValueLeg> {
    const FAN_OUT: usize = 128;
    while legs.len() > FAN_OUT {
        let mut children = legs.into_iter();
        legs = Vec::new();
        while children.len() != 0 {
            legs.push(union_list_value_legs(name, children.by_ref().take(FAN_OUT).collect(), memory)?);
        }
    }
    union_list_value_legs(name, legs, memory)
}

fn union_list_value_legs(name: &str, mut legs: Vec<ListValueLeg>, memory: &Arc<MemoryBudget>) -> Result<ListValueLeg> {
    if legs.len() == 1 && let Some(leg) = legs.pop() { return Ok(leg); }
    let rows = legs.iter().try_fold(0usize, |rows, (array, _, _)| rows.checked_add(array.len()).ok_or_else(size_error))?;
    let metadata = legs.iter().try_fold(rows.checked_mul(16).ok_or_else(size_error)?, |bytes, (_, field, _)| {
        crate::charge_step::add_field_copies(bytes, field.size()).ok_or_else(size_error)
    })?;
    let mut reservation = memory.reserve(metadata.checked_add(4096).ok_or_else(size_error)?)?;
    let array = list_union(&legs, rows)?;
    let field = Arc::new(ArrowField::new(name, array.data_type().clone(), array.is_nullable()));
    let retained = crate::charge_step::retained_column(array.get_array_memory_size(), field.size()).ok_or_else(size_error)?;
    let lease = sole_charge(&mut reservation)?;
    for (_, _, charge) in &mut legs { lease.absorb(sole_charge(charge)?)?; }
    lease.settle_to(retained)?;
    Ok((array, field, reservation))
}

fn list_union(legs: &[ListValueLeg], rows: usize) -> Result<ArrayRef> {
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::UnionFields;
    let (mut tags, mut offsets, mut fields, mut children) = (
        Vec::with_capacity(rows), Vec::with_capacity(rows), Vec::with_capacity(legs.len()), Vec::with_capacity(legs.len()),
    );
    for (tag, (array, field, _)) in legs.iter().enumerate() {
        tags.extend(std::iter::repeat_n(tag as i8, array.len()));
        offsets.extend(0..i32::try_from(array.len()).map_err(|_| size_error())?);
        fields.push(Arc::new(field.as_ref().clone().with_name(format!("layout-{tag}"))));
        children.push(Arc::clone(array));
    }
    let fields = UnionFields::try_new((0..fields.len()).map(|tag| tag as i8), fields)
        .map_err(|error| invalid(crate::errors::COLUMN_LIST, error.to_string()))?;
    let array: ArrayRef = Arc::new(UnionArray::try_new(fields, ScalarBuffer::from(tags), Some(ScalarBuffer::from(offsets)), children)
        .map_err(|error| invalid(crate::errors::COLUMN_LIST, error.to_string()))?);
    Ok(array)
}

impl Column {
    pub fn expression_cell(&self, row: usize) -> Option<crate::ArrowCell<'_>> {
        let (array, field, logical, row) = self.arrow_cell(row)??;
        if !Self::expression_layout(field, logical) {
            return None;
        }
        let cell = crate::ArrowCell { field, array, row };
        if cell.is_undefined().ok()? { return None; }
        Some(cell)
    }

    fn expression_layout(field: &ArrowField, logical: Option<&LogicalType>) -> bool {
        logical.is_none_or(|ty| crate::from_field(field).is_ok_and(|actual| actual == *ty))
    }
}

pub fn projection_page_bytes(width: usize) -> Result<usize> {
    let entry = size_of::<Column>() + size_of::<Arc<MemoryReservation>>();
    batch_step::column_batch_capacity_bytes(width, entry).ok_or_else(size_error)
}

impl Column {
    pub fn duplicate(&self) -> Self {
        match self {
            Self::Arrow { array, field, logical } => Self::Arrow { array: Arc::clone(array), field: Arc::clone(field), logical: logical.clone() },
            Self::Selected(column) => Self::Selected(column.clone()),
        }
    }

    pub fn duplicate_for_projection(&self, owner: &Arc<MemoryReservation>, memory: &Arc<MemoryBudget>)
        -> Result<(Self, Arc<MemoryReservation>)> {
        let reservation = match self {
            Self::Arrow { logical, .. } => {
                let copied = logical.as_ref().map_or(Ok(0), |logical| {
                    logical.retained_bytes()?.checked_sub(size_of::<LogicalType>()).ok_or_else(size_error)
                })?;
                if copied == 0 { Arc::clone(owner) }
                else { memory.reserve_with_backing(copied, std::iter::once(Arc::clone(owner)))? }
            }
            Self::Selected(_) => Arc::clone(owner),
        };
        Ok((self.duplicate(), reservation))
    }
}

/// The bytes retained by a projected column that owns its storage.
pub fn owned_projection_bytes(column: &Column) -> Result<usize> {
    let bytes = column.retained_bytes()?;
    match column {
        Column::Arrow { field, logical, .. } => {
            let logical = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
            bytes.checked_add(field.size()).and_then(|bytes| bytes.checked_add(logical)).ok_or_else(size_error)
        }
        Column::Selected(selected) => selected.sources.iter().flatten().try_fold(bytes, |bytes, (_, field, _, owner)| {
            bytes.checked_add(if owner.is_none() { field.size() } else { 0 }).ok_or_else(size_error)
        }),
    }
}

#[cfg(test)]
pub fn repeat_cell(value: &Value, count: usize) -> Result<Column> {
    let ty = value.logical_type();
    let (array, field) = (
        crate::copy_array(&ty, std::slice::from_ref(value))?,
        Arc::new(crate::to_field("value", &ty)?),
    );
    Ok(Column::Selected(SelectedColumn::new(
        vec![Some((array, field, Some(ty), None))],
        Arc::new(vec![(0, 0); count]),
    )))
}

/// The returned lease funds the column metadata and keeps the Arrow buffers' own charges alive.
pub fn pack_scalar_values(
    values: &[impl Borrow<Value>], ty: LogicalType, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let (array, mut charge) = if plain_scalar(&ty) == Some(&ScalarType::Utf8) {
        pack_utf8_values(values, memory)?
    } else {
        let funded = crate::values_funded::copy_funded_column_slice(&ty, values, memory)?;
        (Arc::clone(funded.array()), funded.retain_backing(memory, 0)?)
    };
    let field = Arc::new(crate::to_field("value", &ty)?);
    let descriptors = crate::funded_step::relayout_descriptors_bytes(array.get_array_memory_size(), array.get_buffer_memory_size());
    let metadata = ty.retained_bytes()?.checked_add(field.size())
        .and_then(|bytes| bytes.checked_add(descriptors)).ok_or_else(size_error)?;
    sole_charge(&mut charge)?.extend(metadata)?;
    Ok((Column::Arrow { array, field, logical: Some(ty) }, charge))
}

pub fn pack_utf8_values(values: &[impl Borrow<Value>], memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    if !values.iter().all(|value| matches!(value.borrow(), Value::Utf8(_) | Value::Null)) {
        return Err(invalid(crate::errors::COLUMN_TYPE_MISMATCH, "A string column holds only strings and nulls"));
    }
    let texts = values.iter().map(|value| match value.borrow() {
        Value::Utf8(text) => Some(text.as_str()),
        _ => None,
    });
    pack_utf8_cells(texts, memory)
}

pub fn pack_utf8_cells<'a>(
    texts: impl ExactSizeIterator<Item = Option<&'a str>> + Clone, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    use crate::FundedColumnBuilder;
    let payload = texts.clone().flatten().try_fold(0usize, |bytes, text| {
        bytes.checked_add(text.len()).ok_or_else(size_error)
    })?;
    i32::try_from(payload).map_err(|_| size_error())?;
    let credit = rtdb_budget::credit::Credit::new(memory);
    let mut builder = crate::FundedStringBuilder::with_capacity(&credit, texts.len(), payload)?;
    for text in texts {
        builder.append_option(text)?;
    }
    let funded = builder.finish()?;
    Ok((Arc::clone(funded.array()), funded.retain_backing(memory, 0)?))
}

pub fn pack_evaluated_column(values: &[Value], memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
    pack_evaluated_cells(values, memory)
}

fn evaluated_cell_type(value: &Value) -> LogicalType {
    if matches!(value, Value::Undefined) { LogicalType::Null } else { value.logical_type() }
}

fn try_pack_all_float_vectors<T: Borrow<Value>>(
    values: &[T], memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let cells_in = values.iter().map(Borrow::borrow);
    let Some(kind) = cells_in.clone().find(|value| !value.is_null()).and_then(float_vector_kind) else { return Ok(None); };
    if !uniform_float_kind(values, &kind) { return Ok(None); }
    let Some(PackedFloatColumn { array, field, logical, reservation }) = pack_float_vectors(values, kind, memory)? else { return Ok(None); };
    Ok(Some((Column::Arrow { array, field, logical: Some(logical) }, reservation)))
}

fn uniform_float_kind<T: Borrow<Value>>(values: &[T], kind: &ListKind) -> bool {
    values.iter().map(Borrow::borrow).all(|value| {
        batch_step::float_run_member(value.is_null(), float_vector_kind(value).as_ref() == Some(kind))
    })
}

fn try_pack_leading_float_run<T: Borrow<Value>>(
    rest: &[T], memory: &Arc<MemoryBudget>,
) -> Result<Option<(usize, StoredVector)>> {
    let Some(first) = rest.first() else { return Ok(None); };
    let Some(kind) = float_vector_kind(first.borrow()) else { return Ok(None); };
    let len = rest.iter().map(Borrow::borrow).take_while(|value| float_vector_kind(value) == Some(kind.clone())).count();
    let (run, _) = rest.split_at(len);
    let Some(PackedFloatColumn { array, field, logical, reservation }) = pack_float_vectors(run, kind, memory)? else { return Ok(None); };
    Ok(Some((len, (array, field, Some(logical), Some(reservation)))))
}

fn pack_typed_evaluated_run<T: Borrow<Value>>(
    run: &[T], ty: &LogicalType, field: &Arc<ArrowField>, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    if *ty == LogicalType::Null {
        return Ok((Arc::new(NullArray::new(run.len())) as ArrayRef, memory.reserve(field.size())?));
    }
    let funded = if run.iter().map(Borrow::borrow).any(Value::has_calendar_object) {
        pack_calendar_run(run, ty, memory)?
    } else {
        crate::values_funded::copy_funded_column_slice(ty, run, memory)?
    };
    Ok((Arc::clone(funded.array()), funded.retain_backing(memory, field.size())?))
}

fn pack_calendar_run<T: Borrow<Value>>(run: &[T], ty: &LogicalType, memory: &Arc<MemoryBudget>) -> Result<crate::FundedColumn> {
    let bytes = run.iter().map(Borrow::borrow).try_fold(0usize, |bytes, value| {
        let retained = value.retained_bytes().map_err(|_| size_error())?;
        bytes.checked_add(size_of::<Value>()).and_then(|bytes| bytes.checked_add(retained)).ok_or_else(size_error)
    })?;
    let _scratch = memory.reserve(bytes)?;
    let admitted = run.iter().map(|value| {
        let mut value = value.borrow().clone();
        value.admit_expression_dates()?;
        Ok(value)
    }).collect::<Result<Vec<_>>>()?;
    crate::values_funded::copy_funded_column_slice(ty, &admitted, memory)
}

fn next_uniform_evaluated_run<T: Borrow<Value>>(rest: &[T]) -> Result<(LogicalType, Arc<ArrowField>, usize)> {
    let Some(first) = rest.first() else { return Err(row_error()); };
    let ty = evaluated_cell_type(first.borrow());
    let field = Arc::new(crate::to_field("value", &ty)?);
    let mut len = 1;
    for value in rest.iter().skip(1) {
        if crate::to_field("value", &evaluated_cell_type(value.borrow()))? != *field { break; }
        len += 1;
    }
    Ok((ty, field, len))
}

fn pack_evaluated_cells<T: Borrow<Value>>(
    values: &[T], memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    if let Some(ty) = scalar_result_type(values.iter().map(Borrow::borrow)) { return pack_scalar_values(values, ty, memory); }
    if let Some(packed) = try_pack_all_float_vectors(values, memory)? { return Ok(packed); }
    let bytes = values.len().checked_mul(
        2 * std::mem::size_of::<(usize, usize)>() + 2 * std::mem::size_of::<Option<StoredVector>>(),
    ).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
    pack_runs(values, memory, memory.reserve(bytes)?)
}

fn pack_runs<T: Borrow<Value>>(values: &[T], memory: &Arc<MemoryBudget>, mut inventory: Arc<MemoryReservation>)
    -> Result<(Column, Arc<MemoryReservation>)> {
    let (mut sources, mut cells, mut rest) = (Vec::new(), Vec::with_capacity(values.len()), values);
    while !rest.is_empty() {
        if let Some((len, stored)) = try_pack_leading_float_run(rest, memory)? {
            append_run(&mut sources, &mut cells, stored, len);
            rest = rest.get(len..).ok_or_else(row_error)?;
            continue;
        }
        let (ty, field, len) = next_uniform_evaluated_run(rest)?;
        let (run, after) = rest.split_at_checked(len).ok_or_else(row_error)?;
        let (array, custody) = pack_typed_evaluated_run(run, &ty, &field, memory)?;
        if run.len() == values.len() { return Ok((Column::Arrow { array, field, logical: Some(ty) }, custody)); }
        append_run(&mut sources, &mut cells, (array, field, Some(ty), Some(custody)), len);
        rest = after;
    }
    let column = Column::Selected(SelectedColumn::new(sources, Arc::new(cells)));
    sole_charge(&mut inventory)?.settle_to(column.retained_bytes()?.checked_add(256).ok_or_else(size_error)?)?;
    Ok((column, inventory))
}

fn append_run(sources: &mut Vec<Option<StoredVector>>, cells: &mut Vec<(usize, usize)>, stored: StoredVector, len: usize) {
    let source = sources.len();
    cells.extend((0..len).map(|row| (source, row)));
    sources.push(Some(stored));
}

fn scalar_cell_bytes(value: &Value) -> usize {
    match value {
        Value::Utf8(value) => value.len(),
        Value::Keyword(value) => value.as_str().len(),
        Value::Binary(value) => value.len(),
        _ => 0,
    }
}

fn scalar_cell_logical(value: &Value) -> Option<Option<LogicalType>> {
    match value {
        Value::Null => Some(None),
        Value::Bool(_) | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_)
        | Value::F16(_) | Value::F32(_) | Value::F64(_) | Value::Utf8(_) | Value::Keyword(_) | Value::Binary(_)
        | Value::Uuid(_) | Value::FixedSizeBinary(_) | Value::Timestamp { .. }
        | Value::DateDay(_) | Value::DateMilli(_) | Value::Duration { .. }
        | Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_) | Value::Decimal(_) if packable_decimal(value) =>
            Some(Some(value.logical_type())),
        _ => None,
    }
}

pub fn scalar_result_type<'a>(values: impl Iterator<Item = &'a Value>) -> Option<LogicalType> {
    let mut one = crate::one_type::OneType::new();
    for value in values {
        let cell = scalar_cell_logical(value)?;
        if !one.take(cell, scalar_cell_bytes(value), |a, b| a == b) { return None; }
    }
    let (ty, nullable) = one.told();
    Some(ty.map_or(LogicalType::Null, |ty: LogicalType| if nullable { ty.maybe() } else { ty }))
}

/// A coefficient beyond its declared precision keeps its owned value or per-run layout rather than joining a scalar
/// page, so its precision error is raised only where that cell is read.
fn packable_decimal(value: &Value) -> bool {
    let Value::Decimal(decimal) = value else { return true; };
    if !batch_step::decimal128_precision_valid(decimal.bit_width.into(), decimal.unscaled.len(), decimal.precision) {
        return false;
    }
    let coefficient = <[u8; 16]>::try_from(decimal.unscaled.as_slice());
    let precision = u32::try_from(decimal.precision);
    let (Ok(bytes), Ok(digits)) = (coefficient, precision) else { return false; };
    batch_step::decimal_magnitude_fits(i128::from_be_bytes(bytes).unsigned_abs(), 10u128.pow(digits))
}

/// Column-at-a-time projection for input columns, scalar constants, `+ - *` over 64-bit integers and floats, records of
/// those, `COALESCE`, casts to a column's own type and row copies; `Ok(None)` where the evaluator must compute it,
/// including any integer overflow, so its error is raised.

impl ColumnBatch {
    pub fn project(self, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut batch = self;
        let width = positions.len();
        if positions.iter().copied().eq(0..batch.columns.len()) { return Ok(batch); }
        let reservation = memory.reserve(projection_page_bytes(width)?)?;
        let mut output = ColumnBatch { columns: Vec::with_capacity(width), len: batch.len, reservation, appended: Vec::with_capacity(width) };
        if width == 0 { return Ok(output); }
        if positions.is_sorted() { return batch.project_ordered(positions, output); }

        let scratch = batch.columns.len().checked_mul(size_of::<usize>()).ok_or_else(size_error)?;
        let _uses = memory.reserve(scratch)?;
        let mut uses = batch.projection_uses(positions)?;
        for &position in positions {
            let count = uses.get_mut(position).ok_or_else(row_error)?;
            let (column, owner) = batch.project_one(position, *count, memory)?;
            *count = count.checked_sub(1).ok_or_else(row_error)?;
            output.columns.push(column);
            output.appended.push(owner);
        }
        Ok(output)
    }

    /// Move the requested subsequence and its trailing column charges together.
    /// Only repeated positions need a second header or a copy of the logical type.
    fn project_ordered(self, positions: &[usize], mut output: Self) -> Result<Self> {
        if let Some(&last) = positions.last() { self.column_at(last)?; }
        let shared = batch_step::shared_projection_prefix(self.columns.len(), self.appended.len()).ok_or_else(row_error)?;
        let owners = std::iter::repeat_n(None, shared).chain(self.appended.into_iter().map(Some));
        let mut requested = positions.iter().copied().peekable();
        for (position, (column, owner)) in self.columns.into_iter().zip(owners).enumerate() {
            if requested.next_if_eq(&position).is_none() { continue; }
            let owner = owner.unwrap_or_else(|| Arc::clone(&self.reservation));
            while requested.next_if_eq(&position).is_some() {
                let (copy, charge) = column.duplicate_for_projection(&owner, output.reservation.budget())?;
                output.columns.push(copy);
                output.appended.push(charge);
            }
            output.columns.push(column);
            output.appended.push(owner);
            if requested.peek().is_none() { break; }
        }
        Ok(output)
    }

    fn projection_uses(&self, positions: &[usize]) -> Result<Vec<usize>> {
        let mut uses = vec![0usize; self.columns.len()];
        for &position in positions {
            self.column_at(position)?;
            let count = uses.get_mut(position).ok_or_else(row_error)?;
            *count = count.checked_add(1).ok_or_else(size_error)?;
        }
        Ok(uses)
    }

    fn project_one(&mut self, position: usize, uses: usize, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
        let owner = self.column_reservation(position);
        if batch_step::move_projected(uses) {
            let owner = Arc::clone(owner);
            let slot = self.columns.get_mut(position).ok_or_else(row_error)?;
            Ok((std::mem::replace(slot, Column::empty()), owner))
        } else {
            self.column_at(position)?.duplicate_for_projection(owner, memory)
        }
    }
}

#[async_trait::async_trait]
pub trait BatchCursor: Send {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>>;
    /// Before the first pull, allow the cursor to omit rows after this prefix.
    /// The caller still enforces the limit.
    /// Only wrappers preserving rows, order and evaluation may forward the request.
    fn request_prefix(&mut self, _rows: std::num::NonZeroUsize) {}
    /// A lower bound in the input's order on every row it has yet to emit.
    fn remaining(&self) -> Option<rtdb_storage_encoding::order::OrderBound> { None }
    fn skip_complete_pages(&mut self, _rows: u64) -> Result<u64> { Ok(0) }
}
pub type BoxBatchCursor = Box<dyn BatchCursor>;

#[cfg(test)]
mod row_roundtrip_tests {
    use super::*;

    #[test]
    fn contiguous_read_checks_use_the_physical_window_and_keep_value_dependent_checks() {
        let memory = MemoryBudget::new(0);
        let selected = |scalar, cells| {
            let logical = LogicalType::Scalar(scalar);
            let field = Arc::new(crate::to_field("v", &logical).unwrap());
            let array: ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["%", "https://example.com", "%"]));
            Column::Selected(SelectedColumn { sources: Arc::new(vec![Some((array, field, Some(logical), None))]), cells })
        };
        for cells in [SelectedRows::Span(1..3), SelectedRows::Picks(Arc::new(vec![(0, 1), (0, 2)]))] {
            let plain = selected(ScalarType::Utf8, cells.clone());
            assert!(prepare_column_read_check(&plain, 2, &memory).unwrap().is_none());
            let uri = selected(ScalarType::Uri, cells);
            let mut check = prepare_column_read_check(&uri, 2, &memory).unwrap().unwrap();
            assert_eq!(check.validate(1, &memory).unwrap_err().code, uri.validate_readable_cell(1, &memory).unwrap_err().code);
        }
        let short = selected(ScalarType::Utf8, SelectedRows::Span(2..4));
        let mut check = prepare_column_read_check(&short, 2, &memory).unwrap().unwrap();
        assert_eq!(check.validate(1, &memory).unwrap_err().code, short.validate_readable_cell(1, &memory).unwrap_err().code);
        let absent = Column::Selected(SelectedColumn { sources: Arc::new(vec![None]), cells: SelectedRows::Span(0..2) });
        assert!(prepare_column_read_check(&absent, 2, &memory).unwrap().is_none());
    }

    #[test]
    fn truncating_a_page_releases_only_the_removed_trailing_owners() {
        let memory = MemoryBudget::new(1 << 20);
        let charges = [1024, 512, 512].map(|size| memory.reserve(size).unwrap());
        let owners = charges.each_ref().map(Arc::downgrade);
        let [base, first, last] = charges;
        let columns = (0..4).map(|_| Column::empty()).collect();
        let mut batch = ColumnBatch::from_funded_parts(columns, 0, base, vec![first, last]);
        let storage = batch.columns.as_ptr();
        for width in [usize::MAX, 4, 3, 1, 0] {
            batch.truncate_columns(width);
            assert_eq!(batch.columns.len(), width.min(4));
            assert_eq!(batch.columns.as_ptr(), storage);
            assert_eq!(owners[1].upgrade().is_some(), width >= 3);
            assert_eq!(owners[2].upgrade().is_some(), width >= 4);
            for at in 0..batch.columns.len() {
                assert_eq!(Arc::as_ptr(batch.column_reservation(at)), owners[at.saturating_sub(1)].as_ptr());
            }
        }
        drop(batch);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn appending_funded_columns_needs_scratch_only_for_moving_storage() {
        let source = MemoryBudget::new(1 << 20);
        let make = |n| pack_evaluated_column(&[Value::I64(n)], &source).unwrap();
        let memory = MemoryBudget::new(projection_page_bytes(2).unwrap());
        let mut batch = ColumnBatch::with_column_capacity(1, 2, &memory).unwrap();
        for n in 0..2 {
            let (column, charge) = make(n);
            batch.append_funded_column(column, charge, &memory).unwrap();
        }
        let (column, charge) = make(2);
        assert!(batch.append_funded_column(column, charge, &memory).unwrap_err().is_memory_exhausted());
        assert_eq!(batch.columns.len(), 2);
        assert_eq!(batch.columns[1].value(0).unwrap(), Value::I64(1));
        drop(batch.remove_column(1));
        let (column, charge) = make(3);
        batch.append_funded_column(column, charge, &memory).unwrap();
        assert_eq!(batch.columns[1].value(0).unwrap(), Value::I64(3));
        drop(batch);
        assert_eq!(source.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn shared_backing_is_counted_once_before_and_after_the_inline_inventory_fills() {
        let memory = MemoryBudget::new(1 << 20);
        let sources = (1..=64).map(|bytes| memory.reserve(bytes).unwrap()).collect::<Vec<_>>();
        let left = memory.reserve_with_backing(0, sources[..8].iter().cloned()).unwrap();
        let right = memory.reserve_with_backing(32, sources[4..14].iter().cloned()).unwrap();
        let inline = [&left, &right, &sources[5], &left];
        let none = MemoryBudget::new(0);
        let links = left.bytes() + right.bytes();
        assert_eq!(distinct_charges(inline, &none).unwrap(), links + (1..=14).sum::<usize>());
        let all = || inline.into_iter().chain(&sources).chain(sources.iter().rev());
        assert!(distinct_charges(all(), &none).unwrap_err().is_memory_exhausted());
        let scratch = MemoryBudget::new(1 << 16);
        assert_eq!(distinct_charges(all(), &scratch).unwrap(), links + (1..=64).sum::<usize>());
        assert!(scratch.peak_bytes() > 0);
        assert_eq!(scratch.used_bytes(), 0);
    }

    #[test]
    fn ordered_projection_moves_mixed_charges_with_only_the_output_inventory() {
        let source = MemoryBudget::new(1 << 20);
        let output = MemoryBudget::new(projection_page_bytes(3).unwrap());
        let columns = (0..4).map(|i| Column::Arrow {
            array: Arc::new(arrow_array::Int64Array::from(vec![i])),
            field: Arc::new(ArrowField::new(format!("v{i}"), DataType::Int64, false)),
            logical: Some(LogicalType::Scalar(ScalarType::I64)),
        }).collect();
        let shared = source.reserve(4096).unwrap();
        let skipped = source.reserve(1024).unwrap();
        let kept = source.reserve(1024).unwrap();
        let owners = [&shared, &skipped, &kept].map(Arc::downgrade);
        let batch = ColumnBatch::from_funded_parts(columns, 1, shared, vec![skipped, kept]);
        let projected = batch.project(&[1, 3, 3], &output).unwrap();
        assert!(owners[1].upgrade().is_none());
        for (index, (value, owner)) in [(1, 0), (3, 2), (3, 2)].into_iter().enumerate() {
            assert_eq!(projected.columns[index].value(0).unwrap(), Value::I64(value));
            assert_eq!(Arc::as_ptr(projected.column_reservation(index)), owners[owner].as_ptr());
        }
        assert_eq!(output.used_bytes(), output.limit_bytes());
        drop(projected);
        assert_eq!(source.used_bytes(), 0);
        assert_eq!(output.used_bytes(), 0);
    }

    #[test]
    fn ordered_projection_charges_a_repeated_logical_type_to_the_destination() {
        let memory = MemoryBudget::new(1 << 20);
        let batch = ColumnBatch::from_rows(&[vec![Value::I64(1)], vec![Value::Null]], &memory).unwrap();
        let destination = MemoryBudget::new(projection_page_bytes(2).unwrap());
        assert!(batch.project(&[0, 0], &destination).err().unwrap().is_memory_exhausted());
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(destination.used_bytes(), 0);
    }

    #[test]
    fn wide_filters_reuse_positions_when_funded_and_stream_the_same_sliced_mask_otherwise() {
        let source = MemoryBudget::new(1 << 20);
        let len = 512;
        for dense in [false, true] {
            let keep = |row: usize| (row % 67 == 0) != dense;
            let bits = std::iter::repeat_n(true, 5).chain((0..len).map(keep)).collect::<arrow_buffer::BooleanBuffer>();
            let mask = PredicateSelection::settled(bits.slice(5, len), source.reserve(1024).unwrap()).unwrap();
            for tight in [true, false] {
                let columns = (0..4).map(|index| {
                    let values = (0..len).map(|row| (row % 7 != 0).then_some((row + index) as i64));
                    Column::Arrow {
                        array: Arc::new(values.collect::<arrow_array::Int64Array>()),
                        field: Arc::new(ArrowField::new(format!("v{index}"), DataType::Int64, true)),
                        logical: Some(LogicalType::Scalar(ScalarType::I64).maybe()),
                    }
                }).collect();
                let batch = ColumnBatch::settled(columns, len, source.reserve(1 << 16).unwrap()).unwrap();
                let bytes = batch.reservation.bytes();
                let memory = MemoryBudget::new(if tight { bytes } else { 1 << 20 });
                let filtered = batch.select_predicate(&mask, &memory).unwrap();
                assert_eq!(memory.peak_bytes() > bytes, !tight);
                assert_eq!(filtered.len, mask.count());
                for (offset, row) in (0..len).filter(|&row| keep(row)).enumerate() {
                    for (index, column) in filtered.columns.iter().enumerate() {
                        let expected = if row % 7 == 0 { Value::Null } else { Value::I64((row + index) as i64) };
                        assert_eq!(column.value(offset).unwrap(), expected);
                    }
                }
                drop(filtered);
                assert_eq!(memory.used_bytes(), 0);
            }
        }
        assert_eq!(source.used_bytes(), 0);
    }

    #[test]
    fn a_filter_view_needs_valid_bounds_and_proportionate_backing() {
        let memory = MemoryBudget::new(1 << 20);
        let array = Arc::new(arrow_array::Int64Array::from_iter_values(0..4096));
        let field = Arc::new(ArrowField::new("v", DataType::Int64, false));
        let column = Column::Arrow { array, field, logical: Some(LogicalType::Scalar(ScalarType::I64)) };
        let batch = ColumnBatch::settled(vec![column], 4096, memory.reserve(1 << 16).unwrap()).unwrap();
        assert!(batch.filter_slice_fits(512..3584, &memory));
        for rows in [0..0, 0..1, 0..4097, 4096..4097] {
            assert!(!batch.filter_slice_fits(rows, &memory));
        }
        drop(batch);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn list_span_charges_include_every_source_and_the_split_reservation() {
        use batch_step::list_span_reservation;
        assert_eq!(list_span_reservation(3, 5, 7, 42), Some(1102));
        assert_eq!(list_span_reservation(1, 0, 0, usize::MAX - 1024), Some(usize::MAX));
        assert_eq!(list_span_reservation(1, 0, 0, usize::MAX - 1023), None);
        assert_eq!(list_span_reservation(0, usize::MAX, 1, 0), None);
        assert_eq!(list_span_reservation(usize::MAX, 1, 1, 0), None);
        assert_eq!(list_span_reservation(1, 1, usize::MAX - 1, 0), None);
    }

    #[test]
    fn cancellation_and_pauses_start_each_block() {
        assert_eq!([0, 1, 1023, 1024, 1025, 2048].map(crate::batch_work_step::check_due), [true, false, false, true, false, true]);
    }

    #[test]
    fn batch_reservations_reject_the_first_unrepresentable_charge() {
        assert_eq!(batch_step::column_batch_capacity_bytes(usize::MAX, 0), Some(256));
        assert_eq!(batch_step::column_batch_capacity_bytes(usize::MAX - 256, 1), Some(usize::MAX));
        assert_eq!(batch_step::column_batch_capacity_bytes(usize::MAX - 255, 1), None);
        assert_eq!(batch_step::column_batch_capacity_bytes(usize::MAX, 2), None);

        assert_eq!(batch_step::result_scratch_bytes(2, 3), Some(4504));
        let cells = (usize::MAX - 4096) / 192;
        let base = 192 * cells + 4096;
        let field = (usize::MAX - base) / 8;
        assert_eq!(batch_step::result_scratch_bytes(cells, field), Some(base + 8 * field));
        assert_eq!(batch_step::result_scratch_bytes(cells, field + 1), None);
        assert_eq!(batch_step::result_scratch_bytes(cells + 1, 0), None);
        assert_eq!(batch_step::result_scratch_bytes(0, usize::MAX), None);
    }

    #[test]
    fn from_rows_and_to_rows_round_trip_without_owned_page() {
        let memory = MemoryBudget::new(1 << 20);
        let rows = vec![
            vec![Value::I64(1), Value::Utf8("a".into())],
            vec![Value::I64(2), Value::Null],
        ];
        let batch = ColumnBatch::from_rows(&rows, &memory).unwrap();
        assert_eq!(batch.len, 2);
        assert_eq!(batch.to_rows(&memory).unwrap(), rows);
        drop(batch);
        assert_eq!(memory.used_bytes(), 0);
    }
}
