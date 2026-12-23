use std::{borrow::Borrow, collections::{BTreeMap, BTreeSet, btree_map::Entry}, ops::Range, sync::Arc};

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, ListArray, NullArray, StructArray, UnionArray,
};
use arrow_schema::{DataType, Field as ArrowField};
use crate::{CellReadCheck, copy_selected_cells, read_execution_value, read_execution_value_as};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use crate::memory::sole_charge;
use rtdb_value::{logical::{ListKind, LogicalType, ScalarType}, error::Result, timestamp::Timestamp, value::Value};

use crate::{
    BatchWork, PackedFloatColumn, PredicateSelection, ProbeRuns, ProbeRunSpans, apply,
    can_interleave_layout, flat, float_vector_kind, invalid, nested_layout,
    pack_float_vectors, readable_numeric_union, scalar_layout, size_error, spans,
};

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
    Apply(apply::ApplySelection),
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
    ApplyOuter(Arc<apply::ApplySpans>),
    RepeatEach(usize),
    RepeatPage(usize),
    JoinProbe(Arc<ProbeRuns>),
    PageSpans(Arc<PageSpans>),
    NullableSpans(Arc<spans::NullableSpans>),
    UnnestParents(Arc<UnnestRows>),
    UnnestGroups(Arc<UnnestRows>),
    UnnestChildren(Arc<UnnestRows>),
}

impl RowExpansion {
    pub fn get(&self, row: usize) -> (usize, usize) {
        match self {
            Self::ApplyOuter(spans) => (0, spans.outer(row)),
            Self::RepeatEach(width) => (0, row / width),
            Self::RepeatPage(width) => (0, row % width),
            Self::JoinProbe(runs) => (0, runs.input_row(row)),
            Self::PageSpans(spans) => spans.position(row),
            Self::NullableSpans(spans) => spans.position(row),
            Self::UnnestParents(runs) => (0, runs.group(runs.group_at(row)).parent),
            Self::UnnestGroups(runs) => (0, runs.group_at(row)),
            Self::UnnestChildren(runs) => {
                let group = runs.group_at(row);
                runs.group(group).child.map_or((0, 0), |(source, start)| {
                    (source, start + (row - runs.group_start(group)))
                })
            }
        }
    }

    pub fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)> {
        let (source, start) = self.get(rows.start);
        match self {
            Self::ApplyOuter(spans) => return spans.outer_range(rows).map(|rows| (0, rows)),
            Self::RepeatEach(1) => {}
            Self::RepeatPage(width) if rows.len() <= width - start => {}
            Self::JoinProbe(runs) if runs.contiguous(&rows) => {}
            Self::PageSpans(spans) if spans.contains(source, rows.end) => {}
            Self::NullableSpans(spans) if spans.contains(source, rows.end) => {}
            Self::UnnestChildren(runs) if source != 0 => {
                let first = runs.group_at(rows.start);
                let last = runs.group_at(rows.end - 1);
                for group in first + 1..=last {
                    let offset = runs.group_start(group) - rows.start;
                    if runs.group(group).child != Some((source, start.checked_add(offset)?)) { return None; }
                }
            }
            _ if rows.len() == 1 => {}
            _ => return None,
        }
        Some((source, start..start.checked_add(rows.len())?))
    }

    fn owner(&self) -> Option<&Arc<MemoryReservation>> {
        match self {
            Self::ApplyOuter(spans) => Some(spans.reservation()),
            Self::PageSpans(spans) => Some(&spans.reservation),
            Self::NullableSpans(spans) => Some(spans.reservation()),
            Self::UnnestParents(runs) | Self::UnnestGroups(runs) | Self::UnnestChildren(runs) => Some(&runs.reservation),
            Self::JoinProbe(runs) => runs.owner(),
            Self::RepeatEach(_) | Self::RepeatPage(_) => None,
        }
    }
}

pub struct PageSpans {
    ends: Vec<usize>,
    reservation: Arc<MemoryReservation>,
}

impl PageSpans {
    pub fn new(ends: Vec<usize>, reservation: Arc<MemoryReservation>) -> Self {
        Self { ends, reservation }
    }

    #[allow(clippy::indexing_slicing, reason = "`partition_point` returns at most the number of pages, so the page before it exists.")]
    fn position(&self, row: usize) -> (usize, usize) {
        let page = self.ends.partition_point(|&end| end <= row);
        let start = page.checked_sub(1).map_or(0, |previous| self.ends[previous]);
        (page, row - start)
    }

    fn contains(&self, page: usize, end: usize) -> bool {
        self.ends.get(page).is_some_and(|&page_end| end <= page_end)
    }
}

struct UnnestGroup {
    end: usize,
    parent: usize,
    child: Option<(usize, usize)>,
    ordinal_start: usize,
}

pub struct UnnestRows {
    groups: Vec<UnnestGroup>,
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
        self.groups.iter().enumerate().map(|(index, group)| UnnestRun {
            parent: group.parent,
            child: group.child,
            ordinal_start: group.ordinal_start,
            len: group.end - self.group_start(index),
        })
    }

    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { groups: Vec::new(), reservation: memory.reserve(256)? })
    }

    pub fn push(&mut self, parent: usize, child: Option<(usize, Range<usize>)>, ordinality: bool,
        memory: &Arc<MemoryBudget>) -> Result<()> {
        if ordinality && child.as_ref().is_some_and(|(_, rows)| i32::try_from(rows.len()).is_err()) {
            return Err(invalid(crate::errors::ORDINALITY_OVERFLOW, "List ordinal exceeds signed32 bits"));
        }
        self.push_run(parent, child, 0, memory)
    }

    fn push_run(&mut self, parent: usize, child: Option<(usize, Range<usize>)>, ordinal_start: usize,
        memory: &Arc<MemoryBudget>) -> Result<()> {
        let count = child.as_ref().map_or(1, |(_, rows)| rows.len());
        let end = self.len().checked_add(count).ok_or_else(size_error)?;
        if self.groups.len() == self.groups.capacity() {
            let capacity = self.groups.capacity().checked_mul(2).ok_or_else(size_error)?.max(1);
            let bytes = capacity.checked_mul(size_of::<UnnestGroup>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            let reservation = memory.reserve(bytes)?;
            self.groups.reserve_exact(capacity - self.groups.len());
            self.reservation = reservation;
        }
        self.groups.push(UnnestGroup { end, parent, child: child.map(|(source, rows)| (source, rows.start)), ordinal_start });
        Ok(())
    }

    pub fn len(&self) -> usize { self.groups.last().map_or(0, |group| group.end) }

    pub fn group_count(&self) -> usize { self.groups.len() }

    fn group_at(&self, row: usize) -> usize { self.groups.partition_point(|group| group.end <= row) }

    #[allow(clippy::indexing_slicing, reason = "The runs cover each row that a selection reads, and a row past them must not read as null.")]
    fn group(&self, group: usize) -> &UnnestGroup { &self.groups[group] }

    fn group_start(&self, group: usize) -> usize {
        group.checked_sub(1).map_or(0, |prev| self.group(prev).end)
    }

    pub fn candidate_window(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let first_group = self.group_at(rows.start);
        let mut window = Self::new(memory)?;
        let mut group_start = self.group_start(first_group);
        for group in self.groups.iter().skip(first_group) {
            let start = rows.start.max(group_start) - group_start;
            let end = rows.end.min(group.end) - group_start;
            let (source, child_start) = group.child.ok_or_else(|| invalid(crate::errors::COLUMN_LIST, "Candidate runs contain real list elements"))?;
            window.push_run(group.parent, Some((source, child_start + start..child_start + end)),
                group.ordinal_start + start, memory)?;
            if group.end >= rows.end { break; }
            group_start = group.end;
        }
        Ok(Arc::new(window))
    }

    pub fn fill_unmatched_until(&mut self, end: usize, context: &dyn BatchWork) -> Result<()> {
        let start = self.groups.last().map_or(0, |last| last.parent + 1);
        for parent in start..end {
            context.check_cancelled_at(parent)?;
            self.push_run(parent, None, 0, context.memory())?;
        }
        Ok(())
    }

    pub fn append_survivors(&mut self, candidates: &Self, selection: &PredicateSelection,
        context: &dyn BatchWork) -> Result<()> {
        let mut selected = selection.mask().values().set_slices().peekable();
        for (index, group) in candidates.groups.iter().enumerate() {
            let group_start = candidates.group_start(index);
            loop {
                let Some(&(start, end)) = selected.peek() else { return Ok(()); };
                if start >= group.end { break; }
                let start = start.max(group_start) - group_start;
                let stop = end.min(group.end) - group_start;
                let (source, child_start) = group.child.ok_or_else(|| invalid(crate::errors::COLUMN_LIST, "Candidate runs contain real list elements"))?;
                self.fill_unmatched_until(group.parent, context)?;
                self.push_surviving_run(group.parent, source, child_start + start..child_start + stop,
                    group.ordinal_start + start, context.memory())?;
                if end > group.end { break; }
                let _ = selected.next();
            }
        }
        Ok(())
    }

    fn push_surviving_run(&mut self, parent: usize, source: usize, child: Range<usize>, ordinal_start: usize,
        memory: &Arc<MemoryBudget>) -> Result<()> {
        let previous_len = self.len() - self.group_start(self.groups.len().saturating_sub(1));
        if let Some(previous) = self.groups.last_mut()
            && previous.parent == parent
            && previous.child.is_some_and(|(previous_source, start)| previous_source == source && start + previous_len == child.start)
            && previous.ordinal_start + previous_len == ordinal_start
        {
            previous.end = previous.end.checked_add(child.len()).ok_or_else(size_error)?;
            return Ok(());
        }
        self.push_run(parent, Some((source, child)), ordinal_start, memory)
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
            Self::Span(rows) => (row < rows.len()).then(|| (0, rows.start + row)),
            Self::Apply(selection) => selection.get(row),
            Self::Expanded { expansion, rows, input } => {
                if row >= rows.len() { return None; }
                let cell = expansion.get(rows.start + row);
                input.as_ref().map_or(Some(cell), |input| input.rows.get(cell.1))
            }
        }
    }

    #[allow(clippy::expect_used, reason = "An expansion covers every row of its selection, and a missing row must not shorten the column.")]
    pub fn iter(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let probe = self.join_probe_rows(0..self.len());
        let (picks, span, expanded, apply, window) = match self {
            Self::Picks(cells) => (cells.as_slice(), 0..0, 0..0, None, None),
            Self::Span(rows) => (&[][..], rows.clone(), 0..0, None, None),
            Self::Expanded { expansion: RowExpansion::NullableSpans(spans), rows, input: None } => {
                (&[][..], 0..0, 0..0, None, Some((spans, rows)))
            }
            Self::Expanded { expansion: RowExpansion::JoinProbe(_), .. } => (&[][..], 0..0, 0..0, None, None),
            Self::Expanded { rows, .. } => (&[][..], 0..0, 0..rows.len(), None, None),
            Self::Apply(selection) => (&[][..], 0..0, 0..0, Some(selection), None),
        };
        probe.into_iter().flatten().map(|cell| cell.expect("The expansion covers the selection"))
            .chain(picks.iter().copied())
            .chain(span.map(|row| (0, row)))
            .chain(expanded.map(|row| self.get(row).expect("The expansion covers the selection")))
            .chain(apply.into_iter().flat_map(|selection| selection.iter()))
            .chain(window.into_iter().flat_map(|(spans, rows)| spans.iter(rows.clone())))
    }

    fn join_probe_rows(&self, rows: Range<usize>) -> Option<JoinProbeRows<'_>> {
        let Self::Expanded { expansion: RowExpansion::JoinProbe(runs), rows: span, input } = self else {
            return None;
        };
        Some(JoinProbeRows {
            spans: runs.spans(span.start + rows.start..span.start + rows.end),
            input: input.as_deref(),
            current: std::iter::repeat_n(None, 0),
        })
    }

    #[allow(clippy::indexing_slicing, reason = "Callers slice within the rows of the page, and a shorter column would misplace the rows after it.")]
    pub fn slice(&self, rows: Range<usize>) -> Self {
        match self {
            Self::Picks(cells) => Self::Picks(Arc::new(cells[rows].to_vec())),
            Self::Span(span) => Self::Span(span.start + rows.start..span.start + rows.end),
            Self::Apply(selection) => Self::Apply(selection.slice(rows)),
            Self::Expanded { expansion, rows: span, input } => Self::Expanded {
                expansion: expansion.clone(), rows: span.start + rows.start..span.start + rows.end, input: input.clone(),
            },
        }
    }

    pub fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)> {
        if rows.is_empty() || rows.end > self.len() { return None; }
        match self {
            Self::Span(span) => Some((0, span.start + rows.start..span.start + rows.end)),
            Self::Picks(cells) => {
                let cells = cells.get(rows)?;
                let &(source, start) = cells.first()?;
                let end = start.checked_add(cells.len())?;
                cells.iter().copied().eq((start..end).map(|row| (source, row))).then_some((source, start..end))
            }
            Self::Apply(selection) => selection.contiguous(rows),
            Self::Expanded { expansion, rows: span, input } => {
                let (source, rows) = expansion.contiguous(span.start + rows.start..span.start + rows.end)?;
                match input { Some(input) => input.rows.contiguous(rows), None => Some((source, rows)) }
            }
        }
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

    #[allow(clippy::expect_used, reason = "A filter has one bit for each row of its page, and dropping a selected row would misplace the others.")]
    fn select(self, selection: &PredicateSelection, span: Option<&Range<usize>>) -> Self {
        let cells = if let Some(rows) = span {
            self.cells.slice(rows.clone())
        } else {
            let mut cells = Vec::with_capacity(selection.count());
            cells.extend(selection.mask().values().set_indices().map(|row| {
                self.cells.get(row).expect("The column covers the selection")
            }));
            SelectedRows::Picks(Arc::new(cells))
        };
        Self { sources: self.sources, cells }
    }

    pub fn fragment_boundaries(&self, boundaries: &mut [bool]) {
        if self.sources.len() <= 1 || matches!(&self.cells, SelectedRows::Span(_)) { return; }
        let layout = |source: usize| self.vector(source).map(|(_, field, logical, _)| (field, logical));
        let mut cells = self.cells.iter().map(|(source, _)| source);
        let Some(mut left) = cells.next() else { return; };
        for (boundary, right) in boundaries.iter_mut().skip(1).zip(cells) {
            if !*boundary && left != right && layout(left) != layout(right) {
                *boundary = true;
            }
            left = right;
        }
    }

    pub fn list_values(&self, name: &str, memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<ArrowField>, Arc<MemoryReservation>)> {
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::UnionFields;

        type Leg = (ArrayRef, Arc<ArrowField>, Arc<MemoryReservation>);

        fn union(name: &str, mut legs: Vec<Leg>, memory: &Arc<MemoryBudget>) -> Result<Leg> {
            if legs.len() == 1 && let Some(leg) = legs.pop() { return Ok(leg); }
            let rows = legs.iter().try_fold(0usize, |rows, (array, _, _)| rows.checked_add(array.len()).ok_or_else(size_error))?;
            let metadata = legs.iter().try_fold(rows.checked_mul(16).ok_or_else(size_error)?, |bytes, (_, field, _)| {
                bytes.checked_add(field.size().checked_mul(4).ok_or_else(size_error)?).ok_or_else(size_error)
            })?;
            let mut reservation = memory.reserve(metadata.checked_add(4096).ok_or_else(size_error)?)?;
            let mut tags = Vec::with_capacity(rows);
            let mut offsets = Vec::with_capacity(rows);
            let mut fields = Vec::with_capacity(legs.len());
            let mut children = Vec::with_capacity(legs.len());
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
            let field = Arc::new(ArrowField::new(name, array.data_type().clone(), array.is_nullable()));
            let retained = array.get_array_memory_size().checked_add(field.size()).ok_or_else(size_error)?;
            let lease = sole_charge(&mut reservation)?;
            for (_, _, charge) in &mut legs {
                lease.absorb(sole_charge(charge)?)?;
            }
            if retained > lease.bytes() { lease.grow_to(retained)?; } else { lease.shrink_to(retained)?; }
            Ok((array, field, reservation))
        }

        let _inventory = memory.reserve(self.cells.len().checked_mul(96).ok_or_else(size_error)?)?;
        let mut boundaries = vec![false; self.cells.len()];
        self.fragment_boundaries(&mut boundaries);
        let ends = boundaries.into_iter().enumerate().filter_map(|(index, boundary)| boundary.then_some(index))
            .chain(std::iter::once(self.cells.len()));
        let mut legs = Vec::new();
        let mut start = 0;
        for end in ends {
            let ((array, field, _), charge) = self.fragment_vector(start..end, memory)?;
            let logical = crate::from_field(&field)?;
            let leg = if !logical.is_unencoded() {
                let unencoded = logical.unencoded();
                let target = crate::to_field(field.name(), &unencoded)?;
                let bound = crate::arrow_relayout_bound(array.as_ref(), &field, &target)?;
                let _relayout = memory.reserve(bound)?;
                let (field, array) = crate::relayout_arrow_column(array, &field, &target)?;
                let retained = memory.reserve(array.get_array_memory_size().checked_add(field.size()).ok_or_else(size_error)?)?;
                (array, Arc::new(field), retained)
            } else {
                (array, field, charge)
            };
            legs.push(leg);
            start = end;
        }
        const FAN_OUT: usize = 128;
        while legs.len() > FAN_OUT {
            let mut children = legs.into_iter();
            legs = Vec::new();
            while children.len() != 0 {
                legs.push(union(name, children.by_ref().take(FAN_OUT).collect(), memory)?);
            }
        }
        union(name, legs, memory)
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
        let layout = |source: usize| self.vector(source).map(|(_, field, logical, _)| (field, logical));
        let mut probe = self.cells.join_probe_rows(rows.clone());
        let cells = rows.clone().map(move |row| {
            match &mut probe {
                Some(probe) => probe.next().flatten(),
                None => self.cells.get(row),
            }.expect("A fragment has this row")
        });
        if let Some((first, _)) = cells.clone().next()
            && cells.clone().any(|(source, _)| layout(source) != layout(first)) {
            return Ok(None);
        }
        let first = cells.clone().next().and_then(|(source, _)| self.vector(source));
        let Some((_, field, logical, _)) = first else {
            let name = self.sources.iter().flatten().next().map_or("", |(_, field, ..)| field.name());
            let array = Arc::new(arrow_array::NullArray::new(rows.len())) as ArrayRef;
            let field = Arc::new(ArrowField::new(name, DataType::Null, true));
            let reservation = memory.reserve(array.get_array_memory_size())?;
            return Ok(Some(((array, field, Some(LogicalType::Null)), reservation)));
        };

        let sources = self.sources.len().min(cells.len());
        let base = sources.checked_mul(64)
            .and_then(|bytes| field.size().checked_mul(8).and_then(|schema| bytes.checked_add(schema)))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let bound = cells.clone().try_fold(base, |bytes, (source, row)| {
            let (array, field, ..) = self.vector(source).ok_or_else(|| invalid(crate::errors::FRAGMENT_LAYOUT, "Fragment rows differ in layout"))?;
            crate::estimate_copy_cell_bytes(field, array.as_ref(), row)?.checked_mul(4)
                .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
        })?;
        let mut reservation = memory.reserve(bound)?;
        let mut inputs = Vec::with_capacity(sources);
        let mut positions = BTreeMap::new();
        let mut picks = Vec::with_capacity(cells.len());
        for (source, row) in cells {
            let position = match positions.entry(source) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => {
                    let (array, ..) = self.vector(source).ok_or_else(|| invalid(crate::errors::FRAGMENT_LAYOUT, "Fragment rows differ in layout"))?;
                    inputs.push(array.as_ref());
                    *entry.insert(inputs.len() - 1)
                }
            };
            picks.push((position, row));
        }
        let output = copy_selected_cells(&inputs, &picks)?;
        let lease = sole_charge(&mut reservation)?;
        lease.shrink_to(output.get_array_memory_size())?;
        Ok(Some(((output, Arc::clone(field), logical.clone()), reservation)))
    }

    pub fn null_test(&self, is_null: bool) -> Option<Vec<Option<bool>>> {
        if !self.sources.iter().flatten().all(|(_, field, logical, _)| logical.as_ref().is_some_and(|ty| stable_read_layout(ty, field))) {
            return None;
        }
        self.arrow_cells().map(|cell| {
            let null = match cell {
                Some((array, field, _, row)) => arrow_cell_is_null(field, array, row)?,
                None => true,
            };
            Some(Some(null == is_null))
        }).collect()
    }
}

pub fn arrow_cell_is_null(field: &ArrowField, array: &dyn Array, row: usize) -> Option<bool> {
    match field.data_type() {
        DataType::Null => field.is_nullable().then_some(true),
        DataType::Union(fields, arrow_schema::UnionMode::Dense) => {
            let union = array.as_any().downcast_ref::<UnionArray>()?;
            let id = union.type_id(row);
            let child = fields.iter().find_map(|(tag, field)| (tag == id).then_some(field))?;
            arrow_cell_is_null(child, union.child(id).as_ref(), union.value_offset(row))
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
    pub fn borrow_plain_arrow(array: &ArrayRef, field: &Arc<ArrowField>) -> Self {
        let logical = match field.data_type() {
            DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary
            | DataType::Date32 | DataType::Timestamp(_, _) | DataType::Null if field.metadata().is_empty() => {
                crate::from_field(field).ok().filter(|ty| *ty != LogicalType::Nothing)
            }
            _ => None,
        };
        Self::Arrow { array: Arc::clone(array), field: Arc::clone(field), logical }
    }

    pub fn funded_arrow_cell<'a>(&'a self, row: usize, owner: &'a Arc<MemoryReservation>)
        -> Option<Option<FundedArrowCell<'a>>> {
        match self {
            Self::Arrow { array, field, logical } => Some(Some(FundedArrowCell { array, field, logical: logical.as_ref(), owner, row })),
            Self::Selected(column) => Some(column.source(row).ok()?.map(|((array, field, logical, custody), row)| {
                FundedArrowCell { array, field, logical: logical.as_ref(), owner: custody.as_ref().unwrap_or(owner), row }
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
            Self::Selected(column) => {
                let cells = match &column.cells {
                    SelectedRows::Picks(cells) => cells.capacity().checked_mul(std::mem::size_of::<(usize, usize)>()).ok_or_else(size_error)?,
                    SelectedRows::Span(_) | SelectedRows::Expanded { .. } => 0,
                    SelectedRows::Apply(selection) => selection.retained_bytes()?,
                };
                let sources = column.sources.capacity().checked_mul(std::mem::size_of::<Option<StoredVector>>()).ok_or_else(size_error)?;
                let base = cells.checked_add(sources).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
                column.sources.iter().flatten().try_fold(base, |bytes, (array, _, logical, owner)| {
                    let owned = if owner.is_none() { array.get_array_memory_size() } else { 0 };
                    let metadata = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
                    bytes.checked_add(owned).and_then(|bytes| bytes.checked_add(metadata)).ok_or_else(size_error)
                })
            }
        }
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
        let bytes = width.checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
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
        if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
        self.append_funded_column(column, reservation, memory)
    }

    pub fn append_funded_column(&mut self, column: Column, reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let old_columns = self.columns.len().checked_mul(size_of::<Column>()).ok_or_else(size_error)?;
        let old_leases = self.appended.len().checked_mul(size_of::<Arc<MemoryReservation>>()).ok_or_else(size_error)?;
        let _scratch = memory.reserve(old_columns.checked_add(old_leases).ok_or_else(size_error)?)?;
        self.columns.reserve_exact(1);
        self.appended.reserve_exact(1);
        self.columns.push(column);
        self.appended.push(reservation);
        Ok(())
    }

    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.reservation }

    pub fn remove_column(&mut self, position: usize) -> (Column, Option<Arc<MemoryReservation>>) {
        let appended = position.checked_sub(self.columns.len() - self.appended.len());
        (self.columns.remove(position), appended.map(|index| self.appended.remove(index)))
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
        let offset = self.columns.len() - self.appended.len();
        position.checked_sub(offset).map_or(&self.reservation, |position| &self.appended[position])
    }

    pub fn sharing(columns: Vec<Column>, len: usize, reservation: Arc<MemoryReservation>) -> Self {
        Self { columns, len, reservation, appended: Vec::new() }
    }

    /// A page of columns allocated under `reservation`, whose charge becomes exactly what they retain.
    pub fn settled(columns: Vec<Column>, len: usize, mut reservation: Arc<MemoryReservation>) -> Result<Self> {
        let base = columns.capacity().checked_mul(std::mem::size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let bytes = columns.iter().try_fold(base, |bytes, column| bytes.checked_add(column.retained_bytes()?).ok_or_else(size_error))?;
        let lease = Arc::get_mut(&mut reservation).ok_or_else(|| invalid(crate::errors::COLUMN_SIZE, "A column page's charge is shared"))?;
        if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
        Ok(Self { columns, len, reservation, appended: Vec::new() })
    }
    pub fn try_clone(&self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let width = self.columns.len();
        let base = width.checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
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
        let mut checks = Vec::<BatchReadCheck<'_>>::new();
        let mut scratch = None;
        for column in &self.columns {
            let check = match column {
                Column::Arrow { array, field, logical } => {
                    let check = admit_cell_read(field, array.as_ref(), logical.as_ref(), 0, context.memory())?;
                    if array.len() >= self.len && !check.requires_cell_validation() { continue; }
                    BatchReadCheck::Arrow { array: array.as_ref(), check }
                }
                Column::Selected(column) => {
                    let bytes = column.sources.len().checked_mul(size_of::<Option<CellReadCheck<'_>>>()).ok_or_else(size_error)?;
                    let reservation = context.memory().reserve(bytes)?;
                    let mut check = BatchReadCheck::Selected {
                        column, probe: column.cells.join_probe_rows(0..column.cells.len()),
                        checks: std::iter::repeat_with(|| None).take(column.sources.len()).collect(), _reservation: reservation,
                    };
                    check.validate(0, context.memory())?;
                    check
                }
            };
            if scratch.is_none() {
                let bytes = self.columns.len().checked_mul(size_of::<BatchReadCheck<'_>>()).ok_or_else(size_error)?;
                scratch = Some(context.memory().reserve(bytes)?);
                checks.reserve_exact(self.columns.len());
            }
            checks.push(check);
        }
        if checks.is_empty() { return Ok(()); }
        for row in 1..self.len {
            context.check_cancelled_at(row)?;
            for check in &mut checks { check.validate(row, context.memory())?; }
        }
        Ok(())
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
        let mut metadata = batch
            .num_columns()
            .checked_mul(std::mem::size_of::<Column>() + std::mem::size_of::<Arc<MemoryReservation>>())
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(size_error)?;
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
        let mut appended = Vec::with_capacity(batch.num_columns());
        for column in batch.columns() {
            let charge = if column.owners().is_empty() {
                Arc::clone(&reservation)
            } else {
                column.retain_backing(memory, 0)?
            };
            appended.push(charge);
        }
        Ok(Self { columns, len: batch.num_rows(), reservation, appended })
    }

    /// Builds a batch from rows of values, packing each column into Arrow and charging it to `memory`.
    pub fn from_rows(rows: &[Vec<Value>], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let width = rows.first().map_or(0, Vec::len);
        let bound = width
            .checked_mul(std::mem::size_of::<Column>() + std::mem::size_of::<Arc<MemoryReservation>>())
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(size_error)?;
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
        let bytes = width
            .checked_mul(std::mem::size_of::<Column>() + 512)
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
        Self::settled((0..width).map(|_| Column::empty()).collect(), 0, reservation)
    }

    /// Materialises every row into `Vec<Vec<Value>>`, charging the scratch allocation to `memory`.
    pub fn to_rows(&self, memory: &Arc<MemoryBudget>) -> Result<Vec<Vec<Value>>> {
        let mut bound = self.len.checked_mul(std::mem::size_of::<Vec<Value>>())
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(size_error)?;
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
    Arrow { array: &'a dyn Array, check: CellReadCheck<'a> },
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
            Self::Arrow { array, check } => check.validate(*array, row),
            Self::Selected { column, probe, checks, .. } => {
                let column = *column;
                let cell = match probe {
                    Some(probe) => probe.next().flatten(),
                    None => column.cells.get(row),
                };
                let Some((source, offset)) = cell else { return Ok(()); };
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

pub fn distinct_charges<'a>(leases: impl IntoIterator<Item = &'a Arc<MemoryReservation>>, memory: &Arc<MemoryBudget>) -> Result<usize> {
    fn count(lease: &Arc<MemoryReservation>, seen: &mut BTreeSet<*const MemoryReservation>, scratch: &mut MemoryReservation) -> Result<usize> {
        let pointer = Arc::as_ptr(lease);
        if seen.contains(&pointer) { return Ok(0); }
        let bytes = seen.len().checked_add(1).and_then(|count| count.checked_mul(64)).ok_or_else(size_error)?;
        scratch.grow_to(bytes)?;
        seen.insert(pointer);
        lease.backing().iter().try_fold(lease.bytes(), |bytes, source| {
            bytes.checked_add(count(source, seen, scratch)?).ok_or_else(size_error)
        })
    }

    let mut leases = leases.into_iter().peekable();
    let Some(first) = leases.next() else { return Ok(0); };
    if first.backing().is_empty() && leases.peek().is_none() { return Ok(first.bytes()); }
    let mut seen = BTreeSet::new();
    let mut scratch = memory.reserve(0)?;
    let scratch = sole_charge(&mut scratch)?;
    let first = count(first, &mut seen, scratch)?;
    leases.try_fold(first, |bytes, lease| bytes.checked_add(count(lease, &mut seen, scratch)?).ok_or_else(size_error))
}

fn row_error() -> rtdb_value::error::Anomaly { invalid(crate::errors::COLUMN_ROW, "Column row is outside its page") }

pub fn expansion_source(array: &ArrayRef, field: &Arc<ArrowField>, logical: &Option<LogicalType>, owner: &Arc<MemoryReservation>) -> Option<StoredVector> {
    let absent = array.data_type() == &DataType::Null && field.is_nullable() && logical.as_ref() != Some(&LogicalType::Nothing);
    (!absent).then(|| (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner))))
}

pub fn expanded_column(column: &Column, owner: &Arc<MemoryReservation>, expansion: &RowExpansion, rows: usize, memory: &Arc<MemoryBudget>)
    -> Result<(Column, Arc<MemoryReservation>)> {
    let (sources, input, charge) = match column {
        Column::Arrow { array, field, logical } => {
            let bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?.checked_add(512).ok_or_else(size_error)?;
            let charge = memory.reserve(bytes)?;
            (Arc::new(vec![expansion_source(array, field, logical, owner)]), None, charge)
        }
        Column::Selected(selected) => {
            let unfunded = selected.sources.iter().flatten().any(|(_, _, _, owner)| owner.is_none());
            let bytes = if unfunded {
                let base = selected.sources.len().checked_mul(size_of::<Option<StoredVector>>())
                    .and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
                selected.sources.iter().flatten().try_fold(base, |bytes, (_, _, logical, _)| {
                    bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?).ok_or_else(size_error)
                })?
            } else { 512 };
            let charge = memory.reserve(bytes)?;
            let sources = if unfunded {
                Arc::new(selected.sources.iter().map(|source| source.as_ref().map(|(array, field, logical, custody)| {
                    (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(custody.as_ref().unwrap_or(owner))))
                })).collect())
            } else {
                Arc::clone(&selected.sources)
            };
            let input = Arc::new(ExpansionInput { rows: selected.cells.clone(), owner: Arc::clone(owner) });
            (sources, Some(input), charge)
        }
    };
    let cells = SelectedRows::Expanded { expansion: expansion.clone(), rows: 0..rows, input };
    Ok((Column::Selected(SelectedColumn { sources, cells }), charge))
}

pub fn ordinal_column(len: usize, start: i64, name: &str, context: &dyn BatchWork)
    -> Result<(Column, Arc<MemoryReservation>)> {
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
    let logical = Some(LogicalType::Scalar(rtdb_value::logical::ScalarType::I64));
    Ok((Column::Arrow { array, field, logical }, reservation))
}

pub fn gather_column_rows<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: &[(usize, usize)], position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    gather_column_rows_iter(source, rows.iter().copied(), position, memory)
}

pub fn gather_column_rows_iter<'a>(
    source: impl Fn(usize) -> &'a ColumnBatch, rows: impl ExactSizeIterator<Item = (usize, usize)> + Clone,
    position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let count = rows.len();
    gather_column_cells(source, rows.map(Some), count, position, false, memory)
}

pub async fn retain_list_spans<F: std::future::Future<Output = Result<()>>>(
    pages: &[ColumnBatch], memory: &Arc<MemoryBudget>, pause: impl Fn() -> F,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some([Column::Arrow { field, logical, .. }]) = pages.first().map(|page| page.columns.as_slice()) else { return Ok(None); };
    let span_bytes = pages.len().checked_mul(size_of::<usize>())
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let source_bytes = size_of::<Option<StoredVector>>().checked_add(logical_bytes)
        .and_then(|bytes| bytes.checked_mul(pages.len()))
        .and_then(|bytes| bytes.checked_add(1024)).ok_or_else(size_error)?;
    let bound = span_bytes.checked_add(source_bytes).ok_or_else(size_error)?;
    let Some(mut charge) = memory.try_reserve(bound) else { return Ok(None) };
    let reservation = sole_charge(&mut charge)?.split_off(span_bytes)?;
    let mut ends = Vec::with_capacity(pages.len());
    let mut sources = Vec::with_capacity(pages.len());
    let mut end = 0usize;
    for (index, page) in pages.iter().enumerate() {
        if index % 1024 == 0 {
            pause().await?;
        }
        let [Column::Arrow { array, field: other, logical: other_type }] = page.columns.as_slice() else { return Ok(None); };
        if other != field || other_type != logical || array.data_type() != field.data_type() || array.len() != page.len {
            return Ok(None);
        }
        end = end.checked_add(page.len).ok_or_else(size_error)?;
        ends.push(end);
        sources.push(expansion_source(array, other, other_type, page.column_reservation(0)));
    }
    let expansion = RowExpansion::PageSpans(Arc::new(PageSpans { ends, reservation }));
    let cells = SelectedRows::Expanded { expansion, rows: 0..end, input: None };
    Ok(Some((Column::Selected(SelectedColumn { sources: Arc::new(sources), cells }), charge)))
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
    if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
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
        let (column, mut charge) = match &probe {
            Some((batch, expansion)) => {
                expanded_column(batch.column_at(position)?, batch.column_reservation(position), expansion, count, &memory)?
            }
            None => {
                let charge = memory.reserve(512)?;
                let cells = SelectedRows::Span(0..count);
                let sources = Arc::new(vec![None]);
                (Column::Selected(SelectedColumn { sources, cells }), charge)
            },
        };
        let bytes = column.retained_bytes()?;
        let charge = sole_charge(&mut charge)?;
        if bytes <= charge.bytes() { charge.shrink_to(bytes)?; } else { charge.grow_to(bytes)?; }
        lease.absorb(charge)?;
        columns.push(column);
    }
    Ok(())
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

pub fn take_arrow_rows<'a>(
    rows: impl Iterator<Item = Option<(&'a Column, &'a Arc<MemoryReservation>, usize)>>, count: usize,
    retain_sources: bool, memory: &Arc<MemoryBudget>, context: Option<&dyn BatchWork>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let base = count.checked_mul(std::mem::size_of::<(usize, usize)>())
        .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
    let mut scratch = memory.reserve(base)?;
    let lease = sole_charge(&mut scratch)?;
    let mut sources = Vec::new();
    let mut positions = BTreeMap::new();
    let mut cells = Vec::with_capacity(count);
    let mut keep_selection = retain_sources;
    let mut name = "";
    let mut missing = None;
    for (row, cell) in rows.enumerate() {
        if let Some(context) = context { context.check_cancelled_at(row)?; }
        let Some((column, reservation, row)) = cell else {
            let index = *missing.get_or_insert_with(|| {
                let index = sources.len();
                sources.push(None);
                index
            });
            cells.push((index, 0));
            continue;
        };
        let (source, offset, vector, custody) = match column {
            Column::Arrow { array, field, logical } => {
                name = field.name();
                let null = array.data_type() == &DataType::Null;
                let absent = null && field.is_nullable() && logical.as_ref() != Some(&LogicalType::Nothing);
                keep_selection |= nested_layout(array.data_type()) || (null && !absent);
                if array.is_null(row) && matches!(array.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary) {
                    keep_selection |= flat_copy_bytes(field, array.as_ref(), row)? != 0;
                }
                let vector = (!absent).then_some((array, field, logical));
                (0, row, vector, Some(reservation))
            }
            Column::Selected(column) => {
                keep_selection = true;
                let (source, offset) = column.cells.get(row).ok_or_else(row_error)?;
                let stored = column.vector(source);
                let vector = stored.map(|(array, field, logical, _)| (array, field, logical));
                if let Some((_, field, _)) = vector { name = field.name(); }
                (source, offset, vector, stored.map(|(_, _, _, owner)| owner.as_ref().unwrap_or(reservation)))
            }
        };
        let key = (std::ptr::from_ref(column), source);
        let input = if let Some(&input) = positions.get(&key) {
            input
        } else {
            let mut bytes = lease.bytes().checked_add(384).ok_or_else(size_error)?;
            if let Some((_, field, logical)) = vector {
                let schema = field.size().checked_mul(8).ok_or_else(size_error)?;
                let logical_size = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
                bytes = bytes.checked_add(schema).and_then(|bytes| bytes.checked_add(logical_size)).ok_or_else(size_error)?;
            }
            lease.grow_to(bytes)?;
            let input = sources.len();
            sources.push(vector.map(|(array, field, logical)| (Arc::clone(array), Arc::clone(field), logical.clone(), custody.cloned())));
            positions.insert(key, input);
            input
        };
        cells.push((input, offset));
    }
    let cells = Arc::new(cells);
    let has_missing_fixed_binary = sources.iter().any(Option::is_none) && sources.iter().flatten()
        .any(|(array, ..)| matches!(array.data_type(), DataType::FixedSizeBinary(_)));
    let column = if keep_selection || has_missing_fixed_binary {
        Column::Selected(SelectedColumn::new(sources, cells))
    } else {
        let base = cells.len().checked_mul(64).and_then(|bytes| lease.bytes().checked_add(bytes)).ok_or_else(size_error)?;
        let bound = cells.iter().try_fold(base, |bound, &(source, row)| {
            let Some((array, field, ..)) = sources.get(source).ok_or_else(row_error)? else { return Ok(bound) };
            flat_copy_bytes(field, array.as_ref(), row)?.checked_mul(4)
                .and_then(|bytes| bound.checked_add(bytes)).ok_or_else(size_error)
        })?;
        lease.grow_to(bound)?;
        gather_cells(sources, &cells, name)?
    };
    Ok((column, scratch))
}

pub fn flat_copy_bytes(field: &ArrowField, array: &dyn Array, row: usize) -> Result<usize> {
    use arrow_array::cast::AsArray;
    Ok(match array.data_type() {
        DataType::Boolean => 1,
        DataType::Utf8 => array.as_string::<i32>().value(row).len(),
        DataType::Binary => array.as_binary::<i32>().value(row).len(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).len(),
        DataType::LargeBinary => array.as_binary::<i64>().value(row).len(),
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| size_error())?,
        ty => match ty.primitive_width() {
            Some(width) => width,
            None => crate::estimate_copy_cell_bytes(field, array, row)?,
        },
    })
}

/// A temporal column as microsecond UTC timestamps; an upper bound at the end of time reads as null.
pub fn times(name: &str, times: impl Iterator<Item = Timestamp>, upper: bool) -> Column {
    let array = arrow_array::TimestampMicrosecondArray::from_iter(times.map(|time| (!(upper && time == Timestamp::MAX)).then_some(time.0))).with_timezone("UTC");
    let logical = LogicalType::Scalar(rtdb_value::logical::ScalarType::Timestamp { unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()) });
    Column::Arrow { array: Arc::new(array), field: Arc::new(ArrowField::new(name, DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), upper)),
        logical: Some(if upper { logical.maybe() } else { logical }) }
}

pub fn gather_cells(children: Vec<Option<StoredVector>>, cells: &Arc<Vec<(usize, usize)>>, name: &str) -> Result<Column> {
    let Some((_, field, logical, _)) = children.iter().flatten().next().cloned() else {
        return Ok(Column::Arrow {
            array: Arc::new(arrow_array::NullArray::new(cells.len())),
            field: Arc::new(ArrowField::new(name, DataType::Null, true)),
            logical: Some(LogicalType::Null),
        });
    };
    let uniform = children.iter().all(|child| child.as_ref().is_some_and(|(_, other, other_logical, _)| other == &field && other_logical == &logical));
    if uniform {
        let arrays: Vec<&dyn Array> = children.iter().flatten().map(|(array, ..)| array.as_ref()).collect();
        let flat_layout = flat(field.data_type());
        if flat_layout || arrays.iter().all(|array| can_interleave_layout(*array, false)) {
            match crate::interleave(&arrays, cells) {
                Ok(array) => return Ok(Column::Arrow { array, field, logical }),
                Err(error) if flat_layout => return Err(error),
                Err(_) => {}
            }
        }
    }
    if !uniform {
        if let Some(column) = joined_nullable(&children, cells, &field, &logical)? { return Ok(column); }
        if let Some(column) = joined_union(&children, cells, name)? { return Ok(column); }
    }
    Ok(Column::Selected(SelectedColumn::new(children, Arc::clone(cells))))
}

pub(crate) fn joined_nullable(children: &[Option<StoredVector>], cells: &[(usize, usize)],
    field: &ArrowField, logical: &Option<LogicalType>) -> Result<Option<Column>> {
    let Some(logical) = logical else { return Ok(None) };
    if matches!(field.data_type(), DataType::Union(..)) { return Ok(None); }
    let nullable = logical.clone().maybe();
    for (array, other_field, other_logical, _) in children.iter().flatten() {
        if other_field.data_type() != field.data_type() || other_field.metadata() != field.metadata()
            || other_logical.as_ref().is_none_or(|other| other.clone().maybe() != nullable)
            || !can_interleave_layout(array.as_ref(), false) {
            return Ok(None);
        }
    }
    let selected: Vec<_> = cells.iter().map(|&(source, row)| {
        let child = children.get(source).ok_or_else(row_error)?;
        Ok(if child.is_some() { (source, row) } else { (children.len(), 0) })
    }).collect::<Result<_>>()?;
    let nulls = arrow_array::new_null_array(field.data_type(), usize::from(children.iter().any(Option::is_none)));
    let arrays: Vec<_> = children.iter().map(|child| child.as_ref().map_or(nulls.as_ref(), |(array, ..)| array.as_ref()))
        .chain(std::iter::once(nulls.as_ref())).collect();
    match crate::interleave(&arrays, &selected) {
        Ok(array) => Ok(Some(Column::Arrow { array, field: Arc::new(field.clone().with_nullable(true)), logical: Some(nullable) })),
        Err(error) if flat(field.data_type()) => Err(error),
        Err(_) => Ok(None),
    }
}

#[allow(clippy::indexing_slicing, reason = "The leg tables span the greatest leg id, and each cell names one of the children.")]
pub(crate) fn joined_union(children: &[Option<StoredVector>], cells: &[(usize, usize)], name: &str) -> Result<Option<Column>> {
    enum Layout<'a> { Missing, Scalar(i8, &'a dyn Array), Union(&'a UnionArray, Vec<Option<i8>>) }
    let mut logicals = Vec::with_capacity(children.len());
    for child in children {
        match child {
            None => logicals.push(&LogicalType::Null),
            Some((_, field, Some(logical), _)) if flat(field.data_type()) => logicals.push(logical),
            _ => return Ok(None),
        }
    }
    let logical = LogicalType::join_all(logicals.iter().copied());
    let target = crate::to_field(name, &logical)?;
    let DataType::Union(legs, arrow_schema::UnionMode::Dense) = target.data_type() else { return Ok(None) };
    let leg_of = |field: &ArrowField| {
        let mut found = legs.iter().filter(|(_, leg)| leg.data_type() == field.data_type() && leg.metadata() == field.metadata());
        let (id, _) = found.next()?;
        found.next().is_none().then_some(id)
    };
    let null_leg = legs.iter().find(|(_, leg)| leg.data_type() == &DataType::Null).map(|(id, _)| id);
    let mut layouts = Vec::with_capacity(children.len());
    for child in children {
        let Some((array, field, ..)) = child else { layouts.push(Layout::Missing); continue; };
        layouts.push(match field.data_type() {
            DataType::Union(source_legs, _) => {
                let union = array.as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid(crate::errors::COLUMN_GATHER, "A union source is not a union"))?;
                let mut map = vec![None; source_legs.iter().map(|(id, _)| id as usize + 1).max().unwrap_or(0)];
                for (id, leg) in source_legs.iter() {
                    let Some(target) = leg_of(leg) else { return Ok(None) };
                    map[id as usize] = Some(target);
                }
                Layout::Union(union, map)
            }
            _ => match leg_of(field) { Some(leg) => Layout::Scalar(leg, array.as_ref()), None => return Ok(None) },
        });
    }
    let mut picks: Vec<Vec<(usize, usize)>> = vec![Vec::new(); legs.iter().map(|(id, _)| id as usize + 1).max().unwrap_or(0)];
    let mut places = crate::UnionPlaces::new(picks.len());
    let mut ids = Vec::with_capacity(cells.len());
    let mut offsets = Vec::with_capacity(cells.len());
    for &(source, row) in cells {
        let (leg, offset) = match &layouts[source] {
            Layout::Scalar(leg, array) if !array.is_null(row) => (*leg, row),
            Layout::Missing | Layout::Scalar(..) => match null_leg { Some(leg) => (leg, row), None => return Ok(None) },
            Layout::Union(union, map) => match map.get(union.type_id(row) as usize).copied().flatten() {
                Some(leg) => (leg, union.value_offset(row)),
                None => return Err(invalid(crate::errors::COLUMN_GATHER, "A union cell names no leg")),
            },
        };
        offsets.push(places.place(leg as usize).ok_or_else(|| invalid(crate::errors::COLUMN_GATHER, "A union leg exceeds i32 offsets"))?);
        picks[leg as usize].push((source, offset));
        ids.push(leg);
    }
    let children = legs.iter().map(|(id, leg)| -> Result<ArrayRef> {
        let picked = &picks[id as usize];
        if leg.data_type() == &DataType::Null { return Ok(Arc::new(arrow_array::NullArray::new(picked.len()))); }
        let empty = arrow_array::new_empty_array(leg.data_type());
        let arrays: Vec<&dyn Array> = layouts.iter().map(|layout| match layout {
            Layout::Scalar(source, array) if *source == id => *array,
            Layout::Missing | Layout::Scalar(..) => empty.as_ref(),
            Layout::Union(union, map) => map.iter().position(|target| *target == Some(id)).map_or(empty.as_ref(), |source| union.child(source as i8).as_ref()),
        }).collect();
        crate::interleave(&arrays, picked).map_err(|error| invalid(crate::errors::COLUMN_GATHER, error.to_string()))
    }).collect::<Result<Vec<_>>>()?;
    let array = UnionArray::try_new(legs.clone(), arrow_buffer::ScalarBuffer::from(ids), Some(arrow_buffer::ScalarBuffer::from(offsets)), children)
        .map_err(|error| invalid(crate::errors::COLUMN_GATHER, error.to_string()))?;
    Ok(Some(Column::Arrow { array: Arc::new(array), field: Arc::new(target), logical: Some(logical) }))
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
pub fn plain_scalar(logical: &LogicalType) -> Option<&rtdb_value::logical::ScalarType> {
    match logical {
        LogicalType::Scalar(scalar) => Some(scalar),
        LogicalType::Maybe(inner) => match inner.as_ref() { LogicalType::Scalar(scalar) => Some(scalar), _ => None },
        _ => None,
    }
}

/// Scalars whose cells survive a copy through their own Arrow layout unchanged, with no admission or validation on the way.
pub fn copyable(scalar: &rtdb_value::logical::ScalarType) -> bool {
    use rtdb_value::logical::ScalarType as S;
    matches!(scalar, S::Bool | S::I8 | S::I16 | S::I32 | S::I64 | S::F32 | S::F64 | S::Utf8 | S::Binary | S::Uuid | S::U8 | S::U16 | S::U32 | S::U64 | S::FixedSizeBinary(_) | S::Timestamp { .. })
}

/// The column's array where it already holds exactly what copying its cells into `field`, the layout of `target`,
/// would build; `None` where the cells must be copied.
pub fn conform_column(column: &Column, target: &LogicalType, field: &ArrowField) -> Option<ArrayRef> {
    let Column::Arrow { array, field: source, logical: Some(logical) } = column else { return None };
    if array.len() == 1
        && logical == target
        && array.data_type() == field.data_type()
        && source.metadata().is_empty()
        && field.metadata().is_empty()
        && let DataType::RunEndEncoded(_, child) = field.data_type()
        && child.metadata().is_empty()
        && matches!(child.data_type(), DataType::Utf8 | DataType::Binary)
        && (crate::ArrowCell { field: source, array: array.as_ref(), row: 0 })
            .is_null().is_ok_and(|is_null| !is_null)
    {
        return Some(Arc::clone(array));
    }
    conform_array(array, logical, target, field)
}

pub fn relayout_output(column: &Column, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
    -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    if let Column::Selected(column) = column {
        return column.relayout_result(target, field, memory, false);
    }
    let Column::Arrow { array, field: source, logical: Some(logical) } = column else { return Ok(None) };
    let stable = stable_read_layout(logical, source);
    if (!stable && (array.data_type() != source.data_type() || !stable_encoded_result_layout(logical, source)))
        || logical.unencoded().join(target) != *target
    {
        return Ok(None);
    }
    let bound = match crate::arrow_relayout_bound(array.as_ref(), source, field) {
        Ok(bound) => bound,
        Err(error) if stable => return Err(error),
        Err(_) => return Ok(None),
    };
    let Ok(scratch) = memory.reserve(bound) else { return Ok(None) };
    let Ok((physical, array)) = crate::relayout_arrow_column(Arc::clone(array), source, field) else { return Ok(None) };
    if physical.data_type() != field.data_type() || (!target.nullable() && array.logical_null_count() != 0) {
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

impl SelectedColumn {
    pub fn copy_mixed_result(&self, column: &Column, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        let base = self.cells.len().checked_mul(192).and_then(|bytes| bytes.checked_add(field.size().checked_mul(8)?))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let mut scratch = memory.reserve(base)?;
        let mut arrays = Vec::new();
        let mut inputs = BTreeMap::new();
        let mut picks = Vec::with_capacity(self.cells.len());
        let mut declined = Vec::new();
        let mut widen = Vec::new();
        let mut bytes = base;
        for (row, (source, offset)) in self.cells.iter().enumerate() {
            let vector = self.vector(source);
            let direct = vector.and_then(|(array, source, logical, _)| {
                exact_result_cell(crate::ArrowCell { array: array.as_ref(), field: source, row: offset }, logical.as_ref(), target, field, memory)
            });
            if let Some(cell) = direct {
                let source = *inputs.entry(std::ptr::from_ref(cell.array).addr()).or_insert_with(|| {
                    arrays.push(cell.array);
                    arrays.len() + 1
                });
                let size = crate::estimate_copy_cell_bytes(field, cell.array, cell.row)?;
                bytes = size.checked_mul(4).and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)?;
                picks.push((source, cell.row));
            } else if matches!(target, LogicalType::Union(_)) && vector.is_some_and(|(_, source, logical, _)| {
                logical.as_ref().is_some_and(|logical| {
                    (plain_scalar(logical).is_some_and(copyable) && stable_read_layout(logical, source)
                        && logical.join(target) == *target)
                    || exact_nested_result_leg(logical, source, target, field)
                })
            }) {
                picks.push((1, widen.len()));
                widen.push((source, offset));
            } else {
                picks.push((0, declined.len()));
                declined.push(row);
            }
        }
        if (arrays.is_empty() && widen.is_empty()) || declined.is_empty() { return Ok(None); }

        let widened = if widen.is_empty() { None } else {
            let selected = Self { sources: Arc::clone(&self.sources), cells: SelectedRows::Picks(Arc::new(widen)) };
            let Some(output) = selected.relayout(target, field, memory, true, false)? else { return Ok(None); };
            Some(output)
        };
        let declined_row = |row: usize| declined.get(row).copied().ok_or_else(row_error);
        let (adapted, _adapted_charge) = crate::copy_evaluated_cells(target, declined.len(), memory,
            |row| column.bound(declined_row(row)?), |row| column.value(declined_row(row)?))?;
        let widened_array = widened.as_ref().map_or(adapted.as_ref(), |(array, _)| array.as_ref());
        for array in std::iter::once(adapted.as_ref()).chain(widened.as_ref().map(|(array, _)| array.as_ref())) {
            for row in 0..array.len() {
                let size = crate::estimate_copy_cell_bytes(field, array, row)?;
                bytes = size.checked_mul(4).and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)?;
            }
        }
        let arrays = [adapted.as_ref(), widened_array].into_iter().chain(arrays).collect::<Vec<_>>();
        sole_charge(&mut scratch)?.grow_to(bytes)?;
        let array = copy_selected_cells(&arrays, &picks)?;
        Ok(Some((array, scratch)))
    }

    fn relayout_result(&self, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>, compact_sources: bool)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        if let Some(output) = self.relayout(target, field, memory, compact_sources, false)? {
            return Ok(Some(output));
        }
        if self.cells.iter().any(|(source, _)| self.vector(source).is_some_and(|(_, field, _, _)| has_run_end_child(field)))
            && let Ok(Some(output)) = self.relayout(target, field, memory, compact_sources, true)
        {
            return Ok(Some(output));
        }
        self.gather_scalar_result(target, field, memory)
    }

    fn gather_scalar_result(&self, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        let Some(scalar) = plain_scalar(target).filter(|scalar| copyable(scalar)) else { return Ok(None); };
        let base = self.cells.len().checked_mul(192)
            .and_then(|bytes| bytes.checked_add(field.size().checked_mul(8)?))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let Ok(mut scratch) = memory.reserve(base) else { return Ok(None); };
        let mut layouts = BTreeMap::new();
        let mut arrays = Vec::new();
        let mut picks = Vec::with_capacity(self.cells.len());
        let null_bytes = crate::estimate_null_copy_cell_bytes(field)?;
        let mut bound = base;
        for (source, row) in self.cells.iter() {
            let mut pick = None;
            let mut bytes = null_bytes;
            if let Some((array, source_field, logical, _)) = self.vector(source) {
                let Some(logical) = logical else { return Ok(None); };
                let cell = crate::ArrowCell { field: source_field, array: array.as_ref(), row };
                let Ok(active) = cell.physical() else { return Ok(None); };
                let key = (source, std::ptr::from_ref(active.field), std::ptr::from_ref(active.array).addr());
                let input = match layouts.entry(key) {
                    Entry::Occupied(entry) => *entry.get(),
                    Entry::Vacant(entry) => {
                        let Ok((_, actual)) = cell.logical_position(Some(logical)) else { return Ok(None); };
                        let index = if actual == LogicalType::Null && active.field.data_type() == &DataType::Null && active.field.is_nullable() {
                            None
                        } else if plain_scalar(&actual) == Some(scalar) && crate::execution_type(&actual) == actual
                            && active.field.data_type() == field.data_type() && active.field.metadata() == field.metadata()
                        {
                            let index = arrays.len();
                            arrays.push(active.array);
                            Some(index)
                        } else { return Ok(None); };
                        *entry.insert(index)
                    }
                };
                if let Some(input) = input && active.array.is_valid(active.row) {
                    pick = Some((input, active.row));
                    let Ok(size) = crate::estimate_copy_cell_bytes(field, active.array, active.row) else { return Ok(None); };
                    bytes = size;
                }
            }
            if pick.is_none() && !target.nullable() { return Ok(None); }
            bound = bytes.checked_mul(4).and_then(|bytes| bound.checked_add(bytes)).ok_or_else(size_error)?;
            picks.push(pick);
        }
        let lease = sole_charge(&mut scratch)?;
        if lease.grow_to(bound).is_err() { return Ok(None); }
        let empty;
        if arrays.is_empty() {
            empty = arrow_array::new_empty_array(field.data_type());
            arrays.push(empty.as_ref());
        }
        let Ok(array) = crate::copy_nullable_cells(&arrays, &picks) else { return Ok(None); };
        Ok(Some((array, scratch)))
    }

    #[allow(clippy::indexing_slicing, reason = "Each table has one slot for each source or each cell of this column, and every index is one of theirs.")]
    pub fn relayout(&self, target: &LogicalType, field: &ArrowField, memory: &Arc<MemoryBudget>, compact_sources: bool, allow_encoded: bool)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        const SOURCE_ENTRY_BYTES: usize = size_of::<usize>() * 2 + size_of::<ArrayRef>() + 32;
        let base = self.cells.len().checked_mul(64).and_then(|bytes| self.sources.len().checked_mul(SOURCE_ENTRY_BYTES).and_then(|extra| bytes.checked_add(extra)))
            .and_then(|bytes| field.size().checked_mul(8).and_then(|extra| bytes.checked_add(extra))).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let Ok(mut scratch) = memory.reserve(base) else { return Ok(None); };
        let mut counts = vec![0; self.sources.len()];
        for (source, _) in self.cells.iter() { counts[source] += 1; }
        let mut positions = vec![0; self.sources.len()];
        let mut arrays = Vec::new();
        let mut row_indices = None;
        let mut rows_by_source = None;
        let null = ArrowField::new(field.name(), DataType::Null, true);
        for (position, source) in self.sources.iter().enumerate().filter(|(position, _)| counts[*position] != 0) {
            let (source, mut array, logical) = match source {
                Some((array, source, Some(logical), _)) if *logical != LogicalType::Nothing
                    && (stable_read_layout(logical, source) || allow_encoded && array.data_type() == source.data_type()
                        && stable_encoded_result_layout(logical, source)) =>
                {
                    (source.as_ref(), Arc::clone(array), logical)
                }
                Some(_) => return Ok(None),
                None => (&null, Arc::new(arrow_array::NullArray::new(1)) as ArrayRef, &LogicalType::Null),
            };
            let array = if source.data_type() == field.data_type() && logical.clone().maybe() == target.clone().maybe() {
                array
            } else {
                if logical.unencoded().join(target) != *target { return Ok(None); }
                let reserve_relayout = |scratch: &mut Arc<MemoryReservation>, array: &dyn Array| -> Result<bool> {
                    let bound = crate::arrow_relayout_bound(array, source, field)?;
                    let lease = sole_charge(scratch)?;
                    Ok(lease.grow_to(lease.bytes().checked_add(bound).ok_or_else(size_error)?).is_ok())
                };
                let missing = self.vector(position).is_none();
                let compact = (compact_sources || allow_encoded && has_run_end_child(source)) && !missing;
                if compact || !reserve_relayout(&mut scratch, array.as_ref())? {
                    if missing || (!compact && counts[position] >= array.len()) { return Ok(None); }
                    let groups = rows_by_source.get_or_insert_with(|| {
                        let mut groups = counts.iter().map(|&count| Vec::with_capacity(count)).collect::<Vec<_>>();
                        for (index, (source, row)) in self.cells.iter().enumerate() {
                            groups[source].push((index, row));
                        }
                        groups
                    });
                    let row_indices = row_indices.get_or_insert_with(|| self.cells.iter().map(|(_, row)| row).collect::<Vec<_>>());
                    let picks = groups[position].iter().enumerate().map(|(offset, &(index, row))| {
                        row_indices[index] = offset;
                        (0, row)
                    }).collect::<Vec<_>>();
                    let lease = sole_charge(&mut scratch)?;
                    let bound = picks.iter().try_fold(lease.bytes(), |bytes, &(_, row)| {
                        crate::estimate_copy_cell_bytes(source, array.as_ref(), row)?.checked_mul(4)
                            .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
                    })?;
                    if lease.grow_to(bound).is_err() { return Ok(None); }
                    let Ok(compact) = copy_selected_cells(&[array.as_ref()], &picks) else { return Ok(None); };
                    array = compact;
                    if !reserve_relayout(&mut scratch, array.as_ref())? { return Ok(None); }
                }
                let Ok((physical, array)) = crate::relayout_arrow_column(array, source, field) else { return Ok(None); };
                if physical.data_type() != field.data_type() { return Ok(None); }
                array
            };
            if !can_interleave_layout(array.as_ref(), true) { return Ok(None); }
            positions[position] = arrays.len();
            arrays.push(array);
        }
        if arrays.is_empty() { return Ok(None); }
        let picks = self.cells.iter().enumerate().map(|(index, (source, row))| {
            let row = if self.vector(source).is_some() {
                row_indices.as_ref().map_or(row, |rows| rows[index])
            } else { 0 };
            (positions[source], row)
        }).collect::<Vec<_>>();
        let lease = sole_charge(&mut scratch)?;
        let bound = picks.iter().try_fold(lease.bytes(), |bytes, &(source, row)| {
            crate::estimate_copy_cell_bytes(field, arrays[source].as_ref(), row)?.checked_mul(4)
                .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
        })?;
        if lease.grow_to(bound).is_err() { return Ok(None); }
        let arrays = arrays.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
        let Ok(array) = copy_selected_cells(&arrays, &picks) else { return Ok(None); };
        if !target.nullable() && array.logical_null_count() != 0 { return Ok(None); }
        Ok(Some((array, scratch)))
    }
}

fn exact_result_cell<'a>(cell: crate::ArrowCell<'a>, logical: Option<&LogicalType>, target: &LogicalType,
    field: &ArrowField, memory: &Arc<MemoryBudget>) -> Option<crate::ArrowCell<'a>> {
    let scalar = plain_scalar(target).is_some_and(copyable);
    let (selected, actual) = if scalar {
        cell.logical_position(logical).ok()?
    } else {
        (cell, logical.cloned().or_else(|| crate::from_field(cell.field).ok())?)
    };
    let exact = selected.field.data_type() == field.data_type() && selected.field.metadata() == field.metadata()
        && selected.array.data_type() == field.data_type() && selected.row < selected.array.len()
        && actual != LogicalType::Nothing && stable_read_layout(&actual, selected.field)
        && (actual == *target || actual.clone().maybe() == *target
            || plain_scalar(&actual).is_some_and(|actual| plain_scalar(target) == Some(actual)));
    if !exact || (!target.nullable() && selected.array.is_null(selected.row)) {
        return None;
    }
    if !scalar { admit_cell_read(selected.field, selected.array, Some(&actual), selected.row, memory).ok()?; }
    Some(selected)
}

fn exact_nested_result_leg(logical: &LogicalType, source: &ArrowField, target: &LogicalType, field: &ArrowField) -> bool {
    let (LogicalType::Union(legs), DataType::Union(layouts, arrow_schema::UnionMode::Dense)) = (target, field.data_type())
        else { return false; };
    if !matches!(logical, LogicalType::Struct(_) | LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), .. })
        || !legs.contains(logical) || !plain_result_children(logical) || source.is_nullable()
    {
        return false;
    }
    crate::leg_name(logical).is_ok_and(|name| layouts.iter().any(|(_, leg)| {
        *leg.name() == name && leg.data_type() == source.data_type() && leg.metadata() == source.metadata()
    }))
}

fn plain_result_children(logical: &LogicalType) -> bool {
    match logical {
        LogicalType::Scalar(scalar) => copyable(scalar) && !matches!(scalar,
            rtdb_value::logical::ScalarType::U8 | rtdb_value::logical::ScalarType::U16 | rtdb_value::logical::ScalarType::U32 | rtdb_value::logical::ScalarType::U64),
        LogicalType::Null => true,
        LogicalType::Maybe(inner) => plain_result_children(inner),
        LogicalType::Struct(fields) => fields.values().all(plain_result_children),
        LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } => plain_result_children(element),
        _ => false,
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
            DataType::Struct(fields) => fields.iter().all(|child| readable(child)),
            DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => readable(child),
            _ => true,
        }
    }
    let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    match (logical, field.data_type()) {
        (LogicalType::Null, DataType::Null) => true,
        (LogicalType::List { kind: kind @ (ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set), .. },
         DataType::List(child) | DataType::FixedSizeList(child, _)) => readable(child)
            || (numeric_unions && *kind != ListKind::Set && readable_numeric_union(child)),
        _ => false,
    }
}

fn stable_values(logical: &LogicalType) -> bool {
    match logical {
        LogicalType::Null | LogicalType::Nothing => true,
        LogicalType::Scalar(scalar) => copyable(scalar) || matches!(scalar,
            rtdb_value::logical::ScalarType::F16 | rtdb_value::logical::ScalarType::DateDay | rtdb_value::logical::ScalarType::DateMilli
            | rtdb_value::logical::ScalarType::Decimal { .. } | rtdb_value::logical::ScalarType::Time { .. }
            | rtdb_value::logical::ScalarType::Duration(_) | rtdb_value::logical::ScalarType::Interval(_)
            | rtdb_value::logical::ScalarType::IntervalMonthDayMicro | rtdb_value::logical::ScalarType::Keyword
            | rtdb_value::logical::ScalarType::Oid
            | rtdb_value::logical::ScalarType::RegClass | rtdb_value::logical::ScalarType::RegProc),
        LogicalType::Maybe(ty) => stable_values(ty),
        LogicalType::Struct(fields) => fields.values().all(stable_values),
        LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set | ListKind::Map { .. }, element } => {
            **element != LogicalType::Nothing && stable_values(element)
        }
        LogicalType::Union(legs) => legs.iter().all(stable_values),
        _ => false,
    }
}

fn conform_array(array: &ArrayRef, logical: &LogicalType, target: &LogicalType, field: &ArrowField) -> Option<ArrayRef> {
    if !field.is_nullable() && array.null_count() != 0 { return None; }
    let strip = |logical: &LogicalType| match logical { LogicalType::Maybe(inner) => inner.as_ref().clone(), other => other.clone() };
    match (strip(logical), strip(target)) {
        (LogicalType::Null | LogicalType::Nothing, LogicalType::Null | LogicalType::Nothing)
            if array.data_type() == &DataType::Null && field.data_type() == &DataType::Null => Some(Arc::clone(array)),
        (LogicalType::Scalar(scalar), LogicalType::Scalar(expected)) => {
            let kept = copyable(&scalar) || scalar == rtdb_value::logical::ScalarType::DateDay;
            (scalar == expected && kept && array.data_type() == field.data_type()).then(|| Arc::clone(array))
        }
        (LogicalType::Union(legs), LogicalType::Union(expected)) => {
            let kept = legs.iter().all(|leg| match leg {
                LogicalType::Scalar(scalar) => copyable(scalar) || matches!(scalar,
            rtdb_value::logical::ScalarType::F16 | rtdb_value::logical::ScalarType::DateDay | rtdb_value::logical::ScalarType::DateMilli
            | rtdb_value::logical::ScalarType::Decimal { .. } | rtdb_value::logical::ScalarType::Time { .. }
            | rtdb_value::logical::ScalarType::Duration(_) | rtdb_value::logical::ScalarType::Interval(_)
            | rtdb_value::logical::ScalarType::IntervalMonthDayMicro | rtdb_value::logical::ScalarType::Keyword
            | rtdb_value::logical::ScalarType::Oid
            | rtdb_value::logical::ScalarType::RegClass | rtdb_value::logical::ScalarType::RegProc),
                LogicalType::Null => true,
                _ => stable_values(leg) && crate::execution_type(leg) == *leg,
            });
            (kept && legs == expected && array.data_type() == field.data_type()).then(|| Arc::clone(array))
        }
        // A copied record's fields take the order of the result's, whatever order the cells came in.
        (LogicalType::Struct(children), LogicalType::Struct(expected)) => {
            let (DataType::Struct(fields), Some(structs)) = (field.data_type(), array.as_any().downcast_ref::<StructArray>()) else { return None };
            if structs.num_columns() != fields.len() || children.len() != fields.len() || expected.len() != fields.len() { return None; }
            let mut columns = Vec::with_capacity(fields.len());
            for target_field in fields.iter() {
                let index = structs.fields().iter().position(|source| source.name() == target_field.name())?;
                columns.push(conform_array(structs.column(index), children.get(target_field.name())?, expected.get(target_field.name())?, target_field)?);
            }
            StructArray::try_new_with_length(fields.clone(), columns, structs.nulls().cloned(), structs.len())
                .ok().map(|array| Arc::new(array) as ArrayRef)
        }
        (LogicalType::List { kind: ListKind::List, element }, LogicalType::List { kind: ListKind::List, element: expected }) => {
            let (DataType::List(target_item), Some(lists)) = (field.data_type(), array.as_any().downcast_ref::<ListArray>()) else { return None; };
            let values = conform_array(lists.values(), &element, &expected, target_item)?;
            ListArray::try_new(Arc::clone(target_item), lists.offsets().clone(), values, lists.nulls().cloned())
                .ok().map(|array| Arc::new(array) as ArrayRef)
        }
        (LogicalType::List { kind: ListKind::FixedSizeList(width), element }, LogicalType::List { kind: ListKind::FixedSizeList(expected_width), element: expected })
            if width == expected_width => {
            let (DataType::FixedSizeList(target_item, target_width), Some(lists)) = (field.data_type(), array.as_any().downcast_ref::<FixedSizeListArray>()) else { return None; };
            if width == 0 || *target_width != width || lists.value_length() != width { return None; }
            let values = conform_array(lists.values(), &element, &expected, target_item)?;
            FixedSizeListArray::try_new(Arc::clone(target_item), width, values, lists.nulls().cloned())
                .ok().map(|array| Arc::new(array) as ArrayRef)
        }
        _ => None,
    }
}

/// A batch source: a scan, or an operator that keeps its input's columns.
impl ColumnBatch {
    pub fn slice(mut self, start: usize, count: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if count == self.len { return Ok(self); }
        let end = start + count;
        let scratch = self.columns.iter().filter(|column| matches!(column, Column::Selected(SelectedColumn { cells: SelectedRows::Picks(_), .. }))).count()
            .checked_mul(count).and_then(|cells| cells.checked_mul(std::mem::size_of::<(usize, usize)>())).ok_or_else(size_error)?;
        let _selection = memory.reserve(scratch)?;
        for column in &mut self.columns {
            match column {
                Column::Arrow { array, .. } => *array = array.slice(start, count),
                Column::Selected(column) => column.cells = column.cells.slice(start..end),
            }
        }
        self.len = count;
        Ok(self)
    }

    /// Keeps the rows `mask` selects, column by column.
    pub fn select(self, mask: &[bool], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if mask.len() == self.len && mask.iter().all(|&keep| keep) { return Ok(self); }
        let selection = PredicateSelection::from_bits(mask.iter().copied(), memory)?;
        self.select_predicate(&selection, memory)
    }

    fn filter_slice_fits(&self, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> bool {
        if self.columns.iter().any(|column| match column {
            Column::Arrow { array, field, .. } => array.len() < self.len || array.data_type() != field.data_type()
                || !scalar_layout(array.data_type()) || array.data_type() == &DataType::Null || array.nulls().is_some(),
            Column::Selected(_) => false,
        }) {
            return false;
        }
        let scratch = self.columns.len().saturating_mul(256);
        let Ok(_scratch) = memory.reserve(scratch) else { return false; };
        let views = self.columns.iter().filter_map(|column| match column {
            Column::Arrow { array, .. } => Some(array.slice(rows.start, rows.len())),
            _ => None,
        }).collect::<Vec<_>>();
        let Some(visible) = views
            .iter()
            .try_fold(0usize, |acc, array| acc.checked_add(array.to_data().get_slice_memory_size().ok()?))
        else {
            return false;
        };
        let Ok(backing) = distinct_charges(self.page_charges(), memory) else { return false; };
        let backing = backing
            .max(views.iter().map(|array| array.get_buffer_memory_size()).max().unwrap_or(0));
        backing <= visible.saturating_mul(2).saturating_add(4096)
    }

    pub fn select_predicate(self, selection: &PredicateSelection, memory: &Arc<MemoryBudget>) -> Result<Self> {
        selection.validate_len(self.len)?;
        let selected = selection.count();
        if selected == self.len { return Ok(self); }
        let span = selection.contiguous_span();
        if let Some(rows) = &span
            && self.filter_slice_fits(rows.clone(), memory)
        {
            return self.slice(rows.start, rows.len(), memory);
        }
        let compact = if span.is_some() { 0 } else {
            self.columns.iter().filter(|column| matches!(column, Column::Selected(selected) if !matches!(selected.cells, SelectedRows::Picks(_)))).count()
        };
        let picks = compact.checked_mul(selected).and_then(|cells| cells.checked_mul(size_of::<(usize, usize)>())).ok_or_else(size_error)?;
        let bytes = distinct_charges(self.page_charges(), memory)?;
        let reservation = memory.reserve(bytes.saturating_add(picks))?;
        let predicate = crate::kernel::FundedFilterPredicate::new(selection.mask(), false, memory)?;
        let columns = self.columns.into_iter().map(|column| Ok(match column {
            Column::Arrow { array, field, logical } => Column::Arrow {
                array: predicate.filter_pre_reserved(array.as_ref()).map_err(|error| invalid(crate::errors::COLUMN_FILTER, error.to_string()))?, field, logical,
            },
            Column::Selected(column) => Column::Selected(column.select(selection, span.as_ref())),
        })).collect::<Result<Vec<_>>>()?;
        Self::settled(columns, selected, reservation)
    }
}

impl Column {
    pub fn expression_cell(&self, row: usize) -> Option<crate::ArrowCell<'_>> {
        let (array, field, logical, row) = self.arrow_cell(row)??;
        if logical.is_some_and(|logical| crate::from_field(field).ok().as_ref() != Some(logical)) {
            return None;
        }
        let cell = crate::ArrowCell { field, array, row };
        if cell.is_undefined().ok()? { return None; }
        Some(cell)
    }
}
pub fn projection_page_bytes(width: usize) -> Result<usize> {
    width.checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)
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

/// Projects batches through expressions computed over whole columns where their plan-time binding against the schema
/// allows, and row by row through the evaluator otherwise.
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

pub fn finish_expression_page(
    columns: Vec<Column>, owners: Vec<Option<Arc<MemoryReservation>>>, len: usize, base: usize,
    mut reservation: Arc<MemoryReservation>, _memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let bytes = columns.iter().zip(&owners).filter(|(_, owner)| owner.is_none()).try_fold(base, |bytes, (column, _)| {
        bytes.checked_add(owned_projection_bytes(column)?).ok_or_else(size_error)
    })?;
    let lease = sole_charge(&mut reservation)?;
    if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }

    let mut appended = Vec::with_capacity(columns.len());
    for (column, owner) in columns.iter().zip(owners) {
        let owner = match owner {
            Some(owner) => owner,
            None => lease.split_off(owned_projection_bytes(column)?)?,
        };
        appended.push(owner);
    }
    Ok(ColumnBatch { columns, len, reservation, appended })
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

pub fn pack_scalar_values(values: &[Value], ty: LogicalType, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
    pack_scalar_cells(values, ty, memory)
}

fn pack_scalar_cells<T: Borrow<Value>>(
    values: &[T], ty: LogicalType, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let (array, scratch) = if plain_scalar(&ty) == Some(&ScalarType::Utf8) {
        pack_utf8_values(values, memory)?
    } else {
        let funded = crate::values_funded::copy_funded_column_slice(&ty, values, memory)?;
        (Arc::clone(funded.array()), funded.retain_backing(memory, 0)?)
    };
    let field = Arc::new(crate::to_field("value", &ty)?);
    Ok((Column::Arrow { array, field, logical: Some(ty) }, scratch))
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

fn pack_evaluated_cells<T: Borrow<Value>>(
    values: &[T], memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let cells_in = values.iter().map(Borrow::borrow);
    if let Some(ty) = scalar_result_type(cells_in.clone()) {
        return pack_scalar_cells(values, ty, memory);
    }
    let bytes = values.len().checked_mul(
        2 * std::mem::size_of::<(usize, usize)>() + 2 * std::mem::size_of::<Option<StoredVector>>(),
    ).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
    let mut inventory = memory.reserve(bytes)?;
    let mut sources = Vec::new();
    let mut cells = Vec::with_capacity(values.len());
    let cell_type = |value: &Value| {
        if matches!(value, Value::Undefined) { LogicalType::Null } else { value.logical_type() }
    };
    if let Some(kind) = cells_in.clone().find(|value| !value.is_null()).and_then(float_vector_kind)
        && cells_in.clone().all(|value| value.is_null() || float_vector_kind(value) == Some(kind.clone()))
        && let Some(packed) = pack_float_vectors(values, kind, memory)?
    {
        let PackedFloatColumn { array, field, logical, reservation } = packed;
        return Ok((Column::Arrow { array, field, logical: Some(logical) }, reservation));
    }
    let mut rest = values;
    while let Some(first) = rest.first() {
        if let Some(kind) = float_vector_kind(first.borrow()) {
            let len = rest.iter().map(Borrow::borrow).take_while(|value| {
                float_vector_kind(value) == Some(kind.clone())
            }).count();
            let (run, after) = rest.split_at(len);
            if let Some(PackedFloatColumn { array, field, logical, reservation }) = pack_float_vectors(run, kind, memory)? {
                let source = sources.len();
                cells.extend((0..len).map(|row| (source, row)));
                sources.push(Some((array, field, Some(logical), Some(reservation))));
                rest = after;
                continue;
            }
        }
        let ty = cell_type(first.borrow());
        let field = Arc::new(crate::to_field("value", &ty)?);
        let mut len = 1;
        for value in rest.iter().skip(1) {
            if crate::to_field("value", &cell_type(value.borrow()))? != *field { break; }
            len += 1;
        }
        let (run, after) = rest.split_at(len);
        let (array, custody) = if ty == LogicalType::Null {
            (Arc::new(NullArray::new(run.len())) as ArrayRef, memory.reserve(field.size())?)
        } else {
            let funded = if run.iter().map(Borrow::borrow).any(Value::has_calendar_object) {
                let bytes = run.iter().map(Borrow::borrow).try_fold(0usize, |bytes, value| {
                    bytes.checked_add(std::mem::size_of::<Value>()).and_then(|bytes| bytes.checked_add(value.retained_bytes().ok()?))
                        .ok_or_else(size_error)
                })?;
                let _scratch = memory.reserve(bytes)?;
                let admitted = run.iter().map(|value| {
                    let mut value = value.borrow().clone();
                    value.admit_expression_dates()?;
                    Ok(value)
                }).collect::<Result<Vec<_>>>()?;
                crate::values_funded::copy_funded_column_slice(&ty, &admitted, memory)?
            } else {
                crate::values_funded::copy_funded_column_slice(&ty, run, memory)?
            };
            (Arc::clone(funded.array()), funded.retain_backing(memory, field.size())?)
        };
        if run.len() == values.len() {
            return Ok((Column::Arrow { array, field, logical: Some(ty) }, custody));
        }
        let source = sources.len();
        cells.extend((0..run.len()).map(|row| (source, row)));
        sources.push(Some((array, field, Some(ty), Some(custody))));
        rest = after;
    }
    let column = Column::Selected(SelectedColumn::new(sources, Arc::new(cells)));
    let bytes = column.retained_bytes()?.checked_add(256).ok_or_else(size_error)?;
    let lease = sole_charge(&mut inventory)?;
    if bytes > lease.bytes() { lease.grow_to(bytes)?; } else { lease.shrink_to(bytes)?; }
    Ok((column, inventory))
}

pub fn scalar_result_type<'a>(values: impl Iterator<Item = &'a Value>) -> Option<LogicalType> {
    let mut ty = None;
    let mut nullable = false;
    let mut remaining_variable_bytes = i32::MAX as usize;
    for value in values {
        match value {
            Value::Utf8(value) => remaining_variable_bytes = remaining_variable_bytes.checked_sub(value.len())?,
            Value::Keyword(value) => remaining_variable_bytes = remaining_variable_bytes.checked_sub(value.as_str().len())?,
            Value::Binary(value) => remaining_variable_bytes = remaining_variable_bytes.checked_sub(value.len())?,
            _ => {}
        }
        match value {
            Value::Null => nullable = true,
            Value::Bool(_) | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_)
            | Value::F16(_) | Value::F32(_) | Value::F64(_) | Value::Utf8(_) | Value::Keyword(_) | Value::Binary(_)
            | Value::Uuid(_) | Value::FixedSizeBinary(_) | Value::Timestamp { .. }
            | Value::DateDay(_) | Value::DateMilli(_) | Value::Duration { .. }
            | Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_) | Value::Decimal(_) if packable_decimal(value) => {
                let next = value.logical_type();
                match &ty {
                    Some(ty) if *ty != next => return None,
                    None => ty = Some(next),
                    _ => {}
                }
            }
            _ => return None,
        }
    }
    Some(ty.map_or(LogicalType::Null, |ty: LogicalType| if nullable { ty.maybe() } else { ty }))
}

/// A coefficient beyond its declared precision keeps its owned value or per-run layout rather than joining a scalar
/// page, so its precision error is raised only where that cell is read.
fn packable_decimal(value: &Value) -> bool {
    let Value::Decimal(decimal) = value else { return true; };
    if decimal.bit_width == 128
        && let Ok(coefficient) = <[u8; 16]>::try_from(decimal.unscaled.as_slice())
        && let Ok(precision @ 1..=38) = u32::try_from(decimal.precision)
    {
        return i128::from_be_bytes(coefficient).unsigned_abs() < 10u128.pow(precision);
    }
    false
}

/// Column-at-a-time projection for input columns, scalar constants, `+ - *` over 64-bit integers and floats, records of
/// those, `COALESCE`, casts to a column's own type and row copies; `Ok(None)` where the evaluator must compute it,
/// including any integer overflow, so its error is raised.

impl ColumnBatch {
    #[allow(clippy::indexing_slicing, reason = "The loop that counts the uses refuses a position past the columns.")]
    pub fn project(self, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut batch = self;
        let width = positions.len();
        if positions.iter().copied().eq(0..batch.columns.len()) { return Ok(batch); }
        let reservation = memory.reserve(projection_page_bytes(width)?)?;
        let mut output = ColumnBatch { columns: Vec::with_capacity(width), len: batch.len, reservation, appended: Vec::with_capacity(width) };
        if width == 0 { return Ok(output); }

        let scratch = batch.columns.len().checked_mul(size_of::<usize>()).ok_or_else(size_error)?;
        let _uses = memory.reserve(scratch)?;
        let mut uses = vec![0usize; batch.columns.len()];
        for &position in positions.iter() {
            batch.column_at(position)?;
            uses[position] += 1;
        }
        for &position in positions.iter() {
            uses[position] -= 1;
            let owner = batch.column_reservation(position);
            let (column, owner) = if uses[position] == 0 {
                let owner = Arc::clone(owner);
                let column = std::mem::replace(&mut batch.columns[position], Column::empty());
                (column, owner)
            } else {
                batch.columns[position].duplicate_for_projection(owner, memory)?
            };
            output.columns.push(column);
            output.appended.push(owner);
        }
        Ok(output)
    }
}

#[async_trait::async_trait]
pub trait BatchCursor: Send {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>>;
    /// A lower bound in the input's order on every row it has yet to emit.
    fn remaining(&self) -> Option<rtdb_value::order::OrderBound> { None }
    fn skip_complete_pages(&mut self, _rows: u64) -> Result<u64> { Ok(0) }
}
pub type BoxBatchCursor = Box<dyn BatchCursor>;

#[cfg(test)]
mod row_roundtrip_tests {
    use super::*;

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
