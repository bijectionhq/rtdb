//! The index of an equi-join on one flat key column.
//!
//! [`FlatJoinIndex`] numbers the build rows in input order and links the rows of one key in that order.
//! A consecutive key gives the row itself. Other keys find the first row in a dense array or a [`SlotTable`].
//! A row whose key is NULL has a number, so that an outer join can track it, but no link and no slot: a join key written
//! `=` never matches NULL.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod vectorized_join_step;
pub(crate) use vectorized_join_step::{HashChain, array_bytes, hash_chain, hash_matches, index_storage, indexed_rows, nonempty, word_matches};
#[cfg(test)]
mod tests;

use std::sync::Arc;
use vectorized_join_step::direct_offset;

use arrow_array::cast::AsArray;
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::error::Result;

use super::flat_keys::{HashedPlace, KeyCell, KeyColumn, KeyKind, KeyView, Place, SourceReaders};
use super::row_chains::{Chains, Row, Runs};
use super::slot_table::{SlotTable, Vacancy, bytes_hash, size_for, slot_hash, word_hash};

/// A key that is a word, and its first row.
#[derive(Clone, Copy)]
pub(super) struct WordKey {
    pub(super) word: u64,
    pub(super) first: Place,
}

// A free slot takes no more room than a taken one.
const _: () = assert!(size_of::<Option<WordKey>>() == 16);

/// The first build row of each key.
enum FirstRows {
    Consecutive { base: i64, len: usize },
    Dense { base: i64, firsts: Vec<Option<Place>> },
    Words(SlotTable<WordKey>),
    /// Text or binary keys, which stay in the build batches.
    Bytes(SlotTable<HashedPlace>),
}

/// Inspect the key span before reserving any slots. Stop as soon as the span outgrows the hash table.
enum SlotPlan {
    Consecutive { base: i64, len: usize },
    Dense { base: i64, len: usize },
    Words(usize),
    Bytes(usize),
}

impl SlotPlan {
    fn for_build(
        kind: KeyKind, size: usize, batches: &[ColumnBatch], key: usize, work: &dyn BatchWork,
    ) -> Result<Option<Self>> {
        if matches!(kind, KeyKind::Utf8 | KeyKind::Binary) { return Ok(Some(Self::Bytes(size))); }
        let (mut low, mut high) = (i64::MAX, i64::MIN);
        let mut consecutive = true;
        for batch in batches.iter().filter(|batch| batch.len != 0) {
            let Some(mut sources) = SourceReaders::for_keys(batch, &[key], KeyColumn::Nulls, work.memory()) else { return Ok(None) };
            let Some(column) = bind_join_key(batch, key, kind, &mut sources, work)? else { return Ok(None) };
            let mut include = |value: Option<i64>| {
                let Some(value) = value else {
                    consecutive = false;
                    return true;
                };
                (low, high, consecutive) = vectorized_join_step::extend_span(low, high, consecutive, value);
                vectorized_join_step::span_slots(low, high, size).is_some()
            };
            if let Some((values, nulls)) = column.integer_span() {
                for (row, &value) in values.iter().enumerate() {
                    work.check_cancelled_at(row)?;
                    if !include(nulls.is_none_or(|bits| bits.present(row)).then_some(value)) {
                        return Ok(Some(Self::Words(size)));
                    }
                }
            } else {
                for row in 0..batch.len {
                    work.check_cancelled_at(row)?;
                    let value = match column.cell(row) {
                        KeyCell::I64(value) => Some(value),
                        KeyCell::Null => None,
                        KeyCell::Bytes(_) | KeyCell::Bool(_) => return Err(super::broken("A flat word join lost its key column")),
                    };
                    if !include(value) { return Ok(Some(Self::Words(size))); }
                }
            }
        }
        Ok(Some(match vectorized_join_step::span_slots(low, high, size) {
            None => Self::Words(size),
            Some(0) => Self::Dense { base: 0, len: 0 },
            Some(len) if consecutive => Self::Consecutive { base: low, len },
            Some(len) => Self::Dense { base: low, len },
        }))
    }

    fn reservation_bytes(&self, rows: usize, positions: &BuildPositions) -> Option<usize> {
        let (size, width) = match self {
            Self::Consecutive { .. } => (0, 0),
            Self::Dense { len, .. } => (*len, size_of::<Option<Place>>()),
            Self::Words(size) | Self::Bytes(size) => (*size, vectorized_join_step::slot_width(
                matches!(self, Self::Bytes(_)), size_of::<Option<HashedPlace>>(), size_of::<Option<WordKey>>(),
            )),
        };
        index_storage(rows, positions.row_bytes(), size, width)
    }

    fn allocate(self) -> FirstRows {
        match self {
            Self::Consecutive { base, len } => FirstRows::Consecutive { base, len },
            Self::Dense { base, len } => FirstRows::Dense { base, firsts: vec![None; len] },
            Self::Words(size) => FirstRows::Words(SlotTable::sized(size)),
            Self::Bytes(size) => FirstRows::Bytes(SlotTable::sized(size)),
        }
    }
}

/// Locations of numbered build rows. Full power-of-two pages need only a shift and a mask.
enum BuildPositions {
    Page(usize),
    Blocks { shift: u32, mask: usize },
    Explicit(Vec<(u32, u32)>),
}

impl BuildPositions {
    fn layout(batches: &[ColumnBatch]) -> Option<Self> {
        let mut pages = batches.iter().enumerate().filter(|(_, page)| vectorized_join_step::nonempty(page.len));
        let (first, page) = pages.next()?;
        let Some((last, tail)) = pages.next_back() else { return Some(Self::Page(first)); };
        let width = page.len;
        if vectorized_join_step::block_candidate(first, width.is_power_of_two(), tail.len, width) {
            let uniform = batches.get(1..last)?.iter().all(|page| page.len == width);
            if let Some(mask) = vectorized_join_step::block_mask(width, uniform) {
                return Some(Self::Blocks { shift: width.trailing_zeros(), mask });
            }
        }
        u32::try_from(last).ok()?;
        Some(Self::Explicit(Vec::new()))
    }

    fn row_bytes(&self) -> usize {
        let explicit = match self {
            Self::Page(_) | Self::Blocks { .. } => false,
            Self::Explicit(_) => true,
        };
        vectorized_join_step::position_width(explicit, size_of::<(u32, u32)>())
    }

    #[inline(always)]
    #[allow(clippy::indexing_slicing, reason = "The index records every ordinal before entering it into a slot.")]
    fn position(&self, ordinal: usize) -> (usize, usize) {
        match self {
            Self::Page(page) => (*page, ordinal),
            Self::Blocks { shift, mask } => (ordinal >> *shift, ordinal & *mask),
            Self::Explicit(rows) => {
                let (page, row) = rows[ordinal];
                (page as usize, row as usize)
            }
        }
    }
}

/// The build rows of a join by their flat key.
pub(crate) struct FlatJoinIndex {
    kind: KeyKind,
    key: usize,
    positions: BuildPositions,
    links: BuildLinks,
    firsts: FirstRows,
    _reservation: Arc<MemoryReservation>,
}

/// A unique build key needs only the first row already in its slot.
enum BuildLinks {
    Unique,
    Repeated { chains: Chains<u32>, _reservation: Arc<MemoryReservation> },
}

struct DuplicateRuns {
    runs: Runs<u32>,
    reservation: Arc<MemoryReservation>,
    _ends: Arc<MemoryReservation>,
}

impl DuplicateRuns {
    /// Before the first duplicate each ordinal stands alone. Null ordinals have no slot and are never followed.
    fn start(work: &dyn BatchWork, rows: usize, seen: usize) -> Result<Option<Self>> {
        let Some((links, ends)) = array_bytes(rows, size_of::<Row<u32>>()).zip(array_bytes(rows, size_of::<u32>())) else {
            return Ok(None);
        };
        let Some(reservation) = work.memory().try_reserve(links) else { return Ok(None) };
        let Some(ends) = work.memory().try_reserve(ends) else { return Ok(None) };
        let mut runs = Runs::new();
        runs.reserve(rows);
        for ordinal in 0..seen {
            work.check_cancelled_at(ordinal)?;
            runs.start(1).ok_or_else(super::errors::join_size_error)?;
        }
        Ok(Some(Self { runs, reservation, _ends: ends }))
    }

    fn finish(self) -> BuildLinks {
        BuildLinks::Repeated { chains: self.runs.finish(), _reservation: self.reservation }
    }
}

fn build_layout(batches: &[ColumnBatch], key: usize, rows: usize, work: &dyn BatchWork) -> Result<Option<(KeyKind, usize)>> {
    let mut kind = None;
    let mut accepts = |column: Option<(Option<KeyKind>, KeyColumn<'_>)>| match column {
        Some((Some(next), _)) => *kind.get_or_insert(next) == next,
        Some((None, _)) => true,
        None => false,
    };
    let mut uniform = true;
    for (page, batch) in batches.iter().enumerate().filter(|(_, batch)| vectorized_join_step::nonempty(batch.len)) {
        work.check_cancelled_at(page)?;
        uniform = match batch.columns.get(key) {
            Some(column @ Column::Arrow { .. }) => accepts(KeyColumn::bind(column, batch.len)),
            Some(Column::Selected(column)) => {
                for (at, source) in column.sources.iter().enumerate() {
                    work.check_cancelled_at(at)?;
                    if !accepts(KeyColumn::bind_source(source.as_ref())) { return Ok(None); }
                }
                column.cells.len() == batch.len
            }
            None => false,
        };
        if !uniform { break; }
    }
    let Some(kind) = kind else { return Ok(None) };
    let count = vectorized_join_step::build_rows(kind == KeyKind::Bool, uniform, rows);
    Ok(count.and_then(size_for).map(|size| (kind, size)))
}

fn append_row(runs: &mut Runs<u32>, first: Option<usize>, ordinal: usize) -> Result<()> {
    let appended = match vectorized_join_step::row_link(first, ordinal) {
        vectorized_join_step::Link::Start(count) => runs.start(count),
        vectorized_join_step::Link::Extend(head) => {
            let count = vectorized_join_step::next_count(runs.rows().item(head));
            runs.keep(head, count);
            runs.extend(head, 0)
        }
    };
    appended.ok_or_else(super::errors::join_size_error)?;
    Ok(())
}

impl FlatJoinIndex {
    /// `None` when there is no build row, when the build key is not one flat column of one kind, or when the budget does
    /// not hold the index. The caller then takes the general one.
    pub(crate) fn try_build(batches: &[ColumnBatch], key: usize, rows: usize, work: &dyn BatchWork) -> Result<Option<Self>> {
        let Some((kind, size)) = build_layout(batches, key, rows, work)? else { return Ok(None) };
        let Some(mut positions) = BuildPositions::layout(batches) else { return Ok(None) };
        let Some(plan) = SlotPlan::for_build(kind, size, batches, key, work)? else { return Ok(None) };
        let Some(bytes) = plan.reservation_bytes(rows, &positions) else { return Ok(None) };
        let Some(reservation) = work.memory().try_reserve(bytes) else { return Ok(None) };
        if let BuildPositions::Explicit(entries) = &mut positions { entries.reserve_exact(rows); }
        let mut index = Self {
            kind,
            key,
            positions,
            links: BuildLinks::Unique,
            firsts: plan.allocate(),
            _reservation: reservation,
        };
        let Some(links) = index.populate(batches, rows, work)? else { return Ok(None) };
        index.links = links;
        Ok(Some(index))
    }

    #[allow(clippy::indexing_slicing, reason = "`bind_join_key` returns an integer span with at least `batch.len` values.")]
    fn populate(&mut self, batches: &[ColumnBatch], rows: usize, work: &dyn BatchWork) -> Result<Option<BuildLinks>> {
        if matches!(self.firsts, FirstRows::Consecutive { .. }) && !matches!(self.positions, BuildPositions::Explicit(_)) {
            return Ok(Some(BuildLinks::Unique));
        }
        let mut duplicates = None;
        let mut ordinal = 0;
        for (page, batch) in batches.iter().enumerate().filter(|(_, batch)| vectorized_join_step::nonempty(batch.len)) {
            let Some(mut sources) = SourceReaders::for_keys(batch, &[self.key], KeyColumn::Nulls, work.memory()) else { return Ok(None) };
            let Some(column) = bind_join_key(batch, self.key, self.kind, &mut sources, work)? else { return Ok(None) };
            if let Some((keys, None)) = column.integer_span() {
                if let BuildPositions::Explicit(entries) = &mut self.positions {
                    let page_u32 = page as u32;
                    entries.extend((0..batch.len).map(|row| (page_u32, row as u32)));
                }
                let keys = &keys[..batch.len];
                match &mut self.firsts {
                    FirstRows::Consecutive { .. } => {
                        for _ in 0..batch.len {
                            work.check_cancelled_at(ordinal)?;
                            ordinal += 1;
                        }
                    }
                    FirstRows::Dense { base, firsts } => {
                        let base = *base;
                        for &value in keys {
                            work.check_cancelled_at(ordinal)?;
                            let slot = direct_offset(value, base).and_then(|at| firsts.get_mut(at))
                                .ok_or_else(|| super::broken("A build key is outside its measured span"))?;
                            let first = match *slot {
                                Some(existing) => existing.number(),
                                None => {
                                    let place = Place::new(ordinal).ok_or_else(super::errors::join_size_error)?;
                                    *slot = Some(place);
                                    ordinal
                                }
                            };
                            if duplicates.is_none() && first != ordinal {
                                let Some(links) = DuplicateRuns::start(work, rows, ordinal)? else { return Ok(None) };
                                duplicates = Some(links);
                            }
                            if let Some(links) = &mut duplicates { append_row(&mut links.runs, Some(first), ordinal)?; }
                            ordinal += 1;
                        }
                    }
                    FirstRows::Words(slots) => {
                        for &value in keys {
                            work.check_cancelled_at(ordinal)?;
                            let word = value as u64;
                            let first = match Self::find_hashed_word(slots, word) {
                                Ok(existing) => existing.number(),
                                Err(vacancy) => {
                                    let place = Place::new(ordinal).ok_or_else(super::errors::join_size_error)?;
                                    if !slots.store(vacancy, WordKey { word, first: place }) {
                                        return Err(super::broken("The slot of a new build key is taken"));
                                    }
                                    ordinal
                                }
                            };
                            if duplicates.is_none() && first != ordinal {
                                let Some(links) = DuplicateRuns::start(work, rows, ordinal)? else { return Ok(None) };
                                duplicates = Some(links);
                            }
                            if let Some(links) = &mut duplicates { append_row(&mut links.runs, Some(first), ordinal)?; }
                            ordinal += 1;
                        }
                    }
                    FirstRows::Bytes(_) => return Err(super::broken("A byte index received an integer key")),
                }
                continue;
            }
            for row in 0..batch.len {
                work.check_cancelled_at(ordinal)?;
                if let BuildPositions::Explicit(entries) = &mut self.positions {
                    entries.push((page as u32, row as u32));
                }
                let first = self.first_of(batches, column.cell(row), ordinal)?;
                if duplicates.is_none() && first.is_some_and(|head| head != ordinal) {
                    let Some(links) = DuplicateRuns::start(work, rows, ordinal)? else { return Ok(None) };
                    duplicates = Some(links);
                }
                if let Some(links) = &mut duplicates { append_row(&mut links.runs, first, ordinal)?; }
                ordinal += 1;
            }
        }
        Ok(Some(duplicates.map_or(BuildLinks::Unique, DuplicateRuns::finish)))
    }

    /// The first build row with the key of build row `ordinal`, which may be that row. `None` for a NULL key.
    fn first_of(&mut self, batches: &[ColumnBatch], cell: KeyCell<'_>, ordinal: usize) -> Result<Option<usize>> {
        let found = match cell {
            KeyCell::Null => return Ok(None),
            KeyCell::Bytes(bytes) => self.find_bytes(batches, bytes),
            KeyCell::I64(value) => match &mut self.firsts {
                FirstRows::Consecutive { .. } => return Ok(Some(ordinal)),
                FirstRows::Dense { base, firsts } => {
                    let slot = direct_offset(value, *base).and_then(|at| firsts.get_mut(at))
                        .ok_or_else(|| super::broken("A build key is outside its measured span"))?;
                    let first = slot.get_or_insert(Place::new(ordinal).ok_or_else(super::errors::join_size_error)?);
                    return Ok(Some(first.number()));
                }
                FirstRows::Words(slots) => Self::find_hashed_word(slots, value as u64),
                FirstRows::Bytes(_) => return Err(super::broken("A byte index received an integer key")),
            },
            KeyCell::Bool(value) => {
                let FirstRows::Words(slots) = &self.firsts else { return Err(super::broken("Unexpected boolean join key")) };
                Self::find_hashed_word(slots, vectorized_join_step::boolean_word(value))
            }
        };
        let vacancy = match found {
            Ok(first) => return Ok(Some(first.number())),
            Err(vacancy) => vacancy,
        };
        self.insert_first(vacancy, cell, ordinal)?;
        Ok(Some(ordinal))
    }

    fn insert_first(&mut self, vacancy: Vacancy, cell: KeyCell<'_>, ordinal: usize) -> Result<()> {
        let first = Place::new(ordinal).ok_or_else(super::errors::join_size_error)?;
        let stored = match (&mut self.firsts, cell) {
            (FirstRows::Words(slots), KeyCell::I64(value)) => slots.store(vacancy, WordKey { word: value as u64, first }),
            (FirstRows::Words(slots), KeyCell::Bool(value)) => slots.store(vacancy, WordKey { word: vectorized_join_step::boolean_word(value), first }),
            (FirstRows::Bytes(slots), KeyCell::Bytes(_)) => {
                let hash = vacancy.hash();
                slots.store(vacancy, HashedPlace { hash, place: first })
            }
            _ => return Err(super::broken("A build key has another kind than its index")),
        };
        if !stored { return Err(super::broken("The slot of a new build key is taken")); }
        Ok(())
    }

    #[inline(always)]
    fn find_hashed_word(slots: &SlotTable<WordKey>, word: u64) -> std::result::Result<Place, Vacancy> {
        slots.find(slot_hash(word_hash(word)), |key| vectorized_join_step::word_matches(key.word, word)).map(|key| key.first)
    }

    #[inline]
    #[allow(clippy::unreachable, reason = "The key kind of the index chooses its slots, and `bind` admits only probe columns of that kind.")]
    fn find_bytes(&self, batches: &[ColumnBatch], bytes: &[u8]) -> std::result::Result<Place, Vacancy> {
        let FirstRows::Bytes(slots) = &self.firsts else { unreachable!("verified build key") };
        let hash = slot_hash(bytes_hash(bytes));
        slots.find(hash, |key| hash_matches(key.hash, hash) && self.held_bytes(batches, key.place) == bytes).map(|key| key.place)
    }

    /// The text or binary key of build row `ordinal`, whose column was bound when the index was built.
    #[inline]
    #[allow(clippy::indexing_slicing, clippy::unreachable, reason = "`try_build` bound the Arrow key column of each page that `position` names.")]
    fn held_bytes<'b>(&self, batches: &'b [ColumnBatch], ordinal: Place) -> &'b [u8] {
        let (page, row) = self.positions.position(ordinal.number());
        let Some(Some((array, _, _, row))) = batches[page].columns[self.key].arrow_cell(row) else {
            unreachable!("only a present byte key has a slot")
        };
        if self.kind == KeyKind::Binary { array.as_binary::<i32>().value(row) } else { array.as_string::<i32>().value(row).as_bytes() }
    }

    /// Reads the keys of a probe batch, or `None` when its key column has another kind or layout.
    pub(crate) fn bind<'a>(
        &'a self, batches: &'a [ColumnBatch], probe: &'a ColumnBatch, key: usize,
        sources: &'a mut SourceReaders<KeyColumn<'a>>, work: &dyn BatchWork,
    ) -> Result<Option<BoundProbe<'a>>> {
        let column = bind_join_key(probe, key, self.kind, sources, work)?;
        Ok(column.map(|column| BoundProbe { index: self, batches, column }))
    }
}

fn bind_join_key<'a>(
    batch: &'a ColumnBatch, key: usize, wanted: KeyKind,
    sources: &'a mut SourceReaders<KeyColumn<'a>>, work: &dyn BatchWork,
) -> Result<Option<KeyView<'a, KeyColumn<'a>>>> {
    let accept = |(kind, reader): (Option<KeyKind>, KeyColumn<'a>)| {
        vectorized_join_step::probe_kind(kind.map(|kind| kind == wanted)).then_some(reader)
    };
    let mut view = KeyView::Direct(KeyColumn::Nulls);
    let bound = sources.bind(batch, &[key], std::slice::from_mut(&mut view), work,
        |_, column| accept(KeyColumn::bind(column, batch.len)?),
        |_, source| accept(KeyColumn::bind_source(source)?),
    )?;
    Ok(bound.then_some(view))
}

/// The key column of one probe batch against an index.
#[derive(Clone, Copy)]
pub(crate) struct BoundProbe<'a> {
    index: &'a FlatJoinIndex,
    batches: &'a [ColumnBatch],
    column: KeyView<'a, KeyColumn<'a>>,
}

impl<'a> BoundProbe<'a> {
    pub(crate) fn pages(self) -> &'a [ColumnBatch] { self.batches }

    /// A page of the build side, by its place in the positions of the index.
    #[allow(clippy::indexing_slicing, reason = "The positions of the index name only its own pages.")]
    pub(crate) fn page(self, page: usize) -> &'a ColumnBatch { &self.batches[page] }

    /// The key column of the probe batch.
    pub(crate) fn column(self) -> KeyView<'a, KeyColumn<'a>> { self.column }

    /// Every probe key is NULL, so none matches.
    pub(crate) fn all_null(self) -> bool {
        match self.column {
            KeyView::Direct(column) => matches!(column, KeyColumn::Nulls),
            KeyView::Selected(_, columns) => columns.iter().all(|column| matches!(column, KeyColumn::Nulls)),
        }
    }

    /// The build rows with a word key, or `None` when there are none.
    #[inline(always)]
    pub(crate) fn find_word(self, word: u64) -> Option<EqualRows<'a>> {
        let first = match &self.index.firsts {
            FirstRows::Consecutive { base, len } => {
                let at = direct_offset(word as i64, *base)?;
                if at >= *len { return None; }
                Place::new(at)?
            }
            FirstRows::Dense { base, firsts } => firsts.get(direct_offset(word as i64, *base)?)?.as_ref().copied()?,
            FirstRows::Words(slots) => FlatJoinIndex::find_hashed_word(slots, word).ok()?,
            FirstRows::Bytes(_) => return None,
        };
        Some(EqualRows { index: self.index, first })
    }

    /// The build rows whose key equals that of probe row `row`, or `None` when there are none.
    #[inline]
    pub(crate) fn find(self, row: usize) -> Option<EqualRows<'a>> {
        match self.column.cell(row) {
            KeyCell::Null => None,
            KeyCell::I64(value) => self.find_word(value as u64),
            KeyCell::Bool(value) => self.find_word(vectorized_join_step::boolean_word(value)),
            KeyCell::Bytes(bytes) =>
                Some(EqualRows { index: self.index, first: self.index.find_bytes(self.batches, bytes).ok()? }),
        }
    }

    /// Visits `(probe_row, build_position)` for a contiguous range of non-null integer probe keys when
    /// the build index has unique word keys. Returns `Ok(false)` when build keys are repeated or non-word.
    pub(crate) fn probe_unique_words_range(
        self,
        keys: &[i64],
        range: std::ops::Range<usize>,
        work: &dyn BatchWork,
        emit: impl FnMut(usize, (usize, usize)) -> Result<()>,
    ) -> Result<bool> {
        if !matches!(self.index.links, BuildLinks::Unique) {
            return Ok(false);
        }
        match &self.index.firsts {
            FirstRows::Consecutive { base, len } => {
                let (base, len) = (*base, *len);
                visit_unique_positions(keys, range, &self.index.positions, work, move |value| {
                    let at = direct_offset(value, base)?;
                    (at < len).then_some(at)
                }, emit)?;
                Ok(true)
            }
            FirstRows::Dense { base, firsts } => {
                let base = *base;
                let firsts = firsts.as_slice();
                visit_unique_positions(keys, range, &self.index.positions, work, move |value| {
                    firsts.get(direct_offset(value, base)?)?.as_ref().map(|p| p.number())
                }, emit)?;
                Ok(true)
            }
            FirstRows::Words(slots) => {
                visit_unique_positions(keys, range, &self.index.positions, work, move |value| {
                    FlatJoinIndex::find_hashed_word(slots, value as u64).ok().map(|p| p.number())
                }, emit)?;
                Ok(true)
            }
            FirstRows::Bytes(_) => Ok(false),
        }
    }

    /// Counts matches for a contiguous range of non-null integer probe keys when the build index has
    /// unique word keys. Returns `Ok(None)` when build keys are repeated or non-word.
    #[allow(clippy::indexing_slicing, reason = "Caller passes a `range` within `keys`.")]
    pub(crate) fn probe_unique_words_count(
        self,
        keys: &[i64],
        range: std::ops::Range<usize>,
        work: &dyn BatchWork,
    ) -> Result<Option<usize>> {
        if !matches!(self.index.links, BuildLinks::Unique) {
            return Ok(None);
        }
        let slice = &keys[range.clone()];
        let base_row = range.start;
        let count = match &self.index.firsts {
            FirstRows::Consecutive { base, len } => {
                let (base, len) = (*base, *len);
                let mut total = 0usize;
                for (offset, &value) in slice.iter().enumerate() {
                    work.check_cancelled_at(base_row + offset)?;
                    if direct_offset(value, base).is_some_and(|at| at < len) {
                        total += 1;
                    }
                }
                total
            }
            FirstRows::Dense { base, firsts } => {
                let base = *base;
                let firsts = firsts.as_slice();
                let mut total = 0usize;
                for (offset, &value) in slice.iter().enumerate() {
                    work.check_cancelled_at(base_row + offset)?;
                    if direct_offset(value, base).and_then(|at| firsts.get(at)).is_some_and(Option::is_some) {
                        total += 1;
                    }
                }
                total
            }
            FirstRows::Words(slots) => {
                let mut total = 0usize;
                for (offset, &value) in slice.iter().enumerate() {
                    work.check_cancelled_at(base_row + offset)?;
                    if FlatJoinIndex::find_hashed_word(slots, value as u64).is_ok() {
                        total += 1;
                    }
                }
                total
            }
            FirstRows::Bytes(_) => return Ok(None),
        };
        Ok(Some(count))
    }
}

#[inline(always)]
#[allow(clippy::indexing_slicing, reason = "Caller passes a `range` within `keys` and every ordinal is in `positions`.")]
fn visit_unique_positions(
    keys: &[i64],
    range: std::ops::Range<usize>,
    positions: &BuildPositions,
    work: &dyn BatchWork,
    lookup: impl Fn(i64) -> Option<usize>,
    mut emit: impl FnMut(usize, (usize, usize)) -> Result<()>,
) -> Result<()> {
    let slice = &keys[range.clone()];
    let base_row = range.start;
    match positions {
        BuildPositions::Page(page) => {
            let page = *page;
            for (offset, &value) in slice.iter().enumerate() {
                let row = base_row + offset;
                work.check_cancelled_at(row)?;
                if let Some(ordinal) = lookup(value) {
                    emit(row, (page, ordinal))?;
                }
            }
        }
        BuildPositions::Blocks { shift, mask } => {
            let (shift, mask) = (*shift, *mask);
            for (offset, &value) in slice.iter().enumerate() {
                let row = base_row + offset;
                work.check_cancelled_at(row)?;
                if let Some(ordinal) = lookup(value) {
                    emit(row, (ordinal >> shift, ordinal & mask))?;
                }
            }
        }
        BuildPositions::Explicit(rows) => {
            for (offset, &value) in slice.iter().enumerate() {
                let row = base_row + offset;
                work.check_cancelled_at(row)?;
                if let Some(ordinal) = lookup(value) {
                    let (page, at) = rows[ordinal];
                    emit(row, (page as usize, at as usize))?;
                }
            }
        }
    }
    Ok(())
}

/// The build rows of one key.
#[derive(Clone, Copy)]
pub(crate) struct EqualRows<'a> {
    index: &'a FlatJoinIndex,
    first: Place,
}

impl<'a> EqualRows<'a> {
    /// How many there are, at least one.
    pub(crate) fn count(self) -> usize {
        match &self.index.links {
            BuildLinks::Unique => 1,
            BuildLinks::Repeated { chains, .. } => chains.item(self.first.number()) as usize,
        }
    }

    /// Their numbers and positions in input order.
    #[inline]
    pub(crate) fn rows(self) -> impl Iterator<Item = (usize, (usize, usize))> + use<'a> {
        let index = self.index;
        let links = match &index.links {
            BuildLinks::Unique => None,
            BuildLinks::Repeated { chains, .. } => Some(chains),
        };
        std::iter::successors(Some(self.first.number()), move |&row| links?.after(row))
            .map(move |row| (row, index.positions.position(row)))
    }
}

#[cfg(test)]
mod specialized_word_tests {
    use std::sync::Arc;
    use arrow_array::{ArrayRef, Int64Array};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_columnar::Column;
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
    use super::*;

    struct Work(Arc<MemoryBudget>);
    impl BatchWork for Work {
        fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
        fn check_cancelled(&self) -> Result<()> { Ok(()) }
    }

    fn i64_batch(values: &[i64], memory: &Arc<MemoryBudget>) -> ColumnBatch {
        let logical = LogicalType::Scalar(ScalarType::I64);
        let array: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        let col = Column::Arrow {
            array,
            field: Arc::new(rtdb_columnar::to_field("k", &logical).unwrap()),
            logical: Some(logical),
        };
        ColumnBatch::settled(vec![col], values.len(), memory.reserve(4096).unwrap()).unwrap()
    }

    #[test]
    fn unique_word_probe_matches_general_lookup_for_consecutive_dense_words_and_explicit_positions() {
        let memory = MemoryBudget::new(64 << 20);
        let work = Work(Arc::clone(&memory));

        // 1. Consecutive across Blocks (power-of-two pages of len 4)
        let b_consec = vec![i64_batch(&[10, 11, 12, 13], &memory), i64_batch(&[14, 15, 16, 17], &memory)];
        // 2. Dense across Explicit (non-power-of-two page sizes 3 + 2)
        let b_dense = vec![i64_batch(&[20, 25, 22], &memory), i64_batch(&[24, 21], &memory)];
        // 3. Words (huge span forcing hashed SlotTable) on single Page
        let b_words = vec![i64_batch(&[1_000_000_000, -5_000_000_000, 42, 999_999], &memory)];
        // 4. Duplicate build keys (must return Ok(false) / Ok(None))
        let b_dup = vec![i64_batch(&[7, 8, 7, 9], &memory)];

        let probe_keys = vec![10, 17, 13, 99, 25, 21, 20, -5_000_000_000, 42, 7, 8];
        let probe = i64_batch(&probe_keys, &memory);

        for (batches, expect_unique) in [
            (&b_consec, true),
            (&b_dense, true),
            (&b_words, true),
            (&b_dup, false),
        ] {
            let total_rows: usize = batches.iter().map(|b| b.len).sum();
            let index = FlatJoinIndex::try_build(batches, 0, total_rows, &work).unwrap().unwrap();
            let mut sources = SourceReaders::for_keys(&probe, &[0], KeyColumn::Nulls, &memory).unwrap();
            let bound = index.bind(batches, &probe, 0, &mut sources, &work).unwrap().unwrap();
            let (keys, nulls) = bound.column().integer_span().unwrap();
            assert!(nulls.is_none());

            let mut expected = Vec::new();
            for row in 0..probe.len {
                if let Some(eq) = bound.find_word(keys[row] as u64) {
                    for (_, pos) in eq.rows() {
                        expected.push((row, pos));
                    }
                }
            }

            let mut fast = Vec::new();
            let handled = bound.probe_unique_words_range(keys, 0..probe.len, &work, |row, pos| {
                fast.push((row, pos));
                Ok(())
            }).unwrap();
            let fast_count = bound.probe_unique_words_count(keys, 0..probe.len, &work).unwrap();
            assert_eq!(handled, expect_unique);
            if expect_unique {
                assert_eq!(fast, expected);
                assert_eq!(fast_count, Some(expected.len()));
            } else {
                assert!(fast.is_empty());
                assert_eq!(fast_count, None);
            }
        }
    }
}
