//! The index of an equi-join on one flat key column.
//!
//! [`FlatJoinIndex`] numbers the build rows in input order and links the rows of one key in that order. The first row of
//! a key stands for the key in a [`SlotTable`], with the key itself where it is a word, so that a probe reads one slot.
//! A row whose key is NULL has a number, so that an outer join can track it, but no link and no slot: a join key written
//! `=` never matches NULL.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::error::Result;

use crate::flat_keys::{HashedPlace, KeyCell, KeyColumn, KeyKind, Place};
use crate::slot_table::{SlotTable, Vacancy, bytes_hash, size_for, slot_hash, word_hash};

/// No further row has the key.
const LAST: u32 = u32::MAX;

/// What the index keeps for a build row.
#[derive(Clone, Copy)]
struct Link {
    /// The next row with the same key.
    next: u32,
    /// How many rows have the key, at its first row only.
    count: u32,
}

/// A key that is a word, and its first build row.
#[derive(Clone, Copy)]
struct WordKey {
    word: u64,
    first: Place,
}

// A free slot takes no more room than a taken one.
const _: () = assert!(size_of::<Option<WordKey>>() == 16);

/// The first build row of each key.
enum FirstRows {
    Words(SlotTable<WordKey>),
    /// Text or binary keys, which stay in the build batches.
    Bytes(SlotTable<HashedPlace>),
}

/// The build rows of a join by their flat key.
pub(crate) struct FlatJoinIndex {
    kind: KeyKind,
    key: usize,
    positions: Vec<(u32, u32)>,
    links: Vec<Link>,
    firsts: FirstRows,
    _reservation: Arc<MemoryReservation>,
}

impl FlatJoinIndex {
    /// `None` when there is no build row, when the build key is not one flat column of one kind, or when the budget does
    /// not hold the index. The caller then takes the general one.
    #[allow(clippy::indexing_slicing, reason = "The ordinals are rows that `try_build` numbered, so `positions`, `links` and `ends` hold each of them.")]
    pub(crate) fn try_build(batches: &[ColumnBatch], key: usize, rows: usize, work: &dyn BatchWork) -> Result<Option<Self>> {
        let mut kinds = batches.iter().filter(|batch| batch.len > 0).map(|batch| {
            KeyColumn::bind(batch.columns.get(key)?, batch.len)?.0
        });
        let Some(Some(kind)) = kinds.next() else { return Ok(None) };
        if kind == KeyKind::Bool || !kinds.all(|other| other == Some(kind)) || rows > i32::MAX as usize { return Ok(None); }

        let Some(size) = size_for(rows as u32) else { return Ok(None) };
        let is_bytes = matches!(kind, KeyKind::Utf8 | KeyKind::Binary);
        let slot = if is_bytes { size_of::<Option<HashedPlace>>() } else { size_of::<Option<WordKey>>() };
        let Some(bytes) = rows.checked_mul(size_of::<(u32, u32)>() + size_of::<Link>())
            .and_then(|bytes| bytes.checked_add(size.checked_mul(slot)?))
            .and_then(|bytes| bytes.checked_add(256)) else { return Ok(None) };
        let memory = work.memory();
        let Some(reservation) = memory.try_reserve(bytes) else { return Ok(None) };
        let Some(_ends) = rows.checked_mul(size_of::<u32>()).and_then(|bytes| memory.try_reserve(bytes)) else { return Ok(None) };

        let mut index = Self {
            kind,
            key,
            positions: Vec::with_capacity(rows),
            links: Vec::with_capacity(rows),
            firsts: if is_bytes { FirstRows::Bytes(SlotTable::sized(size)) } else { FirstRows::Words(SlotTable::sized(size)) },
            _reservation: reservation,
        };
        // The last row so far of each key, at the key's first row.
        let mut ends = vec![LAST; rows];
        for (page, batch) in batches.iter().enumerate().filter(|(_, batch)| batch.len > 0) {
            let Some((_, column)) = batch.columns.get(key).and_then(|column| KeyColumn::bind(column, batch.len)) else {
                return Ok(None);
            };
            for row in 0..batch.len {
                let ordinal = index.positions.len();
                work.check_cancelled_at(ordinal)?;
                index.positions.push((page as u32, row as u32));
                let cell = column.cell(row);
                index.links.push(Link { next: LAST, count: u32::from(cell != KeyCell::Null) });
                let Some(first) = index.first_of(batches, cell, ordinal)? else { continue };
                if first != ordinal {
                    index.links[ends[first] as usize].next = ordinal as u32;
                    index.links[first].count += 1;
                }
                ends[first] = ordinal as u32;
            }
        }
        Ok(Some(index))
    }

    /// The first build row with the key of build row `ordinal`, which may be that row. `None` for a NULL key.
    fn first_of(&mut self, batches: &[ColumnBatch], cell: KeyCell<'_>, ordinal: usize) -> Result<Option<usize>> {
        let found = match cell {
            KeyCell::Null => return Ok(None),
            KeyCell::Bytes(bytes) => self.find_bytes(batches, bytes),
            KeyCell::I64(value) => self.find_word(value as u64),
            KeyCell::Bool(value) => self.find_word(u64::from(value)),
        };
        let vacancy = match found {
            Ok(first) => return Ok(Some(first.number())),
            Err(vacancy) => vacancy,
        };
        let first = Place::new(ordinal).ok_or_else(crate::batch_join::size_error)?;
        match (&mut self.firsts, cell) {
            (FirstRows::Words(slots), KeyCell::I64(value)) => slots.store(vacancy, WordKey { word: value as u64, first }),
            (FirstRows::Words(slots), KeyCell::Bool(value)) => slots.store(vacancy, WordKey { word: u64::from(value), first }),
            (FirstRows::Bytes(slots), _) => {
                let hash = vacancy.hash();
                slots.store(vacancy, HashedPlace { hash, place: first });
            }
            (FirstRows::Words(_), _) => return Err(crate::broken("A build key has another kind than its index")),
        }
        Ok(Some(ordinal))
    }

    #[inline]
    #[allow(clippy::unreachable, reason = "The key kind of the index chooses its slots, and `bind` admits only probe columns of that kind.")]
    fn find_word(&self, word: u64) -> std::result::Result<Place, Vacancy> {
        let FirstRows::Words(slots) = &self.firsts else { unreachable!("verified build key") };
        slots.find(slot_hash(word_hash(word)), |key| key.word == word).map(|key| key.first)
    }

    #[inline]
    #[allow(clippy::unreachable, reason = "The key kind of the index chooses its slots, and `bind` admits only probe columns of that kind.")]
    fn find_bytes(&self, batches: &[ColumnBatch], bytes: &[u8]) -> std::result::Result<Place, Vacancy> {
        let FirstRows::Bytes(slots) = &self.firsts else { unreachable!("verified build key") };
        let hash = slot_hash(bytes_hash(bytes));
        slots.find(hash, |key| key.hash == hash && self.held_bytes(batches, key.place) == bytes).map(|key| key.place)
    }

    /// The text or binary key of build row `ordinal`, whose column was bound when the index was built.
    #[inline]
    #[allow(clippy::indexing_slicing, clippy::unreachable, reason = "`try_build` bound the Arrow key column of each page that `position` names.")]
    fn held_bytes<'b>(&self, batches: &'b [ColumnBatch], ordinal: Place) -> &'b [u8] {
        let (page, row) = self.position(ordinal.number());
        let Column::Arrow { array, .. } = &batches[page].columns[self.key] else { unreachable!("verified build key") };
        if self.kind == KeyKind::Binary { array.as_binary::<i32>().value(row) } else { array.as_string::<i32>().value(row).as_bytes() }
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "The ordinals are rows that `try_build` numbered, so `positions`, `links` and `ends` hold each of them.")]
    fn position(&self, ordinal: usize) -> (usize, usize) {
        let (page, row) = self.positions[ordinal];
        (page as usize, row as usize)
    }

    /// Reads the keys of a probe batch, or `None` when its key column has another kind or layout.
    pub(crate) fn bind<'a>(&'a self, batches: &'a [ColumnBatch], probe: &'a ColumnBatch, key: usize) -> Option<BoundProbe<'a>> {
        let (kind, column) = KeyColumn::bind(probe.columns.get(key)?, probe.len)?;
        kind.is_none_or(|kind| kind == self.kind).then_some(BoundProbe { index: self, batches, column })
    }
}

/// The key column of one probe batch against an index.
#[derive(Clone, Copy)]
pub(crate) struct BoundProbe<'a> {
    index: &'a FlatJoinIndex,
    batches: &'a [ColumnBatch],
    column: KeyColumn<'a>,
}

impl<'a> BoundProbe<'a> {
    /// A page of the build side, by its place in the positions of the index.
    #[allow(clippy::indexing_slicing, reason = "The positions of the index name only its own pages.")]
    pub(crate) fn page(self, page: usize) -> &'a ColumnBatch { &self.batches[page] }

    /// The key column of the probe batch.
    pub(crate) fn column(self) -> KeyColumn<'a> { self.column }

    /// Every probe key is NULL, so none matches.
    pub(crate) fn all_null(self) -> bool { matches!(self.column, KeyColumn::Nulls) }

    /// The build rows with a word key, or `None` when there are none.
    #[inline]
    pub(crate) fn find_word(self, word: u64) -> Option<EqualRows<'a>> {
        Some(EqualRows { index: self.index, first: self.index.find_word(word).ok()? })
    }

    /// The build rows whose key equals that of probe row `row`, or `None` when there are none.
    #[inline]
    pub(crate) fn find(self, row: usize) -> Option<EqualRows<'a>> {
        match self.column.cell(row) {
            KeyCell::Null => None,
            KeyCell::I64(value) => self.find_word(value as u64),
            KeyCell::Bool(value) => self.find_word(u64::from(value)),
            KeyCell::Bytes(bytes) =>
                Some(EqualRows { index: self.index, first: self.index.find_bytes(self.batches, bytes).ok()? }),
        }
    }
}

/// The build rows of one key.
#[derive(Clone, Copy)]
pub(crate) struct EqualRows<'a> {
    index: &'a FlatJoinIndex,
    first: Place,
}

impl<'a> EqualRows<'a> {
    /// How many there are, at least one.
    #[allow(clippy::indexing_slicing, reason = "The ordinals are rows that `try_build` numbered, so `positions`, `links` and `ends` hold each of them.")]
    pub(crate) fn count(self) -> usize { self.index.links[self.first.number()].count as usize }

    /// Their numbers and positions in input order.
    #[inline]
    #[allow(clippy::indexing_slicing, reason = "The ordinals are rows that `try_build` numbered, so `positions`, `links` and `ends` hold each of them.")]
    pub(crate) fn rows(self) -> impl Iterator<Item = (usize, (usize, usize))> + use<'a> {
        let index = self.index;
        std::iter::successors(Some(self.first.number()), move |&row| {
            Some(index.links[row].next).filter(|&next| next != LAST).map(|next| next as usize)
        }).map(move |row| (row, index.position(row)))
    }
}
