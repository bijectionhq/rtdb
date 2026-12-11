//! Pagination and publication evidence for retained typed places.

use std::{future::Future, num::NonZeroUsize};

use rtdb_history::history_pin::HeldPin;
use rtdb_index::{
    occupancy,
    read_token::TokenPayload,
    section::IndexRead,
    witness::{DerivedFootprint, PlaceCensusHold, PlaceCensusPremise, PlaceCensusRangePremise, WitnessEvidence},
};
use rtdb_value::{
    coord::{Cut, TimedCut, Version},
    error::{Anomaly, IncorrectKind, Kind, NotFoundKind, Result},
    id::TableRef,
    index_key::KeyRange,
    labels::{ReaderScope, RowAccess},
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};

use crate::{
    filter::{ValidSelect, WitnessSelection},
    model::{MAX_KEY_BYTES, TableName},
    summary_witness::SummaryWitness,
};

pub enum Start {
    Head,
    At(u64),
    Resume(Vec<u8>),
}

pub struct Request {
    pub table: TableName,
    pub limit: NonZeroUsize,
    pub start: Start,
    /// The authenticated caller's folded feed hold name, as derived by `feed_pin_name`.
    pub hold: Option<String>,
}

impl Request {
    pub fn check_limit(&self) -> Result<()> {
        if self.limit.get() > occupancy::MAX_PAGE_PLACES {
            return Err(Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Place census page size exceeds its limit"));
        }
        Ok(())
    }
}

pub struct Page {
    pub cut: TimedCut,
    pub places: Vec<Vec<u8>>,
    pub next: Next,
}

pub enum Next {
    Continuation(Vec<u8>),
    Witness(Vec<u8>),
    HeldRange { continuation: Option<Vec<u8>>, witness: Vec<u8> },
}

pub struct Cursor {
    pub cut: TimedCut,
    context: [u8; 32],
    after: Vec<u8>,
}

impl Cursor {
    const HEADER_BYTES: usize = Cut::WIDTH + 8 + 32;

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(Self::HEADER_BYTES + self.after.len());
        bytes.extend(self.cut.basis.to_bytes());
        bytes.extend(self.cut.system_time.0.to_be_bytes());
        bytes.extend(self.context);
        bytes.extend(&self.after);
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (basis, rest) = bytes.split_first_chunk::<{ Cut::WIDTH }>().ok_or_else(PageToken::invalid)?;
        let (time, rest) = rest.split_first_chunk::<8>().ok_or_else(PageToken::invalid)?;
        let (context, after) = rest.split_first_chunk::<32>().ok_or_else(PageToken::invalid)?;
        if after.is_empty() || after.len() > MAX_KEY_BYTES {
            return Err(PageToken::invalid());
        }
        let cut = TimedCut {
            basis: Cut::from_bytes(basis)?,
            system_time: Timestamp(i64::from_be_bytes(*time)),
        };
        Ok(Self { cut, context: *context, after: after.to_vec() })
    }
}

/// A continuation is authenticated under the same database key ring as other typed read tokens.
pub struct PageToken;

impl TokenPayload for PageToken {
    const PURPOSE: &'static str = "rtdb.read/place-census-page/v1";
    const MAX_BYTES: usize = Cursor::HEADER_BYTES + MAX_KEY_BYTES;

    fn invalid() -> Anomaly {
        Anomaly::from_code(Kind::Incorrect(IncorrectKind::InvalidPredicate).code(),
            "The place census cursor does not match the retained selection; start a new census")
    }
}

/// The admitted selection at one cut, with the current incarnation and erase state.
pub struct Census<'a> {
    pub table: &'a TableName,
    pub generation: u64,
    pub cut: TimedCut,
    pub incarnation: u64,
    pub scope: &'a ReaderScope,
    pub erasure: [u8; 32],
}

impl<'a> Census<'a> {
    /// Bind the retained inventory before reading the next range.
    pub fn window(
        self, resume: Option<&Cursor>, floor: [u8; 8], inventory: [u8; 32], limit: NonZeroUsize,
    ) -> Result<Window<'a>> {
        let cut = self.cut;
        let context = self.retained_context(floor, inventory);
        if resume.is_some_and(|cursor| cursor.cut != cut || cursor.context != context) {
            return Err(PageToken::invalid());
        }
        let range = occupancy::after(resume.map(|cursor| cursor.after.as_slice()));
        Ok(Window { census: self, range, context, limit, hold: None })
    }

    fn retained_context(&self, floor: [u8; 8], inventory: [u8; 32]) -> [u8; 32] {
        let mut stamp = Sha256::new_with_prefix(b"rtdb.read/place-census-context/v1\0");
        self.stamp_selection(&mut stamp);
        stamp.update(floor);
        stamp.update(self.scope.read_fingerprint());
        stamp.update(self.erasure);
        stamp.update(inventory);
        stamp.finalize().into()
    }

    fn stamp_selection(&self, stamp: &mut Sha256) {
        for name in [&self.table.schema, &self.table.name] {
            stamp.update((name.len() as u64).to_be_bytes());
            stamp.update(name.as_bytes());
        }
        stamp.update(self.incarnation.to_be_bytes());
    }

    /// Admit a fresh cut for exactly the same named enrollment and selection.
    pub fn held_window(self, resume: Option<&Cursor>, hold: &'a PlaceCensusHold, limit: NonZeroUsize) -> Result<Window<'a>> {
        let cut = self.cut.basis;
        if cut.version() < hold.from {
            return Err(PageToken::invalid());
        }
        let mut stamp = Sha256::new_with_prefix(b"rtdb.read/place-census-held-context/v1\0");
        self.stamp_selection(&mut stamp);
        stamp.update(self.generation.to_be_bytes());
        stamp.update(hold.opened.0.to_be_bytes());
        stamp.update(hold.from.0.to_be_bytes());
        stamp.update(hold.name.as_bytes());
        stamp.update(self.scope.read_fingerprint());
        stamp.update(self.erasure);
        let context = stamp.finalize().into();
        if resume.is_some_and(|cursor| cursor.cut.basis.database_id() != cut.database_id()
            || cursor.cut.basis.version() > cut.version() || cursor.context != context)
        {
            return Err(PageToken::invalid());
        }
        let range = occupancy::after(resume.map(|cursor| cursor.after.as_slice()));
        Ok(Window { census: self, range, context, limit, hold: Some(hold) })
    }
}

/// Resolve the live R76 feed hold, independent of file layout and renewable without changing its identity.
pub fn named_hold(name: String, pin: Option<HeldPin>, retained_floor: Version) -> Result<PlaceCensusHold> {
    let retired = || Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "The place census needs a live named history hold");
    let pin = pin.filter(|pin| pin.cursor_started.is_none()).ok_or_else(retired)?;
    let opened = Version(pin.at.ok_or_else(retired)?);
    let from = Version(pin.after.ok_or_else(retired)?);
    if from < retained_floor { return Err(retired()); }
    Ok(PlaceCensusHold { name, opened, from })
}

pub struct Window<'a> {
    census: Census<'a>,
    range: KeyRange,
    context: [u8; 32],
    limit: NonZeroUsize,
    hold: Option<&'a PlaceCensusHold>,
}

pub type CensusWitness = WitnessEvidence<WitnessSelection, SummaryWitness>;

enum Evidence {
    Continuation(Cursor),
    Witness(CensusWitness),
    Range { cursor: Option<Cursor>, witness: CensusWitness },
}

pub struct UnsealedPage {
    cut: TimedCut,
    places: Vec<Vec<u8>>,
    next: Evidence,
}

impl Window<'_> {
    pub fn range(&self) -> &KeyRange { &self.range }

    pub fn frontier(&self) -> occupancy::Frontier {
        occupancy::Frontier::for_page(self.limit)
    }

    pub fn page(&self, read: &IndexRead<'_>) -> Result<UnsealedPage> {
        self.finish(occupancy::extents(read, &self.range, self.census.generation))
    }

    pub fn finish(&self, mut extents: impl Iterator<Item = Result<occupancy::Extent>>) -> Result<UnsealedPage> {
        let Census { table, generation, cut, incarnation, scope, erasure } = self.census;
        let places = extents.by_ref().take(self.limit.get())
            .map(|extent| extent.map(|extent| extent.place)).collect::<Result<Vec<_>>>()?;
        let cursor = if extents.next().transpose()?.is_some() {
            let after = places.last().ok_or_else(PageToken::invalid)?.clone();
            Some(Cursor { cut, context: self.context, after })
        } else {
            None
        };
        let witness = |footprint| {
            let selection = WitnessSelection {
                table: table.clone(),
                places: Default::default(),
                families: Default::default(),
                valid: ValidSelect::All,
            };
            WitnessEvidence::new(cut, incarnation, scope, selection, footprint, cut.system_time)
        };
        let next = match (self.hold, cursor) {
            (Some(hold), cursor) => {
                let upper = occupancy::after(cursor.as_ref().map(|cursor| cursor.after.as_slice())).0;
                let range = (self.range.0.clone(), upper);
                let footprint = DerivedFootprint::place_census_range(table.table_ref(), generation, erasure, range, hold.clone());
                Evidence::Range { cursor, witness: witness(footprint) }
            }
            (None, Some(cursor)) => Evidence::Continuation(cursor),
            (None, None) => Evidence::Witness(witness(DerivedFootprint::place_census(table.table_ref(), generation, erasure))),
        };
        Ok(UnsealedPage { cut, places, next })
    }
}

impl UnsealedPage {
    pub async fn seal<SealCursor, SealWitness>(
        self, cursor: impl FnOnce(Cursor) -> SealCursor, witness: impl FnOnce(CensusWitness) -> SealWitness,
    ) -> Result<Page>
    where
        SealCursor: Future<Output = Result<Vec<u8>>>,
        SealWitness: Future<Output = Result<Vec<u8>>>,
    {
        let next = match self.next {
            Evidence::Continuation(evidence) => Next::Continuation(cursor(evidence).await?),
            Evidence::Witness(evidence) => Next::Witness(witness(evidence).await?),
            Evidence::Range { cursor: continuation, witness: evidence } => {
                let continuation = match continuation {
                    Some(continuation) => Some(cursor(continuation).await?),
                    None => None,
                };
                Next::HeldRange { continuation, witness: witness(evidence).await? }
            }
        };
        Ok(Page { cut: self.cut, places: self.places, next })
    }
}

/// Table evidence at the witness's admitted cut and at the ordered predecessor.
pub struct Predecessor<'a> {
    pub version: Version,
    pub retained_generation: Option<u64>,
    pub generation: Option<u64>,
    pub erasure: [u8; 32],
    pub access: RowAccess<'a>,
}

pub enum Judgment {
    Invalid,
    Checked { conflict: Option<Version> },
}

impl Predecessor<'_> {
    /// Judge an R81 range under the same live named hold at the ordered publication predecessor.
    pub fn judge_range(
        &self, table: &TableRef, premise: &PlaceCensusRangePremise, since: u64,
        held: Option<&PlaceCensusHold>, has_new: impl FnOnce(&KeyRange, u64, u64) -> Result<bool>,
    ) -> Result<Judgment> {
        if held != Some(&premise.hold) || since < premise.hold.from.0 || since > self.version.0 {
            return Ok(Judgment::Invalid);
        }
        self.judge(table, &premise.census, since, |generation, since| {
            has_new(&premise.range, generation, since).map(u64::from)
        })
    }

    /// Judge the authenticated premise against a complete occupancy index at this predecessor.
    pub fn judge(
        &self, table: &TableRef, premise: &PlaceCensusPremise, since: u64,
        count_new: impl FnOnce(u64, u64) -> Result<u64>,
    ) -> Result<Judgment> {
        if &premise.section.table != table || premise.erasure != self.erasure
            || self.retained_generation != Some(premise.generation) || self.generation != Some(premise.generation)
            || self.access != RowAccess::All
        {
            return Ok(Judgment::Invalid);
        }
        let new = count_new(premise.generation, since)?;
        Ok(Judgment::Checked { conflict: (new != 0).then_some(self.version) })
    }
}
