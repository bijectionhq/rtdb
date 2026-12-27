//! Pagination and publication evidence for retained typed places.

use std::{future::Future, num::NonZeroUsize};

use rtdb_history::history_pin::HistoryPinState;
use rtdb_index::{occupancy, read_token::TokenPayload, section::IndexRead};
use rtdb_index_witness::witness::{DerivedFootprint, PlaceCensusHold, PlaceCensusPremise, PlaceCensusRangePremise, WitnessEvidence};
use rtdb_value::{
    codec::{CanonicalCodec, image},
    coord::{Cut, TimedCut, Version},
    error::{Anomaly, IncorrectKind, Kind, NotFoundKind, Result},
    id::TableRef,
    index_key::KeyRange,
    labels::{ReaderScope, RowAccess},
    order_time::OrderTime,
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};

use crate::{
    filter::{ValidSelect, WitnessSelection},
    model::{MAX_KEY_BYTES, TableName},
    summary_witness::SummaryWitness,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod place_census_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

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
        if !place_census_step::page_fits(self.limit.get(), occupancy::MAX_PAGE_PLACES) {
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

/// One sealed occupancy page and the evidence of the owners and masks that produced it.
pub struct ObservedPage {
    pub page: Page,
    /// The order time of the head that produced the page, where `page.cut` holds the time of the data.
    pub order_time: Option<OrderTime>,
    pub custody_edep: Option<u64>,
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
    const HEADER_BYTES: usize = place_census_step::header_width(Cut::WIDTH);

    pub fn encode(&self) -> Vec<u8> {
        let bytes = image(&stored::CursorHeader {
            cut: self.cut.basis.to_bytes(), system_time: self.cut.system_time.0, context: self.context,
        });
        place_census_step::cursor_bytes(bytes, &self.after)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (header, after) = stored::CursorHeader::restore(bytes).map_err(|_| PageToken::invalid())?;
        if !place_census_step::names_place(after.len(), MAX_KEY_BYTES) {
            return Err(PageToken::invalid());
        }
        let cut = TimedCut { basis: Cut::from_bytes(&header.cut)?, system_time: Timestamp(header.system_time) };
        Ok(Self { cut, context: header.context, after: after.to_vec() })
    }
}

/// A continuation is authenticated under the same database key ring as other typed read tokens.
pub struct PageToken;

impl TokenPayload for PageToken {
    const PURPOSE: &'static str = "rtdb.read/place-census-page/v1";
    const MAX_BYTES: usize = place_census_step::most_cursor_bytes(Cursor::HEADER_BYTES, MAX_KEY_BYTES);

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
        if resume.is_some_and(|cursor| !admission::retained_resume(cursor.cut == cut, cursor.context == context)) {
            return Err(PageToken::invalid());
        }
        let range = occupancy::after(resume.map(|cursor| cursor.after.as_slice()));
        Ok(Window { census: self, range, context, limit, hold: None })
    }

    fn retained_context(&self, floor: [u8; 8], inventory: [u8; 32]) -> [u8; 32] {
        // The cursor holds the cut beside this context, and the cut fixes the generation.
        let Census { table: _, generation: _, cut: _, incarnation: _, scope, erasure } = self;
        let mut stamp = Sha256::new_with_prefix(b"rtdb.read/place-census-context/v1\0");
        self.stamp_selection(&mut stamp);
        stamp.update(floor);
        stamp.update(scope.read_fingerprint());
        stamp.update(erasure);
        stamp.update(inventory);
        stamp.finalize().into()
    }

    /// The table and its incarnation. Each caller adds the other fields.
    fn stamp_selection(&self, stamp: &mut Sha256) {
        for name in [&self.table.schema, &self.table.name] {
            stamp.update(place_census_step::name_length(name.len()).to_be_bytes());
            stamp.update(name.as_bytes());
        }
        stamp.update(self.incarnation.to_be_bytes());
        stamp.update(occupancy::key(self.table.table_ref()).identity);
    }

    /// Admit a fresh cut for exactly the same named enrollment and selection.
    pub fn held_window(self, resume: Option<&Cursor>, hold: &'a PlaceCensusHold, limit: NonZeroUsize) -> Result<Window<'a>> {
        let cut = self.cut.basis;
        if !admission::held_cut(hold.from.0, cut.version().0) {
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
        if resume.is_some_and(|cursor| !admission::held_resume(
            cursor.cut.basis.database_id() == cut.database_id(), cursor.cut.basis.version().0, cut.version().0,
            cursor.context == context,
        )) {
            return Err(PageToken::invalid());
        }
        let range = occupancy::after(resume.map(|cursor| cursor.after.as_slice()));
        Ok(Window { census: self, range, context, limit, hold: Some(hold) })
    }
}

/// Resolve the live R76 feed hold, independent of file layout and renewable without changing its identity.
pub fn named_hold(name: String, pin: Option<HistoryPinState>, retained_floor: Version) -> Result<PlaceCensusHold> {
    let retired = || Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "The place census needs a live named history hold");
    let pin = pin.ok_or_else(retired)?;
    let (opened, from) = place_census_step::live_hold(
        pin.cursor_started.is_some(), pin.at, pin.after, retained_floor.0,
    ).ok_or_else(retired)?;
    Ok(PlaceCensusHold { name, opened: Version(opened), from: Version(from) })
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
        use admission::PageEnd;

        let Census { table, generation, cut, incarnation, scope, erasure } = self.census;
        let places = extents.by_ref().take(self.limit.get())
            .map(|extent| extent.map(|extent| extent.place)).collect::<Result<Vec<_>>>()?;
        let more = extents.next().transpose()?.is_some();
        let end = admission::page_end(self.hold, more, places.last().map(Vec::as_slice));
        let cursor = |after: &[u8]| Cursor { cut, context: self.context, after: after.to_vec() };
        let witness = |footprint| {
            let selection = WitnessSelection {
                table: table.clone(),
                places: Default::default(),
                families: Default::default(),
                valid: ValidSelect::All,
            };
            WitnessEvidence::new(cut, incarnation, scope, selection, footprint, cut.system_time)
        };
        let next = match end {
            PageEnd::MissingLast => return Err(PageToken::invalid()),
            PageEnd::Held(hold, after) => {
                let upper = occupancy::after(after).0;
                let range = (self.range.0.clone(), upper);
                let footprint = DerivedFootprint::place_census_range(table.table_ref(), generation, erasure, range, hold.clone());
                Evidence::Range { cursor: after.map(cursor), witness: witness(footprint) }
            }
            PageEnd::Continue(after) => Evidence::Continuation(cursor(after)),
            PageEnd::Complete => Evidence::Witness(witness(DerivedFootprint::place_census(table.table_ref(), generation, erasure))),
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
    /// Whether the table's generations, the erase state and the reader's authority at this predecessor are those the premise was
    /// sealed under.
    pub fn admits(&self, table: &TableRef, premise: &PlaceCensusPremise) -> bool {
        admission::table_admitted(
            occupancy::is_occupancy(&premise.section), &premise.section.table == table, premise.erasure == self.erasure,
            self.access == RowAccess::All, self.retained_generation, self.generation, premise.generation,
        )
    }

    /// Whether the ordered publication predecessor still admits the R81 range of `premise`: the same live named hold, a witness cut
    /// inside the hold's window and at or below the predecessor, and a census premise it admits ([`Self::admits`]). A caller that
    /// has to read the merged range first asks this before it reads, so an invalid witness never reads occupancy.
    pub fn admits_range(
        &self, table: &TableRef, premise: &PlaceCensusRangePremise, since: u64, held: Option<&PlaceCensusHold>,
    ) -> bool {
        admission::range_admitted(
            held == Some(&premise.hold), premise.hold.from.0, since, self.version.0, self.admits(table, &premise.census),
        )
    }

    /// Judge an R81 range under the same live named hold at the ordered publication predecessor.
    pub fn judge_range(
        &self, table: &TableRef, premise: &PlaceCensusRangePremise, since: u64,
        held: Option<&PlaceCensusHold>, has_new: impl FnOnce(&KeyRange, u64, u64) -> Result<bool>,
    ) -> Result<Judgment> {
        if !self.admits_range(table, premise, since, held) {
            return Ok(Judgment::Invalid);
        }
        self.judge(table, &premise.census, since, |generation, since| {
            has_new(&premise.range, generation, since).map(place_census_step::new_places)
        })
    }

    /// Judge the authenticated premise against a complete occupancy index at this predecessor.
    pub fn judge(
        &self, table: &TableRef, premise: &PlaceCensusPremise, since: u64,
        count_new: impl FnOnce(u64, u64) -> Result<u64>,
    ) -> Result<Judgment> {
        if !self.admits(table, premise) {
            return Ok(Judgment::Invalid);
        }
        let new = count_new(premise.generation, since)?;
        Ok(Judgment::Checked { conflict: admission::conflict(new, self.version.0).map(Version) })
    }
}

#[cfg(test)]
mod tests {
    //! R81 pure laws (unrun; GUESSED fixtures: cut positions, keys and the hold's window).

    use rtdb_index::{occupancy::{Extent, Frontier}, projection::VersionId, section::SignedEntry};

    use super::*;

    fn table() -> TableName { TableName::new("app", "parts").unwrap() }

    fn census<'a>(table: &'a TableName, scope: &'a ReaderScope, position: u64) -> Census<'a> {
        let cut = TimedCut { basis: Cut::new([1; 16], position), system_time: Timestamp(10) };
        Census { table, generation: 1, cut, incarnation: 1, scope, erasure: [3; 32] }
    }

    fn hold() -> PlaceCensusHold { PlaceCensusHold { name: "feed".into(), opened: Version(3), from: Version(1) } }

    fn listed(places: &[&[u8]]) -> impl Iterator<Item = Result<Extent>> + use<> {
        places.iter().map(|place| Ok(Extent { place: place.to_vec(), first: 2, last: 2 })).collect::<Vec<_>>().into_iter()
    }

    #[test]
    fn a_continuation_has_one_form_and_every_other_is_refused() {
        let cut = TimedCut { basis: Cut::new([1; 16], 5), system_time: Timestamp(-10) };
        let bytes = Cursor { cut, context: [3; 32], after: b"place".to_vec() }.encode();
        assert_eq!(bytes, [&cut.basis.to_bytes()[..], &(-10_i64).to_be_bytes(), &[3; 32], b"place"].concat());
        let read = Cursor::decode(&bytes).unwrap();
        assert_eq!((read.cut, read.context, read.after.as_slice()), (cut, [3; 32], &b"place"[..]));
        for end in 0..=Cursor::HEADER_BYTES { assert!(Cursor::decode(&bytes[..end]).is_err(), "{end}"); }
        let longest = [&bytes[..Cursor::HEADER_BYTES], &[0; MAX_KEY_BYTES]].concat();
        assert_eq!(Cursor::decode(&longest).unwrap().encode(), longest);
        assert!(Cursor::decode(&[&longest[..], &[0]].concat()).is_err());
    }

    /// R81: a held continuation binds its enrollment and never a file inventory, so a flush or a compaction between two pages leaves
    /// it good at the next, later cut; the plain R77 continuation binds the inventory, and a cut below the page's, another
    /// enrollment or another table generation is never resumed.
    #[test]
    fn a_held_continuation_survives_a_changed_file_inventory_a_plain_one_does_not() {
        let (table, scope, one) = (table(), ReaderScope::Unrestricted, NonZeroUsize::new(1).unwrap());
        let hold = hold();
        assert!(census(&table, &scope, 0).held_window(None, &hold, one).is_err());
        assert!(census(&table, &scope, 1).held_window(None, &hold, one).is_ok());
        let page = census(&table, &scope, 5).held_window(None, &hold, one).unwrap().finish(listed(&[b"a", b"b"])).unwrap();
        let Evidence::Range { cursor: Some(cursor), .. } = page.next else { panic!("a full held page carries its continuation") };
        assert_eq!(page.places, [b"a".to_vec()]);
        census(&table, &scope, 7).held_window(Some(&cursor), &hold, one).expect("a later cut resumes, whatever compacted between");
        census(&table, &scope, 5).held_window(Some(&cursor), &hold, one).expect("the same cut resumes");
        assert!(census(&table, &scope, 4).held_window(Some(&cursor), &hold, one).is_err(), "a cut below the page's is never resumed");
        let renewed = PlaceCensusHold { opened: Version(4), ..hold.clone() };
        assert!(census(&table, &scope, 7).held_window(Some(&cursor), &renewed, one).is_err(), "another enrollment is another traversal");
        let regenerated = Census { generation: 2, ..census(&table, &scope, 7) };
        assert!(regenerated.held_window(Some(&cursor), &hold, one).is_err(), "another table generation is another traversal");

        let plain = census(&table, &scope, 5).window(None, [0; 8], [1; 32], one).unwrap().finish(listed(&[b"a", b"b"])).unwrap();
        let Evidence::Continuation(cursor) = plain.next else { panic!("a full plain page carries its continuation") };
        assert!(census(&table, &scope, 5).window(Some(&cursor), [0; 8], [2; 32], one).is_err(), "a changed inventory restarts a plain census");
        census(&table, &scope, 5).window(Some(&cursor), [0; 8], [1; 32], one).expect("the same inventory resumes");
    }

    #[test]
    fn a_held_page_always_witnesses_its_range_and_only_lookahead_keeps_the_cursor() {
        let (table, scope, hold) = (table(), ReaderScope::Unrestricted, hold());
        let two = NonZeroUsize::new(2).unwrap();
        let held = census(&table, &scope, 5).held_window(None, &hold, two).unwrap();
        let plain = census(&table, &scope, 5).window(None, [0; 8], [1; 32], two).unwrap();
        let final_pages: [&[&[u8]]; 2] = [&[], &[b"a", b"b"]];
        for places in final_pages {
            assert!(matches!(held.finish(listed(places)).unwrap().next, Evidence::Range { cursor: None, .. }));
            assert!(matches!(plain.finish(listed(places)).unwrap().next, Evidence::Witness(_)));
        }
        let held_page = held.finish(listed(&[b"a", b"b", b"c"])).unwrap();
        let plain_page = plain.finish(listed(&[b"a", b"b", b"c"])).unwrap();
        assert!(matches!(held_page.next, Evidence::Range { cursor: Some(c), .. } if c.after.as_slice() == b"b"));
        assert!(matches!(plain_page.next, Evidence::Continuation(c) if c.after.as_slice() == b"b"));
        assert!(matches!(admission::page_end(Some(&hold), true, None::<&[u8]>), admission::PageEnd::MissingLast));
    }

    fn posting_at(place: &[u8], at: u64) -> SignedEntry {
        occupancy::posting(place, VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: at }, at, i64::MIN, [])
    }

    fn premise(range: KeyRange) -> PlaceCensusRangePremise {
        PlaceCensusRangePremise {
            census: PlaceCensusPremise { section: occupancy::key(table().table_ref()), generation: 1, erasure: [3; 32] },
            range, hold: hold(),
        }
    }

    /// The occupancy the closure sees at the predecessor: the postings inside the passed range only, as a range read supplies them.
    fn has_new_in(postings: &[SignedEntry]) -> impl FnOnce(&KeyRange, u64, u64) -> Result<bool> + '_ {
        move |range, generation, since| {
            let mut frontier = Frontier::for_guard();
            let inside = postings.iter().filter(|entry| rtdb_value::index_key::KeySpan::of(range).holds(&entry.key));
            frontier.offer_run(inside.map(Ok), generation)?;
            frontier.has_new(since)
        }
    }

    /// R81: the ordered range witness conflicts only on a place first put above its cut inside the passed range, under the same
    /// live enrollment, and never judges a witness whose hold, window or table state changed.
    #[test]
    fn the_range_witness_conflicts_only_inside_its_passed_range_and_under_its_original_hold() {
        let scope = ReaderScope::Unrestricted;
        let predecessor = Predecessor {
            version: Version(9), retained_generation: Some(1), generation: Some(1), erasure: [3; 32], access: scope.for_table(false),
        };
        let table = table().table_ref();
        // The page passed the keys through `m`; `c` was occupied at the cut (at 2), `e` and `z` were first put above it (at 6).
        let page = premise((occupancy::after(None).0, occupancy::after(Some(b"m")).0));
        let held = hold();
        let mut obsolete = premise(page.range.clone());
        obsolete.census.section.identity = [0; 32];
        assert!(!predecessor.admits_range(&table, &obsolete, 4, Some(&held)));
        let verdict = |postings: &[SignedEntry], held: Option<&PlaceCensusHold>, since| {
            predecessor.judge_range(&table, &page, since, held, has_new_in(postings)).unwrap()
        };
        let outside = [posting_at(b"c", 2), posting_at(b"z", 6)];
        assert!(matches!(verdict(&outside, Some(&held), 4), Judgment::Checked { conflict: None }), "a new place past the range is no conflict");
        let inside = [posting_at(b"c", 2), posting_at(b"e", 6), posting_at(b"z", 6)];
        assert!(matches!(verdict(&inside, Some(&held), 4), Judgment::Checked { conflict: Some(Version(9)) }), "a new place in the range conflicts");
        let listed_again = [posting_at(b"c", 2), posting_at(b"c", 7)];
        assert!(matches!(verdict(&listed_again, Some(&held), 4), Judgment::Checked { conflict: None }), "a later put of a listed place is no new place");
        assert!(matches!(verdict(&inside, None, 4), Judgment::Invalid), "a released hold judges nothing");
        let renewed = PlaceCensusHold { opened: Version(4), ..held.clone() };
        assert!(matches!(verdict(&inside, Some(&renewed), 4), Judgment::Invalid), "another enrollment of the name judges nothing");
        assert!(matches!(verdict(&inside, Some(&held), 0), Judgment::Invalid), "a cut below the hold's start judges nothing");
        assert!(matches!(verdict(&inside, Some(&held), 10), Judgment::Invalid), "a cut above the predecessor judges nothing");
        assert!(predecessor.admits_range(&table, &page, held.from.0, Some(&held)));
        assert!(predecessor.admits_range(&table, &page, predecessor.version.0, Some(&held)));
        assert!(predecessor.admits_range(&table, &page, 4, Some(&held)));
        for generation in [None, Some(2)] {
            let changed = Predecessor { generation, ..predecessor };
            assert!(matches!(changed.judge_range(&table, &page, 4, Some(&held), |_, _, _| {
                panic!("an invalid generation must refuse before reading occupancy")
            }).unwrap(), Judgment::Invalid));
        }
        assert!(!Predecessor { erasure: [4; 32], ..predecessor }.admits_range(&table, &page, 4, Some(&held)), "a changed erasure state judges nothing");
    }
}
