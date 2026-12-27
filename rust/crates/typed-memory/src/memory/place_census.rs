//! The embedded retained occupancy source for the shared place census.

use std::{collections::BTreeSet, future::ready};

use rtdb_index::{guard_token::GuardToken, occupancy, read_token::{DerivedReadToken, TokenPayload}, section::{EraseMask, IndexRead, Section}};
use rtdb_read_token::TokenSealer;
use rtdb_index_witness::witness::{PlaceCensusHold, PlaceCensusPremise, PlaceCensusRangePremise, WitnessEvidence};
use {rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, ForbiddenKind, Kind}, id::TableRef, index_key::KeyRange, key_id::KeyId}, rtdb_domain::scope::{ScopeFilter, RowAccess}};

use rtdb_typed_model::{filter::WitnessSelection, summary_witness::SummaryWitness};
use rtdb_typed_engine::{
    place_census::{named_hold, Census, Cursor, Judgment, ObservedPage, PageToken, Predecessor, Request, Start},
    read::{ReadRefusal, ReadReport},
};

use super::{MemoryDatabase, PredecessorView, Result, State, erasure_fingerprint, retention_step};

impl MemoryDatabase {
    /// Reads one authenticated retained occupancy page under the caller's effective read scope.
    pub async fn place_census(&self, request: Request, scope: &ScopeFilter) -> Result<ObservedPage, ReadRefusal> {
        let report = ReadReport::default();
        self.census_page(request, scope, &report).await.map_err(|reason| report.refusal(reason))
    }

    /// The cut that a page reads and the cursor that it resumes from. A held page always reads the fresh head.
    fn census_start(&self, sealer: &TokenSealer, start: Start, hold: Option<&PlaceCensusHold>) -> Result<(u64, Option<Cursor>)> {
        Ok(match start {
            Start::Head => (self.head, None),
            Start::At(at) => (at, None),
            Start::Resume(token) => {
                let payload = sealer.open::<PageToken>(0, &self.key, &token)?;
                let cursor = Cursor::decode(&payload)?;
                (if hold.is_some() { self.head } else { cursor.cut.basis.position() }, Some(cursor))
            }
        })
    }

    async fn census_page(&self, request: Request, scope: &ScopeFilter, report: &ReadReport) -> Result<ObservedPage> {
        self.require_ordinary_history()?;
        request.check_limit()?;
        let sealer = TokenSealer::new(self.id);
        let hold = request.hold.map(|name| self.census_hold(name)).transpose()?;
        let (at, resume) = self.census_start(&sealer, request.start, hold.as_ref())?;
        let state = self.retained(at)?;
        report.observe_cover(state.custody_edep)?;
        let table = state.tables.get(&request.table).ok_or_else(|| rtdb_typed_engine::read::unknown_table(&request.table))?;
        require_whole_table(scope.for_table(table.visibility.is_some()))?;
        let erased = {
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            report.observe_cover(family.mask_cover(id)?)?;
            family.closed_units(id)
        };
        let census = Census {
            table: &request.table,
            generation: table.generation,
            cut: self.timed_cut(at, state),
            incarnation: self.state.incarnation,
            scope,
            erasure: erasure_fingerprint(&erased),
        };
        let page = if let Some(hold) = &hold {
            let window = census.held_window(resume.as_ref(), hold, request.limit)?;
            let mut frontier = window.frontier();
            state.census_frontier(&request.table.table_ref(), window.range(), at, table.generation, &erased, &mut frontier)?;
            window.finish(frontier.extents())?
        } else {
            // At a retained memory cut the occupancy section is immutable except for the witnessed erase mask.
            let window = census.window(resume.as_ref(), self.retention.floor.to_be_bytes(), [0; 32], request.limit)?;
            let occupancy = state.occupancy_at(&request.table.table_ref(), window.range(), at, &erased)?;
            window.page(&occupancy.read())?
        };
        let page = page.seal(
            |cursor| ready(sealer.seal::<PageToken>(0, &self.key, &cursor.encode()).map(|seal| seal.into_bytes())),
            |evidence| ready(evidence.encode().and_then(|bytes| {
                let bytes = bytes.ok_or_else(DerivedReadToken::invalid)?;
                sealer.seal::<DerivedReadToken>(0, &self.key, &bytes).map(|seal| GuardToken::sealed(seal.into_bytes()).encode())
            })),
        ).await?;
        Ok(ObservedPage { page, order_time: self.order_time(), custody_edep: report.evidence().cover })
    }

    fn census_hold(&self, name: String) -> Result<PlaceCensusHold> {
        let pin = self.retention.live_pin(&name);
        named_hold(name, pin, Version(self.retention.floor))
    }
}

fn require_whole_table(access: RowAccess<'_>) -> Result<()> {
    if !retention_step::census_scope_admitted(access == RowAccess::All) {
        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "A complete place census needs authority over every row of the table"));
    }
    Ok(())
}

impl PredecessorView<'_> {
    pub(super) fn judge_place_census(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, premise: &PlaceCensusPremise,
    ) -> Result<Option<Version>> {
        self.census_predecessor(witness, |predecessor, table, since| {
            predecessor.judge(table, premise, since, |generation, since| {
                let range = occupancy::after(None);
                let held = self.db.state.occupancy_at(table, &range, self.db.head, self.erased)?;
                occupancy::count_new(&held.read(), &range, generation, since)
            })
        })
    }

    pub(super) fn judge_place_census_range(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, premise: &PlaceCensusRangePremise,
    ) -> Result<Option<Version>> {
        let hold = self.db.census_hold(premise.hold.name.clone()).ok();
        self.census_predecessor(witness, |predecessor, table, since| {
            predecessor.judge_range(table, premise, since, hold.as_ref(), |range, generation, since| {
                let mut frontier = occupancy::Frontier::for_guard();
                self.db.state.census_frontier(table, range, self.db.head, generation, self.erased, &mut frontier)?;
                frontier.has_new(since)
            })
        })
    }

    fn census_predecessor(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
        judge: impl FnOnce(Predecessor<'_>, &TableRef, u64) -> Result<Judgment>,
    ) -> Result<Option<Version>> {
        let since = witness.cut().basis.position();
        let retained = self.db.retained(since).map_err(|_| DerivedReadToken::invalid())?;
        if self.db.timed_cut(since, retained) != witness.cut() {
            return Err(DerivedReadToken::invalid());
        }
        let name = &witness.selection().table;
        let table = name.table_ref();
        let current = self.db.state.tables.get(name);
        let predecessor = Predecessor {
            version: Version(self.db.head),
            retained_generation: retained.tables.get(name).map(|table| table.generation),
            generation: current.map(|table| table.generation),
            erasure: erasure_fingerprint(self.erased),
            access: self.scope.for_table(current.is_some_and(|table| table.visibility.is_some())),
        };
        match judge(predecessor, &table, since)? {
            Judgment::Invalid => Err(DerivedReadToken::invalid()),
            Judgment::Checked { conflict } => Ok(conflict),
        }
    }
}

struct Occupancy {
    sections: Vec<Section>,
    cut: u64,
    mask: EraseMask,
}

impl Occupancy {
    fn read(&self) -> IndexRead<'_> { IndexRead::new(&self.sections, self.cut, &self.mask) }
}

impl State {
    pub(super) fn retains_occupancy(
        &self, probe: rtdb_typed_model::reservation::OccupancyProbe<'_>, cut: u64, erased: &BTreeSet<KeyId>,
    ) -> Result<bool> {
        let Some(section) = self.sections.get(&occupancy::key(probe.table.clone())) else { return Ok(false); };
        let range = probe.range();
        let entries = section.entries_in(&range).filter(|entry| entry.at <= cut).filter_map(|entry| {
            occupancy::closed(entry, |unit| erased.contains(&KeyId(*unit))).map(|hidden| (!hidden).then_some(entry)).transpose()
        });
        occupancy::has_retained(entries, probe.generation)
    }

    fn census_frontier(
        &self, table: &TableRef, range: &KeyRange, cut: u64, generation: u64, erased: &BTreeSet<KeyId>,
        frontier: &mut occupancy::Frontier,
    ) -> Result<()> {
        let Some(section) = self.sections.get(&occupancy::key(table.clone())) else { return Ok(()); };
        let entries = section.entries_in(range).filter(|entry| entry.at <= cut).filter_map(|entry| {
            occupancy::closed(entry, |unit| erased.contains(&KeyId(*unit))).map(|hidden| (!hidden).then_some(entry)).transpose()
        });
        frontier.offer_run(entries, generation)
    }

    fn occupancy_at(
        &self, table: &TableRef, range: &KeyRange, cut: u64, erased: &BTreeSet<KeyId>,
    ) -> Result<Occupancy> {
        let sections: Vec<_> = self.sections.get(&occupancy::key(table.clone()))
            .map(|section| section.within(range)).into_iter().collect();
        let mut hidden = Vec::new();
        if !erased.is_empty() {
            for entry in sections.iter().flat_map(|section| section.entries()) {
                if occupancy::closed(entry, |unit| erased.contains(&KeyId(*unit)))? {
                    hidden.push(entry.version);
                }
            }
        }
        Ok(Occupancy { sections, cut, mask: EraseMask::new(hidden) })
    }
}
