//! The embedded retained occupancy source for the shared place census.

use std::{collections::BTreeSet, future::ready, slice};

use rtdb_index::{
    occupancy,
    read_token::{DerivedReadToken, TokenPayload, TokenSealer},
    section::{EraseMask, IndexRead, Section},
    witness::{PlaceCensusPremise, WitnessEvidence},
};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, ForbiddenKind, Kind},
    id::TableRef,
    index_key::KeyRange,
    labels::{ReaderScope, RowAccess},
    unit_digest::UnitDigest,
};

use crate::{
    filter::WitnessSelection,
    place_census::{Census, Cursor, Judgment, Page, PageToken, Predecessor, Request, Start},
    summary_witness::SummaryWitness,
};

use super::{MemoryDatabase, PredecessorView, Result, State, erasure_fingerprint};

impl MemoryDatabase {
    /// Reads one authenticated retained occupancy page under the caller's effective read scope.
    pub async fn place_census(&self, request: Request, scope: &ReaderScope) -> Result<Page> {
        request.check_limit()?;
        let sealer = TokenSealer::new(self.id);
        let (at, resume) = match request.start {
            Start::Head => (self.head, None),
            Start::At(at) => (at, None),
            Start::Resume(token) => {
                let payload = sealer.open::<PageToken>(0, &self.key, &token)?;
                let cursor = Cursor::decode(&payload)?;
                (cursor.cut.basis.position(), Some(cursor))
            }
        };
        let state = self.retained(at)?;
        let table = state.tables.get(&request.table).ok_or_else(|| crate::read::unknown_table(&request.table))?;
        if scope.for_table(table.visibility.is_some()) != RowAccess::All {
            return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
                "A complete place census needs authority over every row of the table"));
        }
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(self.id));
        let census = Census {
            table: &request.table,
            generation: table.generation,
            cut: self.timed_cut(at, state),
            incarnation: self.state.incarnation,
            scope,
            erasure: erasure_fingerprint(&erased),
        };
        // At a retained memory cut the occupancy section is immutable except for the witnessed erase mask.
        let window = census.window(resume.as_ref(), self.retention.floor.to_be_bytes(), [0; 32], request.limit)?;
        let occupancy = state.occupancy_at(&request.table.table_ref(), window.range(), at, &erased)?;
        window.page(&occupancy.read())?.seal(
            |cursor| ready(sealer.seal::<PageToken>(0, &self.key, &cursor.encode()).map(|seal| seal.into_bytes())),
            |evidence| ready(evidence.encode().and_then(|bytes| {
                let bytes = bytes.ok_or_else(DerivedReadToken::invalid)?;
                sealer.seal::<DerivedReadToken>(0, &self.key, &bytes).map(|seal| seal.into_bytes())
            })),
        ).await
    }
}

impl PredecessorView<'_> {
    pub(super) fn judge_place_census(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, premise: &PlaceCensusPremise,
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
        match predecessor.judge(&table, premise, since, |generation, since| {
            let range = occupancy::after(None);
            let held = self.db.state.occupancy_at(&table, &range, self.db.head, self.erased)?;
            occupancy::count_new(&held.read(), &range, generation, since)
        })? {
            Judgment::Invalid => Err(DerivedReadToken::invalid()),
            Judgment::Checked { conflict } => Ok(conflict),
        }
    }
}

struct Occupancy<'a> {
    sections: &'a [Section],
    cut: u64,
    mask: EraseMask,
}

impl Occupancy<'_> {
    fn read(&self) -> IndexRead<'_> { IndexRead::new(self.sections, self.cut, &self.mask) }
}

impl State {
    fn occupancy_at(
        &self, table: &TableRef, range: &KeyRange, cut: u64, erased: &BTreeSet<UnitDigest>,
    ) -> Result<Occupancy<'_>> {
        let sections = self.sections.get(&occupancy::key(table.clone())).map(slice::from_ref).unwrap_or_default();
        let mut hidden = Vec::new();
        if !erased.is_empty() {
            for entry in sections.iter().flat_map(|section| section.in_range(range)) {
                if occupancy::closed(entry, |unit| erased.contains(&UnitDigest(*unit)))? {
                    hidden.push(entry.version);
                }
            }
        }
        Ok(Occupancy { sections, cut, mask: EraseMask::new(hidden) })
    }
}
