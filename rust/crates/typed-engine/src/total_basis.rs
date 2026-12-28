//! What a signed total is taken over: its places, its rows, its carries and its clocks. The read that answers a total, the
//! replay that judges the answer at a commit and the judge that follows it live each make one basis and ask it, so none selects
//! for itself.

use rtdb_typed_model::{
    filter::{Predicate, ValidSelect, WitnessSelection}, index_projection::section_keys,
    model::{IndexKind, OnExpire, KEY_PREFIX, Row, TableDef}, summary_witness::SummaryWitness, total_rule::{self, Carry},
};
use std::collections::BTreeSet;

use rtdb_index::{section::ValidSlice, total::{self, TotalFrame}};
use rtdb_index_witness::witness::WitnessEvidence;
use {rtdb_domain::scope::RowAccess, rtdb_value::timestamp::Timestamp};

#[path = "total_basis_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod total_basis_step;

pub struct TotalBasis<'a> {
    predicate: &'a Predicate,
    /// The places that the memberships of the predicate resolve to, where it has one.
    members: Option<&'a BTreeSet<Vec<u8>>>,
    access: RowAccess<'a>,
    place_is_label: bool,
    folds: bool,
    pub(crate) carry: Carry,
    pub(crate) valid: ValidSelect,
    live_at: Timestamp,
}

impl<'a> TotalBasis<'a> {
    /// The basis at `live_at`, which is the clock of `frame` for the read and follows it for a replay at a later commit. None
    /// where `kind` is no total.
    pub(crate) fn new(
        kind: &IndexKind, predicate: &'a Predicate, members: Option<&'a BTreeSet<Vec<u8>>>, frame: Option<TotalFrame>,
        live_at: Timestamp, access: RowAccess<'a>, visibility: Option<&str>,
    ) -> Option<Self> {
        let IndexKind::Total { group_by, sums, keeps_erased, on_expire, .. } = kind else { return None };
        let folds = *on_expire == OnExpire::Fold;
        let valid = match (predicate.valid, frame) {
            (ValidSelect::At(start), Some(frame)) if frame.moving_valid_time =>
                ValidSelect::At(total_rule::moved(start, frame.live_at.0, live_at.0)),
            (valid, _) => valid,
        };
        Some(Self {
            predicate, members, access, place_is_label: visibility == Some(KEY_PREFIX), folds,
            carry: total_rule::carry(folds, *keeps_erased, total_basis_step::is_measured(group_by.len(), sums.len())),
            valid, live_at,
        })
    }

    /// The basis of the total that `witness` follows, at the clock of its read. `predicate` is the witness's own selection. None
    /// where the witness follows no total of `def`.
    pub fn of_witness(
        witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, predicate: &'a Predicate, def: &TableDef, generation: u64,
        access: RowAccess<'a>, visibility: Option<&str>,
    ) -> Option<Self> {
        let footprint = witness.footprint();
        let followed = footprint.summary_section()?;
        let (name, ..) = section_keys(def, generation).find(|(.., section)| section == followed)?;
        let frame = footprint.total_time().map(|time| time.frame);
        let live_at = Timestamp(total_basis_step::clock_of(frame.map(|frame| frame.live_at.0), witness.cut().system_time.0));
        Self::new(&def.index(name)?.kind, predicate, None, frame, live_at, access, visibility)
    }

    pub(crate) fn folds_expiry(&self) -> bool { self.folds }

    pub(crate) fn window(&self) -> ValidSlice { self.valid.section_window() }

    fn admits_carry(&self, place: &[u8]) -> bool { total::admits_carry(self.access, self.place_is_label, place) }

    /// Whether the total counts what left `place`.
    pub fn carries_at(&self, place: &[u8]) -> bool {
        self.predicate.admits_place(place) && self.members.is_none_or(|members| members.contains(place)) && self.admits_carry(place)
    }

    /// Whether the total counts the rows at `place`, one of the selected places.
    pub(crate) fn reaches(&self, place: &[u8]) -> bool { total_rule::reaches(self.folds, self.admits_carry(place)) }

    /// Whether the total counts a stored row that the reader may see.
    pub(crate) fn counts(&self, row: &Row) -> bool {
        total_basis_step::is_open(self.window().width()) && self.predicate.admits_place(&row.place) && self.valid.admits(&row.valid)
            && total_rule::counts(self.folds, row.expires, self.live_at.0) && self.reaches(&row.place)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed_model::model::{TableName, ValidTime};
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;

    fn total(on_expire: OnExpire) -> IndexKind {
        IndexKind::Total { group_by: vec![], sums: vec![], keeps_erased: true, overflow: Default::default(), on_expire, bound: None }
    }

    fn row(place: &[u8], expires: Option<i64>) -> Row {
        Row { id: vec![1], place: place.to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires, columns: BTreeMap::new() }
    }

    fn at(places: &[&[u8]]) -> Predicate {
        Predicate {
            table: TableName::new("app", "events").unwrap(), partition_in: places.iter().map(|place| place.to_vec()).collect(),
            partition_prefixes: BTreeSet::new(), valid: ValidSelect::All, filter: None,
        }
    }

    #[test]
    fn a_reader_of_labels_counts_a_folding_total_only_where_the_place_is_its_label() {
        let read = BTreeSet::from([b"one".to_vec()]);
        let predicate = at(&[b"one", b"two"]);
        let basis = |on_expire, visibility| TotalBasis::new(
            &total(on_expire), &predicate, None, None, Timestamp(9), RowAccess::Labels(&read), Some(visibility),
        ).unwrap();
        let by_place = basis(OnExpire::Fold, KEY_PREFIX);
        assert!(by_place.counts(&row(b"one", Some(5))) && by_place.carries_at(b"one"));
        assert!(!by_place.counts(&row(b"two", None)) && !by_place.carries_at(b"two"));
        let by_column = basis(OnExpire::Fold, "label");
        assert!(!by_column.counts(&row(b"one", None)) && !by_column.carries_at(b"one"));
        let live = basis(OnExpire::Drop, "label");
        assert!(live.counts(&row(b"one", None)) && !live.counts(&row(b"one", Some(5))) && !live.carries_at(b"one"));
    }

    #[test]
    fn a_carry_is_counted_only_at_a_resolved_member() {
        let predicate = Predicate { partition_in: BTreeSet::new(), partition_prefixes: [b"team".to_vec()].into(), ..at(&[]) };
        let members = BTreeSet::from([b"team\0one".to_vec()]);
        let kind = total(OnExpire::Drop);
        let basis = |members| TotalBasis::new(&kind, &predicate, members, None, Timestamp(9), RowAccess::All, None).unwrap();
        assert!(basis(Some(&members)).carries_at(b"team\0one") && !basis(Some(&members)).carries_at(b"team\0two"));
        assert!(basis(None).carries_at(b"team\0two") && !basis(None).carries_at(b"other"));
    }

    #[test]
    fn a_replay_keeps_the_offset_of_a_moving_read() {
        let predicate = Predicate { valid: ValidSelect::At(5), ..at(&[b"one"]) };
        let valid = |moving, live_at| TotalBasis::new(
            &total(OnExpire::Drop), &predicate, None, Some(TotalFrame { live_at: Timestamp(10), moving_valid_time: moving }),
            Timestamp(live_at), RowAccess::All, None,
        ).unwrap().valid;
        assert_eq!((valid(true, 10), valid(true, 14), valid(false, 14)), (ValidSelect::At(5), ValidSelect::At(9), ValidSelect::At(5)));
    }
}
