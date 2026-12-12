//! Ordered seating and claim judgement for spans of one sliced family.

use std::{collections::BTreeMap, num::NonZeroU64};

use rtdb_value::{
    cell::{CellMask, CellRange, KeyHashRange},
    hash::Digest,
};
use sha2::{Digest as _, Sha256};

use crate::fence::{FenceAuthorityRefusal, FenceIncarnation, FenceIssuer, FenceNamespace, FenceRegister, LineageStamp};

pub use rtdb_value::place::{FamilyId, FamilyKey};

pub const DEFAULT_MAX_TENANCY_SPANS_PER_PLACE: usize = 1024;

/// What clients and writers use to identify a participant or decision without retaining its bytes.
pub fn digest(value: &[u8]) -> Digest {
    let mut digest = Sha256::new_with_prefix(b"rtdb/tenancy-digest/v1\0");
    digest.update(value);
    digest.finalize().into()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TenancySpan {
    pub range: KeyHashRange,
    pub participant: Digest,
    pub tenure: NonZeroU64,
    pub decision: Digest,
    pub seated_in: FenceIncarnation,
    pub claims_required: bool,
}

impl TenancySpan {
    pub fn is_seated(self, incarnation: FenceIncarnation) -> bool {
        self.seated_in == incarnation
    }
}

/// The exact predecessor span a seat change or claim names. Participant bytes have already been hashed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TenancyMatch {
    pub range: KeyHashRange,
    pub participant: Digest,
    pub tenure: NonZeroU64,
}

impl TenancyMatch {
    fn matches(self, span: TenancySpan) -> bool {
        self.range == span.range && self.participant == span.participant && self.tenure == span.tenure
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TenancySeat {
    pub range: KeyHashRange,
    pub participant: Digest,
    pub claims_required: bool,
}

/// A claim names the sliced family under its declared table and an exact seat in that family.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TenancyClaim {
    pub table: crate::model::TableName,
    pub family: Vec<u8>,
    pub expected: TenancyMatch,
}

/// A submit operand before its ordered incarnation, namespace, lineage and compare-and-replace checks.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SetTenancy {
    pub table: crate::model::TableName,
    pub family: Vec<u8>,
    pub edit: SeatEdit,
    pub issued_under: Option<FenceIssuer>,
}

/// An edit of one sliced family. The union of the seats and vacancies is the affected range set.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SeatEdit {
    pub replaced: Vec<TenancyMatch>,
    pub seats: Vec<TenancySeat>,
    pub vacate: Vec<KeyHashRange>,
    pub decision: Digest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TenancyRefusal {
    NotSliced,
    PredecessorTooNew,
    Forbidden,
    IncarnationRequired,
    IncarnationChanged,
    LineageRequired,
    LineageSuperseded,
    Authority(FenceAuthorityRefusal),
    MalformedMember,
    ExpectMismatch,
    InvalidRanges,
    SpanLimit,
    TenureChanged { current: Option<(NonZeroU64, Digest)> },
    Unseated,
    ClaimMissing,
    ClaimOutside,
}

/// The authority of the defining table and home at the ordered predecessor.
pub struct SeatPredecessor<'a> {
    pub namespace: FenceNamespace,
    pub incarnation: FenceIncarnation,
    pub fences: &'a FenceRegister,
}

impl SeatPredecessor<'_> {
    /// D1 compares issuance with the linearizable observation and P1 checks the ordered stamp floor.
    pub fn authorize(
        &self, principal: FenceNamespace, expected: Option<FenceIncarnation>, issued_under: Option<FenceIssuer>, current: &LineageStamp,
    ) -> Result<(), TenancyRefusal> {
        if self.namespace != principal {
            return Err(TenancyRefusal::Forbidden);
        }
        let expected = expected.ok_or(TenancyRefusal::IncarnationRequired)?;
        if expected != self.incarnation {
            return Err(TenancyRefusal::IncarnationChanged);
        }
        let issued_under = issued_under.ok_or(TenancyRefusal::LineageRequired)?;
        current.admit_issuer(issued_under).map_err(TenancyRefusal::Authority)?;
        if self.fences.authority(self.namespace).is_some_and(|floor| floor.admit_floor(issued_under).is_err()) {
            return Err(TenancyRefusal::LineageSuperseded);
        }
        Ok(())
    }
}

/// The ordered spans of one sliced family, keyed by their inclusive start. Vacancies have no entries.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Tenancy(BTreeMap<u32, TenancySpan>);

impl Tenancy {
    pub fn from_ordered_spans(spans: impl IntoIterator<Item = TenancySpan>) -> Result<Self, TenancyRefusal> {
        let mut state = Self::default();
        for span in spans {
            if state.0.last_key_value().is_some_and(|(_, prev)| prev.range.end() > u64::from(span.range.start())) {
                return Err(TenancyRefusal::InvalidRanges);
            }
            state.0.insert(span.range.start(), span);
        }
        Ok(state)
    }

    pub fn spans(&self) -> impl Iterator<Item = &TenancySpan> {
        self.0.values()
    }

    pub fn covering(&self, coordinate: u32) -> Option<&TenancySpan> {
        self.0.range(..=coordinate).next_back().map(|(_, span)| span)
            .filter(|span| span.range.contains(coordinate))
    }

    /// Check the exact affected predecessor spans before producing an edition at the commit version.
    pub fn replace(
        &self, edit: &SeatEdit, version: NonZeroU64, incarnation: FenceIncarnation, span_limit: usize,
    ) -> Result<Self, TenancyRefusal> {
        let mut affected: Vec<_> = edit.seats.iter().map(|seat| cells(seat.range))
            .chain(edit.vacate.iter().copied().map(cells)).collect();
        affected.sort_unstable_by_key(|range| range.start);
        if affected.is_empty() || affected.windows(2).any(|pair| pair[0].overlaps(&pair[1])) {
            return Err(TenancyRefusal::InvalidRanges);
        }
        let affected = CellMask::of(affected);
        let mut replaced = BTreeMap::new();
        for expected in &edit.replaced {
            if !affected.covers(&cells(expected.range)) {
                return Err(TenancyRefusal::InvalidRanges);
            }
            if replaced.insert(expected.range.start(), expected).is_some() {
                return Err(TenancyRefusal::ExpectMismatch);
            }
        }

        let mut next = Self::default();
        for span in self.spans() {
            if span.tenure >= version {
                return Err(TenancyRefusal::ExpectMismatch);
            }
            if affected.meets(&cells(span.range)) {
                if replaced.remove(&span.range.start()).is_none_or(|expected| !expected.matches(*span)) {
                    return Err(TenancyRefusal::ExpectMismatch);
                }
            } else {
                next.0.insert(span.range.start(), *span);
            }
        }
        if !replaced.is_empty() {
            return Err(TenancyRefusal::ExpectMismatch);
        }
        if next.0.len().saturating_add(edit.seats.len()) > span_limit {
            return Err(TenancyRefusal::SpanLimit);
        }
        for seat in &edit.seats {
            next.0.insert(seat.range.start(), TenancySpan {
                range: seat.range, participant: seat.participant, tenure: version, decision: edit.decision,
                seated_in: incarnation, claims_required: seat.claims_required,
            });
        }
        Ok(next)
    }

    /// Judge claims against this edition. The caller supplies only this family's writes in the selected arm or part.
    /// Stage and Publish both use the same test at their respective ordered predecessors.
    pub fn judge_claims(
        &self, incarnation: FenceIncarnation, claims: &[TenancyMatch], writes: impl IntoIterator<Item = u32>,
    ) -> Result<(), TenancyRefusal> {
        for claim in claims {
            let span = self.covering(claim.range.start()).copied();
            let matched = span.filter(|span| claim.matches(*span)).ok_or_else(|| TenancyRefusal::TenureChanged {
                current: span.map(|span| (span.tenure, span.decision)),
            })?;
            if !matched.is_seated(incarnation) {
                return Err(TenancyRefusal::Unseated);
            }
        }

        for coordinate in writes {
            let covered = claims.iter().any(|claim| claim.range.contains(coordinate));
            if let Some(span) = self.covering(coordinate)
                && span.claims_required
            {
                if !span.is_seated(incarnation) {
                    return Err(TenancyRefusal::Unseated);
                }
                if !covered {
                    return Err(TenancyRefusal::ClaimMissing);
                }
            }
            if !claims.is_empty() && !covered {
                return Err(TenancyRefusal::ClaimOutside);
            }
        }
        Ok(())
    }
}

fn cells(range: KeyHashRange) -> CellRange {
    CellRange { start: u64::from(range.start()), end: Some(range.end()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fence::FenceLineage;
    use rtdb_value::coord::{DatabaseId, Version};

    fn version(n: u64) -> NonZeroU64 { NonZeroU64::new(n).unwrap() }

    fn incarnation(database: u8, marker: u64) -> FenceIncarnation {
        FenceIncarnation { database: DatabaseId([database; 16]), marker: Version(marker) }
    }

    fn seat(start: u32, end: u64) -> TenancySeat {
        TenancySeat { range: KeyHashRange::new(start, end).unwrap(), participant: digest(b"participant"), claims_required: true }
    }

    fn first(seats: Vec<TenancySeat>) -> SeatEdit {
        SeatEdit { seats, vacate: vec![], replaced: vec![], decision: digest(b"assign") }
    }

    fn expect(seat: TenancySeat, tenure: u64) -> TenancyMatch {
        TenancyMatch { range: seat.range, participant: seat.participant, tenure: version(tenure) }
    }

    #[test]
    fn tenancy_family_identity_binds_group_namespace_and_name() {
        let namespace = [0x42; 32];
        let id = FamilyId::derive("g", &namespace, b"custody");
        assert_eq!(id.0, [
            0x31, 0x6d, 0xbe, 0x43, 0x34, 0xda, 0xb0, 0xa5, 0xb7, 0xec, 0xde, 0xf1, 0x2b, 0x1f, 0x99, 0x52,
            0x6f, 0x9f, 0x7e, 0x73, 0x26, 0x22, 0xbe, 0x03, 0x4b, 0xb2, 0xfb, 0xfe, 0x72, 0x6b, 0x9d, 0xc8,
        ]);
        assert_ne!(id, FamilyId::derive("g", &[0x43; 32], b"custody"));
        assert_ne!(id, FamilyId::derive("other", &namespace, b"custody"));
        assert_ne!(id, FamilyId::derive("g", &namespace, b"other"));
    }

    #[test]
    fn tenancy_replaces_exact_spans_and_rejudges_claims_at_publish() {
        let current = incarnation(1, 0);
        let parent = seat(0, 40);
        let active = Tenancy::default().replace(&first(vec![parent]), version(5), current, 2).unwrap();
        let old = expect(parent, 5);
        assert!(active.judge_claims(current, &[old], [0, 39]).is_ok());
        assert_eq!(active.replace(&first(vec![parent]), version(6), current, 2), Err(TenancyRefusal::ExpectMismatch));

        let (left, right) = (seat(0, 20), seat(20, 40));
        let split = SeatEdit { replaced: vec![old], ..first(vec![left, right]) };
        let decided = active.replace(&split, version(6), current, 2).unwrap();
        assert_eq!(decided.judge_claims(current, &[old], [3]), Err(TenancyRefusal::TenureChanged {
            current: Some((version(6), split.decision)),
        }));
        assert!(decided.judge_claims(current, &[expect(left, 6), expect(right, 6)], [10, 30]).is_ok());
        assert_eq!(decided.judge_claims(current, &[], [30]), Err(TenancyRefusal::ClaimMissing));
        assert_eq!(decided.judge_claims(current, &[expect(left, 6)], [40]), Err(TenancyRefusal::ClaimOutside));

        let vacant = SeatEdit { replaced: vec![expect(right, 6)], seats: vec![], vacate: vec![right.range], decision: digest(b"vacate") };
        let next = decided.replace(&vacant, version(7), current, 2).unwrap();
        assert_eq!(next.spans().count(), 1);
        assert_eq!(next.covering(30), None);
        assert!(next.judge_claims(current, &[], [30]).is_ok());
    }

    #[test]
    fn tenancy_inherits_unseated_spans_in_forks_and_loss_successors() {
        let parent = incarnation(1, 0);
        let range = seat(10, 20);
        let inherited = Tenancy::default().replace(&first(vec![range]), version(8), parent, 1024).unwrap();
        for successor in [incarnation(2, 0), incarnation(3, 0), incarnation(1, 10)] {
            let held = expect(range, 8);
            assert_eq!(inherited.judge_claims(successor, &[held], [10]), Err(TenancyRefusal::Unseated));
            assert_eq!(inherited.judge_claims(successor, &[], [10]), Err(TenancyRefusal::Unseated));
            let edit = SeatEdit { replaced: vec![held], ..first(vec![range]) };
            let reseated = inherited.replace(&edit, version(12), successor, 1024).unwrap();
            assert!(reseated.judge_claims(successor, &[expect(range, 12)], [10]).is_ok());
        }
    }

    #[test]
    fn tenancy_requires_the_cell_issuance_and_the_ordered_stamp_floor() {
        use crate::fence::FenceAuthority;

        let namespace = FenceNamespace([4; 32]);
        let current = incarnation(1, 0);
        let lineage = FenceLineage::first(current.database);
        let issuer = |generation, epoch| FenceIssuer { generation: version(generation), store_epoch: 0, lineage: FenceLineage { epoch, ..lineage } };
        let stamp = |issuer: FenceIssuer| LineageStamp::new(issuer, Default::default(), issuer.lineage).unwrap();
        let (old, newest, ahead) = (issuer(1, 0), issuer(2, 1), issuer(3, 2));
        let mut fences = FenceRegister::default();
        fences.restore_authority(namespace, FenceAuthority::new(newest, Some(stamp(newest))).unwrap()).unwrap();
        let predecessor = SeatPredecessor { namespace, incarnation: current, fences: &fences };
        let authorize = |principal, incarnation, issued| predecessor.authorize(principal, incarnation, issued, &stamp(newest));

        assert_eq!(authorize(namespace, None, Some(newest)), Err(TenancyRefusal::IncarnationRequired));
        assert_eq!(authorize(namespace, Some(incarnation(2, 0)), Some(newest)), Err(TenancyRefusal::IncarnationChanged));
        assert_eq!(authorize(namespace, Some(current), None), Err(TenancyRefusal::LineageRequired));
        assert_eq!(authorize(FenceNamespace([7; 32]), Some(current), Some(newest)), Err(TenancyRefusal::Forbidden));
        assert_eq!(authorize(namespace, Some(current), Some(old)), Err(TenancyRefusal::Authority(FenceAuthorityRefusal::Superseded)));
        assert_eq!(authorize(namespace, Some(current), Some(ahead)), Err(TenancyRefusal::Authority(FenceAuthorityRefusal::RegisterBehind)));
        assert_eq!(predecessor.authorize(namespace, Some(current), Some(old), &stamp(old)), Err(TenancyRefusal::LineageSuperseded));
        assert!(authorize(namespace, Some(current), Some(newest)).is_ok());
        assert!(predecessor.authorize(namespace, Some(current), Some(ahead), &stamp(ahead)).is_ok());
    }
}
