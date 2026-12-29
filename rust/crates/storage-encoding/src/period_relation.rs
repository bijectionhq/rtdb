//! The relations of SQL:2011 periods: half-open `[lower, upper)` spans of microseconds.
//!
//! A period holds an instant when `lower <= t < upper` (`holds`, Lean `RTDB.Core.Span.mem`). `CONTAINS` of two
//! periods is `covers` (Lean `RTDB.Query.Periods.covers`, which `covers_iff` proves is containment of instants for a
//! nonempty inner period), and `OVERLAPS` and the intersection narrow the periods to the latest lower and earliest
//! upper bound (`narrow`, Lean `Span.inter`) and ask whether that is nonempty (`nonempty`, Lean `Span.nonempty`,
//! whose `nonempty_sound` makes it share an instant). Verus area `period_relation` proves the functions against the
//! specs, and link area `period_relation` proves the specs equal to the Lean definitions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A period: from its start, which it holds, up to its end, which it does not. It holds an instant, because it starts before it
/// ends. The least number is an open start, before every instant, and the greatest is an open end, after every instant.
///
/// Its bounds are private, so [`Period::new`] is the only way to a period from anywhere: a statement, a parameter, a message of
/// a client or a stored row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(try_from = "PeriodParts"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Period { lower: i64, upper: i64 }

/// The two bounds as they are stored, before they are compared.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub(crate) struct PeriodParts { pub(crate) lower: i64, pub(crate) upper: i64 }

/// A stored or received period passes the same judge as a computed one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PeriodParts {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some == spans(self.lower as int, self.upper as int),
        out matches Some(period) ==> period.ends() == (self.lower as int, self.upper as int),
    ))]
    fn into_period(self) -> Option<Period> {
        Period::new(Some(self.lower), Some(self.upper))
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl TryFrom<PeriodParts> for Period {
    type Error = rtdb_value::error::Anomaly;

    fn try_from(parts: PeriodParts) -> rtdb_value::error::Result<Self> {
        parts.into_period().ok_or_else(|| {
            rtdb_value::error::Anomaly::from_code(rtdb_value::errors::INVALID_TEMPORAL_RANGE, "A period must start before it ends")
        })
    }
}

/// The relations of two periods that a predicate names, beside `CONTAINS` and `OVERLAPS`. XTDB defines them, and
/// `STRICTLY OVERLAPS` is its name for lying strictly inside.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Relation {
    Equals, StrictlyContains, StrictlyOverlaps, Precedes, StrictlyPrecedes, ImmediatelyPrecedes, Succeeds,
    StrictlySucceeds, ImmediatelySucceeds, Lags, StrictlyLags, ImmediatelyLags, Leads, StrictlyLeads,
    ImmediatelyLeads,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the period `left` stands in `relation` to `right`, by the bounds of both. The laws of area `period_relation` say
/// it by their instants.
pub open spec fn related(relation: Relation, left: (int, int), right: (int, int)) -> bool {
    match relation {
        Relation::Equals => left == right,
        Relation::StrictlyContains => left.0 < right.0 && right.1 < left.1,
        Relation::StrictlyOverlaps => right.0 < left.0 && left.1 < right.1,
        Relation::Precedes => left.1 <= right.0,
        Relation::StrictlyPrecedes => left.1 < right.0,
        Relation::ImmediatelyPrecedes => left.1 == right.0,
        Relation::Succeeds => right.1 <= left.0,
        Relation::StrictlySucceeds => right.1 < left.0,
        Relation::ImmediatelySucceeds => right.1 == left.0,
        Relation::Lags => right.0 <= left.0 && right.1 < left.1,
        Relation::StrictlyLags => right.0 < left.0 && right.1 < left.1,
        Relation::ImmediatelyLags => right.0 == left.0 && right.1 < left.1,
        Relation::Leads => left.0 < right.0 && left.1 <= right.1,
        Relation::StrictlyLeads => left.0 < right.0 && left.1 < right.1,
        Relation::ImmediatelyLeads => left.0 < right.0 && left.1 == right.1,
    }
}

/// The period `[lower, upper)` holds the instant `point`. Lean `RTDB.Core.Span.mem`.
// lean-link: period_relation = RTDB.Core.Span.mem
pub open spec fn holds(lower: int, upper: int, point: int) -> bool {
    lower <= point && point < upper
}

/// The period `[outer_lower, outer_upper)` covers `[inner_lower, inner_upper)`. Lean `RTDB.Query.Periods.covers`.
// lean-link: period_relation = RTDB.Query.Periods.covers
pub open spec fn covers(outer_lower: int, outer_upper: int, inner_lower: int, inner_upper: int) -> bool {
    outer_lower <= inner_lower && inner_upper <= outer_upper
}

/// The period `[lower, upper)` holds an instant. Lean `RTDB.Core.Span.nonempty`.
// lean-link: period_relation = RTDB.Core.Span.nonempty
pub open spec fn spans(lower: int, upper: int) -> bool {
    lower < upper
}

}

#[cfg(verus_keep_ghost)]
verus! {

/// Where a period starts that is said to start at `from`: an open one before every instant.
pub open spec fn start_of(from: Option<i64>) -> int {
    match from { Some(from) => from as int, None => i64::MIN as int }
}

/// Where a period ends that is said to end at `to`: an open one after every instant.
pub open spec fn end_of(to: Option<i64>) -> int {
    match to { Some(to) => to as int, None => i64::MAX as int }
}

impl Period {
    /// The start and the end.
    pub closed spec fn ends(self) -> (int, int) { (self.lower as int, self.upper as int) }

    #[verifier::type_invariant]
    closed spec fn holds_an_instant(self) -> bool { spans(self.lower as int, self.upper as int) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Period {
    /// The period from `from` up to `to`, each open where it is absent, or `None` where it would hold no instant.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some == spans(start_of(from), end_of(to)),
        out matches Some(period) ==> period.ends() == (start_of(from), end_of(to)),
    ))]
    pub fn new(from: Option<i64>, to: Option<i64>) -> Option<Self> {
        let lower = match from { Some(from) => from, None => i64::MIN };
        let upper = match to { Some(to) => to, None => i64::MAX };
        if lower < upper { Some(Self { lower, upper }) } else { None }
    }

    /// The start, the least number where it is open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ends().0, spans(self.ends().0, self.ends().1)))]
    pub fn lower(self) -> i64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        self.lower
    }

    /// The end, the greatest number where it is open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ends().1, spans(self.ends().0, self.ends().1)))]
    pub fn upper(self) -> i64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        self.upper
    }
}

/// `PERIOD CONTAINS` of an instant: the period holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == holds(lower as int, upper as int, point as int),
))]
pub fn contains_point(lower: i64, upper: i64, point: i128) -> bool {
    lower as i128 <= point && point < upper as i128
}

/// `PERIOD CONTAINS` of a period: the first covers the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(outer_lower as int, outer_upper as int, inner_lower as int, inner_upper as int),
))]
pub fn contains(outer_lower: i64, outer_upper: i64, inner_lower: i64, inner_upper: i64) -> bool {
    outer_lower <= inner_lower && inner_upper <= outer_upper
}

/// The bounds of `[lower, upper)` narrowed by `[from, to)`: the later lower and the earlier upper bound, as
/// `Span.inter` reads them before it clamps an empty result.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == if lower >= from { lower } else { from },
        out.1 == if upper <= to { upper } else { to },
))]
pub fn narrow(lower: i64, upper: i64, from: i64, to: i64) -> (i64, i64) {
    (if lower >= from { lower } else { from }, if upper <= to { upper } else { to })
}

/// Whether the period `[lower, upper)` holds an instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == spans(lower as int, upper as int),
))]
pub fn nonempty(lower: i64, upper: i64) -> bool {
    lower < upper
}

/// Whether the period `[lower, upper)` stands in `relation` to `[other_lower, other_upper)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == related(relation, (lower as int, upper as int), (other_lower as int, other_upper as int)),
))]
pub fn relates(relation: Relation, lower: i64, upper: i64, other_lower: i64, other_upper: i64) -> bool {
    match relation {
        Relation::Equals => lower == other_lower && upper == other_upper,
        Relation::StrictlyContains => lower < other_lower && upper > other_upper,
        Relation::StrictlyOverlaps => lower > other_lower && upper < other_upper,
        Relation::Precedes => upper <= other_lower,
        Relation::StrictlyPrecedes => upper < other_lower,
        Relation::ImmediatelyPrecedes => upper == other_lower,
        Relation::Succeeds => lower >= other_upper,
        Relation::StrictlySucceeds => lower > other_upper,
        Relation::ImmediatelySucceeds => lower == other_upper,
        Relation::Lags => lower >= other_lower && upper > other_upper,
        Relation::StrictlyLags => lower > other_lower && upper > other_upper,
        Relation::ImmediatelyLags => lower == other_lower && upper > other_upper,
        Relation::Leads => lower < other_lower && upper <= other_upper,
        Relation::StrictlyLeads => lower < other_lower && upper < other_upper,
        Relation::ImmediatelyLeads => lower < other_lower && upper == other_upper,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn periods_are_half_open() {
        assert!(contains_point(1, 5, 1));
        assert!(!contains_point(1, 5, 5));
        assert!(contains(0, 10, 2, 10));
        assert!(!contains(0, 10, 2, 11));
        assert_eq!(narrow(0, 10, 5, 20), (5, 10));
        assert!(nonempty(5, 10));
        assert!(!nonempty(10, 10));
        assert!(relates(Relation::Precedes, 1, 5, 5, 6) && relates(Relation::ImmediatelyPrecedes, 1, 5, 5, 6));
        assert!(!relates(Relation::StrictlyPrecedes, 1, 5, 5, 6) && !relates(Relation::StrictlyOverlaps, 1, 5, 5, 6));
        assert!(relates(Relation::StrictlyOverlaps, 2, 5, 1, 6) && !relates(Relation::StrictlyOverlaps, 1, 5, 1, 6));
    }

    /// XTDB refuses a period that does not start before it ends. (Unrun.)
    #[test]
    fn a_period_starts_before_it_ends() {
        let bounds = |from, to| Period::new(from, to).map(|period| (period.lower(), period.upper()));
        assert_eq!(bounds(Some(5), Some(6)), Some((5, 6)));
        assert_eq!(bounds(None, Some(6)), Some((i64::MIN, 6)));
        assert_eq!(bounds(Some(5), None), Some((5, i64::MAX)));
        assert_eq!(bounds(None, None), Some((i64::MIN, i64::MAX)));
        for (from, to) in [(Some(5), Some(5)), (Some(6), Some(5)), (None, Some(i64::MIN)), (Some(i64::MAX), None)] {
            assert_eq!(bounds(from, to), None, "{from:?} {to:?}");
        }
        let written = serde_json::to_string(&Period::new(Some(5), Some(6))).unwrap();
        assert_eq!(written, r#"{"lower":5,"upper":6}"#);
        assert_eq!(serde_json::from_str::<Option<Period>>(&written).unwrap(), Period::new(Some(5), Some(6)));
        assert!(serde_json::from_str::<Period>(r#"{"lower":6,"upper":5}"#).is_err());
    }

    #[test]
    fn stored_periods_preserve_both_bounds_and_refuse_empty_spans() {
        for (lower, upper) in [(i64::MIN, -1), (-1, 0), (0, i64::MAX), (7, 7), (1, -1)] {
            let wire = serde_json::json!({ "lower": lower, "upper": upper });
            let decoded = serde_json::from_value::<Period>(wire);
            assert_eq!(decoded.ok().map(|p| (p.lower(), p.upper())), (lower < upper).then_some((lower, upper)));
        }
    }

    /// The rows are those of the XTDB documentation. (Unrun.)
    #[test]
    fn a_period_neither_lags_nor_leads_itself() {
        use Relation::{ImmediatelyLags, ImmediatelyLeads, Lags, Leads, StrictlyLags, StrictlyLeads};
        let held = |lower, upper| [Lags, StrictlyLags, ImmediatelyLags, Leads, StrictlyLeads, ImmediatelyLeads]
            .map(|relation| relates(relation, lower, upper, 2, 5));
        assert_eq!(held(2, 5), [false; 6]);
        assert_eq!(held(3, 6), [true, true, false, false, false, false]);
        assert_eq!(held(2, 6), [true, false, true, false, false, false]);
        assert_eq!(held(1, 4), [false, false, false, true, true, false]);
        assert_eq!(held(1, 5), [false, false, false, true, false, true]);
        assert_eq!(held(3, 5), [false; 6]);
    }
}
