//! Whether a binding point takes a unit, and what a carrier's write then changes at that point.
//!
//! The decision reads the record of the point alone: what stands there and what this batch bound there before. A unit is bound
//! only where nothing stands and only by a proposal, and a carrier takes no unit but the one that it names.

#![allow(unexpected_cfgs)]

#[path = "verdict_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verdict_step;
use verdict_step as step;

use rtdb_value::hash::Digest;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{probe::{BindingIntent, BindingState}, unit::BoundUnit};

/// One storage address in an owner's binding index.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct BindingPoint {
    pub cell: u64,
    pub subject: Digest,
}

/// The ordered owner's observation of this point and the exact proposed unit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BindingEvidence {
    Vacant { point: BindingPoint },
    Live { point: BindingPoint, unit: BoundUnit },
    Freezing,
    Closed,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BindingRefusal {
    Closed,
    Conflict { current: BoundUnit },
    WrongCell,
    Park,
}

/// Both verdicts attach the unit to the carrier.
/// A create additionally writes the live binding with a create-only premise at the same cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BindingDecision {
    Existing(BoundUnit),
    Create(BoundUnit),
}

/// What is recorded of the table of the attachments.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum AttachmentTable {
    Absent,
    /// It is the one that this build defines, under the label of the place.
    Exact,
    Other,
}

/// What a carrier's write changes at a binding point.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PointWrite {
    Nothing,
    /// Puts the attachment of the descendant.
    Attach,
    /// Puts the live binding, and ends the attachment whose place it takes.
    Bind { ends_attachment: bool },
}

/// Whether the unit that a carrier names is open, before the arm is judged further.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Opened {
    Open,
    /// The arm itself binds this unit at the point, so a later carrier of the arm finds it there.
    Issues(BoundUnit),
    /// The unit is not the live one, and only the live one is open.
    Conflict { current: BoundUnit },
    Closed,
    Parked,
    WrongCell,
}

#[cfg(verus_keep_ghost)]
verus! {

impl BoundUnit {
    pub closed spec fn home(self) -> u64 { self.cell }
}

impl BindingDecision {
    pub open spec fn names_unit(self) -> BoundUnit {
        match self {
            BindingDecision::Existing(unit) => unit,
            BindingDecision::Create(unit) => unit,
        }
    }
}

/// The point takes the unit: it is of the point's cell, and it stands there already or is proposed where nothing stands.
pub open spec fn takes(point: BindingPoint, intent: BindingIntent, state: BindingState) -> bool {
    &&& intent.names_descendant() is None
    &&& intent.names_unit().home() == point.cell
    &&& state == BindingState::Live(intent.names_unit()) || (state is Vacant && intent is Propose)
}

pub open spec fn decided(
    point: BindingPoint, intent: BindingIntent, state: BindingState, out: Result<BindingDecision, BindingRefusal>,
) -> bool {
    &&& out is Ok <==> takes(point, intent, state)
    &&& match out {
        Ok(BindingDecision::Existing(unit)) => unit == intent.names_unit() && state == BindingState::Live(unit),
        Ok(BindingDecision::Create(unit)) => unit == intent.names_unit() && state is Vacant,
        Err(BindingRefusal::Conflict { current }) => state == BindingState::Live(current) && current != intent.names_unit(),
        Err(BindingRefusal::WrongCell) => intent.names_unit().home() != point.cell
            || (state matches BindingState::Live(unit) && unit.home() != point.cell),
        Err(BindingRefusal::Park) => state is Freezing,
        Err(BindingRefusal::Closed) => state is Closed || intent.names_descendant() is Some
            || (state is Vacant && intent is Existing),
    }
}

/// What stands at a point.
pub(crate) struct Standing {
    pub live: bool,
    pub attachment: bool,
}

pub(crate) open spec fn after(write: PointWrite, before: Standing) -> Standing {
    match write {
        PointWrite::Nothing => before,
        PointWrite::Attach => Standing { attachment: true, ..before },
        PointWrite::Bind { ends_attachment } => Standing { live: true, attachment: before.attachment && !ends_attachment },
    }
}

/// After an attachment one stands and the binding is as it was. After a creation the binding stands without an attachment.
pub(crate) open spec fn fits(
    write: PointWrite, intent: BindingIntent, decision: BindingDecision, live: bool, attached: bool,
) -> bool {
    let before = Standing { live, attachment: attached };
    let then = after(write, before);
    if intent is Attach {
        then.attachment && then.live == live
    } else if decision is Create {
        then.live && !then.attachment
    } else {
        then == before
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BindingDecision {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.names_unit()))]
    pub fn unit(self) -> BoundUnit {
        match self {
            Self::Existing(unit) | Self::Create(unit) => unit,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BindingPoint {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures decided(self, intent, state, out)))]
    pub fn decide(self, intent: BindingIntent, state: BindingState) -> Result<BindingDecision, BindingRefusal> {
        let proposed = intent.unit();
        if intent.descendant().is_some() { return Err(BindingRefusal::Closed); }
        match state {
            BindingState::Freezing => Err(BindingRefusal::Park),
            BindingState::Closed => Err(BindingRefusal::Closed),
            _ if proposed.cell != self.cell => Err(BindingRefusal::WrongCell),
            BindingState::Live(unit) => if unit.cell != self.cell {
                Err(BindingRefusal::WrongCell)
            } else if unit.same(proposed) {
                Ok(BindingDecision::Existing(unit))
            } else {
                Err(BindingRefusal::Conflict { current: unit })
            },
            BindingState::Vacant => match intent {
                BindingIntent::Propose(unit) => Ok(BindingDecision::Create(unit)),
                _ => Err(BindingRefusal::Closed),
            },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BindingEvidence {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        BindingEvidence::Vacant { point } => out == Some(point),
        BindingEvidence::Live { point, .. } => out == Some(point),
        _ => out is None,
    }))]
    pub fn point(self) -> Option<BindingPoint> {
        match self {
            Self::Vacant { point } | Self::Live { point, .. } => Some(point),
            Self::Freezing | Self::Closed => None,
        }
    }

    /// `issued` is the unit that the batch bound at the point before. A unit that stood before the batch goes ahead of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        BindingEvidence::Vacant { point } => decided(point, intent, match issued {
            Some(unit) => BindingState::Live(unit),
            None => BindingState::Vacant,
        }, out),
        BindingEvidence::Live { point, unit } => decided(point, intent, BindingState::Live(unit), out),
        BindingEvidence::Freezing => out == Err::<BindingDecision, BindingRefusal>(BindingRefusal::Park),
        BindingEvidence::Closed => out == Err::<BindingDecision, BindingRefusal>(BindingRefusal::Closed),
    }))]
    pub fn decide(self, intent: BindingIntent, issued: Option<BoundUnit>) -> Result<BindingDecision, BindingRefusal> {
        match self {
            Self::Vacant { point } => point.decide(intent, match issued {
                Some(unit) => BindingState::Live(unit),
                None => BindingState::Vacant,
            }),
            Self::Live { point, unit } => point.decide(intent, BindingState::Live(unit)),
            Self::Freezing => Err(BindingRefusal::Park),
            Self::Closed => Err(BindingRefusal::Closed),
        }
    }
}

/// Whether the judge has to look for an attachment at the point: one is put, or the binding takes the place of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (intent is Attach || (decision is Create && intent.names_descendant() is Some)),
))]
pub(crate) fn asks_attachment(intent: BindingIntent, decision: BindingDecision) -> bool {
    intent.attach_only() || (matches!(decision, BindingDecision::Create(_)) && intent.descendant().is_some())
}

/// Whether there is a table to look in. `None` where the table is another one, or where an attachment has none to go to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(reads) => reads == (table is Exact) && !(table is Other) && (intent is Attach ==> reads),
    None => table is Other || (table is Absent && intent is Attach),
}))]
pub(crate) fn reads_attachment(intent: BindingIntent, table: AttachmentTable) -> Option<bool> {
    match table {
        AttachmentTable::Absent => if intent.attach_only() { None } else { Some(false) },
        AttachmentTable::Exact | AttachmentTable::Other => step::present_table(matches!(table, AttachmentTable::Exact)),
    }
}

/// What the write changes at the point. `attached` says that an attachment was found there, and `in_time` that the unit is not
/// dated after the clock that creates it. `None` where a binding would be created out of its time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> !(intent is Attach) && decision is Create && !in_time,
    out matches Some(write) ==> forall|live: bool| #[trigger] fits(write, intent, decision, live, attached),
))]
pub(crate) fn point_write(intent: BindingIntent, decision: BindingDecision, attached: bool, in_time: bool) -> Option<PointWrite> {
    let creates = matches!(decision, BindingDecision::Create(_));
    match step::point_effect(intent.attach_only(), creates, attached, in_time) {
        Some(step::Effect::Keep) => Some(PointWrite::Nothing),
        Some(step::Effect::Attach) => Some(PointWrite::Attach),
        Some(step::Effect::Bind(attached)) => Some(PointWrite::Bind { ends_attachment: attached }),
        None => None,
    }
}

/// Whether a unit minted at `minted` is dated no later than `skew` after `at`, all in microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (minted as int <= at as int + skew as int)))]
pub(super) fn minted_by(minted: i128, at: i64, skew: u64) -> bool { minted <= at as i128 + skew as i128 }

/// Whether the unit that `intent` names is open, by what the point answered for it. An existing unit has no date and no
/// descendant to tell a closed one by, so another live unit refuses it. For the other intents such a conflict says nothing of
/// their unit, and the pass that binds judges it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open || out is Issues ==> decided is Ok || (decided matches Err(BindingRefusal::Conflict { .. }) && !(intent is Existing)),
    out matches Opened::Issues(unit) ==> decided == Ok::<BindingDecision, BindingRefusal>(BindingDecision::Create(unit)),
    out is Issues <==> decided is Ok && decided->Ok_0 is Create && !(intent is Attach),
    out matches Opened::Conflict { current } ==> decided == Err::<BindingDecision, BindingRefusal>(BindingRefusal::Conflict { current }),
    out is Closed <==> decided == Err::<BindingDecision, BindingRefusal>(BindingRefusal::Closed),
    out is Parked <==> decided == Err::<BindingDecision, BindingRefusal>(BindingRefusal::Park),
    out is WrongCell <==> decided == Err::<BindingDecision, BindingRefusal>(BindingRefusal::WrongCell),
))]
pub(crate) fn opened(intent: BindingIntent, decided: Result<BindingDecision, BindingRefusal>) -> Opened {
    match decided {
        Ok(decision) => match step::issued_unit(intent.attach_only(), matches!(decision, BindingDecision::Create(_)), decision.unit()) {
            Some(unit) => Opened::Issues(unit),
            None => Opened::Open,
        },
        Err(BindingRefusal::Conflict { current }) => match intent {
            BindingIntent::Existing(_) => Opened::Conflict { current },
            _ => Opened::Open,
        },
        Err(BindingRefusal::Closed) => Opened::Closed,
        Err(BindingRefusal::Park) => Opened::Parked,
        Err(BindingRefusal::WrongCell) => Opened::WrongCell,
    }
}

/// Whether a unit minted at `minted` may still be proposed: no closure of an older unit has retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (horizon matches Some(first) ==> first <= minted)))]
pub(super) fn is_after(horizon: Option<i128>, minted: i128) -> bool {
    match horizon { Some(first) => first <= minted, None => true }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn only_an_existing_unit_is_refused_by_another_live_one() {
        let unit = |random| BoundUnit { cell: 7, mint_ms: [0; 6], random10: [random; 10] };
        let conflict = Err(BindingRefusal::Conflict { current: unit(2) });
        assert_eq!(opened(BindingIntent::Existing(unit(1)), conflict), Opened::Conflict { current: unit(2) });
        assert_eq!(opened(BindingIntent::Propose(unit(1)), conflict), Opened::Open);
        let created = Ok(BindingDecision::Create(unit(1)));
        let attach = BindingIntent::Attach { unit: unit(1), descendant: rtdb_value::coord::DatabaseId([2; 16]) };
        assert_eq!((opened(BindingIntent::Propose(unit(1)), created), opened(attach, created)), (Opened::Issues(unit(1)), Opened::Open));
        assert!(is_after(None, 1) && is_after(Some(5), 5) && !is_after(Some(5), 4));
    }

    /// Unrun.
    #[test]
    fn an_attachment_is_put_once_and_a_binding_takes_its_place() {
        let unit = BoundUnit { cell: 7, mint_ms: [0; 6], random10: [1; 10] };
        let descendant = rtdb_value::coord::DatabaseId([2; 16]);
        let (attach, adopt) = (BindingIntent::Attach { unit, descendant }, BindingIntent::Adopt { unit, descendant });
        let (create, existing) = (BindingDecision::Create(unit), BindingDecision::Existing(unit));
        assert_eq!(point_write(attach, create, false, false), Some(PointWrite::Attach));
        assert_eq!(point_write(attach, create, true, false), Some(PointWrite::Nothing));
        assert_eq!(point_write(adopt, create, true, true), Some(PointWrite::Bind { ends_attachment: true }));
        assert_eq!(point_write(adopt, create, true, false), None);
        assert_eq!(point_write(adopt, existing, false, false), Some(PointWrite::Nothing));
        assert!(asks_attachment(attach, existing) && asks_attachment(adopt, create));
        assert!(!asks_attachment(adopt, existing) && !asks_attachment(BindingIntent::Propose(unit), create));
        assert_eq!((reads_attachment(attach, AttachmentTable::Absent), reads_attachment(adopt, AttachmentTable::Absent)), (None, Some(false)));
    }
}
