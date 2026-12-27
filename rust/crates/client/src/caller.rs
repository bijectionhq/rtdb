//! What the caller of a cell may do there, as the cell tells it.
//!
//! A read that sees only some rows is no error, and a call that lacks a right is refused only once it is made. A host that needs
//! certain rights therefore asks for this at its start, and does not serve without them.
use std::collections::BTreeMap;

use rtdb_trust::rights as trust;
use rtdb_value::{coord::DatabaseId, error::Anomaly};
use rtdb_wire::session::v1::{self as wire, effective_capabilities};

use crate::answers::malformed;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod caller_w40_step;
use caller_w40_step as step;

/// Database operations visible to a hosted caller.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessVerb { Create, Fork, Suspend, Resume, Restore, Drop, Split, RaiseFloor }

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Right { Read, Write, ReadFootprint, ReadProtected, Span, RetirePool, Erase, Export }

impl Right {
    fn granted(self) -> trust::Right {
        match self {
            Self::Read => trust::Right::Read,
            Self::Write => trust::Right::Write,
            Self::ReadFootprint => trust::Right::ReadFootprint,
            Self::ReadProtected => trust::Right::ReadProtected,
            Self::Span => trust::Right::Span,
            Self::RetirePool => trust::Right::RetirePool,
            Self::Erase => trust::Right::Erase,
            Self::Export => trust::Right::Export,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RightSet(trust::RightSet);

impl RightSet {
    pub fn only(right: Right) -> Self { Self(trust::RightSet::only(right.granted())) }
    pub fn with(self, right: Right) -> Self { Self(self.0.with(right.granted())) }
    pub fn contains(self, right: Right) -> bool { self.0.contains(right.granted()) }
    pub fn is_subset_of(self, ceiling: Self) -> bool { self.0.is_subset_of(ceiling.0) }
}

/// The rights of one caller, as one node judged them at one time. Every call is judged again.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EffectiveCapabilities {
    every_other: DatabaseGrant,
    named: BTreeMap<String, DatabaseGrant>,
    reach: Reach,
    orders: Vec<AccessVerb>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DatabaseGrant {
    pub rights: RightSet,
    /// Rights only on a database whose birth names the caller for them.
    pub rights_at_birth: RightSet,
    /// Whether the caller sees the rows of every place. Its rights then hold for every place too.
    pub all_places: bool,
    /// Whether an account may operate the whole database.
    pub control: bool,
}

impl DatabaseGrant {
    /// Whether the caller has all of `needed` at every place, whatever the birth of the database says.
    pub fn gives_everywhere(&self, needed: RightSet) -> bool { step::gives_everywhere(self.all_places, needed.is_subset_of(self.rights)) }
}

/// The databases that the grants are about.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reach {
    EveryDatabase,
    /// Only at the birth that the capability names.
    Database(DatabaseId),
    /// The feeds of key ranges, and no database as such.
    KeyRanges,
}

impl EffectiveCapabilities {
    /// The grant on the database of this name, if it is within [`Self::reach`].
    pub fn on(&self, database: &str) -> &DatabaseGrant { self.named.get(database).unwrap_or(&self.every_other) }

    /// The grant on each database that has none of its own.
    pub fn every_other(&self) -> &DatabaseGrant { &self.every_other }

    /// The databases with a grant of their own.
    pub fn named(&self) -> impl Iterator<Item = (&str, &DatabaseGrant)> { self.named.iter().map(|(name, grant)| (name.as_str(), grant)) }

    pub fn reach(&self) -> Reach { self.reach }

    /// Whether the caller may order this about what it reaches. An account orders over `rtdb.admin.v1`, which is a grant of its own.
    pub fn orders(&self, verb: AccessVerb) -> bool { self.orders.contains(&verb) }

    /// An answer without its caller, or with a right that this build does not know, settles nothing.
    pub(crate) fn told(caller: Option<wire::EffectiveCapabilities>) -> Result<Self, Anomaly> {
        let caller = caller.ok_or_else(malformed)?;
        let count = caller.named.len();
        let named = caller.named.into_iter().map(|named| Ok((named.database, grant(named.grant)?))).collect::<Result<BTreeMap<_, _>, Anomaly>>()?;
        if !step::names_each_once(named.len(), count) { return Err(malformed()); }
        Ok(Self {
            every_other: grant(caller.databases)?,
            named,
            reach: match caller.reach.ok_or_else(malformed)? {
                effective_capabilities::Reach::EveryDatabase(()) => Reach::EveryDatabase,
                effective_capabilities::Reach::DatabaseId(id) => Reach::Database(DatabaseId(id.try_into().map_err(|_| malformed())?)),
                effective_capabilities::Reach::KeyRanges(()) => Reach::KeyRanges,
            },
            orders: caller.orders.into_iter().filter_map(|number| order(number).transpose()).collect::<Result<_, _>>()?,
        })
    }
}

fn grant(grant: Option<wire::DatabaseGrant>) -> Result<DatabaseGrant, Anomaly> {
    let grant = grant.ok_or_else(malformed)?;
    Ok(DatabaseGrant {
        rights: rights(grant.rights)?, rights_at_birth: rights(grant.rights_at_birth)?, all_places: grant.all_places, control: grant.control,
    })
}

fn rights(told: Vec<i32>) -> Result<RightSet, Anomaly> {
    told.into_iter().try_fold(RightSet::default(), |set, number| Ok(right(number)?.map_or(set, |right| set.with(right))))
}

fn right(told: i32) -> Result<Option<Right>, Anomaly> {
    Ok(Some(match step::right_of(told).ok_or_else(malformed)? {
        step::ToldRight::Read => Right::Read, step::ToldRight::Write => Right::Write,
        step::ToldRight::HandoffWriter => return Ok(None), step::ToldRight::ReadFootprint => Right::ReadFootprint,
        step::ToldRight::ReadProtected => Right::ReadProtected, step::ToldRight::Span => Right::Span,
        step::ToldRight::RetirePool => Right::RetirePool, step::ToldRight::Erase => Right::Erase,
        step::ToldRight::Export => Right::Export,
    }))
}

fn order(told: i32) -> Result<Option<AccessVerb>, Anomaly> {
    Ok(Some(match step::order_of(told).ok_or_else(malformed)? {
        step::ToldOrder::Create => AccessVerb::Create, step::ToldOrder::Fork => AccessVerb::Fork,
        step::ToldOrder::Suspend => AccessVerb::Suspend, step::ToldOrder::ReadSuspension => return Ok(None),
        step::ToldOrder::Resume => AccessVerb::Resume, step::ToldOrder::Restore => AccessVerb::Restore,
        step::ToldOrder::Drop => AccessVerb::Drop, step::ToldOrder::Split => AccessVerb::Split,
        step::ToldOrder::RaiseFloor => AccessVerb::RaiseFloor,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reads(all_places: bool) -> wire::DatabaseGrant {
        wire::DatabaseGrant { rights: vec![wire::Right::Read.into()], all_places, ..Default::default() }
    }

    fn account() -> wire::EffectiveCapabilities {
        wire::EffectiveCapabilities {
            databases: Some(reads(true)),
            named: vec![wire::NamedGrant { database: "orders".into(), grant: Some(reads(false)) }],
            reach: Some(effective_capabilities::Reach::EveryDatabase(())),
            orders: Vec::new(),
        }
    }

    #[test]
    fn a_named_grant_stands_in_place_of_the_common_one() {
        let caller = EffectiveCapabilities::told(Some(account())).unwrap();
        let read = RightSet::only(Right::Read);
        assert!(caller.on("ledger").gives_everywhere(read));
        assert!(!caller.on("orders").gives_everywhere(read), "it sees some places only");
        assert!(!caller.on("ledger").gives_everywhere(read.with(Right::Write)), "it lacks a right");
        assert_eq!(caller.reach(), Reach::EveryDatabase);
    }

    #[test]
    fn each_number_of_the_wire_names_the_right_and_the_order_of_that_name() {
        for number in -1..=10 {
            let told = right(number).ok().flatten().map(|right| format!("{right:?}"));
            let sent = wire::Right::try_from(number).ok().filter(|right| !matches!(right, wire::Right::Unspecified | wire::Right::HandoffWriter));
            assert_eq!(told, sent.map(|right| format!("{right:?}")), "{number}");
            let told = order(number).ok().flatten().map(|verb| format!("{verb:?}"));
            let sent = wire::DatabaseOrder::try_from(number).ok().filter(|order| !matches!(order, wire::DatabaseOrder::Unspecified | wire::DatabaseOrder::ReadSuspension));
            assert_eq!(told, sent.map(|order| format!("{order:?}")), "{number}");
        }
    }

    #[test]
    fn a_capability_tells_its_one_database_and_its_orders() {
        let caller = EffectiveCapabilities::told(Some(wire::EffectiveCapabilities {
            named: Vec::new(), reach: Some(effective_capabilities::Reach::DatabaseId(vec![7; 16])),
            orders: vec![wire::DatabaseOrder::Restore.into()], ..account()
        })).unwrap();
        assert_eq!(caller.reach(), Reach::Database(DatabaseId([7; 16])));
        assert!(caller.orders(AccessVerb::Restore));
        assert!(!caller.orders(AccessVerb::Drop));
    }

    #[test]
    fn an_answer_that_leaves_a_part_open_settles_nothing() {
        let whole = account();
        let twice = [whole.named.clone(), whole.named.clone()].concat();
        let unknown = |right| Some(wire::DatabaseGrant { rights: vec![right], ..Default::default() });
        for told in [
            None,
            Some(wire::EffectiveCapabilities { databases: None, ..whole.clone() }),
            Some(wire::EffectiveCapabilities { databases: unknown(0), ..whole.clone() }),
            Some(wire::EffectiveCapabilities { databases: unknown(99), ..whole.clone() }),
            Some(wire::EffectiveCapabilities { named: twice, ..whole.clone() }),
            Some(wire::EffectiveCapabilities { named: vec![wire::NamedGrant::default()], ..whole.clone() }),
            Some(wire::EffectiveCapabilities { reach: None, ..whole.clone() }),
            Some(wire::EffectiveCapabilities { reach: Some(effective_capabilities::Reach::DatabaseId(vec![7; 15])), ..whole.clone() }),
            Some(wire::EffectiveCapabilities { orders: vec![0], ..whole.clone() }),
        ] {
            assert!(EffectiveCapabilities::told(told.clone()).is_err(), "{told:?}");
        }
    }
}
