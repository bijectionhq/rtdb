//! Who outside an erase still reads an object that the erase would puncture.
//!
//! The walk hands out one database at a time and takes its answer back before it goes on. Only a walk that ended makes a
//! [`PunctureScope`], so no caller can skip a database that it reached, and one whose birth is open ends the walk without
//! a scope. The order in which its answers hold is the one of every walk ([`crate::reading_order::onward`]).

use std::{collections::BTreeSet, ops::ControlFlow};

use rtdb_blob::Dated;
use rtdb_unit_contract::key::ObjectKey;
use uuid::Uuid;

use crate::{outside_step::{self, Cut, Found, cut, noted}, reading_order::{Reading, Word}, readings::{Readings, Relatives, StillChanging}};

/// Scope of databases whose files an erase pass may puncture (Pass D §3.4 step 4).
///
/// Objects reached by any database outside the erase's subtree keep successors and are never punctured.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PunctureScope {
    outside_reached: BTreeSet<ObjectKey>,
}

impl PunctureScope {
    pub fn may_puncture(&self, object: &ObjectKey) -> bool {
        !self.outside_reached.contains(object)
    }

    /// Decides whether `object` may be punctured, returning `None` if reached outside scope or if no
    /// pages are selected (never `Keep`, never empty).
    pub fn decide(&self, object: &ObjectKey, pages: BTreeSet<u32>, whole_object: bool) -> Option<super::PuncturePlan> {
        match cut(!self.may_puncture(object), whole_object, !pages.is_empty()) {
            Cut::Nothing => None,
            Cut::Pages => Some(super::PuncturePlan::Pages(pages)),
            Cut::Whole => Some(super::PuncturePlan::Whole),
        }
    }
}

/// What a pass found of a database that the erase does not cover.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OutsideMember {
    /// The objects that its roots name.
    Reads(BTreeSet<ObjectKey>),
    /// No root object was found, and nothing refuses its birth: an attempt may still bear it with the files it shares.
    Unborn,
    /// It has no root and gets none any more. A successor can have taken its files over since the births were listed.
    Ended,
    /// It reads nothing now, or the erase reaches it through the database that bore it.
    ReadsNothing,
}

/// A birth that is open decides who reads the files, so nothing is punctured before it is settled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BirthUnderWay {
    pub child: Uuid,
}

/// Active: the databases read so far from those an erase covers, over the births whose catalogs share one of its objects.
#[derive(Debug)]
pub struct OutsideWalk {
    inside: BTreeSet<Uuid>,
    /// The objects that no outside database was found to read.
    wanted: BTreeSet<ObjectKey>,
    readings: Readings,
    /// The visited databases whose births are listed again.
    relist: Vec<Uuid>,
    reached: BTreeSet<ObjectKey>,
    limit: usize,
}

#[derive(Debug)]
pub enum OutsideStep {
    /// Every database that shares an object was visited, or every object has an outside reader.
    Done(PunctureScope),
    Visit(Visit),
    /// The births of a visited database are listed again.
    Relist(Visited),
    /// The family is larger than one walk may visit.
    TooMany,
    /// The family changed in every round that one walk may take.
    StillChanging(StillChanging),
}

/// One database that awaits its answer.
#[derive(Debug)]
pub struct Visit {
    walk: OutsideWalk,
    database: Uuid,
}

/// One database that was answered. Its births lead on.
#[derive(Debug)]
pub struct Visited {
    walk: OutsideWalk,
    database: Uuid,
    /// `None` when only its births are listed again.
    answer: Option<Dated<Word>>,
}

impl OutsideWalk {
    /// A walk from the databases `inside` the erase for the readers of `wanted`. It visits at most `limit` databases.
    pub fn new(inside: BTreeSet<Uuid>, wanted: BTreeSet<ObjectKey>, limit: usize) -> Self {
        Self { readings: Readings::of(inside.iter().copied()), inside, wanted, relist: Vec::new(), reached: BTreeSet::new(), limit }
    }

    pub fn step(mut self) -> OutsideStep {
        while !self.wanted.is_empty() {
            match self.advance() {
                ControlFlow::Continue(walk) => self = walk,
                ControlFlow::Break(stop) => return stop,
            }
        }
        // Once every object has an outside reader, none may be punctured, whoever else reads it.
        self.done()
    }

    fn done(self) -> OutsideStep {
        OutsideStep::Done(PunctureScope { outside_reached: self.reached })
    }

    fn advance(mut self) -> ControlFlow<OutsideStep, Self> {
        if let Some(database) = self.readings.unread() {
            return ControlFlow::Break(self.visit(database));
        }
        if let Some(database) = self.relist.pop() {
            return ControlFlow::Break(OutsideStep::Relist(Visited { walk: self, database, answer: None }));
        }
        self.round()
    }

    fn round(mut self) -> ControlFlow<OutsideStep, Self> {
        let work = self.readings.next_round().map_err(OutsideStep::StillChanging)
            .and_then(|round| outside_step::outside_round(round).map_err(|due| unsettled(&due)));
        match work {
            Ok(Some(owners)) => {
                self.relist = owners;
                ControlFlow::Continue(self)
            }
            Ok(None) => ControlFlow::Break(self.done()),
            Err(stop) => ControlFlow::Break(stop),
        }
    }

    fn visit(self, database: Uuid) -> OutsideStep {
        if outside_step::visit_allowed(self.readings.len(), self.limit) {
            OutsideStep::Visit(Visit { walk: self, database })
        } else {
            OutsideStep::TooMany
        }
    }
}

/// The end of a walk whose round still asks for one of `due`.
fn unsettled(due: &[Uuid]) -> OutsideStep {
    due.first().map_or(OutsideStep::TooMany, |&database| OutsideStep::StillChanging(StillChanging { database }))
}

impl OutsideMember {
    fn observation(&self) -> Found {
        match self {
            Self::Reads(_) => Found::Reads,
            Self::Unborn => Found::Unborn,
            Self::Ended => Found::Ended,
            Self::ReadsNothing => Found::ReadsNothing,
        }
    }
}

impl Visit {
    pub fn database(&self) -> Uuid { self.database }

    pub fn is_inside(&self) -> bool { self.walk.inside.contains(&self.database) }

    /// Skips a database that the erase covers. `under_way` are the children that it still holds an open fork edge for and that
    /// the erase does not reach through it. They are read before its births: an edge that is gone by then left a birth
    /// reference behind, or its attempt was refused for good. A disposed ancestor counts as ended: the successor of its loss
    /// is named by the owner of its birth catalog, and a list from before can lack it.
    pub fn inside(self, under_way: Dated<BTreeSet<Uuid>>) -> Result<Visited, BirthUnderWay> {
        let outside = under_way.iter().copied().find(|child| !self.walk.inside.contains(child));
        let Some(word) = noted(Found::Covered { under_way: outside.is_some() }) else {
            return Err(BirthUnderWay { child: outside.unwrap_or(self.database) });
        };
        Ok(self.visited(under_way.map(|_| word)))
    }

    /// Takes what was found of a database that the erase does not cover. One that reads nothing can have been disposed, so it
    /// counts as ended too.
    pub fn outside(mut self, found: Dated<OutsideMember>) -> Result<Visited, BirthUnderWay> {
        let word = outside_step::outside_word(found.observation(), self.database)
            .map_err(|child| BirthUnderWay { child })?;
        let answer = found.clone().map(|_| word);
        if let OutsideMember::Reads(objects) = found.into_value() {
            self.walk.wanted.retain(|object| !objects.contains(object));
            self.walk.reached.extend(objects);
        }
        Ok(self.visited(answer))
    }

    fn visited(self, answer: Dated<Word>) -> Visited {
        let Self { walk, database } = self;
        Visited { walk, database, answer: Some(answer) }
    }
}

impl Visited {
    pub fn database(&self) -> Uuid { self.database }

    /// The objects that a birth has to share to lead on.
    pub fn wanted(&self) -> &BTreeSet<ObjectKey> { &self.walk.wanted }

    pub fn readings(&self) -> &Readings { &self.walk.readings }

    /// Goes on with `relatives`.
    pub fn follow(mut self, relatives: Dated<Relatives>) -> OutsideWalk {
        let readings = &mut self.walk.readings;
        match &self.answer {
            Some(answer) => {
                let reading = Reading::of(**answer, answer, &relatives);
                readings.record(self.database, reading, relatives.into_value());
            }
            None => readings.relist(self.database, relatives),
        }
        self.walk
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PuncturePlan, fixtures::dated};

    const ISSUER: Uuid = Uuid::from_u128(1);
    const PARENT: Uuid = Uuid::from_u128(2);
    const FORK: Uuid = Uuid::from_u128(3);

    fn key(name: &str) -> ObjectKey { ObjectKey::new(name).unwrap() }

    fn births(children: impl IntoIterator<Item = Uuid>) -> Dated<Relatives> {
        dated(Relatives { parent: None, children: children.into_iter().collect() })
    }

    fn born_of(parent: Uuid) -> Dated<Relatives> { dated(Relatives { parent: Some(parent), children: Vec::new() }) }

    fn edges(children: impl IntoIterator<Item = Uuid>) -> Dated<BTreeSet<Uuid>> { dated(children.into_iter().collect()) }

    fn reads(object: &str) -> Dated<OutsideMember> { dated(OutsideMember::Reads(BTreeSet::from([key(object)]))) }

    fn visit(walk: OutsideWalk) -> Visit {
        match walk.step() {
            OutsideStep::Visit(visit) => visit,
            other => panic!("expected a visit, got {other:?}"),
        }
    }

    fn scope(walk: OutsideWalk) -> PunctureScope {
        match walk.step() {
            OutsideStep::Done(scope) => scope,
            other => panic!("expected a scope, got {other:?}"),
        }
    }

    #[test]
    fn puncture_scope_never_punctures_outside_reached_or_empty_pages() {
        let walk = OutsideWalk::new(BTreeSet::from([ISSUER]), BTreeSet::from([key("shared"), key("owned")]), 9);
        let walk = visit(walk).inside(edges([])).unwrap().follow(births([FORK]));
        let walk = visit(walk).outside(reads("shared")).unwrap().follow(born_of(ISSUER));
        let scope = scope(walk);
        assert_eq!(scope.decide(&key("shared"), BTreeSet::from([0]), false), None);
        assert_eq!(scope.decide(&key("shared"), BTreeSet::new(), true), None);
        assert_eq!(scope.decide(&key("owned"), BTreeSet::new(), false), None);
        assert_eq!(
            scope.decide(&key("owned"), BTreeSet::from([1, 3]), false),
            Some(PuncturePlan::Pages(BTreeSet::from([1, 3]))),
        );
        assert_eq!(scope.decide(&key("owned"), BTreeSet::new(), true), Some(PuncturePlan::Whole));
    }

    #[test]
    fn a_birth_under_way_ends_the_walk_without_a_scope() {
        let start = || OutsideWalk::new(BTreeSet::from([ISSUER, PARENT]), BTreeSet::from([key("shared")]), 9);
        let first = visit(start());
        assert!(first.is_inside());
        assert_eq!(first.inside(edges([FORK])).unwrap_err(), BirthUnderWay { child: FORK }, "the edge of a skipped ancestor");
        let walk = visit(start()).inside(edges([ISSUER])).unwrap().follow(births([FORK]));
        let fork = visit(walk);
        assert_eq!((fork.database(), fork.is_inside()), (FORK, false));
        assert_eq!(fork.outside(dated(OutsideMember::Unborn)).unwrap_err(), BirthUnderWay { child: FORK });
    }

    /// A lost fork that never flushed and its successor borrow from one owner, and the list from before the end lacks the
    /// successor.
    #[test]
    fn the_births_are_listed_again_after_a_database_was_found_ended() {
        const SUCCESSOR: Uuid = Uuid::from_u128(4);
        let walk = OutsideWalk::new(BTreeSet::from([ISSUER]), BTreeSet::from([key("shared")]), 9);
        let walk = visit(walk).inside(edges([])).unwrap().follow(births([FORK]));
        let mut walk = visit(walk).outside(dated(OutsideMember::Ended)).unwrap().follow(births([]));
        let mut listed_again = BTreeSet::new();
        let successor = loop {
            match walk.step() {
                OutsideStep::Relist(listed) => {
                    listed_again.insert(listed.database());
                    let found = (listed.database() == ISSUER).then_some(SUCCESSOR);
                    walk = listed.follow(births(found));
                }
                OutsideStep::Visit(visit) => break visit,
                other => panic!("the successor was not found: {other:?}"),
            }
        };
        assert_eq!(listed_again, BTreeSet::from([ISSUER]), "only the list that names the ended one is too old");
        assert_eq!(successor.database(), SUCCESSOR);
        let walk = successor.outside(reads("shared")).unwrap().follow(births([]));
        assert!(!scope(walk).may_puncture(&key("shared")));
    }

    /// The owner and the lost ancestor of the issuer are both skipped. The successor of the loss was referenced after the
    /// owner's births were listed and before the edges of the lost one were read.
    #[test]
    fn a_skipped_ancestor_that_was_lost_has_its_owner_listed_again() {
        const OWNER: Uuid = Uuid::from_u128(9);
        const SUCCESSOR: Uuid = Uuid::from_u128(4);
        let walk = OutsideWalk::new(BTreeSet::from([ISSUER, PARENT, OWNER]), BTreeSet::from([key("shared")]), 9);
        let owner = visit(walk);
        assert_eq!(owner.database(), OWNER);
        let lost = visit(owner.inside(edges([])).unwrap().follow(births([PARENT])));
        assert_eq!(lost.database(), PARENT);
        let issuer = visit(lost.inside(edges([])).unwrap().follow(births([ISSUER])));
        let mut walk = issuer.inside(edges([])).unwrap().follow(births([]));
        let successor = loop {
            match walk.step() {
                OutsideStep::Relist(listed) => {
                    let found = (listed.database() == OWNER).then_some(SUCCESSOR);
                    walk = listed.follow(births(found));
                }
                OutsideStep::Visit(visit) => break visit,
                other => panic!("the successor was not found: {other:?}"),
            }
        };
        assert_eq!(successor.database(), SUCCESSOR);
    }

    /// Every new list names another database that has ended, which makes that list too old.
    #[test]
    fn a_walk_over_a_family_that_never_rests_ends_and_names_who_was_still_changing() {
        let walk = OutsideWalk::new(BTreeSet::from([ISSUER]), BTreeSet::from([key("shared")]), usize::MAX);
        let mut walk = visit(walk).inside(edges([])).unwrap().follow(births([Uuid::from_u128(100)]));
        let mut born = 100;
        let changing = loop {
            walk = match walk.step() {
                OutsideStep::Visit(visit) => visit.outside(dated(OutsideMember::ReadsNothing)).unwrap().follow(births([])),
                OutsideStep::Relist(listed) => {
                    born += 1;
                    listed.follow(births([Uuid::from_u128(born)]))
                }
                OutsideStep::StillChanging(changing) => break changing,
                other => panic!("a scope over a family that never rested: {other:?}"),
            };
        };
        assert_eq!(changing, StillChanging { database: ISSUER });
        assert_eq!(born, 100 + crate::MAX_ROUNDS as u128);
    }

    #[test]
    fn a_walk_ends_once_every_object_is_read_outside_and_stops_at_its_limit() {
        let walk = OutsideWalk::new(BTreeSet::from([ISSUER]), BTreeSet::from([key("shared")]), 2);
        let walk = visit(walk).inside(edges([])).unwrap().follow(born_of(PARENT));
        let walk = visit(walk).outside(reads("shared")).unwrap().follow(births([FORK]));
        assert!(!scope(walk).may_puncture(&key("shared")));
        let walk = OutsideWalk::new(BTreeSet::from([ISSUER]), BTreeSet::from([key("shared")]), 1);
        let walk = visit(walk).inside(edges([])).unwrap().follow(born_of(PARENT));
        assert!(matches!(walk.step(), OutsideStep::TooMany));
    }
}
