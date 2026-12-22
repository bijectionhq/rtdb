//! Who outside an erase still reads an object that the erase would puncture.
//!
//! The walk hands out one database at a time and takes its answer back before it goes on. Only a walk that ended makes a
//! [`PunctureScope`], so no caller can skip a database that it reached, and one whose birth is open ends the walk without
//! a scope.

use std::collections::BTreeSet;

use rtdb_blob::key::ObjectKey;
use uuid::Uuid;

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
        if !self.may_puncture(object) {
            return None;
        }
        if whole_object {
            return Some(super::PuncturePlan::Whole);
        }
        if pages.is_empty() {
            return None;
        }
        Some(super::PuncturePlan::Pages(pages))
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

/// Active: the databases still to visit from those an erase covers, over the births whose catalogs share one of its objects.
#[derive(Debug)]
pub struct OutsideWalk {
    inside: BTreeSet<Uuid>,
    /// The objects that no outside database was found to read.
    wanted: BTreeSet<ObjectKey>,
    pending: Vec<Uuid>,
    seen: BTreeSet<Uuid>,
    /// The visited databases whose births are listed again, because a database was found ended after they were listed.
    relist: Vec<Uuid>,
    /// A database was found ended since the last such round began.
    ended: bool,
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
}

impl OutsideWalk {
    /// A walk from the databases `inside` the erase for the readers of `wanted`. It visits at most `limit` databases.
    pub fn new(inside: BTreeSet<Uuid>, wanted: BTreeSet<ObjectKey>, limit: usize) -> Self {
        Self { pending: inside.iter().copied().collect(), inside, wanted, seen: BTreeSet::new(), relist: Vec::new(), ended: false,
            reached: BTreeSet::new(), limit }
    }

    pub fn step(mut self) -> OutsideStep {
        while !self.wanted.is_empty() {
            if let Some(database) = self.pending.pop() {
                if !self.seen.insert(database) { continue; }
                if self.seen.len() > self.limit { return OutsideStep::TooMany; }
                return OutsideStep::Visit(Visit { walk: self, database });
            }
            if let Some(database) = self.relist.pop() { return OutsideStep::Relist(Visited { walk: self, database }); }
            if !std::mem::take(&mut self.ended) { break; }
            self.relist = self.seen.iter().copied().collect();
        }
        // Once every object has an outside reader, none may be punctured, whoever else reads it.
        OutsideStep::Done(PunctureScope { outside_reached: self.reached })
    }
}

impl Visit {
    pub fn database(&self) -> Uuid { self.database }

    pub fn is_inside(&self) -> bool { self.walk.inside.contains(&self.database) }

    /// Skips a database that the erase covers. `under_way` are the children that it still holds an open fork edge for and that
    /// the erase does not reach through it. They are read before its births: an edge that is gone by then left a birth
    /// reference behind, or its attempt was refused for good.
    pub fn inside(self, under_way: impl IntoIterator<Item = Uuid>) -> Result<Visited, BirthUnderWay> {
        match under_way.into_iter().find(|child| !self.walk.inside.contains(child)) {
            Some(child) => Err(BirthUnderWay { child }),
            None => Ok(self.visited()),
        }
    }

    /// Takes what was found of a database that the erase does not cover.
    pub fn outside(mut self, found: OutsideMember) -> Result<Visited, BirthUnderWay> {
        match found {
            OutsideMember::Unborn => return Err(BirthUnderWay { child: self.database }),
            OutsideMember::Reads(objects) => {
                self.walk.wanted.retain(|object| !objects.contains(object));
                self.walk.reached.extend(objects);
            }
            OutsideMember::Ended => self.walk.ended = true,
            OutsideMember::ReadsNothing => {}
        }
        Ok(self.visited())
    }

    fn visited(self) -> Visited {
        let Self { walk, database } = self;
        Visited { walk, database }
    }
}

impl Visited {
    pub fn database(&self) -> Uuid { self.database }

    /// The objects that a birth has to share to lead on.
    pub fn wanted(&self) -> &BTreeSet<ObjectKey> { &self.walk.wanted }

    pub fn is_seen(&self, database: Uuid) -> bool { self.walk.seen.contains(&database) }

    /// Goes on with `relatives`: the parent and the children of the database whose birth catalog shares a wanted object.
    pub fn follow(mut self, relatives: impl IntoIterator<Item = Uuid>) -> OutsideWalk {
        self.walk.pending.extend(relatives);
        self.walk
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PuncturePlan;

    const ISSUER: Uuid = Uuid::from_u128(1);
    const PARENT: Uuid = Uuid::from_u128(2);
    const FORK: Uuid = Uuid::from_u128(3);

    fn key(name: &str) -> ObjectKey { ObjectKey::new(name).unwrap() }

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
        let walk = visit(walk).inside([]).unwrap().follow([FORK]);
        let walk = visit(walk).outside(OutsideMember::Reads(BTreeSet::from([key("shared")]))).unwrap().follow([ISSUER]);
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
        assert_eq!(first.inside([FORK]).unwrap_err(), BirthUnderWay { child: FORK }, "the edge of a skipped ancestor");
        let walk = visit(start()).inside([ISSUER]).unwrap().follow([FORK]);
        let fork = visit(walk);
        assert_eq!((fork.database(), fork.is_inside()), (FORK, false));
        assert_eq!(fork.outside(OutsideMember::Unborn).unwrap_err(), BirthUnderWay { child: FORK });
    }

    /// A lost fork that never flushed and its successor borrow from one owner, and the list from before the end lacks the
    /// successor.
    #[test]
    fn the_births_are_listed_again_after_a_database_was_found_ended() {
        const SUCCESSOR: Uuid = Uuid::from_u128(4);
        let walk = OutsideWalk::new(BTreeSet::from([ISSUER]), BTreeSet::from([key("shared")]), 9);
        let walk = visit(walk).inside([]).unwrap().follow([FORK]);
        let mut walk = visit(walk).outside(OutsideMember::Ended).unwrap().follow([]);
        let mut listed_again = BTreeSet::new();
        let successor = loop {
            match walk.step() {
                OutsideStep::Relist(listed) => {
                    listed_again.insert(listed.database());
                    let found = (listed.database() == ISSUER).then_some(SUCCESSOR);
                    walk = listed.follow(found);
                }
                OutsideStep::Visit(visit) => break visit,
                other => panic!("the successor was not found: {other:?}"),
            }
        };
        assert!(listed_again.contains(&ISSUER));
        assert_eq!(successor.database(), SUCCESSOR);
        let walk = successor.outside(OutsideMember::Reads(BTreeSet::from([key("shared")]))).unwrap().follow([]);
        assert!(!scope(walk).may_puncture(&key("shared")));
    }

    #[test]
    fn a_walk_ends_once_every_object_is_read_outside_and_stops_at_its_limit() {
        let walk = OutsideWalk::new(BTreeSet::from([ISSUER]), BTreeSet::from([key("shared")]), 2);
        let walk = visit(walk).inside([]).unwrap().follow([PARENT]);
        let walk = visit(walk).outside(OutsideMember::Reads(BTreeSet::from([key("shared")]))).unwrap().follow([FORK]);
        assert!(!scope(walk).may_puncture(&key("shared")));
        let walk = OutsideWalk::new(BTreeSet::from([ISSUER]), BTreeSet::from([key("shared")]), 1);
        let walk = visit(walk).inside([]).unwrap().follow([PARENT]);
        assert!(matches!(walk.step(), OutsideStep::TooMany));
    }
}
