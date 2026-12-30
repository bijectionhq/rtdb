//! What a database's birth says of its creator and its audience.
//!
//! The statement is 32 opaque bytes, never all zero. The creator chooses what they say, and a reader of a verified birth
//! checks them without asking the Cell. RTDB never interprets them, and does not derive them from the audience: databases
//! with different audiences may carry the same statement. It keeps one rule: a database that keeps its parent's audience
//! keeps its parent's statement, and one with another audience was given its statement by its creator.
//!
//! [`super::Audience::digest`] is the digest of the database's audience and its explicit ceilings. An audience is easy to
//! guess, so the birth signs that digest under a salt ([`super::AudienceSalt`]): the signed birth alone lets nobody test a
//! guess. The salt follows from the seed ([`super::AudienceSeed`]) in the birth record, and a reply that opens the database
//! tells it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(try_from = "String", into = "String"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct BirthStatement([u8; 32]);

/// What a birth signs of its audience: the digest of whom it admits, under the salt of its birth record.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AudienceDigest([u8; 32]);

/// The digest of whom a database admits and of its explicit ceilings, without a salt. Whoever has it can test a guess of the
/// audience, so no reply and no signed birth holds it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AdmittedDigest([u8; 32]);

/// What hides the audience of a birth from a reader of the signed birth. A reply that opens the database tells it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Eq, PartialEq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AudienceSalt([u8; 32]);

/// The secret of a birth record, from which the salt of its birth and the seeds of its forks follow. No reply tells it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Eq, PartialEq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AudienceSeed([u8; 32]);

/// What a birth is decided on: the creator's statement and whom the database admits. [`Self::signed`] is what it signs.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AdmittedTerms {
    pub statement: BirthStatement,
    pub audience: AdmittedDigest,
}

/// What a birth signs besides its lineage: the creator's statement and the salted digest of the audience.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct BirthTerms {
    pub statement: BirthStatement,
    pub audience: AudienceDigest,
}

#[cfg(verus_keep_ghost)]
verus! {
impl BirthStatement {
    pub closed spec fn view(&self) -> Seq<u8> { self.0@ }
}

impl AudienceDigest {
    pub closed spec fn view(&self) -> Seq<u8> { self.0@ }
}

impl AdmittedDigest {
    pub closed spec fn view(&self) -> Seq<u8> { self.0@ }
}

impl AudienceSalt {
    pub closed spec fn view(&self) -> Seq<u8> { self.0@ }
}

impl AudienceSeed {
    pub closed spec fn view(&self) -> Seq<u8> { self.0@ }
}

/// Lean `RTDB.Cell.FixedAudience.states`.
pub open spec fn may_state(same_audience: bool, sent: bool, same_statement: bool) -> bool {
    if same_audience { !sent || same_statement } else { sent }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BirthStatement {
    /// `None` for all zeros, which is what an unset field would read as.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is None) == (bytes@ == Seq::new(32, |i: int| 0u8)),
        out matches Some(statement) ==> statement.view() == bytes@,
    ))]
    pub fn new(bytes: [u8; 32]) -> Option<Self> {
        let empty = [0; 32];
        let unset = bytes == empty;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(empty@ =~= Seq::new(32, |i: int| 0u8));
            if unset { assert(bytes@ =~= empty@); }
        }
        if unset { None } else { Some(Self(bytes)) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(statement => ensures statement@ == self.view()))]
    pub fn bytes(self) -> [u8; 32] { self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AudienceDigest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.view() == bytes@))]
    pub fn new(bytes: [u8; 32]) -> Self { Self(bytes) }

    #[cfg_attr(verus_keep_ghost, verus_spec(audience_digest => ensures audience_digest@ == self.view()))]
    pub fn bytes(self) -> [u8; 32] { self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AudienceSalt {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.view() == bytes@))]
    pub fn new(bytes: [u8; 32]) -> Self { Self(bytes) }

    #[cfg_attr(verus_keep_ghost, verus_spec(salt => ensures salt@ == self.view()))]
    pub fn bytes(self) -> [u8; 32] { self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AudienceSeed {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.view() == bytes@))]
    pub fn new(bytes: [u8; 32]) -> Self { Self(bytes) }

    #[cfg_attr(verus_keep_ghost, verus_spec(seed => ensures seed@ == self.view()))]
    pub fn bytes(self) -> [u8; 32] { self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AdmittedDigest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.view() == bytes@))]
    pub fn new(bytes: [u8; 32]) -> Self { Self(bytes) }

    #[cfg_attr(verus_keep_ghost, verus_spec(admitted_digest => ensures admitted_digest@ == self.view()))]
    pub fn bytes(self) -> [u8; 32] { self.0 }

    /// Whether Attach may bind an audience with the digest `bound` to the database that was prepared for this one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bound.view() == self.view())))]
    pub fn admits(self, bound: Self) -> bool {
        let same = bound.0 == self.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(bound.0@ =~= self.0@); } }
        same
    }
}

impl AdmittedTerms {
    /// The terms a fork of a database with these is born with, or `None` when its caller sent terms that no fork may state.
    ///
    /// A fork that sends no audience digest is for its parent's audience. For that audience it is born with its parent's
    /// statement, and another sent statement is refused. For another audience its caller must send the statement, which
    /// may equal the parent's.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        ({
            let bound = match audience { Some(own) => own.view(), None => self.audience.view() };
            let same = bound == self.audience.view();
            &&& (out is Some) == may_state(
                same, statement is Some, statement matches Some(own) && own.view() == self.statement.view())
            &&& out matches Some(child) ==> {
                &&& child.audience.view() == bound
                &&& child.statement.view() == match statement { Some(own) => own.view(), None => self.statement.view() }
            }
        }),
    ))]
    pub fn fork(self, statement: Option<BirthStatement>, audience: Option<AdmittedDigest>) -> Option<Self> {
        let audience = match audience {
            Some(own) => own,
            None => self.audience,
        };
        let inherited = self.audience.admits(audience);
        match statement {
            None => if inherited { Some(Self { statement: self.statement, audience }) } else { None },
            Some(own) => {
                let same = own.0 == self.statement.0;
                #[cfg(verus_keep_ghost)]
                proof! { if same { assert(own.0@ =~= self.statement.0@); } }
                if inherited && !same { None } else { Some(Self { statement: own, audience }) }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_statement_is_exactly_32_bytes_and_never_zero() {
        assert!(BirthStatement::new([0; 32]).is_none());
        assert!(BirthStatement::from_slice(&[1; 31]).is_none());
        assert!(BirthStatement::from_slice(&[1; 33]).is_none());
        let statement = BirthStatement::from_slice(&[0xab; 32]).unwrap();
        let text = String::from(statement);
        assert_eq!(text, "ab".repeat(32));
        assert_eq!(BirthStatement::try_from(text), Ok(statement));
        let mixed = "09af".repeat(16);
        assert_eq!(String::from(BirthStatement::try_from(mixed.clone()).unwrap()), mixed);
        for refused in ["0".repeat(64), "AB".repeat(32), "ab".repeat(31), "zz".repeat(32), "a".repeat(65)] {
            assert!(BirthStatement::try_from(refused).is_err());
        }
    }

    #[test]
    fn a_fork_keeps_its_parents_statement_with_its_audience_and_is_sent_one_for_another() {
        let (stated, own) = (BirthStatement::new([1; 32]).unwrap(), BirthStatement::new([2; 32]).unwrap());
        let (audience, other) = (AdmittedDigest::new([3; 32]), AdmittedDigest::new([4; 32]));
        let parent = AdmittedTerms { statement: stated, audience };
        for same in [None, Some(audience)] {
            assert_eq!(parent.fork(None, same), Some(parent));
            assert_eq!(parent.fork(Some(stated), same), Some(parent));
            assert_eq!(parent.fork(Some(own), same), None, "an unchanged audience under another statement");
        }
        assert_eq!(parent.fork(None, Some(other)), None, "a changed audience whose caller sent no statement");
        assert_eq!(parent.fork(Some(stated), Some(other)), Some(AdmittedTerms { statement: stated, audience: other }));
        assert_eq!(parent.fork(Some(own), Some(other)), Some(AdmittedTerms { statement: own, audience: other }));
        assert!(audience.admits(audience) && !audience.admits(other));
    }
}
