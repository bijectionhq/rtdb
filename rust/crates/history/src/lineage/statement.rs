//! What a database's birth says of its creator and its audience.
//!
//! The statement is 32 opaque bytes, never all zero. The creator chooses what they say, and a reader of a verified birth
//! checks them without asking the Cell. RTDB never interprets them, and does not derive them from the audience: databases
//! with different audiences may carry the same statement. It keeps one rule: a database that keeps its parent's audience
//! keeps its parent's statement, and one with another audience was given its statement by its creator.
//!
//! The audience digest is [`super::Audience::digest`] over the database's audience and its explicit ceilings.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(not(verus_keep_ghost), serde(try_from = "String", into = "String"))]
pub struct BirthStatement([u8; 32]);

/// The digest of whom a database admits and of its explicit ceilings.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize))]
pub struct AudienceDigest([u8; 32]);

/// What a birth signs besides its lineage: the creator's statement and the digest of the audience.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(not(verus_keep_ghost), serde(deny_unknown_fields))]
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

/// Lean `RTDB.Cell.FixedAudience.states`.
pub open spec fn may_state(same_audience: bool, sent: bool, same_statement: bool) -> bool {
    if same_audience { !sent || same_statement } else { sent }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BirthStatement {
    /// `None` for all zeros, which is what an unset field would read as.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is None) == (bytes@ == [0u8; 32usize]@),
        out matches Some(statement) ==> statement.view() == bytes@,
    ))]
    pub fn new(bytes: [u8; 32]) -> Option<Self> {
        let empty = [0; 32];
        let unset = bytes == empty;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(empty@ =~= [0u8; 32usize]@);
            if unset { assert(bytes@ =~= empty@); }
        }
        if unset { None } else { Some(Self(bytes)) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.view()))]
    pub fn bytes(self) -> [u8; 32] { self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AudienceDigest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.view() == bytes@))]
    pub fn new(bytes: [u8; 32]) -> Self { Self(bytes) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.view()))]
    pub fn bytes(self) -> [u8; 32] { self.0 }

    /// Whether Attach may bind an audience with the digest `bound` to the database whose birth signed this one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bound.view() == self.view())))]
    pub fn admits(self, bound: Self) -> bool {
        let same = bound.0 == self.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(bound.0@ =~= self.0@); } }
        same
    }
}

impl BirthTerms {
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
    pub fn fork(self, statement: Option<BirthStatement>, audience: Option<AudienceDigest>) -> Option<Self> {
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

#[cfg(not(verus_keep_ghost))]
impl BirthStatement {
    /// Exactly 32 bytes, not all zero.
    pub fn from_slice(bytes: &[u8]) -> Option<Self> {
        <[u8; 32]>::try_from(bytes).ok().and_then(Self::new)
    }
}

/// 64 lowercase hexadecimal digits, the form configuration and records hold.
#[cfg(not(verus_keep_ghost))]
impl From<BirthStatement> for String {
    fn from(statement: BirthStatement) -> Self {
        rtdb_value::ordered_hex::hex_bytes(&statement.0)
    }
}

#[cfg(not(verus_keep_ghost))]
impl TryFrom<String> for BirthStatement {
    type Error = &'static str;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        const REFUSED: &str = "A birth statement is 64 lowercase hexadecimal digits, not all zero";
        let digit = |byte: u8| match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        };
        let digits = text.as_bytes();
        if digits.len() != 64 { return Err(REFUSED); }
        let mut bytes = [0; 32];
        for (byte, pair) in bytes.iter_mut().zip(digits.chunks_exact(2)) {
            let &[high, low] = pair else { return Err(REFUSED) };
            let (Some(high), Some(low)) = (digit(high), digit(low)) else { return Err(REFUSED) };
            *byte = high << 4 | low;
        }
        Self::new(bytes).ok_or(REFUSED)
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
        for refused in ["0".repeat(64), "AB".repeat(32), "ab".repeat(31), "zz".repeat(32)] {
            assert!(BirthStatement::try_from(refused).is_err());
        }
    }

    #[test]
    fn a_fork_keeps_its_parents_statement_with_its_audience_and_is_sent_one_for_another() {
        let (stated, own) = (BirthStatement::new([1; 32]).unwrap(), BirthStatement::new([2; 32]).unwrap());
        let (audience, other) = (AudienceDigest::new([3; 32]), AudienceDigest::new([4; 32]));
        let parent = BirthTerms { statement: stated, audience };
        for same in [None, Some(audience)] {
            assert_eq!(parent.fork(None, same), Some(parent));
            assert_eq!(parent.fork(Some(stated), same), Some(parent));
            assert_eq!(parent.fork(Some(own), same), None, "an unchanged audience under another statement");
        }
        assert_eq!(parent.fork(None, Some(other)), None, "a changed audience whose caller sent no statement");
        assert_eq!(parent.fork(Some(stated), Some(other)), Some(BirthTerms { statement: stated, audience: other }));
        assert_eq!(parent.fork(Some(own), Some(other)), Some(BirthTerms { statement: own, audience: other }));
        assert!(audience.admits(audience) && !audience.admits(other));
    }
}
