//! The statement a database's creator has signed into its birth.
//!
//! It is 32 opaque bytes, never all zero. The creator chooses what they say, and a reader of a verified birth checks them
//! without asking the Cell. RTDB never interprets them, and does not derive them from the audience: databases with
//! different audiences may carry the same statement. It keeps one rule: a database that keeps its parent's audience
//! keeps its parent's statement, and one with another audience was given its statement by its creator.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(not(verus_keep_ghost), serde(try_from = "String", into = "String"))]
pub struct BirthStatement([u8; 32]);

#[cfg(verus_keep_ghost)]
verus! {
impl BirthStatement {
    pub closed spec fn view(&self) -> Seq<u8> { self.0@ }
}

/// Lean `RTDB.Cell.FixedAudience.publishes`.
pub open spec fn may_publish(same_statement: bool, same_audience: bool, sent: bool) -> bool {
    if same_audience { same_statement } else { sent }
}
}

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

    /// The statement a fork of a database with this one is born with. A fork that sends none keeps its parent's.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        sent matches Some(own) ==> out.view() == own.view(),
        sent is None ==> out.view() == self.view(),
    ))]
    pub fn child(self, sent: Option<Self>) -> Self {
        match sent {
            Some(own) => own,
            None => self,
        }
    }

    /// Whether a fork born with `child` of a database with this statement may be given its audience.
    ///
    /// `same_audience` says the two audiences are equal, and `sent` that the fork's caller stated `child` itself.
    /// The birth is signed before the audience is attached, so this is checked where the audience is bound.
    /// An unchanged audience keeps the parent's statement. A narrowed or replaced one takes only a statement its caller
    /// sent, which may equal the parent's.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == may_publish(child.view() == self.view(), same_audience, sent),
    ))]
    pub fn publishes(self, child: Self, same_audience: bool, sent: bool) -> bool {
        let same = child.0 == self.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(child.0@ =~= self.0@); } }
        if same_audience { same } else { sent }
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
            let (Some(high), Some(low)) = (digit(pair[0]), digit(pair[1])) else { return Err(REFUSED) };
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
    fn an_unchanged_audience_keeps_the_parents_statement_and_a_changed_one_needs_a_sent_statement() {
        let (parent, own) = (BirthStatement::new([1; 32]).unwrap(), BirthStatement::new([2; 32]).unwrap());
        assert_eq!(parent.child(None), parent);
        assert_eq!(parent.child(Some(own)), own);
        assert!(parent.publishes(parent, true, false));
        assert!(parent.publishes(parent, true, true));
        assert!(!parent.publishes(own, true, true), "an unchanged audience under another statement");
        assert!(!parent.publishes(parent, false, false), "a changed audience whose caller sent no statement");
        assert!(parent.publishes(parent, false, true));
        assert!(parent.publishes(own, false, true));
    }
}
