//! Bounded opaque token sets shared by reservation admission and durable replay.

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::hash::Digest;

pub const MAX_SETS: usize = 128;
pub const MAX_TOKENS_PER_SET: usize = 256;
pub const TOKEN_BYTES: usize = 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidDescriptor;

impl std::fmt::Display for InvalidDescriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Invalid reservation descriptor: expected bounded nonempty sets of 32-byte tokens")
    }
}

impl std::error::Error for InvalidDescriptor {}

impl From<InvalidDescriptor> for crate::error::Anomaly {
    fn from(error: InvalidDescriptor) -> Self {
        use crate::error::{IncorrectKind, Kind};
        Self::from_code(Kind::Incorrect(IncorrectKind::InvalidReservationDescriptor).code(), error.to_string())
    }
}

/// A nonempty, ordered set of opaque tokens. Construction is through a descriptor.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct TokenSet(Vec<[u8; TOKEN_BYTES]>);

impl TokenSet {
    pub fn tokens(&self) -> &[[u8; TOKEN_BYTES]] { &self.0 }

    fn contains(&self, subset: &Self) -> bool {
        let mut available = self.tokens().iter().peekable();
        let mut covered = true;
        for token in subset.tokens() {
            while available.peek().is_some_and(|candidate| *candidate < token) {
                available.next();
            }
            covered &= available.peek().is_some_and(|candidate| *candidate == token);
        }
        covered
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Clauses(Vec<TokenSet>);

/// The explicit public marker and a nonempty conjunction have distinct admission forms.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<u8>", into = "Vec<u8>")]
pub enum Requirement {
    Public,
    Clauses(Clauses),
}

impl Requirement {
    pub fn clauses<S, T: AsRef<[u8]>>(sets: &[S], tokens: impl Fn(&S) -> &[T]) -> Result<Self, InvalidDescriptor> {
        let sets = canonical_sets(sets, tokens)?;
        if sets.is_empty() { return Err(InvalidDescriptor); }
        Ok(Self::Clauses(Clauses(sets)))
    }

    pub fn sets(&self) -> &[TokenSet] {
        match self {
            Self::Public => &[],
            Self::Clauses(clauses) => &clauses.0,
        }
    }

    pub fn covered_by(&self, standing: &Standing) -> bool {
        // Visit each pair in the bounded descriptor, even after a match or a failed clause.
        let mut covered = true;
        for requirement in self.sets() {
            let mut witnessed = false;
            for set in standing.sets() {
                witnessed |= requirement.contains(set);
            }
            covered &= witnessed;
        }
        covered
    }

    /// The stock class is independent of submitted order and duplicates.
    pub fn digest(&self) -> Digest {
        Sha256::new_with_prefix(b"rtdb.reservation.requirement\x01").chain_update(self.encode()).finalize().into()
    }

    pub fn encode(&self) -> Vec<u8> { encode_sets(self.sets()) }

    pub fn decode(bytes: &[u8]) -> Result<Self, InvalidDescriptor> {
        let sets = decode_sets(bytes)?;
        Ok(if sets.is_empty() { Self::Public } else { Self::Clauses(Clauses(sets)) })
    }
}

impl TryFrom<Vec<u8>> for Requirement {
    type Error = InvalidDescriptor;

    fn try_from(bytes: Vec<u8>) -> Result<Self, Self::Error> { Self::decode(&bytes) }
}

impl From<Requirement> for Vec<u8> {
    fn from(requirement: Requirement) -> Self { requirement.encode() }
}

/// A writer's standing. An empty conjunction names a public writer.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Standing(Vec<TokenSet>);

impl Standing {
    pub fn new<S, T: AsRef<[u8]>>(sets: &[S], tokens: impl Fn(&S) -> &[T]) -> Result<Self, InvalidDescriptor> {
        Ok(Self(canonical_sets(sets, tokens)?))
    }

    pub fn sets(&self) -> &[TokenSet] { &self.0 }

    pub fn encode(&self) -> Vec<u8> { encode_sets(&self.0) }

    pub fn decode(bytes: &[u8]) -> Result<Self, InvalidDescriptor> { decode_sets(bytes).map(Self) }
}

fn canonical_sets<S, T: AsRef<[u8]>>(sets: &[S], tokens: impl Fn(&S) -> &[T]) -> Result<Vec<TokenSet>, InvalidDescriptor> {
    if sets.len() > MAX_SETS { return Err(InvalidDescriptor); }
    let mut canonical = Vec::with_capacity(sets.len());
    for set in sets {
        let tokens = tokens(set);
        if tokens.is_empty() || tokens.len() > MAX_TOKENS_PER_SET { return Err(InvalidDescriptor); }
        let mut set = tokens.iter().map(|token| token.as_ref().try_into().map_err(|_| InvalidDescriptor))
            .collect::<Result<Vec<[u8; TOKEN_BYTES]>, _>>()?;
        set.sort_unstable();
        set.dedup();
        canonical.push(TokenSet(set));
    }
    canonical.sort_unstable();
    canonical.dedup();
    Ok(canonical)
}

// Durable encoding: a set count, then a big-endian u16 token count and fixed-width tokens for each set.
fn encode_sets(sets: &[TokenSet]) -> Vec<u8> {
    let mut bytes = vec![sets.len() as u8];
    for set in sets {
        bytes.extend((set.tokens().len() as u16).to_be_bytes());
        for token in set.tokens() {
            bytes.extend(token);
        }
    }
    bytes
}

fn decode_sets(bytes: &[u8]) -> Result<Vec<TokenSet>, InvalidDescriptor> {
    let (&count, mut rest) = bytes.split_first().ok_or(InvalidDescriptor)?;
    if usize::from(count) > MAX_SETS { return Err(InvalidDescriptor); }
    let mut sets = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let (count, tokens) = rest.split_first_chunk().ok_or(InvalidDescriptor)?;
        let count = usize::from(u16::from_be_bytes(*count));
        if count == 0 || count > MAX_TOKENS_PER_SET { return Err(InvalidDescriptor); }
        let (tokens, tail) = tokens.split_at_checked(count * TOKEN_BYTES).ok_or(InvalidDescriptor)?;
        let (tokens, _) = tokens.as_chunks::<TOKEN_BYTES>();
        if !tokens.is_sorted_by(|left, right| left < right) { return Err(InvalidDescriptor); }
        sets.push(TokenSet(tokens.to_vec()));
        rest = tail;
    }
    if !rest.is_empty() || !sets.is_sorted_by(|left, right| left < right) { return Err(InvalidDescriptor); }
    Ok(sets)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_and_clause_requirements_match_public_and_nonpublic_standing() {
        let requirement = Requirement::clauses(&[vec![[1; 32], [2; 32]], vec![[3; 32]]], Vec::as_slice).unwrap();
        let public = Standing::default();
        let covered = Standing::new(&[vec![[2; 32]], vec![[3; 32]], vec![[4; 32]]], Vec::as_slice).unwrap();
        let partial = Standing::new(&[vec![[2; 32]], vec![[3; 32], [4; 32]]], Vec::as_slice).unwrap();
        assert!(Requirement::Public.covered_by(&public));
        assert!(Requirement::Public.covered_by(&covered));
        assert!(!requirement.covered_by(&public));
        assert!(requirement.covered_by(&covered));
        assert!(!requirement.covered_by(&partial));
    }

    #[test]
    fn bounded_admission_checks_input_before_canonicalization() {
        let token = [7; TOKEN_BYTES];
        for invalid in [vec![vec![]], vec![vec![token]; MAX_SETS + 1], vec![vec![token; MAX_TOKENS_PER_SET + 1]]] {
            assert_eq!(Requirement::clauses(&invalid, Vec::as_slice), Err(InvalidDescriptor));
            assert_eq!(Standing::new(&invalid, Vec::as_slice), Err(InvalidDescriptor));
        }
        assert_eq!(Requirement::clauses(&[vec![[0; 31]]], Vec::as_slice), Err(InvalidDescriptor));
        assert_eq!(Standing::new(&[vec![[0; 33]]], Vec::as_slice), Err(InvalidDescriptor));
        assert_eq!(Requirement::clauses::<Vec<[u8; 32]>, _>(&[], Vec::as_slice), Err(InvalidDescriptor));
    }

    #[test]
    fn canonical_bytes_bind_the_sets_and_keep_public_distinct() {
        let a = Requirement::clauses(&[vec![[2; 32], [1; 32], [2; 32]], vec![[3; 32]], vec![[3; 32]]], Vec::as_slice).unwrap();
        let b = Requirement::clauses(&[vec![[3; 32]], vec![[1; 32], [2; 32]]], Vec::as_slice).unwrap();
        assert_eq!(a.encode(), b.encode());
        assert_eq!(a.digest(), b.digest());
        assert_eq!(Requirement::decode(&a.encode()), Ok(a.clone()));
        assert_ne!(a.digest(), Requirement::Public.digest());
        assert_eq!(Requirement::decode(&[]), Err(InvalidDescriptor));
        assert_eq!(Requirement::decode(&[0]), Ok(Requirement::Public));
        assert_eq!(Requirement::decode(&[1, 0, 0]), Err(InvalidDescriptor));
    }
}
