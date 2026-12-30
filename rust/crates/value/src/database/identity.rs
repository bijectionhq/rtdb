#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The identity of a database on the history line. Identities are ordered as their bytes.
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the bytes alone.")]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(transparent))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct DatabaseId(pub [u8; 16]);

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default database identity.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for DatabaseId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|i: int| 0 <= i < 16 ==> #[trigger] out.0@[i] == 0,
    ))]
    fn default() -> Self { Self([0; 16]) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DatabaseId {
    /// Whether both name one database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == other)))]
    pub fn same(self, other: Self) -> bool {
        let same = self.0 == other.0;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.0 =~= other.0); } }
        same
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl DatabaseId {
    /// Big-endian 128-bit log number represented by this database identity.
    pub open spec fn log_number(self) -> u128 {
        ((self.0@[0] as u128) << 120u128)
            | ((self.0@[1] as u128) << 112u128)
            | ((self.0@[2] as u128) << 104u128)
            | ((self.0@[3] as u128) << 96u128)
            | ((self.0@[4] as u128) << 88u128)
            | ((self.0@[5] as u128) << 80u128)
            | ((self.0@[6] as u128) << 72u128)
            | ((self.0@[7] as u128) << 64u128)
            | ((self.0@[8] as u128) << 56u128)
            | ((self.0@[9] as u128) << 48u128)
            | ((self.0@[10] as u128) << 40u128)
            | ((self.0@[11] as u128) << 32u128)
            | ((self.0@[12] as u128) << 24u128)
            | ((self.0@[13] as u128) << 16u128)
            | ((self.0@[14] as u128) << 8u128)
            | (self.0@[15] as u128)
    }

    pub proof fn log_number_round_trip(n: u128)
        ensures
            Self([
                (n >> 120u128) as u8, (n >> 112u128) as u8, (n >> 104u128) as u8, (n >> 96u128) as u8,
                (n >> 88u128) as u8, (n >> 80u128) as u8, (n >> 72u128) as u8, (n >> 64u128) as u8,
                (n >> 56u128) as u8, (n >> 48u128) as u8, (n >> 40u128) as u8, (n >> 32u128) as u8,
                (n >> 24u128) as u8, (n >> 16u128) as u8, (n >> 8u128) as u8, n as u8,
            ]).log_number() == n,
    {
        assert(((((n >> 120u128) as u8 as u128) << 120u128)
            | (((n >> 112u128) as u8 as u128) << 112u128)
            | (((n >> 104u128) as u8 as u128) << 104u128)
            | (((n >> 96u128) as u8 as u128) << 96u128)
            | (((n >> 88u128) as u8 as u128) << 88u128)
            | (((n >> 80u128) as u8 as u128) << 80u128)
            | (((n >> 72u128) as u8 as u128) << 72u128)
            | (((n >> 64u128) as u8 as u128) << 64u128)
            | (((n >> 56u128) as u8 as u128) << 56u128)
            | (((n >> 48u128) as u8 as u128) << 48u128)
            | (((n >> 40u128) as u8 as u128) << 40u128)
            | (((n >> 32u128) as u8 as u128) << 32u128)
            | (((n >> 24u128) as u8 as u128) << 24u128)
            | (((n >> 16u128) as u8 as u128) << 16u128)
            | (((n >> 8u128) as u8 as u128) << 8u128)
            | (n as u8 as u128)) == n) by (bit_vector);
    }

    pub proof fn log_number_injective(a: Self, b: Self)
        requires a.log_number() == b.log_number(),
        ensures a.0@ == b.0@ && a == b,
    {
        let a0 = a.0@[0]; let a1 = a.0@[1]; let a2 = a.0@[2]; let a3 = a.0@[3];
        let a4 = a.0@[4]; let a5 = a.0@[5]; let a6 = a.0@[6]; let a7 = a.0@[7];
        let a8 = a.0@[8]; let a9 = a.0@[9]; let a10 = a.0@[10]; let a11 = a.0@[11];
        let a12 = a.0@[12]; let a13 = a.0@[13]; let a14 = a.0@[14]; let a15 = a.0@[15];
        let b0 = b.0@[0]; let b1 = b.0@[1]; let b2 = b.0@[2]; let b3 = b.0@[3];
        let b4 = b.0@[4]; let b5 = b.0@[5]; let b6 = b.0@[6]; let b7 = b.0@[7];
        let b8 = b.0@[8]; let b9 = b.0@[9]; let b10 = b.0@[10]; let b11 = b.0@[11];
        let b12 = b.0@[12]; let b13 = b.0@[13]; let b14 = b.0@[14]; let b15 = b.0@[15];
        assert(a0 == b0 && a1 == b1 && a2 == b2 && a3 == b3
            && a4 == b4 && a5 == b5 && a6 == b6 && a7 == b7
            && a8 == b8 && a9 == b9 && a10 == b10 && a11 == b11
            && a12 == b12 && a13 == b13 && a14 == b14 && a15 == b15
        ) by (bit_vector) requires (
            ((a0 as u128) << 120u128) | ((a1 as u128) << 112u128)
            | ((a2 as u128) << 104u128) | ((a3 as u128) << 96u128)
            | ((a4 as u128) << 88u128) | ((a5 as u128) << 80u128)
            | ((a6 as u128) << 72u128) | ((a7 as u128) << 64u128)
            | ((a8 as u128) << 56u128) | ((a9 as u128) << 48u128)
            | ((a10 as u128) << 40u128) | ((a11 as u128) << 32u128)
            | ((a12 as u128) << 24u128) | ((a13 as u128) << 16u128)
            | ((a14 as u128) << 8u128) | (a15 as u128)
        ) == (
            ((b0 as u128) << 120u128) | ((b1 as u128) << 112u128)
            | ((b2 as u128) << 104u128) | ((b3 as u128) << 96u128)
            | ((b4 as u128) << 88u128) | ((b5 as u128) << 80u128)
            | ((b6 as u128) << 72u128) | ((b7 as u128) << 64u128)
            | ((b8 as u128) << 56u128) | ((b9 as u128) << 48u128)
            | ((b10 as u128) << 40u128) | ((b11 as u128) << 32u128)
            | ((b12 as u128) << 24u128) | ((b13 as u128) << 16u128)
            | ((b14 as u128) << 8u128) | (b15 as u128)
        );
        assert(a.0@ =~= b.0@);
        assert(a.0 =~= b.0);
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DatabaseId {
    /// Admits the exact 16-byte database identity from a protocol message.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> bytes@.len() == 16,
        out matches Some(id) ==> id.0@ == bytes@,
    ))]
    pub fn from_slice(bytes: &[u8]) -> Option<Self> {
        Some(Self(crate::record_field::fixed(bytes)?))
    }

    /// Database identity encoded from a big-endian 128-bit log number.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.log_number() == log_number,
        forall|other: DatabaseId| (#[trigger] other.log_number() == log_number) <==> (other.0@ == out.0@),
        forall|other: DatabaseId| (#[trigger] other.log_number() == log_number) <==> (other == out),
    ))]
    pub fn from_log_number(log_number: u128) -> Self {
        let out = Self([
            (log_number >> 120) as u8, (log_number >> 112) as u8,
            (log_number >> 104) as u8, (log_number >> 96) as u8,
            (log_number >> 88) as u8, (log_number >> 80) as u8,
            (log_number >> 72) as u8, (log_number >> 64) as u8,
            (log_number >> 56) as u8, (log_number >> 48) as u8,
            (log_number >> 40) as u8, (log_number >> 32) as u8,
            (log_number >> 24) as u8, (log_number >> 16) as u8,
            (log_number >> 8) as u8, log_number as u8,
        ]);
        #[cfg(verus_keep_ghost)]
        proof! {
            Self::log_number_round_trip(log_number);
            assert forall|other: DatabaseId| (#[trigger] other.log_number() == log_number) <==> (other.0@ == out.0@) by {
                if other.log_number() == log_number {
                    Self::log_number_injective(other, out);
                } else if other.0@ == out.0@ {
                    assert(other.0 =~= out.0);
                }
            };
            assert forall|other: DatabaseId| (#[trigger] other.log_number() == log_number) <==> (other == out) by {
                if other.log_number() == log_number {
                    Self::log_number_injective(other, out);
                }
            };
        }
        out
    }
}

/// A place on a database's version line (SHARD-v1 §1): logical. Every transaction and control record has one, a
/// transaction's id is its version, and bases, receipts and feed cursors are versions. A stream's map turns the log
/// position of a record of the stream into its version.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename = "Pos"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Version(pub u64);

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default version.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Version {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 0))]
    fn default() -> Self { Self(0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Version {
    /// The version after this one, none past the last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 < u64::MAX { Some(Version((self.0 + 1) as u64)) } else { None },
    ))]
    pub fn next(self) -> Option<Self> {
        if self.0 == u64::MAX { return None; }
        Some(Self(self.0 + 1))
    }

    /// The version before this one, none before the first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 > 0 { Some(Version((self.0 - 1) as u64)) } else { None },
    ))]
    pub fn previous(self) -> Option<Self> {
        if self.0 == 0 { return None; }
        Some(Self(self.0 - 1))
    }

    /// The version after this one, and the last one for itself: a bound to compare with, never a version to give out.
    /// A version that has a transaction id is not the last one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == if self.0 < u64::MAX { self.0 + 1 } else { u64::MAX as int },
    ))]
    pub fn next_or_last(self) -> Self {
        if self.0 == u64::MAX { self } else { Self(self.0 + 1) }
    }

    /// The version that ends what lies below this one, and 0 for itself. No commit has version 0.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == if self.0 > 0 { self.0 - 1 } else { 0 }))]
    pub fn previous_or_first(self) -> Self {
        Self(self.0.saturating_sub(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_name_the_zero_database_before_the_first_commit() {
        assert_eq!(DatabaseId::default().0, [0; 16]);
        assert_eq!(Version::default(), Version(0));
        assert_eq!(Version::default().next(), Some(Version(1)));
    }
}
