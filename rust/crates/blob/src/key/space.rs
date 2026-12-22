//! The four disjoint provider mounts below one storage root.
#![allow(unexpected_cfgs)]

use super::ObjectKey;

#[cfg(verus_keep_ghost)]
use {super::path, vstd::{prelude::*, string::{is_ascii_spec_bytes, StringSliceAdditionalSpecFns}}};

/// The physical space selected by an object's family.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum FamilySpace {
    Unit,
    Immutable,
    Register,
    Lease,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl FamilySpace {
        pub open spec fn label(self) -> Seq<u8> {
            match self {
                Self::Unit => "units".spec_bytes(),
                Self::Immutable => "immutable".spec_bytes(),
                Self::Register => "registers".spec_bytes(),
                Self::Lease => "leases".spec_bytes(),
            }
        }

        pub proof fn spelling(self)
            ensures
                path::name(self.label()),
                self.label().len() == match self {
                    Self::Unit => 5nat, Self::Lease => 6nat, _ => 9nat,
                },
                self.label()[0] == match self {
                    Self::Unit => 117u8, Self::Immutable => 105u8,
                    Self::Register => 114u8, Self::Lease => 108u8,
                },
        {
            reveal_strlit("units");
            reveal_strlit("immutable");
            reveal_strlit("registers");
            reveal_strlit("leases");
            is_ascii_spec_bytes("units");
            is_ascii_spec_bytes("immutable");
            is_ascii_spec_bytes("registers");
            is_ascii_spec_bytes("leases");
            let s = self.label();
            assert(s.len() >= 5);
            assert(s.take(4)[0] == s[0]);
            assert forall|i: int| 0 <= i < s.len() implies #[trigger] path::acceptable(s, i, true) by {}
        }

        pub open spec fn directory(self, root: Option<&ObjectKey>) -> Seq<u8> {
            match root {
                Some(base) => base.raw().push(47u8) + self.label(),
                None => self.label(),
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FamilySpace {
    /// This component is independent of the provider and storage root.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.spec_bytes() == self.label(),
    ))]
    pub fn prefix(self) -> &'static str {
        match self {
            Self::Unit => "units",
            Self::Immutable => "immutable",
            Self::Register => "registers",
            Self::Lease => "leases",
        }
    }

    /// The fixed label is a legal public key. Only the combined extent can overflow.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (self.directory(root).len() <= isize::MAX),
            out matches Some(key) ==> key.raw() == self.directory(root),
    ))]
    pub(crate) fn mounted(self, root: Option<&ObjectKey>) -> Option<ObjectKey> {
        #[cfg(verus_keep_ghost)]
        proof! { self.spelling(); }
        let segment = ObjectKey::validated(self.prefix().to_owned()).ok()?;
        match root {
            Some(base) => base.joined(&segment),
            None => Some(segment),
        }
    }
}
