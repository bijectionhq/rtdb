//! The four disjoint provider mounts below one storage root.
#![allow(unexpected_cfgs)]

use super::ObjectKey;

#[cfg(verus_keep_ghost)]
use {super::path, vstd::{prelude::*, string::{is_ascii_spec_bytes, StringSliceAdditionalSpecFns}}};

/// The physical space selected by an object's family.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

        pub open spec fn address(self, root: Option<&ObjectKey>, key: Option<&ObjectKey>) -> Seq<u8> {
            match key {
                Some(object) => self.directory(root).push(47u8) + object.raw(),
                None => self.directory(root),
            }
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

    /// A single mount identifies the root. Compare the complete suffix
    /// after a checked separator without allocating another qualified path.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (mount.raw() == self.directory(root)),
    ))]
    pub(crate) fn covers(self, root: Option<&ObjectKey>, mount: &ObjectKey) -> bool {
        let path = mount.as_str();
        let label = self.prefix().as_bytes();
        let segment = match root {
            Some(base) => {
                let found = ObjectKey::suffix(path, base);
                #[cfg(verus_keep_ghost)]
                proof! {
                    if mount.raw() == self.directory(root) {
                        let n = base.raw().len() as int;
                        assert(mount.raw().take(n) =~= base.raw());
                        assert(mount.raw()[n] == 47);
                        assert(mount.raw().skip(n + 1) =~= label@);
                    }
                }
                let Some(rest) = found else { return false; };
                rest.as_bytes()
            }
            None => path.as_bytes(),
        };
        let same = segment == label;
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(segment@ =~= label@); } }
        same
    }

    /// The directory and relative name are both validated. Report capacity
    /// up to saturation, including the slash before each component.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out as int == ({
                let n = self.address(root, key).len();
                if n <= usize::MAX { n as int } else { usize::MAX as int }
            }),
    ))]
    pub(crate) fn extent(self, root: Option<&ObjectKey>, key: Option<&ObjectKey>) -> usize {
        let n = self.prefix().as_bytes().len();
        let size = match root {
            Some(base) => base.as_str().as_bytes().len().saturating_add(1).saturating_add(n),
            None => n,
        };
        match key {
            Some(k) => size.saturating_add(1).saturating_add(k.as_str().as_bytes().len()),
            None => size,
        }
    }
}
