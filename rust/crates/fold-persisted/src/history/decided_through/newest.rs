//! The register of the newest version that decided an answer. The Verus area is `section_fields`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
use rtdb_storage_encoding::proto_field::FieldError;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use crate::sections::fields::one;
use crate::sections::fields::{read_one, write_one};

/// The newest version whose record can have changed an answer, sweeps aside. `None` where the image that the head was
/// opened from did not say, until the next such record.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DecidedThrough(pub(crate) Option<Version>);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for DecidedThrough {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 is None,))]
    fn default() -> Self { Self(None) }
}

#[cfg(verus_keep_ghost)]
verus! {
/// The bytes of the section for a known version.
pub(crate) open spec fn image(version: Version) -> Seq<u8> { one(version.0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecidedThrough {
    /// The register of a head that has folded nothing after `version`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == Some(version)))]
    pub(crate) fn at(version: Version) -> Self { Self(Some(version)) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.0 is Some)))]
    pub(crate) fn is_known(self) -> bool { self.0.is_some() }

    /// Only a recognized family known to leave answers alone can skip the decision.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).0 == if changes == Some(false) {
            old(self).0
        } else {
            match old(self).0 {
                Some(held) => if held.0 >= version.0 { Some(held) } else { Some(version) },
                None => Some(version),
            }
        },
    ))]
    pub(super) fn fold_family(&mut self, version: Version, changes: Option<bool>) {
        if !matches!(changes, Some(false)) { self.decide(version); }
    }

    /// Folds a record at `version` that can have changed an answer. A record folded out of its order, over a head that a
    /// later one already moved, never takes the register back.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).0 matches Some(newest) && version.0 <= newest.0 && (newest == version || old(self).0 == Some(newest)),
        old(self).0 matches Some(held) ==> held.0 <= final(self).0->Some_0.0,
    ))]
    pub(crate) fn decide(&mut self, version: Version) {
        if let Some(newest) = self.0 {
            if newest.0 >= version.0 { return; }
        }
        self.0 = Some(version);
    }

    /// The section's bytes, none while the version is unknown.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self.0 is Some,
        out matches Some(bytes) ==> bytes@ == image(self.0->Some_0),
    ))]
    pub(crate) fn payload(&self) -> Option<Vec<u8>> {
        match self.0 { Some(version) => Some(write_one(version.0)), None => None }
    }

    /// Reads exactly the bytes that [`Self::payload`] writes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(section) ==> (section.0 matches Some(version) && image(version) == bytes@),
        out is Err ==> forall|version: Version| (#[trigger] image(version)) != bytes@,
    ))]
    pub(crate) fn read_payload(bytes: &[u8]) -> Result<Self, FieldError> {
        let version = read_one(bytes)?;
        Ok(Self::at(Version(version)))
    }
}
