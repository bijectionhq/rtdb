#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

use crate::{policy::PolicyVersions, rights::{Right, RightSet}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn allows(
        same_pool: bool, signed_pool: bool, exact_birth: bool, covered: bool, granted: u16, required: u16,
    ) -> bool {
        same_pool && signed_pool && exact_birth && covered && required != 0 && granted & required == required
    }

    pub open spec fn covers(
        same_use: bool, accepted: PolicyVersions, observed: PolicyVersions,
    ) -> bool {
        same_use && accepted.cell <= observed.cell && accepted.signer <= observed.signer
    }

    /// Whether a fixed identifier carries at least one nonzero byte.
    pub open spec fn nonzero(bytes: Seq<u8>) -> bool {
        exists|i: int| 0 <= i < bytes.len() && #[trigger] bytes[i] != 0
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allows(same_pool, signed_pool, exact_birth, covered, granted, required),
))]
pub(crate) fn authorize(
    same_pool: bool, signed_pool: bool, exact_birth: bool, covered: bool, granted: u16, required: u16,
) -> bool {
    same_pool && signed_pool && exact_birth && covered && required != 0 && granted & required == required
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(same_use, accepted, observed),
))]
pub(crate) fn advance(same_use: bool, accepted: PolicyVersions, observed: PolicyVersions) -> bool {
    same_use && observed.reach(accepted)
}

/// Every coordinate of a use survives an advance, including the lease and signed token.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> cell && pool && id && key && source && token,
))]
pub(crate) fn same_use(cell: bool, pool: bool, id: bool, key: bool, source: bool, token: bool) -> bool {
    cell && pool && id && key && source && token
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> nonzero(id@) && key_len > 0,
))]
pub(crate) fn exact_birth(id: &[u8; 16], key_len: usize) -> bool {
    key_len != 0 && is_nonzero(id)
}

/// Whether `bytes` contains at least one nonzero byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == nonzero(bytes@)))]
pub(crate) fn is_nonzero(bytes: &[u8]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes@.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] bytes@[k] == 0,
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[i as int] != 0); }
            return true;
        }
        i += 1;
    }
    false
}

/// Whether a database authorization that asks for Export satisfies the copy-export access requirements.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!needs_export || admits_copy_export),
))]
pub(crate) fn export_admitted(needs_export: bool, admits_copy_export: bool) -> bool {
    !needs_export || admits_copy_export
}

/// An account has already passed the realm check.
/// A key must also be the signed subject.
pub(crate) enum CopyActor {
    Account,
    Key([u8; 32]),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CopyActor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match *self {
        Self::Account => true,
        Self::Key(key) => key@ =~= verified@,
    }))]
    pub(crate) fn matches_member(&self, verified: &[u8; 32]) -> bool {
        let key = match self {
            Self::Account => return true,
            Self::Key(key) => key,
        };
        let mut i = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                *self == Self::Key(*key),
                i <= 32,
                forall|j: int| 0 <= j < i ==> #[trigger] key@[j] == verified@[j],
            decreases 32 - i,
        ))]
        while i < 32 {
            if key[i] != verified[i] { return false; }
            i += 1;
        }
        true
    }
}

/// The entire demand for a copy, shared by admission and actor binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.mask() == ((1u16 << Right::Read.place()) | (1u16 << Right::Export.place())),
    forall|right: Right| #[trigger] out.holds(right) <==> right == Right::Read || right == Right::Export,
))]
pub(crate) fn copy_export_rights() -> RightSet {
    RightSet::only(Right::Read).with(Right::Export)
}

/// An account has passed the realm check. A key must match the verified subject of this permit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> unrestricted
        && needed.mask() == ((1u16 << Right::Read.place()) | (1u16 << Right::Export.place()))
        && match *actor {
            CopyActor::Account => true,
            CopyActor::Key(key) => key@ =~= verified@,
        },
))]
pub(crate) fn copy_actor_bound(
    needed: RightSet, unrestricted: bool, actor: &CopyActor, verified: &[u8; 32],
) -> bool {
    needed.bits() == copy_export_rights().bits() && unrestricted && actor.matches_member(verified)
}

/// Whether a family member page is admitted: nonzero member id and strictly before role expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (nonzero(member@) && now < expires_at),
))]
pub(crate) fn member_page_admitted(member: &[u8; 16], now: i64, expires_at: i64) -> bool {
    is_nonzero(member) && expires_at > now
}

pub(crate) enum DirectoryFacts {
    Feed { same_pool: bool, ranges: usize, readable: bool },
    Route { pool_allowed: bool, key_len: usize, readable: bool },
    Journal { cell_wide: bool, readable: bool },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_cell && match facts {
        DirectoryFacts::Feed { same_pool, ranges, readable } => same_pool && ranges > 0 && readable,
        DirectoryFacts::Route { pool_allowed, key_len, readable } => pool_allowed && key_len > 0 && readable,
        DirectoryFacts::Journal { cell_wide, readable } => cell_wide && readable,
    }),
))]
pub(crate) fn directory_admitted(same_cell: bool, facts: DirectoryFacts) -> bool {
    if !same_cell { return false; }
    match facts {
        DirectoryFacts::Feed { same_pool, ranges, readable } => same_pool && ranges != 0 && readable,
        DirectoryFacts::Route { pool_allowed, key_len, readable } => pool_allowed && key_len != 0 && readable,
        DirectoryFacts::Journal { cell_wide, readable } => cell_wide && readable,
    }
}

/// Both the export restriction and the ordinary database grant apply to the same request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!needs_export || copy_allowed) && granted,
))]
pub(super) fn database_grant(needs_export: bool, copy_allowed: bool, granted: bool) -> bool {
    export_admitted(needs_export, copy_allowed) && granted
}

#[cfg(test)]
mod tests {
    use super::{CopyActor, DirectoryFacts, directory_admitted};

    #[test]
    fn a_key_actor_must_match_every_byte_of_the_verified_subject() {
        let verified = [7; 32];
        assert!(CopyActor::Account.matches_member(&verified));
        assert!(CopyActor::Key(verified).matches_member(&verified));
        for i in 0..32 {
            let mut other = verified;
            other[i] ^= 1;
            assert!(!CopyActor::Key(other).matches_member(&verified));
        }
    }

    #[test]
    fn only_the_exact_export_permit_binds_an_actor() {
        use super::{Right, RightSet, copy_actor_bound, copy_export_rights};

        let verified = [1; 32];
        let key = CopyActor::Key(verified);
        let rights = copy_export_rights();
        assert!(copy_actor_bound(rights, true, &key, &verified));
        assert!(copy_actor_bound(rights, true, &CopyActor::Account, &verified));
        assert!(!copy_actor_bound(rights, false, &key, &verified));
        assert!(!copy_actor_bound(rights, true, &key, &[2; 32]));
        for other in [RightSet::only(Right::Read), RightSet::only(Right::Export), rights.with(Right::Write)] {
            assert!(!copy_actor_bound(other, true, &key, &verified));
        }
    }

    #[test]
    fn a_new_observation_cannot_substitute_a_lease_or_token() {
        assert!(super::same_use(true, true, true, true, true, true));
        assert!(!super::same_use(true, true, true, true, false, true));
        assert!(!super::same_use(true, true, true, true, true, false));
        assert!(!super::exact_birth(&[0; 16], 1));
        assert!(!super::exact_birth(&[1; 16], 0));
        assert!(super::exact_birth(&[1; 16], 1));
    }

    #[test]
    fn directory_pages_require_their_own_scope_in_the_same_cell() {
        assert!(!directory_admitted(true, DirectoryFacts::Feed { same_pool: true, ranges: 0, readable: true }));
        assert!(!directory_admitted(true, DirectoryFacts::Route { pool_allowed: true, key_len: 0, readable: true }));
        assert!(!directory_admitted(true, DirectoryFacts::Journal { cell_wide: false, readable: true }));
    }
}
