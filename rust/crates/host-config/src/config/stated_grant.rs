//! What one database grant of the configuration gives, and which grants contradict themselves.
//!
//! A grant gives a right only where it says so. Control brings the footprint read of a database that the account reads. It
//! brings neither Erase nor the handoff of a writer. A grant that states a right it can never use is refused, because
//! whoever wrote it believes that the account has it. Export has no word here: a copy asks for a signed chain, which no
//! configured account has.
//!
//! The Verus area `stated_grant` proves this over the shipped function.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Access {
    Deny,
    Read,
    ReadAndHandoffWriter,
    ReadWrite,
    Admin,
    Erase,
}

/// The words of a grant.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Stated {
    pub(super) access: Access,
    pub(super) control: bool,
    pub(super) erase: bool,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Given {
    pub(super) read: bool,
    pub(super) write: bool,
    pub(super) handoff: bool,
    pub(super) footprint: bool,
    pub(super) erase: bool,
}

/// Why a grant contradicts itself.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Contradiction {
    EraseDenied,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Contradiction {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == "A grant with access: DENY cannot have erase: true"@,
    ))]
    pub(super) const fn reason(self) -> &'static str {
        match self {
            Self::EraseDenied => "A grant with access: DENY cannot have erase: true",
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn holds_of(why: Contradiction, stated: Stated) -> bool {
    match why {
        Contradiction::EraseDenied => stated.erase && stated.access is Deny,
    }
}

}

/// The rights of a grant, or a reason to refuse the configuration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Err(why) ==> holds_of(why, stated),
        out is Ok ==> forall|why: Contradiction| !#[trigger] holds_of(why, stated),
        out matches Ok(given) ==> {
            &&& given.read == !(stated.access is Deny || stated.access is Erase)
            &&& given.write == (stated.access is ReadWrite || stated.access is Admin)
            &&& given.handoff == (stated.access is ReadAndHandoffWriter)
            &&& given.footprint == (stated.control && given.read)
            &&& given.erase == (stated.erase || stated.access is Erase)
        },
))]
pub(super) const fn give(stated: Stated) -> Result<Given, Contradiction> {
    let (read, write, handoff) = match stated.access {
        Access::Deny | Access::Erase => (false, false, false),
        Access::Read => (true, false, false),
        Access::ReadAndHandoffWriter => (true, false, true),
        Access::ReadWrite | Access::Admin => (true, true, false),
    };
    if stated.erase && matches!(stated.access, Access::Deny) {
        return Err(Contradiction::EraseDenied);
    }
    Ok(Given {
        read,
        write,
        handoff,
        footprint: stated.control && read,
        erase: stated.erase || matches!(stated.access, Access::Erase),
    })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if deny { Some(Access::Deny) }
        else if read { Some(Access::Read) }
        else if handoff { Some(Access::ReadAndHandoffWriter) }
        else if admin { Some(Access::Admin) }
        else if erase { Some(Access::Erase) }
        else if write { Some(Access::ReadWrite) }
        else { None },
))]
pub(super) fn named_access(deny: bool, read: bool, handoff: bool, admin: bool, erase: bool, write: bool) -> Option<Access> {
    if deny { Some(Access::Deny) }
    else if read { Some(Access::Read) }
    else if handoff { Some(Access::ReadAndHandoffWriter) }
    else if admin { Some(Access::Admin) }
    else if erase { Some(Access::Erase) }
    else if write { Some(Access::ReadWrite) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> requested || access is Admin,
))]
pub(super) fn controls(access: Access, requested: bool) -> bool {
    requested || matches!(access, Access::Admin)
}
