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

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Access {
    Deny,
    Read,
    ReadAndHandoffWriter,
    ReadWrite,
}

/// The words of a grant.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Stated {
    pub(super) access: Access,
    /// `labels: {all: true}`.
    pub(super) all_labels: bool,
    /// It lists labels to read.
    pub(super) read_labels: bool,
    /// It lists labels to write.
    pub(super) write_labels: bool,
    pub(super) control: bool,
    pub(super) erase: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Given {
    pub(super) read: bool,
    pub(super) write: bool,
    pub(super) handoff: bool,
    pub(super) footprint: bool,
    /// Rows that carry a label.
    pub(super) protected: bool,
    pub(super) erase: bool,
}

/// Why a grant contradicts itself.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Contradiction {
    ControlOfSomeLabels,
    EraseOfSomeLabels,
    EraseDenied,
    LabelsUnread,
    LabelsUnwritten,
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl Contradiction {
    pub(super) const fn reason(self) -> &'static str {
        match self {
            Self::ControlOfSomeLabels => "A Control grant requires labels: {all: true}",
            Self::EraseOfSomeLabels => "A grant with erase: true requires labels: {all: true}, because an erasure is ordered over the whole database",
            Self::EraseDenied => "A grant with access: DENY cannot have erase: true",
            Self::LabelsUnread => "A grant that lists labels.read requires an access that reads",
            Self::LabelsUnwritten => "A grant that lists labels.write requires access: READ_WRITE",
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn holds_of(why: Contradiction, stated: Stated) -> bool {
    match why {
        Contradiction::ControlOfSomeLabels => stated.control && !stated.all_labels,
        Contradiction::EraseOfSomeLabels => stated.erase && !stated.all_labels,
        Contradiction::EraseDenied => stated.erase && stated.access is Deny,
        Contradiction::LabelsUnread => stated.read_labels && stated.access is Deny,
        Contradiction::LabelsUnwritten => stated.write_labels && !(stated.access is ReadWrite),
    }
}

}

/// The rights of a grant, or a reason to refuse the configuration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Err(why) ==> holds_of(why, stated),
        out is Ok ==> forall|why: Contradiction| !#[trigger] holds_of(why, stated),
        out matches Ok(given) ==> {
            &&& given.read == !(stated.access is Deny)
            &&& given.write == (stated.access is ReadWrite)
            &&& given.handoff == (stated.access is ReadAndHandoffWriter)
            &&& given.footprint == (stated.control && given.read)
            &&& given.protected == (given.read && (stated.all_labels || stated.read_labels))
            &&& given.erase == stated.erase
        },
))]
pub(super) const fn give(stated: Stated) -> Result<Given, Contradiction> {
    if stated.control && !stated.all_labels {
        return Err(Contradiction::ControlOfSomeLabels);
    }
    let (read, write, handoff) = match stated.access {
        Access::Deny => (false, false, false),
        Access::Read => (true, false, false),
        Access::ReadAndHandoffWriter => (true, false, true),
        Access::ReadWrite => (true, true, false),
    };
    if stated.erase && !stated.all_labels {
        return Err(Contradiction::EraseOfSomeLabels);
    }
    if stated.erase && !read {
        return Err(Contradiction::EraseDenied);
    }
    if stated.read_labels && !read {
        return Err(Contradiction::LabelsUnread);
    }
    if stated.write_labels && !write {
        return Err(Contradiction::LabelsUnwritten);
    }
    Ok(Given {
        read,
        write,
        handoff,
        footprint: stated.control && read,
        protected: read && (stated.all_labels || stated.read_labels),
        erase: stated.erase,
    })
}
