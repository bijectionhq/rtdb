//! What proves that the audience of a database admits a caller, for the reads that ask it once and trust the answer later.

#[path = "audience_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod audience_step;

use uuid::Uuid;

use rtdb_history::attachment::access::AttachmentAccess;
use rtdb_domain::tenant::TenantMember;

use audience_step::Reader;

/// A database whose audience admitted the caller. Only the audience checks of [`super::HeadAccess`] make one, so a read that
/// takes it cannot be asked for a database that nobody checked.
///
/// It says nothing of the caller's grant: whether that covers the database and holds the right is judged apart. It ages like
/// any answer, so a call checks again before it releases what it read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdmittedDatabase(Uuid);

impl AdmittedDatabase {
    pub(super) fn admitted(database: Uuid) -> Self { Self(database) }

    /// A database whose audience was not asked, for tests of what comes after the check.
    #[cfg(any(test, feature = "test-support"))]
    pub fn unasked(database: Uuid) -> Self { Self(database) }

    pub fn uuid(self) -> Uuid { self.0 }
}

/// A child whose fork filter the caller may open. Its own audience admitted the caller, or that of its parent before the child
/// is attached. It opens nothing else of the child.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkOpening(Uuid);

impl ForkOpening {
    pub(super) fn admitted(child: Uuid) -> Self { Self(child) }

    pub fn uuid(self) -> Uuid { self.0 }
}

impl From<AdmittedDatabase> for ForkOpening {
    fn from(database: AdmittedDatabase) -> Self { Self(database.0) }
}

/// Whose audience a read of footprints, censuses and floors asks.
#[derive(Clone, Copy)]
pub enum FootprintAudience<'a> {
    Member(Option<TenantMember<'a>>),
    /// A caller whom the configuration names as a census client reads databases of every audience.
    CensusClient,
    /// This node reads for itself. What it reads reaches a caller only after a check of that caller.
    Unreleased,
}

impl FootprintAudience<'_> {
    pub fn admits(self, access: &AttachmentAccess) -> bool {
        audience_step::admits(self.reader(access))
    }

    fn reader(self, access: &AttachmentAccess) -> Reader {
        match self {
            Self::Member(member) => Reader::Member(access.admits(member)),
            Self::CensusClient => Reader::CensusClient,
            Self::Unreleased => Reader::Unreleased,
        }
    }
}
