//! The version ceiling of a database's head annex (R60 RV2, RV3): an upper bound, durable on the Logkeeper head and
//! independent of the keepers, on every version home ever granted on the database's line.
//!
//! - **Raised before any lease passes it.** Home raises the ceiling by compare-and-set, in strides of
//!   [`VERSION_CEILING_STRIDE`], before a version lease above it is durable in its Mark. A home resumed under V9′ grants
//!   nothing above the ceiling until it has raised it to cover its new lease.
//! - **Monotone.** A raise to a ceiling at or below the one in force changes nothing.
//! - **Final at the end.** Logkeeper refuses `set_annex` on an ended head, and so does [`DatabaseLog::raise_version_ceiling`]:
//!   the ceiling an ended head carries is the one a home-loss successor reads ([`ended_version_ceiling`]) to place its first
//!   version above every version the lost home could have granted.
//! - **Absent at N = 1.** A database of one shard has no home, so nothing raises its ceiling, and its annex states none.

use logkeeper_contract::{Head, Refusal, SealSends, Versioned, WriteResult};
use rtdb_value::coord::Version;

use crate::{DatabaseLog, head_annex::HeadAnnex};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stride;

pub use stride::VERSION_CEILING_STRIDE;

/// The ceiling home raises to before a lease through `through` is durable: the least multiple of
/// [`VERSION_CEILING_STRIDE`] at or above `through`, or the end of the line where none is.
pub fn stride_over(through: Version) -> Version {
    Version(stride::over(through.0))
}

/// The ceiling `held`, if it is at least `asked`.
fn reaches(held: Option<Version>, asked: Version) -> Option<Version> {
    stride::reaches(held.map(|held| held.0), asked.0).map(Version)
}

fn permits_ceiling_access(head: &Versioned<Head>, access: stride::Access) -> bool {
    stride::permits(access, matches!(head.value, Head::Ended { .. }))
}

/// The version ceiling `head` carries: `None` where no home ever raised one.
pub fn version_ceiling(head: &Versioned<Head>) -> Result<Option<Version>, Refusal> {
    Ok(HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?.version_ceiling)
}

/// The version ceiling of `head`, an ended head of a lost home's database (R60 RV2): its successor's first version F′ lies
/// above it and above the highest version in any surviving shard stream. Only an ended head's ceiling is final, so any
/// other head is refused [`Refusal::InvalidBasis`]: a ceiling read off an open head may still rise.
pub fn ended_version_ceiling(head: &Versioned<Head>) -> Result<Option<Version>, Refusal> {
    if !permits_ceiling_access(head, stride::Access::Successor) {
        return Err(Refusal::InvalidBasis);
    }
    version_ceiling(head)
}

impl DatabaseLog {
    /// The version ceiling on this database's head now: `None` where no home ever raised one.
    pub async fn version_ceiling(&self) -> WriteResult<Option<Version>> {
        let observed = self.observe_head().await?;
        Ok(version_ceiling(&observed.head)?)
    }

    /// Raises the version ceiling on this database's head to `ceiling` by compare-and-set of its annex, keeping every other
    /// section, and returns the ceiling in force after it: at least `ceiling`. Monotone: a ceiling at or below the one in
    /// force changes nothing. An ended head is refused [`Refusal::Ended`]: its ceiling is final. A competing annex write is
    /// retried over the head it left; an outcome left unknown is settled by reading the head back, since a raise repeated
    /// over its own landed write changes nothing. Once a send was unknown, a raise that stops without finding its ceiling
    /// answers `Unknown`, never a refusal: the raise may have landed before the head ended.
    pub async fn raise_version_ceiling(&self, ceiling: Version) -> WriteResult<Version> {
        let mut sends = SealSends::default();
        let raised = self.raise_version_ceiling_over(&mut sends, ceiling).await;
        raised.map_err(|error| sends.conclude(error))
    }

    async fn raise_version_ceiling_over(&self, sends: &mut SealSends, ceiling: Version) -> WriteResult<Version> {
        for _ in 0..crate::database_scope::MAX_ANNEX_RETRY {
            let head = self.observe_head().await?.into_head();
            if !permits_ceiling_access(&head, stride::Access::Raise) {
                return Err(Refusal::Ended { current: Box::new(head) }.into());
            }
            let mut open = self.open_annex(head).await?;
            let annex = open.value_mut();
            match stride::plan(annex.version_ceiling.map(|held| held.0), ceiling.0) {
                stride::Change::Keep(held) => return Ok(Version(held)),
                stride::Change::Write(next) => annex.version_ceiling = Some(Version(next)),
            }
            if let Some(committed) = self.resend_annex(sends, open).await? {
                return reaches(version_ceiling(&committed)?, ceiling).ok_or_else(|| Refusal::Corrupted.into());
            }
        }
        Err(Refusal::Busy.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_final_ceiling_cannot_rise_and_an_open_ceiling_cannot_bound_a_successor() {
        use stride::{Access, Change, permits, plan};

        assert!(permits(Access::Raise, false));
        assert!(!permits(Access::Raise, true));
        assert!(!permits(Access::Successor, false));
        assert!(permits(Access::Successor, true));
        assert!(matches!(plan(None, 0), Change::Write(0)));
        assert!(matches!(plan(Some(0), 0), Change::Keep(0)));
        assert!(matches!(plan(Some(11), 9), Change::Keep(11)));
        assert!(matches!(plan(Some(9), 11), Change::Write(11)));
        assert!(matches!(plan(Some(u64::MAX), u64::MAX), Change::Keep(u64::MAX)));
        assert_eq!(reaches(None, Version(0)), None);
        assert_eq!(reaches(Some(Version(9)), Version(11)), None);
        assert_eq!(reaches(Some(Version(13)), Version(11)), Some(Version(13)));
    }

    #[test]
    fn the_ceiling_rises_in_strides_of_two_to_the_thirty_two() {
        assert_eq!(stride_over(Version(1)), Version(VERSION_CEILING_STRIDE));
        assert_eq!(stride_over(Version(VERSION_CEILING_STRIDE)), Version(VERSION_CEILING_STRIDE), "a stride boundary covers itself");
        assert_eq!(stride_over(Version(VERSION_CEILING_STRIDE + 1)), Version(2 * VERSION_CEILING_STRIDE));
        assert_eq!(stride_over(Version(u64::MAX - 1)), Version(u64::MAX), "the end of the line bounds every version");
        for through in [1, 1 << 16, (1 << 32) - 1, 3 << 32, (5 << 32) + 7] {
            let ceiling = stride_over(Version(through));
            assert!(ceiling.0 >= through && ceiling.0 % VERSION_CEILING_STRIDE == 0);
            assert!(ceiling.0 - through < VERSION_CEILING_STRIDE, "one stride at most above the lease");
        }
    }
}
