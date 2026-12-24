//! Through which erase the ledger of a database is settled, as one empty marker for each settled entry.
//!
//! The marker adds something and takes nothing away: every entry of the ledger stays, and so does every closed unit. No marker
//! says that nothing is settled. Ordered retirement ([`crate::retirement`]) forgets, and this does not.
//!
//! The name of a marker says all, and the newest name counts. It lies in the erase ledger, so its admission announces it, the
//! mark that ends the erases of a database refuses it, and the disposal lists it
//! ([`rtdb_unit_store::publication::ending::WriterKind::EraseLedger`]). A review that slept past the disposal stores nothing.
//!
//! Nothing ships a marker to the recovery region. So a database that is opened from a recovery point finds none, and takes
//! nothing for settled that its older roots may still hold.

use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::{scoped_path::ScopedObjectPath, unit_store::UnitStore};
use rtdb_value::{error::Result, ordered_hex::parse_u64_hex16};
use uuid::Uuid;

mod family;
pub(crate) mod opening;
mod order;
pub mod page;

pub use family::{Joined, NamedDeadlines, all_answered, deadline_passes, second_reading};
pub use order::{Review, Settled, Step};

/// The directory of `issuer`'s markers in `domain`.
pub(crate) fn directory(domain: &str, issuer: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::new(format!("data/{domain}/erase-ledger/settled"), issuer)?)
}

/// The inverted position and the number. Where a provider lists by name, the first entry of a listing is the newest marker. No
/// provider promises that order, so [`frontier`] reads the whole listing. An opening may take the newest marker of one short page:
/// each marker is true for itself, so an older one only settles less.
fn name(settled: Settled) -> String { format!("{:016x}.{:016x}", !settled.through, settled.entries) }

fn parse(directory: &ScopedObjectPath, key: &ObjectKey) -> Result<Settled> {
    directory.name(key.as_str()).and_then(|name| name.split_once('.'))
        .and_then(|(through, entries)| Some(Settled { through: !parse_u64_hex16(through)?, entries: parse_u64_hex16(entries)? }))
        .ok_or_else(|| crate::erase_ledger::corrupt(format!("Unexpected name of a settled erase {}", key.as_str())))
}

/// How far the ledger of `issuer` is settled. `None` says that no erase of it is known to be. No marker is opened, so one whose
/// writer stopped before it published its key counts too: the review was over before the write.
pub async fn frontier(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Option<Settled>> {
    let directory = directory(domain, issuer)?;
    let mut newest: Option<Settled> = None;
    for object in store.list(Some(directory.key())).await? {
        let settled = parse(&directory, &object.key)?;
        if newest.is_none_or(|newest| newest.through < settled.through) { newest = Some(settled); }
    }
    Ok(newest)
}

/// Raises what stands by the entry that `review` finished, with a marker through `marking`, a writer under the issuer's
/// publication keyring that the caller publishes afterwards. Answers what stands then. A review that lacks a reading, or whose
/// entry is not the next one, raises nothing.
pub async fn raise(store: &UnitStore, marking: &UnitStore, domain: &str, issuer: Uuid, review: Review) -> Result<Option<Settled>> {
    let standing = frontier(store, domain, issuer).await?;
    let Some(next) = order::raised(standing, review) else { return Ok(standing) };
    crate::erase_ledger::put_once(marking, &directory(domain, issuer)?.object(name(next))?).await?;
    Ok(Some(next))
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOMAIN: &str = "test";

    fn finished(position: u64, number: u64) -> Review {
        [Step::Receipt, Step::Sources, Step::Deadlines, Step::Images, Step::Family].into_iter()
            .fold(Review::of(position, number), |review, step| review.passed(step, true).unwrap())
    }

    /// Unrun.
    #[tokio::test]
    async fn the_record_rises_by_one_finished_review_at_a_time_and_never_past_an_entry() {
        let store = rtdb_unit_store::memory::writer();
        let issuer = Uuid::from_u128(1);
        assert_eq!(frontier(store.as_ref(), DOMAIN, issuer).await.unwrap(), None);
        assert_eq!(raise(store.as_ref(), store.as_ref(), DOMAIN, issuer, finished(9, 2)).await.unwrap(), None, "the first entry is not reviewed");
        let first = Some(Settled { through: 4, entries: 1 });
        assert_eq!(raise(store.as_ref(), store.as_ref(), DOMAIN, issuer, finished(4, 1)).await.unwrap(), first);
        assert_eq!(raise(store.as_ref(), store.as_ref(), DOMAIN, issuer, finished(4, 1)).await.unwrap(), first, "a repeat changes nothing");
        assert_eq!(raise(store.as_ref(), store.as_ref(), DOMAIN, issuer, finished(12, 3)).await.unwrap(), first, "entry 2 waits");
        let unread = Review::of(9, 2).passed(Step::Receipt, true).unwrap();
        assert_eq!(raise(store.as_ref(), store.as_ref(), DOMAIN, issuer, unread).await.unwrap(), first, "four readings are missing");
        assert!(Review::of(9, 2).passed(Step::Images, true).is_none(), "the images are not read first");
        let second = Some(Settled { through: 9, entries: 2 });
        assert_eq!(raise(store.as_ref(), store.as_ref(), DOMAIN, issuer, finished(9, 2)).await.unwrap(), second);
        assert_eq!(frontier(store.as_ref(), DOMAIN, issuer).await.unwrap(), second);
        assert_eq!(frontier(store.as_ref(), DOMAIN, Uuid::from_u128(2)).await.unwrap(), None);
    }

    /// Unrun.
    #[test]
    fn a_newer_marker_has_the_smaller_name_and_says_the_same_again() {
        let directory = directory(DOMAIN, Uuid::from_u128(1)).unwrap();
        let (old, new) = (Settled { through: 4, entries: 1 }, Settled { through: 9, entries: 2 });
        assert!(name(new) < name(old));
        for settled in [old, new] { assert_eq!(parse(&directory, &directory.object(name(settled)).unwrap()).unwrap(), settled); }
    }

    /// Unrun. The review sleeps until the disposal of the database has swept its names.
    #[tokio::test]
    async fn a_review_that_sleeps_past_the_disposal_stores_no_marker() {
        use rtdb_unit_store::publication::ending::{EndMark, close};

        let store = rtdb_unit_store::memory::writer();
        let (ended, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
        close(store.as_ref(), ended, EndMark::Erases).await.unwrap();
        let refused = raise(store.as_ref(), store.as_ref(), DOMAIN, ended, finished(4, 1)).await.unwrap_err();
        assert_eq!(refused.code, rtdb_unit_store::errors::CLAIMS_CLOSED);
        assert_eq!(frontier(store.as_ref(), DOMAIN, ended).await.unwrap(), None);
        assert!(raise(store.as_ref(), store.as_ref(), DOMAIN, other, finished(4, 1)).await.unwrap().is_some());
    }
}
