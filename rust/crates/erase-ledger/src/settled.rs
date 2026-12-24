//! Through which erase the ledger of a database is settled, as one small record that only rises.
//!
//! The record adds something and takes nothing away: every entry of the ledger stays, and so does every closed unit. A missing
//! record says that nothing is settled. Ordered retirement ([`crate::retirement`]) forgets, and this does not.
//!
//! The record lies in a register of its own region, and no recovery point holds it. So a database that is opened from a
//! recovery point finds none, and takes nothing for settled that its older roots may still hold.

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag, key::ObjectKey};
use rtdb_unit_store::{collection_kind::CollectionKind, unit_store::UnitStore};
use rtdb_value::{error::{Anomaly, Result}, format_tag};
use uuid::Uuid;

mod order;

pub use order::{Review, Settled, Step};

const RECORD: &[u8] = format_tag::named(b"rtdb/erases-settled/v1\0");

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::ERASE_LEDGER, "The record of the settled erases does not open")
}

fn key(domain: &str, issuer: Uuid) -> Result<ObjectKey> {
    rtdb_log::terminal_register::component("domain", domain)?;
    Ok(CollectionKind::ErasesSettled.of(issuer)?.object(domain)?)
}

async fn observed(store: &UnitStore, key: &ObjectKey) -> Result<Option<(Settled, Tag)>> {
    store.get_tagged(key).await?.map(|(bytes, tag)| {
        let settled = rtdb_value::cbor_record::decode(format_tag::body(RECORD, &bytes).ok_or_else(invalid)?).map_err(|_| invalid())?;
        Ok((settled, tag))
    }).transpose()
}

/// How far the ledger of `issuer` is settled. `None` says that no erase of it is known to be.
pub async fn frontier(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Option<Settled>> {
    Ok(observed(store, &key(domain, issuer)?).await?.map(|(settled, _)| settled))
}

/// Raises the record of `issuer` by the entry that `review` finished, and answers what stands then. A review that lacks a
/// reading, or whose entry is not the next one, raises nothing, and neither does one that another pass overtook.
pub async fn raise(store: &UnitStore, domain: &str, issuer: Uuid, review: Review) -> Result<Option<Settled>> {
    let key = key(domain, issuer)?;
    let observed = observed(store, &key).await?;
    let standing = observed.as_ref().map(|(settled, _)| *settled);
    let Some(next) = order::raised(standing, review) else { return Ok(standing) };
    let mut bytes = RECORD.to_vec();
    ciborium::into_writer(&next, &mut bytes).map_err(|_| invalid())?;
    let bytes = Bytes::from(bytes);
    let raised = match observed {
        Some((_, tag)) => matches!(store.replace(&key, &tag, bytes).await?, ReplaceOutcome::Replaced(_)),
        None => matches!(store.create(&key, bytes).await?, CreateOutcome::Created(_)),
    };
    if raised { Ok(Some(next)) } else { frontier(store, domain, issuer).await }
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
        let store = rtdb_unit_store::memory::units();
        let issuer = Uuid::from_u128(1);
        assert_eq!(frontier(&store, DOMAIN, issuer).await.unwrap(), None);
        assert_eq!(raise(&store, DOMAIN, issuer, finished(9, 2)).await.unwrap(), None, "the first entry is not reviewed");
        let first = Some(Settled { through: 4, entries: 1 });
        assert_eq!(raise(&store, DOMAIN, issuer, finished(4, 1)).await.unwrap(), first);
        assert_eq!(raise(&store, DOMAIN, issuer, finished(4, 1)).await.unwrap(), first, "a repeat changes nothing");
        assert_eq!(raise(&store, DOMAIN, issuer, finished(12, 3)).await.unwrap(), first, "entry 2 waits");
        let unread = Review::of(9, 2).passed(Step::Receipt, true).unwrap();
        assert_eq!(raise(&store, DOMAIN, issuer, unread).await.unwrap(), first, "four readings are missing");
        assert!(Review::of(9, 2).passed(Step::Images, true).is_none(), "the images are not read first");
        let second = Some(Settled { through: 9, entries: 2 });
        assert_eq!(raise(&store, DOMAIN, issuer, finished(9, 2)).await.unwrap(), second);
        assert_eq!(frontier(&store, DOMAIN, issuer).await.unwrap(), second);
        assert_eq!(frontier(&store, DOMAIN, Uuid::from_u128(2)).await.unwrap(), None);
    }
}
