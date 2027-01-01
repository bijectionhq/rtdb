//! The durable record of a dropped database that is destroyed although part of its log was never certified.
//!
//! The incident lives at `lineage/<dropped>/disposed-unread` and outlives the database. Where part of the log can never be
//! read, each living relative also carries the same content at `lineage/<relative>/unread-relatives/<dropped>`: an erase
//! whose acknowledgement was never sent may be missing there, and an operator can only repeat it there.

#[path = "unread_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unread_step;
use unread_step as step;

pub use rtdb_domain::lost_erases::{DisposedUnread, UnreadableProof, UnreadableRange};

use super::*;

const RECORD_FORMAT: u8 = 4;
pub(super) const UNREAD_RELATIVES: &str = "unread-relatives";

fn incident_key(database: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/disposed-unread", database.simple()))?.key().clone())
}

/// Whether this record still names everything one pass observes: the same end, no wider range and no new relative.
pub fn covers(incident: &DisposedUnread, end: u64, uncertified: &[(u64, u64)], relatives: &BTreeSet<Uuid>) -> bool {
    step::covers_pass(incident.end, end, relatives.is_subset(&incident.relatives))
        && uncertified.iter().all(|&(from, through)| incident.uncertified.iter().any(|&(low, high)| step::covers_range(low, high, from, through)))
}

/// `database`'s incident. It is stored only after every flag it promises.
pub async fn of(store: &UnitStore, database: Uuid) -> Result<Option<DisposedUnread>> {
    let Some((record, _)) = read_record::<DisposedUnread>(store, &incident_key(database)?, RECORD_FORMAT).await? else { return Ok(None) };
    step::checked_record(database.as_u128(), record.database.as_u128(), record).map(Some).ok_or_else(malformed)
}

/// The disposed relatives in which an erase `database` never received may have stood, as its own flags, those of its
/// ancestors and the incidents of its ancestors say ([`super::owed_erase::flagged`]).
pub async fn flagged(store: &UnitStore, database: Uuid) -> Result<Vec<DisposedUnread>> {
    let mut flags = BTreeMap::new();
    for member in with_ancestors(store, database).await? {
        collect_flags(store, member, &mut flags).await?;
        if step::is_ancestor(member.as_u128(), database.as_u128())
            && let Some(record) = step::loss_evidence(of(store, member).await?.map(|record| (record.unreadable.len(), record)))
        {
            flags.insert(member, record);
        }
    }
    Ok(flags.into_values().collect())
}

async fn collect_flags(store: &UnitStore, member: Uuid, flags: &mut BTreeMap<Uuid, DisposedUnread>) -> Result<()> {
    for dropped in indexed(store, member, UNREAD_RELATIVES).await? {
        let key = child_entry(member, UNREAD_RELATIVES, dropped)?;
        if let Some((record, _)) = read_record::<DisposedUnread>(store, key.key(), RECORD_FORMAT).await? {
            let record = step::checked_record(dropped.as_u128(), record.database.as_u128(), record).ok_or_else(malformed)?;
            flags.insert(dropped, record);
        }
    }
    Ok(())
}

/// Flags the relatives first, then stores the incident, so that a stored incident proves the flags.
pub async fn record(store: &UnitStore, incident: &DisposedUnread) -> Result<()> {
    if !incident.unreadable.is_empty() {
        for &relative in &incident.relatives {
            write(store, incident, child_entry(relative, UNREAD_RELATIVES, incident.database)?.key()).await?;
        }
    }
    write(store, incident, &incident_key(incident.database)?).await
}

async fn write(store: &UnitStore, incident: &DisposedUnread, key: &ObjectKey) -> Result<()> { write_record(store, key, RECORD_FORMAT, incident).await }

/// Stores `record` at `key`, by CAS from the record as read. A repeat writes nothing.
pub(super) async fn write_record<T>(store: &UnitStore, key: &ObjectKey, format: u8, record: &T) -> Result<()>
where
    T: Serialize + serde::de::DeserializeOwned + PartialEq,
{
    let bytes = framed(format, &serde_json::to_vec(record).map_err(|_| malformed())?);
    let previous = read_record::<T>(store, key, format).await?;
    if !step::write_needed(previous.as_ref().map(|(stored, _)| stored == record)) { return Ok(()); }
    let stored = match previous {
        Some((_, tag)) => matches!(store.replace(key, &tag, bytes).await?, ReplaceOutcome::Replaced(_)),
        None => matches!(store.create(key, bytes).await?, CreateOutcome::Created(_)),
    };
    step::write_result(stored).ok_or_else(|| Anomaly::from_code(rtdb_store::errors::CONTENDED, "Another disposal pass changed the disposal record"))
}

pub(super) async fn read_record<T: serde::de::DeserializeOwned>(store: &UnitStore, key: &ObjectKey, format: u8) -> Result<Option<(T, Tag)>> {
    let Some((bytes, tag)) = store.get_tagged(key).await? else { return Ok(None) };
    let body = unframed(&bytes, format, rtdb_value::errors::FORMAT_UNSUPPORTED, "A disposal record")?;
    Ok(Some((serde_json::from_slice(body).map_err(|_| malformed())?, tag)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn incident() -> DisposedUnread {
        DisposedUnread {
            database: Uuid::from_u128(1), end: 9, uncertified: vec![(3, 6)], not_asked: Vec::new(),
            unreadable: vec![UnreadableRange { from: 3, through: 6, proof: UnreadableProof::Attested { at_ms: 7 } }],
            expected_version: 4, erased_through: Some(2), last_masking: 5, relatives: BTreeSet::from([Uuid::from_u128(2)]),
        }
    }

    #[test]
    fn an_incident_covers_no_wider_range_new_relative_or_other_end() {
        let incident = incident();
        let known = incident.relatives.clone();
        assert!(covers(&incident, 9, &[(3, 6)], &known));
        assert!(covers(&incident, 9, &[(4, 5)], &BTreeSet::new()));
        assert!(!covers(&incident, 9, &[(3, 7)], &known));
        assert!(!covers(&incident, 8, &[(3, 6)], &known));
        assert!(!covers(&incident, 9, &[(3, 6)], &BTreeSet::from([Uuid::from_u128(4)])));
    }

    #[tokio::test]
    async fn every_living_relative_carries_what_an_operator_needs_to_repeat_an_erase() {
        let store = crate::memory::units();
        let incident = incident();
        let relative = Uuid::from_u128(2);
        assert_eq!(of(&store, incident.database).await.unwrap(), None);
        record(&store, &incident).await.unwrap();
        record(&store, &incident).await.unwrap();
        assert_eq!(of(&store, incident.database).await.unwrap(), Some(incident.clone()));
        assert_eq!(flagged(&store, relative).await.unwrap(), [incident.clone()]);
        remove(&store, relative).await.unwrap();
        assert!(flagged(&store, relative).await.unwrap().is_empty());
        remove(&store, incident.database).await.unwrap();
        assert_eq!(of(&store, incident.database).await.unwrap(), Some(incident));
    }
}
