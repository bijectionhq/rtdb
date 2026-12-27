//! The durable record of a dropped database that is destroyed although part of its log was never certified.
//!
//! The incident lives at `lineage/<dropped>/disposed-unread` and outlives the database. Where part of the log can never be
//! read, each living relative also carries the same content at `lineage/<relative>/unread-relatives/<dropped>`: an erase
//! whose acknowledgement was never sent may be missing there, and an operator can only repeat it there.

#[path = "unread_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unread_step;
use unread_step as step;

use super::*;

const RECORD_FORMAT: u8 = 3;
pub(super) const UNREAD_RELATIVES: &str = "unread-relatives";

/// Why a range can never be read again, by the segment that proves it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum UnreadableProof {
    /// Both regions hold the permanent tombstone of the segment's key.
    KeyRetired { segment: Uuid },
    /// Every keeper of the segment said that it stores nothing of it, except the silent ones in `destroyed`.
    StoredNowhere { segment: Uuid, destroyed: Vec<StatedStore> },
    /// An operator declared the log lost, and `successor` continues what survived. No keeper says where the lost tail ended.
    DeclaredLost { successor: Uuid },
}

/// A keeper store that an operator stated to be destroyed, with the statement as it stood when the range was judged.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StatedStore {
    pub keeper: Uuid,
    pub store: Uuid,
    pub statement: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnreadableRange {
    pub from: u64,
    pub through: u64,
    pub proof: UnreadableProof,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisposedUnread {
    pub database: Uuid,
    pub end: u64,
    /// The inclusive ranges that no stored root, sealed pack or opened last segment certified.
    /// This says nothing about whether they could be read. `unreadable` and `not_asked` do.
    pub uncertified: Vec<(u64, u64)>,
    /// The parts of `uncertified` that nobody tried to read, because no relative was left that could miss an erase in them.
    /// They may have been intact.
    pub not_asked: Vec<(u64, u64)>,
    /// The parts of `uncertified` that are proven lost for good. The parts in neither list opened, or were never this log's.
    pub unreadable: Vec<UnreadableRange>,
    /// The decision about retention holds that the drop's order carried.
    pub holds: String,
    /// The last erase the database published to its relatives. Its mark is closed, so no later one can follow.
    pub erased_through: Option<u64>,
    /// The last masking record of the log. An unpublished erase stood there if this is past `erased_through`.
    pub last_masking: u64,
    /// Every other member of the fork family that was not itself being disposed.
    pub relatives: BTreeSet<Uuid>,
}

fn incident_key(database: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/disposed-unread", database.simple()))?.key().clone())
}

impl DisposedUnread {
    /// Whether this record still names everything one pass observes: the same end, no wider range and no new relative.
    pub fn covers(&self, end: u64, uncertified: &[(u64, u64)], relatives: &BTreeSet<Uuid>) -> bool {
        step::covers_pass(self.end, end, relatives.is_subset(&self.relatives))
            && uncertified.iter().all(|&(from, through)| self.uncertified.iter().any(|&(low, high)| step::covers_range(low, high, from, through)))
    }

    /// Whether a part of the proof is an operator's statement, which the keeper it names can still contradict.
    pub fn rests_on_a_statement(&self) -> bool {
        self.unreadable.iter().any(|range| matches!(&range.proof, UnreadableProof::StoredNowhere { destroyed, .. } if step::uses_statement(destroyed.len())))
    }

    /// `database`'s incident. It is stored only after every flag it promises.
    pub async fn of(store: &UnitStore, database: Uuid) -> Result<Option<Self>> {
        let Some((record, _)) = read_record::<Self>(store, &incident_key(database)?, RECORD_FORMAT).await? else { return Ok(None) };
        step::checked_record(database.as_u128(), record.database.as_u128(), record).map(Some).ok_or_else(malformed)
    }

    /// The disposed relatives in which an erase `database` never received may have stood, as its own flags, those of its
    /// ancestors and the incidents of its ancestors say ([`super::owed_erase::OwedErase::flagged`]).
    pub async fn flagged(store: &UnitStore, database: Uuid) -> Result<Vec<Self>> {
        let mut flags = BTreeMap::new();
        for member in with_ancestors(store, database).await? {
            Self::collect_flags(store, member, &mut flags).await?;
            if step::is_ancestor(member.as_u128(), database.as_u128())
                && let Some(record) = Self::of(store, member).await?.filter(|record| step::carries_loss(record.unreadable.len()))
            {
                flags.insert(member, record);
            }
        }
        Ok(flags.into_values().collect())
    }

    async fn collect_flags(store: &UnitStore, member: Uuid, flags: &mut BTreeMap<Uuid, Self>) -> Result<()> {
        for dropped in indexed(store, member, UNREAD_RELATIVES).await? {
            let key = child_entry(member, UNREAD_RELATIVES, dropped)?;
            if let Some((record, _)) = read_record::<Self>(store, key.key(), RECORD_FORMAT).await? {
                let record = step::checked_record(dropped.as_u128(), record.database.as_u128(), record).ok_or_else(malformed)?;
                flags.insert(dropped, record);
            }
        }
        Ok(())
    }

    /// Flags the relatives first, then stores the incident, so that a stored incident proves the flags.
    pub async fn record(&self, store: &UnitStore) -> Result<()> {
        if !self.unreadable.is_empty() {
            for &relative in &self.relatives {
                self.write(store, child_entry(relative, UNREAD_RELATIVES, self.database)?.key()).await?;
            }
        }
        self.write(store, &incident_key(self.database)?).await
    }

    async fn write(&self, store: &UnitStore, key: &ObjectKey) -> Result<()> { write_record(store, key, RECORD_FORMAT, self).await }
}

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
    if stored { return Ok(()); }
    Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Another disposal pass changed the disposal record"))
}

pub(super) async fn read_record<T: serde::de::DeserializeOwned>(store: &UnitStore, key: &ObjectKey, format: u8) -> Result<Option<(T, Tag)>> {
    let Some((bytes, tag)) = store.get_tagged(key).await? else { return Ok(None) };
    let body = unframed(&bytes, format, rtdb_format::errors::FORMAT_UNSUPPORTED, "A disposal record")?;
    Ok(Some((serde_json::from_slice(body).map_err(|_| malformed())?, tag)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn incident() -> DisposedUnread {
        DisposedUnread {
            database: Uuid::from_u128(1), end: 9, uncertified: vec![(3, 6)], not_asked: Vec::new(),
            unreadable: vec![UnreadableRange { from: 3, through: 6, proof: UnreadableProof::StoredNowhere {
                segment: Uuid::from_u128(7),
                destroyed: vec![StatedStore { keeper: Uuid::from_u128(8), store: Uuid::from_u128(9), statement: "disk shredded".into() }],
            } }],
            holds: "none".into(), erased_through: Some(2), last_masking: 5, relatives: BTreeSet::from([Uuid::from_u128(2)]),
        }
    }

    #[test]
    fn an_incident_covers_no_wider_range_new_relative_or_other_end() {
        let incident = incident();
        let known = incident.relatives.clone();
        assert!(incident.covers(9, &[(3, 6)], &known));
        assert!(incident.covers(9, &[(4, 5)], &BTreeSet::new()));
        assert!(!incident.covers(9, &[(3, 7)], &known));
        assert!(!incident.covers(8, &[(3, 6)], &known));
        assert!(!incident.covers(9, &[(3, 6)], &BTreeSet::from([Uuid::from_u128(4)])));
    }

    #[tokio::test]
    async fn every_living_relative_carries_what_an_operator_needs_to_repeat_an_erase() {
        let store = rtdb_unit_store::memory::units();
        let incident = incident();
        let relative = Uuid::from_u128(2);
        assert_eq!(DisposedUnread::of(&store, incident.database).await.unwrap(), None);
        incident.record(&store).await.unwrap();
        incident.record(&store).await.unwrap();
        assert_eq!(DisposedUnread::of(&store, incident.database).await.unwrap(), Some(incident.clone()));
        assert_eq!(DisposedUnread::flagged(&store, relative).await.unwrap(), [incident.clone()]);
        remove(&store, relative).await.unwrap();
        assert!(DisposedUnread::flagged(&store, relative).await.unwrap().is_empty());
        remove(&store, incident.database).await.unwrap();
        assert_eq!(DisposedUnread::of(&store, incident.database).await.unwrap(), Some(incident));
    }
}
