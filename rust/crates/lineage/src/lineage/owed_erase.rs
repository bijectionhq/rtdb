//! The durable record of an erase that an ended database committed, or may have, and can never publish.
//!
//! The incident lives at `lineage/<dropped>/owed-erase` and outlives the database. Each living relative carries the same
//! content at `lineage/<relative>/owed-erases/<dropped>`. The database's masking mark closes only after both, so an operator
//! can always find out where the erase has to be repeated.

use super::{*, unread::{UnreadableRange, read_record, write_record}};

#[path = "owed_erase_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed_erase_step;

const RECORD_FORMAT: u8 = 4;
pub(super) const OWED_ERASES: &str = "owed-erases";

/// An owed erase whose ledger entry was written before the database ended. It holds no plaintext: each value is what a
/// caller can compute from the row or unit that it asked to erase.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedErase {
    pub position: u64,
    /// The erase ids as the caller of each operation got them, or would have, in hex.
    pub erase_ids: Vec<String>,
    /// The row ids (iids) that the erase removed, in hex, by `schema.table`.
    pub rows: BTreeMap<String, BTreeSet<String>>,
    /// The digests of the units that the erase closed (`rtdb_value::unit_digest::UnitDigest`), in hex.
    pub units: Vec<String>,
    /// The code of the refusal where the entry, or a page of it, cannot be read. The erase stands at `position`, and what is
    /// missing above is unknown.
    pub unread: Option<String>,
}

/// Leaves the row ids and unit digests out: whoever guesses an erased value can confirm it against either, and an incident's
/// text goes to a log that outlives the erase. The record names them.
impl std::fmt::Debug for NamedErase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamedErase").field("position", &self.position).field("erase_ids", &self.erase_ids)
            .field("rows", &self.rows.values().map(std::collections::BTreeSet::len).sum::<usize>())
            .field("units", &self.units.len()).field("unread", &self.unread).finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwedErase {
    pub database: Uuid,
    pub end: u64,
    /// The last erase the database published to its relatives.
    pub erased_through: Option<u64>,
    /// The last masking record of the log. The owed erase stands at or below it, past `erased_through`.
    pub last_masking: u64,
    /// The parts of the log above its newest stored root that are lost for good. Where this is empty, the erase can still be
    /// read in the log until the disposal destroys it.
    ///
    /// An erase that stood there without a ledger entry is not in `named`, and nothing can describe it any more. Its caller
    /// got no answer, except after a declared loss, which may have taken an answered one. An erase id starts with its
    /// position (eight bytes, big-endian), so an id is compared with these ranges.
    pub unreadable: Vec<UnreadableRange>,
    /// The owed erases that the ledger still describes.
    pub named: Vec<NamedErase>,
    /// The code of the refusal that ended the last attempt to publish the erase. After a declared loss nobody could try.
    pub refusal: String,
    /// Every other member of the fork family that was not itself being disposed.
    pub relatives: BTreeSet<Uuid>,
}

fn incident_key(database: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/owed-erase", database.simple()))?.key().clone())
}

impl OwedErase {
    /// Whether this record flags every living relative observed now, for the same end.
    pub fn covers(&self, end: u64, relatives: &BTreeSet<Uuid>) -> bool {
        let possible = owed_erase_step::can_cover(self.end, end, relatives.len(), self.relatives.len());
        match owed_erase_step::coverage_hint(possible, relatives.len()) {
            Some(covered) => covered,
            None => relatives.is_subset(&self.relatives),
        }
    }

    /// `database`'s incident. It is stored only after every flag it promises.
    pub async fn of(store: &UnitStore, database: Uuid) -> Result<Option<Self>> {
        Self::read_at(store, &incident_key(database)?, database).await
    }

    async fn read_at(store: &UnitStore, key: &ObjectKey, expected: Uuid) -> Result<Option<Self>> {
        let read = read_record::<Self>(store, key, RECORD_FORMAT).await?;
        let checked = owed_erase_step::unversioned(read).map(|record| {
            let matches = owed_erase_step::record_matches(expected.as_u128(), record.database.as_u128());
            owed_erase_step::checked_record(record, matches)
        });
        owed_erase_step::record_value(checked).map_err(|_| malformed())
    }

    /// The ended relatives whose last erase `database` may lack. A fork inherits the rows of its parent, so the flags of every
    /// ancestor count as its own, and so does the incident of an ancestor. A fork that is born after the flags were stored
    /// is told of them that way.
    pub async fn flagged(store: &UnitStore, database: Uuid) -> Result<Vec<Self>> {
        let mut flags = BTreeMap::new();
        for member in with_ancestors(store, database).await? {
            for dropped in indexed(store, member, OWED_ERASES).await? {
                let entry = child_entry(member, OWED_ERASES, dropped)?;
                let record = Self::read_at(store, entry.key(), dropped).await?;
                flags.extend(owed_erase_step::flag_entry(dropped, record));
            }
            if let Some(source) = owed_erase_step::incident_source(database.as_u128(), member.as_u128()) {
                let ancestor = Uuid::from_u128(source);
                flags.extend(owed_erase_step::flag_entry(ancestor, Self::of(store, ancestor).await?));
            }
        }
        Ok(flags.into_values().collect())
    }

    /// Flags the relatives first, then stores the incident, so that a stored incident proves the flags.
    pub async fn record(&self, store: &UnitStore) -> Result<()> {
        for &relative in &self.relatives {
            write_record(store, child_entry(relative, OWED_ERASES, self.database)?.key(), RECORD_FORMAT, self).await?;
        }
        write_record(store, &incident_key(self.database)?, RECORD_FORMAT, self).await
    }
}

#[cfg(test)]
#[tokio::test]
async fn a_stored_owed_erase_is_flagged_on_every_living_relative_and_outlives_the_database() {
    let store = rtdb_unit_store::memory::units();
    let (dropped, relative) = (Uuid::from_u128(1), Uuid::from_u128(2));
    for database in [dropped, relative] { crate::lineage_secrets::write_birth(&store, database, database).await.unwrap(); }
    let owed = OwedErase {
        database: dropped, end: 9, erased_through: Some(2), last_masking: 7, unreadable: Vec::new(),
        named: vec![NamedErase {
            position: 5, erase_ids: vec!["05".into()], rows: BTreeMap::from([("public.docs".into(), BTreeSet::from(["07".into()]))]),
            units: vec!["09".into()], unread: None,
        }],
        refusal: "refused".into(), relatives: BTreeSet::from([relative]),
    };
    owed.record(&store).await.unwrap();
    owed.record(&store).await.unwrap();
    // A fork of the flagged relative inherits its rows, and a fork of the ended database is told by the incident.
    let [fork, late] = [4, 5].map(Uuid::from_u128);
    record_child(&store, relative, fork, Birth::fork(9, None, None), None, BornOn::default()).await.unwrap();
    record_child(&store, dropped, late, Birth::fork(9, None, None), None, BornOn::default()).await.unwrap();
    assert_eq!(OwedErase::flagged(&store, fork).await.unwrap(), [owed.clone()]);
    assert_eq!(OwedErase::flagged(&store, late).await.unwrap(), [owed.clone()]);
    remove(&store, relative).await.unwrap_err();
    assert_eq!(OwedErase::flagged(&store, fork).await.unwrap(), [owed.clone()], "the flag stays while the fork lives");
    for (parent, child) in [(relative, fork), (dropped, late)] {
        assert!(forget_child(&store, parent, child).await.unwrap());
        remove(&store, child).await.unwrap();
    }
    assert_eq!(OwedErase::of(&store, dropped).await.unwrap(), Some(owed.clone()));
    assert_eq!(OwedErase::flagged(&store, relative).await.unwrap(), [owed.clone()]);
    assert!(owed.covers(9, &BTreeSet::new()) && !owed.covers(8, &owed.relatives));
    assert!(!owed.covers(9, &BTreeSet::from([Uuid::from_u128(3)])), "a relative without its flag");
    remove(&store, relative).await.unwrap();
    assert!(OwedErase::flagged(&store, relative).await.unwrap().is_empty());
    remove(&store, dropped).await.unwrap();
    assert_eq!(OwedErase::of(&store, dropped).await.unwrap(), Some(owed));
}

#[cfg(test)]
#[test]
fn the_text_of_a_named_erase_shows_no_row_id_and_no_unit_digest() {
    let named = NamedErase {
        position: 5, erase_ids: vec!["0e".into()], rows: BTreeMap::from([("public.docs".into(), BTreeSet::from(["a11ce0".into(), "b0b0".into()]))]),
        units: vec!["d19e57".into()], unread: None,
    };
    assert_eq!(format!("{named:?}"), "NamedErase { position: 5, erase_ids: [\"0e\"], rows: 2, units: 1, unread: None, .. }");
}
