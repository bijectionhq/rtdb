//! The durable record of an erase that an ended database committed, or may have, and can never publish.
//!
//! The incident lives at `lineage/<dropped>/owed-erase` and outlives the database. Each living relative carries the same
//! content at `lineage/<relative>/owed-erases/<dropped>`. The database's masking mark closes only after both, so an operator
//! can always find out where the erase has to be repeated.

pub use rtdb_domain::lost_erases::{NamedErase, OwedErase};

use super::{*, unread::{read_record, write_record}};

#[path = "owed_erase_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed_erase_step;

const RECORD_FORMAT: u8 = 5;
pub(super) const OWED_ERASES: &str = "owed-erases";

fn incident_key(database: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/owed-erase", database.simple()))?.key().clone())
}

/// Whether this record flags every living relative observed now, for the same end.
pub fn covers(incident: &OwedErase, end: u64, relatives: &BTreeSet<Uuid>) -> bool {
    let possible = owed_erase_step::can_cover(incident.end, end, relatives.len(), incident.relatives.len());
    match owed_erase_step::coverage_hint(possible, relatives.len()) {
        Some(covered) => covered,
        None => relatives.is_subset(&incident.relatives),
    }
}

/// `database`'s incident. It is stored only after every flag it promises.
pub async fn of(store: &UnitStore, database: Uuid) -> Result<Option<OwedErase>> {
    read_at(store, &incident_key(database)?, database).await
}

async fn read_at(store: &UnitStore, key: &ObjectKey, expected: Uuid) -> Result<Option<OwedErase>> {
    let read = read_record::<OwedErase>(store, key, RECORD_FORMAT).await?;
    let checked = owed_erase_step::unversioned(read).map(|record| {
        let matches = owed_erase_step::record_matches(expected.as_u128(), record.database.as_u128());
        owed_erase_step::checked_record(record, matches)
    });
    owed_erase_step::record_value(checked).map_err(|_| malformed())
}

/// The ended relatives whose last erase `database` may lack. A fork inherits the rows of its parent, so the flags of every
/// ancestor count as its own, and so does the incident of an ancestor. A fork that is born after the flags were stored
/// is told of them that way.
pub async fn flagged(store: &UnitStore, database: Uuid) -> Result<Vec<OwedErase>> {
    let mut flags = BTreeMap::new();
    for member in with_ancestors(store, database).await? {
        for dropped in indexed(store, member, OWED_ERASES).await? {
            let entry = child_entry(member, OWED_ERASES, dropped)?;
            let record = read_at(store, entry.key(), dropped).await?;
            flags.extend(owed_erase_step::flag_entry(dropped, record));
        }
        if let Some(source) = owed_erase_step::incident_source(database.as_u128(), member.as_u128()) {
            let ancestor = Uuid::from_u128(source);
            flags.extend(owed_erase_step::flag_entry(ancestor, of(store, ancestor).await?));
        }
    }
    Ok(flags.into_values().collect())
}

/// Flags the relatives first, then stores the incident, so that a stored incident proves the flags.
pub async fn record(store: &UnitStore, incident: &OwedErase) -> Result<()> {
    for &relative in &incident.relatives {
        write_record(store, child_entry(relative, OWED_ERASES, incident.database)?.key(), RECORD_FORMAT, incident).await?;
    }
    write_record(store, &incident_key(incident.database)?, RECORD_FORMAT, incident).await
}

#[cfg(test)]
#[tokio::test]
async fn a_stored_owed_erase_is_flagged_on_every_living_relative_and_outlives_the_database() {
    let store = crate::memory::units();
    let (dropped, relative) = (Uuid::from_u128(1), Uuid::from_u128(2));
    for database in [dropped, relative] { crate::birth_records::write_birth(&store, database, database).await.unwrap(); }
    let owed = OwedErase {
        database: dropped, end: 9, erased_through: Some(2), last_masking: 7, unreadable: Vec::new(),
        named: vec![NamedErase {
            position: 5, erase_ids: vec!["05".into()], rows: BTreeMap::from([("public.docs".into(), BTreeSet::from(["07".into()]))]),
            units: vec!["09".into()], unread: None,
        }],
        refusal: "refused".into(), relatives: BTreeSet::from([relative]),
    };
    record(&store, &owed).await.unwrap();
    record(&store, &owed).await.unwrap();
    // A fork of the flagged relative inherits its rows, and a fork of the ended database is told by the incident.
    let [fork, late] = [4, 5].map(Uuid::from_u128);
    record_child(&store, relative, fork, Birth::fork(9, None, None), None, BornOn::default()).await.unwrap();
    record_child(&store, dropped, late, Birth::fork(9, None, None), None, BornOn::default()).await.unwrap();
    assert_eq!(flagged(&store, fork).await.unwrap(), [owed.clone()]);
    assert_eq!(flagged(&store, late).await.unwrap(), [owed.clone()]);
    remove(&store, relative).await.unwrap_err();
    assert_eq!(flagged(&store, fork).await.unwrap(), [owed.clone()], "the flag stays while the fork lives");
    for (parent, child) in [(relative, fork), (dropped, late)] {
        assert!(forget_child(&store, parent, child).await.unwrap());
        remove(&store, child).await.unwrap();
    }
    assert_eq!(of(&store, dropped).await.unwrap(), Some(owed.clone()));
    assert_eq!(flagged(&store, relative).await.unwrap(), [owed.clone()]);
    assert!(covers(&owed, 9, &BTreeSet::new()) && !covers(&owed, 8, &owed.relatives));
    assert!(!covers(&owed, 9, &BTreeSet::from([Uuid::from_u128(3)])), "a relative without its flag");
    remove(&store, relative).await.unwrap();
    assert!(flagged(&store, relative).await.unwrap().is_empty());
    remove(&store, dropped).await.unwrap();
    assert_eq!(of(&store, dropped).await.unwrap(), Some(owed));
}
