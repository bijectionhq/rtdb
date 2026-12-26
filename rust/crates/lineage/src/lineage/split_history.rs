//! The durable record of two keepers that signed two histories of one segment.
//!
//! The incident lives at `lineage/<database>/split-history/<segment>-<position>`. The log can trim the Beacon that shows the
//! votes, and a Beacon that was never sealed is in no log at all, so the votes are kept here. The first record of a position
//! stays as it is. No step of RTDB removes it: an operator does, after the two keepers were compared.

#[path = "split_history_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod split_history_step;
use split_history_step as step;

use super::*;

const RECORD_FORMAT: u8 = 1;

/// One keeper's vote. The digests and the signed form are hexadecimal, and none of them holds content.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeeperVote {
    pub keeper: Uuid,
    pub store: Uuid,
    /// The digest of the chain at the position, as this keeper signed it.
    pub chain: String,
    /// The whole signed position in Logkeeper's encoding, with the certificates, so that anyone can check the signature.
    pub signed: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SplitHistory {
    pub database: Uuid,
    pub segment: Uuid,
    /// The position at which the two votes differ.
    pub position: u64,
    /// The position of the Beacon that showed them.
    pub beacon: u64,
    pub votes: [KeeperVote; 2],
}

fn incident_key(database: Uuid, segment: Uuid, position: u64) -> Result<ObjectKey> {
    let (high, low) = step::key_digits(position);
    let name = format!("{}/split-history/{}-{high:010}{low:010}", database.simple(), segment.simple());
    Ok(Passthrough::register_entry(Register::Lineage, &name)?.key().clone())
}

impl SplitHistory {
    /// The first evidence that was stored for `position` of `segment`.
    pub async fn of(store: &UnitStore, database: Uuid, segment: Uuid, position: u64) -> Result<Option<Self>> {
        let key = incident_key(database, segment, position)?;
        let Some((record, _)) = unread::read_record::<Self>(store, &key, RECORD_FORMAT).await? else { return Ok(None) };
        let found = (record.database.as_u128(), record.segment.as_u128(), record.position);
        if !step::identifies(found, (database.as_u128(), segment.as_u128(), position)) {
            return Err(malformed());
        }
        Ok(Some(record))
    }

    /// Stores the votes, unless votes for the same position are stored already.
    pub async fn record(&self, store: &UnitStore) -> Result<()> {
        let bytes = framed(RECORD_FORMAT, &serde_json::to_vec(self).map_err(|_| malformed())?);
        store.create(&incident_key(self.database, self.segment, self.position)?, bytes).await?;
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn incident_positions_keep_the_full_twenty_digit_suffix() {
    let database = Uuid::from_u128(1);
    let segment = Uuid::from_u128(2);
    for position in [0, 9_999_999_999, 10_000_000_000, u64::MAX] {
        let name = format!("{}/split-history/{}-{position:020}", database.simple(), segment.simple());
        let expected = Passthrough::register_entry(Register::Lineage, &name).unwrap();
        assert_eq!(&incident_key(database, segment, position).unwrap(), expected.key());
    }
}

#[cfg(test)]
#[tokio::test]
async fn the_first_two_votes_for_a_position_stay_until_a_person_removes_them() {
    let store = rtdb_unit_store::memory::units();
    let vote = |keeper: u128, chain: &str| KeeperVote {
        keeper: Uuid::from_u128(keeper), store: Uuid::from_u128(keeper + 10), chain: chain.into(), signed: "00".into(),
    };
    let first = SplitHistory {
        database: Uuid::from_u128(1), segment: Uuid::from_u128(2), position: 5, beacon: 9, votes: [vote(1, "aa"), vote(2, "bb")],
    };
    assert_eq!(SplitHistory::of(&store, first.database, first.segment, 5).await.unwrap(), None);
    first.record(&store).await.unwrap();
    let later = SplitHistory { beacon: 12, votes: [vote(1, "aa"), vote(3, "bb")], ..first.clone() };
    later.record(&store).await.unwrap();
    assert_eq!(SplitHistory::of(&store, first.database, first.segment, 5).await.unwrap(), Some(first.clone()));
    let other = SplitHistory { position: 6, ..first.clone() };
    other.record(&store).await.unwrap();
    assert_eq!(SplitHistory::of(&store, first.database, first.segment, 6).await.unwrap(), Some(other));
}
