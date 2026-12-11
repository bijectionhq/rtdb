//! A giver trims the tail it handed over only once the receiver's durable checkpoint covers its `Adopted` (SHARD-v2 R60 §1 F1,
//! review R6): home's trim floor holds every own-log trim while a placed receiver of an adopted `Place` has no root listed above
//! it.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked GUESS: home places a quarter on shard 2 and records its `Adoption`
//! directly, as the receiver's landed `Adopted` makes it, and roots built by [`listed_root`] stand for the receiver's flushes.

use super::topology::listed_root;
use super::*;

/// SHARD-v2 R60 §1 F1: while the receiver's listed root does not lie above the `Place` it adopted, every own-log trim is held;
/// a root above it releases the hold, and the trim floor is X9's again.
#[tokio::test]
async fn a_giver_trims_nothing_until_the_receiver_s_checkpoint_covers_its_adopted() {
    let database = Database::new();
    let home = Arc::clone(&database.home);
    let place = home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap().through;
    assert_eq!(home.trim_floor(ShardId(1)), home.xact_floor(ShardId(1)), "nothing is adopted yet that a trim could lose");
    home.record_adoption(ShardId(2), place).await.unwrap();
    assert_eq!(home.trim_floor(ShardId(1)), Some(Version(0)), "the receiver's adoption lives only in its own log");

    let receiver = database.writer(ShardId(2), 1).await;
    home.roots_listed(&[listed_root(receiver.head(), ShardId(2), place)]);
    assert_eq!(home.trim_floor(ShardId(1)), Some(Version(0)), "a root at the Place does not hold the Adopted above it");
    home.roots_listed(&[listed_root(receiver.head(), ShardId(2), Version(place.0 + 1))]);
    assert_eq!(home.trim_floor(ShardId(1)), home.xact_floor(ShardId(1)), "the receiver's checkpoint covers its Adopted");
}
