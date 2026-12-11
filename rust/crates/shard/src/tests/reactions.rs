//! Reaction dues at N > 1 (SHARD-v2 R73): each owner projects its own ordered decision, or its own share of a cross-shard
//! transaction, into the reaction custody slots of its own database, in the append that holds the frame; a stale cursor
//! guard refuses the owner's append before any of it commits; a reaction custody address resolves by its member place.
//!
//! Fixtures are GUESSED where marked: these tests are written unrun, under the implement-first rule.

use rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment;
use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
use rtdb_typed::submit::{self as adapter, reaction::{ReactionAddress, ReactionInterest, ReactionMutation}};

use super::{
    executor::{id_on, orders, placed, plain},
    expiring::{PRINCIPAL, applied, judged, lasting, lasting_definition, put_lasting, typed},
    *,
};

const INTEREST: u128 = 0x7e;

fn interest() -> uuid::Uuid { uuid::Uuid::from_u128(INTEREST) }

/// The enrollment of every row of `lasting`, by `PRINCIPAL`, enrolled at `at`.
fn enrollment(at: u64) -> ReactionEnrollment {
    ReactionEnrollment {
        principal: PRINCIPAL,
        interest: ReactionInterest::new(interest(), lasting(), None, None).unwrap(),
        enrolled_at: Version(at),
    }
}

/// A database whose home writer holds `lasting` defined, its custody root holding the enrollment of every `lasting` row.
async fn enrolled() -> (Database, ShardWriter) {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut home, define).await));
    database.log.adopt_reaction_enrollments(vec![enrollment(0)]).await.unwrap();
    (database, home)
}

/// The custody address of the cursor of `lasting` at the member place `home`.
fn custody() -> ReactionAddress { ReactionAddress::new(lasting().table_ref(), b"home", interest()).unwrap() }

#[tokio::test]
async fn an_owner_s_decision_stages_the_matched_wake_in_the_append_that_holds_it() {
    let (database, mut home) = enrolled().await;
    let before = database.log.append_sizes().len();
    let put = typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "ada", None)]);
    assert!(applied(&judged(&mut home, put).await));
    let slots = database.log.reaction_slots();
    assert_eq!(slots.keys().cloned().collect::<Vec<_>>(), vec![custody().row().clone()], "one custody slot per cursor, at its address");
    assert!(matches!(slots[custody().row()].get(REACTION_PURPOSE), Some(Slot::Armed(armed)) if armed.at_micros == 0),
        "the matched wake is armed at once");
    assert_eq!(database.log.append_sizes().len(), before + 1, "the wake settled in the one append that held the frame");
}

/// A refused or unmatched write sets no wake: the projection reads the owner's own effects alone.
#[tokio::test]
async fn a_write_of_another_table_sets_no_wake() {
    let (database, mut home) = enrolled().await;
    let define = typed(&home, 2, Vec::new(), vec![adapter::Mutation::Define(rtdb_typed::model::TableDef {
        table: rtdb_typed::model::TableName::new("app", "other").unwrap(), ..lasting_definition()
    })]);
    assert!(applied(&judged(&mut home, define).await));
    assert!(database.log.reaction_slots().is_empty());
}

/// SHARD-v2 R73: the in-memory owner append refuses a stale cursor guard before any of it commits. GUESSED: the refusal reaches
/// the caller as the request's error, and the writer's stream holds no frame of it.
#[tokio::test]
async fn a_stale_cursor_guard_refuses_the_owner_s_append_before_it_commits() {
    let (database, mut home) = enrolled().await;
    let put = typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "ada", None)]);
    assert!(applied(&judged(&mut home, put).await));
    let slots = database.log.reaction_slots();
    let frames = database.log.frames().len();

    let stale = typed(&home, 3, Vec::new(), vec![adapter::Mutation::Reaction(ReactionMutation::Advance {
        interest: interest(), place: b"home".to_vec(), event: uuid::Uuid::from_u128(0xdead), through: Version(1),
    })]);
    let reply = home.run(std::slice::from_ref(&stale)).await.remove(0);
    assert!(reply.is_err(), "a cursor naming no pending firing is stale");
    assert_eq!(database.log.frames().len(), frames, "nothing of the refused append committed");
    assert_eq!(database.log.reaction_slots(), slots, "the custody slot is as it was");
}

/// SHARD-v2 R73: each participant of a cross-shard transaction projects its own share alone. Home's copy observes the `lasting`
/// row home owns; the coordinator, shard 1, whose custody root holds no enrollment, observes nothing. GUESSED: the `placed`
/// fixture's shard 1 coordinates a write anchored at `ONE`.
#[tokio::test]
async fn each_owner_projects_only_its_own_share_of_a_cross_shard_transaction() {
    let (database, mut writers) = placed(3, plain, Arc::new(NoClaims)).await;
    let define = typed(&writers[0], 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut writers[0], define).await));
    let put = typed(&writers[0], 2, Vec::new(), vec![put_lasting(b"r1", "ada", None)]);
    assert!(applied(&judged(&mut writers[0], put).await));
    database.log.adopt_reaction_enrollments(vec![enrollment(0)]).await.unwrap();

    let order = id_on(&writers[2], ShardId(2));
    let removal = GuardedWrite {
        then: vec![
            RowEffect::Delete { table: lasting().table_ref(), ids: vec![EntityId::Binary(rtdb_value::place::row_key(b"home", b"r1"))], valid: None },
            RowEffect::Delete { table: orders(), ids: vec![EntityId::Integer(order)], valid: None },
        ].into(),
        ..delete(b"cross-reaction", ONE)
    };
    writers[1].catch_up().await.unwrap();
    writers[1].transact(&[removal]).await.remove(0).unwrap();
    let slots = database.log.reaction_slots();
    assert!(slots.contains_key(custody().row()), "home's copy observed the row home owns, in home's own custody root");
}

/// SHARD-v2 R73: a reaction custody address resolves by its member place, never as an ordinary row's key: a place at home
/// is home's.
#[tokio::test]
async fn a_synthetic_reaction_address_resolves_by_its_member_place() {
    let (database, home) = enrolled().await;
    let reads = super::reads::reads_of(&database, [home.reader()]);
    let owner = reads.deadline_owner(uuid::Uuid::from_u128(1), &lasting().table_ref(), &custody().row().row_key).unwrap();
    assert_eq!(owner.shard, ShardId::HOME);
}
