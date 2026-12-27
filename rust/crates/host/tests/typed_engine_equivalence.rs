//! Supply the embedded peer to the database crate's differential scenarios.
#![recursion_limit = "256"]

use rtdb_database::feeds::engine_equivalence::{self, Followed, Page, Reference};
use rtdb_typed::{
    changes::{ChangeCursor, ChangeLimits, Changes, Selected},
    interest::Selection,
    query::Query,
    read::AnswerWitness,
    recorded_answer::AnswerObservation,
    submit::{Evidence, Guard, Submit},
};
use rtdb_typed_memory::memory::{MemoryDatabase, ReadOptions, RegisteredWitness, WitnessVerdict};
use rtdb_value::{
    coord::{TimedCut, Version},
    scope::{DecisionScope, ScopeFilter},
    table_versions::{ObservedVersions, VersionExpectation, VersionRefusal},
    timestamp::Timestamp,
};

struct Embedded(MemoryDatabase);

impl Reference for Embedded {
    type Watch = RegisteredWitness;

    fn create(id: [u8; 16]) -> Self { Self(MemoryDatabase::create(id, [9; 32])) }

    fn cut(&self) -> TimedCut { self.0.cut() }

    async fn observe(&self, request: rtdb_typed::replication::observation::Request)
        -> rtdb_typed::replication::observation::Observation {
        rtdb_typed_memory::durable::transitions::reference_observation(&self.0, request).await.unwrap()
    }

    fn control(&mut self, cut: TimedCut) { self.0.replay_control(cut); }

    fn submit(&mut self, request: &Submit, visibility: &DecisionScope, time: Timestamp) -> Evidence {
        self.0.submit(request, [4; 32], visibility, time).unwrap_or_else(Evidence::Unrecorded)
    }

    fn versions(&self, at: Option<Version>, expected: &VersionExpectation) -> Result<ObservedVersions, VersionRefusal> {
        self.0.check_table_versions(at, expected)
    }

    async fn read(
        &self, query: &Query, at: Option<u64>, scope: &ScopeFilter, record: bool, max_page_bytes: Option<u64>,
    ) -> rtdb_value::error::Result<Page> {
        let options = ReadOptions { max_page_bytes, witness: if record { AnswerWitness::Recorded } else { AnswerWitness::Inline } };
        let mut read = self.0.read_with_options(
            std::slice::from_ref(query), at, scope, 128 << 20, options, self.cut().system_time, None,
        ).await.map_err(|refusal| refusal.reason)?;
        Ok(Page {
            cut: read.cut,
            answer: read.result.answers.pop().unwrap().answer,
            recorded: read.recorded_answers.into_iter().map(|held| held.map(AnswerObservation::guard)).collect(),
        })
    }

    fn restore(&mut self, cap: u64, time: Timestamp) { self.0.restore(cap, time).unwrap(); }

    fn changes(&self, after: u64, selection: &Selection, scope: &ScopeFilter) -> Followed {
        let page = self.0.changes(ChangeCursor::Commit(Version(after)), None, ChangeLimits::default(), selection, scope).unwrap();
        let (cursor, groups) = match page {
            Changes::Page { cursor, groups, .. } => (cursor, groups),
            Changes::Restored { cap, at, .. } => return Followed::Restored { cap: cap.0, at: at.0 },
            Changes::Expired(_) => return Followed::Ended,
        };
        let ChangeCursor::Commit(through) = cursor else { panic!("a page of whole commits") };
        let changes = groups.into_iter().flat_map(|group| group.events.into_iter().map(move |event| {
            (group.at.0, Selected { change: event.change, replaced: event.replaced })
        })).collect();
        Followed::Page { through: through.0, changes }
    }

    fn watch(&self, held: &Guard, scope: &ScopeFilter) -> RegisteredWitness {
        let Guard::Answer { sealed, recipe } = held else { panic!("a guard over an answer") };
        self.0.register_held_witness(sealed, Some(recipe), scope, false).unwrap()
    }

    fn verdict(&self, watch: &RegisteredWitness, scope: &ScopeFilter, now: Timestamp) -> Result<Option<Timestamp>, u64> {
        match self.0.witness_verdict(watch, scope, now).unwrap() {
            WitnessVerdict::Invalidated(at) => Err(at.0),
            WitnessVerdict::Stable { recheck_at } => Ok(recheck_at),
        }
    }
}

#[test]
fn transition_observations() {
    engine_equivalence::transition_observations::<Embedded>();
}

#[test]
fn primary_pages_and_invalid_cursors() {
    engine_equivalence::primary_pages_and_invalid_cursors::<Embedded>();
}

#[test]
fn flushed_multi_page_points_with_and_without_recording() {
    engine_equivalence::flushed_multi_page_points_with_and_without_recording::<Embedded>();
}

#[test]
fn valid_slices_and_transaction_cuts() {
    engine_equivalence::valid_slices_and_transaction_cuts::<Embedded>();
}

#[test]
fn a_row_that_holds_a_nan_is_written_read_and_erased() {
    engine_equivalence::a_row_that_holds_a_nan_is_written_read_and_erased::<Embedded>();
}

#[test]
fn a_table_defined_again_in_the_commit_of_its_drop_shows_no_old_row() {
    engine_equivalence::a_table_defined_again_in_the_commit_of_its_drop_shows_no_old_row::<Embedded>();
}

#[test]
fn versions_are_checked_at_the_requested_cut_before_scanning() {
    engine_equivalence::versions_are_checked_at_the_requested_cut_before_scanning::<Embedded>();
}

#[test]
fn unchanged_guards_distinguish_disjoint_writes_from_conflicts() {
    engine_equivalence::unchanged_guards_distinguish_disjoint_writes_from_conflicts::<Embedded>();
}

#[test]
fn callers_limited_to_labels_get_one_decision() {
    engine_equivalence::callers_limited_to_labels_get_one_decision::<Embedded>();
}

#[test]
fn a_folding_total_tells_a_reader_of_labels_nothing_of_another_place() {
    engine_equivalence::a_folding_total_tells_a_reader_of_labels_nothing_of_another_place::<Embedded>();
}

#[test]
fn a_guard_tells_a_reader_of_labels_nothing_of_a_hidden_row() {
    engine_equivalence::a_guard_tells_a_reader_of_labels_nothing_of_a_hidden_row::<Embedded>();
}

#[test]
fn a_feed_follows_a_row_through_a_change_of_its_label() {
    engine_equivalence::a_feed_follows_a_row_through_a_change_of_its_label::<Embedded>();
}

#[test]
fn a_follower_keeps_an_exact_copy_through_changes_of_labels() {
    engine_equivalence::a_follower_keeps_an_exact_copy_through_changes_of_labels::<Embedded>();
}

#[test]
fn a_follower_keeps_an_exact_copy_through_an_erase() {
    engine_equivalence::a_follower_keeps_an_exact_copy_through_an_erase::<Embedded>();
}

#[test]
fn a_follower_keeps_an_exact_copy_through_a_drop() {
    engine_equivalence::a_follower_keeps_an_exact_copy_through_a_drop::<Embedded>();
}

#[test]
fn a_follower_keeps_an_exact_copy_through_a_restore() {
    engine_equivalence::a_follower_keeps_an_exact_copy_through_a_restore::<Embedded>();
}

#[test]
fn a_follower_keeps_an_exact_copy_of_a_series_through_an_erase() {
    engine_equivalence::a_follower_keeps_an_exact_copy_of_a_series_through_an_erase::<Embedded>();
}

#[test]
fn a_unique_claim_tells_nothing_of_a_hidden_holder() {
    engine_equivalence::a_unique_claim_tells_nothing_of_a_hidden_holder::<Embedded>();
}

#[test]
fn a_watched_answer_tells_nothing_of_a_hidden_row() {
    engine_equivalence::a_watched_answer_tells_nothing_of_a_hidden_row::<Embedded>();
}

#[test]
fn a_watched_family_tells_nothing_of_a_hidden_place() {
    engine_equivalence::a_watched_family_tells_nothing_of_a_hidden_place::<Embedded>();
}

#[test]
fn an_erase_tells_nothing_of_a_hidden_place() {
    engine_equivalence::an_erase_tells_nothing_of_a_hidden_place::<Embedded>();
}

#[test]
fn a_new_place_outside_the_valid_time_ends_nothing() {
    engine_equivalence::a_new_place_outside_the_valid_time_ends_nothing::<Embedded>();
}

#[test]
fn an_erase_tells_nothing_of_a_hidden_label() {
    engine_equivalence::an_erase_tells_nothing_of_a_hidden_label::<Embedded>();
}

#[test]
fn a_ranked_page_tells_nothing_of_a_hidden_row() {
    engine_equivalence::a_ranked_page_tells_nothing_of_a_hidden_row::<Embedded>();
}

#[test]
fn scoped_uniqueness_gets_one_decision() {
    engine_equivalence::scoped_uniqueness_gets_one_decision::<Embedded>();
}

#[test]
fn ordered_pages_over_rewritten_rows() {
    engine_equivalence::ordered_pages_over_rewritten_rows::<Embedded>(false);
}

#[test]
fn ordered_pages_over_rewritten_valid_slices() {
    engine_equivalence::ordered_pages_over_rewritten_rows::<Embedded>(true);
}

#[test]
fn hot_delta_ordered_cuts() {
    engine_equivalence::hot_delta_ordered_cuts::<Embedded>();
}

#[test]
fn a_text_answer_ends_with_a_document_put_again_since_the_read() {
    engine_equivalence::a_text_answer_ends_with_a_document_put_again_since_the_read::<Embedded>();
}

#[test]
fn a_membership_read_past_an_expiry_is_not_ended_by_it_again() {
    engine_equivalence::a_membership_read_past_an_expiry_is_not_ended_by_it_again::<Embedded>();
}

#[test]
fn a_read_past_an_expiry_is_not_ended_by_it_again() {
    engine_equivalence::a_read_past_an_expiry_is_not_ended_by_it_again::<Embedded>();
}

#[test]
fn a_text_read_past_an_expiry_leaves_the_published_epochs() {
    engine_equivalence::a_text_read_past_an_expiry_leaves_the_published_epochs::<Embedded>();
}

#[test]
fn primary_rows_empty_window_and_system_from_parity() {
    engine_equivalence::primary_rows_empty_window_and_system_from_parity::<Embedded>();
}

#[test]
fn an_erase_tells_nothing_of_a_place_without_a_grant() {
    engine_equivalence::an_erase_tells_nothing_of_a_place_without_a_grant::<Embedded>();
}

#[test]
fn an_at_least_read_never_answers_a_cut_that_a_restore_undid() {
    engine_equivalence::an_at_least_read_never_answers_a_cut_that_a_restore_undid::<Embedded>();
}

/// Replay the hosted control sections and reopen the same register from the embedded WAL.
/// A conflict alone cannot distinguish a lost extension from a correct decision.
#[test]
fn rejected_placements_leave_the_same_fence_after_replay_and_reopen() {
    use rtdb_fold_persisted::{history::DbHead, sections::{HistoryPin, HistoryPinRejected, HistoryPinReleased}};
    use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinSettling, PinTerms, SettlesOn, feed_pin_name};
    use rtdb_embedded::Directory;
    use rtdb_typed_memory::durable::LocalDatabase;
    use rtdb_value::{coord::DatabaseId, error::PIN_CONFLICT, schema::Framed};

    let id = [1; 16];
    let key = [9; 32];
    let principal = b"reader";
    let name = feed_pin_name(principal, 7);
    for refused_request in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pins");
        let mut local = LocalDatabase::create(Directory::new(&path), id, key).unwrap();
        let mut hosted = DbHead::genesis(id);
        let class = PinClass::Durable;
        let arm = |end| PinSettling { request: [8; 32], on: SettlesOn::Refusal, fence: Timestamp(end) };
        let request = |client_id, end| FeedPinRequest {
            database: DatabaseId(id), client_id, after: Version(1), until: Timestamp(end), class,
        };
        let placement = |client_id, expires, settling| Framed::encode(&HistoryPin {
            name: feed_pin_name(principal, client_id), time: 1, expires, after: Some(Version(1)),
            original_at: None, cursor_started: None, class, settling, account: None,
        }).unwrap();
        // An absent close both orders the first cursor and, in the first case, closes our test name.
        let token = if refused_request { 6 } else { 7 };
        local.release_feed_pin(token, principal, Timestamp(1)).unwrap().unwrap();
        hosted = hosted.fold_control(&Framed::encode(&HistoryPinReleased { name: feed_pin_name(principal, token) }).unwrap(), 1).unwrap();
        if refused_request {
            let terms = PinTerms { settling: Some(arm(20)), account: None };
            local.pin_feed(request(8, 40), principal, terms, Timestamp(2)).unwrap().unwrap();
            hosted = hosted.fold_control(&placement(8, 40, terms.settling), 2).unwrap();
        }
        local.witness_time(Timestamp(20)).unwrap();
        hosted = hosted.witnessed(Timestamp(20));
        let terms = PinTerms { settling: refused_request.then(|| arm(150)), account: None };
        let base = hosted.clone();
        let mut log = Vec::new();
        for (until, changed) in [(50, true), (80, true), (50, false), (80, false)] {
            let answer = local.pin_feed(request(7, until), principal, terms, Timestamp(21)).unwrap().unwrap_err();
            let rejection = hosted.pin_rejection(&name, Timestamp(until), terms.settling).unwrap().unwrap();
            assert_eq!(answer.code.name, PIN_CONFLICT);
            assert_eq!(rejection.answer.code, answer.code);
            assert_eq!(rejection.record.is_some(), changed);
            if let Some(record) = rejection.record {
                let frame = Framed::encode(&HistoryPinRejected(record)).unwrap();
                hosted = hosted.fold_control(&frame, 3 + log.len() as u64).unwrap();
                log.push(frame);
            }
            assert_eq!(hosted.pin_register(&[], None), local.snapshot().unwrap().pin_register(&[]));
            assert!(hosted.pin(&name).is_none());
        }
        drop(local);
        local = LocalDatabase::open(Directory::new(&path), id, key, || Timestamp(22)).unwrap();
        hosted = log.iter().enumerate().fold(base, |head, (index, frame)| head.fold_control(frame, 3 + index as u64).unwrap());
        for witness in [79, 80] {
            local.witness_time(Timestamp(witness)).unwrap();
            hosted = hosted.witnessed(Timestamp(witness));
            let decision = hosted.pin_rejection(&name, Timestamp(80), terms.settling).unwrap();
            let local_answer = local.pin_feed(request(7, 80), principal, terms, Timestamp(81)).unwrap().unwrap_err();
            if witness == 79 {
                assert_eq!(local_answer.code, decision.unwrap().answer.code);
                assert_eq!(local_answer.code.name, PIN_CONFLICT);
                local.checkpoint(|| Timestamp(79)).unwrap();
                drop(local);
                local = LocalDatabase::open(Directory::new(&path), id, key, || Timestamp(79)).unwrap();
            } else {
                assert!(decision.is_none());
                assert_eq!(local_answer.code, rtdb_history::history_pin::PIN_EXPIRY);
            }
        }
        local.pin_feed(request(7, 200), principal, terms, Timestamp(82)).unwrap().unwrap();
        assert!(hosted.pin_rejection(&name, Timestamp(200), terms.settling).unwrap().is_none());
        hosted = hosted.fold_control(&placement(7, 200, terms.settling), 5).unwrap();
        assert_eq!(hosted.pin_register(&[], None), local.snapshot().unwrap().pin_register(&[]));
        assert_eq!(hosted.pin(&name).unwrap().expires, Timestamp(200));
    }
}
