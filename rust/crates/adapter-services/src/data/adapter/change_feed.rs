//! Typed change-feed reads and the per-interest delivery authority.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_feed_step;
#[path = "change_feed_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_feed_w50_step;

use super::*;
use crate::cell::heads::route::FloorsSealer;
use crate::protocol::{interests::{Recheck, WatchedWitness}, lapse_step::micros_until_lapse, change_feed::{changes_read_refusal, require_every_row}};
use rtdb_typed_model::changes::KeyedSelection;
use rtdb_typed_engine::read::ReadReport;

/// Each interest retains the authenticated opener and may name its own writer epoch.
pub(crate) struct FeedPort {
    opened: ReadCall,
    family_basis: tokio::sync::OnceCell<Option<FeedFamilyBasis>>,
    /// The directory the feed's restorable floors are read through, with the database id they name (wave 46 R6);
    /// absent on a listener serving no directory reads, whose feeds carry no floor advance.
    floors: Option<(Arc<crate::cell::heads::route::NodeHeads>, bytes::Bytes)>,
}

impl FeedPort {
    pub(crate) fn new(
        opened: ReadCall,
        floors: Option<(Arc<crate::cell::heads::route::NodeHeads>, bytes::Bytes)>,
    ) -> Self {
        Self { opened, family_basis: tokio::sync::OnceCell::new(), floors }
    }

    /// The database the feed is bound to.
    pub(crate) fn database(&self) -> &Reading { self.opened.database() }

    pub(crate) fn database_id(&self) -> DatabaseId { self.opened.database_id() }

    async fn clear_feed_family<T>(&self, read: T) -> Outcome<rtdb_database::delivery::cleared::Cleared<T>> {
        let attachment = self.opened.attachment();
        let basis = self.family_basis.get_or_try_init(|| attachment.adapter_feed_family_basis()).await
            .map_err(|error| refusal_of(&error))?;
        attachment.adapter_clear_feed(basis.as_ref(), read).await.map_err(|error| refusal_of(&error))?
            .ok_or(Reason::ReadOvertaken(proto::Empty {}))
    }

    async fn floor_delivery(
        &self, interests: &InterestIndex<ReadCall>, registered: Option<InterestId>,
    ) -> Option<(Vec<InterestId>, FloorsSealer)> {
        let (heads, database_id) = self.floors.as_ref()?;
        let mut admitted = Vec::new();
        let mut delivery: Option<FloorsSealer> = None;
        for (_, call, members) in interests.active_authorities() {
            if registered.is_some_and(|id| !members.contains(&id)) {
                continue;
            }
            let Ok(admission) = heads.bind(Arc::clone(&call.principal), None).floors_sealer(database_id).await else {
                continue;
            };
            match registered {
                Some(id) => admitted.push(id),
                None => admitted.extend(members.iter().copied()),
            }
            delivery = Some(match delivery {
                None => admission,
                Some(sealer) => change_feed_step::floor_sealer((sealer.signs(), sealer), (admission.signs(), admission)),
            });
        }
        let sealer = delivery?;
        admitted.sort_unstable();
        Some((admitted, sealer))
    }


    /// One authorized snapshot of the feed: every interest's own scope is checked before the read and again after the
    /// snapshot it answers from; the interests whose scope failed either check lapse in place of the page.
    pub(crate) async fn change_page(&self, request: FeedRead<'_, ReadCall>) -> Outcome<FeedPage> {
        let lapsed = interests_lapsed(request.interests, self.opened.wall.now()).await;
        if !lapsed.is_empty() { return Ok(FeedPage::AuthorityLapsed(lapsed)); }
        self.clear_feed_family(()).await.map(drop)?;
        let attachment = self.opened.attachment();
        let head = if request.interests.has_witnesses() {
            Some(attachment.adapter_witness_head().await.map_err(|error| refusal_of(&error))?)
        } else {
            None
        };
        let page = self.opened.poll_changes(request, head.as_ref()).await;
        let witness_head = head.as_ref().filter(|_| matches!(&page, Ok(RowChangeResponse::Page(_))));
        let (advances, invalid) = self.witness_advances(request.interests, witness_head, request.witness_after.unwrap_or(request.after)).await;
        let snapshot = self.opened.monotonic.now();
        match request.interests.check_authorities(self.opened.wall.now(), |call| call.check_interest_after_snapshot(snapshot)).await {
            Ok(true) => {},
            Ok(false) => return Err(Reason::Unauthorized(Default::default())),
            Err(lapsed) => return Ok(FeedPage::AuthorityLapsed(lapsed)),
        };
        if !invalid.is_empty() { return Ok(FeedPage::Lapsed(invalid)); }
        let page = self.clear_feed_family(page).await?;
        page.transpose().map(|page| FeedPage::Read(page, advances))
    }

    /// The interests that the definition of their table at the page's cursor does not admit. A definition after a drop can
    /// lack a column that an interest reads, and a restore can go back before the first definition of a name. Each of them
    /// ends alone, and the page is read again for the others.
    async fn redefined(&self, request: FeedRead<'_, ReadCall>) -> Outcome<Vec<(InterestId, Reason)>> {
        let interests = request.interests;
        let tables = interests.tables().chain(interests.keyed().map(|(_, keyed, _)| &keyed.rows().table))
            .collect::<std::collections::BTreeSet<_>>();
        let mut ended = Vec::new();
        for table in tables {
            let read = self.opened.attachment().adapter_feed_definition(table, request.after, request.after_event.is_some()).await
                .map_err(|error| read_cut_refusal(self.database_id(), None, &error));
            match read {
                Ok(page) => if let Some(defined) = page.defined { ended.extend(interests.unanswerable(table, &defined.def)); },
                Err(unknown @ Reason::UnknownTable(_)) => ended.extend(interests.of_table(table).map(|(id, ..)| (id, unknown.clone()))),
                Err(reason) => return Err(reason),
            }
        }
        Ok(ended)
    }

    async fn witness_round(
        &self, interests: &InterestIndex<ReadCall>, wall: WallTime, cut: Timestamp,
    ) -> (WitnessClock, Timestamp) {
        // Beyond the ordered cut only a fresh keeper floor can lapse a premise.
        // One due wake requests a round for the entire deadline index.
        let due = interests.next_witness_wake().map(|wake| wake.as_micros());
        let clock = if change_feed_step::witness_due(due, wall.as_micros()) {
            match self.opened.attachment().adapter_witnessed_lower().await {
                Ok(lower) => WitnessClock::Witnessed { lower, wall },
                Err(_) => WitnessClock::Unwitnessed { wall },
            }
        } else {
            WitnessClock::Unasked { wall }
        };
        (clock, clock.stamp(cut))
    }

    async fn witness_advances(
        &self, interests: &InterestIndex<ReadCall>,
        head: Option<&rtdb_adapter_feeds::read_capture::AdapterWitnessHead>, after: u64,
    ) -> (WitnessAdvances, Vec<(InterestId, proto::Refusal)>) {
        let mut advances = WitnessAdvances::default();
        let mut invalid = Vec::new();
        if let Some(head) = head {
            let cut = head.cut();
            advances.observed = Some(cut.basis.position());
            let wall = self.opened.wall.now();
            let (clock, now) = self.witness_round(interests, wall, cut.system_time).await;
            let activity = self.opened.attachment().adapter_witness_activity(head, after).await;
            for (id, witness, scope) in interests.witness_candidates(&activity, cut.system_time, clock.judged(), wall) {
                let report = ReadReport::default();
                match self.opened.attachment().adapter_live_witness(head, witness, scope, now).await {
                    Ok(LiveWitness::Invalidated { at }) => {
                        // An invalidation is stamped with the commit that caused it, not the judged head.
                        let cause = self.opened.attachment().adapter_witness_cause(head, at).await;
                        match cause {
                            Ok(cause) => advances.invalidated.push(self.invalidation(id, cause)),
                            Err(error) => invalid.push((id, changes_read_refusal(refusal_of(&error), &report))),
                        }
                    }
                    Ok(LiveWitness::Stable { expiry }) => {
                        advances.stable.push((id, expiry.map(|premise| Recheck { premise, wake: clock.wake_at(premise, interests.witness_recheck(id)) })));
                    }
                    Err(error) => invalid.push((id, changes_read_refusal(refusal_of(&error), &report))),
                }
            }
        }
        (advances, invalid)
    }

    fn invalidation(&self, id: InterestId, cause: rtdb_storage_encoding::coord::TimedCut) -> proto::WitnessInvalidated {
        proto::WitnessInvalidated {
            drains_rows: None,
            id,
            observed: Some(proto::Cut {
                database_id: to_wire(self.opened.database_id()),
                position: Some(cause.basis.position()),
                time_micros: change_feed_w50_step::cause_time(cause.basis.position(), cause.system_time.0),
            }),
        }
    }
}

/// The time a feed judges its live witnesses at, and how the node clock it sleeps on waits for the next recheck.
#[derive(Clone, Copy)]
enum WitnessClock {
    /// An unchanged premise keeps its calibrated wake. A new one needs a keeper round.
    Unasked { wall: WallTime },
    /// A fresh keeper witness: judge at its lower bound, and wake when the node clock, which leads that bound by
    /// `wall - lower`, reads the premise plus that lead (strictly after `wall` for a stable witness).
    Witnessed { lower: Timestamp, wall: WallTime },
    /// No keeper answered: silence lapses nothing, so judge at the cut and ask again after a pause.
    Unwitnessed { wall: WallTime },
}

/// How long a feed waits before asking the keepers again for a premise that no witness could judge.
const UNWITNESSED_RECHECK_MICROS: u32 = 1_000_000;

impl WitnessClock {
    /// The keeper lower bound this round passed premises at; `None` when no keeper was asked or none answered, and
    /// then no premise is due by the clock.
    fn judged(self) -> Option<Timestamp> {
        match self {
            Self::Witnessed { lower, .. } => Some(lower),
            Self::Unasked { .. } | Self::Unwitnessed { .. } => None,
        }
    }

    fn stamp(self, cut: Timestamp) -> Timestamp {
        match self {
            Self::Witnessed { lower, .. } => Timestamp(change_feed_step::witness_stamp(cut.0, lower.0)),
            Self::Unasked { .. } | Self::Unwitnessed { .. } => cut,
        }
    }

    fn wake_at(self, premise: Timestamp, previous: Option<Recheck>) -> WallTime {
        let prior = previous.map(|old| (old.premise.0, old.wake.as_micros()));
        WallTime::from_micros(match self {
            Self::Unasked { wall } => change_feed_step::fallback_wake(wall.as_micros(), premise.0, prior, None),
            Self::Witnessed { lower, wall } => change_feed_step::translated_wake(wall.as_micros(), premise.0, lower.0),
            Self::Unwitnessed { wall } => change_feed_step::fallback_wake(
                wall.as_micros(), premise.0, prior, Some(UNWITNESSED_RECHECK_MICROS),
            ),
        })
    }
}

/// Check each live handle at the pre-read or post-snapshot authorization boundary.
async fn interests_lapsed(
    interests: &InterestIndex<ReadCall>, now: WallTime,
) -> Vec<(crate::protocol::interests::AuthorityHandle, Reason)> {
    interests.authorities_lapsed(now, |call| call.interest_scope()).await
}

impl ReadCall {
    /// An interest's own scope: its principal is still provisioned on the database, and its writer epoch lease and
    /// capability or configured credentials still hold.
    async fn interest_scope(&self) -> Outcome<()> {
        self.attachment().authorize_provisioned(self.principal.tenant_member()).map_err(|error| refusal_of(&error))?;
        self.bound_scope().await
    }

    /// Checks each interest under its own authority after taking the snapshot.
    async fn check_interest_after_snapshot(&self, snapshot: bijection_effects::Tick) -> Outcome<()> {
        self.interest_scope_after_snapshot(snapshot).await?;
        self.check_read_access().await
    }

    async fn interest_scope_after_snapshot(&self, snapshot: bijection_effects::Tick) -> Outcome<()> {
        self.attachment().authorize_provisioned(self.principal.tenant_member()).map_err(|error| refusal_of(&error))?;
        self.bound_scope_after_snapshot(snapshot).await
    }

    /// Observes the writer raising the restorable floor above the position `observed`, including a raise before this
    /// call, and answers the raised position; like an advance, it carries no authority check.
    pub(crate) async fn wait_for_floor(&self, observed: u64) -> Outcome<u64> {
        self.attachment()
            .adapter_wait_floor_raised(observed, &self.cancellation).await.map_err(|error| refusal_of(&error))
    }
}

#[async_trait::async_trait]
impl ChangeFeedPort for FeedPort {
    type Authority = ReadCall;

    async fn admit_authority(&self, authority: &proto::InterestAuthority) -> Outcome<Admission<ReadCall>> {
        let opened = &self.opened;
        let principal = Arc::clone(&self.opened.principal);
        require_every_row(&principal.reader_scope(opened.database.name()))?;
        let call = Call::unbound(
            Arc::clone(&opened.monotonic), Arc::clone(&opened.wall), principal, opened.cancellation.clone(), authority.writer_epoch,
        ).bind_read(opened.database.clone()).map_err(|error| refusal_of(&error))?;
        call.interest_scope().await?;
        let scope = call.reader_scope();
        let lapses_at = call.principal.capability().map(|capability| capability.expires_at());
        Ok(Admission { authority: call, scope, lapses_at })
    }

    fn same_authority(&self, previous: &ReadCall, next: &ReadCall) -> bool {
        super::authority_step::renews(
            previous.writer_epoch == next.writer_epoch,
            submit_principal(&previous.principal) == submit_principal(&next.principal),
            previous.admit_every_place(true).is_ok(), next.admit_every_place(true).is_ok(),
        )
    }

    async fn admit(&self, admission: &Admission<ReadCall>, selection: &rtdb_typed_model::interest::Selection) -> Outcome<()> {
        let opened = &self.opened;
        admission.authority.interest_scope().await?;
        admission.authority.admit_every_place(selection.every_place())?;
        let defined = opened.attachment().adapter_definition(&selection.table, &opened.cancellation).await
            .map_err(|error| read_cut_refusal(opened.database_id(), None, &error))?;
        selection.check_projection(&defined.def).map_err(|error| Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail::from_anomaly(&error)))
    }

    async fn admit_keyed(&self, admission: &Admission<ReadCall>, keyed: &KeyedSelection) -> Outcome<()> {
        self.admit(admission, keyed.rows()).await?;
        let call = &admission.authority;
        call.attachment().require_keyed_history().await.map_err(|error| refusal_of(&error))?;
        call.interest_scope_after_snapshot(self.opened.monotonic.now()).await
    }

    async fn admit_witness(
        &self, admission: &Admission<ReadCall>, sealed: &[u8], positioned: bool, report: &ReadReport,
    ) -> Outcome<WatchedWitness> {
        admission.authority.interest_scope().await?;
        let attachment = self.opened.attachment();
        let head = attachment.adapter_witness_head().await.map_err(|error| refusal_of(&error))?;
        let now = head.cut().system_time;
        let witness = attachment.read_tokens().open_witness(
            sealed, head.incarnation(), &admission.scope,
        ).await.map_err(|error| refusal_of(&error))?;
        admission.authority.admit_every_place(witness.selection().every_place())?;
        attachment.adapter_live_witness(&head, &witness, &admission.scope, now).await
            .map_err(|error| refusal_of(&error))?;
        admission.authority.interest_scope_after_snapshot(self.opened.monotonic.now()).await?;
        Ok(WatchedWitness::new(WitnessInterest::new(witness, None, positioned), |table, place| head.lineage_keys().change_place(table, place)))
    }

    async fn admit_held_witness(
        &self, admission: &Admission<ReadCall>, sealed: &[u8], positioned: bool,
        charge: &mut rtdb_budget::memory::MemoryReservation, report: &ReadReport,
    ) -> Outcome<WatchedWitness> {
        admission.authority.interest_scope().await?;
        let attachment = self.opened.attachment();
        let head = attachment.adapter_witness_head().await.map_err(|error| refusal_of(&error))?;
        let now = head.cut().system_time;
        let (witness, filter) = attachment.read_tokens().open_held_answer_witness(
            sealed, None, &head, &admission.scope, charge,
        ).await.map_err(|error| match change_feed_step::held_failure(error.code == rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED) {
            change_feed_step::HeldFailure::Bytes => crate::protocol::change_feed::change_feed_bytes_refusal(),
            change_feed_step::HeldFailure::Forward => refusal_of(&error),
        })?;
        attachment.adapter_live_witness(&head, &witness, &admission.scope, now).await
            .map_err(|error| refusal_of(&error))?;
        admission.authority.interest_scope_after_snapshot(self.opened.monotonic.now()).await?;
        Ok(WatchedWitness::new(WitnessInterest::new(witness, filter, positioned), |table, place| head.lineage_keys().change_place(table, place)))
    }

    async fn admit_indexed_selection(
        &self, admission: &Admission<ReadCall>, selection: IndexedSelection, basis: u64, positioned: bool,
        charge: &mut rtdb_budget::memory::MemoryReservation, report: &ReadReport,
    ) -> Outcome<WatchedWitness> {
        admission.authority.interest_scope().await?;
        let attachment = self.opened.attachment();
        let now = Timestamp(self.opened.wall.now().as_micros());
        let interest = attachment.adapter_indexed_interest(selection, basis, positioned, now, &admission.scope, &self.opened.cancellation, report)
            .await.map_err(|error| refusal_of(&error))?;
        let captured = interest.captured_bytes().map_err(|error| refusal_of(&error))?;
        charge.extend(captured.saturating_mul(4))
            .map_err(|_| crate::protocol::change_feed::change_feed_bytes_refusal())?;
        let head = attachment.adapter_witness_head().await.map_err(|error| refusal_of(&error))?;
        let now = head.cut().system_time;
        attachment.adapter_live_witness(&head, &interest.evidence, &admission.scope, now).await
            .map_err(|error| refusal_of(&error))?;
        admission.authority.interest_scope_after_snapshot(self.opened.monotonic.now()).await?;
        Ok(WatchedWitness::new(interest, |table, place| head.lineage_keys().change_place(table, place)))
    }

    async fn page(&self, read: FeedRead<'_, ReadCall>) -> Outcome<FeedPage> {
        match self.change_page(read).await {
            Err(refused @ (Reason::InvalidPredicate(_) | Reason::InvalidRequest(_) | Reason::UnknownTable(_))) => {
                let ended = self.redefined(read).await?;
                if change_feed_step::lapse_redefined(ended.len()) { Ok(FeedPage::lapsed(ended)) } else { Err(refused) }
            }
            page => page,
        }
    }

    async fn advanced(&self, read: FeedRead<'_, ReadCall>, witnessed: Option<u64>) -> Outcome<()> {
        let family = self.family_basis.get().and_then(Option::as_ref);
        let watch = read.interests.applied_watch();
        let through = read.open.through.into_iter().chain(read.drain_through).min();
        match self.opened.attachment().adapter_wait_applied(
            read.after, witnessed, through, read.interests.next_witness_premise(), watch, family, &self.opened.cancellation,
        ).await.map_err(|error| refusal_of(&error))? {
            FeedAdvance::Applied => Ok(()),
            FeedAdvance::FamilyMaskAdvanced => Err(Reason::ReadOvertaken(proto::Empty {})),
        }
    }

    async fn lapse(&self, at: WallTime) {
        let wait = micros_until_lapse(at.as_micros(), self.opened.wall.now().as_micros());
        self.opened.monotonic.sleep(Duration::from_micros(wait)).await;
    }

    async fn floor_raised(&self, observed: u64) -> Outcome<u64> { self.opened.wait_for_floor(observed).await }

    async fn floors(&self) -> Outcome<Option<proto::RestorableFloors>> {
        let Some((heads, database_id)) = &self.floors else { return Ok(None) };
        heads.restorable_floors_unsealed(database_id).await.map(Some)
    }

    /// Each interest is admitted to the floors by its own call's principal, as `RestorableFloors` admits a caller; the
    /// floors are sealed by an admitting capability's pool signer.
    async fn floors_for(&self, floors: &mut proto::RestorableFloors, interests: &InterestIndex<ReadCall>) -> Option<Vec<InterestId>> {
        let (admitted, sealer) = self.floor_delivery(interests, None).await?;
        sealer.seal(floors).ok()?;
        Some(admitted)
    }

    async fn retained_floor(&self) -> Outcome<Option<proto::RetainedFloor>> {
        let Some((heads, database_id)) = &self.floors else { return Ok(None) };
        heads.retained_floor_unsealed(database_id).await.map(Some)
    }

    async fn retained_floor_advanced(&self, observed: u64) -> Outcome<proto::RetainedFloor> {
        let Some((heads, database_id)) = &self.floors else { return std::future::pending().await };
        loop {
            let retained = heads.retained_floor_unsealed(database_id).await?;
            if change_feed_step::floor_advanced(retained.collected_before, observed) {
                return Ok(retained);
            }
            // A collector can publish in another process without appending a row or waking the writer.
            self.opened.monotonic.sleep(Duration::from_secs(1)).await;
        }
    }

    async fn retained_floor_for(
        &self, retained: &mut proto::RetainedFloor, interests: &InterestIndex<ReadCall>, registered: Option<InterestId>,
    ) -> Option<Vec<InterestId>> {
        let (admitted, sealer) = self.floor_delivery(interests, registered).await?;
        sealer.seal_retained(retained).ok()?;
        Some(admitted)
    }
}

/// The attached database's head, as the typed change projection reads it.
pub(super) struct AttachedChanges<'a> {
    pub(super) attachment: &'a HostedDatabase,
    pub(super) database: DatabaseId,
    pub(super) cancellation: &'a CancellationToken,
    pub(super) cut_evidence: bool,
}

#[async_trait::async_trait]
impl TypedChangeSource for AttachedChanges<'_> {
    async fn definition(&self, table: &rtdb_typed_model::model::TableName, after: u64, inside: bool) -> Outcome<rtdb_adapter_feeds::feeds::FeedDefinition> {
        self.attachment.adapter_feed_definition(table, after, inside).await
            .map_err(|error| read_cut_refusal(self.database, None, &error))
    }

    async fn touches(&self, request: rtdb_adapter_feeds::feeds::AdapterChangesRequest) -> Outcome<rtdb_adapter_feeds::feeds::AdapterChanges> {
        self.attachment.adapter_changes(request, self.cancellation).await.map_err(|error| refusal_of(&error))
    }

    async fn keyed_touches(
        &self, request: rtdb_adapter_feeds::feeds::AdapterChangesRequest, keyed: &KeyedSelection,
    ) -> Outcome<rtdb_adapter_feeds::feeds::AdapterChanges> {
        self.attachment.adapter_keyed_changes(request, keyed, self.cancellation).await.map_err(|error| refusal_of(&error))
    }

    async fn seal_positioned_page(&self, page: &mut proto::RowChangePage) -> Outcome<()> {
        let through = match change_feed_step::seal_plan(self.cut_evidence, page.through.as_ref()) {
            change_feed_step::SealPlan::Skip => return Ok(()),
            change_feed_step::SealPlan::Incomplete => return Err(Reason::IncompleteHistory(proto::Empty {})),
            change_feed_step::SealPlan::Inspect(cut) => cut.clone(),
        };
        let at = through.told().map_err(|_| Reason::Internal(proto::Empty {}))?.position;
        if change_feed_step::needs_opening(at) {
            let opening = self.attachment.adapter_cut_opening(at).await
                .map_err(|error| read_cut_refusal(self.database, Some(at), &error))?;
            crate::protocol::pages::OpenedEnd::of(opening, &through)?.attach(page);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tenant_admission_tests {
    use super::*;

    #[test]
    fn a_clock_premise_is_judged_at_the_keeper_lower_bound_and_rewoken_on_the_node_clock_after_it() {
        use super::{UNWITNESSED_RECHECK_MICROS, WitnessClock};

        let cut = Timestamp(50);
        let leading = WitnessClock::Witnessed { lower: Timestamp(100), wall: WallTime::from_micros(1_600) };
        assert_eq!(leading.stamp(cut), Timestamp(100), "a node clock ahead of the keepers never lapses a premise early");
        assert_eq!(leading.wake_at(Timestamp(200), None), WallTime::from_micros(1_700));
        let trailing = WitnessClock::Witnessed { lower: Timestamp(1_000), wall: WallTime::from_micros(900) };
        assert_eq!(trailing.stamp(cut), Timestamp(1_000));
        assert_eq!(trailing.wake_at(Timestamp(1_200), None), WallTime::from_micros(1_100), "a trailing node clock wakes before it reads the premise");

        let silent = WitnessClock::Unwitnessed { wall: WallTime::from_micros(1_000) };
        assert_eq!(silent.stamp(cut), cut, "silence lapses nothing");
        let pause = i64::from(UNWITNESSED_RECHECK_MICROS);
        assert_eq!(silent.wake_at(Timestamp(500), None), WallTime::from_micros(1_000 + pause));
        assert_eq!(silent.wake_at(Timestamp(5_000_000), None), WallTime::from_micros(1_000 + pause));

        let wall = WallTime::from_micros(1_000);
        let unasked = WitnessClock::Unasked { wall };
        let premise = Timestamp(1_200);
        let prior = Some(super::Recheck { premise, wake: trailing.wake_at(premise, None) });
        assert_eq!(unasked.stamp(cut), cut);
        assert_eq!(unasked.wake_at(premise, None), wall);
        assert_eq!(unasked.wake_at(premise, prior), WallTime::from_micros(1_100));
        assert_eq!(silent.wake_at(premise, prior), WallTime::from_micros(1_100));
        assert_eq!(unasked.wake_at(Timestamp(1_201), prior), wall);
        let extreme = WitnessClock::Witnessed { lower: Timestamp(i64::MIN), wall };
        assert_eq!(extreme.wake_at(Timestamp(i64::MIN + 1), None), WallTime::from_micros(1_001));
        assert_eq!(extreme.wake_at(Timestamp(i64::MAX), None), WallTime::from_micros(i64::MAX));
        let past = Some(super::Recheck { premise, wake: wall });
        assert_eq!(silent.wake_at(premise, past), WallTime::from_micros(1_000 + pause));
        let last = WitnessClock::Unwitnessed { wall: WallTime::from_micros(i64::MAX - 1) };
        assert_eq!(last.wake_at(premise, None), WallTime::from_micros(i64::MAX));
    }

}
