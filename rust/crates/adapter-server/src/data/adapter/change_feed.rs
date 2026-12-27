//! Typed change-feed reads and the per-interest delivery authority.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_feed_step;

use rtdb_adapter_api::evidence::edep;
use super::*;
use crate::cell::heads::route::FloorsSealer;
use rtdb_adapter_api::typed::changes::keyed::KeyedRows;
use crate::protocol::{interests::{Recheck, WatchedWitness}, lapse_step::micros_until_lapse, change_feed::{changes_read_refusal, require_feed_visibility}};
use rtdb_typed::{
    changes::{KeySelector, WriterChangeCursor, lanes::Lane},
    read::ReadReport,
    submit::wakeup_lane::WakeupLaneAddress,
};

/// The typed change feed of the database the call that opened it is bound to: the ports of `verbs::change_feed`. The
/// service binds a feed only to the catalog attachment where the database's writer applies, so its head advances with
/// each commit. The opener's own credentials opened the feed and authorise nothing after: each interest reads under its
/// own call ([`FeedPort::admit`]), bound to the same database under the principal its own chain admits, against the
/// stream's client key, and its own writer epoch.
pub(crate) struct FeedPort {
    opened: ReadCall,
    family_basis: tokio::sync::OnceCell<Option<FeedFamilyBasis>>,
    history_pin: Option<rtdb_index_witness::witness::PlaceCensusHold>,
    /// The listener's chain admission; absent, it admits no capability chain.
    chains: Option<ChainAdmission>,
    /// The stream's origin, whose proved client key each interest's chain is admitted against.
    origin: RequestOrigin,
    /// Through pool ingress, the pool an interest's capability must name.
    pool: Option<String>,
    /// The directory the feed's restorable floors are read through, with the database id they name (wave 46 R6);
    /// absent on a listener serving no directory reads, whose feeds carry no floor advance.
    floors: Option<(Arc<crate::cell::heads::route::NodeHeads>, bytes::Bytes)>,
}

impl FeedPort {
    pub(crate) fn new(
        opened: ReadCall, chains: Option<ChainAdmission>, origin: RequestOrigin, pool: Option<String>,
        floors: Option<(Arc<crate::cell::heads::route::NodeHeads>, bytes::Bytes)>,
    ) -> Self {
        Self { opened, family_basis: tokio::sync::OnceCell::new(), history_pin: None, chains, origin, pool, floors }
    }

    /// The database the feed is bound to.
    pub(crate) fn database(&self) -> &Reading { self.opened.database() }

    pub(crate) fn database_id(&self) -> DatabaseId { self.opened.database_id() }

    pub(crate) async fn bind_history_pin(&mut self, id: u64, after: u64) -> Outcome<()> {
        self.opened.bound_scope().await?;
        let name = principal_pin_name(&self.opened.principal, id);
        let hold = self.opened.attachment().live_feed_hold(&name, after, None).await.map_err(|error| refusal_of(&error))?;
        self.history_pin = Some(crate::protocol::pages::live_hold(self.database_id(), hold)?);
        Ok(())
    }

    async fn require_history_pin(&self, after: u64) -> Outcome<()> {
        if let Some(expected) = &self.history_pin {
            let held = self.opened.attachment().live_feed_hold(&expected.name, after, Some(expected)).await.map_err(|error| refusal_of(&error))?;
            crate::protocol::pages::live_hold(self.database_id(), held)?;
        }
        Ok(())
    }

    /// Clears what was read since the feed opened, unless an ancestor's erase advanced past the feed's baseline.
    async fn clear_feed_family<T>(&self, read: T) -> Outcome<Cleared<T>> {
        let attachment = self.opened.attachment();
        let basis = self.family_basis.get_or_try_init(|| attachment.adapter_feed_family_basis()).await
            .map_err(|error| refusal_of(&error))?;
        attachment.adapter_clear_feed(basis.as_ref(), read).await.map_err(|error| refusal_of(&error))?
            .ok_or(Reason::ReadOvertaken(proto::Empty {}))
    }

    async fn floor_delivery(
        &self, interests: &InterestIndex<ReadCall>, registered: Option<InterestId>,
    ) -> Option<(Vec<InterestId>, FloorsSealer, AnswerRelease)> {
        let (heads, database_id) = self.floors.as_ref()?;
        let mut admitted = Vec::new();
        let mut delivery: Option<(FloorsSealer, AnswerRelease)> = None;
        for (_, call, members) in interests.active_authorities() {
            if registered.is_some_and(|id| !members.contains(&id)) {
                continue;
            }
            let Ok((admission, release)) = heads.bind(Arc::clone(&call.principal), None).floors_sealer(database_id).await else {
                continue;
            };
            match registered {
                Some(id) => admitted.push(id),
                None => admitted.extend(members.iter().copied()),
            }
            delivery = Some(match delivery {
                None => (admission, release),
                Some((sealer, joint)) => {
                    let signer = change_feed_step::floor_sealer((sealer.signs(), sealer), (admission.signs(), admission));
                    (signer, joint.and(release))
                }
            });
        }
        let (sealer, release) = delivery?;
        admitted.sort_unstable();
        Some((admitted, sealer, release))
    }

    /// The principal an interest's `chain` admits against the stream's client key, with the stream's account as its
    /// bearer. An empty chain reads under the stream's own credentials only when those are not a chain: a stream opened
    /// under a chain authorises only its open, so its interest without a chain of its own is refused `Unauthorized`.
    async fn interest_principal(&self, chain: &[u8]) -> Outcome<Arc<Principal>> {
        let opener = &self.opened.principal;
        match change_feed_step::principal_source(chain.len(), opener.is_capability()) {
            change_feed_step::PrincipalSource::Deny => return Err(Reason::Unauthorized(Default::default())),
            change_feed_step::PrincipalSource::Opener => return Ok(Arc::clone(opener)),
            change_feed_step::PrincipalSource::Chain => {}
        }
        let chains = self.chains.as_ref().ok_or(Reason::Unauthorized(Default::default()))?;
        let principal = chains.subscription(chain, self.origin.proof, opener, self.opened.wall.now()).await
            .map_err(|error| refusal_of(&error))?;
        let capability = principal.capability().ok_or(Reason::Unauthorized(Default::default()))?;
        if !change_feed_step::pool_permitted(self.pool.as_deref().map(|pool| capability.pool().as_str() == pool)) {
            return Err(Reason::Forbidden(proto::Empty {}));
        }
        Ok(principal)
    }

    /// One authorized snapshot of the feed: every interest's own scope is checked before the read and again after the
    /// snapshot it answers from; the interests whose scope failed either check lapse in place of the page.
    pub(crate) async fn change_page(&self, request: FeedRead<'_, ReadCall>) -> Outcome<FeedPage> {
        let lapsed = interests_lapsed(request.interests).await;
        if !lapsed.is_empty() { return Ok(FeedPage::AuthorityLapsed(lapsed)); }
        let lapsed = self.keyed_lapsed(request.interests).await;
        if !lapsed.is_empty() { return Ok(FeedPage::lapsed(lapsed)); }
        self.clear_feed_family(()).await.map(drop)?;
        self.require_history_pin(request.after).await?;
        let attachment = self.opened.attachment();
        let head = if request.interests.has_witnesses() {
            Some(attachment.adapter_witness_head().await.map_err(|error| refusal_of(&error))?)
        } else {
            None
        };
        let page = self.opened.poll_changes(request, head.as_ref()).await;
        let lapsed = self.keyed_lapsed(request.interests).await;
        if !lapsed.is_empty() { return Ok(FeedPage::lapsed(lapsed)); }
        let witness_head = head.as_ref().filter(|_| matches!(&page, Ok(RowChangeResponse::Page(_))));
        let (advances, invalid) = self.witness_advances(request.interests, witness_head, request.witness_after.unwrap_or(request.after)).await;
        let snapshot = self.opened.monotonic.now();
        let release = match request.interests.authorities_released(|call| call.interest_release_after_snapshot(snapshot)).await {
            Ok(Some(release)) => release,
            Ok(None) => return Err(Reason::Unauthorized(Default::default())),
            Err(lapsed) => return Ok(FeedPage::AuthorityLapsed(lapsed)),
        };
        if !invalid.is_empty() { return Ok(FeedPage::Lapsed(invalid)); }
        let page = self.clear_feed_family(page).await?;
        self.require_history_pin(request.after).await?;
        page.transpose().map(|page| FeedPage::Read(page, advances, release))
    }

    /// The interests that the definition of their table at the page's cursor does not admit. A definition after a drop can
    /// lack a column that an interest reads, and a restore can go back before the first definition of a name. Each of them
    /// ends alone, and the page is read again for the others.
    async fn redefined(&self, request: FeedRead<'_, ReadCall>) -> Outcome<Vec<(InterestId, Reason)>> {
        let interests = request.interests;
        let tables = interests.tables().chain(interests.keyed().map(|(_, keyed, _)| &keyed.rows.selection.table))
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

    async fn keyed_lapsed(&self, interests: &InterestIndex<ReadCall>) -> Vec<(InterestId, Reason)> {
        let mut ended = Vec::new();
        for (id, keyed, admission) in interests.keyed() {
            let call = &admission.authority;
            let current = if keyed.rows.binding.is_some() {
                call.open_bound_lane(&keyed.rows).await.map(|_| ())
            } else {
                call.require_standalone_key(&keyed.rows, keyed.lane.retained_after().version()).await
            };
            if let Err(reason) = current {
                ended.push((id, reason));
            }
        }
        ended
    }

    async fn witness_advances(
        &self, interests: &InterestIndex<ReadCall>,
        head: Option<&rtdb_database::serving::AdapterWitnessHead>, after: u64,
    ) -> (WitnessAdvances, Vec<(InterestId, proto::Refusal)>) {
        let mut advances = WitnessAdvances::default();
        let mut invalid = Vec::new();
        if let Some(head) = head {
            let cut = head.cut();
            advances.observed = Some(cut.basis.position());
            let wall = self.opened.wall.now();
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
            let now = clock.stamp(cut.system_time);
            let activity = self.opened.attachment().adapter_witness_activity(head, after).await;
            for (id, witness, scope) in interests.witness_candidates(&activity, cut.system_time, clock.judged(), wall) {
                let report = ReadReport::default();
                match self.opened.attachment().adapter_live_witness(head, witness, scope, now, &report).await {
                    Ok((LiveWitness::Invalidated { at }, dependency)) => {
                        // An invalidation is stamped with the commit that caused it, not the judged head.
                        let cause = self.opened.attachment().adapter_witness_cause(head, at).await;
                        match cause.and_then(|cause| Ok((cause, edep::encode(dependency, edep::Opening::SingleLog, cut.basis.position())?))) {
                            Ok((cause, edep_evidence)) => advances.invalidated.push(proto::WitnessInvalidated {
                                drains_rows: None,
                                id, observed: Some(proto::Cut {
                                    database_id: to_wire(self.opened.database_id()),
                                    position: Some(cause.basis.position()),
                                    time_micros: (cause.basis.position() > 0).then_some(cause.system_time.0),
                                }),
                                edep_evidence,
                            }),
                            Err(error) => invalid.push((id, changes_read_refusal(refusal_of(&error), &report))),
                        }
                    }
                    Ok((LiveWitness::Stable { expiry }, _)) => {
                        advances.stable.push((id, expiry.map(|premise| Recheck { premise, wake: clock.wake_at(premise, interests.witness_recheck(id)) })));
                    }
                    Err(error) => invalid.push((id, changes_read_refusal(refusal_of(&error), &report))),
                }
            }
        }
        (advances, invalid)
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
    interests: &InterestIndex<ReadCall>,
) -> Vec<(crate::protocol::interests::AuthorityHandle, Reason)> {
    interests.authorities_lapsed(|call| call.interest_scope()).await
}

impl ReadCall {
    async fn require_standalone_key(&self, rows: &KeyedRows, predecessor: Version) -> Outcome<()> {
        if matches!(rows.key, KeySelector::DeclaredColumn(_)) {
            self.attachment().require_declared_key_history(rows.selection.table.table_ref(), rows.key.clone(), predecessor)
                .await.map_err(|error| refusal_of(&error))?;
        }
        Ok(())
    }

    async fn open_bound_lane(&self, rows: &KeyedRows) -> Outcome<Lane<WriterChangeCursor>> {
        let invalid = || Reason::InvalidRequest(Default::default());
        let (wakeup, guard) = rows.binding.ok_or_else(invalid)?;
        let place = rows.selection.places.first().ok_or_else(invalid)?;
        let address = WakeupLaneAddress::new(rows.selection.table.table_ref(), place, wakeup).ok_or_else(invalid)?;
        let (key, lane) = self.attachment().open_wakeup_lane(address, submit_principal(&self.principal), guard).await
            .map_err(|error| refusal_of(&error))?;
        if !change_feed_step::lane_matches(key == rows.key, lane.range() == rows.lane_range) { return Err(invalid()); }
        Ok(lane)
    }

    /// An interest's own scope: its principal is still provisioned on the database, and its writer epoch lease and
    /// capability or configured credentials still hold.
    async fn interest_scope(&self) -> Outcome<()> {
        self.attachment().authorize_provisioned(self.principal.tenant_member()).map_err(|error| refusal_of(&error))?;
        self.bound_scope().await
    }

    /// Checks the interest's scope after the snapshot a page answers from, and mints the release of that page under
    /// the interest's own authority.
    async fn interest_release_after_snapshot(&self, snapshot: bijection_effects::Tick) -> Outcome<AnswerRelease> {
        self.interest_scope_after_snapshot(snapshot).await?;
        self.answer_release().await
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
    fn monotonic(&self) -> Arc<dyn bijection_effects::Monotonic> { Arc::clone(&self.opened.monotonic) }


    fn cursor_account(&self, account: &rtdb_adapter_api::typed::FeedPinAccount) -> std::result::Result<rtdb_history::history_pin::PinAccount, proto::refusal::Reason> {
        Ok(scoped_pin_account(&crate::protocol::principal::submit_principal(&self.opened.principal), account))
    }

    async fn update_cursor_pin(&self, id: u64, command: CursorPinCommand) -> Outcome<CursorPinGrant> {
        self.opened.bound_scope().await?;
        let name = format!("cursor:{}", principal_pin_name(&self.opened.principal, id));
        self.opened.attachment().adapter_lifecycle().update_cursor_pin(name, command).await
            .map_err(|error| match change_feed_step::cursor_failure(error.is(&Kind::NotFound(NotFoundKind::CutRetired))) {
                change_feed_step::CursorFailure::Expired => Reason::BasisRetired(proto::refusal::BasisRetired {
                    cause: proto::refusal::RetiredCause::HoldExpired.into(),
                    floor: None,
                    guard_index: None,
                }),
                change_feed_step::CursorFailure::Forward => refusal_of(&error),
            })
    }

    type Authority = ReadCall;

    async fn admit_authority(&self, authority: &proto::InterestAuthority) -> Outcome<Admission<ReadCall>> {
        let opened = &self.opened;
        let principal = self.interest_principal(&authority.capability_chain).await?;
        require_feed_visibility(&principal.reader_scope(opened.database.name()))?;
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

    async fn admit(&self, admission: &Admission<ReadCall>, selection: &rtdb_typed::interest::Selection) -> Outcome<()> {
        let opened = &self.opened;
        admission.authority.interest_scope().await?;
        admission.authority.admit_every_place(selection.every_place())?;
        let defined = opened.attachment().adapter_definition(&selection.table, &opened.cancellation).await
            .map_err(|error| read_cut_refusal(opened.database_id(), None, &error))?;
        selection.check_projection(&defined.def).map_err(|error| Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail::from_anomaly(&error)))
    }

    async fn admit_keyed(
        &self, admission: &Admission<ReadCall>, rows: &KeyedRows, after: WriterChangeCursor,
    ) -> Outcome<Lane<WriterChangeCursor>> {
        self.admit(admission, &rows.selection).await?;
        let call = &admission.authority;
        call.attachment().require_keyed_history().await.map_err(|error| refusal_of(&error))?;
        let lane = if rows.binding.is_some() {
            let lane = call.open_bound_lane(rows).await?;
            if after > lane.retained_after() { return Err(Reason::IncompleteHistory(proto::Empty {})); }
            lane
        } else {
            let before = Version(after.version().0.saturating_sub(u64::from(after.receipt().is_some())));
            call.require_standalone_key(rows, before).await?;
            let baseline = WriterChangeCursor::commit(before);
            Lane::uniform(rows.lane_range, baseline, Version(0))
        };
        call.interest_scope_after_snapshot(self.opened.monotonic.now()).await?;
        Ok(lane)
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
        attachment.adapter_live_witness(&head, &witness, &admission.scope, now, report).await
            .map_err(|error| refusal_of(&error))?;
        admission.authority.interest_scope_after_snapshot(self.opened.monotonic.now()).await?;
        Ok(WatchedWitness::new(WitnessInterest::new(witness, None, positioned), head.lineage_keys()))
    }

    async fn admit_held_witness(
        &self, admission: &Admission<ReadCall>, sealed: &[u8], recipe: Option<&[u8]>, positioned: bool,
        charge: &mut rtdb_budget::memory::MemoryReservation, report: &ReadReport,
    ) -> Outcome<WatchedWitness> {
        admission.authority.interest_scope().await?;
        let attachment = self.opened.attachment();
        let head = attachment.adapter_witness_head().await.map_err(|error| refusal_of(&error))?;
        let now = head.cut().system_time;
        let (witness, filter) = attachment.read_tokens().open_held_answer_witness(
            sealed, recipe, &head, &admission.scope, charge,
        ).await.map_err(|error| match change_feed_step::held_failure(error.code == rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED) {
            change_feed_step::HeldFailure::Bytes => crate::protocol::change_feed::change_feed_bytes_refusal(),
            change_feed_step::HeldFailure::Forward => refusal_of(&error),
        })?;
        attachment.adapter_live_witness(&head, &witness, &admission.scope, now, report).await
            .map_err(|error| refusal_of(&error))?;
        admission.authority.interest_scope_after_snapshot(self.opened.monotonic.now()).await?;
        Ok(WatchedWitness::new(WitnessInterest::new(witness, filter, positioned), head.lineage_keys()))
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
        attachment.adapter_live_witness(&head, &interest.evidence, &admission.scope, now, report).await
            .map_err(|error| refusal_of(&error))?;
        admission.authority.interest_scope_after_snapshot(self.opened.monotonic.now()).await?;
        Ok(WatchedWitness::new(interest, head.lineage_keys()))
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

    async fn applied_head(&self) -> Outcome<u64> {
        self.opened.attachment().admitted_feed_head().await
            .map(|head| rtdb_database::feeds::applied_position(&head)).map_err(|error| refusal_of(&error))
    }

    async fn floors(&self) -> Outcome<Option<proto::RestorableFloors>> {
        let Some((heads, database_id)) = &self.floors else { return Ok(None) };
        heads.restorable_floors_unsealed(database_id).await.map(Some)
    }

    /// Each interest is admitted to the floors by its own call's principal, as `RestorableFloors` admits a caller; the
    /// floors are sealed by an admitting capability's pool signer.
    async fn floors_for(&self, floors: &mut proto::RestorableFloors, interests: &InterestIndex<ReadCall>) -> Option<(Vec<InterestId>, AnswerRelease)> {
        let (admitted, sealer, release) = self.floor_delivery(interests, None).await?;
        sealer.seal(floors).ok()?;
        Some((admitted, release))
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
    ) -> Option<(Vec<InterestId>, AnswerRelease)> {
        let (admitted, sealer, release) = self.floor_delivery(interests, registered).await?;
        sealer.seal_retained(retained).ok()?;
        Some((admitted, release))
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
    async fn definition(&self, table: &rtdb_typed::model::TableName, after: u64, inside: bool) -> Outcome<rtdb_database::feeds::FeedDefinition> {
        self.attachment.adapter_feed_definition(table, after, inside).await
            .map_err(|error| read_cut_refusal(self.database, None, &error))
    }

    async fn touches(&self, request: rtdb_database::feeds::AdapterChangesRequest) -> Outcome<rtdb_database::feeds::AdapterChanges> {
        self.attachment.adapter_changes(request, self.cancellation).await.map_err(|error| refusal_of(&error))
    }

    async fn keyed_touches(
        &self, request: rtdb_database::feeds::AdapterChangesRequest, interest: &KeyedInterest,
    ) -> Outcome<rtdb_database::feeds::AdapterChanges> {
        self.attachment.adapter_keyed_changes(request, interest.place(), &interest.rows.key, &interest.lane, self.cancellation)
            .await.map_err(|error| refusal_of(&error))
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
    use rtdb_auth::{AuthConfig, Authenticator, ChainBearer, TrustRootLookup};
    use rtdb_crypto::{ConnectionProof, signed::Signed};
    use rtdb_database::{DatabaseHandle, ReadConsistency, attached::TenantAccess, serving::AttachmentAccess};
    use rtdb_trust::{
        capability::{Chain, Delegation, LabelCoverage, Leaf, PoolRoots, PoolSigner, RootCeiling, RootRef, RootRule, RootSet, RootTransition, RootVersions},
        trust_roots::TrustRootFreshness,
    };
    use rtdb_value::{
        scope::ScopeGrant,
    };
    use rtdb_domain::{
        names::{CellName, PoolName, RootId},
        tenant::{TenantSelector, TenantSelectors},
    };

    struct Roots(Arc<TrustRootFreshness>);

    impl std::fmt::Debug for Roots {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.debug_struct("Roots").finish_non_exhaustive()
        }
    }

    #[async_trait::async_trait]
    impl TrustRootLookup for Roots {
        async fn roots_for(&self, cell: &str, _: RootVersions) -> rtdb_value::error::Result<Arc<TrustRootFreshness>> {
            assert_eq!(cell, "cell");
            Ok(Arc::clone(&self.0))
        }

        fn configured_position(&self, _: &str, digest: &[u8; 32]) -> rtdb_value::error::Result<rtdb_domain::admission::AuthorityPosition> {
            self.0.observed()?.configured_position(digest)
        }
    }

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

    #[tokio::test]
    async fn a_raw_tls_interest_requires_unrestricted_visibility_and_its_verified_tenant_member() {
        let effects = rtdb_effects::system::effects();
        let now = effects.wall().now();
        let media = crate::cell::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
        let db = uuid::Uuid::from_u128(77);
        media.create(db).await;
        let handle = Arc::new(DatabaseHandle::open(Arc::new(media.writer(db, 1).await)));
        let birth_key = rtdb_log::feed_key::at_birth(&[], db);
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let issuer = PoolSigner::new(1, &[1; 32]);
        let member = PoolSigner::new(1, &[2; 32]);
        let connection_key = [3; 32];
        let root_id = RootId::try_from("operator".to_owned()).unwrap();
        let root = RootRef::Operator(root_id.clone());
        let rights = rtdb_auth::RightSet::only(Right::Read).with(Right::ReadProtected);
        let scope = ScopeGrant { read: [b"orders".to_vec()].into(), write: Default::default() };
        let expires_at = Timestamp(now.as_micros() + 10_000_000);
        let first = Delegation {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: cell.clone(), root: root.clone(), root_version: 1, parent_digest: [0; 32],
            delegate: member.slot().key().clone(), coverage: Coverage::Cell, rights, expires_at, access: None,
        };
        let issued = |labels| {
            let leaf = Leaf {
                pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
                cell: cell.clone(), root: root.clone(), root_version: 1, parent_digest: Chain::link_digest(&first),
                subject_key: connection_key, rights, expires_at, access: None,
                coverage: Coverage::Database { id: *db.as_bytes(), birth_key: birth_key.clone(), labels },
            };
            Chain::delegated(cell.clone(), root.clone(), 1, Signed::sign(&first, &issuer).unwrap(), Vec::new(),
                Signed::sign(&leaf, &member).unwrap()).unwrap().encode_cbor()
        };
        let chain = issued(LabelCoverage::All);
        let scoped = issued(LabelCoverage::Only(scope.clone()));
        let roots = RootSet::genesis().apply(RootTransition::Register {
            id: root_id, ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights },
            rule: RootRule::Single { key: issuer.slot().key().clone() },
        }).unwrap();
        let monotonic = Arc::clone(effects.monotonic());
        let freshness = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        freshness.install(PoolRoots::new(cell.clone(), pool.clone(), roots, None), rtdb_effects::HeldSince::now(&monotonic));
        let authenticator = Authenticator::open(AuthConfig::Disabled, Arc::clone(&media.memory), Arc::clone(effects.monotonic()), None).await.unwrap();
        let chains = ChainAdmission::new(authenticator, Arc::new(Roots(freshness)));
        let proof = ConnectionProof::Keyed(connection_key);
        let principal = chains.admit(&chain, proof, ChainBearer::KeyOnly, now).await.unwrap();
        assert!(principal.user_id().is_none());
        let scoped_principal = chains.admit(&scoped, proof, ChainBearer::KeyOnly, now).await.unwrap();
        assert_eq!(scoped_principal.reader_scope("orders"), ScopeFilter::scoped(scope));

        let port = |access, proof, birth_key| {
            let attachment = Arc::new(HostedDatabase::new(Arc::clone(&handle), Arc::clone(&media.memory))
                .with_attachment_access(access).with_capability_scope(pool.to_string(), birth_key));
            let ReadConsistency::Bounded(read) = ReadConsistency::of(None, None, Some(0)) else { unreachable!() };
            let database = Reading::Replica { attachment, read, name: "orders".to_owned(), signed_cut: None };
            let call = Call::unbound(Arc::clone(&monotonic), Arc::clone(effects.wall()), Arc::clone(&principal),
                CancellationToken::new(), None).bind_read(database)?;
            Ok::<_, rtdb_value::error::Anomaly>(FeedPort::new(
                call, Some(chains.clone()), RequestOrigin { proof, ..Default::default() }, Some(pool.to_string()), None,
            ))
        };
        let restricted = |key_digest| AttachmentAccess::from_birth(cell.clone(), TenantAccess::Restricted {
            identities: TenantSelectors::try_from(std::collections::BTreeSet::from([
                TenantSelector::CapabilityKey { cell: cell.clone(), key_digest },
            ])).unwrap(), ceilings: Default::default(),
        });
        let interest = proto::InterestAuthority { capability_chain: chain.into(), writer_epoch: None };
        let granted = restricted(member.slot().key().digest());
        let opened = port(granted.clone(), proof, birth_key.clone()).unwrap();
        let admitted = opened.admit_authority(&interest).await.unwrap();
        assert_eq!(admitted.scope, ScopeFilter::Unrestricted);
        let scoped = proto::InterestAuthority { capability_chain: scoped.into(), writer_epoch: None };
        assert!(matches!(opened.admit_authority(&scoped).await, Err(Reason::Unsupported(unsupported))
            if unsupported.feature == rtdb_principal::ROW_VISIBILITY));
        for access in [
            AttachmentAccess::default(),
            AttachmentAccess::from_birth(cell.clone(), TenantAccess::Hidden),
            AttachmentAccess::from_birth(cell.clone(), TenantAccess::restricted(TenantSelectors::for_local(cell.clone(), "orders", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(), Default::default())),
            restricted(connection_key),
        ] {
            assert!(port(access, proof, birth_key.clone()).unwrap().admit_authority(&interest).await.is_err());
        }
        assert!(port(granted.clone(), ConnectionProof::Keyed([4; 32]), birth_key).unwrap().admit_authority(&interest).await.is_err());
        let wrong_birth = port(granted, proof, vec![1]).err().unwrap();
        assert_eq!(wrong_birth.code, rtdb_trust::errors::WORKLOAD_GRANT);
    }
}
