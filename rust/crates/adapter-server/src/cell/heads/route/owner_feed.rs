//! Owner-scoped live feeds over the installed owner's durable state.

use std::{future::pending, time::Duration};

use rtdb_adapter_api::typed::changes::keyed::KeyedRows;
use rtdb_auth::chain::ChainAdmission;
use rtdb_cell::head_access::{LiveOwner, OwnerArchive};
use rtdb_database::read_capture::CapturedHead;
use bijection_effects::{Monotonic, Tick, WallClock, WallTime};
use rtdb_auth::AnswerRelease;
use rtdb_trust::{authorization::{Authorized, DatabaseTarget}, trust_roots::AdmittedCapability};
use rtdb_grpc::origin::RequestOrigin;
use rtdb_auth::RightSet;
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant};
use rtdb_index_witness::witness::PlaceCensusHold;
use rtdb_typed::{
    changes::{WriterChangeCursor, lanes::Lane},
    interest::{IndexedSelection, Selection as Rows},
};
use rtdb_value::{coord::Version, timestamp::Timestamp};

use crate::protocol::lapse_step::micros_until_lapse;
use crate::protocol::principal::principal_pin_name;
use crate::protocol::{
    ChangeFeedPort, FeedPage, FeedRead, RowChangeResponse, SealedChangeResponse,
    decode::data::{DecodedOwnerScope, DecodedSealedChanges},
    interests::{Admission, InterestId, InterestIndex, WatchedWitness},
    pages::{TypedChangesRead, live_hold},
    change_feed::WitnessAdvances,
};

use super::{
    owner_feed_step::{
        CertifyStep, OwnerCaptureStep, OwnerInterestAuthAction, classify_owner_certify,
        owner_authority_unchanged, owner_feed_capture_step, owner_feed_scope_matches_table,
        owner_feed_table_admitted, owner_feed_target_version, owner_interest_auth_action,
        owner_page_has_lapsed, same_owner_authority, unauthorized_masked_as_unknown,
    },
    reach_step::{SeatReach, same_owner, seat_reach},
    sealed_changes::{archive_refusal, below_archive_floor, render_owner_page, sealed_error},
    *,
};

/// A passive feed port. The protocol driver owns the stream and decides when to read, wait or process a command.
pub struct OwnerFeedPort {
    heads: Arc<NodeHeads>,
    authority: OwnerAuthority,
    scope: DecodedOwnerScope,
    opening_seat: LiveOwner,
    local_pool: String,
    pin: Option<PlaceCensusHold>,
    chains: Option<ChainAdmission>,
    origin: RequestOrigin,
    opener: Arc<Principal>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct OwnerAuthority {
    binding: Binding,
    generation: rtdb_cell_records::records::RouteGeneration,
}

impl OwnerAuthority {
    fn database(&self) -> DatabaseId { DatabaseId::from(self.binding.database.uuid()) }

    fn name(&self) -> Reply<&str> { self.binding.name.as_deref().ok_or(Reason::Internal(Empty {})) }

    fn require_route_pool(&self, authorized_pool: &str) -> Reply<()> {
        if !in_pool(&self.binding.pool, authorized_pool) {
            return Err(Reason::Forbidden(Empty {}));
        }
        Ok(())
    }

    fn require_local_owner(&self, seat: &LiveOwner, local_pool: &str) -> Reply<()> {
        match seat_reach(in_pool(seat.pool.name.as_str(), local_pool), seat.installed_head.is_some()) {
            SeatReach::Here => Ok(()),
            SeatReach::Elsewhere => Err(self.moved(seat)),
            SeatReach::NotYet => Err(Reason::Unavailable(Empty {})),
        }
    }

    fn moved(&self, seat: &LiveOwner) -> Reason {
        Reason::Moved(proto::refusal::Moved { pool: seat.pool.name.to_string(), route_generation: self.generation.0 })
    }

    fn admit_reader(&self, principal: &Principal, owner_pool: &str, now: WallTime) -> Reply<rtdb_value::scope::ScopeFilter> {
        let scope = match principal.capability() {
            None => principal.authorize_scoped(self.name()?, Right::Read).map_err(|error| refusal(&error))?,
            // A Read is never birth-gated, so the binding's extensions do not enter this owner feed's admission.
            Some(capability) => self.reader_permit(capability, owner_pool, now)?.into_reader_scope(),
        };
        crate::protocol::change_feed::require_feed_visibility(&scope)?;
        Ok(scope)
    }

    /// Mints the release of one owner feed page under the reader's current authority, as [`Self::admit_reader`] admits it.
    fn release_reader(&self, renewed: Renewed<'_>, owner_pool: &str, sampled: Tick, now: WallTime) -> Reply<AnswerRelease> {
        let Some(capability) = renewed.capability() else {
            let read = renewed.principal().configured_read(self.name()?).map_err(|error| refusal(&error))?;
            crate::protocol::change_feed::require_feed_visibility(read.reader_scope())?;
            return Ok(read.into_answer_release());
        };
        let permit = self.reader_permit(capability, owner_pool, now)?;
        crate::protocol::change_feed::require_feed_visibility(permit.reader_scope())?;
        permit.into_answer_release(capability, sampled, now).map_err(|error| refusal(&error))
    }

    fn reader_permit(&self, capability: &AdmittedCapability, owner_pool: &str, now: WallTime) -> Reply<Authorized<DatabaseTarget>> {
        let home = rtdb_domain::names::PoolName::try_from(self.binding.pool.clone())
            .map_err(|_| Reason::Forbidden(Empty {}))?;
        if !capability.leaf().pool_ceiling.admits(&home) {
            return Err(Reason::Forbidden(Empty {}));
        }
        let birth_key = rtdb_log::feed_key::at_birth(&self.binding.feed_key, self.binding.database.uuid());
        capability.authorize_database(owner_pool, self.database().0, &birth_key,
            &rtdb_domain::tenant::ExplicitCeilings::NONE, RightSet::only(Right::Read), now)
            .map_err(|error| refusal(&error))
    }
}

pub struct OwnerFeedOpen<'a> {
    pub database: DatabaseId,
    pub name: Option<&'a str>,
    pub after: u64,
    pub scope: DecodedOwnerScope,
    pub pin_id: Option<u64>,
}

struct OwnerSnapshot {
    archive: OwnerArchive,
    seat: LiveOwner,
    head: CapturedHead,
}

impl NodeHeads {
    pub fn supports_owner_feeds(&self) -> bool {
        self.pool_watch.as_ref().is_some() && self.sealed_changes_reader.as_ref().is_some()
    }

    async fn owner_authority(&self, principal: &Principal, database: DatabaseId, name: Option<&str>) -> Reply<OwnerAuthority> {
        let (binding, generation) = self.access.owner_feed_binding(database.uuid(), principal.tenant_member(), name)
            .await.map_err(|error| refusal(&error))?
            // The same for an unknown id, for another name than the asked one and for an end.
            .map_err(|_| Reason::Forbidden(Empty {}))?;
        Ok(OwnerAuthority { binding, generation })
    }
}

impl OwnerSnapshot {
    async fn capture(
        heads: &NodeHeads, authority: &OwnerAuthority, local_pool: &str, scope: &DecodedOwnerScope, after: u64,
    ) -> Reply<Self> {
        let reader = heads.sealed_changes_reader.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let archive = heads.access.open_owner_feed_archive(reader, &authority.binding.pool, authority.binding.database)
            .await.map_err(sealed_error())?;
        let floor = archive.floor();
        if after < floor.position {
            return Err(below_archive_floor(archive.home(), authority.database(), after, floor));
        }
        let seat = archive.live_owner(&scope.cells).await.map_err(archive_refusal)?;
        authority.require_local_owner(&seat, local_pool)?;
        let head = archive.live_owner_head(&seat).await.map_err(archive_refusal)?;
        Ok(Self { archive, seat, head })
    }

    async fn named_pin(
        &self, heads: &NodeHeads, database: DatabaseId, name: &str, after: u64, bound: Option<&PlaceCensusHold>,
    ) -> Reply<PlaceCensusHold> {
        let witnessed = heads.access.feed_pin_witness(self.seat.pool.name.as_str(), self.seat.database)
            .await.map_err(|error| refusal(&error))?;
        live_hold(database, self.head.named_feed_hold(name, after, witnessed, bound))
    }

    fn selection(&self, scope: &DecodedOwnerScope) -> Reply<rtdb_history::certificate::Selection> {
        let oid = self.archive.home().state().snapshot().table_entry(&scope.table.table_ref())
            .ok_or(Reason::Unindexed(Empty {}))?.oid;
        Ok(rtdb_history::certificate::Selection { tables: vec![oid], windows: vec![scope.cells] })
    }
}

/// The refusal of a database that the caller may not read, which is the answer for an unknown id. A refused grant root says
/// nothing of the database.
fn as_unknown(refused: Reason) -> Reason {
    let (is_unauth, has_root) = match &refused {
        Reason::Unauthorized(u) => (true, u.root_id.is_some()),
        _ => (false, false),
    };
    if unauthorized_masked_as_unknown(is_unauth, has_root) {
        Reason::Forbidden(Empty {})
    } else {
        refused
    }
}

impl OwnerFeedPort {
    pub async fn open(
        heads: Arc<NodeHeads>, open: OwnerFeedOpen<'_>, authorized_pool: &str,
        opener: Arc<Principal>, origin: RequestOrigin, chains: Option<ChainAdmission>,
    ) -> Reply<Self> {
        let (port, _) = Self::open_archive(heads, open, authorized_pool, opener, origin, chains).await?;
        Ok(port)
    }

    async fn open_archive(
        heads: Arc<NodeHeads>, open: OwnerFeedOpen<'_>, authorized_pool: &str,
        opener: Arc<Principal>, origin: RequestOrigin, chains: Option<ChainAdmission>,
    ) -> Reply<(Self, OwnerSnapshot)> {
        let watch = heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let local_pool = watch.pool.clone();
        let monotonic = Arc::clone(&watch.monotonic);
        let wall = Arc::clone(&watch.wall);
        let authority = heads.owner_authority(&opener, open.database, open.name).await?;
        authority.require_route_pool(authorized_pool)?;
        authority.admit_reader(&opener, &local_pool, wall.now()).map_err(as_unknown)?;
        let OwnerFeedOpen { after, scope, .. } = open;
        let snapshot = OwnerSnapshot::capture(&heads, &authority, &local_pool, &scope, after).await?;
        snapshot.selection(&scope)?;
        if !same_owner(scope.hint, snapshot.seat.ordinal, true) {
            return Err(authority.moved(&snapshot.seat));
        }
        let pin = if let Some(id) = open.pin_id {
            let name = principal_pin_name(&opener, id);
            Some(snapshot.named_pin(&heads, open.database, &name, after, None).await?)
        } else {
            None
        };
        let port = Self { heads, authority, scope, opening_seat: snapshot.seat, local_pool, pin, chains, origin, opener, monotonic, wall };
        let checked = port.check_snapshot(after, &port.opening_seat).await?;
        Ok((port, checked))
    }

    pub async fn sealed(
        heads: Arc<NodeHeads>, decoded: DecodedSealedChanges, scope: DecodedOwnerScope,
        authorized_pool: &str, opener: Arc<Principal>, origin: RequestOrigin,
    ) -> Reply<(Cleared<SealedChangeResponse>, InterestIndex, AnswerRelease)> {
        let request = decoded.range;
        let (port, _) = Self::open_archive(heads, OwnerFeedOpen {
            database: request.database, name: None, after: request.after, scope, pin_id: request.pin_id,
        }, authorized_pool, Arc::clone(&opener), origin, None).await?;
        let labels = port.check_interest(&opener).await?;
        let (interests, _) = decoded.interests.admit(labels);
        let matches = {
            let mut tables = interests.tables();
            let first = tables.next();
            let single = first.is_some() && tables.next().is_none();
            owner_feed_scope_matches_table(single, first == Some(&port.scope.table))
        };
        if !matches {
            return Err(invalid_owner_feed());
        }
        let snapshot = port.capture_for_time(request.after, request.through, false).await?;
        let target = owner_feed_target_version(request.through.is_some(), request.through.unwrap_or(0));
        let certificate = snapshot.archive.certify(
            Version(request.after), Version(target), &snapshot.selection(&port.scope)?,
            Some(snapshot.seat.ordinal), false,
        ).await.map_err(archive_refusal)?;
        let page = render_owner_page(&snapshot.archive, certificate, request.database, &port.scope, TypedChangesRead {
            interests: &interests, after: request.after, through: request.through, limit_groups: request.limit_groups,
            after_event: None, event_pages: None, holds_nothing_at: None,
        }, Some((&snapshot.seat, &snapshot.head))).await?;
        let release = port.release_interest(&opener).await?;
        let page = snapshot.archive.clear_family(&decoded.work, SealedChangeResponse::Rows(page)).await.map_err(|error| refusal(&error))?;
        port.check_snapshot(request.after, &snapshot.seat).await?;
        Ok((page, interests, release))
    }

    async fn capture_for_time(&self, after: u64, through: Option<u64>, partial: bool) -> Reply<OwnerSnapshot> {
        let snapshot = self.capture(after).await?;
        let target = owner_feed_target_version(through.is_some(), through.unwrap_or(0));
        if !partial
            && self.heads.access.advance_idle_owner_time(
                &self.local_pool, &snapshot.archive, Version(after), Version(target),
            ).await.map_err(archive_refusal)?
        {
            return self.capture(after).await;
        }
        Ok(snapshot)
    }

    async fn capture(&self, after: u64) -> Reply<OwnerSnapshot> {
        self.require_current_route().await?;
        let snapshot = OwnerSnapshot::capture(&self.heads, &self.authority, &self.local_pool, &self.scope, after).await?;
        let same = same_owner(Some(self.opening_seat.ordinal), snapshot.seat.ordinal, snapshot.seat.database == self.opening_seat.database);
        match owner_feed_capture_step(same, self.pin.is_some()) {
            OwnerCaptureStep::Moved => return Err(self.authority.moved(&snapshot.seat)),
            OwnerCaptureStep::VerifyPin => {
                if let Some(expected) = &self.pin {
                    snapshot.named_pin(&self.heads, self.authority.database(), &expected.name, after, Some(expected)).await?;
                }
            }
            OwnerCaptureStep::Ready => {}
        }
        Ok(snapshot)
    }

    async fn check_snapshot(&self, after: u64, read_seat: &LiveOwner) -> Reply<OwnerSnapshot> {
        let current = self.capture(after).await?;
        if current.seat != *read_seat {
            return Err(Reason::Unavailable(Empty {}));
        }
        self.require_current_route().await?;
        Ok(current)
    }


    async fn require_current_route(&self) -> Reply<()> {
        let route = self.heads.owner_authority(&self.opener, self.authority.database(), Some(self.authority.name()?)).await?;
        if !owner_authority_unchanged(route.binding == self.authority.binding, route.generation == self.authority.generation) {
            return Err(Reason::Forbidden(Empty {}));
        }
        Ok(())
    }

    async fn check_interest(&self, principal: &Principal) -> Reply<rtdb_value::scope::ScopeFilter> {
        let binding = self.current_binding(principal).await?;
        binding.admit_reader(principal, &self.local_pool, self.wall.now())
    }

    /// Checks the interest's authority after the snapshot a page answers from, and mints the release of that page.
    async fn release_interest(&self, principal: &Principal) -> Reply<AnswerRelease> {
        let binding = self.current_binding(principal).await?;
        let renewed = Renewed::once(principal, self.wall.now()).await.map_err(|error| refusal(&error))?;
        binding.release_reader(renewed, &self.local_pool, self.monotonic.now(), self.wall.now())
    }

    async fn current_binding(&self, principal: &Principal) -> Reply<OwnerAuthority> {
        let now = self.wall.now();
        principal.revalidate(Timestamp(now.as_micros())).await.map_err(|error| refusal(&error))?;
        let binding = self.heads.owner_authority(principal, self.authority.database(), Some(self.authority.name()?)).await?;
        if !owner_authority_unchanged(binding.binding == self.authority.binding, binding.generation == self.authority.generation) {
            return Err(Reason::Forbidden(Empty {}));
        }
        Ok(binding)
    }

    async fn read_page(
        &self, read: FeedRead<'_, Arc<Principal>>, snapshot: &OwnerSnapshot,
    ) -> Reply<OwnerPage> {
        let target = Version(owner_feed_target_version(read.open.through.is_some(), read.open.through.unwrap_or(0)));
        let certificate = snapshot.archive.certify(
            Version(read.after), target, &snapshot.selection(&self.scope)?, Some(snapshot.seat.ordinal),
            read.after_event.is_some(),
        ).await;
        let needs_cert = matches!(&certificate, Err(error) if rtdb_database::errors::needs_cut_certificate(error));
        let certificate = match (classify_owner_certify(certificate.is_ok(), needs_cert), certificate) {
            (CertifyStep::Certified, Ok(certificate)) => certificate,
            (CertifyStep::Waiting, _) => return Ok(OwnerPage::Waiting),
            (CertifyStep::Refused, Err(error)) | (CertifyStep::Certified, Err(error)) => return Err(archive_refusal(error)),
            (CertifyStep::Refused, Ok(certificate)) => certificate,
        };
        render_owner_page(&snapshot.archive, certificate, self.authority.database(), &self.scope, TypedChangesRead {
            interests: read.interests, after: read.after, through: read.open.through, limit_groups: read.open.limit_groups,
            after_event: read.after_event, event_pages: read.open.event_limits, holds_nothing_at: None,
        }, Some((&snapshot.seat, &snapshot.head))).await
            .map(OwnerPage::Read)
    }
}

/// An owner feed page read before its interests' authorities release it.
enum OwnerPage {
    Read(RowChangeResponse),
    Waiting,
}

async fn owner_interest_principal(
    authority: &proto::InterestAuthority, opener: &Arc<Principal>, chains: Option<&ChainAdmission>,
    origin: &RequestOrigin, now: WallTime,
) -> Reply<Arc<Principal>> {
    let chain = authority.capability_chain.as_ref();
    match owner_interest_auth_action(authority.writer_epoch.is_some(), chain.is_empty(), opener.is_capability()) {
        OwnerInterestAuthAction::RejectWriterEpoch => Err(invalid_owner_feed()),
        OwnerInterestAuthAction::RejectCapabilityWithoutChain => Err(Reason::Unauthorized(Default::default())),
        OwnerInterestAuthAction::ReuseOpener => Ok(Arc::clone(opener)),
        OwnerInterestAuthAction::VerifyChain => {
            let chains = chains.ok_or(Reason::Unauthorized(Default::default()))?;
            chains.subscription(chain, origin.proof, opener, now).await.map_err(|error| refusal(&error))
        }
    }
}

fn invalid_owner_feed() -> Reason { Reason::InvalidRequest(Default::default()) }

#[async_trait::async_trait]
impl ChangeFeedPort for OwnerFeedPort {
    type Authority = Arc<Principal>;

    fn monotonic(&self) -> Arc<dyn Monotonic> { Arc::clone(&self.monotonic) }


    fn cursor_account(&self, _account: &rtdb_adapter_api::typed::FeedPinAccount) -> std::result::Result<rtdb_history::history_pin::PinAccount, proto::refusal::Reason> {
        Err(invalid_owner_feed())
    }

    async fn update_cursor_pin(&self, _: u64, _: CursorPinCommand) -> Reply<CursorPinGrant> {
        Err(invalid_owner_feed())
    }

    async fn admit_authority(&self, credential: &proto::InterestAuthority) -> Reply<Admission<Self::Authority>> {
        let principal = owner_interest_principal(credential, &self.opener, self.chains.as_ref(), &self.origin, self.wall.now()).await?;
        let scope = self.check_interest(&principal).await?;
        let lapses_at = principal.capability().map(|capability| capability.expires_at());
        Ok(Admission { authority: principal, scope, lapses_at })
    }

    fn same_authority(&self, previous: &Self::Authority, next: &Self::Authority) -> bool {
        same_owner_authority(
            previous.user_id() == next.user_id(),
            previous.receipt_namespace() == next.receipt_namespace(),
        )
    }

    async fn admit(&self, admission: &Admission<Self::Authority>, selection: &Rows) -> Reply<()> {
        if !owner_feed_table_admitted(selection.table == self.scope.table, true) {
            return Err(invalid_owner_feed());
        }
        self.check_interest(&admission.authority).await?;
        Ok(())
    }

    async fn admit_keyed(
        &self, _: &Admission<Self::Authority>, _: &KeyedRows, _: WriterChangeCursor,
    ) -> Reply<Lane<WriterChangeCursor>> {
        Err(invalid_owner_feed())
    }

    async fn admit_witness(
        &self, _: &Admission<Self::Authority>, _: &[u8], _: bool, _: &rtdb_typed::read::ReadReport,
    ) -> Reply<WatchedWitness> {
        Err(invalid_owner_feed())
    }

    async fn admit_indexed_selection(
        &self, _: &Admission<Self::Authority>, _: IndexedSelection, _: u64, _: bool, _: &mut rtdb_budget::memory::MemoryReservation,
        _: &rtdb_typed::read::ReadReport,
    ) -> Reply<WatchedWitness> {
        Err(invalid_owner_feed())
    }

    async fn admit_held_witness(
        &self, _: &Admission<Self::Authority>, _: &[u8], _: Option<&[u8]>, _: bool, _: &mut rtdb_budget::memory::MemoryReservation,
        _: &rtdb_typed::read::ReadReport,
    ) -> Reply<WatchedWitness> {
        Err(invalid_owner_feed())
    }

    async fn page(&self, read: FeedRead<'_, Self::Authority>) -> Reply<FeedPage> {
        let lapsed = read.interests.authorities_lapsed(|principal| async move { self.check_interest(principal).await.map(|_| ()) }).await;
        if owner_page_has_lapsed(lapsed.len()) { return Ok(FeedPage::AuthorityLapsed(lapsed)); }
        let snapshot = self.capture_for_time(read.after, read.open.through, read.after_event.is_some()).await?;
        let page = self.read_page(read, &snapshot).await;
        let release = match read.interests.authorities_released(|principal| self.release_interest(principal)).await {
            Ok(Some(release)) => release,
            Ok(None) => return Err(Reason::Unauthorized(Default::default())),
            Err(lapsed) => return Ok(FeedPage::AuthorityLapsed(lapsed)),
        };
        let page = snapshot.archive.clear_family(&read.open.work, page).await.map_err(|error| refusal(&error))?;
        self.check_snapshot(read.after, &snapshot.seat).await?;
        let (page, closure) = page.split();
        Ok(match page? {
            OwnerPage::Read(page) => FeedPage::Read(closure.over(page), WitnessAdvances::default(), release),
            OwnerPage::Waiting => FeedPage::Waiting,
        })
    }

    async fn advanced(&self, _: FeedRead<'_, Self::Authority>, _: Option<u64>) -> Reply<()> {
        self.monotonic.sleep(Duration::from_millis(100)).await;
        Ok(())
    }

    async fn lapse(&self, at: WallTime) {
        let wait = micros_until_lapse(at.as_micros(), self.wall.now().as_micros());
        self.monotonic.sleep(Duration::from_micros(wait)).await;
    }

    async fn floor_raised(&self, _: u64) -> Reply<u64> { pending().await }

    async fn applied_head(&self) -> Reply<u64> { Err(invalid_owner_feed()) }

    async fn floors(&self) -> Reply<Option<proto::RestorableFloors>> { Ok(None) }

    async fn floors_for(&self, _: &mut proto::RestorableFloors, _: &InterestIndex<Self::Authority>) -> Option<(Vec<InterestId>, AnswerRelease)> { None }

    async fn retained_floor(&self) -> Reply<Option<proto::RetainedFloor>> { Ok(None) }

    async fn retained_floor_advanced(&self, _: u64) -> Reply<proto::RetainedFloor> { pending().await }

    async fn retained_floor_for(
        &self, _: &mut proto::RetainedFloor, _: &InterestIndex<Self::Authority>, _: Option<InterestId>,
    ) -> Option<(Vec<InterestId>, AnswerRelease)> { None }
}

#[cfg(test)]
mod tests {
    use rtdb_auth::{AuthConfig, Authenticator, ChainBearer, Coverage};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_crypto::{ConnectionProof, signed::Signed};
    use rtdb_trust::{
        capability::{Chain, LabelCoverage, Leaf, PoolRoots, PoolSigner, RootCeiling, RootRef, RootRule, RootSet, RootTransition, RootVersions},
        trust_roots::TrustRootFreshness,
    };
    use rtdb_domain::names::{CellName, PoolName, RootId};

    use super::*;

    const KEY: [u8; 32] = [7; 32];

    fn pool(name: &str) -> PoolName { name.to_owned().try_into().unwrap() }

    fn home() -> OwnerAuthority {
        OwnerAuthority {
            binding: Binding { database: AdmittedDatabase::unasked(uuid::Uuid::from_u128(1)), name: Some("orders".into()), pool: "home".into(), feed_key: vec![] },
            generation: rtdb_cell_records::records::RouteGeneration(3),
        }
    }

    fn chain_for(coverage: Coverage, key: [u8; 32], expires_at: Timestamp) -> Chain {
        let operator = PoolSigner::new(1, &[19; 32]);
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let root = RootRef::Operator(RootId::try_from("operator".to_owned()).unwrap());
        let leaf = Leaf {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: cell.clone(), root: root.clone(), root_version: 1, parent_digest: [0; 32], subject_key: key,
            coverage, rights: RightSet::only(Right::Read).with(Right::ReadProtected), expires_at, access: None,
        };
        Chain::single_leaf(cell, root, 1, Signed::sign(&leaf, &operator).unwrap()).unwrap()
    }

    fn coverage(database: uuid::Uuid) -> Coverage {
        Coverage::Database { id: *database.as_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], database), labels: LabelCoverage::All }
    }

    fn roots(pool: PoolName, signer: &PoolSigner) -> Arc<TrustRootFreshness> {
        let operator = PoolSigner::new(1, &[19; 32]);
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let roots = RootSet::genesis().apply(RootTransition::Register {
            id: RootId::try_from("operator".to_owned()).unwrap(),
            ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::only(Right::Read).with(Right::ReadProtected) },
            rule: RootRule::Single { key: operator.slot().key().clone() },
        }).unwrap();
        let monotonic = rtdb_effects::system::monotonic();
        let started = rtdb_effects::HeldSince::now(&monotonic);
        let freshness = Arc::new(TrustRootFreshness::new(monotonic));
        freshness.install(PoolRoots::new(cell, pool, roots, Some(signer.slot())), started);
        freshness
    }

    async fn authenticator() -> Arc<Authenticator> {
        Authenticator::open(AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None)
            .await.unwrap()
    }

    struct ChainRoots(Arc<TrustRootFreshness>);

    impl std::fmt::Debug for ChainRoots {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.debug_struct("ChainRoots").finish_non_exhaustive()
        }
    }

    #[async_trait::async_trait]
    impl TrustRootLookup for ChainRoots {
        async fn roots_for(&self, _: &str, _: RootVersions) -> Result<Arc<TrustRootFreshness>> {
            Ok(Arc::clone(&self.0))
        }

        fn configured_position(&self, _: &str, digest: &[u8; 32]) -> Result<rtdb_domain::admission::AuthorityPosition> {
            self.0.observed()?.configured_position(digest)
        }
    }

    #[tokio::test]
    async fn an_owner_feed_refuses_a_configured_reader_with_restricted_labels() {
        let labels = rtdb_value::scope::ScopeGrant { read: [b"team".to_vec()].into(), ..Default::default() };
        let grant = rtdb_auth::PolicyGrant::scoped(RightSet::only(Right::Read).with(Right::ReadProtected), labels);
        let auth = Authenticator::open(
            AuthConfig::UserList {
                users: [("reader".into(), rtdb_auth::LocalAccount::new(rtdb_auth::PasswordHash::bcrypt("secret").unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
                rules: vec![rtdb_auth::MethodRule::any(rtdb_auth::Method::Password)],
                grants: [("reader".into(), [("orders".into(), grant)].into())].into(),
            },
            MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let principal = auth.verify_password("reader", "secret").await.unwrap();
        assert!(matches!(home().admit_reader(&principal, "home", WallTime::from_micros(1)),
            Err(Reason::Unsupported(unsupported)) if unsupported.feature == rtdb_principal::ROW_VISIBILITY));
    }

    #[tokio::test(start_paused = true)]
    async fn a_routed_owner_feed_requires_the_route_register_pool_and_an_owner_seated_here() {
        let authority = home();
        let mut moved_home = authority.clone();
        moved_home.binding.pool = "third".into();
        assert!(matches!(moved_home.require_route_pool("home"), Err(Reason::Forbidden(_))));
        authority.require_route_pool("home").unwrap();

        let owner_db = uuid::Uuid::from_u128(2);
        let mut seat = LiveOwner {
            ordinal: 0, database: owner_db,
            pool: rtdb_log::memory::named("cell", "third").pool, installed_head: Some(5),
        };
        assert_eq!(authority.require_local_owner(&seat, "owner"), Err(Reason::Moved(proto::refusal::Moved {
            pool: "third".into(), route_generation: 3,
        })));
        seat.pool = rtdb_log::memory::named("cell", "owner").pool;
        authority.require_local_owner(&seat, "owner").unwrap();
        seat.installed_head = None;
        assert!(matches!(authority.require_local_owner(&seat, "owner"), Err(Reason::Unavailable(_))));

        let auth = authenticator().await;
        let roots = roots(pool("owner"), &PoolSigner::new(1, &[5; 32]));
        let now = WallTime::from_micros(1);
        let admit = |coverage| auth.admit_capability_chain(&chain_for(coverage, KEY, Timestamp(20)).encode_cbor(),
            ConnectionProof::Keyed(KEY), ChainBearer::KeyOnly, &roots, now).unwrap();
        authority.admit_reader(&admit(coverage(authority.binding.database.uuid())), "owner", now).unwrap();
        assert!(authority.admit_reader(&admit(coverage(authority.binding.database.uuid())), "third", now).is_err());
        assert!(authority.admit_reader(&admit(coverage(owner_db)), "owner", now).is_err());
        let wrong_birth = Coverage::Database { id: authority.database().0, birth_key: vec![0], labels: LabelCoverage::All };
        assert!(authority.admit_reader(&admit(wrong_birth), "owner", now).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn an_owner_feed_answers_an_uncovered_database_as_an_unknown_one() {
        let auth = authenticator().await;
        let authority = home();
        let roots = roots(pool("owner"), &PoolSigner::new(1, &[5; 32]));
        let now = WallTime::from_micros(1);
        let elsewhere = auth.admit_capability_chain(
            &chain_for(coverage(uuid::Uuid::from_u128(77)), KEY, Timestamp(20)).encode_cbor(),
            ConnectionProof::Keyed(KEY), ChainBearer::KeyOnly, &roots, now,
        ).unwrap();
        let refused = authority.admit_reader(&elsewhere, "owner", now).err().unwrap();
        // `NodeHeads::owner_authority` answers this for an id that no database has.
        assert_eq!(as_unknown(refused), Reason::Forbidden(Empty {}));
        let root = Reason::Unauthorized(proto::refusal::Unauthorized { root_id: Some("operator".into()), ..Default::default() });
        assert_eq!(as_unknown(root.clone()), root);
    }

    #[tokio::test(start_paused = true)]
    async fn an_owner_seat_derives_the_same_principal_and_pin_name_as_home() {
        let auth = authenticator().await;
        let authority = home();
        let home_signer = PoolSigner::new(1, &[5; 32]);
        let home_roots = roots(pool("home"), &home_signer);
        let owner_roots = roots(pool("owner"), &PoolSigner::new(1, &[6; 32]));
        let proof = ConnectionProof::Keyed(KEY);
        let now = WallTime::from_micros(1);
        let raw = chain_for(coverage(authority.binding.database.uuid()), KEY, Timestamp(20)).encode_cbor();
        let at_home = auth.admit_capability_chain(&raw, proof, ChainBearer::KeyOnly, &home_roots, now).unwrap();
        let at_owner = auth.admit_capability_chain(&raw, proof, ChainBearer::KeyOnly, &owner_roots, now).unwrap();
        assert_eq!(at_home.receipt_namespace(), at_owner.receipt_namespace());
        assert_eq!(principal_pin_name(&at_home, 9), principal_pin_name(&at_owner, 9));
        let local = home_signer.issue(&CellName::try_from("cell".to_owned()).unwrap(), &pool("home"),
            authority.database().0, rtdb_log::feed_key::at_birth(&[], authority.binding.database.uuid()), KEY, Timestamp(1)).unwrap().encode_cbor();
        assert!(auth.admit_capability_chain(&local, proof, ChainBearer::KeyOnly, &home_roots, now).is_ok());
        assert!(auth.admit_capability_chain(&local, proof, ChainBearer::KeyOnly, &owner_roots, now).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn an_owner_scoped_interest_is_admitted_against_the_routed_key_only() {
        use proto::interest::Target;
        use crate::protocol::interests::{admission_step::{FeedForm, registers}, interest_kind};

        let form = FeedForm { of_owner: true, holds_nothing: false, positioned: true };
        let auth = authenticator().await;
        let owner_roots = roots(pool("owner"), &PoolSigner::new(1, &[6; 32]));
        let origin = RequestOrigin {
            proof: ConnectionProof::Keyed(KEY), authorized_pool: Some(pool("home")), ..Default::default()
        };
        let now = WallTime::from_micros(1);
        let expires_at = Timestamp(20);
        let wire = |key| proto::InterestAuthority {
            capability_chain: chain_for(Coverage::Cell, key, expires_at).encode_cbor().into(),
            writer_epoch: None,
        };
        let opener = auth.admit_capability_chain(&wire(KEY).capability_chain, origin.proof,
            ChainBearer::KeyOnly, &owner_roots, now).unwrap();
        let chains = ChainAdmission::new(auth, Arc::new(ChainRoots(owner_roots)));
        let admitted = owner_interest_principal(&wire(KEY), &opener, Some(&chains), &origin, now).await.unwrap();
        assert!(owner_interest_principal(&wire([8; 32]), &opener, Some(&chains), &origin, now).await.is_err());
        let epoch = proto::InterestAuthority { writer_epoch: Some(4), ..wire(KEY) };
        assert!(matches!(owner_interest_principal(&epoch, &opener, Some(&chains), &origin, now).await,
            Err(Reason::InvalidRequest(_))));
        for target in [
            Target::Witnessed(Bytes::new()), Target::HeldAnswer(Bytes::new()),
            Target::HeldAnswerWithRecipe(Default::default()), Target::KeyedRows(Default::default()),
        ] {
            assert!(!registers(form, interest_kind(Some(&target)), false));
        }
        assert!(registers(form, interest_kind(Some(&Target::Selection(Default::default()))), false));
        assert!(registers(form, interest_kind(Some(&Target::LatestRows(Default::default()))), false));

        let mut interests = InterestIndex::default();
        assert!(interests.register_authority(1, Admission {
            scope: admitted.reader_scope("orders"), lapses_at: Some(WallTime::from_micros(expires_at.0)), authority: admitted,
        }, None));
        interests.register(1, Rows {
            table: rtdb_typed::model::TableName::new("app", "rows").unwrap(), places: [b"orders".to_vec()].into(),
            families: Default::default(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Ids,
        }, 1, None).unwrap();
        assert!(interests.lapsed(WallTime::from_micros(expires_at.0 - 1)).is_empty());
        assert_eq!(interests.lapsed(WallTime::from_micros(expires_at.0)), [1]);
    }
}
