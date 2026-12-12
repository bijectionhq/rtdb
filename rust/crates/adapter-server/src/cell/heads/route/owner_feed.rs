//! Owner-scoped live feeds over the installed owner's durable state.

use std::{future::pending, time::Duration};

use rtdb_adapter_api::typed::changes::keyed::KeyedRows;
use rtdb_auth::chain::ChainAdmission;
use rtdb_cell::head_access::{LiveOwner, OwnerArchive};
use rtdb_database::read_capture::CapturedHead;
use rtdb_effects::{Monotonic, WallClock, WallTime};
use rtdb_format::log_record::shard::ShardId;
use rtdb_grpc::origin::RequestOrigin;
use rtdb_auth::RightSet;
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant};
use rtdb_index::witness::{PlaceCensusHold, WitnessEvidence};
use rtdb_shard::HomeRegistration;
use rtdb_trust::capability::RootRef;
use rtdb_typed::{
    changes::{WriterChangeCursor, lanes::Lane},
    filter::WitnessSelection,
    interest::{IndexedSelection, Selection as Rows, WitnessInterest},
    summary_witness::SummaryWitness,
};
use rtdb_value::{coord::Version, timestamp::Timestamp};

use crate::{
    data::{adapter::principal_pin_name, decode::{DecodedOwnerScope, DecodedSealedChanges}},
    protocol::{
        ChangeFeedPort, FeedPage, FeedRead, SealedChangeResponse, database::to_wire,
        interests::{Admission, InterestId, InterestIndex},
        pages::{TypedChangesRead, cursor_expired, feed_pin_refusal, feed_pin_replaced},
        verbs::WitnessAdvances,
    },
};

use super::{sealed_changes::{archive_refusal, render_owner_page, sealed_error}, *};

/// A passive feed port. The protocol driver owns the stream and decides when to read, wait or process a command.
pub(crate) struct OwnerFeedPort {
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
    registration: tokio::sync::OnceCell<HomeRegistration>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct OwnerAuthority {
    binding: Binding,
    generation: rtdb_cell::records::RouteGeneration,
}

impl OwnerAuthority {
    fn database(&self) -> DatabaseId { DatabaseId::from(self.binding.database) }

    fn name(&self) -> &str { self.binding.name.as_deref().expect("an owner feed has a published name") }

    fn require_route_pool(&self, authorized_pool: &str) -> Reply<()> {
        if self.binding.pool != authorized_pool {
            return Err(Reason::Forbidden(Empty {}));
        }
        Ok(())
    }

    fn require_local_owner(&self, seat: &LiveOwner, local_pool: &str) -> Reply<()> {
        if seat.pool.as_str() != local_pool {
            return Err(self.moved(seat));
        }
        if seat.installed_head.is_none() {
            return Err(Reason::Unavailable(Empty {}));
        }
        Ok(())
    }

    fn moved(&self, seat: &LiveOwner) -> Reason {
        Reason::Moved(proto::refusal::Moved { pool: seat.pool.to_string(), route_generation: self.generation.0 })
    }

    fn admit_reader(&self, principal: &Principal, now: WallTime) -> Reply<()> {
        let Some(capability) = principal.capability() else {
            return principal.authorize_right(self.name(), Right::Read).map_err(|error| refusal(&error));
        };
        // A cell root carries the same authority at Home and at the owner; the owner's own signer cannot authorize Home.
        if matches!(capability.root(), RootRef::PoolSigner { pool } if pool.as_str() != self.binding.pool) {
            return Err(Reason::Forbidden(Empty {}));
        }
        let birth_key = rtdb_log::feed_key::at_birth(&self.binding.feed_key, self.binding.database);
        let target = AccessTarget::Database {
            id: self.database().0, birth_key: &birth_key, labels: capability.label_coverage(),
        };
        principal.authorize_capability(target, RightSet::only(Right::Read), now)
            .map(|_| ()).map_err(|error| refusal(&error))
    }
}

pub(crate) struct OwnerFeedOpen<'a> {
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
    pub(crate) fn supports_owner_feeds(&self) -> bool {
        self.pool_watch.get().is_some() && self.sealed_changes_reader.get().is_some()
    }

    pub fn attach_owner_feed_home(&self, home: Arc<dyn rtdb_cell::pool_reads::FollowerHome>) {
        let _ = self.owner_feed_home.set(home);
    }

    async fn owner_authority(&self, principal: &Principal, database: DatabaseId, name: Option<&str>) -> Reply<OwnerAuthority> {
        let (binding, generation) = self.access.owner_feed_binding(database.uuid(), principal.user_id(), name)
            .await.map_err(|error| refusal(&error))?
            .map_err(|failure| match failure {
                BindingRefusal::Gone(_) => Reason::Forbidden(Empty {}),
                BindingRefusal::Unauthorized => Reason::Unauthorized(Default::default()),
            })?;
        Ok(OwnerAuthority { binding, generation })
    }
}

impl OwnerSnapshot {
    async fn capture(
        heads: &NodeHeads, authority: &OwnerAuthority, local_pool: &str, scope: &DecodedOwnerScope, after: u64,
    ) -> Reply<Self> {
        let reader = heads.sealed_changes_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        let archive = heads.access.open_owner_feed_archive(reader, &authority.binding.pool, authority.binding.database)
            .await.map_err(sealed_error)?;
        let floor = archive.floor();
        if after < floor.position {
            return Err(cursor_expired(proto::Cut {
                database_id: to_wire(authority.database()), position: floor.position, time_micros: floor.time_micros,
            }, None));
        }
        let seat = archive.live_owner(Version(after), &scope.cells).await.map_err(archive_refusal)?;
        authority.require_local_owner(&seat, local_pool)?;
        let head = archive.live_owner_head(&seat).await.map_err(archive_refusal)?;
        Ok(Self { archive, seat, head })
    }

    async fn named_pin(
        &self, heads: &NodeHeads, database: DatabaseId, name: &str, after: u64,
    ) -> Reply<PlaceCensusHold> {
        let witnessed = heads.access.feed_pin_witness(self.seat.pool.as_str(), self.seat.database)
            .await.map_err(|error| refusal(&error))?;
        self.head.named_feed_hold(name, after, witnessed).map_err(|error| feed_pin_refusal(database, &error))
    }

    fn selection(&self, scope: &DecodedOwnerScope) -> Reply<rtdb_history::certificate::Selection> {
        let oid = self.archive.home().state().snapshot().table_entry(&scope.table.table_ref())
            .ok_or(Reason::Unindexed(Empty {}))?.oid;
        Ok(rtdb_history::certificate::Selection { tables: vec![oid], windows: vec![scope.cells] })
    }
}

impl OwnerFeedPort {
    pub(crate) async fn open(
        heads: Arc<NodeHeads>, open: OwnerFeedOpen<'_>, authorized_pool: &str,
        opener: Arc<Principal>, origin: RequestOrigin, chains: Option<ChainAdmission>,
    ) -> Reply<Self> {
        let watch = heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        let local_pool = watch.pool.clone();
        let monotonic = Arc::clone(&watch.monotonic);
        let wall = Arc::clone(&watch.wall);
        let authority = heads.owner_authority(&opener, open.database, open.name).await?;
        authority.require_route_pool(authorized_pool)?;
        authority.admit_reader(&opener, wall.now())?;
        let OwnerFeedOpen { after, scope, .. } = open;
        let snapshot = OwnerSnapshot::capture(&heads, &authority, &local_pool, &scope, after).await?;
        snapshot.selection(&scope)?;
        if scope.hint.is_some_and(|hint| hint != snapshot.seat.shard) {
            return Err(authority.moved(&snapshot.seat));
        }
        let pin = if let Some(id) = open.pin_id {
            let name = principal_pin_name(&opener, id);
            Some(snapshot.named_pin(&heads, open.database, &name, after).await?)
        } else {
            None
        };
        let port = Self { heads, authority, scope, opening_seat: snapshot.seat, local_pool, pin, chains, origin, opener, monotonic, wall,
            registration: Default::default() };
        port.check_snapshot(after, &port.opening_seat).await?;
        Ok(port)
    }

    pub(crate) async fn sealed(
        heads: Arc<NodeHeads>, decoded: DecodedSealedChanges, scope: DecodedOwnerScope,
        authorized_pool: &str, opener: Arc<Principal>, origin: RequestOrigin,
    ) -> Reply<(SealedChangeResponse, InterestIndex)> {
        let request = decoded.range;
        let port = Self::open(heads, OwnerFeedOpen {
            database: request.database, name: None, after: request.after, scope, pin_id: request.pin_id,
        }, authorized_pool, Arc::clone(&opener), origin, None).await?;
        let labels = opener.reader_scope(port.authority.name());
        let (interests, _) = decoded.interests.admit(labels.clone());
        if !interests.tables().eq(std::iter::once(&port.scope.table)) {
            return Err(invalid_owner_feed());
        }
        if labels != rtdb_value::labels::ReaderScope::Unrestricted && interests.any_every_place() {
            return Err(Reason::Unauthorized(Default::default()));
        }
        let snapshot = port.capture_for_time(request.after, request.through, false).await?;
        let certificate = snapshot.archive.certify(
            Version(request.after), Version(request.through.unwrap_or(u64::MAX)), &snapshot.selection(&port.scope)?,
            Some(snapshot.seat.shard), port.scope.tenancy, false,
        ).await.map_err(archive_refusal)?;
        let page = render_owner_page(&snapshot.archive, certificate, request.database, &port.scope, TypedChangesRead {
            interests: &interests, after: request.after, through: request.through, limit_groups: request.limit_groups,
            after_event: None, event_pages: None,
        }, Some((&snapshot.seat, &snapshot.head))).await?;
        port.check_interest(&opener).await?;
        snapshot.archive.check_family_closure().await.map_err(|error| refusal(&error))?;
        port.check_snapshot(request.after, &snapshot.seat).await?;
        Ok((SealedChangeResponse::Rows(page), interests))
    }

    async fn capture_for_time(&self, after: u64, through: Option<u64>, partial: bool) -> Reply<OwnerSnapshot> {
        let snapshot = self.capture(after).await?;
        if !partial && self.scope.tenancy.is_none() && snapshot.seat.shard == ShardId::HOME
            && self.heads.access.advance_idle_owner_time(
                &self.local_pool, &snapshot.archive, Version(after), Version(through.unwrap_or(u64::MAX)),
            ).await.map_err(archive_refusal)?
        {
            return self.capture(after).await;
        }
        Ok(snapshot)
    }

    async fn capture(&self, after: u64) -> Reply<OwnerSnapshot> {
        self.require_current_route().await?;
        let snapshot = OwnerSnapshot::capture(&self.heads, &self.authority, &self.local_pool, &self.scope, after).await?;
        if snapshot.seat.shard != self.opening_seat.shard || snapshot.seat.database != self.opening_seat.database {
            return Err(self.authority.moved(&snapshot.seat));
        }
        if let Some(expected) = &self.pin {
            let held = snapshot.named_pin(&self.heads, self.authority.database(), &expected.name, after).await?;
            if held != *expected {
                return Err(feed_pin_replaced(self.authority.database(), expected.from.0));
            }
        }
        Ok(snapshot)
    }

    async fn check_snapshot(&self, after: u64, read_seat: &LiveOwner) -> Reply<()> {
        let current = self.capture(after).await?;
        if current.seat != *read_seat {
            return Err(Reason::Unavailable(Empty {}));
        }
        self.require_current_route().await
    }

    async fn require_current_route(&self) -> Reply<()> {
        let route = self.heads.owner_authority(&self.opener, self.authority.database(), Some(self.authority.name())).await?;
        if route != self.authority {
            return Err(Reason::Forbidden(Empty {}));
        }
        Ok(())
    }

    async fn check_interest(&self, principal: &Principal) -> Reply<()> {
        let now = self.wall.now();
        principal.revalidate(Timestamp(now.as_micros())).await.map_err(|error| refusal(&error))?;
        let binding = self.heads.owner_authority(principal, self.authority.database(), Some(self.authority.name())).await?;
        if binding != self.authority {
            return Err(Reason::Forbidden(Empty {}));
        }
        binding.admit_reader(principal, self.wall.now())
    }

    async fn lapsed(&self, interests: &InterestIndex<Arc<Principal>>) -> Vec<(InterestId, Reason)> {
        let mut lapsed = Vec::new();
        for (id, principal) in interests.authorities() {
            if let Err(reason) = self.check_interest(principal).await {
                lapsed.push((id, reason));
            }
        }
        lapsed
    }

    async fn read_page(&self, read: FeedRead<'_, Arc<Principal>>, snapshot: &OwnerSnapshot) -> Reply<FeedPage> {
        let target = Version(read.open.through.unwrap_or(u64::MAX));
        let certificate = snapshot.archive.certify(
            Version(read.after), target, &snapshot.selection(&self.scope)?, Some(snapshot.seat.shard),
            self.scope.tenancy, read.after_event.is_some(),
        ).await;
        let certificate = match certificate {
            Ok(certificate) => certificate,
            Err(error) if error.code == rtdb_shard::CERTIFICATE_REQUIRED => {
                if snapshot.archive.home().shard_placement().mark_fold_state().placed_from() != 0
                    && let Some(home) = self.heads.owner_feed_home.get()
                    && let Some((_, principal)) = read.interests.authorities().next()
                {
                    let principal = principal.user_id().map_or_else(
                        || principal.receipt_namespace().into_bytes(), |user| rtdb_typed::submit::principal_digest(user),
                    );
                    // A read already admitted at this owner can ask Home for a Mark via the follower port.
                    // A transient refusal leaves the cursor still and the driver polls again.
                    let through = target.min(snapshot.archive.home().cut().basis.version());
                    let _ = home.port_of(self.authority.database()).mark(through, Some(principal)).await;
                }
                return Ok(FeedPage::Waiting);
            }
            Err(error) => return Err(archive_refusal(error)),
        };
        render_owner_page(&snapshot.archive, certificate, self.authority.database(), &self.scope, TypedChangesRead {
            interests: read.interests, after: read.after, through: read.open.through, limit_groups: read.open.limit_groups,
            after_event: read.after_event, event_pages: read.open.event_limits,
        }, Some((&snapshot.seat, &snapshot.head))).await
            .map(|page| FeedPage::Read(page, WitnessAdvances::default()))
    }
}

async fn owner_interest_principal(
    authority: &proto::InterestAuthority, opener: &Arc<Principal>, chains: Option<&ChainAdmission>,
    origin: &RequestOrigin, now: WallTime,
) -> Reply<Arc<Principal>> {
    if authority.writer_epoch.is_some() {
        return Err(invalid_owner_feed());
    }
    let chain = authority.capability_chain.as_ref();
    if chain.is_empty() {
        return if opener.is_capability() { Err(Reason::Unauthorized(Default::default())) } else { Ok(Arc::clone(opener)) };
    }
    let chains = chains.ok_or(Reason::Unauthorized(Default::default()))?;
    chains.subscription(chain, origin.proof, opener, now).await.map_err(|error| refusal(&error))
}

fn invalid_owner_feed() -> Reason { Reason::InvalidRequest(Empty {}) }

#[async_trait::async_trait]
impl ChangeFeedPort for OwnerFeedPort {
    type Authority = Arc<Principal>;

    fn monotonic(&self) -> Arc<dyn Monotonic> { Arc::clone(&self.monotonic) }

    async fn update_cursor_pin(&self, _: u64, _: CursorPinCommand) -> Reply<CursorPinGrant> {
        Err(invalid_owner_feed())
    }

    async fn admit(&self, authority: &proto::InterestAuthority, selection: &Rows) -> Reply<Admission<Self::Authority>> {
        if selection.table != self.scope.table {
            return Err(invalid_owner_feed());
        }
        let principal = owner_interest_principal(authority, &self.opener, self.chains.as_ref(), &self.origin, self.wall.now()).await?;
        self.check_interest(&principal).await?;
        let scope = principal.reader_scope(self.authority.name());
        if selection.every_place() && scope != rtdb_value::labels::ReaderScope::Unrestricted {
            return Err(Reason::Unauthorized(Default::default()));
        }
        let lapses_at = principal.capability().map(|capability| capability.expires_at());
        Ok(Admission { authority: principal, scope, lapses_at })
    }

    async fn admit_keyed(
        &self, _: &proto::InterestAuthority, _: &KeyedRows, _: WriterChangeCursor,
    ) -> Reply<(Admission<Self::Authority>, Lane<WriterChangeCursor>)> {
        Err(invalid_owner_feed())
    }

    async fn admit_witness(
        &self, _: &proto::InterestAuthority, _: &[u8], _: &rtdb_typed::read::ReadReport,
    ) -> Reply<(Admission<Self::Authority>, WitnessEvidence<WitnessSelection, SummaryWitness>)> {
        Err(invalid_owner_feed())
    }

    async fn admit_indexed_selection(
        &self, _: &proto::InterestAuthority, _: IndexedSelection, _: u64, _: bool, _: &mut rtdb_budget::memory::MemoryReservation,
        _: &rtdb_typed::read::ReadReport,
    ) -> Reply<(Admission<Self::Authority>, WitnessInterest)> {
        Err(invalid_owner_feed())
    }

    async fn admit_held_witness(
        &self, _: &proto::InterestAuthority, _: &[u8], _: Option<&[u8]>, _: bool, _: &mut rtdb_budget::memory::MemoryReservation,
        _: &rtdb_typed::read::ReadReport,
    ) -> Reply<(Admission<Self::Authority>, WitnessInterest)> {
        Err(invalid_owner_feed())
    }

    async fn renew_witness(
        &self, _: &proto::InterestAuthority, _: &WitnessEvidence<WitnessSelection, SummaryWitness>, _: &rtdb_typed::read::ReadReport,
    ) -> Reply<Admission<Self::Authority>> {
        Err(invalid_owner_feed())
    }

    async fn page(&self, read: FeedRead<'_, Self::Authority>) -> Reply<FeedPage> {
        let lapsed = self.lapsed(read.interests).await;
        if !lapsed.is_empty() { return Ok(FeedPage::lapsed(lapsed)); }
        let snapshot = self.capture_for_time(read.after, read.open.through, read.after_event.is_some()).await?;
        if snapshot.archive.home().shard_placement().mark_fold_state().placed_from() > 0
            && let Some(home) = self.heads.owner_feed_home.get()
            && let Err(error) = self.registration.get_or_try_init(|| {
                HomeRegistration::open(home.port_of(self.authority.database()))
            }).await
        {
            tracing::debug!(%error, "The owner feed could not register with Home");
        }
        let page = self.read_page(read, &snapshot).await;
        let lapsed = self.lapsed(read.interests).await;
        if !lapsed.is_empty() { return Ok(FeedPage::lapsed(lapsed)); }
        snapshot.archive.check_family_closure().await.map_err(|error| refusal(&error))?;
        self.check_snapshot(read.after, &snapshot.seat).await?;
        page
    }

    async fn advanced(&self, _: u64, _: Option<u64>) -> Reply<()> {
        self.monotonic.sleep(rtdb_shard::MARK_BACKSTOP).await;
        Ok(())
    }

    async fn lapse(&self, at: WallTime) {
        let wait = at.as_micros().saturating_sub(self.wall.now().as_micros());
        self.monotonic.sleep(Duration::from_micros(u64::try_from(wait).unwrap_or(0))).await;
    }

    async fn floor_raised(&self, _: u64) -> Reply<u64> { pending().await }

    async fn floors(&self) -> Reply<Option<proto::RestorableFloors>> { Ok(None) }

    async fn floors_for(&self, _: &mut proto::RestorableFloors, _: &InterestIndex<Self::Authority>) -> Vec<InterestId> { Vec::new() }

    async fn retained_floor(&self) -> Reply<Option<proto::RetainedFloor>> { Ok(None) }

    async fn retained_floor_advanced(&self, _: u64) -> Reply<proto::RetainedFloor> { pending().await }

    async fn retained_floor_for(
        &self, _: &mut proto::RetainedFloor, _: &InterestIndex<Self::Authority>, _: Option<InterestId>,
    ) -> Vec<InterestId> { Vec::new() }
}

#[cfg(test)]
mod tests {
    use rtdb_auth::{AuthConfig, Authenticator, ChainBearer, Coverage};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_crypto::{ConnectionProof, signed::Signed};
    use rtdb_trust::{
        capability::{Chain, Leaf, PoolRoots, PoolSigner, RootCeiling, RootRule, RootSet, RootTransition, RootVersions},
        trust_roots::TrustRootFreshness,
    };
    use rtdb_value::names::{CellName, PoolName, RootId};

    use super::*;

    const KEY: [u8; 32] = [7; 32];

    fn pool(name: &str) -> PoolName { name.to_owned().try_into().unwrap() }

    fn home() -> OwnerAuthority {
        OwnerAuthority {
            binding: Binding { database: uuid::Uuid::from_u128(1), name: Some("orders".into()), pool: "home".into(), feed_key: vec![] },
            generation: rtdb_cell::records::RouteGeneration(3),
        }
    }

    fn chain_for(coverage: Coverage, key: [u8; 32], expires_at: Timestamp) -> Chain {
        let operator = PoolSigner::new(1, &[19; 32]);
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let root = RootRef::Operator(RootId::try_from("operator".to_owned()).unwrap());
        let leaf = Leaf {
            cell: cell.clone(), root: root.clone(), root_version: 1, parent_digest: [0; 32], subject_key: key,
            coverage, rights: RightSet::only(Right::Read), expires_at, access: None,
        };
        Chain::single_leaf(cell, root, 1, Signed::sign(&leaf, &operator).unwrap()).unwrap()
    }

    fn coverage(database: uuid::Uuid) -> Coverage {
        Coverage::Database { id: *database.as_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], database), labels: LabelCoverage::All }
    }

    fn roots(pool: PoolName, signer: &PoolSigner) -> Arc<TrustRootFreshness> {
        let operator = PoolSigner::new(1, &[19; 32]);
        let roots = RootSet::genesis().apply(RootTransition::Register {
            id: RootId::try_from("operator".to_owned()).unwrap(),
            ceiling: RootCeiling { coverage: Coverage::Cell, rights: RightSet::only(Right::Read) },
            rule: RootRule::Single { key: operator.slot().key().clone() },
        }).unwrap();
        let monotonic = rtdb_effects::system::monotonic();
        let now = monotonic.now();
        let freshness = Arc::new(TrustRootFreshness::new(monotonic));
        freshness.install(PoolRoots::new(pool, roots, Some(signer.slot())), now);
        freshness
    }

    async fn authenticator() -> Arc<Authenticator> {
        Authenticator::open(AuthConfig::default(), MemoryBudget::new(1 << 20), rtdb_effects::system::wall(), None)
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
    }

    #[tokio::test]
    async fn a_routed_owner_feed_requires_the_route_register_pool_and_an_owner_seated_here() {
        let authority = home();
        let mut moved_home = authority.clone();
        moved_home.binding.pool = "third".into();
        assert!(matches!(moved_home.require_route_pool("home"), Err(Reason::Forbidden(_))));
        authority.require_route_pool("home").unwrap();

        let owner_db = uuid::Uuid::from_u128(2);
        let mut seat = LiveOwner {
            shard: rtdb_format::log_record::shard::ShardId(1), database: owner_db,
            pool: logkeeper_contract::PoolId::new("third").unwrap(), installed_head: Some(5),
        };
        assert_eq!(authority.require_local_owner(&seat, "owner"), Err(Reason::Moved(proto::refusal::Moved {
            pool: "third".into(), route_generation: 3,
        })));
        seat.pool = logkeeper_contract::PoolId::new("owner").unwrap();
        authority.require_local_owner(&seat, "owner").unwrap();
        seat.installed_head = None;
        assert!(matches!(authority.require_local_owner(&seat, "owner"), Err(Reason::Unavailable(_))));

        let auth = authenticator().await;
        let roots = roots(pool("owner"), &PoolSigner::new(1, &[5; 32]));
        let now = WallTime::from_micros(1);
        let admit = |coverage| auth.admit_capability_chain(&chain_for(coverage, KEY, Timestamp(20)).encode_cbor(),
            ConnectionProof::Keyed(KEY), ChainBearer::KeyOnly, &roots, now).unwrap();
        authority.admit_reader(&admit(coverage(authority.binding.database)), now).unwrap();
        assert!(authority.admit_reader(&admit(coverage(owner_db)), now).is_err());
        let wrong_birth = Coverage::Database { id: authority.database().0, birth_key: vec![0], labels: LabelCoverage::All };
        assert!(authority.admit_reader(&admit(wrong_birth), now).is_err());
    }

    #[tokio::test]
    async fn an_owner_seat_derives_the_same_principal_and_pin_name_as_home() {
        let auth = authenticator().await;
        let authority = home();
        let home_signer = PoolSigner::new(1, &[5; 32]);
        let home_roots = roots(pool("home"), &home_signer);
        let owner_roots = roots(pool("owner"), &PoolSigner::new(1, &[6; 32]));
        let proof = ConnectionProof::Keyed(KEY);
        let now = WallTime::from_micros(1);
        let raw = chain_for(coverage(authority.binding.database), KEY, Timestamp(20)).encode_cbor();
        let at_home = auth.admit_capability_chain(&raw, proof, ChainBearer::KeyOnly, &home_roots, now).unwrap();
        let at_owner = auth.admit_capability_chain(&raw, proof, ChainBearer::KeyOnly, &owner_roots, now).unwrap();
        assert_eq!(at_home.receipt_namespace(), at_owner.receipt_namespace());
        assert_eq!(principal_pin_name(&at_home, 9), principal_pin_name(&at_owner, 9));
        let local = home_signer.issue(&CellName::try_from("cell".to_owned()).unwrap(), &pool("home"),
            authority.database().0, rtdb_log::feed_key::at_birth(&[], authority.binding.database), KEY, Timestamp(1)).unwrap().encode_cbor();
        assert!(auth.admit_capability_chain(&local, proof, ChainBearer::KeyOnly, &home_roots, now).is_ok());
        assert!(auth.admit_capability_chain(&local, proof, ChainBearer::KeyOnly, &owner_roots, now).is_err());
    }

    #[tokio::test]
    async fn an_owner_scoped_interest_is_admitted_against_the_routed_key_only() {
        use proto::interest::Target;
        use crate::protocol::verbs::owner_row_interest;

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
            assert!(matches!(owner_row_interest(Some(&target)), Err(Reason::InvalidRequest(_))));
        }
        owner_row_interest(Some(&Target::Selection(Default::default()))).unwrap();
        owner_row_interest(Some(&Target::LatestRows(Default::default()))).unwrap();

        let mut interests = InterestIndex::default();
        interests.register(1, Rows {
            table: rtdb_typed::model::TableName::new("app", "rows").unwrap(), places: [b"orders".to_vec()].into(),
            families: Default::default(), filter: None, ids_only: true,
        }, Admission { scope: admitted.reader_scope("orders"), lapses_at: Some(WallTime::from_micros(expires_at.0)), authority: admitted }, None).unwrap();
        assert!(interests.lapsed(WallTime::from_micros(expires_at.0 - 1)).is_empty());
        assert_eq!(interests.lapsed(WallTime::from_micros(expires_at.0)), [1]);
    }
}
