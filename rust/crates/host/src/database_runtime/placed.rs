use std::time::Duration;

use rtdb_cell::peer::{Dialer, node::{ShardPorts, placed_protocols}};
use rtdb_cell::pool_reads::HomeRoute;
use rtdb_cell::routing::CellRouter;
use rtdb_cell::records::ControlFamily;
use rtdb_cell::shard_node::{NodeSeatedHost, NodeShards, PoolSeatCandidates, PoolSeatIntents, SeatedFollowers};
use rtdb_edge::ingress::Ingress;
use rtdb_shard::{SeatCandidates, SeatIntents, ShardPlane, ShardServing};

use super::*;

#[path = "placed_operator.rs"]
mod operator;
#[path = "seat_requests.rs"]
mod seat_requests;
#[path = "shard_front.rs"]
mod shard_front;
use shard_front::{AgentWake, FollowerPorts, IdleOwnerFront, PeerHome, ShardFront};

const DIAL_WITHIN: Duration = Duration::from_secs(10);

pub(super) struct Extension;

impl super::Extension for Extension {
    fn heads(&self) -> &'static dyn HeadExtension { &rtdb_shard::PlacedHead }

    fn register_families(&self) -> &'static [RegisterFamily] {
        const FAMILIES: &[RegisterFamily] = &[
            ControlFamily::RouteSeatHint.declaration(),
            ControlFamily::DomainSeatHint.declaration(),
            ControlFamily::OwnerPool.declaration(),
        ];
        FAMILIES
    }

    fn node_list_grants(&self) -> &'static [NodeListGrant] {
        &[NodeListGrant { sid: "NodeShardPoolDiscovery", root_prefix: "registers/rtdb/pool/" }]
    }

    fn operator_commands(&self) -> &'static [OperatorCommand] { operator::COMMANDS }

    fn admin(&self) -> &'static dyn AdminExtension { &operator::Admin }

    fn due_handler(&self) -> &'static dyn DueExtension { &rtdb_cell::due_runner::PlacedScopeJobs }

    fn cut_verifier(&self) -> &'static dyn CutVerifier {
        &rtdb_shard_proof::PlacedCutVerifier
    }

    fn runtime_factory(&self) -> Arc<dyn rtdb_writer::runtime::RuntimeFactory> {
        Arc::new(rtdb_shard::ShardRuntimeFactory::default())
    }

    fn record_facts(&self) -> &'static dyn rtdb_format::log_record::RecordFacts {
        &rtdb_shard_proof::PlacedRecordFacts
    }

    fn frame_facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts {
        &rtdb_shard_proof::PlacedFrameFacts
    }

    fn plane(&self, node: Option<&NodeId>) -> Arc<dyn Plane> {
        Arc::new(ShardPlane { node: node.map(|node| node.as_str().to_owned()), ..Default::default() })
    }

    fn connect_node(&self, pool: PoolRuntime<'_>, home: Options) -> Result<Box<dyn NodeExtension>> {
        let (route, port) = connect_home(pool)?;
        Ok(Box::new(PlacedNode { home: port, route, mode: home, front: None, followers: None }))
    }

    fn connect_follower(&self, pool: PoolRuntime<'_>) -> Result<FollowerInstall> {
        let (_, home) = connect_home(pool)?;
        let runtimes = follower_runtimes(&home);
        Ok(FollowerInstall { home, runtimes })
    }
}

fn connect_home(pool: PoolRuntime<'_>) -> Result<(Arc<HomeRoute>, Arc<FollowerPorts>)> {
    let route = Arc::new(HomeRoute::new(
        pool.pool.clone(), pool.log.clone(), pool.registers.control_records(), Arc::clone(pool.effects.wall()),
    ));
    let dialer = Dialer::new(pool.network.clone(), pool.identity.clone(), DIAL_WITHIN, Arc::clone(pool.effects.wall()))?;
    let home = Arc::new(FollowerPorts::new(Arc::clone(&route), dialer));
    Ok((route, home))
}

fn follower_runtimes(home: &Arc<FollowerPorts>) -> DatabaseRuntimes {
    let ports = home.clone();
    DatabaseRuntimes::with_placed(Arc::new(rtdb_shard::ShardRuntimeFactory::with_owner_feeds(ports)))
}

struct PlacedNode {
    home: Arc<FollowerPorts>,
    route: Arc<HomeRoute>,
    mode: Options,
    front: Option<Arc<ShardFront>>,
    followers: Option<Arc<SeatedFollowers>>,
}

impl NodeExtension for PlacedNode {
    fn attach_head_access(&self, access: &HeadAccess) -> Option<OwnerFeedHome> {
        access.install_owner_time_home(self.home.clone());
        self.remote_seats().then(|| OwnerFeedHome::new(self.home.clone()))
    }

    fn prepare_listener(&mut self) {
        self.front = match self.mode {
            Options::Local => None,
            Options::Remote => Some(Arc::new(ShardFront::new())),
        };
    }

    fn attach_opener(
        &mut self, opener: DatabaseOpener, node: &NodeId, pool: PoolRuntime<'_>, membership: &Arc<Membership>,
    ) -> DatabaseOpener {
        let Some(front) = &self.front else { return opener };
        opener.reattached(|ports| {
            let cell = rtdb_cell::peer::own_cell(&pool.identity.scope());
            ports.database_runtimes = follower_runtimes(&self.home);
            ports.plane = Some(Arc::new(ShardPlane {
                node: Some(node.as_str().to_owned()),
                serving: Some(Arc::clone(front) as Arc<dyn ShardServing>),
                seat_intents: Some(PoolSeatIntents::new(pool.registers.control_records(), cell.clone(), pool.pool.clone())
                    as Arc<dyn SeatIntents>),
                seat_candidates: Some(PoolSeatCandidates::new(
                    Arc::clone(membership), pool.registers.control_records(), cell, pool.pool.clone(), Arc::clone(pool.effects.wall()),
                ) as Arc<dyn SeatCandidates>),
            }));
        })
    }

    fn attach_readers(&mut self, heads: &NodeHeads, opener: &DatabaseOpener, pool: PoolRuntime<'_>) {
        if self.remote_seats() {
            self.followers = Some(SeatedFollowers::new(
                pool.pool.clone(), Arc::clone(&self.route), opener.clone(), pool.registers.control_records(),
                heads.access().seat_view(), Some(self.home.clone()),
            ));
        }
    }

    fn remote_seats(&self) -> bool {
        self.mode == Options::Remote
    }

    fn attach_router(
        &self, runtime: Node, heads: &NodeHeads, pool: PoolRuntime<'_>, membership: &Arc<Membership>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Node> {
        if !self.remote_seats() {
            return Ok(runtime);
        }
        let cell = rtdb_cell::peer::own_cell(&pool.identity.scope());
        let router = CellRouter::new(pool.registers.clone(), cell, Duration::ZERO, None, Arc::clone(pool.effects.wall()))
            .with_membership(Arc::clone(membership));
        let ingress = Ingress::new(router, heads.access().seat_view());
        let dialer = Dialer::new(pool.network.clone(), pool.identity.clone(), DIAL_WITHIN, Arc::clone(pool.effects.wall()))?;
        Ok(runtime.with_anchor_router(Arc::new(seat_requests::SeatRequests { ingress, dialer, memory: Arc::clone(memory) })))
    }

    fn attach_agent(&self, agent: &Agent) {
        if self.remote_seats() {
            agent.residency().reads().attach_home(self.home.clone());
        }
    }

    fn launch(
        self: Box<Self>, driver: &mut HostDriver, pool: PoolRuntime<'_>, agent: &Arc<Agent>, buffers: Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<PeerServices> {
        if let Some(front) = &self.front {
            front.attach_wake(Arc::new(AgentWake(Arc::downgrade(agent))));
        }
        let requests = if let Some(followers) = self.followers {
            let dialer = Dialer::new(pool.network.clone(), pool.identity.clone(), DIAL_WITHIN, Arc::clone(pool.effects.wall()))?;
            let home = Arc::new(PeerHome::new(Arc::clone(followers.home_route()), dialer));
            let host = Arc::new(NodeSeatedHost::new(Arc::clone(&followers), home));
            let node = NodeShards::new(pool.identity.node().to_string(), host, followers);
            let (running, monotonic, cancellation) = (Arc::clone(&node), Arc::clone(pool.effects.monotonic()), driver.cancellation());
            driver.spawn(async move { running.run(monotonic, cancellation).await; Ok(()) });
            Some(Arc::new(SeatedRequests::new(node, buffers, Arc::clone(memory), Arc::clone(pool.effects.monotonic()))))
        } else {
            None
        };
        let ports: Arc<dyn ShardPorts> = match self.front {
            Some(front) => front,
            None => Arc::new(IdleOwnerFront(AgentWake(Arc::downgrade(agent)))),
        };
        let protocols = placed_protocols(
            Arc::clone(agent), pool.registers.control_records(), Arc::clone(pool.effects.wall()), ports, requests.as_ref(),
        );
        Ok(PeerServices { protocols, requests })
    }
}
