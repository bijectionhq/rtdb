use std::{
    collections::BTreeMap,
    fs, io,
    path::Path,
    sync::{Arc, Weak},
    time::Duration,
};

use journal_history::{
    KeeperId, Signer,
    attest::{Anchor, RosterEntry},
    kernel::{Caller, Entry, IdentityId, Member, Params, Role},
};
use signed_logkeeper::stream::{
    archive::{Archive, ArchiveConfig, MemoryStore, ObjectStore},
    journal::{kernel, sign_possession},
    keeper::{HistoryKeys, KernelKeeper, KernelKeeperConfig, Outputs},
    kwire::{KReply, KRequest, Reply, Request, Transport, TransportError},
    testing::dst::{Effect, Io, Owner},
    writer::{Keepers as VirtualLogs, Network},
};
use tokio::task::JoinHandle;

use crate::{
    BoxFuture, CellId, CellLimits, JournalId, Keepers, NodeId, PoolId, Scope,
    system_trace::StreamMember,
};

pub(super) const HOME: JournalId = JournalId(12);
pub(super) const PARAMS: Params = Params {
    n: 3,
    quiet_ms: journal_history::kernel::Q_CELL_MS,
    quota_bytes: 1_048_576,
    max_record_bytes: 4096,
    max_batch_bytes: 65_536,
};

pub(super) struct Fixture {
    keepers: Arc<BTreeMap<KeeperId, KeeperEndpoint>>,
    tasks: Vec<JoinHandle<io::Result<()>>>,
    anchor: Anchor,
    effects: Io,
    store: Arc<dyn ObjectStore>,
    _storage: tempfile::TempDir,
}

impl Fixture {
    pub(super) async fn start(effects: Io) -> io::Result<Self> {
        let storage = tempfile::tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::new());
        let mut keepers = BTreeMap::new();
        let mut tasks = Vec::new();
        for index in 1..=PARAMS.n {
            let keeper = KeeperId(u128::from(index));
            let directory = storage.path().join(index.to_string());
            fs::create_dir(&directory)?;
            let outputs = KeeperOutputs::new(keeper, index, &directory)?;
            let (handle, task) = KernelKeeper::enroll_scheduled(
                &directory.join("identity"),
                &directory.join("data"),
                KernelKeeperConfig {
                    keeper,
                    key: outputs.entry.member.key,
                    journal: HOME,
                    cell: scope("writers").cell,
                    reserve_bytes: 0,
                    q_cell_ms: PARAMS.quiet_ms,
                },
                Arc::new(outputs),
                effects.clone(),
            )
            .await?;
            keepers.insert(
                keeper,
                KeeperEndpoint {
                    handle,
                    archive: Archive::keeper(store.clone(), keeper, ArchiveConfig::default()),
                },
            );
            tasks.push(task);
        }
        let keepers = Arc::new(keepers);
        let roster = scope("writers");
        let administrator = LocalTransport {
            keepers: Arc::downgrade(&keepers),
            effects: effects.clone(),
            caller: Caller {
                key: [100; 32],
                node: NodeId(100),
                role: Role::Steward,
                scope: roster.clone(),
                journal: Some(HOME),
            },
        };
        let members = keepers.keys().copied().collect::<Vec<_>>();
        let anchor = kernel::init(
            &administrator,
            &members,
            HOME,
            PARAMS,
            roster,
            Duration::from_secs(8),
        )
        .await?;
        Ok(Self {
            keepers,
            tasks,
            anchor,
            effects,
            store,
            _storage: storage,
        })
    }

    pub(super) fn session(&self, id: u8, pool: &str) -> (Keepers, Caller) {
        let caller = Caller {
            key: [id; 32],
            node: NodeId(u128::from(id)),
            role: Role::Node,
            scope: scope(pool),
            journal: None,
        };
        let keepers = self.client(caller.clone());
        (keepers, caller)
    }

    pub(super) fn steward(&self) -> Keepers {
        self.client(Caller {
            key: [100; 32],
            node: NodeId(100),
            role: Role::Steward,
            scope: scope("writers"),
            journal: Some(HOME),
        })
    }

    fn client(&self, caller: Caller) -> Keepers {
        let transport = LocalTransport {
            keepers: Arc::downgrade(&self.keepers),
            effects: self.effects.clone(),
            caller: caller.clone(),
        };
        let journal = Arc::new(VirtualLogs::open(
            HOME,
            Network {
                transport: Arc::new(transport),
                store: Some(self.store.clone()),
                anchors: vec![self.anchor.clone()],
            },
        ));
        Keepers {
            journal: journal.clone(),
            keepers: Some(journal),
            home: HOME,
            node: caller.node,
            scope: caller.scope.clone(),
            limits: CellLimits {
                q_cell_ms: PARAMS.quiet_ms,
                quota_bytes: PARAMS.quota_bytes,
                max_record_bytes: PARAMS.max_record_bytes,
                max_batch_bytes: PARAMS.max_batch_bytes,
            },
        }
    }

    pub(super) fn members(&self) -> Vec<StreamMember> {
        self.anchor
            .initial()
            .iter()
            .enumerate()
            .map(|(index, entry)| StreamMember {
                keeper: index as u64,
                zone: entry.zone.clone(),
            })
            .collect()
    }

    pub(super) async fn close(self) -> io::Result<()> {
        drop(self.keepers);
        for task in self.tasks {
            task.await.map_err(io::Error::other)??;
        }
        Ok(())
    }
}

pub(super) fn scope(pool: &str) -> Scope {
    Scope {
        cell: CellId::new("test-cell").unwrap(),
        pool: PoolId::new(pool).unwrap(),
    }
}

struct KeeperEndpoint {
    handle: KernelKeeper,
    archive: Archive,
}

struct LocalTransport {
    keepers: Weak<BTreeMap<KeeperId, KeeperEndpoint>>,
    effects: Io,
    caller: Caller,
}

impl Transport for LocalTransport {
    fn identity_id(&self) -> IdentityId {
        self.caller.key
    }

    fn node_id(&self) -> NodeId {
        self.caller.node
    }

    fn call(
        &self,
        keeper: KeeperId,
        request: Request,
    ) -> BoxFuture<'_, Result<Reply, TransportError>> {
        Box::pin(async move {
            let address = format!("{:032x}/{:032x}", self.caller.node.0, keeper.0);
            self.effects
                .complete(Effect::new(Owner::Logkeeper, &address, "wire.send"))
                .await
                .map_err(|_| TransportError::Unreachable)?;
            let keepers = self.keepers.upgrade().ok_or(TransportError::Unreachable)?;
            let endpoint = keepers.get(&keeper).ok_or(TransportError::Unreachable)?;
            if let Request::Create {
                stream,
                genesis,
                supersedes,
            } = &request
            {
                if genesis.stream_id().ok() != Some(*stream) {
                    return Ok(Reply::kernel(KReply::InvalidLink));
                }
                if !genesis.admits_create(&self.caller) {
                    return Ok(Reply::kernel(KReply::Unauthorized));
                }
                if !genesis
                    .members
                    .iter()
                    .any(|(member, _)| member.keeper == keeper)
                {
                    return Ok(Reply::kernel(KReply::NotMember));
                }
                match endpoint
                    .archive
                    .decide_root(genesis.log_id(), genesis, *supersedes)
                    .await
                {
                    Ok(root) if root == *genesis => {}
                    Ok(root) => return Ok(Reply::Rooted { genesis: root }),
                    Err(_) => return Ok(Reply::kernel(KReply::Busy)),
                }
            }
            let operation = if matches!(
                &request,
                Request::Kernel { kernel: KRequest::Accept { entries, .. }, .. }
                    if entries.iter().any(|entry| matches!(entry, Entry::Record(_)))
            ) {
                "wire.append-reply"
            } else {
                "wire.reply"
            };
            let reply = endpoint.handle.call(self.caller.clone(), request).await?;
            drop(keepers);
            self.effects
                .complete(Effect::new(Owner::Logkeeper, address, operation))
                .await
                .map_err(|_| TransportError::Unreachable)?;
            Ok(reply)
        })
    }
}

struct KeeperOutputs {
    keys: HistoryKeys,
    attester: Signer,
    entry: RosterEntry,
    possession: [u8; 64],
}

impl KeeperOutputs {
    fn new(keeper: KeeperId, index: u8, directory: &Path) -> io::Result<Self> {
        let path = directory.join("history-key");
        // RFC 8410 PKCS#8 private key containing a fixed Ed25519 test seed.
        let mut key = vec![
            0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22,
            0x04, 0x20,
        ];
        key.extend_from_slice(&[index; 32]);
        fs::write(&path, key)?;
        let keys = HistoryKeys::open(&[path], &[0; 32])?;
        let signer = keys.newest();
        let attester = Signer::from_seed(&[index + 100; 32]);
        let entry = RosterEntry {
            member: Member {
                keeper,
                key: signer.public_key(),
            },
            zone: format!("zone-{index}"),
            attestation: Some(attester.public_key()),
        };
        let possession = sign_possession(keeper, signer);
        Ok(Self {
            keys,
            attester,
            entry,
            possession,
        })
    }
}

impl Outputs for KeeperOutputs {
    fn stamp(&self, challenge: [u8; 32]) -> Option<journal_history::stamp::Stamp> {
        let keeper = self.entry.member.keeper;
        let offset = i64::try_from(keeper.0).ok()?;
        Some(journal_history::stamp::Stamp::sign(
            &self.attester,
            challenge,
            keeper,
            1_000 + offset,
            1_100 + offset,
        ))
    }

    fn enrollment(&self) -> Option<(RosterEntry, [u8; 64])> {
        Some((self.entry.clone(), self.possession))
    }

    fn history_keys(&self) -> Option<&HistoryKeys> {
        Some(&self.keys)
    }
}
