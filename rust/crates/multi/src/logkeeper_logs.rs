use std::{
    io,
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};

use rtdb_cell::{
    PoolLogs,
    lifecycle::LifecycleLogs,
    log_registers::LogRegisters,
    pool_feed::{
        KeeperAdvance, KeeperAdvanceSource, PoolFeed as CellPoolFeed, RangeCursor, RangeId,
        RangePage, RangePageEnd, RangeRef, ReadRangeError, ReplayGap, ReplayOutcome, ReplaySpan,
    },
};
use rtdb_fold_persisted::placed_roots::cold_root_time;
use rtdb_fold_persisted::placed_roots::{ParentLogs, ParentRoots};
use logkeeper::{HintStore, KeeperDirectory, KeeperPort, LogConfig, TransportPort};
use logkeeper_contract::{
    AdvanceStream, AdvanceVector, CellId, DbRef, FeedKey, FeedKeyRange, HeadReads,
    IdentityVerifier, KeeperId, OwnerCursor, PoolFeed, PoolId, Refusal, RootFetch, Scope,
    SegmentKeys,
};
use logkeeper_net::{CaIdentityVerifier, Discovery, Transport};
use rtdb_store::directory::{Pool, RegisterObjects};
use rtdb_store::ObjectStore;
use rtdb_identity::NodeIdentity;
use rtdb_effects::Effects;
use rtdb_log::{CellLimits, PoolLog};
use rtdb_log::keeper::{LogTier, Placement, Scale, Zones};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

#[cfg(test)]
mod tests;

/// The node's keeper transport and its certificate name different keys (`LogkeeperLogs::connect`).
const WRITER_KEY_MISMATCH: &str = "rtdb.multi/writer-key-mismatch";

/// A node on keeper hints was told no zone, or an unnamed one, to read them in.
pub(crate) const NO_KEEPER_ZONES: &str = "rtdb.multi/no-keeper-zones";

/// The cell's zones a node reads keeper hints in: at least one, each named.
pub(crate) fn keeper_zones(zones: impl IntoIterator<Item = String>) -> Result<Zones> {
    Zones::new(zones).ok_or_else(|| Anomaly::incorrect(NO_KEEPER_ZONES, "A node on keeper hints needs the cell's zones, each a valid Logkeeper zone"))
}

/// The production log tier, through Logkeeper: heads in the node's registers store, segments on the cell's keepers over
/// mTLS with the node's certificate, written under the cell's limits.
///
/// Keepers are chosen from the hints they advertise themselves at `hint/<cell>/<zone>/b<prefix>/` in the registers
/// store ([`LogkeeperLogs::refresh_keepers`]), never from a configured list: a node reads the leaves of its own few hash
/// points in each of the cell's zones, a segment's members are the better loaded of two rendezvous candidates per zone
/// among their eligible hints, and the transport dials the address each hint names, learned by the cell's one
/// [`KeeperDirectory`] until its hint expires, or else looked up. A stale hint costs a failed genesis, never safety.
pub(crate) struct LogkeeperLogs {
    tier: Arc<LogTier>,
    cell_id: CellId,
    limits: CellLimits,
    verifier: Arc<dyn IdentityVerifier>,
    /// Every pool log's `RootFetch`: the domain's root objects once its opened databases give it their store
    /// (`DomainStorage::with_parent_roots`), and a database's current head for a root not yet written as an object.
    parent_roots: Arc<ParentRoots>,
    transport: Arc<dyn Transport>,
    #[cfg(test)]
    hint_registers: RegisterObjects,
    /// The pool this node writes, whose log places segments.
    own: PoolId,
}

/// How often a node re-reads the keeper hints.
const KEEPER_HINTS_EVERY: Duration = Duration::from_secs(10);

/// How long a root fetch waits on a read of a database's current head.
const ROOT_HEAD_BOUND: Duration = Duration::from_secs(5);

impl LogkeeperLogs {
    /// The node's log tier, placing segments on the keepers its cell's hints in `zones` advertise. `limits.quiet_ms()`
    /// must be the keepers' own `q`.
    /// This attempts one hint refresh before returning the logs.
    /// `segment_keys` is where the log client keeps each segment's data key (IDEAL §0.1).
    pub(crate) async fn connect(
        identity: &NodeIdentity, store: Arc<dyn ObjectStore>, limits: CellLimits, scale: Scale, zones: Zones,
        segment_keys: Arc<dyn SegmentKeys>, effects: &Effects,
    ) -> Result<Arc<Self>> {
        let hints: Arc<dyn HintStore> = Arc::new(LogRegisters::new(RegisterObjects::new(Arc::clone(&store)), Arc::clone(effects.monotonic())));
        let cell = CellId::new(identity.scope().cell)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/cell", "The node certificate names no valid cell"))?;
        let directory = Arc::new(KeeperDirectory::new(hints, cell, zones.names().to_vec(), scale.node_buckets, []).map_err(tier_error)?);
        let transport = connect(identity, directory.discovery().clone()).map_err(tier_error)?;
        let port = Arc::new(TransportPort::new(Arc::clone(&transport)));
        // Fence certificates verify under the cell CA of `--trust`, the anchors peer TLS and this node's own identity
        // chain to.
        let logs = Self::over(identity, transport, directory, port, store, limits, scale, ca_verifier(identity.trust()), segment_keys,
            effects)?;
        if let Err(error) = logs.refresh_keepers().await {
            tracing::warn!(code = %error.code, "The keeper hints could not be read at startup; the node retries before placing a segment");
        }
        Ok(logs)
    }

    /// Re-reads the leaves of this node's hash points in the cell's keeper hints for each pool log, its own pool's
    /// first: the transport dials what they name until their hints expire, and new segments go on the eligible ones.
    /// Returns how many are eligible.
    async fn refresh_keepers(&self) -> Result<usize> {
        self.tier.refresh_keepers(&self.own).await.map_err(|error| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/keeper-hints", format!("The keeper hints could not be read: {error:?}"))
        })
    }

    /// Refreshes keeper hints until cancelled.
    /// A failed read keeps the last hints.
    pub(crate) async fn run_keepers(&self, cancellation: tokio_util::sync::CancellationToken) {
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = tokio::time::sleep(KEEPER_HINTS_EVERY) => {}
            }
            if let Err(error) = self.refresh_keepers().await {
                tracing::warn!(code = %error.code, "The keeper hints could not be read; segments go on the last ones read");
            }
        }
    }

    /// The agent seals heads as `identity.key().digest()` and Logkeeper writes geneses as `port.key()`; a node whose
    /// two disagree would lose every head it won, so it refuses to start.
    #[allow(clippy::too_many_arguments)]
    fn over(
        identity: &NodeIdentity,
        transport: Arc<dyn Transport>,
        directory: Arc<KeeperDirectory>,
        port: Arc<dyn KeeperPort>,
        store: Arc<dyn ObjectStore>,
        limits: CellLimits,
        scale: Scale,
        verifier: Arc<dyn IdentityVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
        effects: &Effects,
    ) -> Result<Arc<Self>> {
        if port.key() != identity.key().digest() {
            return Err(Anomaly::fault(
                WRITER_KEY_MISMATCH,
                "The keepers' transport presents a key digest other than the node certificate's",
            ));
        }
        let cell = CellId::new(identity.scope().cell)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/cell", "The node certificate names no valid cell"))?;
        let own = PoolId::new(identity.scope().pool)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/pool", "The node certificate names no valid pool"))?;
        // The tier takes its root fetch at construction (API-v1), and the root fetch reads a parent's head through the
        // tier: it reaches the tier through a cell set once the tier is built.
        let built: Arc<OnceLock<Weak<LogTier>>> = Arc::new(OnceLock::new());
        let parent_roots = Arc::new(match tokio::runtime::Handle::try_current() {
            Ok(_) => {
                let heads = Arc::clone(&built);
                let logs: ParentLogs = Arc::new(move |db| {
                    let log = heads.get()?.upgrade()?.log(&db.pool).ok()?;
                    Some(log as Arc<dyn HeadReads>)
                });
                ParentRoots::reading(logs, Arc::clone(&verifier))
            }
            Err(_) => ParentRoots::cached(),
        });
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let roots_weak = Arc::downgrade(&parent_roots);
            let heads = Arc::clone(&built);
            let verifier = Arc::clone(&verifier);
            parent_roots.set_sync_fallback(Arc::new(move |parent, digest| {
                let roots = roots_weak.upgrade()?;
                if let Some(store) = roots.object_store() {
                    let (db, digest) = (parent.clone(), *digest);
                    let rt = runtime.clone();
                    let (sent, received) = std::sync::mpsc::sync_channel(1);
                    if std::thread::Builder::new().name("rtdb-root-fetch".into()).spawn(move || {
                        let _ = sent.send(rt.block_on(rtdb_fold_persisted::placed_roots::fetch_from_store(store.as_ref(), &db, &digest)));
                    }).is_ok()
                        && let Ok(rtdb_fold_persisted::placed_roots::RootFetchOutcome::Found(root)) =
                            received.recv_timeout(rtdb_fold_persisted::placed_roots::STORE_BOUND)
                    {
                        return Some(root);
                    }
                }
                if tokio::runtime::Handle::try_current().is_ok_and(|c| c.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread) {
                    return None;
                }
                let log: Arc<dyn HeadReads> = heads.get()?.upgrade()?.log(&parent.pool).ok()?;
                let verifier = Arc::clone(&verifier);
                let parent = parent.clone();
                let (sent, received) = std::sync::mpsc::sync_channel(1);
                runtime.spawn(async move {
                    let head = log.head(&parent).await.ok().flatten().map(|versioned| versioned.value);
                    let root = head.and_then(|head| rtdb_fold_persisted::placed_roots::fetched_cold_head(&parent, &head, verifier.as_ref()));
                    let _ = sent.send(root);
                });
                let (found, root) = received.recv_timeout(ROOT_HEAD_BOUND).ok()??;
                (found == *digest).then_some(root)
            }));
        }
        let hint_registers = RegisterObjects::new(store);
        let heads = Arc::new(LogRegisters::new(hint_registers.clone(), Arc::clone(effects.monotonic())));
        let wall = Arc::clone(effects.wall());
        let tier = LogTier::new(
            port,
            heads.clone(),
            Placement::Hints(Arc::clone(&directory)),
            cell.clone(),
            limits.quiet_ms(),
            scale.log_config(LogConfig::new(limits.quiet())),
            Arc::clone(&verifier),
            segment_keys,
            Arc::clone(&parent_roots) as Arc<dyn RootFetch>,
        )
        .map_err(tier_error)?
        .with_feed_key_lookup(heads)
        .with_root_time(cold_root_time);
        let tier = Arc::new(tier);
        let _ = built.set(Arc::downgrade(&tier));
        Ok(Arc::new(Self {
            tier,
            cell_id: cell,
            limits,
            verifier,
            parent_roots,
            transport,
            #[cfg(test)]
            hint_registers,
            own,
        }))
    }

    /// SPEC P6: installs a renewed certificate into the keepers' transport, for `Renewal::on_renew`.
    pub(crate) fn renew(&self, identity: &NodeIdentity) -> Result<()> {
        renew(self.transport.as_ref(), identity).map_err(tier_error)?;
        Ok(())
    }
}

impl PoolLogs for LogkeeperLogs {
    /// The handle on `pool`'s heads and segments, under the node certificate's `{cell, pool}` scope. Only the node's own
    /// pool is written through it (`CellLifecycle`'s `own`); another pool's handle is for reading its heads, as a pool
    /// move's successor reads the old pool's `End`: the keepers refuse its segment calls (`NotInScope`) and IAM its head
    /// writes.
    fn of(&self, pool: &Pool) -> Result<PoolLog> {
        let pool = PoolId::new(pool.as_str()).ok_or_else(||
            Anomaly::incorrect("rtdb.multi/pool", format!("{pool} is not a pool name")))?;
        let log = self.tier.log(&pool).map_err(tier_error)?;
        Ok(PoolLog::new(log, Arc::clone(&self.verifier), self.limits, Scope { cell: self.cell_id.clone(), pool })
            .with_scoped_heads(self.tier.scoped_heads()))
    }
}

impl LogkeeperLogs {
    pub(crate) fn pool_feed(self: &Arc<Self>) -> Arc<CellPoolFeed> {
        Arc::new(CellPoolFeed::new(
            Arc::clone(self) as Arc<dyn KeeperAdvanceSource>,
            Arc::new(tokio::sync::Notify::new()),
        ))
    }

    pub(crate) fn lifecycle_logs(self: &Arc<Self>) -> LifecycleLogs {
        LifecycleLogs {
            pools: self.clone(),
            parent_roots: Some(Arc::clone(&self.parent_roots)),
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct KeeperCursorToken {
    owner: u128,
    generation: u128,
    seq: u64,
    delivered: Vec<(u128, u128, u64)>,
}

fn keeper_range(interval: &rtdb_log::feed_key::FeedInterval) -> std::result::Result<FeedKeyRange, Refusal> {
    let start = FeedKey::new(interval.start.clone()).ok_or(Refusal::Corrupted)?;
    let end = interval.end.as_ref().map(|e| FeedKey::new(e.clone()).ok_or(Refusal::Corrupted)).transpose()?;
    Ok(FeedKeyRange { start, end })
}

fn stream_interval(stream: &AdvanceStream) -> rtdb_log::feed_key::FeedInterval {
    rtdb_log::feed_key::FeedInterval {
        start: stream.range.start.as_bytes().to_vec(),
        end: stream.range.end.as_ref().map(|e| e.as_bytes().to_vec()),
    }
}

fn encode_cursor_token(cursor: &OwnerCursor, delivered: &AdvanceVector) -> Vec<u8> {
    let token = KeeperCursorToken {
        owner: cursor.owner.0,
        generation: cursor.generation,
        seq: cursor.seq,
        delivered: delivered
            .iter()
            .map(|(src, &seq)| (src.keeper.0, src.generation(), seq))
            .collect(),
    };
    serde_json::to_vec(&token).expect("KeeperCursorToken serializes")
}

fn decode_cursor_token(
    scope: &Scope,
    range_id: &RangeId,
    bytes: &[u8],
) -> std::result::Result<(OwnerCursor, AdvanceVector), ReadRangeError> {
    let token: KeeperCursorToken = serde_json::from_slice(bytes).map_err(|e| ReadRangeError::MalformedFrame {
        detail: format!("Malformed keeper cursor token: {e}"),
    })?;
    let range = keeper_range(&range_id.interval).map_err(|_| ReadRangeError::MalformedFrame {
        detail: "Invalid feed key interval in cursor".into(),
    })?;
    let cursor = OwnerCursor {
        stream: AdvanceStream { scope: scope.clone(), range, birth: range_id.birth_view },
        owner: KeeperId(token.owner),
        generation: token.generation,
        seq: token.seq,
    };
    let mut delivered = AdvanceVector::new();
    for (keeper, generation, seq) in token.delivered {
        let point = logkeeper_contract::AdvanceReplayPoint::new(KeeperId(keeper), generation, seq);
        delivered.insert(point.source, point.sequence);
    }
    Ok((cursor, delivered))
}

#[async_trait::async_trait]
impl KeeperAdvanceSource for LogkeeperLogs {
    async fn lookup(&self, interval: &rtdb_log::feed_key::FeedInterval) -> std::result::Result<Vec<RangeRef>, Refusal> {
        let log = self.tier.log(&self.own).map_err(|_| Refusal::Unreachable)?;
        let range = keeper_range(interval)?;
        let routing = log.advance_routes(&range, &[]).await?;
        let mut refs = Vec::new();
        for route in routing.routes {
            if !route.active {
                continue;
            }
            let cursor = log.advance_position(&route.stream, routing.view, &route.owners).await?;
            let delivered = if cursor.seq != 0 {
                log.advance_replay_vector(&cursor).await?
            } else {
                AdvanceVector::new()
            };
            let range_id = RangeId {
                interval: stream_interval(&route.stream),
                birth_view: route.stream.birth,
            };
            let start_cursor = RangeCursor {
                range_id: range_id.clone(),
                at: encode_cursor_token(&cursor, &delivered),
            };
            refs.push(RangeRef { range_id, start_cursor });
        }
        Ok(refs)
    }

    async fn read(&self, cursor: &RangeCursor, limit: usize) -> std::result::Result<RangePage, ReadRangeError> {
        let scope = Scope { cell: self.cell_id.clone(), pool: self.own.clone() };
        let (owner_cursor, mut delivered) = decode_cursor_token(&scope, &cursor.range_id, &cursor.at)?;
        let log = self.tier.log(&self.own).map_err(|_| ReadRangeError::Unavailable(Refusal::Unreachable))?;
        let range = keeper_range(&cursor.range_id.interval).map_err(|_| ReadRangeError::MalformedFrame {
            detail: "Invalid feed key interval".into(),
        })?;
        let routing = log
            .advance_routes(&range, std::slice::from_ref(&owner_cursor.stream))
            .await
            .map_err(ReadRangeError::Unavailable)?;
        let route = routing
            .routes
            .into_iter()
            .find(|r| r.stream == owner_cursor.stream)
            .ok_or_else(|| ReadRangeError::CursorExpired { keeper_floor: Vec::new() })?;
        let page = match log
            .advances_from(
                &route.stream,
                routing.view,
                &route.owners,
                Some(&owner_cursor),
                Some(&delivered),
                &range,
                limit,
            )
            .await
        {
            Ok(page) => page,
            Err(Refusal::CursorExpired { floor }) => {
                let floor_vec = if floor.seq != 0 {
                    log.advance_replay_vector(&floor).await.unwrap_or_default()
                } else {
                    AdvanceVector::new()
                };
                return Err(ReadRangeError::CursorExpired {
                    keeper_floor: encode_cursor_token(&floor, &floor_vec),
                });
            }
            Err(error) => return Err(ReadRangeError::Unavailable(error)),
        };

        let scoped_heads = self.tier.scoped_heads();
        let mut entries = Vec::with_capacity(page.entries.len());
        for entry in page.entries {
            let evidence = entry.advance.evidence;
            let db = evidence.genesis.db.clone();
            let observed = scoped_heads.read(&db).await.map_err(ReadRangeError::Unavailable)?;
            let birth = observed
                .birth(&db)
                .ok()
                .flatten()
                .and_then(|b| b.encode().ok())
                .map(bytes::Bytes::from);
            entries.push(KeeperAdvance {
                db,
                feed_key: evidence.feed_key.into(),
                head_version: observed.head.version.0,
                head: observed.head.value,
                annex_bytes: observed.head.annex,
                previous_fired_root: None,
                source_id: page.next.owner.0 as u64,
                source_seq: entry.seq,
                seal: Some((evidence.genesis, evidence.seal)),
                birth,
            });
        }

        let end = if !page.successors.is_empty() {
            let mut ranges = Vec::with_capacity(page.successors.len());
            let mut start_cursors = Vec::with_capacity(page.successors.len());
            for succ in page.successors {
                let succ_vec = if succ.seq != 0 {
                    log.advance_replay_vector(&succ)
                        .await
                        .map_err(ReadRangeError::Unavailable)?
                } else {
                    AdvanceVector::new()
                };
                let range_id = RangeId {
                    interval: stream_interval(&succ.stream),
                    birth_view: succ.stream.birth,
                };
                let start_cursor = RangeCursor {
                    range_id: range_id.clone(),
                    at: encode_cursor_token(&succ, &succ_vec),
                };
                ranges.push(RangeRef { range_id, start_cursor: start_cursor.clone() });
                start_cursors.push(start_cursor);
            }
            RangePageEnd::Successors { ranges, start_cursors }
        } else {
            if page.next.seq != 0 {
                let local = log
                    .advance_replay_vector(&page.next)
                    .await
                    .map_err(ReadRangeError::Unavailable)?;
                for (source, seq) in local {
                    delivered.entry(source).and_modify(|s| *s = (*s).max(seq)).or_insert(seq);
                }
            }
            RangePageEnd::More {
                next_cursor: RangeCursor {
                    range_id: cursor.range_id.clone(),
                    at: encode_cursor_token(&page.next, &delivered),
                },
            }
        };

        Ok(RangePage { entries, end })
    }

    async fn replay(
        &self,
        cursor: &RangeCursor,
        span: &ReplaySpan,
    ) -> std::result::Result<ReplayOutcome, ReadRangeError> {
        let scope = Scope { cell: self.cell_id.clone(), pool: self.own.clone() };
        let (after_cursor, after_vec) = decode_cursor_token(&scope, &cursor.range_id, &cursor.at)?;
        let to_bytes = span.to.as_deref().unwrap_or(&[]);
        if to_bytes.is_empty() {
            return Ok(ReplayOutcome::ReplayRefused {
                gap: ReplayGap {
                    range: cursor.range_id.clone(),
                    from: cursor.at.clone(),
                    to: Vec::new(),
                },
            });
        }
        let (through_cursor, through_vec) = decode_cursor_token(&scope, &cursor.range_id, to_bytes)?;
        let log = self.tier.log(&self.own).map_err(|_| ReadRangeError::Unavailable(Refusal::Unreachable))?;
        let range = keeper_range(&cursor.range_id.interval).map_err(|_| ReadRangeError::MalformedFrame {
            detail: "Invalid feed key interval".into(),
        })?;
        let routing = log
            .advance_routes(&range, std::slice::from_ref(&after_cursor.stream))
            .await
            .map_err(ReadRangeError::Unavailable)?;
        let Some(route) = routing.routes.into_iter().find(|r| r.stream == after_cursor.stream) else {
            return Ok(ReplayOutcome::ReplayRefused {
                gap: ReplayGap {
                    range: cursor.range_id.clone(),
                    from: cursor.at.clone(),
                    to: to_bytes.to_vec(),
                },
            });
        };
        let page = match log
            .replay_advances(
                &route.stream,
                routing.view,
                &route.owners,
                &range,
                &after_vec,
                &through_vec,
                None,
                span.limit,
            )
            .await
        {
            Ok(page) => page,
            Err(Refusal::CursorExpired { .. } | Refusal::NotFound | Refusal::Corrupted) => {
                return Ok(ReplayOutcome::ReplayRefused {
                    gap: ReplayGap {
                        range: cursor.range_id.clone(),
                        from: cursor.at.clone(),
                        to: to_bytes.to_vec(),
                    },
                });
            }
            Err(error) => return Err(ReadRangeError::Unavailable(error)),
        };

        let scoped_heads = self.tier.scoped_heads();
        let mut entries = Vec::with_capacity(page.changes.len());
        for change in page.changes {
            let db = DbRef { cell: self.cell_id.clone(), pool: self.own.clone(), db: change.db };
            let observed = match scoped_heads.read(&db).await {
                Ok(obs) => obs,
                Err(Refusal::NotFound) => {
                    return Ok(ReplayOutcome::ReplayRefused {
                        gap: ReplayGap {
                            range: cursor.range_id.clone(),
                            from: cursor.at.clone(),
                            to: to_bytes.to_vec(),
                        },
                    });
                }
                Err(error) => return Err(ReadRangeError::Unavailable(error)),
            };
            let birth = observed
                .birth(&db)
                .ok()
                .flatten()
                .and_then(|b| b.encode().ok())
                .map(bytes::Bytes::from);
            entries.push(KeeperAdvance {
                db,
                feed_key: change.feed_key.into(),
                head_version: observed.head.version.0,
                head: observed.head.value,
                annex_bytes: observed.head.annex,
                previous_fired_root: None,
                source_id: change.point.source.keeper.0 as u64,
                source_seq: change.point.sequence,
                seal: None,
                birth,
            });
        }
        Ok(ReplayOutcome::Page(RangePage {
            entries,
            end: RangePageEnd::More {
                next_cursor: RangeCursor {
                    range_id: cursor.range_id.clone(),
                    at: encode_cursor_token(&through_cursor, &through_vec),
                },
            },
        }))
    }
}

fn tier_error(error: std::io::Error) -> Anomaly {
    let category = match error.kind() {
        std::io::ErrorKind::InvalidInput => AnomalyCategory::Incorrect,
        _ => AnomalyCategory::Unavailable,
    };
    Anomaly::new(category, "rtdb.multi/log-tier", error.to_string())
}

/// The verifier of keepers' fence replies over the cell's trust anchors: the `--trust` anchors the node's own identity
/// and its peer TLS chain to. A reply verifies only under a certificate those anchors issued in the `keepers` pool,
/// naming the replying keeper, valid when the keeper signed it.
fn ca_verifier(trust: &rtdb_identity::Trust) -> Arc<dyn IdentityVerifier> {
    Arc::new(CaIdentityVerifier::new(trust.root_store()))
}

/// The node's mTLS transport to the keepers `discovery` locates, presenting `identity`'s certificate. The keepers derive
/// the caller's key and `{cell, pool}` from it; [`renew`] swaps the chain in place.
fn connect(identity: &rtdb_identity::NodeIdentity, discovery: Arc<dyn Discovery>) -> io::Result<Arc<dyn Transport>> {
    Ok(logkeeper_net::connect(transport_identity(identity)?, discovery))
}

/// SPEC P6: installs a renewed certificate over the same key into the keepers' transport. Calls in flight finish on
/// their connections; new connections present the renewed chain. Writer state is untouched, because the key digest,
/// node and scope keepers derive are unchanged.
fn renew(transport: &dyn Transport, identity: &rtdb_identity::NodeIdentity) -> io::Result<()> {
    transport.renew(transport_identity(identity)?)
}

/// The keepers' transport identity for an identity-lane node identity: its
/// chain and key as they stand now, and the cell's trust anchors.
fn transport_identity(identity: &rtdb_identity::NodeIdentity) -> io::Result<logkeeper_net::NodeIdentity> {
    logkeeper_net::NodeIdentity::new(
        identity.chain(),
        identity.private_key(),
        identity.trust().root_store(),
    )
}
