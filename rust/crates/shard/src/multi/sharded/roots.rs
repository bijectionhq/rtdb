//! Publishes the owner roots and trims the history their durable listing has discharged.

use super::*;
use rtdb_writer::runtime::LifecycleStream;

impl Sharded {
    /// Whether a shard's own frames above its root exceed `U`, or home owes a shard that runs here a flush, so a flush is due
    /// ([`Sharded::enforce_flush`]).
    pub(crate) fn flush_pending(&self) -> bool {
        !self.must_flush().is_empty() || self.home.roots_unlisted() || !self.flushes_owed_here().is_empty()
    }

    /// The shards whose writers run in this process and that home owes a flush no listed root covers (SHARD-v2 R60 S3): a
    /// `FlushThrough` of a restore, a fork, a declared loss or the age-bounded flush. Home's own is among them.
    fn flushes_owed_here(&self) -> Vec<ShardId> {
        self.home.flushes_owed().into_iter().map(|(shard, _)| shard)
            .filter(|shard| self.writers.contains_key(shard) || self.lanes.contains_key(shard)).collect()
    }

    /// Whether `shard`'s writer, at rest, applied anything its newest root does not hold: a flush owed then writes a new root,
    /// and one whose root holds it all lists that root again instead.
    fn unrooted(&self, shard: ShardId) -> bool {
        let Some(writer) = self.writers.get(&shard) else { return false };
        let reach = writer.last_frame().map_or(writer.applied_through(), |(version, _)| version.max(writer.applied_through()));
        self.roots.get(&shard).is_none_or(|root| root.frontier < reach)
    }

    /// The shards to flush: each whose own frames above its root exceed `U` (SHARD-v2 §2, V10).
    pub(crate) fn must_flush(&self) -> Vec<ShardId> {
        self.gates().iter().filter(|(_, gate)| gate.must_flush()).map(|(shard, _)| *shard).collect()
    }

    /// Whether `root`'s `through` names a position of `shard`'s own log, its frontier above the shard's `Stream`, as
    /// opposed to one of home's log. An own account takes only a root of its own log: a root at or below `Stream`
    /// recorded there would put a home-log position among the own log's.
    fn root_in_own_log(&self, shard: ShardId, root: &ShardRoot) -> bool {
        self.home.placement().stream_of(shard).is_some_and(|stream| root.frontier > Version(stream.since))
    }

    /// Flushes each shard whose own frames above its root exceed `U`, and each that runs here and that home owes a flush
    /// (SHARD-v2 R60 S3) whose writer applied anything its root does not hold, over writers at rest, and publishes the root of
    /// roots listing the new roots, which answers the flushes owed. Returns home's entry of the root it published.
    pub(crate) async fn enforce_flush(&mut self) -> Result<Option<ShardRoot>> {
        let mut due = self.must_flush();
        let owed = self.flushes_owed_here();
        if due.is_empty() && owed.is_empty() && !self.home.roots_unlisted() {
            return Ok(None);
        }
        self.rest().await?;
        for shard in owed {
            if !due.contains(&shard) && self.unrooted(shard) {
                due.push(shard);
            }
        }
        for shard in due.into_iter().filter(|shard| *shard != ShardId::HOME) {
            self.flush_shard(shard).await?;
        }
        let root = self.publish().await?;
        // Home's own root, durable now, answers a flush home owes itself (SHARD-v2 R60 S3).
        self.home.roots_listed(std::slice::from_ref(&root));
        Ok(Some(root))
    }

    /// Flushes `shard`, other than home, into its own catalog, and records its root for home's next root.
    pub(super) async fn flush_shard(&mut self, shard: ShardId) -> Result<ShardRoot> {
        let writer = self.writers.get_mut(&shard).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let through = writer.applied_through();
        let root = self.flush.flush(writer, through).await?;
        if !self.own_ports.contains_key(&shard) || self.root_in_own_log(shard, &root) {
            self.gate_of(shard).rooted(&root);
        }
        self.roots.insert(shard, root.clone());
        Ok(root)
    }

    /// Flushes home and publishes its root, the root of roots, listing every other shard's newest root.
    pub(super) async fn publish(&mut self) -> Result<ShardRoot> {
        let roots = self.roots();
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let root = self.flush.publish_roots(home_writer, roots.clone()).await?;
        let placement = self.home.placement();
        if placement.registers_units() && (!placement.scopes_erasure() || placement.first_split_incomplete()) {
            self.first_split_catalog = Some((root.clone(), home_writer.head().clone()));
        } else {
            self.first_split_catalog = None;
        }
        // The root of roots is durable: the shards seated elsewhere whose roots it lists can be told so.
        self.home.roots_listed(&roots);
        self.gate_of(ShardId::HOME).rooted_at(root.through);
        self.trim_own().await;
        Ok(root)
    }

    /// Trims each own log below its shard's root that the root of roots just published lists (SHARD-v1 §8 "Trim, stage
    /// 2"): every record at or below the root's `through` goes, since the shard's replay resumes after it. A root that
    /// covers no frame of the shard's own log, one at or below its `Stream`, names a position of home's log, and trims
    /// nothing. A trim that fails drops nothing and fails nothing: the next root of roots tries again, as today's flush
    /// retries a drop.
    async fn trim_own(&mut self) {
        if self.home.handoff_trim_blocked() {
            return;
        }
        let Some(home_head) = self.home_head() else { return };
        let databases = Arc::clone(&self.own);
        let placement = self.home.placement();
        let due: Vec<_> = self.own_ports.iter().filter_map(|(shard, port)| {
            let (root, stream) = (self.roots.get(shard)?, placement.stream_of(*shard)?);
            let since = Version(stream.since);
            let last = self.trimmed.get(shard).copied();
            let reader = self.writers.get(shard).map(|writer| writer.reader())
                .or_else(|| self.lanes.get(shard).map(|lane| lane.reader()))?;
            (trim_due(root, since, last, false, None) && clears_named_floor(root, self.named_floor(*shard)))
                .then(|| (*shard, Arc::clone(port), root.clone(), since, last, reader))
        }).collect();
        for (shard, port, root, since, last, reader) in due {
            let database = port.database();
            let evidence = async {
                let decisions = own_tail(port.log().as_ref(), shard, since, root.frontier).await?;
                crate::multi::trim::local_xact_floor(shard, &decisions, databases.as_ref(), &home_head, self.log.as_ref()).await
            }.await;
            let open = match evidence {
                Ok(open) => open,
                Err(error) => {
                    tracing::warn!(code = %error.code, shard = shard.0, "The coordinator could not read trim evidence");
                    continue;
                }
            };
            let mut trim_floor = reader.lock_trim().await;
            if !trim_due(&root, since, last, reader.pinned(), open) {
                continue;
            }
            if let Err(error) = trim_floor.check_trim(root.frontier) {
                tracing::debug!(code = %error.code, shard = shard.0, "The owner deferred the shard's trim");
                continue;
            }
            if let Err(error) = self.home.begin_trim(shard, reader.epoch(), root.frontier) {
                tracing::debug!(code = %error.code, shard = shard.0, "Home deferred the shard's trim");
                continue;
            }
            trim_floor.advance_retained(root.frontier);
            match databases.trim(database, &root, &home_head).await {
                Ok(()) => { self.trimmed.insert(shard, root.through); }
                Err(error) => tracing::warn!(code = %error.code, database = %database, shard = shard.0,
                    "A shard's own log was not trimmed below its root; the next root of roots tries again"),
            }
        }
    }

    pub(super) async fn check_home_xact_trim(&self) -> Result<()> {
        let home = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        if self.home.root_open_hold(ShardId::HOME, None).await?.is_some() {
            return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNLISTED, "The checkpoint would trim Home's unsettled Held"));
        }
        let decisions = self.log.tail(ShardId::HOME, Version(0), Version(u64::MAX)).await?;
        let open = crate::multi::trim::local_xact_floor(
            ShardId::HOME, &decisions, self.own.as_ref(), &home, self.log.as_ref(),
        ).await?;
        if open.is_some() {
            return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNLISTED, "A participant still needs its coordinator's Xact"));
        }
        Ok(())
    }

    /// The lowest durable root among the owners whose listed root does not cover `requested` (SHARD-v2 R60 RC5): a history floor
    /// raise goes no higher, since a declared loss of that owner may cut the database back to its root. An owner whose writer runs
    /// here and lags is flushed first, so only an owner seated on another node holds a raise back; it is posted the flush that
    /// lifts the hold. Home and every owner writing its own database count; a shard whose stream is in home's log is home's
    /// history. `None` where every owner's root covers `requested`.
    pub(crate) async fn owner_root_floor(&mut self, requested: Version) -> Result<Option<(ShardId, Version)>> {
        let placement = self.home.placement();
        let owners: Vec<ShardId> = placement.own_streams().map(|(shard, _)| shard)
            .filter(|shard| !placement.ranges_of(*shard).is_empty()).chain([ShardId::HOME]).collect();
        if owners.iter().any(|shard| self.writers.contains_key(shard) && !self.home.root_covers(*shard, requested)) {
            let root = self.flush_all().await?;
            self.home.roots_listed(std::slice::from_ref(&root));
        }
        let mut floor: Option<(ShardId, Version)> = None;
        for shard in owners.into_iter().filter(|shard| !self.home.root_covers(*shard, requested)) {
            self.home.flush_through(shard, requested);
            let at = self.home.listed_frontier(shard).unwrap_or(Version(0));
            if floor.is_none_or(|(_, held)| at < held) {
                floor = Some((shard, at));
            }
        }
        Ok(floor)
    }

    /// Flushes every shard into its own catalog and publishes the root of roots listing them (SHARD-v1 §8 "Flush").
    /// Returns home's entry: the log position of the `RootPublish` is one past its `through`.
    pub async fn flush_all(&mut self) -> Result<ShardRoot> {
        self.rest().await?;
        let shards: Vec<ShardId> = self.writers.iter()
            .filter(|(shard, writer)| **shard != ShardId::HOME && !writer.places().is_empty())
            .map(|(shard, _)| *shard).collect();
        for shard in shards {
            self.flush_shard(shard).await?;
        }
        self.publish().await
    }
}

pub(super) async fn publish_home_checkpoint(core: &mut WriterCore, _epoch: rtdb_writer::AppendAuthority) -> Result<()> {
    let home_epoch = core.home_writer_epoch()?;
    LifecycleStream::publish_home_checkpoint(core, home_epoch).await
}

impl Sharded {
    pub(super) async fn flush_ordered(&mut self, core: &mut dyn LifecycleStream) -> Result<Option<logkeeper_contract::Lsn>> {
        // A flush re-reads the lineage chain's ledgers, as today's cut does, so no version an entry written before it
        // erases reaches the shards' files; the refresh hands them to the flush.
        self.refresh_order_masks(core).await?;
        core.finish_owed_for_flush().await?;
        self.install_mask_reading(core.erasure_reader());
        let mut root = self.flush_all().await?;
        root = self.cut_ordered_roots(core, root).await?;
        self.ordered_rooted(core).await;
        self.trim_ordered_home(core).await;
        // SHARD-v2 R60 P1 K-a: once P2′ holds past a `Place`, every owner folds its carries. A failure folds nothing and the next flush
        // round tries again.
        let checkpoint = rtdb_fold_persisted::durable_roots::newest_checkpointed_frontier(core.unit_store().as_ref(), core.database()).await;
        let folded = match checkpoint {
            Ok(checkpoint) => self.fold_settled_carries(checkpoint).await,
            Err(error) => Err(error),
        };
        if let Err(error) = folded {
            tracing::warn!(code = %error.code.name, database = %core.database(), "The settled carries were not folded; the next flush round tries again");
        }
        Ok(Some(logkeeper_contract::Lsn(root.through.0 + 1)))
    }

    pub(super) async fn enforce_ordered_flush(&mut self, core: &mut dyn LifecycleStream) -> Result<()> {
        self.scan_unmoved_cells().await?;
        if !self.flush_pending() {
            return Ok(());
        }
        self.refresh_order_masks(core).await?;
        core.finish_owed_for_flush().await?;
        self.install_mask_reading(core.erasure_reader());
        if let Some(root) = self.enforce_flush().await? {
            self.cut_ordered_roots(core, root).await?;
            self.ordered_rooted(core).await;
            self.trim_ordered_home(core).await;
        }
        Ok(())
    }

    async fn trim_ordered_home(&mut self, core: &mut dyn LifecycleStream) {
        // Home's checkpoint stores the bound and first declaration version. Replay needs the owner records until Restored.
        if self.home.loss_roster_is_open() || !self.home.declared_losses().is_empty() {
            return;
        }
        let reader = self.writer(ShardId::HOME).map(ShardWriter::reader);
        let retention = match &reader {
            Some(reader) => Some(reader.lock_trim().await),
            None => None,
        };
        if let Some(retention) = &retention
            && retention.require_retention_ready().is_err()
        {
            return;
        }
        // A reader pinned on home (SHARD-v2 ix-interface 2) holds its log: the next flush round trims it.
        if self.pinned(ShardId::HOME) || self.home.handoff_trim_blocked() {
            return;
        }
        // X9 (SHARD-v2 §4): home's log holds the `Xact` of every transaction home coordinates, kept until every
        // participant's copy is durable. The drop is by the newest checkpoint, so it waits for the last such transaction.
        if let Err(error) = self.check_home_xact_trim().await
        {
            tracing::debug!(code = %error.code, "The home coordinator cannot trim its retained decisions yet");
            return;
        }
        let result = async {
            core.publish_home_checkpoint(self.home().home_epoch().0).await?;
            core.drop_checkpointed_segments().await
        }.await;
        if let Err(error) = result {
            tracing::warn!(code = %error.code, database = %core.database(),
                "Home's log was not trimmed below its root; the next flush round tries again");
        }
    }

    async fn cut_ordered_roots(&mut self, core: &mut dyn LifecycleStream, root: ShardRoot) -> Result<ShardRoot> {
        let mut root = root;
        for _ in 0..rtdb_writer::flush::DROP_ATTEMPTS {
            self.refresh_order_masks(core).await?;
            if !self.roots_overtaken() {
                return Ok(root);
            }
            root = self.flush_all().await?;
        }
        Err(Anomaly::from_code(rtdb_writer::errors::ROOT_OVERTAKEN,
            "Erase ledger entries kept landing while the shards' roots were written; the roots are cut again later"))
    }

    async fn ordered_rooted(&mut self, core: &mut dyn LifecycleStream) {
        if let Some(mark) = self.take_unrooted() {
            core.masked_unrooted(&mark);
        }
        if let Err(error) = core.cover_unrooted().await {
            tracing::error!(code = %error.code, database = %core.database(),
                "An erase newer than the versions a root holds could not be run for it");
        }
        if let Err(error) = self.order_punctures(core).await {
            tracing::warn!(code = %error.code, database = %core.database(),
                "The punctures of the chain's erase jobs were not logged; the next root logs them");
        }
    }

    async fn order_punctures(&mut self, core: &mut dyn LifecycleStream) -> Result<()> {
        let ancestors = core.durable_head().meta.ancestors().iter()
            .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = core.chain_of(ancestors).await?;
        let (store, domain, database) = (Arc::clone(core.unit_store()), core.domain().to_owned(), core.database());
        for issuer in chain {
            for erase in rtdb_fold_persisted::ledger::erase_ledger::unlogged_punctures(store.as_ref(), &domain, issuer, database).await? {
                let section = Framed::encode(&Punctured {
                    issuer: issuer.into(), erase: Version(erase),
                })?.into_untyped();
                self.append_home_sections(rtdb_history::Entry::new(vec![section])?).await?;
                let publication = core.flush_read().publications()?.publication();
                rtdb_fold_persisted::ledger::erase_ledger::record_logged_puncture(publication.store.as_ref(), &domain, issuer, erase, database).await?;
                publication.keys.publish().await?;
            }
        }
        Ok(())
    }

    pub(super) fn install_mask_reading(&self, reader: &rtdb_fold_persisted::ledger::erase_ledger::ErasureReader) {
        self.erasures(reader.current(), reader.read_mark());
    }

    pub(super) async fn refresh_order_masks(&self, core: &mut dyn LifecycleStream) -> Result<()> {
        core.refresh_order_masks().await?;
        self.install_mask_reading(core.erasure_reader());
        core.publish_masked_read();
        Ok(())
    }
}
