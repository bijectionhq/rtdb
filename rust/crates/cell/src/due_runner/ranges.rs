//! Ownership and reconciliation of the due queue ranges assigned to this process.

use super::*;

impl DueRunner {
    /// Starts a tenure for each shard this node now ranks first for, and stops each tenure whose shard it no longer
    /// owns or whose split changed.
    pub(super) async fn review_shards(
        self: &Arc<Self>,
        held: &mut BTreeMap<DueShard, HeldShard>,
        tenures: &mut JoinSet<(DueShard, u64)>,
        next_tenure: &mut u64,
        review_ranges: &watch::Sender<()>,
        cancellation: &CancellationToken,
    ) {
        let shards = match self.registers.timers().shards(&self.pool).await {
            Ok(shards) => shards,
            Err(error) => {
                tracing::warn!(code = %error.code.name, "Could not read the due queue's shards");
                return;
            }
        };
        let now = crate::wall_millis(self.wall.as_ref());
        let owned: BTreeMap<DueShard, bool> = shards
            .into_iter()
            .filter(|(shard, _)| self.ownership.owns(&shard.rank_key(&self.pool), now))
            .collect();
        held.retain(|shard, tenure| {
            let keep = owned.get(shard) == Some(&tenure.split) && !tenure.stop.is_cancelled();
            if !keep {
                tenure.stop.cancel();
            }
            keep
        });
        for (shard, split) in owned {
            if held.contains_key(&shard) {
                continue;
            }
            *next_tenure += 1;
            let tenure = *next_tenure;
            let stop = cancellation.child_token();
            let (runner, stopping, owned_shard) = (Arc::clone(self), stop.clone(), shard.clone());
            let review_range = review_ranges.subscribe();
            tenures.spawn(async move {
                runner.run_shard(owned_shard.clone(), split, stopping, review_range).await;
                (owned_shard, tenure)
            });
            held.insert(shard, HeldShard { split, tenure, stop });
        }
    }

    /// One tenure of an owned shard. Acquisition reconciles this shard alone: [`DueRegisters::rebuild`] publishes what its
    /// summary announced and pages its queue; nothing else in the pool is listed. The tenure ends when the node no longer
    /// ranks first for the shard (asked before every batch and again before every fire in it), when a review stops it, or
    /// at cancellation. Whatever it has not fired is still queued, so the next owner fires it.
    ///
    /// [`DueRegisters::rebuild`]: crate::due_queue::DueRegisters::rebuild
    pub(super) async fn run_shard(
        self: Arc<Self>, shard: DueShard, mut split: bool, stop: CancellationToken, mut review_range: watch::Receiver<()>,
    ) {
        let timers = self.registers.timers();
        let notices = self.registers.timer_notices();
        let mut invitations = notices.subscribe(&self.pool, &shard);
        let rank_key = shard.rank_key(&self.pool);
        let mut deadlines: BTreeMap<String, DueWork> = BTreeMap::new();
        let mut seen = None;
        let mut repair = true;
        match timers.summary_tag(&self.pool, &shard, None).await {
            Ok(tag) => match timers.rebuild(&self.pool, &shard).await {
                Ok(work) => {
                    seen = tag;
                    deadlines.extend(work.into_iter().map(|work| (work.key(), work)));
                    repair = false;
                }
                Err(error) => tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not reconcile an acquired due shard"),
            },
            Err(error) => tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not read the acquired due shard's summary"),
        }
        let mut cursor = None;
        loop {
            let next = deadlines.first_key_value().map(|(_, work)| work.marker.at);
            tokio::select! {
                _ = stop.cancelled() => break,
                () = self.until_wall(next) => {
                    let now = crate::wall_millis(self.wall.as_ref());
                    if !self.ownership.owns(&rank_key, now) {
                        break;
                    }
                    let mut ready = Vec::new();
                    while ready.len() < FIRE_BATCH
                        && deadlines.first_key_value().is_some_and(|(_, work)| work.marker.at <= now)
                    {
                        ready.extend(deadlines.pop_first().map(|(_, work)| work));
                    }
                    if !split && deadlines.first_key_value().is_some_and(|(_, work)| work.marker.at <= now) {
                        split = timers.split(&self.pool, &shard).await.unwrap_or_else(|error| {
                            tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not split a due shard");
                            false
                        });
                    }
                    let mut ranks_first = true;
                    for work in ready {
                        if stop.is_cancelled() {
                            break;
                        }
                        if !self.ownership.owns(&rank_key, crate::wall_millis(self.wall.as_ref())) {
                            ranks_first = false;
                            break;
                        }
                        if let Err(error) = self.fire_work(&work, split).await {
                            tracing::warn!(code = %error.code, key = %work.marker.key(), "Could not fire a due invitation");
                        }
                    }
                    if let Err(error) = timers.refresh_summary(&self.pool, &shard, None).await {
                        tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not refresh a due shard's summary");
                    }
                    if !ranks_first {
                        break;
                    }
                }
                event = invitations.recv() => match event {
                    Ok((work, armed)) => {
                        let key = work.key();
                        if armed {
                            deadlines.insert(key, work);
                        } else {
                            deadlines.remove(&key);
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        cursor = None;
                        repair = true;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                changed = review_range.changed() => {
                    if changed.is_err() { break; }
                    if !repair {
                        match timers.summary_tag(&self.pool, &shard, seen.as_ref()).await {
                            Ok(observed) if observed != seen => {
                                seen = observed;
                                repair = true;
                            }
                            Ok(_) => {}
                            Err(error) => tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not read the due shard's revision"),
                        }
                    }
                    if repair {
                        match timers.repair_page(&self.pool, &shard, cursor.clone(), next).await {
                            Ok(page) => {
                                cursor = page.through.clone();
                                repair = cursor.is_some();
                                apply_repair_page(&mut deadlines, page);
                            }
                            Err(error) => tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not reconcile a due shard range"),
                        }
                    }
                    if split && deadlines.is_empty()
                        && let Err(error) = timers.merge_if_empty(&self.pool, &shard).await
                    {
                        tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not merge an empty due shard");
                    }
                },
            }
        }
        notices.unsubscribe(&self.pool, &shard, invitations);
    }
}
