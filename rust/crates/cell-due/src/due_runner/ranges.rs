//! Ownership and reconciliation of the due queue ranges assigned to this process.

use super::*;

impl DueRunner {
    /// Replace permission, never the worker or its outstanding fires, on a rank or split change.
    pub(super) fn review_buckets(
        &self, shards: Vec<(DueBucket, bool)>, held: &BTreeMap<DueBucket, HeldBucket>,
        pending: &mut VecDeque<(DueBucket, bool)>, rotations: &mut BTreeMap<DueBucket, Rotation>,
        cancellation: &CancellationToken,
    ) {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let mut owned: BTreeMap<DueBucket, bool> = shards
            .into_iter()
            .filter(|(shard, _)| self.ownership.owns(&shard.rank_key(&self.pool), now))
            .collect();
        for (shard, bucket) in held.iter() {
            let grant = bucket.grant.borrow();
            if owned.get(shard) != Some(&grant.split) {
                grant.stop.cancel();
            }
        }
        for (shard, bucket) in held {
            if let Some(split) = owned.remove(shard) {
                if bucket.grant.borrow().stop.is_cancelled() {
                    bucket.grant.send_replace(BucketGrant { split, stop: cancellation.child_token() });
                }
            }
        }
        rotations.retain(|shard, _| owned.contains_key(shard));
        // Keep surviving nominations in FIFO order. A split updates permission
        // in place. Removed children cannot survive as queued duplicates.
        pending.retain_mut(|(shard, split)| {
            let Some(current) = owned.remove(shard) else { return false };
            *split = current;
            true
        });
        pending.extend(owned);
        if pending.capacity() > pending.len().max(PROCESS_LIMIT).saturating_mul(2) {
            pending.shrink_to_fit();
        }
    }

    /// One foreground future and one standby for the whole worker lifetime.
    /// A blocked page or foreground cannot create another scanner on reacquisition.
    pub(super) async fn serve_bucket(
        self: Arc<Self>, shard: DueBucket, mut grants: watch::Receiver<BucketGrant>, ranges: watch::Receiver<RangeRevisions>,
        lease: Arc<WorkerLease>, mut rotation: Rotation,
    ) -> (DueBucket, Rotation, Arc<WorkerLease>) {
        let mut standby = JoinSet::new();
        let mut standby_key = String::new();
        loop {
            let grant = grants.borrow_and_update().clone();
            if !grant.stop.is_cancelled() {
                self.run_bucket(shard.clone(), grant.split, &grant.stop, ranges.clone(), &mut standby, &mut standby_key, &lease, &mut rotation).await;
                // Local rank checks can end admission before the next directory review.
                grant.stop.cancel();
            }
            if standby.is_empty() {
                if matches!(grants.has_changed(), Ok(true)) { continue; }
                break;
            }
            tokio::select! {
                changed = grants.changed() => if changed.is_err() { break; },
                Some(_) = standby.join_next() => (),
            }
        }
        while standby.join_next().await.is_some() {}
        (shard, rotation, lease)
    }

    /// One tenure of an owned shard. Acquisition reconciles this shard alone: [`DueRegisters::repair_page`] publishes what its
    /// summary announced and pages its queue; nothing else in the pool is listed. The tenure ends when the node no longer
    /// ranks first for the shard (asked before every batch and again before every fire in it), when a review stops it, or
    /// at cancellation. Whatever it has not fired is still queued, so the next owner fires it.
    ///
    /// [`DueRegisters::repair_page`]: crate::due_queue::DueRegisters::repair_page
    async fn run_bucket(
        self: &Arc<Self>, shard: DueBucket, mut split: bool, stop: &CancellationToken, mut review_range: watch::Receiver<RangeRevisions>,
        standby: &mut JoinSet<bool>, standby_key: &mut String, lease: &Arc<WorkerLease>,
        hints: &mut Rotation,
    ) {
        let timers = self.registers.timers();
        let notices = self.registers.timer_notices();
        let mut subscription = notices.subscribe(&self.pool, &shard);
        let invitations = subscription.receiver.as_mut().expect("live subscription");
        let rank_key = shard.rank_key(&self.pool);
        let mut deadlines: BTreeMap<String, DueWork> = BTreeMap::new();
        let children = shard.children();
        let revisions = |ranges: &RangeRevisions| {
            (ranges.get(&shard).copied(), children.as_ref().map(|children| children.each_ref().map(|child| ranges.get(child).copied())))
        };
        let mut seen = revisions(&review_range.borrow_and_update());
        let mut repair_at = Some(tokio::time::Instant::from_std(self.monotonic.now().into_std()));
        let mut scan = QueueScan::Acquire;
        let mut rescan = false;
        let mut cursor = None;
        let mut continuations = rtdb_blob::object::ListingCursors::default();
        let mut listed = BTreeSet::new();
        let mut merge = false;
        let Rotation { fire_after, announcement_after } = hints;
        let mut prefer_repair = false;
        let mut retry_repair = false;
        let mut rotation = Instant::now() + BUCKET_REVIEW_EVERY;
        let mut scanned = false;
        let mut remaining = None;
        while !stop.is_cancelled() {
            if merge && split && cursor.is_none() && deadlines.is_empty() {
                if let Err(error) = timers.merge_if_empty(&self.pool, &shard).await {
                    tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not merge an empty due shard");
                    repair_at = Some(tokio::time::Instant::from_std(self.monotonic.now().into_std()) + BUCKET_REVIEW_EVERY);
                }
            }
            merge = false;
            if !standby.is_empty() {
                deadlines.remove(&*standby_key);
            }
            let next = deadlines.first_key_value().map(|(_, work)| work.marker.at);
            // A timer alone must not keep restarting a slow first page.
            // At saturation allow a finite sweep of the cached ready keys
            // after the first pass, without replenishing it on arrivals.
            if scanned && Instant::now() >= rotation && standby.is_empty() {
                if self.capacity.available_permits() == 0 {
                    remaining.get_or_insert(deadlines.len());
                } else {
                    rotation = Instant::now() + BUCKET_REVIEW_EVERY;
                }
            }
            if remaining.is_some() && standby.is_empty()
                && (remaining == Some(0) || next.is_none_or(|at| at > rtdb_cell_records::timing::wall_millis(self.wall.as_ref())))
            {
                break;
            }
            let repair_due = prefer_repair && repair_at.is_some_and(|at| at <= Instant::from_std(self.monotonic.now().into_std()));
            prefer_repair = true;
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                () = std::future::ready(()), if repair_due => (),
                Some(_) = standby.join_next(), if !standby.is_empty() => {
                    rescan |= cursor.is_some();
                    repair_at = Some(Instant::from_std(self.monotonic.now().into_std()));
                    continue;
                }
                () = self.until_wall(next) => {
                    let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
                    if !self.ownership.owns(&rank_key, now) {
                        break;
                    }
                    let ready = take_ready(&mut deadlines, fire_after, now);
                    if let Some(left) = &mut remaining {
                        *left = left.saturating_sub(ready.len());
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
                        if !self.ownership.owns(&rank_key, rtdb_cell_records::timing::wall_millis(self.wall.as_ref())) {
                            ranks_first = false;
                            break;
                        }
                        let runner = Arc::clone(self);
                        let key = work.key();
                        let charge = Arc::clone(lease);
                        let mut fire = Box::pin(async move {
                            let _charge = charge;
                            if let Err(error) = runner.fire_work(&work, split).await {
                                tracing::warn!(code = %error.code, key = %work.marker.key(), "Could not fire a due invitation");
                                return false;
                            }
                            true
                        });
                        tokio::select! {
                            biased;
                            returned = &mut fire => {
                                if !returned {
                                    repair_at.get_or_insert_with(|| Instant::from_std(self.monotonic.now().into_std()) + BUCKET_REVIEW_EVERY);
                                }
                            }
                            () = async {
                                if standby.is_empty() {
                                    self.monotonic.sleep(BUCKET_REVIEW_EVERY).await;
                                } else {
                                    // Both slots occupied. Either return lets the
                                    // next nomination run, even out of order.
                                    let _ = standby.join_next().await;
                                }
                            } => {
                                *standby_key = key;
                                standby.spawn(fire);
                            }
                        }
                    }
                    // Removal can leave the summary early, including when a stale
                    // generation was simply deleted without a revision change.
                    // Finish any in-flight scan, then recompute from page one.
                    rescan |= cursor.is_some();
                    repair_at.get_or_insert_with(|| tokio::time::Instant::from_std(self.monotonic.now().into_std()));
                    merge = true;
                    if !ranks_first {
                        break;
                    }
                    continue;
                }
                () = tokio::time::sleep_until(rotation), if scanned && remaining.is_none() && standby.is_empty() => continue,
                changed = async {
                    review_range.wait_for(|ranges| revisions(ranges) != seen).await.map(|ranges| revisions(&ranges))
                } => {
                    let Ok(latest) = changed else { break; };
                    if latest.0 != seen.0 {
                        rescan |= cursor.is_some();
                        repair_at = Some(tokio::time::Instant::from_std(self.monotonic.now().into_std()));
                    }
                    merge |= latest.1 != seen.1;
                    seen = latest;
                    continue;
                },
                event = invitations.recv() => match event {
                    Ok((work, armed)) => {
                        let key = work.key();
                        if armed {
                            if cursor.is_some() {
                                listed.insert(key.clone());
                            }
                            deadlines.insert(key, work);
                        } else {
                            deadlines.remove(&key);
                            merge = true;
                        }
                        continue;
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        rescan |= cursor.is_some();
                        repair_at = Some(tokio::time::Instant::from_std(self.monotonic.now().into_std()));
                        continue;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                () = async {
                    match repair_at {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => (),
            }
            prefer_repair = false;
            match timers.repair_page(&self.pool, &shard, cursor.clone(), scan, announcement_after).await {
                Ok(page) => {
                    if let Err(error) = continuations.observe(page.through.as_ref().map(|next| &next.continuation), None) {
                        scanned = true;
                        tracing::warn!(%error, shard = shard.as_str(), "A due queue continuation repeated");
                        cursor = None;
                        continuations = Default::default();
                        listed.clear();
                        repair_at = Some(tokio::time::Instant::from_std(self.monotonic.now().into_std()) + BUCKET_REVIEW_EVERY);
                        continue;
                    }
                    retry_repair |= page.retry_repair;
                    cursor = page.through;
                    rescan |= page.rescan;
                    for work in page.work {
                        let key = work.key();
                        listed.insert(key.clone());
                        deadlines.insert(key, work);
                    }
                    scanned |= cursor.is_none();
                    merge = cursor.is_none();
                    repair_at = (cursor.is_some() || rescan).then(|| tokio::time::Instant::from_std(self.monotonic.now().into_std()));
                    if cursor.is_none() {
                        // Provider order is opaque. Only a complete, unchanged scan
                        // can drop cached nominations missing from the listing.
                        if !rescan {
                            deadlines.retain(|key, _| listed.contains(key));
                        }
                        listed.clear();
                        continuations = Default::default();
                        if retry_repair {
                            scan = QueueScan::Acquire;
                            repair_at = Some(Instant::from_std(self.monotonic.now().into_std()) + BUCKET_REVIEW_EVERY);
                            retry_repair = false;
                        } else {
                            scan = QueueScan::Repair;
                        }
                        rescan = false;
                    }
                }
                Err(error) => {
                    scanned = true;
                    tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not reconcile a due shard range");
                    cursor = None;
                    continuations = Default::default();
                    listed.clear();
                    repair_at = Some(tokio::time::Instant::from_std(self.monotonic.now().into_std()) + BUCKET_REVIEW_EVERY);
                }
            }
        }
    }
}
