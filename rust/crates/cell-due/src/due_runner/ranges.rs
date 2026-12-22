//! Ownership and reconciliation of the due queue ranges assigned to this process.

use super::*;

impl DueRunner {
    /// Revoke admission, never outstanding fires, on a rank or split change.
    pub(super) fn review_buckets(
        &self, shards: Vec<(DueBucket, bool)>, held: &BTreeMap<DueBucket, HeldBucket>,
        pending: &mut VecDeque<(DueBucket, bool)>, rotations: &mut BTreeMap<DueBucket, Rotation>,
    ) {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let mut owned: BTreeMap<DueBucket, bool> = shards
            .into_iter()
            .filter(|(shard, _)| self.ownership.owns(&shard.rank_key(&self.pool), now))
            .collect();
        for (shard, bucket) in held {
            if owned.remove(shard) != Some(bucket.grant.split) {
                bucket.grant.stop.cancel();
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

    /// Return the exact child to the director even on revocation. A later
    /// acquisition takes it back before subscribing or scanning from page one.
    pub(super) async fn serve_bucket(
        self: Arc<Self>, shard: DueBucket, grant: BucketGrant, ranges: watch::Receiver<RangeRevisions>,
        lease: Arc<WorkerLease>, mut rotation: Rotation, mut standby: Option<Standby>,
    ) -> (DueBucket, Rotation, Option<Standby>, Arc<WorkerLease>) {
        self.run_bucket(shard.clone(), grant.split, &grant.stop, ranges, &mut standby, &lease, &mut rotation).await;
        (shard, rotation, standby, lease)
    }

    pub(super) fn observe_delivery(&self, pool: &Semaphore) {
        if pool.available_permits() == 0 {
            self.saturation.notify_waiters();
        }
    }

    /// Register before sampling so even a short observed burst survives the
    /// initial listing budget. A later tenure starts with a fresh registration.
    pub(super) async fn pressure(&self, extra_intervals: u32) {
        let burst = self.saturation.notified();
        tokio::pin!(burst);
        burst.as_mut().enable();
        let full = || self.capacity.available_permits() == 0 || self.promotions.available_permits() == 0;
        let initially_full = full();
        tokio::time::sleep(BUCKET_REVIEW_EVERY * extra_intervals.saturating_add(1)).await;
        // A reservation can exhaust capacity before its recipient is polled.
        while !initially_full && !full() {
            tokio::select! {
                biased;
                () = &mut burst => return,
                () = tokio::time::sleep(BUCKET_REVIEW_EVERY) => (),
            }
        }
    }

    pub(super) async fn promotion_after_join(
        &self, standby: &mut Option<Standby>,
    ) -> Arc<tokio::sync::OwnedSemaphorePermit> {
        if let Some(child) = standby.as_mut() {
            let _ = child.task.join_next().await;
            // Do not transfer a joined charge past older process waiters.
            *standby = None;
        } else {
            self.monotonic.sleep(BUCKET_REVIEW_EVERY).await;
        }
        let charge = Arc::clone(&self.promotions).acquire_owned().await.expect("promotion capacity open");
        self.observe_delivery(&self.promotions);
        Arc::new(charge)
    }

    /// One tenure of an owned shard. Acquisition reconciles this shard alone: [`DueRegisters::repair_page`] publishes what its
    /// summary announced and pages its queue; nothing else in the pool is listed. The tenure ends when the node no longer
    /// ranks first for the shard (asked before every batch and again before every fire in it), when a review stops it, or
    /// at cancellation. Whatever it has not fired is still queued, so the next owner fires it.
    ///
    /// [`DueRegisters::repair_page`]: crate::due_queue::DueRegisters::repair_page
    async fn run_bucket(
        self: &Arc<Self>, shard: DueBucket, mut split: bool, stop: &CancellationToken, mut review_range: watch::Receiver<RangeRevisions>,
        standby: &mut Option<Standby>, lease: &Arc<WorkerLease>,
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
        let Rotation { fire_after, announcement_after, extra_intervals } = hints;
        let mut prefer_repair = false;
        let mut retry_repair = false;
        let pressure = self.pressure(*extra_intervals);
        tokio::pin!(pressure);
        let mut scanned = false;
        let mut sweeping = false;
        while !stop.is_cancelled() {
            if !sweeping && merge && split && cursor.is_none() && deadlines.is_empty() {
                let merged = tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    () = &mut pressure => break,
                    result = timers.merge_if_empty(&self.pool, &shard) => result,
                };
                if let Err(error) = merged {
                    tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not merge an empty due shard");
                    repair_at = Some(tokio::time::Instant::from_std(self.monotonic.now().into_std()) + BUCKET_REVIEW_EVERY);
                }
            }
            merge = false;
            if let Some(child) = standby.as_ref() {
                deadlines.remove(&child.key);
            }
            let next = deadlines.first_key_value().map(|(_, work)| work.marker.at);
            // Freeze the cache itself. Nothing can replenish it during the sweep.
            if sweeping && next.is_none_or(|at| at > rtdb_cell_records::timing::wall_millis(self.wall.as_ref())) {
                break;
            }
            let repair_due = prefer_repair && repair_at.is_some_and(|at| at <= Instant::from_std(self.monotonic.now().into_std()));
            prefer_repair = true;
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                () = &mut pressure, if !sweeping => {
                    sweeping = true;
                    continue;
                }
                () = std::future::ready(()), if !sweeping && repair_due => (),
                () = Standby::joined(standby) => {
                    *standby = None;
                    rescan |= cursor.is_some();
                    repair_at = Some(Instant::from_std(self.monotonic.now().into_std()));
                    continue;
                }
                () = async { if !sweeping { self.until_wall(next).await; } } => {
                    let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
                    if !self.ownership.owns(&rank_key, now) {
                        break;
                    }
                    let ready = take_ready(&mut deadlines, fire_after, now);
                    if sweeping && ready.is_empty() { break; }
                    if !sweeping && !split && deadlines.first_key_value().is_some_and(|(_, work)| work.marker.at <= now) {
                        split = tokio::select! {
                            biased;
                            _ = stop.cancelled() => break,
                            () = &mut pressure => {
                                sweeping = true;
                                false
                            }
                            result = timers.split(&self.pool, &shard) => result.unwrap_or_else(|error| {
                                tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not split a due shard");
                                false
                            }),
                        };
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
                        let director = Arc::clone(&lease._director);
                        let mut fire = Box::pin(async move {
                            let _director = director;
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
                            charge = self.promotion_after_join(standby) => {
                                let mut task = JoinSet::new();
                                let held = Arc::clone(&charge);
                                task.spawn(async move {
                                    let _charge = held;
                                    fire.await;
                                });
                                *standby = Some(Standby { key, _charge: charge, task });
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
            let repaired = tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                () = &mut pressure => {
                    sweeping = true;
                    continue;
                }
                result = timers.repair_page(&self.pool, &shard, cursor.clone(), scan, announcement_after) => result,
            };
            match repaired {
                Ok(page) => {
                    if let Err(error) = continuations.observe(page.through.as_ref().map(|next| &next.continuation), None) {
                        tracing::warn!(code = %rtdb_value::error::Anomaly::from(error).code.name, shard = shard.as_str(), "A due queue continuation repeated");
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
                    tracing::warn!(code = %error.code, shard = shard.as_str(), "Could not reconcile a due shard range");
                    cursor = None;
                    continuations = Default::default();
                    listed.clear();
                    repair_at = Some(tokio::time::Instant::from_std(self.monotonic.now().into_std()) + BUCKET_REVIEW_EVERY);
                }
            }
        }
        // A fixed timeout can starve even a returning first scan. Budget
        // another interval on each interrupted acquisition of this prefix.
        if scanned {
            *extra_intervals = 0;
        } else if sweeping {
            *extra_intervals = extra_intervals.saturating_add(1);
        }
    }
}
