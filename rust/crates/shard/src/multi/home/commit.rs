//! Orders exclusive Home commits and installs the catalog root named by a commit.

use super::*;

impl Home {
    /// Appends `count` records of home's own stream as one group with the log to itself (SHARD-v1 §8 "Flush"): once no
    /// append runs and no global record home began is in flight, home takes `count` versions, which take no time, and
    /// the log positions they will land at, consecutive from the log's next; `build` makes the records from those
    /// `(version, log position)` slots, and they are appended alone, so nothing of another stream lies between them.
    /// Home's root publication needs that: its `RootPublish` names the log position of the record before it, which a
    /// group shared with other shards would not fix. Every other submission waits behind it and is drained after.
    /// Returns where the group landed, and what `build` returned beside the records.
    ///
    /// With `chain`, `(chain, from)`, the chain of the newest root and the log position after the record it covers, a
    /// group closing with a `RootPublish` appends it on its own once the records before it are durable, carrying
    /// `chain` linked over every frame from `from` through the record it covers, as today's flush links it
    /// (`FlushRead::chain_at`); the chain sealed is returned. Without one, the records' chains are appended as built.
    pub async fn append_exclusive<T, F, Fut>(
        self: &Arc<Self>, count: usize, chain: Option<([u8; 32], Lsn)>, build: F,
    ) -> Result<(Bound, T, Option<[u8; 32]>)>
    where
        F: FnOnce(Vec<(Version, Lsn)>) -> Fut,
        Fut: Future<Output = Result<(Vec<rtdb_history::Entry>, T)>>,
    {
        if count == 0 {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home appends no empty group"));
        }
        if count > GROUP_FRAMES {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home's exclusive group holds more frames than a group may"));
        }
        let (versions, first) = loop {
            let mut idle = std::pin::pin!(self.idle.notified());
            idle.as_mut().enable();
            {
                let mut state = self.lock();
                if !state.appending && state.begun.is_empty()
                    && state.outstanding.get(&ShardId::HOME).is_none_or(BTreeSet::is_empty)
                {
                    state.appending = true;
                    let epoch = state.sequencer.home_epoch();
                    let seat = Seat { shard: ShardId::HOME, epoch: epoch.0 };
                    let floor = state.previous.unwrap_or(Timestamp::MIN);
                    let asks = vec![GrantRequest::observed(floor, false); count];
                    match self.take(&mut state, seat, GlobalGate::Owner, &asks, false, &[]) {
                        Ok(grants) => break (grants.iter().map(|grant| grant.version).collect::<Vec<_>>(), self.log.next()),
                        Err(error) => {
                            state.appending = false;
                            self.idle.notify_waiters();
                            return Err(error);
                        }
                    }
                }
            }
            idle.await;
        };
        let slots: Vec<(Version, Lsn)> = versions.iter().enumerate().map(|(offset, version)| (*version, Lsn(first.0 + offset as u64))).collect();
        let built = build(slots.clone()).await;
        let appended = match built {
            Ok((mut records, value)) if records.len() == count => {
                let epoch = self.home_epoch();
                let batch = FrameBatch { terms: Default::default(), shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch, frames: Vec::new(), released: Vec::new() };
                // Each entry is a frame of section families (Pass B); an empty one is a `Beacon`.
                let logged = slots.iter().zip(records.iter()).map(|((version, at), sections)| {
                    coordinates(&batch, *version, *at).map(|coordinates| LoggedFrame::sections(coordinates, sections.clone()))
                }).collect::<Result<Vec<_>>>();
                match logged {
                    Ok(logged) => match self.append_rooted(logged, chain).await {
                        Ok((appended, Some(sealed))) => match records.pop().map(|last| sealed_root(last, sealed)).transpose() {
                            Ok(last) => {
                                records.extend(last);
                                Ok((appended, records, value, Some(sealed)))
                            }
                            Err(error) => Err(error),
                        },
                        Ok((appended, None)) => Ok((appended, records, value, None)),
                        Err(error) => Err(error),
                    },
                    Err(error) => Err(error),
                }
            }
            Ok(_) => Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home's exclusive group builds one record per slot")),
            Err(error) => {
                // Nothing was appended: every version is a hole.
                self.release(ShardId::HOME, &versions);
                self.lead().await;
                return Err(error);
            }
        };
        let result = {
            let mut state = self.lock();
            let last = versions[count - 1];
            state.appended = state.appended.max(last);
            let stream = state.streams.entry(ShardId::HOME).or_insert(last);
            *stream = (*stream).max(last);
            if let Some(outstanding) = state.outstanding.get_mut(&ShardId::HOME) {
                for version in &versions {
                    outstanding.remove(version);
                }
            }
            if appended.is_ok() {
                // No begun record is in flight while the group holds the log, so none resumes here.
                let armed = state.armed.len();
                state.passed(ShardId::HOME, last);
                if state.armed.len() != armed {
                    self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                }
            }
            match appended {
                Ok((HomeAppended { seal, upper }, records, value, sealed)) => {
                    for ((version, lsn), sections) in slots.iter().zip(records) {
                        state.forwarded.entry(ShardId::HOME).or_default()
                            .push(CommittedFrame { version: *version, lsn: *lsn, record: Record::Beacon, sections });
                    }
                    Ok((Bound { lsn: slots[count - 1].1, seal, through: last, upper }, value, sealed))
                }
                // Any of the group may be appended: home's stream goes on above its versions.
                Err(error) => Err(error),
            }
        };
        // Drains what queued meanwhile, and leaves the log idle.
        self.lead().await;
        result
    }

    /// Appends `logged`, home's exclusive group. With `chain`, a closing `RootPublish` that covers the record right
    /// before it is appended alone after the rest, its chain linked through that record; the group holds the log, so
    /// nothing lands between the two appends. Returns the last append's commit and the chain sealed.
    async fn append_rooted(
        &self, mut logged: Vec<LoggedFrame>, chain: Option<([u8; 32], Lsn)>,
    ) -> Result<(HomeAppended, Option<[u8; 32]>)> {
        // A `RootPublish` is a catalog section (Pass B).
        let closes = logged.len() > 1
            && logged.last().is_some_and(|frame| frame.sections.section(<rtdb_fold_persisted::sections::RootPublish as rtdb_value::schema::Schema>::NAME).is_some());
        let (Some((seed, from)), true) = (chain, closes) else {
            return self.append_versioned(logged).await.map(|appended| (appended, None));
        };
        let Some(mut root) = logged.pop() else { unreachable!("a closing RootPublish") };
        let Some(rtdb_fold_persisted::sections::RootPublish(publish)) = root.sections.decode_section()? else {
            unreachable!("a closing RootPublish")
        };
        let at = self.log.next().0 + logged.len() as u64;
        if publish.through.0.checked_add(1) != Some(at) || from.0 > at {
            return Err(Anomaly::from_code(rtdb_writer::errors::FLUSH_CHAIN, "Home's RootPublish covers another record than the one before it"));
        }
        self.append_versioned(logged).await?;
        let sealed = self.log.chain(seed, from, Lsn(publish.through.0)).await?;
        root.sections = sealed_root(std::mem::take(&mut root.sections), sealed)?;
        let appended = self.append_versioned(vec![root]).await?;
        Ok((appended, Some(sealed)))
    }
}
