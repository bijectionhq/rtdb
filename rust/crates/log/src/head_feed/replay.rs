use super::*;

pub struct HeadReplayTail {
    pub shard: String,
    pub sequence: u64,
    pub base: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeadReplayPoint {
    pub fragment: usize,
    pub sequence: u64,
}

pub struct HeadReplayPage {
    pub changes: Vec<(HeadReplayPoint, HeadChange)>,
    pub more: bool,
}

#[derive(Debug)]
pub struct ReplayHistoryLoss {
    pub shard: String,
    pub floor: u64,
}

pub struct HeadReplayPlan {
    fragments: Vec<Fragment>,
    floors: BTreeMap<String, u64>,
}

struct Fragment {
    shard: String,
    after: u64,
    through: u64,
}

impl HeadReplayPlan {
    pub fn floors(&self) -> &BTreeMap<String, u64> { &self.floors }
}

impl HeadFeed {
    pub async fn sample(&self, scope: &Scope, intervals: &[FeedInterval]) -> Result<Vec<HeadReplayTail>, HeadFeedError> {
        let ranges = shard_ranges(intervals);
        let mut visit: Vec<_> = root_shards().into_iter().map(|shard| (shard, 0)).collect();
        let summary = self.summary(&scope.pool, intervals).await.map_err(refused)?;
        let mut tails = Vec::new();
        let mut expanded = Vec::new();
        while let Some((shard, base)) = visit.pop() {
            if !intersects(&shard, &ranges) { continue; }
            let key = state_key(&scope.pool, &shard);
            let (state, expected) = self.state(&key).await.map_err(refused)?;
            if expected == Condition::Absent { continue; }
            if state.split {
                visit.extend([(format!("{shard}1"), state.child_base[1]), (format!("{shard}0"), state.child_base[0])]);
                expanded.push((key, state.route));
            }
            tails.push(HeadReplayTail { shard, sequence: state.tail, base: Some(base) });
        }
        // A fold and reopen can reuse a child while the sample is descending.
        for (key, route) in expanded.into_iter().rev() {
            let (state, _) = self.state(&key).await.map_err(refused)?;
            if !state.split || state.route != route { return Err(HeadFeedError::Refused(Refusal::Busy)); }
        }
        for interval in intervals {
            let (shard, sequence) = summary.checkpoint(interval).map_err(refused)?;
            tails.push(HeadReplayTail { shard, sequence, base: None });
        }
        Ok(tails)
    }

    pub async fn plan_replay(
        &self, scope: &Scope, interval: &FeedInterval, after: &BTreeMap<String, u64>, through: &[HeadReplayTail],
    ) -> Result<HeadReplayPlan, HeadFeedError> {
        let ranges = shard_ranges(std::slice::from_ref(interval));
        let direct = through.iter().filter_map(|tail| tail.base.map(|base| (tail.shard.as_str(), (base, tail.sequence))))
            .collect::<BTreeMap<_, _>>();
        if direct.keys().any(|shard| !valid_shard(shard) || !intersects(shard, &ranges)
            || shard.len() > 2 && !direct.contains_key(&shard[..shard.len() - 1]))
            || direct.iter().any(|(shard, (base, through))| base > through || shard.len() == 2 && *base != 0
                || after.get(*shard).is_some_and(|after| after > through))
            || after.iter().any(|(shard, sequence)| *sequence != 0 && valid_shard(shard)
                && (!intersects(shard, &ranges) || !direct.contains_key(&shard[..2])))
        {
            return Err(HeadFeedError::Refused(Refusal::InvalidBasis));
        }
        enum Visit {
            Horizon(String),
            Range(Fragment),
            Emit(Fragment),
        }

        let mut visit: Vec<_> = root_shards().into_iter().map(Visit::Horizon).collect();
        let mut states: BTreeMap<String, State> = BTreeMap::new();
        let mut plan = HeadReplayPlan { fragments: Vec::new(), floors: BTreeMap::new() };
        while let Some(work) = visit.pop() {
            let fragment = match work {
                Visit::Horizon(shard) => {
                    let Some(&(base, through)) = direct.get(shard.as_str()) else { continue; };
                    visit.extend([Visit::Horizon(format!("{shard}1")), Visit::Horizon(format!("{shard}0"))]);
                    Fragment { shard, after: base, through }
                }
                Visit::Range(fragment) => {
                    if fragment.after == fragment.through
                        || after.get(&fragment.shard).is_some_and(|after| *after >= fragment.through)
                    { continue; }
                    fragment
                }
                Visit::Emit(fragment) => {
                    plan.fragments.push(fragment);
                    continue;
                }
            };
            let Fragment { shard, after: base, through } = fragment;
            if !intersects(&shard, &ranges) { continue; }
            let start = after.get(&shard).copied().unwrap_or_default().max(base).min(through);
            if let std::collections::btree_map::Entry::Vacant(slot) = states.entry(shard.clone()) {
                let state = self.replay_state(&scope.pool, &shard).await?;
                if state.is_none() && through != 0 { return Err(history_loss(&shard, 0)); }
                let state = state.unwrap_or_default();
                plan.floors.insert(shard.clone(), state.replay_floor);
                slot.insert(state);
            }
            let state = &states[&shard];
            let floor = state.replay_floor;
            if start < floor { return Err(history_loss(&shard, floor)); }
            if through > state.tail { return Err(HeadFeedError::Refused(Refusal::InvalidBasis)); }
            let lost = || history_loss(&shard, floor);

            let mut pieces = Vec::new();
            let mut start = start;
            let first_fold = state.replay_folds.partition_point(|fold| *fold <= start);
            for &sequence in state.replay_folds[first_fold..].iter().take_while(|fold| **fold <= through) {
                if sequence - 1 > start {
                    pieces.push(Visit::Emit(Fragment { shard: shard.clone(), after: start, through: sequence - 1 }));
                }
                let (bytes, _) = self.0.get(&entry_key(&scope.pool, &shard, sequence)).await.map_err(refused)?
                    .ok_or_else(&lost)?;
                let fold = Folded::decode(&bytes).map_err(|_| lost())?.ok_or_else(&lost)?;
                for side in 0..2 {
                    pieces.push(Visit::Range(Fragment {
                        shard: format!("{shard}{side}"), after: fold.after[side], through: fold.through[side],
                    }));
                }
                start = sequence;
            }
            if start < through {
                pieces.push(Visit::Emit(Fragment { shard, after: start, through }));
            }
            visit.extend(pieces.into_iter().rev());
        }
        Ok(plan)
    }

    pub async fn read_replay(
        &self, scope: &Scope, interval: &FeedInterval, plan: &HeadReplayPlan, after: Option<HeadReplayPoint>, limit: usize,
    ) -> Result<HeadReplayPage, HeadFeedError> {
        if limit == 0 || after.is_some_and(|point| plan.fragments.get(point.fragment)
            .is_none_or(|fragment| point.sequence <= fragment.after || point.sequence > fragment.through))
        {
            return Err(HeadFeedError::Refused(Refusal::InvalidBasis));
        }
        let mut changes = Vec::new();
        for (index, fragment) in plan.fragments.iter().enumerate().skip(after.map_or(0, |point| point.fragment)) {
            let start = after.filter(|point| point.fragment == index).map_or(fragment.after, |point| point.sequence);
            let shard = &fragment.shard;
            for sequence in (start..fragment.through).map(|previous| previous + 1) {
                let lost = || history_loss(shard, plan.floors[shard]);
                let Some((bytes, _)) = self.0.get(&entry_key(&scope.pool, shard, sequence)).await.map_err(refused)? else {
                    let floor = self.replay_state(&scope.pool, shard).await?
                        .map_or(plan.floors[shard], |state| state.replay_floor);
                    return Err(history_loss(shard, floor));
                };
                let entry = FeedEntry::decode(&bytes).ok_or_else(&lost)?;
                if entry.key.is_empty() || entry.key.len() > MAX_FEED_KEY || !in_shard(entry.key, shard) {
                    return Err(lost());
                }
                if !interval.contains(entry.key) || matches!(entry.kind, ChangeKind::Due | ChangeKind::RowDue) { continue; }
                if changes.len() == limit { return Ok(HeadReplayPage { changes, more: true }); }
                let change = decode_change(scope, shard, sequence, &bytes).map_err(|_| lost())?;
                changes.push((HeadReplayPoint { fragment: index, sequence }, change));
            }
        }
        Ok(HeadReplayPage { changes, more: false })
    }

    async fn replay_state(&self, pool: &PoolId, shard: &str) -> Result<Option<State>, HeadFeedError> {
        self.0.get(&state_key(pool, shard)).await.map_err(refused)?.map(|(bytes, _)| {
            State::decode(&bytes).ok_or_else(|| history_loss(shard, 0))
        }).transpose()
    }

}

fn history_loss(shard: &str, floor: u64) -> HeadFeedError {
    HeadFeedError::HistoryLoss(ReplayHistoryLoss { shard: shard.to_owned(), floor })
}
