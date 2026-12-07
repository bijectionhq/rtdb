use std::collections::{HashSet, VecDeque};

use logkeeper_contract::{AdvanceReplayPoint, AdvanceVector, OwnerRoute, ReadResult};
use rtdb_cell::pool_watch::KeeperWatch;

use super::*;

pub(super) struct KeeperReplay {
    floor: OwnerCursor,
    before: AdvanceVector,
    repair: AdvanceVector,
    horizons: HashMap<AdvanceStream, (OwnerCursor, AdvanceVector)>,
}

struct Run {
    route: OwnerRoute,
    view: u64,
    interval: FeedKeyRange,
    after: AdvanceVector,
    through: AdvanceVector,
}

pub(super) struct KeeperPage {
    pub(super) changes: Vec<(u32, AdvanceReplayChange)>,
    pub(super) more: bool,
    pub(super) digest: Bytes,
}

impl KeeperReplay {
    pub(super) fn new(scope: &Scope, request: &proto::PoolHeadReplayRequest, wire: &proto::KeeperFeedCursor) -> Reply<Self> {
        let held = request.after.as_ref().and_then(|after| after.keeper_streams.iter().find(|cursor| {
            cursor.birth == wire.birth && cursor.shard == wire.shard && cursor.interval == wire.interval
        })).ok_or_else(invalid_continuation)?;
        let floor = owner_cursor(scope, wire).ok_or_else(invalid_continuation)?;
        let held_cursor = owner_cursor(scope, held).ok_or_else(invalid_continuation)?;
        if wire.interval.is_none() || wire.interval != request.interval || !wire.successors.is_empty()
            || !floor.stream.valid() || floor.seq == 0
            || floor.owner == held_cursor.owner && floor.generation == held_cursor.generation && floor.seq <= held_cursor.seq
        {
            return Err(invalid_continuation());
        }
        let before = keeper_ranges::source_vector(held).ok_or_else(invalid_continuation)?;
        let repair = keeper_ranges::source_vector(wire).filter(|vector| !vector.is_empty())
            .ok_or_else(invalid_continuation)?;
        let mut horizons = HashMap::new();
        let through = request.through.as_ref().ok_or_else(invalid_continuation)?;
        for wire in &through.keeper_streams {
            let cursor = owner_cursor(scope, wire).ok_or_else(invalid_continuation)?;
            let vector = keeper_ranges::source_vector(wire).ok_or_else(invalid_continuation)?;
            if !cursor.stream.valid() || !wire.successors.is_empty()
                || horizons.insert(cursor.stream.clone(), (cursor, vector)).is_some()
            {
                return Err(invalid_continuation());
            }
        }
        Ok(Self { floor, before, repair, horizons })
    }

    async fn runs(&self, watch: &dyn KeeperWatch, selection: &FeedInterval) -> ReadResult<Vec<Run>> {
        let mut queue = VecDeque::from([self.floor.stream.clone()]);
        let mut seen = HashSet::new();
        let mut runs = Vec::new();
        let mut found = 0;
        let newest_birth = self.horizons.keys().map(|stream| stream.birth).max().ok_or(Refusal::NotFound)?;
        while let Some(stream) = queue.pop_front() {
            if !seen.insert(stream.clone()) { continue; }
            let Some(part) = keeper_ranges::stream_interval(&stream).intersect(selection) else { continue };
            let interval = keeper_range(&part).map_err(|_| Refusal::Corrupted)?;
            let routes = watch.watch_routes(&stream.scope, &interval, std::slice::from_ref(&stream)).await?;
            if routes.view < newest_birth { return Err(Refusal::Busy); }
            let route = routes.routes.into_iter().find(|route| route.stream == stream).ok_or(Refusal::NotFound)?;

            let mut through = if let Some((horizon, vector)) = self.horizons.get(&stream) {
                if stream == self.floor.stream && horizon.owner == self.floor.owner
                    && horizon.generation == self.floor.generation && horizon.seq < self.floor.seq
                {
                    return Err(Refusal::Corrupted);
                }
                found += 1;
                vector.clone()
            } else {
                if route.active { return Err(Refusal::NotFound); }
                let tail = watch.watch_owner_tail(&route, routes.view).await?;
                if tail.stream != stream { return Err(Refusal::Corrupted); }
                let vector = watch.watch_replay_vector(&tail).await?;
                let terminal = watch.watch_advances(&route, Some(&tail), Some(&vector), &interval, 1, routes.view).await?;
                if !terminal.entries.is_empty() || terminal.successors.is_empty() { return Err(Refusal::Busy); }
                queue.extend(successors(&stream, terminal.successors)?);
                vector
            };

            let after = if stream == self.floor.stream {
                // A source that retired between the gap and the horizon can still occur in the repaired prefix.
                for (&source, &seq) in &self.repair {
                    through.entry(source).and_modify(|end| *end = (*end).max(seq)).or_insert(seq);
                }
                self.before.clone()
            } else {
                AdvanceVector::new()
            };
            runs.push(Run { route, view: routes.view, interval, after, through });
        }
        if found != self.horizons.len() {
            return Err(Refusal::NotFound);
        }
        Ok(runs)
    }

    pub(super) async fn page(
        &self, watch: &dyn KeeperWatch, selection: &FeedInterval,
        point: Option<(usize, AdvanceReplayPoint)>, pinned: Option<&Bytes>,
    ) -> ReadResult<KeeperPage> {
        let runs = self.runs(watch, selection).await?;
        let digest = digest(&runs);
        let start = point.map_or(0, |(fragment, _)| fragment);
        if pinned.is_some_and(|prior| *prior != digest) || start >= runs.len() {
            return Err(Refusal::Corrupted);
        }
        for (index, run) in runs.iter().enumerate().skip(start) {
            let resume = point.filter(|(fragment, _)| *fragment == index).map(|(_, point)| point);
            let page = watch.watch_replay(&run.route, run.view, &run.interval, &run.after, &run.through, resume, PER_SOURCE).await?;
            if !page.changes.is_empty() || page.more {
                let fragment = u32::try_from(index).map_err(|_| Refusal::Corrupted)?;
                return Ok(KeeperPage {
                    changes: page.changes.into_iter().map(|change| (fragment, change)).collect(),
                    more: page.more || index + 1 < runs.len(),
                    digest,
                });
            }
        }
        Ok(KeeperPage { changes: Vec::new(), more: false, digest })
    }
}

fn successors(stream: &AdvanceStream, cursors: Vec<OwnerCursor>) -> ReadResult<Vec<AdvanceStream>> {
    let mut streams: Vec<_> = cursors.into_iter().map(|cursor| cursor.stream).collect();
    if streams.iter().any(|next| next.scope != stream.scope || next.birth <= stream.birth || !next.valid()) {
        return Err(Refusal::Corrupted);
    }
    streams.sort_by(|left, right| left.range.start.cmp(&right.range.start));
    let valid = match streams.as_slice() {
        [merged] => merged.range.covers(&stream.range),
        [left, right] => left.birth == right.birth && left.range.start == stream.range.start
            && left.range.end.as_ref() == Some(&right.range.start) && right.range.end == stream.range.end,
        _ => false,
    };
    if !valid { return Err(Refusal::Corrupted); }
    Ok(streams)
}

fn digest(runs: &[Run]) -> Bytes {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/pool-head-replay-ranges/v1\0");
    for run in runs {
        let stream = &run.route.stream;
        let bound = proto::KeeperFeedCursor {
            birth: stream.birth,
            shard: Some(keeper_ranges::wire_interval(&keeper_ranges::stream_interval(stream))),
            source_vector: Some(proto::KeeperSourceVector {
                positions: run.through.iter().map(|(&source, &sequence)| {
                    keeper_ranges::wire_source(AdvanceReplayPoint { source, sequence })
                }).collect(),
            }),
            ..Default::default()
        }.encode_to_vec();
        digest.update((bound.len() as u64).to_be_bytes());
        digest.update(bound);
    }
    Bytes::copy_from_slice(&digest.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{AdvanceReplayPage, AdvanceRouting};
    use rtdb_cell::pool_watch::KeeperWatchPage;

    struct Split {
        parent: AdvanceStream,
        starts: Vec<OwnerCursor>,
        point: AdvanceReplayPoint,
    }

    #[async_trait::async_trait]
    impl KeeperWatch for Split {
        async fn watch_routes(
            &self, _: &Scope, _: &FeedKeyRange, held: &[AdvanceStream],
        ) -> ReadResult<AdvanceRouting> {
            assert_eq!(held.len(), 1);
            Ok(AdvanceRouting { view: 3, routes: vec![OwnerRoute {
                stream: held[0].clone(), owners: vec![KeeperId(8)], active: held[0] != self.parent,
            }] })
        }

        async fn watch_owner_tail(&self, route: &OwnerRoute, _: u64) -> ReadResult<OwnerCursor> {
            assert_eq!(route.stream, self.parent);
            Ok(OwnerCursor { stream: self.parent.clone(), owner: KeeperId(8), generation: 9, seq: 5 })
        }

        async fn watch_advances(
            &self, route: &OwnerRoute, cursor: Option<&OwnerCursor>, delivered: Option<&AdvanceVector>,
            _: &FeedKeyRange, _: usize, _: u64,
        ) -> ReadResult<KeeperWatchPage> {
            assert_eq!(route.stream, self.parent);
            assert_eq!(delivered.unwrap(), &AdvanceVector::from([(self.point.source, 5)]));
            let next = cursor.unwrap().clone();
            assert_eq!(next.seq, 5);
            Ok(KeeperWatchPage { entries: Vec::new(), next, successors: self.starts.clone() })
        }

        async fn watch_replay_vector(&self, cursor: &OwnerCursor) -> ReadResult<AdvanceVector> {
            assert_eq!(cursor.stream, self.parent);
            Ok([(self.point.source, 5)].into())
        }

        async fn watch_replay(
            &self, route: &OwnerRoute, _: u64, interval: &FeedKeyRange,
            after: &AdvanceVector, through: &AdvanceVector, resume: Option<AdvanceReplayPoint>, _: usize,
        ) -> ReadResult<AdvanceReplayPage> {
            let on_parent = route.stream == self.parent;
            assert_eq!(after.get(&self.point.source).copied(), on_parent.then_some(1));
            let sequence = if on_parent { 5 } else { 2 };
            assert_eq!(through, &AdvanceVector::from([(self.point.source, sequence)]));
            let point = AdvanceReplayPoint { sequence, ..self.point };
            if resume == Some(point) {
                return Ok(AdvanceReplayPage { changes: Vec::new(), more: false });
            }
            Ok(AdvanceReplayPage { changes: vec![AdvanceReplayChange {
                point, db: DbId(if on_parent { 1 } else if interval.start.as_bytes() == b"a" { 2 } else { 3 }),
                feed_key: interval.start.clone(), segment: logkeeper_contract::SegmentId(1), committed: Lsn(sequence),
            }], more: false })
        }
    }

    #[tokio::test]
    async fn keeper_replay_follows_a_split_to_the_sampled_children() {
        let scope = Scope {
            cell: logkeeper_contract::CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap(),
        };
        let selection = FeedInterval { start: b"a".to_vec(), end: Some(b"z".to_vec()) };
        let parent = AdvanceStream { scope, range: FeedKeyRange::default(), birth: 1 };
        let floor = OwnerCursor { stream: parent.clone(), owner: KeeperId(7), generation: 3, seq: 3 };
        let middle = FeedKey::new(b"m".to_vec()).unwrap();
        let starts: Vec<_> = [
            FeedKeyRange { start: parent.range.start.clone(), end: Some(middle.clone()) },
            FeedKeyRange { start: middle, end: parent.range.end.clone() },
        ].into_iter().map(|range| OwnerCursor {
            stream: AdvanceStream { range, birth: 2, ..parent.clone() },
            owner: KeeperId(8), generation: 9, seq: 0,
        }).collect();

        let point = AdvanceReplayPoint::new(KeeperId(4), 6, 1);
        let plan = KeeperReplay {
            floor, before: [(point.source, 1)].into(), repair: [(point.source, 3)].into(),
            horizons: starts.iter().map(|start| {
                (start.stream.clone(), (OwnerCursor { seq: 2, ..start.clone() }, [(point.source, 2)].into()))
            }).collect(),
        };
        let watch = Split { parent, starts, point };
        let first = plan.page(&watch, &selection, None, None).await.unwrap();
        assert_eq!(first.changes[0].1.db, DbId(1));
        assert_eq!(first.changes[0].1.committed, Lsn(5));
        assert!(first.more);
        let next = |page: &KeeperPage| (page.changes[0].0 as usize, page.changes[0].1.point);
        let second = plan.page(&watch, &selection, Some(next(&first)), Some(&first.digest)).await.unwrap();
        assert_eq!(second.changes[0].1.db, DbId(2));
        assert!(second.more);
        let third = plan.page(&watch, &selection, Some(next(&second)), Some(&first.digest)).await.unwrap();
        assert_eq!(third.changes[0].1.db, DbId(3));
        assert!(!third.more);
    }
}
