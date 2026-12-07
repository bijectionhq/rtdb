use std::collections::{BTreeMap, HashMap};

use logkeeper_contract::{AdvanceReplayPoint, AdvanceStream, AdvanceVector, OwnerRoute};
use rtdb_cell::pool_watch::KeeperWatch;

use super::*;

pub(super) struct RangeQuery {
    pub(super) route: OwnerRoute,
    pub(super) interval: FeedInterval,
    pub(super) cursor: Option<OwnerCursor>,
    pub(super) delivered: Option<AdvanceVector>,
    pub(super) successors: Vec<OwnerCursor>,
}

pub(super) async fn queries(
    watch: &dyn KeeperWatch, scope: &Scope, selection: &[FeedInterval], prior: &[proto::KeeperFeedCursor],
) -> Reply<(u64, Vec<RangeQuery>)> {
    let saved: HashMap<_, _> = prior.iter().map(|wire| {
        let cursor = owner_cursor(scope, wire).ok_or_else(incomplete)?;
        Ok((cursor.stream.clone(), (cursor, wire)))
    }).collect::<Reply<_>>()?;
    let mut routes = HashMap::new();
    let mut epoch = None;
    for interval in selection {
        let held: Vec<_> = saved.keys().filter(|stream| stream_interval(stream).intersect(interval).is_some()).cloned().collect();
        let routes_for_interval = watch.watch_routes(scope, &keeper_range(interval)?, &held).await
            .map_err(|error| refusal(&keeper_refusal(error)))?;
        if epoch.is_some_and(|view| view != routes_for_interval.view) {
            return Err(refusal(&keeper_refusal(logkeeper_contract::Refusal::Busy)));
        }
        epoch = Some(routes_for_interval.view);
        for route in routes_for_interval.routes {
            if route.stream.scope != *scope || !route.stream.valid()
                || routes.get(&route.stream).is_some_and(|before| before != &route)
            {
                return Err(incomplete());
            }
            routes.insert(route.stream.clone(), route);
        }
    }
    let epoch = epoch.ok_or_else(incomplete)?;
    if saved.keys().any(|stream| selected(&stream_interval(stream), selection).is_some() && !routes.contains_key(stream)) {
        return Err(expired());
    }
    let retired: BTreeMap<_, _> = routes.values().filter(|route| !route.active).filter_map(|route| {
        let part = selected(&stream_interval(&route.stream), selection)?;
        Some((part.start.clone(), part))
    }).collect();
    let mut out = Vec::new();
    for route in routes.into_values() {
        let Some(part) = selected(&stream_interval(&route.stream), selection) else { continue };
        if route.active && overlaps(&retired, &part) { continue; }
        let (cursor, delivered, successors) = if let Some((cursor, wire)) = saved.get(&route.stream) {
            if !wire.interval.as_ref().is_some_and(|held| super::interval(held).covers(&part)) {
                return Err(incomplete());
            }
            let successors = wire.successors.iter().map(|start| start_cursor(scope, start).ok_or_else(incomplete))
                .collect::<Reply<_>>()?;
            (Some(cursor.clone()), source_vector(wire), successors)
        } else {
            if !route.active { return Err(incomplete()); }
            (None, None, Vec::new())
        };
        out.push(RangeQuery { route, interval: part, cursor, delivered, successors });
    }
    out.sort_by(|left, right| left.interval.cmp(&right.interval).then(left.route.stream.birth.cmp(&right.route.stream.birth)));
    Ok((epoch, out))
}

fn overlaps(existing: &BTreeMap<Vec<u8>, FeedInterval>, interval: &FeedInterval) -> bool {
    if existing.range(..=interval.start.clone()).next_back().is_some_and(|(_, range)| range.intersect(interval).is_some()) {
        return true;
    }
    existing.range(interval.start.clone()..).next().is_some_and(|(_, range)| range.intersect(interval).is_some())
}

fn selected(range: &FeedInterval, selection: &[FeedInterval]) -> Option<FeedInterval> {
    let mut parts = selection.iter().filter_map(|part| range.intersect(part));
    let mut total = parts.next()?;
    for part in parts {
        total.start = total.start.min(part.start);
        total.end = match (total.end, part.end) {
            (Some(left), Some(right)) => Some(left.max(right)),
            _ => None,
        };
    }
    Some(total)
}

pub(super) fn stream_interval(stream: &AdvanceStream) -> FeedInterval {
    FeedInterval {
        start: stream.range.start.as_bytes().to_vec(),
        end: stream.range.end.as_ref().map(|end| end.as_bytes().to_vec()),
    }
}

fn start_cursor(scope: &Scope, start: &proto::KeeperFeedStart) -> Option<OwnerCursor> {
    let range = keeper_range(&interval(start.shard.as_ref()?)).ok()?;
    Some(OwnerCursor {
        stream: AdvanceStream { scope: scope.clone(), range, birth: start.birth },
        owner: KeeperId(u128_of(&start.owner_id)?),
        generation: u128_of(&start.generation)?,
        seq: 0,
    })
}

pub(super) fn wire_cursor(range: &FeedInterval, cursor: &OwnerCursor, successors: &[OwnerCursor]) -> proto::KeeperFeedCursor {
    proto::KeeperFeedCursor {
        owner_id: Bytes::copy_from_slice(&cursor.owner.0.to_be_bytes()),
        generation: Bytes::copy_from_slice(&cursor.generation.to_be_bytes()),
        seq: cursor.seq,
        shard: Some(wire_interval(&stream_interval(&cursor.stream))),
        birth: cursor.stream.birth,
        source_vector: None,
        interval: Some(wire_interval(range)),
        successors: successors.iter().map(|start| proto::KeeperFeedStart {
            owner_id: Bytes::copy_from_slice(&start.owner.0.to_be_bytes()),
            generation: Bytes::copy_from_slice(&start.generation.to_be_bytes()),
            shard: Some(wire_interval(&stream_interval(&start.stream))),
            birth: start.stream.birth,
        }).collect(),
    }
}

pub(super) fn wire_source(point: AdvanceReplayPoint) -> proto::KeeperSourcePosition {
    proto::KeeperSourcePosition {
        keeper_id: Bytes::copy_from_slice(&point.source.keeper.0.to_be_bytes()),
        generation: Bytes::copy_from_slice(&point.source.generation().to_be_bytes()),
        sequence: point.sequence,
    }
}

pub(super) fn source_point(wire: &proto::KeeperSourcePosition) -> Option<AdvanceReplayPoint> {
    (wire.sequence != 0).then_some(AdvanceReplayPoint::new(
        KeeperId(u128_of(&wire.keeper_id)?), u128_of(&wire.generation)?, wire.sequence,
    ))
}

pub(super) fn source_vector(wire: &proto::KeeperFeedCursor) -> Option<AdvanceVector> {
    let mut vector = AdvanceVector::new();
    for wire in &wire.source_vector.as_ref()?.positions {
        let point = source_point(wire)?;
        if vector.last_key_value().is_some_and(|(&last, _)| last >= point.source) { return None; }
        vector.insert(point.source, point.sequence);
    }
    (wire.seq == 0 || !vector.is_empty()).then_some(vector)
}

pub(super) async fn bind_vector(
    watch: &dyn KeeperWatch, cursor: &OwnerCursor, wire: &mut proto::KeeperFeedCursor,
    before: Option<&proto::KeeperFeedCursor>,
) -> logkeeper_contract::ReadResult<()> {
    let mut vector = before.and_then(source_vector).unwrap_or_default();
    if cursor.seq != 0 {
        let local = watch.watch_replay_vector(cursor).await?;
        if local.is_empty() { return Err(logkeeper_contract::Refusal::Corrupted); }
        for (source, sequence) in local {
            vector.entry(source).and_modify(|before| *before = (*before).max(sequence)).or_insert(sequence);
        }
    }
    wire.source_vector = Some(proto::KeeperSourceVector {
        positions: vector.into_iter().map(|(source, sequence)| wire_source(AdvanceReplayPoint { source, sequence })).collect(),
    });
    Ok(())
}

pub(super) async fn bind_vectors(
    scope: &Scope, watch: &dyn KeeperWatch, saved: Vec<proto::KeeperFeedCursor>, positions: &mut [proto::KeeperFeedCursor],
) -> Reply<()> {
    let saved: HashMap<_, _> = saved.into_iter().filter_map(|wire| {
        let cursor = owner_cursor(scope, &wire)?;
        Some((cursor.stream.clone(), (cursor, wire)))
    }).collect();
    // Built eagerly so no closure-typed stream lives across the awaits below: a
    // lazy `map` stream trips the compiler's higher-ranked `Send` inference.
    let bindings: Vec<_> = positions.iter_mut().map(|wire| {
        let saved = &saved;
        async move {
            let cursor = owner_cursor(scope, wire).ok_or_else(incomplete)?;
            let previous = saved.get(&cursor.stream);
            if let Some((_, before)) = previous.filter(|(prior, wire)| *prior == cursor && wire.source_vector.is_some()) {
                wire.source_vector = before.source_vector.clone();
                Ok(())
            } else {
                bind_vector(watch, &cursor, wire, previous.map(|(_, wire)| wire)).await
                    .map_err(|error| refusal(&keeper_refusal(error)))
            }
        }
    }).collect();
    let mut pending = stream::iter(bindings).buffered(IN_FLIGHT);
    while let Some(bound) = pending.next().await { bound?; }
    Ok(())
}

pub(super) fn wire_interval(range: &FeedInterval) -> proto::FeedKeyInterval {
    proto::FeedKeyInterval { start: range.start.clone().into(), end: range.end.clone().map(Into::into) }
}

/// Consumed terminals are held until every selected predecessor of the
/// proposed continuation is done. A continuation starts once per identity.
pub(super) fn advance_terminals(
    scope: &Scope, selection: &[FeedInterval], positions: &mut Vec<proto::KeeperFeedCursor>,
) -> bool {
    let mut covered = BTreeMap::new();
    for wire in positions.iter() {
        let Some(part) = wire.interval.as_ref().map(interval) else { continue };
        let Some(cursor) = owner_cursor(scope, wire) else { continue };
        let successors: Vec<_> = wire.successors.iter().filter_map(|start| start_cursor(scope, start)).collect();
        covered.insert(part.start.clone(), (part, cursor.stream, successors));
    }
    let mut starts = BTreeMap::new();
    let mut advanced = false;
    positions.retain(|wire| {
        if wire.successors.is_empty() { return true; }
        let targets: Vec<_> = wire.successors.iter().filter_map(|successor| {
            let start = start_cursor(scope, successor)?;
            let part = selected(&stream_interval(&start.stream), selection)?;
            Some((start, part))
        }).collect();
        let Some(predecessor) = owner_cursor(scope, wire) else { return true };
        for (start, part) in &targets {
            let at = covered.range(..=part.start.clone()).next_back().map(|(key, _)| key.clone()).unwrap_or_else(|| part.start.clone());
            let mut candidates = covered.range(at..).take_while(|(key, _)| part.end.as_ref().is_none_or(|end| *key < end));
            if candidates.any(|(_, (other, stream, successors))| {
                other.intersect(part).is_some() && *stream != predecessor.stream
                    && !successors.iter().any(|other| other.stream == start.stream)
            }) {
                return true;
            }
        }
        for (start, part) in targets {
            let range = stream_interval(&start.stream);
            starts.entry((range, start.stream.birth)).or_insert_with(|| wire_cursor(&part, &start, &[]));
        }
        advanced = true;
        false
    });
    positions.extend(starts.into_values());
    positions.sort_by(|left, right| left.interval.as_ref().map(|part| (&part.start, &part.end))
        .cmp(&right.interval.as_ref().map(|part| (&part.start, &part.end))));
    advanced
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{AdvanceRouting, CellId, PoolId, ReadResult};
    use rtdb_cell::pool_watch::KeeperWatchPage;

    fn scope() -> Scope {
        Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() }
    }

    fn range(start: &[u8], end: &[u8]) -> FeedInterval {
        FeedInterval { start: start.to_vec(), end: Some(end.to_vec()) }
    }

    fn cursor(part: &FeedInterval, birth: u64, seq: u64) -> OwnerCursor {
        OwnerCursor {
            stream: AdvanceStream { scope: scope(), range: keeper_range(part).unwrap(), birth },
            owner: KeeperId(19), generation: 23, seq,
        }
    }

    #[test]
    fn merge_waits_for_both_selected_terminals_and_emits_one_cursor() {
        let left = range(b"a", b"m");
        let right = range(b"m", b"z");
        let whole = range(b"a", b"z");
        let next = cursor(&whole, 3, 0);
        let mut positions = vec![
            wire_cursor(&left, &cursor(&left, 2, 20), std::slice::from_ref(&next)),
            wire_cursor(&right, &cursor(&right, 2, 8), &[]),
        ];
        let original = positions.clone();
        let selection = std::slice::from_ref(&whole);
        assert!(!advance_terminals(&scope(), selection, &mut positions));
        assert_eq!(positions, original);
        positions[1] = wire_cursor(&right, &cursor(&right, 2, 9), std::slice::from_ref(&next));
        assert!(advance_terminals(&scope(), selection, &mut positions));
        assert_eq!(positions, vec![wire_cursor(&whole, &next, &[])]);
        let mut narrowed = vec![wire_cursor(&left, &cursor(&left, 2, 20), std::slice::from_ref(&next))];
        assert!(advance_terminals(&scope(), &[left.clone()], &mut narrowed));
        assert_eq!(narrowed, vec![wire_cursor(&left, &next, &[])]);
    }

    struct Routes(AdvanceRouting);

    #[async_trait::async_trait]
    impl KeeperWatch for Routes {
        async fn watch_routes(&self, _: &Scope, _: &FeedKeyRange, _: &[AdvanceStream]) -> ReadResult<AdvanceRouting> {
            Ok(self.0.clone())
        }

        async fn watch_owner_tail(&self, _: &OwnerRoute, _: u64) -> ReadResult<OwnerCursor> { unreachable!() }

        async fn watch_replay_vector(&self, _: &OwnerCursor) -> ReadResult<AdvanceVector> { unreachable!() }

        async fn watch_replay(
            &self, _: &OwnerRoute, _: u64, _: &FeedKeyRange, _: &AdvanceVector, _: &AdvanceVector,
            _: Option<AdvanceReplayPoint>, _: usize,
        ) -> ReadResult<logkeeper_contract::AdvanceReplayPage> { unreachable!() }

        async fn watch_advances(
            &self, _: &OwnerRoute, _: Option<&OwnerCursor>, _: Option<&AdvanceVector>, _: &FeedKeyRange, _: usize, _: u64,
        ) -> ReadResult<KeeperWatchPage> { unreachable!() }
    }

    #[tokio::test]
    async fn queries_coalesce_disjoint_intervals_and_keep_the_split_parent() {
        let left = range(b"a", b"m");
        let right = range(b"m", b"z");
        let whole = range(b"a", b"z");
        let parent = cursor(&whole, 1, 21);
        let make_route = |part, birth, active| OwnerRoute { stream: cursor(part, birth, 0).stream, owners: vec![KeeperId(19)], active };
        let watches = [range(b"a", b"b"), range(b"p", b"q")];
        let saved = vec![wire_cursor(&whole, &parent, &[])];
        let directory = Routes(AdvanceRouting { view: 2, routes: vec![
            make_route(&left, 2, true), make_route(&right, 2, true), make_route(&whole, 1, false),
        ] });
        let (view, selected) = queries(&directory, &scope(), &watches, &saved).await.unwrap();
        assert_eq!(view, 2);
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].cursor, Some(parent));
        assert!(!selected[0].route.active);

        let directory = Routes(AdvanceRouting { view: 1, routes: vec![make_route(&whole, 1, true)] });
        let (_, selected) = queries(&directory, &scope(), &watches, &[]).await.unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].interval, range(b"a", b"q"));
    }

    #[tokio::test]
    async fn pool_watch_reply_round_trips_one_owner_cursor_per_range() {
        let scope = scope();
        let selection = [range(b"a", b"z")];
        let left = range(b"a", b"m");
        let right = range(b"m", b"z");
        let left_cursor = cursor(&left, 2, 20);
        let right_cursor = OwnerCursor { owner: KeeperId(31), generation: 51, ..cursor(&right, 2, 8) };
        let directory = Routes(AdvanceRouting {
            view: 3,
            routes: [&right_cursor, &left_cursor].into_iter().map(|cursor| OwnerRoute {
                stream: cursor.stream.clone(),
                owners: vec![cursor.owner],
                active: true,
            }).collect(),
        });
        let reply = proto::PoolWatchPage {
            position: Some(proto::PoolWatchPosition {
                cell: scope.cell.as_str().into(),
                pool: scope.pool.as_str().into(),
                intervals: selection.iter().map(wire_interval).collect(),
                keeper_streams: vec![wire_cursor(&left, &left_cursor, &[]), wire_cursor(&right, &right_cursor, &[])],
                ..Default::default()
            }),
            ..Default::default()
        };
        let saved = proto::PoolWatchPage::decode(reply.encode_to_vec().as_slice()).unwrap().position.unwrap();
        crate::protocol::pool_watch_position(scope.pool.as_str(), &saved).unwrap();
        let (view, resumed) = queries(&directory, &scope, &selection, &saved.keeper_streams).await.unwrap();
        assert_eq!(view, 3);
        assert_eq!(resumed.len(), 2);
        for (resumed, expected) in resumed.into_iter().zip([left_cursor, right_cursor]) {
            assert_eq!(resumed.route.stream, expected.stream);
            assert_eq!(resumed.route.owners, vec![expected.owner]);
            assert_eq!(resumed.cursor, Some(expected));
        }
    }
}
