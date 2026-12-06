use super::*;
use logkeeper_contract::HeadVersion;
use rtdb_value::ordered_hex::hex_bytes;

const CURRENT_TAG: &[u8] = b"rtdb/headfeed-current/v2\0";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HeadSnapshotCursor {
    pub feed_key: Bytes,
    pub database: DbId,
}

pub struct HeadSnapshotPage {
    pub heads: Vec<HeadChange>,
    pub more: bool,
}

fn prefix(pool: &PoolId, root: u8) -> String {
    format!("headfeed-current/{pool}/{root:02x}/")
}

fn slot(prefix: &str, feed_key: &[u8], database: DbId) -> String {
    format!("{prefix}{}-{:032x}", hex_bytes(feed_key), database.0)
}

struct Current<'a> {
    version: HeadVersion,
    shard: &'a str,
    sequence: u64,
    entry: &'a [u8],
}

impl<'a> Current<'a> {
    fn decode(bytes: &'a [u8]) -> Option<Self> {
        let mut bytes = bytes.strip_prefix(CURRENT_TAG)?;
        let version = HeadVersion(u64::from_be_bytes(take_num(&mut bytes)?));
        let shard = std::str::from_utf8(take_field(&mut bytes)?).ok()?;
        let sequence = u64::from_be_bytes(take_num(&mut bytes)?);
        (version.0 != 0 && sequence != 0 && valid_shard(shard)).then_some(Self { version, shard, sequence, entry: bytes })
    }

    fn bytes(&self) -> Result<Bytes, RegisterError> {
        let mut bytes = CURRENT_TAG.to_vec();
        bytes.extend_from_slice(&self.version.0.to_be_bytes());
        field(&mut bytes, self.shard.as_bytes())?;
        bytes.extend_from_slice(&self.sequence.to_be_bytes());
        bytes.extend_from_slice(self.entry);
        Ok(bytes.into())
    }
}

impl HeadFeed {
    pub(super) async fn index_head(&self, pool: &PoolId, shard: &str, sequence: u64, entry: &Bytes) -> Result<(), RegisterError> {
        let FeedEntry { database, key: feed_key, head, kind, .. } = FeedEntry::decode(entry).ok_or_else(corrupted)?;
        if kind == ChangeKind::RowDue { return Ok(()); }
        let (record, _, _, _, _) = decode(head).ok_or_else(corrupted)?;
        let &root = feed_key.first().ok_or_else(corrupted)?;
        let name = slot(&prefix(pool, root), feed_key, database);
        let current = Current { version: record.version, shard, sequence, entry };
        let bytes = current.bytes()?;
        loop {
            let condition = match self.0.get(&name).await? {
                Some((held, tag)) => {
                    let held = Current::decode(&held).ok_or_else(corrupted)?;
                    if held.version.0 > current.version.0 { return Ok(()); }
                    if held.version == current.version {
                        return if held.entry == current.entry { Ok(()) } else { Err(corrupted()) };
                    }
                    Condition::Matches(tag)
                }
                None => Condition::Absent,
            };
            match self.0.put(&name, bytes.clone(), condition).await {
                Ok(_) => return Ok(()),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn snapshot_heads(
        &self, scope: &Scope, interval: &FeedInterval, after: Option<&HeadSnapshotCursor>, limit: usize,
    ) -> Result<HeadSnapshotPage, HeadFeedError> {
        if limit == 0 || !interval.valid() || after.is_some_and(|point| {
            point.feed_key.is_empty() || point.feed_key.len() > MAX_FEED_KEY || !interval.contains(&point.feed_key)
        }) {
            return Err(HeadFeedError::Refused(Refusal::InvalidBasis));
        }
        let first = after.map_or(interval.start.as_slice(), |point| point.feed_key.as_ref()).first().copied().unwrap_or(0);
        let last = match interval.end.as_deref() {
            Some([0]) => return Ok(HeadSnapshotPage { heads: Vec::new(), more: false }),
            Some([end]) => *end - 1,
            Some([end, ..]) => *end,
            _ => u8::MAX,
        };
        let mut heads = Vec::new();
        for root in first..=last {
            let Some((state, _)) = self.0.get(&state_key(&scope.pool, &format!("{root:02x}"))).await.map_err(refused)? else {
                continue;
            };
            if State::decode(&state).is_none() {
                return Err(HeadFeedError::Retired);
            }
            let prefix = prefix(&scope.pool, root);
            let lower = match after.filter(|_| root == first) {
                Some(point) => slot(&prefix, &point.feed_key, point.database),
                None if root == first && !interval.start.is_empty() => format!("{prefix}{}", hex_bytes(&interval.start)),
                None => format!("{prefix}00"),
            };
            let upper = interval.end.as_deref().filter(|end| end[0] == root)
                .map(|end| format!("{prefix}{}", hex_bytes(end)));
            let names = self.0.list_heads(&prefix, &lower, limit.saturating_sub(heads.len()).saturating_add(1)).await.map_err(refused)?;
            let mut previous = lower;
            for name in names {
                if !name.starts_with(&prefix) || name <= previous { return Err(HeadFeedError::Retired); }
                if upper.as_ref().is_some_and(|upper| &name >= upper) { break; }
                if heads.len() == limit { return Ok(HeadSnapshotPage { heads, more: true }); }
                let (bytes, _) = self.0.get(&name).await.map_err(refused)?.ok_or(HeadFeedError::Retired)?;
                let current = Current::decode(&bytes).ok_or(HeadFeedError::Retired)?;
                let change = decode_change(scope, current.shard, current.sequence, current.entry)?;
                if change.feed_key.first() != Some(&root) || !interval.contains(&change.feed_key)
                    || slot(&prefix, &change.feed_key, change.db.db) != name
                    || change.head.as_ref().is_none_or(|head| head.head.version != current.version)
                {
                    return Err(HeadFeedError::Retired);
                }
                heads.push(change);
                previous = name;
            }
        }
        Ok(HeadSnapshotPage { heads, more: false })
    }
}
