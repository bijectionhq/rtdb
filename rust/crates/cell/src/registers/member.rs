//! Pool membership keeps member records and their lookup aliases together.

use bytes::Bytes;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use super::{Tagged, cas, component, decode_at, encode_at, list_all, read, ring_position};
use rtdb_store::directory::{FormatVersion, Millis, NodeId, Pool};
use rtdb_store::directory::RegisterObjects;
use rtdb_store::{Condition, PutOutcome, TaggedRead, Tag};


/// What a member of a pool is. Both write `member/<pool>/`; only nodes are routing, waking and timer candidates.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberRole {
    /// A writer of the pool's databases.
    #[default]
    Node,
    /// A compaction worker of the pool: the nodes' job dispatch targets, and a zone peer cache. Never a candidate.
    Worker,
}

impl MemberRole {
    pub fn is_node(&self) -> bool { *self == Self::Node }
}

/// `member/<pool>/<ring>/<node>`: one node's or worker's self-written hint.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberRecord {
    /// A node or a worker. Absent: a node.
    #[serde(default, skip_serializing_if = "MemberRole::is_node")]
    pub role: MemberRole,
    pub zone: String,
    /// The peer address the edge and other nodes dial.
    pub addr: String,
    /// The node's writer key digest (hex SHA-256 of its SPKI): a `Hot` head names its writer by it, and this maps it
    /// back to an address to redirect to.
    pub key_digest: String,
    /// Where the node serves its disk cache to its zone's peers, `IP:PORT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_cache: Option<String>,
    /// The lifetime of the node's disk cache: its rank id. Absent: the node id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<String>,
    /// The highest record and page format the node reads; it reads every format from the first up to it (L8).
    pub reads_up_to: FormatVersion,
    /// Draining: new wakes skip it, redirects still land.
    #[serde(default)]
    pub draining: bool,
    /// Admission pressure in `[0, 1]`.
    #[serde(default)]
    pub utilization: f64,
    /// The hint lapses here, by the reader's clock.
    pub expires_at: Millis,
}

impl MemberRecord {
    /// A node, serving, unexpired by the reader's clock, and able to read `format` when one is required.
    pub fn is_candidate(&self, now: Millis, format: Option<FormatVersion>) -> bool {
        self.role == MemberRole::Node && !self.draining && self.expires_at > now
            && format.is_none_or(|format| format <= self.reads_up_to)
    }

    /// A worker, serving and unexpired by the reader's clock: a job dispatch target.
    pub fn is_worker(&self, now: Millis) -> bool {
        self.role == MemberRole::Worker && !self.draining && self.expires_at > now
    }

    /// What the ring places this member by: its cache lifetime, else its node id.
    pub fn rank_id<'a>(&'a self, node: &'a NodeId) -> &'a str {
        self.cache.as_deref().unwrap_or(node.as_str())
    }
}

/// The pool's format gate (IDEAL L8): the highest format every unexpired member reads, node or worker, draining or
/// not. `None` when none is unexpired.
pub fn records_format_gate<'a>(members: impl IntoIterator<Item = &'a MemberRecord>, now: Millis) -> Option<FormatVersion> {
    members.into_iter().filter(|member| member.expires_at > now).map(|member| member.reads_up_to).min()
}

/// What a member alias is keyed by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AliasKind {
    /// The node's writer key digest, as a `Hot` head names it.
    Writer,
    /// The node id, as its certificate names it.
    Node,
}

impl AliasKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Writer => "writer",
            Self::Node => "node",
        }
    }
}

/// `alias/<pool>/<kind>/<id>`: a node's self-written pointer to its own member key, so a lookup by writer key or node
/// id reads two records rather than the pool. A hint like the member record it points at (T9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberAlias {
    ring: String,
    node: String,
}

impl MemberAlias {
    fn points_at(&self, key: &MemberKey) -> bool { self.ring == key.ring && self.node == key.node.as_str() }
}

/// One member's place on its pool's ring, from a listing alone.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberKey {
    pub ring: String,
    pub node: NodeId,
}

const SNAPSHOT_FORMAT: u32 = 1;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipSnapshot {
    pub refresh_by: Millis,
    pub members: Vec<(MemberKey, MemberRecord)>,
}

impl MembershipSnapshot {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> { decode_at(SNAPSHOT_FORMAT, bytes) }

    pub(crate) fn encode(&self) -> Result<Bytes> { encode_at(SNAPSHOT_FORMAT, self).map(Bytes::from) }
}

pub(crate) enum SnapshotRead {
    Missing,
    Unchanged,
    Changed(Tagged<Bytes>),
}

pub struct MemberRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl MemberRegisters<'_> {
    fn snapshot_key(pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("membership/{pool}/snapshot"))
    }

    /// The published pool snapshots discoverable by a cell-wide reader.
    pub async fn snapshot_pools(&self) -> Result<Vec<Pool>> {
        Ok(list_all(self.store, "membership/").await?.iter()
            .filter_map(|key| key.strip_prefix("membership/")?.strip_suffix("/snapshot"))
            .map(Pool::new).collect())
    }

    pub(crate) async fn snapshot(&self, pool: &Pool, known: Option<&Tag>) -> Result<SnapshotRead> {
        let key = Self::snapshot_key(pool)?;
        let observed = match known {
            Some(tag) => self.store.read_tagged(&key, tag).await?,
            None => self.store.get_tagged(&key).await?.map_or(TaggedRead::Missing, |(bytes, tag)| TaggedRead::Changed(bytes, tag)),
        };
        Ok(match observed {
            TaggedRead::Missing => SnapshotRead::Missing,
            TaggedRead::Unchanged => SnapshotRead::Unchanged,
            TaggedRead::Changed(bytes, tag) => SnapshotRead::Changed(Tagged { value: bytes, tag }),
        })
    }

    pub async fn put_snapshot(&self, pool: &Pool, observed: Option<&Tag>, snapshot: &MembershipSnapshot) -> Result<PutOutcome> {
        self.put_encoded_snapshot(pool, observed, snapshot.encode()?).await
    }

    pub(crate) async fn put_encoded_snapshot(&self, pool: &Pool, observed: Option<&Tag>, bytes: Bytes) -> Result<PutOutcome> {
        let condition = observed.map_or(Condition::Absent, |tag| Condition::Matches(tag.clone()));
        self.store.put_if(&Self::snapshot_key(pool)?, bytes, condition).await
    }

    pub(crate) async fn live_nodes_from(&self, pool: &Pool, from: &str, count: usize, now: Millis) -> Result<Vec<crate::rank::Candidate>> {
        component("pool", pool.as_str())?;
        let prefix = format!("member/{pool}/");
        let start = format!("{prefix}{}", ring_position(from));
        let mut found = Vec::new();
        for mut after in [Some(start.clone()), None] {
            let wrapping = after.is_none();
            loop {
                let page = self.store.list(&prefix, after.as_deref(), 32).await?;
                for path in &page {
                    if wrapping && path > &start { return Ok(found); }
                    let Some(key) = Self::member_from_key(pool, path) else { continue; };
                    if let Some(record) = self.member(pool, &key).await?
                        && record.is_candidate(now, None)
                    {
                        found.push(crate::rank::Candidate { key, record });
                        if found.len() == count { return Ok(found); }
                    }
                }
                if page.len() < 32 { break; }
                after = page.into_iter().last();
            }
        }
        Ok(found)
    }

    pub fn member_key(pool: &Pool, ring: &str, node: &NodeId) -> Result<String> {
        component("pool", pool.as_str())?;
        component("ring", ring)?;
        component("node", node.as_str())?;
        Ok(format!("member/{pool}/{ring}/{node}"))
    }

    fn member_from_key(pool: &Pool, key: &str) -> Option<MemberKey> {
        let rest = key.strip_prefix(&format!("member/{pool}/"))?;
        let (ring, node) = rest.split_once('/')?;
        Some(MemberKey { ring: ring.to_owned(), node: NodeId::new(node) })
    }

    pub async fn member(&self, pool: &Pool, key: &MemberKey) -> Result<Option<MemberRecord>> {
        Ok(read::<MemberRecord>(self.store, &Self::member_key(pool, &key.ring, &key.node)?).await?.map(|tagged| tagged.value))
    }

    /// The first `k` members clockwise from ring position `from` (SPEC r4 §5.3): one listing that starts after `from`,
    /// and a second from the start of the ring when it wraps. Strongly consistent, O(k), and no record is read.
    pub async fn ring_from(&self, pool: &Pool, from: &str, k: usize) -> Result<Vec<MemberKey>> {
        component("pool", pool.as_str())?;
        let prefix = format!("member/{pool}/");
        let start = format!("{prefix}{from}");
        let mut found: Vec<MemberKey> = self.store.list(&prefix, Some(&start), k).await?
            .iter().filter_map(|key| Self::member_from_key(pool, key)).collect();
        if found.len() < k {
            for key in self.store.list(&prefix, None, k).await? {
                if found.len() >= k { break; }
                let Some(member) = Self::member_from_key(pool, &key) else { continue };
                if found.contains(&member) { break; }
                found.push(member);
            }
        }
        Ok(found)
    }

    /// Every member key of `pool`.
    pub async fn member_keys(&self, pool: &Pool) -> Result<Vec<MemberKey>> {
        component("pool", pool.as_str())?;
        Ok(list_all(self.store, &format!("member/{pool}/")).await?.iter().filter_map(|key| Self::member_from_key(pool, key)).collect())
    }

    /// Reads the advertisements used to publish a pool's membership snapshot.
    pub async fn members(&self, pool: &Pool) -> Result<Vec<(MemberKey, MemberRecord)>> {
        let mut members = Vec::new();
        for key in self.member_keys(pool).await? {
            if let Some(record) = self.member(pool, &key).await? {
                members.push((key, record));
            }
        }
        Ok(members)
    }

    /// A node or worker writes its own member record, at the ring position of its rank id. A node also writes its two
    /// aliases ([`MemberRegisters::member_by_writer`], [`MemberRegisters::member_by_node`]).
    pub async fn advertise_member(&self, pool: &Pool, node: &NodeId, record: &MemberRecord) -> Result<MemberKey> {
        let ring = ring_position(record.rank_id(node));
        let key = Self::member_key(pool, &ring, node)?;
        // One writer per key: put over whatever is there. A conflict is only this node racing itself; its next
        // refresh lands.
        self.put_over(&key, record).await?;
        let member = MemberKey { ring, node: node.clone() };
        if record.role == MemberRole::Node {
            let alias = MemberAlias { ring: member.ring.clone(), node: member.node.as_str().to_owned() };
            self.put_over(&Self::alias_key(pool, AliasKind::Writer, &record.key_digest)?, &alias).await?;
            self.put_over(&Self::alias_key(pool, AliasKind::Node, node.as_str())?, &alias).await?;
        }
        Ok(member)
    }

    pub async fn advertise_control(&self, node: &NodeId, record: &MemberRecord) -> Result<MemberKey> {
        let pool = Pool::new(rtdb_identity::CONTROL_POOL);
        let key = crate::rank::uncached(node.as_str());
        self.put_over(&Self::member_key(&pool, &key.ring, node)?, record).await?;
        Ok(key)
    }

    pub async fn expire_control(&self, member: &MemberKey, now: Millis) -> Result<()> {
        let pool = Pool::new(rtdb_identity::CONTROL_POOL);
        let key = Self::member_key(&pool, &member.ring, &member.node)?;
        if let Some(record) = read::<MemberRecord>(self.store, &key).await?
            && record.value.expires_at <= now
        {
            self.store.delete_tagged(&key, &record.tag).await?;
        }
        Ok(())
    }

    async fn put_over<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        let observed = self.store.get_tagged(key).await?.map(|(_, tag)| tag);
        let _ = cas(self.store, key, observed.as_ref(), value).await?;
        Ok(())
    }

    /// A node removes its own member record as the last step of a drain, or when its rank id changes, and the aliases
    /// that still point at it.
    pub async fn withdraw_member(&self, pool: &Pool, key: &MemberKey) -> Result<()> {
        let record = self.member(pool, key).await?;
        self.store.delete(&Self::member_key(pool, &key.ring, &key.node)?).await?;
        let Some(record) = record.filter(|record| record.role == MemberRole::Node) else { return Ok(()) };
        for alias in [Self::alias_key(pool, AliasKind::Writer, &record.key_digest)?, Self::alias_key(pool, AliasKind::Node, key.node.as_str())?] {
            if read::<MemberAlias>(self.store, &alias).await?.is_some_and(|held| held.value.points_at(key)) {
                self.store.delete(&alias).await?;
            }
        }
        Ok(())
    }

    // alias/<pool>/writer/<key_digest>, alias/<pool>/node/<node>

    pub fn alias_key(pool: &Pool, kind: AliasKind, id: &str) -> Result<String> {
        component("pool", pool.as_str())?;
        component("alias", id)?;
        Ok(format!("alias/{pool}/{}/{id}", kind.as_str()))
    }

    async fn aliased(&self, pool: &Pool, kind: AliasKind, id: &str) -> Result<Option<(MemberKey, MemberRecord)>> {
        let Some(alias) = read::<MemberAlias>(self.store, &Self::alias_key(pool, kind, id)?).await? else { return Ok(None) };
        let key = MemberKey { ring: alias.value.ring, node: NodeId::new(alias.value.node) };
        Ok(self.member(pool, &key).await?.map(|record| (key, record)))
    }

    /// The node member whose writer key digest is `key_digest`: two reads, an alias and its member record, never a
    /// listing. A stale alias, one whose record names another digest, answers `None`.
    pub async fn member_by_writer(&self, pool: &Pool, key_digest: &str) -> Result<Option<(MemberKey, MemberRecord)>> {
        Ok(self.aliased(pool, AliasKind::Writer, key_digest).await?.filter(|(_, record)| record.key_digest == key_digest))
    }

    /// The node member whose node id is `node`: two reads, never a listing.
    pub async fn member_by_node(&self, pool: &Pool, node: &NodeId) -> Result<Option<(MemberKey, MemberRecord)>> {
        Ok(self.aliased(pool, AliasKind::Node, node.as_str()).await?.filter(|(key, _)| key.node == *node))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::registers;

    fn node_record(digest: &str, cache: Option<&str>) -> MemberRecord {
        MemberRecord {
            role: MemberRole::Node, zone: "a".into(), addr: "n:1".into(), key_digest: digest.into(), peer_cache: None,
            cache: cache.map(str::to_owned), reads_up_to: 1, draining: false, utilization: 0.0, expires_at: 10,
        }
    }

    #[tokio::test]
    async fn a_node_is_found_by_its_writer_key_or_its_id_without_listing_the_pool() {
        let registers = registers();
        let pool = Pool::new("p");
        let node = NodeId::new("n1");
        let key = registers.members().advertise_member(&pool, &node, &node_record("ab12", Some("cache-1"))).await.unwrap();
        assert_eq!(key.ring, ring_position("cache-1"), "the ring follows the cache's lifetime, not the node id");
        let (found, record) = registers.members().member_by_writer(&pool, "ab12").await.unwrap().unwrap();
        assert_eq!((found.clone(), record.key_digest.as_str()), (key.clone(), "ab12"));
        assert_eq!(registers.members().member_by_node(&pool, &node).await.unwrap().map(|(found, _)| found), Some(key.clone()));
        assert_eq!(registers.members().member_by_writer(&pool, "cd34").await.unwrap(), None);

        // A rank id change moves the member; the stale record goes and the aliases follow the new one.
        let moved = registers.members().advertise_member(&pool, &node, &node_record("ab12", None)).await.unwrap();
        registers.members().withdraw_member(&pool, &key).await.unwrap();
        assert_eq!(registers.members().member_by_node(&pool, &node).await.unwrap().map(|(found, _)| found), Some(moved.clone()),
            "withdrawing the old key leaves the aliases that point at the new one");
        registers.members().withdraw_member(&pool, &moved).await.unwrap();
        assert_eq!(registers.members().member_by_writer(&pool, "ab12").await.unwrap(), None);
        assert_eq!(registers.members().member_by_node(&pool, &node).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_worker_writes_no_alias() {
        let registers = registers();
        let pool = Pool::new("p");
        let worker = MemberRecord { role: MemberRole::Worker, ..node_record("ef56", None) };
        registers.members().advertise_member(&pool, &NodeId::new("w1"), &worker).await.unwrap();
        assert_eq!(registers.members().member_by_writer(&pool, "ef56").await.unwrap(), None);
        assert_eq!(registers.members().member_by_node(&pool, &NodeId::new("w1")).await.unwrap(), None);
    }

    #[tokio::test]
    async fn format_gate_includes_draining_workers_until_their_record_expires() {
        let registers = registers();
        let pool = Pool::new("p");
        let writer = MemberRecord {
            role: MemberRole::Node,
            zone: "a".into(),
            addr: "x:1".into(),
            key_digest: "00".into(),
            peer_cache: None,
            cache: None,
            reads_up_to: 3,
            draining: false,
            utilization: 0.0,
            expires_at: 20,
        };
        let draining_worker = MemberRecord {
            role: MemberRole::Worker,
            reads_up_to: 2,
            draining: true,
            expires_at: 10,
            ..writer.clone()
        };
        let expiring_writer = MemberRecord {
            reads_up_to: 1,
            expires_at: 5,
            ..writer.clone()
        };
        for (node, record) in [
            ("writer", &writer),
            ("worker", &draining_worker),
            ("expiring", &expiring_writer),
        ] {
            registers
                .members()
                .advertise_member(&pool, &NodeId::new(node), record)
                .await
                .unwrap();
        }

        let members = registers.members().members(&pool).await.unwrap();
        let gate = |now| records_format_gate(members.iter().map(|(_, record)| record), now);
        assert_eq!(gate(4), Some(1));
        assert_eq!(gate(5), Some(2));
        assert_eq!(gate(10), Some(3));
        assert_eq!(gate(20), None);

        assert!(writer.is_candidate(5, Some(2)));
        assert!(writer.is_candidate(5, Some(3)));
        assert!(!writer.is_candidate(5, Some(4)));
        assert!(!draining_worker.is_candidate(5, Some(2)));
        assert!(!expiring_writer.is_candidate(5, Some(1)));
    }

    #[tokio::test]
    async fn the_ring_lists_k_members_clockwise_and_wraps() {
        let registers = registers();
        let pool = Pool::new("p");
        let record = |cache: &str| MemberRecord {
            role: MemberRole::Node, zone: "a".into(), addr: "x:1".into(), key_digest: "00".into(), peer_cache: None, cache: Some(cache.into()),
            reads_up_to: 1, draining: false, utilization: 0.0, expires_at: i64::MAX,
        };
        let mut placed = Vec::new();
        for n in 0..5 {
            placed.push(registers.members().advertise_member(&pool, &NodeId::new(format!("n{n}")), &record(&format!("c{n}"))).await.unwrap());
        }
        placed.sort();
        // From the fourth member's position: the fifth, then the first two from the start.
        let from = placed[3].ring.clone();
        let found = registers.members().ring_from(&pool, &from, 3).await.unwrap();
        assert_eq!(found, vec![placed[4].clone(), placed[0].clone(), placed[1].clone()]);
        assert_eq!(registers.members().ring_from(&pool, &from, 10).await.unwrap().len(), 5, "a short ring lists every member once");
    }

    fn member(role: MemberRole, reads_up_to: FormatVersion, draining: bool, expires_at: Millis) -> MemberRecord {
        MemberRecord {
            role, zone: "z".into(), addr: "127.0.0.1:1".into(), key_digest: "00".into(), peer_cache: None, cache: None,
            reads_up_to, draining, utilization: 0.0, expires_at,
        }
    }

    #[test]
    fn the_format_gate_opens_only_as_far_as_every_unexpired_member_reads() {
        let pool = [
            member(MemberRole::Node, 3, false, 10), member(MemberRole::Worker, 2, true, 10), member(MemberRole::Node, 1, false, 5),
        ];
        assert_eq!(records_format_gate(&pool, 6), Some(2), "a draining worker still counts, an expired node does not");
        assert_eq!(records_format_gate(&pool, 4), Some(1));
        assert_eq!(records_format_gate(&pool, 10), None, "a pool with no unexpired member opens nothing");
    }

    #[test]
    fn a_node_is_a_candidate_for_every_floor_up_to_what_it_reads_and_a_worker_never_is() {
        let node = member(MemberRole::Node, 2, false, 10);
        assert!(node.is_candidate(0, Some(1)));
        assert!(node.is_candidate(0, Some(2)));
        assert!(!node.is_candidate(0, Some(3)));
        let worker = member(MemberRole::Worker, 2, false, 10);
        assert!(!worker.is_candidate(0, None));
        assert!(worker.is_worker(0) && !worker.is_worker(10));
    }
}
