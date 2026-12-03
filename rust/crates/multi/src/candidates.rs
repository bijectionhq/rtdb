//! Location as a pure function (SPEC §2 P3, §5.1 A2): `rank(inc, members)` after the hard filters, the computed
//! standby, and the drain successor. Nothing here decides authority; every output is a hint the keepers check.

use rtdb_directory::{Domain, FormatVersion, MemberItem, MemberRole, Millis, NodeId, Pool, Read, RouteItem, Table};
use rtdb_identity::{Role, Scope};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::peer::{Inc, NodeRef};

pub use rtdb_directory::now_ms;

/// One member item of a pool, with the node its key names.
#[derive(Clone, Debug, PartialEq)]
pub struct Member {
    pub node: NodeId,
    pub item: MemberItem,
}

/// The member role a certificate role advertises: workers are workers, every other process a node.
pub fn member_role(role: Role) -> MemberRole {
    match role {
        Role::Worker => MemberRole::Worker,
        _ => MemberRole::Node,
    }
}

/// The pool a pool role's certificate names. A cell-wide certificate (`ingress`, `reconcile`, `steward`) names no
/// pool, so a process that advertises a member item refuses to run under one.
pub fn own_pool(scope: &Scope) -> Result<Pool> {
    scope.pool().map(Pool::new).ok_or_else(|| {
        Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/cell-wide-certificate", "This process needs a pool certificate, not a cell-wide one")
    })
}

/// Every node member item of `pool`, expired or not. Worker members are never activation, ingress, disposal or
/// lifecycle candidates, so they are left out here.
pub async fn members(table: &dyn Table, pool: &Pool, read: Read) -> Result<Vec<Member>> {
    Ok(table.query_members(pool, read).await?.into_iter()
        .filter(|(_, versioned)| versioned.value.role == MemberRole::Node)
        .map(|(node, versioned)| Member { node, item: versioned.value }).collect())
}

/// Every worker in `domain`'s roster, across all its worker pools, expired or not: the workers holders dispatch jobs to.
pub async fn workers(table: &dyn Table, domain: &Domain, read: Read) -> Result<Vec<Member>> {
    Ok(table.query_workers(domain, read).await?.into_iter()
        .filter(|(_, versioned)| versioned.value.role == MemberRole::Worker)
        .map(|(node, versioned)| Member { node, item: versioned.value }).collect())
}

/// The pool's collector for `domain`: the first of the pool's node `members` by `rank` for the domain, after the hard
/// filters. Workers never collect (OD-SP14). Each pool of a domain picks its own; collection is duplicate-safe, so this
/// is a load hint only.
pub fn collector<'a>(domain: &Domain, members: &'a [Member], now: Millis) -> Option<&'a Member> {
    rank_key(domain.as_str(), members, now, None).into_iter().next()
}

/// Every member of the pool that passes the hard filters (serving, unexpired by the reader's clock, able to read the
/// format floor when known), most preferred first, for `inc`. Revision is never a filter (R-BREAK-8).
pub fn rank(inc: Inc, members: &[Member], now: Millis, floor: Option<FormatVersion>) -> Vec<&Member> {
    rank_key(&crate::peer::catalog_name(inc), members, now, floor)
}

/// `rank` for any key, such as a storage domain whose collector a pool's nodes pick. Members are ordered by their
/// cache lifetime (`MemberItem::rank_id`), so a node that restarts with its disk cache keeps its place in every order;
/// what `rank` returns still names each member by the node id its certificate carries.
pub fn rank_key<'a>(key: &str, members: &'a [Member], now: Millis, floor: Option<FormatVersion>) -> Vec<&'a Member> {
    let eligible: Vec<&Member> = members.iter().filter(|member| member.item.is_candidate(now, floor)).collect();
    rtdb_affinity::rank(key, &eligible, |member| member.item.rank_id(&member.node)).into_iter().copied().collect()
}

/// The reader set of `inc` (`read_fanout`, SPEC P1 config): the holder first when the route names an unexpired member,
/// then `rank` without it, `read_fanout` members in all.
///
/// After a move, a drain or an overload the holder can sit outside `rank(inc)[..read_fanout]`. It stays in the set
/// rather than being rebound toward `rank[0]`: it is the one reader that never catches up, a rebind costs a tenure
/// handoff and would fight the drain or overload that moved it, and a quiet database already returns to `rank[0]` when
/// it parks (`park_after`) and its next activation walks `rank`. The holder takes the last rank slot, so the set never
/// exceeds `read_fanout` and the keepers' bound on reader sessions and tail reads is unchanged; `rank[0]`, the failover
/// candidate, stays in the set whenever `read_fanout` is at least 2.
pub fn readers<'a>(inc: Inc, route: Option<&RouteItem>, members: &'a [Member], now: Millis, read_fanout: usize) -> Vec<&'a Member> {
    let ranked = rank(inc, members, now, None);
    let holder = route.and_then(|route| members.iter().find(|member| member.node == route.node && member.item.is_candidate(now, None)));
    holder.into_iter()
        .chain(ranked.into_iter().filter(|member| holder.is_none_or(|holder| holder.node != member.node)))
        .take(read_fanout.max(1))
        .collect()
}

/// Ingress candidates (A2): the route hint's node if it is an unexpired member, then `rank` with the first fallback
/// moved to the first member in another zone than the hinted node. That fallback is the computed standby (OD-SP7).
pub fn candidates<'a>(inc: Inc, route: Option<&RouteItem>, members: &'a [Member], now: Millis) -> Vec<&'a Member> {
    let mut ranked = rank(inc, members, now, None);
    let hinted = route.and_then(|route| members.iter().find(|member| member.node == route.node && member.item.expires_at > now));
    let Some(hinted) = hinted else { return ranked };
    ranked.retain(|member| member.node != hinted.node);
    if let Some(standby) = ranked.iter().position(|member| member.item.zone != hinted.item.zone) {
        let standby = ranked.remove(standby);
        ranked.insert(0, standby);
    }
    ranked.insert(0, hinted);
    ranked
}

/// The member a draining holder addresses its release to: the first `rank` candidate other than itself.
pub fn successor(inc: Inc, me: &str, members: &[Member], now: Millis) -> Option<String> {
    rank(inc, members, now, None).into_iter().find(|member| member.node.as_str() != me).map(|member| member.node.as_str().to_owned())
}

pub fn node_ref(node: &str, members: &[Member]) -> NodeRef {
    NodeRef {
        node: node.to_owned(),
        addr: members.iter().find(|member| member.node.as_str() == node).map(|member| member.item.addr.clone()),
    }
}
