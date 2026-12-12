//! The IAM statements of the cell's registers bucket, rendered from the register-family grant classes (Pass O §2, §3.4).
//!
//! Each typed register key is relative to the provider register space (`registers/` at the bucket root).
//! Its suffix is `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` (`rtdb_store::register::RegisterFamily`),
//! so a grant is one decision per (principal, grant class) and names no family.
//! [`grant`] is that decision, an exhaustive match, and every statement here is derived from it.
//! The bucket policy denies a node compare-and-set and delete on every class a node may read but never overwrite.
//!
//! A cell deploys as one cell root and one root per pool (round 28 G2), so the statements split by [`Root`]: the cell
//! root also renders the ingress and control role policies, the control role's break-glass statement and the bucket
//! policy. The resource and identity grants use the same declarations, with either the pool tag or a concrete name.
//! Cell-wide reads use a wildcard pool prefix.
//! Head creation is confined to the node's pool, and head replacement is confined to the pools bound to its domain.
//!
//! [`terraform_template`] is a root's statements as a Terraform template over the deployment's facts (`registers`,
//! `cell`, `domain`, `pool`, and `node_pools`, plus `node_roles` for the cell root); `aws/terraform/rtdb-cell` and
//! `aws/terraform/rtdb-pool` render theirs with `templatefile`, and `rtdb iam-policy cell|pool` prints them.

use std::collections::BTreeMap;

use rtdb_blob::REGISTER_SPACE_PREFIX;
use rtdb_cell::records::ControlFamily;
use rtdb_identity::accounts::CELL_ACCOUNTS;
use rtdb_log::scoped_head::HeadCensus;
use rtdb_store::register::{GrantClass, ScopeKind};
use serde_json::{Map, Value, json};

#[cfg(test)]
mod tests;

/// The principal classes that touch the registers bucket, one per process role.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Principal {
    Node,
    Worker,
    /// A read follower: it reads what a node reads and writes only its own member record.
    Follower,
    Ingress,
    Control,
}

impl Principal {
    pub const ALL: [Self; 5] = [Self::Node, Self::Worker, Self::Follower, Self::Ingress, Self::Control];

    /// The role name the deployment's process units carry.
    pub const fn role(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Worker => "worker",
            Self::Follower => "follower",
            Self::Ingress => "ingress",
            Self::Control => "control",
        }
    }

    const fn sid(self) -> &'static str {
        match self {
            Self::Node => "Node",
            Self::Worker => "Worker",
            Self::Follower => "Follower",
            Self::Ingress => "Ingress",
            Self::Control => "Control",
        }
    }
}

/// Every grant class, in the order statements are rendered.
pub const CLASSES: [GrantClass; 8] = [
    GrantClass::SelfOwned,
    GrantClass::PoolCreateOnly,
    GrantClass::PoolMutable,
    GrantClass::PoolSeatHints,
    GrantClass::CellCreateOnly,
    GrantClass::CellMutable,
    GrantClass::CellAdmin,
    GrantClass::DomainMutable,
];

/// The scope kind every key of `class` leads with.
pub const fn scope_kind(class: GrantClass) -> ScopeKind {
    match class {
        GrantClass::SelfOwned | GrantClass::PoolCreateOnly | GrantClass::PoolMutable | GrantClass::PoolSeatHints => ScopeKind::Pool,
        GrantClass::CellCreateOnly | GrantClass::CellMutable | GrantClass::CellAdmin => ScopeKind::Cell,
        GrantClass::DomainMutable => ScopeKind::Domain,
    }
}

const fn class_sid(class: GrantClass) -> &'static str {
    match class {
        GrantClass::SelfOwned => "PoolSelf",
        GrantClass::PoolCreateOnly => "PoolCreate",
        GrantClass::PoolMutable => "PoolMutable",
        GrantClass::PoolSeatHints => "PoolSeatHints",
        GrantClass::CellCreateOnly => "CellCreate",
        GrantClass::CellMutable => "CellMutable",
        GrantClass::CellAdmin => "CellAdmin",
        GrantClass::DomainMutable => "DomainMutable",
    }
}

/// Which scopes of a class a grant reaches: a pool-scoped class's own pool or every pool of the cell (the wildcard pool
/// scope, never a list of pools), or the one cell or domain of a cell- or domain-scoped class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    OwnPool,
    /// Own-pool reads plus discovery of the reserved control pool's members.
    OwnPoolAndControl,
    EveryPool,
    Scope,
}

/// What a principal may write under a class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Write {
    /// `s3:PutObject` only with `s3:if-none-match = "*"`.
    CreateOnly,
    /// Put and delete; the bucket policy refuses every unconditional put.
    Conditional,
    /// Put and delete of the principal's own key only, confined by its `rtdb_node` principal tag.
    OwnKey,
}

/// One principal's access to one grant class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Grant {
    pub read: Option<Reach>,
    pub write: Option<(Write, Reach)>,
}

impl Grant {
    const NONE: Self = Self { read: None, write: None };

    const fn read(reach: Reach) -> Self {
        Self { read: Some(reach), write: None }
    }

    const fn write(read: Reach, write: Write, reach: Reach) -> Self {
        Self { read: Some(read), write: Some((write, reach)) }
    }
}

/// The one access decision: what `principal` may do under `class`.
pub const fn grant(principal: Principal, class: GrantClass) -> Grant {
    use GrantClass::*;
    use Principal::*;
    use Reach::*;
    match (principal, class) {
        (Node | Follower, SelfOwned) => Grant::write(OwnPoolAndControl, Write::OwnKey, OwnPool),
        (Worker, SelfOwned) => Grant::write(OwnPool, Write::OwnKey, OwnPool),
        (Node, PoolCreateOnly) => Grant::write(EveryPool, Write::CreateOnly, OwnPool),
        (Node, PoolMutable) => Grant::write(EveryPool, Write::Conditional, OwnPool),
        (Node, PoolSeatHints) => Grant::write(OwnPool, Write::Conditional, OwnPool),
        (Node, CellCreateOnly) => Grant::write(Scope, Write::CreateOnly, Scope),
        (Node, CellMutable | DomainMutable) => Grant::write(Scope, Write::Conditional, Scope),
        (Node, CellAdmin) => Grant::read(Scope),
        (Worker, PoolCreateOnly | PoolMutable | PoolSeatHints | CellCreateOnly | CellMutable | CellAdmin | DomainMutable) => Grant::NONE,
        (Follower, PoolCreateOnly | PoolMutable) => Grant::read(EveryPool),
        (Follower, CellCreateOnly | CellMutable | CellAdmin | DomainMutable) => Grant::read(Scope),
        (Follower, PoolSeatHints) => Grant::NONE,
        (Ingress, SelfOwned | PoolSeatHints) => Grant::read(EveryPool),
        (Ingress, CellCreateOnly | CellAdmin) => Grant::read(Scope),
        (Ingress, PoolCreateOnly | PoolMutable | CellMutable | DomainMutable) => Grant::NONE,
        (Control, SelfOwned) => Grant::write(EveryPool, Write::OwnKey, EveryPool),
        (Control, PoolMutable | PoolSeatHints) => Grant::write(EveryPool, Write::Conditional, EveryPool),
        (Control, CellCreateOnly | CellAdmin) => Grant::write(Scope, Write::Conditional, Scope),
        (Control, PoolCreateOnly | CellMutable | DomainMutable) => Grant::NONE,
    }
}

/// The IAM variable confining a principal to its own self-owned key.
const OWN_KEY: &str = "${aws:PrincipalTag/rtdb_node}";

/// One resource pattern of a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resource {
    /// The bucket itself.
    Bucket,
    /// `<path>` from the bucket's root.
    Root(&'static str),
    /// All RTDB typed registers under the provider register space.
    TypedRegisters,
    /// `registers/rtdb/<kind>/<scope>/<tail>` over the scopes `reach` names.
    Scoped { kind: ScopeKind, reach: Reach, tail: String },
    /// Logkeeper's head registers `head/<pool>/*` of `reach`'s pools (`head/*` for every pool).
    Heads(Reach),
    /// Every object in the physical Logkeeper head namespace.
    AllHeadObjects,
    /// Logkeeper heads for pools bound to the node's storage domain.
    DomainHeads,
    /// Logkeeper's keeper hints `hint/<cell>/*`.
    Hints,
}

/// The condition of a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Condition {
    /// The put creates: `s3:if-none-match = "*"`.
    CreateOnly,
    /// The put swaps under an observed ETag: `s3:if-match` is present.
    CompareAndSwap,
    /// The request is not over TLS.
    InsecureTransport,
    /// The put carries neither `If-None-Match` nor `If-Match`.
    Unconditional,
    /// A compare-and-set (`If-Match`) by any pool's node role.
    NodeCompareAndSet,
    /// Any pool's node role.
    Node,
    /// Any principal outside the cell control role.
    OutsideControl,
    /// A listing under these prefixes.
    Prefixes(Vec<Resource>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    Allow,
    Deny,
}

impl Effect {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "Allow",
            Self::Deny => "Deny",
        }
    }
}

/// One rendered statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Statement {
    pub sid: String,
    pub effect: Effect,
    /// A bucket-policy statement names every principal (`Principal = "*"`); a role statement names none.
    pub every_principal: bool,
    pub actions: Vec<&'static str>,
    pub resources: Vec<Resource>,
    pub condition: Option<Condition>,
}

impl Statement {
    fn allow(sid: String, actions: Vec<&'static str>, resources: Vec<Resource>, condition: Option<Condition>) -> Self {
        Self { sid, effect: Effect::Allow, every_principal: false, actions, resources, condition }
    }

    fn deny(sid: &str, actions: Vec<&'static str>, resources: Vec<Resource>, condition: impl Into<Option<Condition>>) -> Self {
        Self { sid: sid.to_owned(), effect: Effect::Deny, every_principal: true, actions, resources, condition: condition.into() }
    }
}

fn class_resource(class: GrantClass, reach: Reach, tail: String) -> Resource {
    Resource::Scoped { kind: scope_kind(class), reach, tail }
}

/// The role statements of `principal`.
pub fn role_statements(principal: Principal) -> Vec<Statement> {
    let runtime = rtdb_host::database_runtime::install();
    let mut statements = Vec::new();
    for class in CLASSES.into_iter().filter(|class| {
        *class != GrantClass::PoolSeatHints || runtime.register_families().iter().any(|family| family.grant_class() == *class)
    }) {
        let grant = grant(principal, class);
        if let Some(reach) = grant.read {
            let resource = class_resource(class, reach, format!("{}/*", class.as_str()));
            let (actions, resources) = match class {
                GrantClass::SelfOwned => (vec!["s3:GetObject", "s3:ListBucket"], vec![Resource::Bucket, resource]),
                _ => (vec!["s3:GetObject"], vec![resource]),
            };
            statements.push(Statement::allow(format!("{}{}Read", principal.sid(), class_sid(class)), actions, resources, None));
        }
        if let Some((write, reach)) = grant.write {
            let (actions, tail, condition) = match write {
                Write::CreateOnly => (vec!["s3:PutObject"], format!("{}/*", class.as_str()), Some(Condition::CreateOnly)),
                Write::Conditional => (vec!["s3:PutObject", "s3:DeleteObject"], format!("{}/*", class.as_str()), None),
                Write::OwnKey => (vec!["s3:PutObject", "s3:DeleteObject"], format!("{}/*/{OWN_KEY}", class.as_str()), None),
            };
            statements.push(Statement::allow(
                format!("{}{}Write", principal.sid(), class_sid(class)), actions, vec![class_resource(class, reach, tail)], condition,
            ));
        }
    }
    statements.push(Statement::allow(
        format!("{}RegistersBucketProfile", principal.sid()),
        vec!["s3:GetBucketVersioning", "s3:GetBucketObjectLockConfiguration", "s3:GetLifecycleConfiguration"],
        vec![Resource::Bucket],
        None,
    ));
    if matches!(principal, Principal::Node | Principal::Follower) {
        statements.push(Statement::allow(
            format!("{}KeeperHeadsAndHints", principal.sid()), vec!["s3:GetObject"],
            vec![Resource::Heads(Reach::EveryPool), Resource::Hints], None,
        ));
        let every = |kind, reach| Resource::Scoped { kind, reach, tail: "*".into() };
        statements.push(Statement::allow(
            format!("{}BucketList", principal.sid()), vec!["s3:ListBucket"], vec![Resource::Bucket],
            Some(Condition::Prefixes(vec![
                every(ScopeKind::Pool, Reach::OwnPool), every(ScopeKind::Cell, Reach::Scope), every(ScopeKind::Domain, Reach::Scope), Resource::Hints,
            ])),
        ));
    }
    if principal == Principal::Node {
        statements.extend(runtime.node_list_grants().iter().map(|grant| Statement::allow(
            grant.sid.into(), vec!["s3:ListBucket"], vec![Resource::Bucket],
            Some(Condition::Prefixes(vec![Resource::Root(grant.root_prefix)])),
        )));
        statements.push(Statement::allow(
            "NodeKeeperHeadCreate".into(), vec!["s3:PutObject"], vec![Resource::Heads(Reach::OwnPool)], Some(Condition::CreateOnly),
        ));
        statements.push(head_swap());
    }
    if principal == Principal::Control {
        statements.push(Statement::allow(
            "ReadPoolDomain".into(), vec!["s3:GetObject"], vec![pool_domain()], None,
        ));
        statements.push(Statement::allow(
            "BindPoolDomain".into(), vec!["s3:PutObject"], vec![pool_domain()], Some(Condition::CreateOnly),
        ));
        statements.push(Statement::allow(
            "ControlFenceLineage".into(), vec!["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
            vec![cell_fence_family(ControlFamily::FenceLineage)], None,
        ));
        statements.push(Statement::allow(
            "ControlFenceInstallationRead".into(), vec!["s3:GetObject"],
            vec![cell_fence_family(ControlFamily::FenceInstallation)], None,
        ));
        statements.push(Statement::allow(
            "ControlFenceRecoveryHeads".into(), vec!["s3:GetObject"],
            vec![Resource::AllHeadObjects], None,
        ));
        statements.push(Statement::allow(
            "ControlFenceRecoveryList".into(), vec!["s3:ListBucket"], vec![Resource::Bucket],
            Some(Condition::Prefixes(vec![
                Resource::Root(HeadCensus::PREFIX),
                Resource::Scoped {
                    kind: ScopeKind::Cell, reach: Reach::Scope,
                    tail: "cell-create/rtdb-cell/fence-enrollment".into(),
                },
                cell_fence_family(ControlFamily::FenceEnrollment),
            ])),
        ));
    }
    statements
}

fn head_swap() -> Statement {
    Statement::allow(
        "NodeKeeperHeadSwap".into(), vec!["s3:PutObject"], vec![Resource::DomainHeads], Some(Condition::CompareAndSwap),
    )
}

fn pool_domain() -> Resource {
    let binding = ControlFamily::PoolDomain.declaration();
    let tail = format!("{}/{}/{}/domain", binding.grant_class().as_str(), binding.owner().as_str(), binding.family());
    Resource::Scoped { kind: binding.scope_kind(), reach: Reach::EveryPool, tail }
}

fn cell_fence_family(family: ControlFamily) -> Resource {
    let declaration = family.declaration();
    let tail = format!("{}/{}/{}/*", declaration.grant_class().as_str(), declaration.owner().as_str(), declaration.family());
    Resource::Scoped { kind: declaration.scope_kind(), reach: Reach::Scope, tail }
}

/// The break-glass statement letting the control role delete a pool's storage-domain binding, rendered only when the
/// deployment enables it.
pub fn control_break_glass() -> Vec<Statement> {
    vec![Statement::allow(
        "BreakGlassDomainRebind".into(), vec!["s3:DeleteObject"], vec![pool_domain()], None,
    )]
}

/// The classes a node may read but never overwrite, over every scope it reads them in.
pub fn node_protected() -> Vec<Resource> {
    CLASSES.into_iter()
        .filter(|class| {
            let grant = grant(Principal::Node, *class);
            grant.read.is_some() && !matches!(grant.write, Some((Write::Conditional | Write::OwnKey, _)))
        })
        .map(|class| {
            let reach = match scope_kind(class) { ScopeKind::Pool => Reach::EveryPool, ScopeKind::Cell | ScopeKind::Domain => Reach::Scope };
            class_resource(class, reach, format!("{}/*", class.as_str()))
        })
        .collect()
}

fn cell_accounts() -> Resource {
    let tail = format!("{}/{}/{}/*", CELL_ACCOUNTS.grant_class(), CELL_ACCOUNTS.owner(), CELL_ACCOUNTS.family());
    Resource::Scoped { kind: CELL_ACCOUNTS.scope_kind(), reach: Reach::Scope, tail }
}

fn issuer_statements() -> Vec<Statement> {
    vec![
        Statement::allow("ReadMemberAccount".into(), vec!["s3:GetObject"], vec![cell_accounts()], None),
        Statement::allow("FindMemberAccount".into(), vec!["s3:ListBucket"], vec![Resource::Bucket],
            Some(Condition::Prefixes(vec![cell_accounts()]))),
        Statement::allow("ReadIssuerPoolDomain".into(), vec!["s3:GetObject"], vec![pool_domain()], None),
        Statement::allow("FindIssuerPoolDomain".into(), vec!["s3:ListBucket"], vec![Resource::Bucket],
            Some(Condition::Prefixes(vec![pool_domain()]))),
    ]
}

/// The registers bucket's own policy.
pub fn bucket_statements() -> Vec<Statement> {
    vec![
        Statement::deny("DenyInsecureTransport", vec!["s3:*"], vec![Resource::Bucket, Resource::Root("*")], Condition::InsecureTransport),
        Statement::deny("DenyUnconditionalWrites", vec!["s3:PutObject"], vec![Resource::TypedRegisters, Resource::AllHeadObjects], Condition::Unconditional),
        Statement::deny("DenyNodeProtectedCompareAndSet", vec!["s3:PutObject"], node_protected(), Condition::NodeCompareAndSet),
        Statement::deny("DenyNodeProtectedDelete", vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], node_protected(), Condition::Node),
        Statement::deny("DenyForeignMemberAccountWrites", vec!["s3:PutObject"], vec![cell_accounts()], Condition::OutsideControl),
        Statement::deny("DenyMemberAccountDelete", vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], vec![cell_accounts()], None),
        Statement::deny("DenyForeignPoolDomainWrites", vec!["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"],
            vec![pool_domain()], Condition::OutsideControl),
        Statement::deny("DenyPoolDomainSwap", vec!["s3:PutObject"], vec![pool_domain()], Condition::CompareAndSwap),
    ]
}

/// The Terraform root a section is rendered in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Root {
    /// The cell root, `aws/terraform/rtdb-cell`: the cell-wide roles and the bucket policy, over no pool.
    Cell,
    /// A pool root, `aws/terraform/rtdb-pool`: that pool's node, worker and follower roles.
    Pool,
}

impl Root {
    pub const ALL: [Self; 2] = [Self::Cell, Self::Pool];

    /// The name `rtdb iam-policy` takes.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cell => "cell",
            Self::Pool => "pool",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|root| root.as_str() == name)
    }

    /// The root whose module renders `principal`'s statements.
    pub const fn of(principal: Principal) -> Self {
        match principal {
            Principal::Node | Principal::Worker | Principal::Follower => Self::Pool,
            Principal::Ingress | Principal::Control => Self::Cell,
        }
    }

    /// The module directory, from the repository root, that holds this root's template.
    pub const fn module(self) -> &'static str {
        match self {
            Self::Cell => "aws/terraform/rtdb-cell",
            Self::Pool => "aws/terraform/rtdb-pool",
        }
    }

    pub const fn template_file(self) -> &'static str {
        match self {
            Self::Cell => "registers-policy.generated.json.tftpl",
            Self::Pool => "registers-policy.json.tftpl",
        }
    }
}

/// The sections `root` renders, in order: each of its roles' statements, then, for the cell, the control role's
/// break-glass statement and the bucket policy.
pub fn sections(root: Root) -> Vec<(&'static str, Vec<Statement>)> {
    let mut sections = Principal::ALL.into_iter()
        .filter(|principal| Root::of(*principal) == root)
        .map(|principal| (principal.role(), role_statements(principal)))
        .collect::<Vec<_>>();
    if root == Root::Cell {
        sections.push(("control_break_glass", control_break_glass()));
        sections.push(("bucket", bucket_statements()));
        sections.push(("issuer", issuer_statements()));
        sections.push(("member_head_swap", vec![head_swap()]));
        for (name, principal) in [
            ("member_node", Principal::Node),
            ("member_worker", Principal::Worker),
            ("member_follower", Principal::Follower),
        ] {
            let mut statements = role_statements(principal);
            statements.retain(|statement| !statement.resources.contains(&Resource::DomainHeads));
            sections.push((name, statements));
        }
    }
    sections
}

/// The wildcard pool scope: every pool of the cell, in the cell's own registers bucket.
const EVERY_POOL: &str = "*";

/// One deployment's facts, for rendering concrete statements.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Facts {
    /// The registers bucket's ARN.
    pub registers: String,
    pub cell: String,
    pub domain: String,
    /// The pool whose root renders the statements; `None` for the cell root.
    pub pool: Option<String>,
    /// The deployed pools and their create-only storage-domain bindings.
    pub node_pools: BTreeMap<String, String>,
    /// The ARN pattern every pool's node role matches, including cell accounts when present.
    pub node_roles: String,
    /// The one home role that may change cell account records.
    pub control_role: String,
}

impl Resource {
    fn paths(&self, facts: &Facts) -> Vec<String> {
        let pools = |reach: Reach| match reach {
            Reach::OwnPool => facts.pool.iter().cloned().collect::<Vec<_>>(),
            Reach::OwnPoolAndControl => facts.pool.iter().cloned()
                .chain(std::iter::once(rtdb_identity::CONTROL_POOL.to_owned())).collect(),
            Reach::EveryPool => vec![EVERY_POOL.to_owned()],
            Reach::Scope => Vec::new(),
        };
        match self {
            Self::Bucket => Vec::new(),
            Self::Root(path) => vec![(*path).to_owned()],
            Self::TypedRegisters => vec![format!("{REGISTER_SPACE_PREFIX}/rtdb/*")],
            Self::Scoped { kind, reach, tail } => {
                let scopes = match kind {
                    ScopeKind::Pool => pools(*reach),
                    ScopeKind::Cell => vec![facts.cell.clone()],
                    ScopeKind::Domain => vec![facts.domain.clone()],
                };
                scopes.into_iter().map(|scope| format!("{REGISTER_SPACE_PREFIX}/rtdb/{}/{scope}/{tail}", kind.as_str())).collect()
            }
            Self::Heads(reach) => pools(*reach).into_iter().map(|pool| format!("head/{pool}/*")).collect(),
            Self::AllHeadObjects => vec![format!("{}*", HeadCensus::PREFIX)],
            Self::DomainHeads => facts.node_pools.iter()
                .filter(|(_, domain)| *domain == &facts.domain)
                .map(|(pool, _)| format!("head/{pool}/*"))
                .collect(),
            Self::Hints => vec![format!("hint/{}/*", facts.cell)],
        }
    }

    fn arns(&self, facts: &Facts) -> Vec<String> {
        match self {
            Self::Bucket => vec![facts.registers.clone()],
            _ => self.paths(facts).into_iter().map(|path| format!("{}/{path}", facts.registers)).collect(),
        }
    }
}

impl Condition {
    fn concrete(&self, facts: &Facts) -> Value {
        match self {
            Self::CreateOnly => json!({"StringEquals": {"s3:if-none-match": "*"}}),
            Self::CompareAndSwap => json!({"Null": {"s3:if-match": "false"}}),
            Self::InsecureTransport => json!({"Bool": {"aws:SecureTransport": "false"}}),
            Self::Unconditional => json!({"Null": {"s3:if-none-match": "true", "s3:if-match": "true"}}),
            Self::NodeCompareAndSet => json!({"ArnLike": {"aws:PrincipalArn": facts.node_roles}, "Null": {"s3:if-match": "false"}}),
            Self::Node => json!({"ArnLike": {"aws:PrincipalArn": facts.node_roles}}),
            Self::OutsideControl => json!({"ArnNotEquals": {"aws:PrincipalArn": facts.control_role}}),
            Self::Prefixes(prefixes) => {
                json!({"StringLike": {"s3:prefix": prefixes.iter().flat_map(|prefix| prefix.paths(facts)).collect::<Vec<_>>()}})
            }
        }
    }

    fn template(&self) -> String {
        match self {
            Self::CreateOnly => r#"{"StringEquals": {"s3:if-none-match": "*"}}"#.into(),
            Self::CompareAndSwap => r#"{"Null": {"s3:if-match": "false"}}"#.into(),
            Self::InsecureTransport => r#"{"Bool": {"aws:SecureTransport": "false"}}"#.into(),
            Self::Unconditional => r#"{"Null": {"s3:if-none-match": "true", "s3:if-match": "true"}}"#.into(),
            Self::NodeCompareAndSet => r#"{"ArnLike": {"aws:PrincipalArn": ${jsonencode(node_roles)}}, "Null": {"s3:if-match": "false"}}"#.into(),
            Self::Node => r#"{"ArnLike": {"aws:PrincipalArn": ${jsonencode(node_roles)}}}"#.into(),
            Self::OutsideControl => r#"{"ArnNotEquals": {"aws:PrincipalArn": ${jsonencode(control_role)}}}"#.into(),
            Self::Prefixes(prefixes) => format!(r#"{{"StringLike": {{"s3:prefix": ${{jsonencode({})}}}}}}"#, list_expression(prefixes, false)),
        }
    }
}

impl Statement {
    /// This statement over one deployment's facts.
    pub fn concrete(&self, facts: &Facts) -> Value {
        let mut statement = Map::new();
        statement.insert("Sid".into(), json!(self.sid));
        statement.insert("Effect".into(), json!(self.effect.as_str()));
        if self.every_principal {
            statement.insert("Principal".into(), json!("*"));
        }
        statement.insert("Action".into(), json!(self.actions));
        statement.insert("Resource".into(), json!(self.resources.iter().flat_map(|resource| resource.arns(facts)).collect::<Vec<_>>()));
        if let Some(condition) = &self.condition {
            statement.insert("Condition".into(), condition.concrete(facts));
        }
        Value::Object(statement)
    }

    fn template(&self) -> String {
        let actions = self.actions.iter().map(|action| format!("\"{action}\"")).collect::<Vec<_>>().join(", ");
        let mut line = format!(r#"{{"Sid": "{}", "Effect": "{}""#, self.sid, self.effect.as_str());
        if self.every_principal {
            line.push_str(r#", "Principal": "*""#);
        }
        line.push_str(&format!(r#", "Action": [{actions}], "Resource": ${{jsonencode({})}}"#, list_expression(&self.resources, true)));
        if let Some(condition) = &self.condition {
            line.push_str(&format!(r#", "Condition": {}"#, condition.template()));
        }
        line.push('}');
        line
    }
}

/// A Terraform template's literal text: `${` stays literal as `$${`.
fn literal(text: &str) -> String {
    text.replace("${", "$${")
}

/// An HCL expression for the list of strings one resource expands to, with or without the bucket's ARN in front.
fn resource_expression(resource: &Resource, arn: bool) -> String {
    let front = if arn { "${registers}/" } else { "" };
    let one = |path: String| format!(r#"["{front}{path}"]"#);
    let pooled = |reach: Reach, path: &dyn Fn(&str) -> String| match reach {
        Reach::OwnPool => one(path("${pool}")),
        Reach::OwnPoolAndControl => {
            let own = path("${pool}");
            let control = path(rtdb_identity::CONTROL_POOL);
            format!(r#"["{front}{own}", "{front}{control}"]"#)
        }
        Reach::EveryPool => one(path(EVERY_POOL)),
        Reach::Scope => "[]".to_owned(),
    };
    match resource {
        Resource::Bucket => "[registers]".into(),
        Resource::Root(path) => one(literal(path)),
        Resource::TypedRegisters => one(format!("{REGISTER_SPACE_PREFIX}/rtdb/*")),
        Resource::Scoped { kind: ScopeKind::Pool, reach, tail } => pooled(*reach, &|pool| format!("{REGISTER_SPACE_PREFIX}/rtdb/pool/{pool}/{}", literal(tail))),
        Resource::Scoped { kind: ScopeKind::Cell, tail, .. } => one(format!("{REGISTER_SPACE_PREFIX}/rtdb/cell/${{cell}}/{}", literal(tail))),
        Resource::Scoped { kind: ScopeKind::Domain, tail, .. } => one(format!("{REGISTER_SPACE_PREFIX}/rtdb/domain/${{domain}}/{}", literal(tail))),
        Resource::Heads(reach) => pooled(*reach, &|pool| format!("head/{pool}/*")),
        Resource::AllHeadObjects => one(format!("{}*", HeadCensus::PREFIX)),
        Resource::DomainHeads => format!(r#"[for name, bound in node_pools : "{front}head/${{name}}/*" if bound == domain]"#),
        Resource::Hints => one("hint/${cell}/*".into()),
    }
}

fn list_expression(resources: &[Resource], arn: bool) -> String {
    match resources {
        [one] => resource_expression(one, arn),
        many => format!("concat({})", many.iter().map(|resource| resource_expression(resource, arn)).collect::<Vec<_>>().join(", ")),
    }
}

/// `root`'s rendered statements as a Terraform template over `registers`, `cell`, `domain`, `pool` and `node_pools`
/// (and the cell root's role facts). Renders a JSON object of statement lists keyed by section.
pub fn terraform_template(root: Root) -> String {
    let sections = sections(root).into_iter()
        .map(|(name, statements)| {
            let statements = statements.iter().map(|statement| format!("    {}", statement.template())).collect::<Vec<_>>().join(",\n");
            format!("  \"{name}\": [\n{statements}\n  ]")
        })
        .collect::<Vec<_>>()
        .join(",\n");
    format!("{{\n{sections}\n}}\n")
}

/// `root`'s rendered statements over one deployment's facts, as the JSON object its template renders to.
pub fn concrete(root: Root, facts: &Facts) -> Value {
    let member_facts = Facts { pool: Some("${aws:PrincipalTag/rtdb_pool}".into()), ..facts.clone() };
    Value::Object(sections(root).into_iter()
        .map(|(name, statements)| {
            let facts = if name.starts_with("member_") { &member_facts } else { facts };
            (name.to_owned(), Value::Array(statements.iter().map(|statement| statement.concrete(facts)).collect()))
        })
        .collect())
}
