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
//! Head reads and conditional writes are confined to the registered storage domain.
//!
//! [`terraform_template`] is a root's statements as a Terraform template over the deployment's facts (`registers`,
//! `cell`, `domain`, and `pool`, plus `node_roles` for the cell root); `aws/terraform/rtdb-cell` and
//! `aws/terraform/rtdb-pool` render theirs with `templatefile`, and `rtdb iam-policy cell|pool` prints them.

use rtdb_blob::{RegisterSpace, StorageRoot};
use rtdb_cell::records::{ControlFamily, PoolDomainRecord};
use rtdb_identity::accounts::CELL_ACCOUNTS;
use rtdb_log::scoped_head::{HEAD_ANNEX_PREFIX, HeadCensus};
use rtdb_store::register::{GrantClass, RegisterNamespace, ScopeKind};
use rtdb_value::{error::{Anomaly, Result}, names::{CellName, DomainName, PoolName}};
use serde_json::{Map, Value, json};

#[cfg(test)]
mod tests;

/// The principal classes that touch the registers bucket, one per process role.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Principal {
    Node,
    Worker,
    /// A read follower: it reads what a node reads and writes membership only in its own pool.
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
    GrantClass::CellCreateOnly,
    GrantClass::CellMutable,
    GrantClass::CellAdmin,
    GrantClass::CellTrustCreateOnly,
    GrantClass::DomainMutable,
];

const fn class_sid(class: GrantClass) -> &'static str {
    match class {
        GrantClass::SelfOwned => "PoolSelf",
        GrantClass::PoolCreateOnly => "PoolCreate",
        GrantClass::PoolMutable => "PoolMutable",
        GrantClass::CellCreateOnly => "CellCreate",
        GrantClass::CellMutable => "CellMutable",
        GrantClass::CellAdmin => "CellAdmin",
        GrantClass::CellTrustCreateOnly => "CellTrustCreate",
        GrantClass::DomainMutable => "DomainMutable",
    }
}

/// Which scopes of a class a grant reaches: a pool-scoped class's own pool or every pool of the cell (the wildcard pool
/// scope, never a list of pools), or the one cell or domain of a cell- or domain-scoped class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    OwnPool,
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
    /// Put subject to the bucket policy and delete under an observed ETag.
    Membership,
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
        (Node | Follower | Worker, SelfOwned) => Grant::write(OwnPool, Write::Membership, OwnPool),
        (Node, PoolCreateOnly) => Grant::write(EveryPool, Write::CreateOnly, OwnPool),
        (Node, PoolMutable) => Grant::write(EveryPool, Write::Conditional, OwnPool),
        (Node, CellCreateOnly) => Grant::write(Scope, Write::CreateOnly, Scope),
        (Node, CellMutable | DomainMutable) => Grant::write(Scope, Write::Conditional, Scope),
        (Node, CellAdmin | CellTrustCreateOnly) => Grant::read(Scope),
        (Worker, PoolCreateOnly | PoolMutable | CellCreateOnly | CellMutable | CellAdmin | CellTrustCreateOnly | DomainMutable) => Grant::NONE,
        (Follower, PoolCreateOnly | PoolMutable) => Grant::read(EveryPool),
        (Follower, CellCreateOnly | CellMutable | CellAdmin | DomainMutable) => Grant::read(Scope),
        (Follower, CellTrustCreateOnly) => Grant::NONE,
        (Ingress, SelfOwned) => Grant::read(EveryPool),
        (Ingress, CellCreateOnly | CellAdmin) => Grant::read(Scope),
        (Ingress, PoolCreateOnly | PoolMutable | CellMutable | CellTrustCreateOnly | DomainMutable) => Grant::NONE,
        (Control, SelfOwned) => Grant::read(EveryPool),
        (Control, PoolMutable) => Grant::write(EveryPool, Write::Conditional, EveryPool),
        (Control, CellCreateOnly | CellAdmin) => Grant::write(Scope, Write::Conditional, Scope),
        (Control, CellTrustCreateOnly) => Grant::write(Scope, Write::CreateOnly, Scope),
        (Control, PoolCreateOnly | CellMutable | DomainMutable) => Grant::NONE,
    }
}

const MEMBER_POOL: &str = "${aws:PrincipalTag/rtdb_pool}";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RegisterScope {
    Cell,
    Domain,
    OwnPool,
    EveryPool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RegisterSelection {
    Exact,
    Child(&'static str),
    Descendants,
}

/// One managed register locator with the policy selection applied after binding its scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RegisterLocator {
    namespace: RegisterNamespace,
    scope: RegisterScope,
    selection: RegisterSelection,
}

impl RegisterLocator {
    fn new(namespace: RegisterNamespace, reach: Reach, selection: RegisterSelection) -> Self {
        let scope = match (namespace.scope_kind(), reach) {
            (ScopeKind::Cell, Reach::Scope) => RegisterScope::Cell,
            (ScopeKind::Domain, Reach::Scope) => RegisterScope::Domain,
            (ScopeKind::Pool, Reach::OwnPool) => RegisterScope::OwnPool,
            (ScopeKind::Pool, Reach::EveryPool) => RegisterScope::EveryPool,
            _ => panic!("register scope {:?} cannot use {reach:?}", namespace.scope_kind()),
        };
        Self { namespace, scope, selection }
    }

    fn path(self, binding: &str, serialize_literal: fn(&str) -> String) -> String {
        let (before_scope, after_scope) = self.namespace.path_parts();
        let selection = match self.selection {
            RegisterSelection::Exact => String::new(),
            RegisterSelection::Child(child) => format!("/{child}"),
            RegisterSelection::Descendants => "/*".into(),
        };
        let mount = managed_register_prefix();
        let before_scope = serialize_literal(&before_scope);
        let after_scope = serialize_literal(&after_scope);
        let selection = serialize_literal(&selection);
        format!("{mount}/{before_scope}{binding}{after_scope}{selection}")
    }
}

fn managed_register_prefix() -> rtdb_blob::ObjectKey {
    RegisterSpace::physical_prefix(&StorageRoot::root()).expect("the managed register mount uses the bucket root")
}

fn typed_registers_path() -> String {
    format!("{}/{}/*", managed_register_prefix(), RegisterNamespace::ROOT)
}

/// One resource pattern of a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Resource {
    /// The bucket itself.
    Bucket,
    /// `<path>` from the bucket's root.
    Root(&'static str),
    /// All RTDB typed registers under the provider register space.
    TypedRegisters,
    Register(RegisterLocator),
    /// Every object in the physical Logkeeper head namespace.
    AllHeadObjects,
    AllHeadAnnexes,
    /// Logkeeper heads in the node's registered storage domain.
    DomainHeads,
    DomainHeadAnnexes,
    /// Logkeeper's keeper hints `hint/<cell>/*`.
    Hints,
}

/// The condition of a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Condition {
    /// The put creates: `s3:if-none-match = "*"`.
    CreateOnly,
    /// The put swaps under an observed ETag: `s3:if-match` is present.
    CompareAndSwap,
    /// A delete carrying a specific ETag.
    TaggedDelete,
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
enum Effect {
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
struct Statement {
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

fn register_resource(namespace: RegisterNamespace, reach: Reach, selection: RegisterSelection) -> Resource {
    Resource::Register(RegisterLocator::new(namespace, reach, selection))
}

/// The role statements of `principal`.
fn role_statements(principal: Principal) -> Vec<Statement> {
    let mut statements = Vec::new();
    for class in CLASSES {
        let grant = grant(principal, class);
        if let Some(reach) = grant.read {
            let resource = register_resource(RegisterNamespace::Class(class), reach, RegisterSelection::Descendants);
            let (actions, resources) = match class {
                GrantClass::SelfOwned => (vec!["s3:GetObject", "s3:ListBucket"], vec![Resource::Bucket, resource]),
                _ => (vec!["s3:GetObject"], vec![resource]),
            };
            statements.push(Statement::allow(format!("{}{}Read", principal.sid(), class_sid(class)), actions, resources, None));
        }
        if let Some((write, reach)) = grant.write {
            let resource = register_resource(RegisterNamespace::Class(class), reach, RegisterSelection::Descendants);
            let sid = format!("{}{}", principal.sid(), class_sid(class));
            let (actions, condition) = match write {
                Write::CreateOnly => (vec!["s3:PutObject"], Some(Condition::CreateOnly)),
                Write::Conditional => (vec!["s3:PutObject", "s3:DeleteObject"], None),
                Write::Membership => {
                    statements.push(Statement::allow(
                        format!("{sid}Delete"), vec!["s3:DeleteObject"], vec![resource.clone()], Some(Condition::TaggedDelete),
                    ));
                    (vec!["s3:PutObject"], None)
                }
            };
            statements.push(Statement::allow(format!("{sid}Write"), actions, vec![resource], condition));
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
            vec![Resource::DomainHeads, Resource::DomainHeadAnnexes, Resource::Hints], None,
        ));
        let every = |kind, reach| register_resource(RegisterNamespace::Scope(kind), reach, RegisterSelection::Descendants);
        statements.push(Statement::allow(
            format!("{}BucketList", principal.sid()), vec!["s3:ListBucket"], vec![Resource::Bucket],
            Some(Condition::Prefixes(vec![
                every(ScopeKind::Pool, Reach::OwnPool), every(ScopeKind::Cell, Reach::Scope), every(ScopeKind::Domain, Reach::Scope), Resource::Hints,
            ])),
        ));
    }
    if principal == Principal::Node {
        statements.push(Statement::allow(
            "NodeKeeperHeadCreate".into(), vec!["s3:PutObject"], vec![Resource::DomainHeads, Resource::DomainHeadAnnexes], Some(Condition::CreateOnly),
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
            "ControlTerminalHeadAnnex".into(), vec!["s3:GetObject"],
            vec![Resource::AllHeadAnnexes], None,
        ));
        statements.push(Statement::allow(
            "ControlFenceRecoveryList".into(), vec!["s3:ListBucket"], vec![Resource::Bucket],
            Some(Condition::Prefixes(vec![
                Resource::Root(HeadCensus::PREFIX),
                register_resource(RegisterNamespace::Family(ControlFamily::FenceEnrollment.declaration()), Reach::Scope, RegisterSelection::Exact),
                cell_fence_family(ControlFamily::FenceEnrollment),
            ])),
        ));
        statements.push(Statement::allow(
            "ControlTerminalPrincipalRevocationList".into(), vec!["s3:ListBucket"], vec![Resource::Bucket],
            Some(Condition::Prefixes(vec![cell_fence_family(ControlFamily::TerminalPrincipalRevocation)])),
        ));
    }
    statements
}

fn head_swap() -> Statement {
    Statement::allow(
        "NodeKeeperHeadSwap".into(), vec!["s3:PutObject"], vec![Resource::DomainHeads, Resource::DomainHeadAnnexes], Some(Condition::CompareAndSwap),
    )
}

fn pool_domain() -> Resource {
    let binding = ControlFamily::PoolDomain.declaration();
    register_resource(RegisterNamespace::Family(binding), Reach::EveryPool, RegisterSelection::Child(PoolDomainRecord::KEY_SUFFIX))
}

fn cell_fence_family(family: ControlFamily) -> Resource {
    register_resource(RegisterNamespace::Family(family.declaration()), Reach::Scope, RegisterSelection::Descendants)
}

/// The break-glass statement letting the control role delete a pool's storage-domain binding, rendered only when the
/// deployment enables it.
fn control_break_glass() -> Vec<Statement> {
    vec![Statement::allow(
        "BreakGlassDomainRebind".into(), vec!["s3:DeleteObject"], vec![pool_domain()], None,
    )]
}

/// The classes a node may read but never overwrite, over every scope it reads them in.
fn node_protected() -> Vec<Resource> {
    CLASSES.into_iter()
        .filter(|class| {
            let grant = grant(Principal::Node, *class);
            grant.read.is_some() && !matches!(grant.write, Some((Write::Conditional | Write::Membership, _)))
        })
        .map(|class| {
            let reach = match class.scope_kind() { ScopeKind::Pool => Reach::EveryPool, ScopeKind::Cell | ScopeKind::Domain => Reach::Scope };
            register_resource(RegisterNamespace::Class(class), reach, RegisterSelection::Descendants)
        })
        .collect()
}

fn cell_accounts() -> Resource {
    register_resource(RegisterNamespace::Family(CELL_ACCOUNTS), Reach::Scope, RegisterSelection::Descendants)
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
fn bucket_statements() -> Vec<Statement> {
    let revocations = cell_fence_family(ControlFamily::TerminalPrincipalRevocation);
    vec![
        Statement::deny("DenyInsecureTransport", vec!["s3:*"], vec![Resource::Bucket, Resource::Root("*")], Condition::InsecureTransport),
        Statement::deny("DenyUnconditionalWrites", vec!["s3:PutObject"], vec![Resource::TypedRegisters, Resource::AllHeadObjects, Resource::AllHeadAnnexes], Condition::Unconditional),
        Statement::deny("DenyNodeProtectedCompareAndSet", vec!["s3:PutObject"], node_protected(), Condition::NodeCompareAndSet),
        Statement::deny("DenyNodeProtectedDelete", vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], node_protected(), Condition::Node),
        Statement::deny("DenyForeignTerminalPrincipalRevocationWrites", vec!["s3:PutObject"], vec![revocations.clone()], Condition::OutsideControl),
        Statement::deny("DenyTerminalPrincipalRevocationSwap", vec!["s3:PutObject"], vec![revocations.clone()], Condition::CompareAndSwap),
        Statement::deny("DenyTerminalPrincipalRevocationDelete", vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], vec![revocations], None),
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
fn sections(root: Root) -> Vec<(&'static str, Vec<Statement>)> {
    let mut sections = Principal::ALL.into_iter()
        .filter(|principal| Root::of(*principal) == root)
        .map(|principal| (principal.role(), role_statements(principal)))
        .collect::<Vec<_>>();
    if root == Root::Cell {
        sections.push(("control_break_glass", control_break_glass()));
        sections.push(("bucket", bucket_statements()));
        sections.push(("issuer", issuer_statements()));
        for (name, domain_name, principal) in [
            ("member_node", Some("member_node_heads"), Principal::Node),
            ("member_worker", None, Principal::Worker),
            ("member_follower", Some("member_follower_heads"), Principal::Follower),
        ] {
            let (heads, other) = role_statements(principal).into_iter()
                .partition(|statement| statement.resources.contains(&Resource::DomainHeads));
            sections.push((name, other));
            if let Some(domain_name) = domain_name {
                sections.push((domain_name, heads));
            }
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
    pub cell: CellName,
    pub domain: DomainName,
    /// The pool whose root renders the statements; `None` for the cell root.
    pub pool: Option<PoolName>,
    /// The ARN pattern every pool's node role matches, including cell accounts when present.
    pub node_roles: String,
    /// The one home role that may change cell account records.
    pub control_role: String,
}

impl Resource {
    fn paths(&self, facts: &Facts, pool: Option<&str>) -> Vec<String> {
        match self {
            Self::Bucket => Vec::new(),
            Self::Root(path) => vec![(*path).to_owned()],
            Self::TypedRegisters => vec![typed_registers_path()],
            Self::Register(locator) => {
                let binding = match locator.scope {
                    RegisterScope::Cell => facts.cell.as_str(),
                    RegisterScope::Domain => facts.domain.as_str(),
                    RegisterScope::OwnPool => pool.expect("pool scope was bound before rendering"),
                    RegisterScope::EveryPool => EVERY_POOL,
                };
                vec![locator.path(binding, str::to_owned)]
            }
            Self::AllHeadObjects => vec![format!("{}*", HeadCensus::PREFIX)],
            Self::AllHeadAnnexes => vec![format!("{HEAD_ANNEX_PREFIX}*")],
            Self::DomainHeadAnnexes => vec![format!("{HEAD_ANNEX_PREFIX}{}/*", facts.domain)],
            Self::DomainHeads => vec![format!("head/{}/*", facts.domain)],
            Self::Hints => vec![format!("hint/{}/*", facts.cell)],
        }
    }

    fn arns(&self, facts: &Facts, pool: Option<&str>) -> Vec<String> {
        match self {
            Self::Bucket => vec![facts.registers.clone()],
            _ => self.paths(facts, pool).into_iter().map(|path| format!("{}/{path}", facts.registers)).collect(),
        }
    }
}

impl Condition {
    fn concrete(&self, facts: &Facts, pool: Option<&str>) -> Value {
        match self {
            Self::CreateOnly => json!({"StringEquals": {"s3:if-none-match": "*"}}),
            Self::CompareAndSwap => json!({"Null": {"s3:if-match": "false"}}),
            Self::TaggedDelete => json!({"Null": {"s3:if-match": "false"}, "StringNotEquals": {"s3:if-match": "*"}}),
            Self::InsecureTransport => json!({"Bool": {"aws:SecureTransport": "false"}}),
            Self::Unconditional => json!({"Null": {"s3:if-none-match": "true", "s3:if-match": "true"}}),
            Self::NodeCompareAndSet => json!({"ArnLike": {"aws:PrincipalArn": facts.node_roles}, "Null": {"s3:if-match": "false"}}),
            Self::Node => json!({"ArnLike": {"aws:PrincipalArn": facts.node_roles}}),
            Self::OutsideControl => json!({"ArnNotEquals": {"aws:PrincipalArn": facts.control_role}}),
            Self::Prefixes(prefixes) => {
                json!({"StringLike": {"s3:prefix": prefixes.iter().flat_map(|prefix| prefix.paths(facts, pool)).collect::<Vec<_>>()}})
            }
        }
    }

    fn template(&self) -> String {
        match self {
            Self::CreateOnly => r#"{"StringEquals": {"s3:if-none-match": "*"}}"#.into(),
            Self::CompareAndSwap => r#"{"Null": {"s3:if-match": "false"}}"#.into(),
            Self::TaggedDelete => r#"{"Null": {"s3:if-match": "false"}, "StringNotEquals": {"s3:if-match": "*"}}"#.into(),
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
    fn concrete(&self, facts: &Facts, pool: Option<&str>) -> Value {
        let mut statement = Map::new();
        statement.insert("Sid".into(), json!(self.sid));
        statement.insert("Effect".into(), json!(self.effect.as_str()));
        if self.every_principal {
            statement.insert("Principal".into(), json!("*"));
        }
        statement.insert("Action".into(), json!(self.actions));
        statement.insert("Resource".into(), json!(self.resources.iter().flat_map(|resource| resource.arns(facts, pool)).collect::<Vec<_>>()));
        if let Some(condition) = &self.condition {
            statement.insert("Condition".into(), condition.concrete(facts, pool));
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
    match resource {
        Resource::Bucket => "[registers]".into(),
        Resource::Root(path) => one(literal(path)),
        Resource::TypedRegisters => one(typed_registers_path()),
        Resource::Register(locator) => {
            let binding = match locator.scope {
                RegisterScope::Cell => "${cell}",
                RegisterScope::Domain => "${domain}",
                RegisterScope::OwnPool => "${pool}",
                RegisterScope::EveryPool => EVERY_POOL,
            };
            one(locator.path(binding, literal))
        }
        Resource::AllHeadObjects => one(format!("{}*", HeadCensus::PREFIX)),
        Resource::AllHeadAnnexes => one(format!("{HEAD_ANNEX_PREFIX}*")),
        Resource::DomainHeadAnnexes => one(format!("{HEAD_ANNEX_PREFIX}${{domain}}/*")),
        Resource::DomainHeads => one("head/${domain}/*".into()),
        Resource::Hints => one("hint/${cell}/*".into()),
    }
}

fn list_expression(resources: &[Resource], arn: bool) -> String {
    match resources {
        [one] => resource_expression(one, arn),
        many => format!("concat({})", many.iter().map(|resource| resource_expression(resource, arn)).collect::<Vec<_>>().join(", ")),
    }
}

/// `root`'s rendered statements as a Terraform template over `registers`, `cell`, `domain` and `pool`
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
pub fn concrete(root: Root, facts: &Facts) -> Result<Value> {
    if root == Root::Pool && facts.pool.is_none() {
        return Err(Anomaly::from_code(rtdb_value::errors::INVALID_POOL_NAME, "A pool policy requires a bound pool"));
    }
    Ok(Value::Object(sections(root).into_iter()
        .map(|(name, statements)| {
            let pool = if name.starts_with("member_") { Some(MEMBER_POOL) } else { facts.pool.as_ref().map(PoolName::as_str) };
            (name.to_owned(), Value::Array(statements.iter().map(|statement| statement.concrete(facts, pool)).collect()))
        })
        .collect()))
}
