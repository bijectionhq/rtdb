//! The IAM statements of the cell's registers bucket and of Logkeeper's, rendered from the register-family grant classes (Pass O §2, §3.4).
//!
//! Each typed register key is relative to the provider register space (`registers/` at the bucket root).
//! Its suffix is `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` (`rtdb_register_schema::register::RegisterFamily`),
//! so a grant is one decision per (principal, grant class) and names no family.
//! [`grant`] is that decision, an exhaustive match under contract (`right_step.rs`), and every statement here is derived from it.
//! The bucket policy denies a node compare-and-set and delete on every class a node may read but never overwrite.
//!
//! A cell deploys as one module that runs a pool module for each pool, so the statements split by [`Root`]: the cell
//! module also renders the ingress and control role policies, the control role's break-glass statement, the bucket
//! policies and what the issuer and the keepers read. The resource and identity grants use the same declarations, with either the pool tag or a concrete name.
//! Cell-wide reads use a wildcard pool prefix.
//! Head reads and conditional writes are confined to the registered storage domain. They name Logkeeper's own registers
//! bucket, which holds no RTDB register. In RTDB's a keeper only finds and reads the pools' domains.
//! What RTDB writes beside a head, the [`KEEPER_SIDECARS`], lies in RTDB's own bucket.
//!
//! The key homes have a [`Policy`] of their own ([`key_home`]): who reads, creates, replaces and unwraps which key.
//!
//! [`terraform_template`] is one policy of a root as a Terraform template over the deployment's facts, the fields of [`Facts`];
//! `aws/terraform/rtdb-cell` and `aws/terraform/rtdb-pool` render theirs with `templatefile`, and
//! `rtdb iam-policy cell|pool registers|key-home` prints them.

//!
//! Everything here is a value over the names that other crates declare. It opens no provider, reads no environment and knows no process.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod acts;
pub mod storage_rights;

use rtdb_blob::{RegisterSpace, StorageRoot};
use logkeeper_proto::locator::{Part, cluster_prefixes, scope_prefixes};
use logkeeper_contract::{ClusterId, ScopeId};
use rtdb_register_schema::register::{GrantClass, RegisterNamespace, ScopeKind};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::{CellName, DomainName, PoolName}};
use serde_json::{Map, Value, json};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod iam_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod iam_w41_step;
mod key_home;
mod register_access;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod right_step;
pub use key_home::KeyHomeFacts;
pub use right_step::{Grant, Principal, Reach, Write, grant};
use iam_step::{self as step, HeadRight, PutTag, SectionPool, WriteForm};
use iam_w41_step::{CellSection, cell_section, takes_control};
use right_step::{RegisterScope, may_list, scope_of, shields};

#[cfg(test)]
mod tests;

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
pub const CLASSES: [GrantClass; 9] = [
    GrantClass::SelfOwned,
    GrantClass::PoolCreateOnly,
    GrantClass::PoolMutable,
    GrantClass::CellCreateOnly,
    GrantClass::CellMutable,
    GrantClass::CellAdmin,
    GrantClass::CellTrustCreateOnly,
    GrantClass::CellControlOnly,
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
        GrantClass::CellControlOnly => "CellControlOnly",
        GrantClass::DomainMutable => "DomainMutable",
    }
}

const MEMBER_POOL: &str = "${aws:PrincipalTag/rtdb_pool}";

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
        #[allow(clippy::panic, reason = "The access tables of this module give each reach. A policy over a wrong scope must not be rendered.")]
        let Some(scope) = scope_of(namespace.scope_kind(), reach) else {
            panic!("register scope {:?} cannot use {reach:?}", namespace.scope_kind())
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

#[allow(clippy::expect_used, reason = "The root and the register space are constants of this program.")]
fn managed_register_prefix() -> rtdb_blob::ObjectKey {
    RegisterSpace::physical_prefix(&StorageRoot::root()).expect("the managed register mount uses the bucket root")
}

fn typed_registers_path() -> String {
    format!("{}/{}/*", managed_register_prefix(), RegisterNamespace::ROOT)
}

/// The records that RTDB keeps beside each Logkeeper head, by storage domain and database: the keepers installed, the seals
/// prepared, the votes held and the evidence of a seal or an end.
const KEEPER_SIDECARS: &str = "keepers";

fn keeper_sidecars_path(below: &str) -> String {
    format!("{}/{}/{KEEPER_SIDECARS}/{below}", managed_register_prefix(), RegisterNamespace::ROOT)
}

/// The objects under a storage domain's `head-annex/` prefix, where Logkeeper records how far the upkeep of the logs has got.
/// The second stands for `<log>/retirement-after` and `<log>/orphan-after`, since IAM limits the length of a policy.
const MAINTENANCE_CURSORS: [&str; 2] = ["retirement-directory", "*/*-after"];

/// A bucket of registers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Store {
    /// RTDB's own.
    Registers,
    /// Logkeeper's own: the heads, the pools' directories and the hints.
    Log,
}

impl Store {
    fn arn(self, facts: &Facts) -> &str {
        match self {
            Self::Registers => &facts.registers,
            Self::Log => &facts.log_registers,
        }
    }

    /// The variable of the template that holds its ARN.
    const fn variable(self) -> &'static str {
        match self {
            Self::Registers => "registers",
            Self::Log => "log_registers",
        }
    }
}

/// One resource pattern of a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Resource {
    /// The bucket itself.
    Bucket(Store),
    /// `<path>` from the bucket's root.
    Root(Store, &'static str),
    /// All RTDB typed registers under the provider register space.
    TypedRegisters,
    Register(RegisterLocator),
    /// Every object in the physical Logkeeper head namespace.
    AllHeadObjects,
    /// Logkeeper heads in the node's registered storage domain.
    DomainHeads,
    /// The [`MAINTENANCE_CURSORS`] of that domain.
    DomainMaintenanceCursors,
    /// Logkeeper's keeper hints `hint/<cell>/*`.
    Hints,
    /// The [`KEEPER_SIDECARS`] of the node's registered storage domain.
    DomainKeeperSidecars,
    /// The evidence of every database, each object named by the digest of its bytes.
    AllKeeperEvidence,
    /// A part of a key home.
    KeyHome(key_home::Place),
}

/// The condition of a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Condition {
    /// The put creates: `s3:if-none-match = "*"`.
    CreateOnly,
    /// The put swaps under an observed ETag: `s3:if-match` is present.
    CompareAndSwap,
    /// Delete only with a specific ETag. S3 also accepts a wildcard that checks only existence.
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
    /// The same, one path segment at a time: `s3:delimiter = "/"`.
    Segments(Vec<Resource>),
    /// The wrapped key is of this kind.
    Wraps(key_home::Wrapping),
    /// Any of these callers.
    From(Callers),
    /// Any of these callers, over a wrapped key of this kind.
    WrapsFrom(key_home::Wrapping, Callers),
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
    /// The statement covers every resource but `resources` (`NotResource`).
    pub all_but: bool,
    pub condition: Option<Condition>,
}

impl Statement {
    fn allow(sid: String, actions: Vec<&'static str>, resources: Vec<Resource>, condition: Option<Condition>) -> Self {
        Self { sid, effect: Effect::Allow, every_principal: false, actions, resources, all_but: false, condition }
    }

    /// A denial in a bucket's own policy.
    fn deny(sid: &str, actions: Vec<&'static str>, resources: Vec<Resource>, condition: impl Into<Option<Condition>>) -> Self {
        Self { effect: Effect::Deny, every_principal: true, ..Self::allow(sid.to_owned(), actions, resources, condition.into()) }
    }

    fn resource_key(&self) -> &'static str { iam_w41_step::resource_key(self.all_but) }
}

fn register_resource(namespace: RegisterNamespace, reach: Reach, selection: RegisterSelection) -> Resource {
    Resource::Register(RegisterLocator::new(namespace, reach, selection))
}

fn write_form(write: Write) -> WriteForm {
    match write {
        Write::CreateOnly => WriteForm::Create,
        Write::Conditional => WriteForm::Replace,
        Write::Swap => WriteForm::Swap,
        Write::Membership => WriteForm::Presence,
    }
}

/// The statements that let a role write `resource`, whose names begin with `stem`.
fn write_statements(stem: &str, form: WriteForm, resource: Resource) -> Vec<Statement> {
    let delete = step::deletes_by_tag(form).then(|| Statement::allow(
        format!("{stem}Delete"), vec!["s3:DeleteObject"], vec![resource.clone()], Some(Condition::TaggedDelete),
    ));
    let mut actions = vec!["s3:PutObject"];
    if step::deletes_as_it_puts(form) { actions.push("s3:DeleteObject"); }
    let condition = step::put_tag(form).map(|tag| match tag {
        PutTag::Absent => Condition::CreateOnly,
        PutTag::Seen => Condition::CompareAndSwap,
    });
    let write = Statement::allow(format!("{stem}Write"), actions, vec![resource], condition);
    delete.into_iter().chain([write]).collect()
}

/// What `principal` may do with the records of `class`.
fn class_statements(principal: Principal, class: GrantClass) -> Vec<Statement> {
    let grant = grant(principal, class);
    let stem = format!("{}{}", principal.sid(), class_sid(class));
    let records = |reach| register_resource(RegisterNamespace::Class(class), reach, RegisterSelection::Descendants);
    let read = grant.read.map(|reach| Statement::allow(format!("{stem}Read"), vec!["s3:GetObject"], vec![records(reach)], None));
    let write = grant.write.map(|(write, reach)| write_statements(&stem, write_form(write), records(reach)));
    read.into_iter().chain(write.into_iter().flatten()).collect()
}

/// The prefixes that a member of a data pool lists: its own pool, the classes of the cell that it reads and its domain.
fn member_prefixes(principal: Principal) -> Vec<Resource> {
    let every = |kind, reach| register_resource(RegisterNamespace::Scope(kind), reach, RegisterSelection::Descendants);
    let listed_cell_classes = [GrantClass::CellCreateOnly, GrantClass::CellMutable, GrantClass::CellAdmin, GrantClass::CellTrustCreateOnly];
    let mut prefixes = vec![every(ScopeKind::Pool, Reach::OwnPool)];
    prefixes.extend(listed_cell_classes.into_iter().filter(|class| may_list(grant(principal, *class))).map(|class| {
        register_resource(RegisterNamespace::Class(class), Reach::Scope, RegisterSelection::Descendants)
    }));
    prefixes.push(every(ScopeKind::Domain, Reach::Scope));
    prefixes
}

/// The prefixes of every class that `principal` reads, where it reads them.
fn class_prefixes(principal: Principal) -> Vec<Resource> {
    CLASSES.into_iter()
        .filter_map(|class| grant(principal, class).read.map(|reach| {
            register_resource(RegisterNamespace::Class(class), reach, RegisterSelection::Descendants)
        }))
        .collect()
}

/// The role statements of `principal`.
fn role_statements(principal: Principal) -> Vec<Statement> {
    let mut statements = CLASSES.into_iter().flat_map(|class| class_statements(principal, class)).collect::<Vec<_>>();
    statements.push(bucket_profile(principal));
    let heads = step::head_right(principal == Principal::Node, principal == Principal::Follower);
    let writes_heads = matches!(heads, HeadRight::Write);
    let prefixes = if step::reads_heads(heads) {
        let mut read = vec![Resource::DomainHeads, Resource::Hints];
        if writes_heads { read.push(Resource::DomainMaintenanceCursors); }
        statements.push(Statement::allow(format!("{}KeeperHeadsAndHints", principal.sid()), vec!["s3:GetObject"], read, None));
        statements.push(Statement::allow(
            format!("{}KeeperSidecarsRead", principal.sid()), vec!["s3:GetObject"], vec![Resource::DomainKeeperSidecars], None,
        ));
        member_prefixes(principal)
    } else {
        class_prefixes(principal)
    };
    if step::lists_bucket(prefixes.len()) {
        statements.push(Statement::allow(
            format!("{}BucketList", principal.sid()), vec!["s3:ListBucket"], vec![Resource::Bucket(Store::Registers)],
            Some(Condition::Prefixes(prefixes)),
        ));
    }
    if principal == Principal::Worker { statements.push(register_access::worker()); }
    if writes_heads {
        statements.extend([head_create(), head_swap()]);
        // The bucket's own policy refuses a put without a condition, and any that would replace evidence.
        statements.push(Statement::allow("NodeKeeperSidecarsWrite".into(), vec!["s3:PutObject"], vec![Resource::DomainKeeperSidecars], None));
    }
    statements
}

fn bucket_profile(principal: Principal) -> Statement {
    Statement::allow(
        format!("{}RegistersBucketProfile", principal.sid()),
        vec!["s3:GetBucketVersioning", "s3:GetBucketObjectLockConfiguration", "s3:GetLifecycleConfiguration"],
        vec![Resource::Bucket(Store::Registers)],
        None,
    )
}

fn head_create() -> Statement {
    Statement::allow(
        "NodeKeeperHeadCreate".into(), vec!["s3:PutObject"], vec![Resource::DomainHeads, Resource::DomainMaintenanceCursors], Some(Condition::CreateOnly),
    )
}

fn head_swap() -> Statement {
    Statement::allow(
        "NodeKeeperHeadSwap".into(), vec!["s3:PutObject"], vec![Resource::DomainHeads, Resource::DomainMaintenanceCursors], Some(Condition::CompareAndSwap),
    )
}

/// The classes a node may read but never overwrite, over every scope it reads them in.
fn node_protected() -> Vec<Resource> {
    CLASSES.into_iter()
        .filter(|class| shields(grant(Principal::Node, *class)))
        .map(|class| {
            let reach = match class.scope_kind() { ScopeKind::Pool => Reach::EveryPool, ScopeKind::Cell | ScopeKind::Domain => Reach::Scope };
            register_resource(RegisterNamespace::Class(class), reach, RegisterSelection::Descendants)
        })
        .collect()
}

fn deny_insecure_transport(store: Store) -> Statement {
    Statement::deny("DenyInsecureTransport", vec!["s3:*"], vec![Resource::Bucket(store), Resource::Root(store, "*")], Condition::InsecureTransport)
}

/// The own policy of Logkeeper's registers bucket. Each of its objects, a head, a directory or a hint, is created or replaces
/// the version read.
fn log_bucket_statements() -> Vec<Statement> {
    vec![
        deny_insecure_transport(Store::Log),
        Statement::deny("DenyUnconditionalWrites", vec!["s3:PutObject"], vec![Resource::Root(Store::Log, "*")], Condition::Unconditional),
    ]
}

/// The registers bucket's own policy.
fn bucket_statements() -> Vec<Statement> {
    let mut statements = vec![
        deny_insecure_transport(Store::Registers),
        Statement::deny("DenyUnconditionalWrites", vec!["s3:PutObject"], vec![Resource::TypedRegisters], Condition::Unconditional),
        Statement::deny("DenyNodeProtectedCompareAndSet", vec!["s3:PutObject"], node_protected(), Condition::NodeCompareAndSet),
        Statement::deny("DenyNodeProtectedDelete", vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], node_protected(), Condition::Node),
    ];
    statements.extend(register_access::bucket_denials());
    statements
}

/// The Terraform module a section is rendered in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Root {
    /// The cell module, `aws/terraform/rtdb-cell`: the cell-wide roles and the bucket policies, over no pool.
    Cell,
    /// The pool module, `aws/terraform/rtdb-pool`: one pool's node, worker and follower roles.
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
}

/// What a template covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    /// RTDB's registers bucket and Logkeeper's.
    Registers,
    /// The two key homes, each with its two buckets and its KMS key.
    KeyHome,
}

impl Policy {
    pub const ALL: [Self; 2] = [Self::Registers, Self::KeyHome];

    /// The name `rtdb iam-policy` takes.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Registers => "registers",
            Self::KeyHome => "key-home",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|policy| policy.as_str() == name)
    }

    /// The template's name in each root's module.
    pub const fn template_file(self) -> &'static str {
        match self {
            Self::Registers => "registers-policy.generated.json.tftpl",
            Self::KeyHome => "key-home-policy.generated.json.tftpl",
        }
    }
}

fn sections(root: Root, policy: Policy) -> Vec<(&'static str, Vec<Statement>)> {
    match policy {
        Policy::Registers => register_sections(root),
        Policy::KeyHome => key_home::sections(root),
    }
}

/// The sections `root` renders for the registers, in order: each of its roles' statements, then, for the cell, the control
/// role's break-glass statement and the policies of both buckets.
fn register_sections(root: Root) -> Vec<(&'static str, Vec<Statement>)> {
    let cell = root == Root::Cell;
    let mut sections = Principal::ALL.into_iter()
        .filter(|principal| step::hosts_role(root == Root::Pool, Root::of(*principal) == Root::Pool))
        .map(|principal| (principal.role(), hosted_statements(cell, principal)))
        .collect::<Vec<_>>();
    sections.extend((0..).map_while(|at| cell_section(cell, at)).map(cell_statements));
    sections
}

/// The statements of a role in the root that hosts it.
fn hosted_statements(cell: bool, principal: Principal) -> Vec<Statement> {
    let mut statements = role_statements(principal);
    if takes_control(cell, principal == Principal::Control) { statements.extend(register_access::control()); }
    statements
}

fn cell_statements(section: CellSection) -> (&'static str, Vec<Statement>) {
    match section {
        CellSection::ControlBreakGlass => ("control_break_glass", register_access::break_glass()),
        CellSection::Bucket => ("bucket", bucket_statements()),
        CellSection::LogBucket => ("log_bucket", log_bucket_statements()),
        CellSection::Issuer => ("issuer", register_access::issuer()),
        CellSection::Keeper => ("keeper", register_access::keeper()),
        CellSection::MemberNode => ("member_node", role_statements(Principal::Node)),
        CellSection::MemberWorker => ("member_worker", role_statements(Principal::Worker)),
        CellSection::MemberFollower => ("member_follower", role_statements(Principal::Follower)),
    }
}

/// The wildcard pool scope: every pool of the cell, in the cell's own registers bucket.
const EVERY_POOL: &str = "*";

/// One deployment's facts, for rendering concrete statements.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Facts {
    /// The registers bucket's ARN.
    pub registers: String,
    /// The ARN of Logkeeper's registers bucket.
    pub log_registers: String,
    pub cell: CellName,
    pub domain: DomainName,
    /// The pool whose root renders the statements; `None` for the cell root.
    pub pool: Option<PoolName>,
    /// The ARN pattern every pool's node role matches, including cell accounts when present.
    pub node_roles: String,
    /// The one home role that may change cell account records.
    pub control_role: String,
    pub key_home: KeyHomeFacts,
}

/// The name that `scope` takes in a locator of this deployment.
#[allow(clippy::expect_used, reason = "`concrete` refuses a pool policy without a pool, and the cell root names an own pool only in its `member_` sections, which have one. A policy with a missing scope must not be rendered.")]
fn concrete_binding<'a>(scope: RegisterScope, facts: &'a Facts, pool: Option<&'a str>) -> &'a str {
    match scope {
        RegisterScope::Cell => facts.cell.as_str(),
        RegisterScope::Domain => facts.domain.as_str(),
        RegisterScope::OwnPool => pool.expect("pool scope was bound before rendering"),
        RegisterScope::EveryPool => EVERY_POOL,
    }
}

impl Resource {
    fn paths(&self, facts: &Facts, pool: Option<&str>) -> Vec<String> {
        match self {
            Self::Bucket(_) | Self::KeyHome(_) => Vec::new(),
            Self::Root(_, path) => vec![(*path).to_owned()],
            Self::TypedRegisters => vec![typed_registers_path()],
            Self::Register(locator) => {
                let binding = concrete_binding(locator.scope, facts, pool);
                vec![locator.path(binding, str::to_owned)]
            }
            Self::DomainKeeperSidecars => vec![keeper_sidecars_path(&format!("{}/*", facts.domain.as_str()))],
            Self::AllKeeperEvidence => vec![keeper_sidecars_path("*/evidence/*")],
            Self::AllHeadObjects | Self::DomainMaintenanceCursors | Self::DomainHeads | Self::Hints => {
                #[allow(clippy::expect_used, reason = "`CellName` and `DomainName` admit only names that `ClusterId` and `ScopeId` admit.")]
                let (cluster, scope) = (
                    ClusterId::new(facts.cell.as_str()).expect("validated cell name"),
                    ScopeId::new(facts.domain.as_str()).expect("validated domain name"),
                );
                self.keeper_paths(Part::Id(&cluster), Part::Id(&scope))
            }
        }
    }

    /// The paths of Logkeeper's objects that this names. RTDB's cell is Logkeeper's cluster, and its storage domain a scope.
    /// The bucket and RTDB's own registers hold none.
    fn keeper_paths(&self, cluster: Part<'_, ClusterId>, scope: Part<'_, ScopeId>) -> Vec<String> {
        match self {
            Self::AllHeadObjects => vec![cluster_prefixes(cluster).heads.pattern()],
            Self::DomainMaintenanceCursors => {
                let prefix = scope_prefixes(cluster, scope).head_annexes;
                MAINTENANCE_CURSORS.iter().map(|cursor| format!("{}{cursor}", prefix.as_str())).collect()
            }
            Self::DomainHeads => vec![scope_prefixes(cluster, scope).heads.pattern()],
            Self::Hints => vec![cluster_prefixes(cluster).hints.pattern()],
            Self::Bucket(_) | Self::Root(..) | Self::TypedRegisters | Self::Register(_) | Self::DomainKeeperSidecars
                | Self::AllKeeperEvidence | Self::KeyHome(_) => Vec::new(),
        }
    }

    /// The registers bucket that this names or that holds it, or the part of a key home that it is.
    fn store(&self) -> std::result::Result<Store, key_home::Place> {
        match self {
            Self::Bucket(store) | Self::Root(store, _) => Ok(*store),
            Self::TypedRegisters | Self::Register(_) | Self::DomainKeeperSidecars | Self::AllKeeperEvidence => Ok(Store::Registers),
            Self::AllHeadObjects | Self::DomainMaintenanceCursors | Self::DomainHeads | Self::Hints => Ok(Store::Log),
            Self::KeyHome(place) => Err(*place),
        }
    }

    fn arns(&self, facts: &Facts, pool: Option<&str>) -> Vec<String> {
        let bucket = match self.store() {
            Ok(store) => store.arn(facts),
            Err(place) => return place.arns(facts, pool),
        };
        match self {
            Self::Bucket(_) => vec![bucket.to_owned()],
            _ => self.paths(facts, pool).into_iter().map(|path| format!("{bucket}/{path}")).collect(),
        }
    }
}

/// The callers that a condition tells apart by the ARN of their role.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Callers {
    /// Every pool's node role.
    Nodes,
    Control,
    /// Every pool's worker role, as the key buckets know it.
    KeyWorkers,
    /// The control role, as the key buckets know it.
    KeyControl,
    /// The designated recovery node of each partner cell.
    PartnerNodes,
    /// Every role of the partner cells.
    Partners,
}

impl Callers {
    /// The ARN, its pattern, or a list of patterns in this deployment.
    fn arns(self, facts: &Facts) -> Value {
        match self {
            Self::Nodes => json!(facts.node_roles),
            Self::Control => json!(facts.control_role),
            Self::KeyWorkers => json!(facts.key_home.key_workers),
            Self::KeyControl => json!(facts.key_home.key_control),
            Self::PartnerNodes => json!(facts.key_home.partner_nodes),
            Self::Partners => json!(facts.key_home.partners),
        }
    }

    /// The variable of the template that holds it.
    const fn variable(self) -> &'static str {
        match self {
            Self::Nodes => "node_roles",
            Self::Control => "control_role",
            Self::KeyWorkers => "key_workers",
            Self::KeyControl => "key_control",
            Self::PartnerNodes => "partner_nodes",
            Self::Partners => "partners",
        }
    }
}

/// An operator of a policy condition, and the value that it compares each key of the request with.
type RequestTest = (&'static str, &'static [(&'static str, &'static str)]);

/// One condition is the test of its callers, those of the wrapped key, that of its prefixes and those of the request, in this
/// order. A policy and a template render the same tests.
impl Condition {
    fn callers(&self) -> Option<(&'static str, Callers)> {
        match self {
            Self::Node | Self::NodeCompareAndSet => Some(("ArnLike", Callers::Nodes)),
            Self::OutsideControl => Some(("ArnNotEquals", Callers::Control)),
            Self::From(callers) | Self::WrapsFrom(_, callers) => Some(("ArnLike", *callers)),
            Self::CreateOnly | Self::CompareAndSwap | Self::TaggedDelete | Self::InsecureTransport | Self::Unconditional
                | Self::Prefixes(_) | Self::Segments(_) | Self::Wraps(_) => None,
        }
    }

    fn wrapping(&self) -> Option<key_home::Wrapping> {
        if let Self::Wraps(wrapping) | Self::WrapsFrom(wrapping, _) = self { Some(*wrapping) } else { None }
    }

    fn prefixes(&self) -> Option<&[Resource]> {
        if let Self::Prefixes(prefixes) | Self::Segments(prefixes) = self { Some(prefixes) } else { None }
    }

    fn request(&self) -> &'static [RequestTest] {
        match self {
            Self::CreateOnly => &[("StringEquals", &[("s3:if-none-match", "*")])],
            Self::CompareAndSwap | Self::NodeCompareAndSet => &[("Null", &[("s3:if-match", "false")])],
            Self::TaggedDelete => &[("Null", &[("s3:if-match", "false")]), ("StringNotEquals", &[("s3:if-match", "*")])],
            Self::InsecureTransport => &[("Bool", &[("aws:SecureTransport", "false")])],
            Self::Unconditional => &[("Null", &[("s3:if-none-match", "true"), ("s3:if-match", "true")])],
            Self::Segments(_) => &[("StringEquals", &[("s3:delimiter", "/")])],
            Self::Node | Self::OutsideControl | Self::Prefixes(_) | Self::Wraps(_) | Self::From(_) | Self::WrapsFrom(..) => &[],
        }
    }

    fn concrete(&self, facts: &Facts, pool: Option<&str>) -> Value {
        let callers = self.callers().map(|(operator, callers)| {
            (operator.to_owned(), json!({"aws:PrincipalArn": callers.arns(facts)}))
        });
        let wrapping = self.wrapping().into_iter().flat_map(|wrapping| wrapping.concrete(facts));
        let prefixes = self.prefixes().map(|prefixes| {
            let paths = prefixes.iter().flat_map(|prefix| prefix.paths(facts, pool)).collect::<Vec<_>>();
            ("StringLike".to_owned(), json!({"s3:prefix": paths}))
        });
        let request = self.request().iter().map(|(operator, keys)| {
            ((*operator).to_owned(), Value::Object(keys.iter().map(|(key, value)| ((*key).to_owned(), json!(value))).collect()))
        });
        Value::Object(callers.into_iter().chain(wrapping).chain(prefixes).chain(request).collect())
    }

    fn template(&self) -> String {
        let callers = self.callers().map(|(operator, callers)| {
            format!(r#""{operator}": {{"aws:PrincipalArn": ${{jsonencode({})}}}}"#, callers.variable())
        });
        let wrapping = self.wrapping().into_iter().flat_map(|wrapping| wrapping.template());
        let prefixes = self.prefixes().map(|prefixes| {
            format!(r#""StringLike": {{"s3:prefix": ${{jsonencode({})}}}}"#, list_expression(prefixes, false))
        });
        let request = self.request().iter().map(|(operator, keys)| {
            let keys = keys.iter().map(|(key, value)| format!(r#""{key}": "{value}""#)).collect::<Vec<_>>().join(", ");
            format!(r#""{operator}": {{{keys}}}"#)
        });
        format!("{{{}}}", callers.into_iter().chain(wrapping).chain(prefixes).chain(request).collect::<Vec<_>>().join(", "))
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
        statement.insert(self.resource_key().into(), json!(self.resources.iter().flat_map(|resource| resource.arns(facts, pool)).collect::<Vec<_>>()));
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
        line.push_str(&format!(
            r#", "Action": [{actions}], "{}": ${{jsonencode({})}}"#, self.resource_key(), list_expression(&self.resources, true),
        ));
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

/// The name that `scope` takes in a locator of the template.
fn template_binding(scope: RegisterScope) -> &'static str {
    match scope {
        RegisterScope::Cell => "${cell}",
        RegisterScope::Domain => "${domain}",
        RegisterScope::OwnPool => "${pool}",
        RegisterScope::EveryPool => EVERY_POOL,
    }
}

/// An HCL list of `paths`, each with the ARN of `store` in front if there is one.
fn paths_expression(paths: &[String], store: Option<Store>) -> String {
    let front = store.map(|store| format!("${{{}}}/", store.variable())).unwrap_or_default();
    let paths = paths.iter().map(|path| format!(r#""{front}{path}""#)).collect::<Vec<_>>().join(", ");
    format!("[{paths}]")
}

/// An HCL expression for the list of strings one resource expands to, with or without the bucket's ARN in front.
fn resource_expression(resource: &Resource, arn: bool) -> String {
    let store = match resource.store() {
        Ok(store) => store,
        Err(place) => return place.template(),
    };
    let list = |paths: &[String]| paths_expression(paths, arn.then_some(store));
    let one = |path: String| list(&[path]);
    match resource {
        Resource::Bucket(_) => format!("[{}]", store.variable()),
        Resource::KeyHome(place) => place.template(),
        Resource::Root(_, path) => one(literal(path)),
        Resource::TypedRegisters => one(typed_registers_path()),
        Resource::Register(locator) => {
            let binding = template_binding(locator.scope);
            one(locator.path(binding, literal))
        }
        Resource::DomainKeeperSidecars | Resource::AllKeeperEvidence | Resource::AllHeadObjects
        | Resource::DomainMaintenanceCursors | Resource::DomainHeads | Resource::Hints => keeper_expression(resource, list),
    }
}

/// The expression for what a keeper writes: the objects of Logkeeper and the sidecars beside them.
fn keeper_expression(resource: &Resource, list: impl Fn(&[String]) -> String) -> String {
    match resource {
        Resource::DomainKeeperSidecars => list(&[keeper_sidecars_path("${domain}/*")]),
        Resource::AllKeeperEvidence => list(&[keeper_sidecars_path("*/evidence/*")]),
        _ => list(&resource.keeper_paths(Part::Symbol("${cell}"), Part::Symbol("${domain}"))),
    }
}

fn list_expression(resources: &[Resource], arn: bool) -> String {
    let expressions = resources.iter().map(|resource| resource_expression(resource, arn)).collect::<Vec<_>>().join(", ");
    if step::stands_alone(resources.len()) { expressions } else { format!("concat({expressions})") }
}

/// One policy of `root` as a Terraform template over the fields of [`Facts`] that its statements name. Renders a JSON object
/// of statement lists keyed by section.
pub fn terraform_template(root: Root, policy: Policy) -> String {
    let sections = sections(root, policy).into_iter()
        .map(|(name, statements)| {
            let statements = statements.iter().map(|statement| format!("    {}", statement.template())).collect::<Vec<_>>().join(",\n");
            format!("  \"{name}\": [\n{statements}\n  ]")
        })
        .collect::<Vec<_>>()
        .join(",\n");
    format!("{{\n{sections}\n}}\n")
}

/// One policy of `root` over one deployment's facts, as the JSON object its template renders to.
pub fn concrete(root: Root, policy: Policy, facts: &Facts) -> Result<Value> {
    if step::lacks_pool(root == Root::Pool, facts.pool.is_some()) {
        return Err(Anomaly::from_code(rtdb_value::errors::INVALID_POOL_NAME, "A pool policy requires a bound pool"));
    }
    Ok(Value::Object(sections(root, policy).into_iter()
        .map(|(name, statements)| {
            let pool = match step::section_pool(name.starts_with("member_")) {
                SectionPool::Caller => Some(MEMBER_POOL),
                SectionPool::Deployed => facts.pool.as_ref().map(PoolName::as_str),
            };
            (name.to_owned(), Value::Array(statements.iter().map(|statement| statement.concrete(facts, pool)).collect()))
        })
        .collect()))
}
