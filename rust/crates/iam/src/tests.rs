use rtdb_cell_records::records::{ControlFamily, CreateOnlyScope};
use rtdb_register_schema::register::{GrantClass, RegisterNamespace, ScopeKind, WriteDiscipline};
use serde_json::{Value, json};

use super::{
    CLASSES, Facts, KeyHomeFacts, LogKeyCopy, LogStores, MEMBER_POOL, Policy, Principal, Reach, RegisterSelection, Root, Write, concrete, grant,
    register_resource, terraform_template,
};

const REGISTERS: &str = "arn:aws:s3:::cell-reg";
const LOG: &str = "arn:aws:s3:::cell-log-reg";
const CONTROL_ROLE: &str = "arn:aws:iam::1:role/rtdb.c1.control";
const NODE_ROLES: &str = "arn:aws:iam::1:role/rtdb.c1.*.node";

pub(super) fn facts(pool: Option<&str>) -> Facts {
    Facts {
        registers: REGISTERS.into(), log_registers: LOG.into(),
        log: LogStores {
            partition: "aws".into(), registers: LOG.strip_prefix("arn:aws:s3:::").unwrap().into(),
            primary: LogKeyCopy { bucket: "log-keys".into(), key: "arn:aws:kms:eu-west-1:1:key/log".into() },
            replica: LogKeyCopy { bucket: "log-keys-replica".into(), key: "arn:aws:kms:eu-central-1:1:key/log".into() },
        },
        cell: "c1".to_owned().try_into().unwrap(), domain: "d1".to_owned().try_into().unwrap(),
        pool: pool.map(|pool| pool.to_owned().try_into().unwrap()),
        node_roles: NODE_ROLES.into(), control_role: CONTROL_ROLE.into(), key_home: KeyHomeFacts::example(),
        witness: super::WitnessFacts {
            tables: ["serving".into(), "replica".into()], home_role: NODE_ROLES.into(),
            member_conditions: None, member_role: None, partner_controls: vec!["control".into()], partner_nodes: vec!["node".into()],
        },
    }
}

/// A section rendered in its own root: a pool's sections over `pool`, the cell's over none.
fn section(pool: Option<&str>, name: &str) -> Vec<Value> {
    let root = if pool.is_some() { Root::Pool } else { Root::Cell };
    concrete(Policy::Registers(root), &facts(pool)).unwrap()[name].as_array().unwrap_or_else(|| panic!("no section {name} in {root:?}")).clone()
}

/// What a node or a follower may do with the stores of the log.
fn on_the_log(name: &str) -> Vec<Value> {
    concrete(Policy::Log, &facts(None)).unwrap()[name].as_array().unwrap().clone()
}

pub(super) fn statement(statements: &[Value], sid: &str) -> Value {
    statements.iter().find(|statement| statement["Sid"] == sid).unwrap_or_else(|| panic!("no statement {sid}")).clone()
}

pub(super) fn strings(value: &Value) -> Vec<String> {
    match value {
        Value::String(one) => vec![one.clone()],
        Value::Array(many) => many.iter().map(|one| one.as_str().expect("a string").to_owned()).collect(),
        other => panic!("not a string or list: {other}"),
    }
}

/// Logkeeper's address of database 1 of the pool `p1` in `domain`.
fn log_ref(domain: &str) -> logkeeper_contract::LogRef {
    use logkeeper_contract::{ClusterId, GroupId, LogId, LogRef, OwnerGroup, ScopeId};
    LogRef {
        cluster: ClusterId::new("c1").unwrap(),
        owner: GroupId::new(ScopeId::new(domain).unwrap(), OwnerGroup::new("p1").unwrap()),
        log: LogId(1),
    }
}

/// The records that RTDB keeps beside the head of database 1 of `domain`.
fn sidecars(domain: &str) -> [String; 4] {
    let database = uuid::Uuid::from_u128(1);
    let digest = "0".repeat(64);
    ["restore-staging".to_owned(), "seal-preparations".to_owned(), "held-votes".to_owned(), format!("evidence/{digest}")]
        .map(|record| format!("registers/rtdb/keepers/{domain}/{database}/{record}"))
}

fn cell_create() -> String {
    format!("{REGISTERS}/registers/rtdb/cell/c1/cell-create/*")
}

#[test]
fn only_control_can_write_route_state_and_name_bindings_remain_cell_create_only() {
    let binding = ControlFamily::NameBinding.declaration();
    assert_eq!((binding.scope_kind(), binding.grant_class()), (ScopeKind::Cell, GrantClass::CellCreateOnly));
    assert!(ControlFamily::NameBinding.key("c1", &["k"]).unwrap().as_str().starts_with("rtdb/cell/c1/cell-create/"));

    for family in [ControlFamily::Route, ControlFamily::RouteName, ControlFamily::RouteJournal, ControlFamily::RouteJournalBounds,
        ControlFamily::RoutePoolClosure, ControlFamily::RoutePoolReference, ControlFamily::FounderAuthority, ControlFamily::FounderTrust, ControlFamily::ReservationLimits,
        ControlFamily::StoreAdmission, ControlFamily::PoolClockStatement]
    {
        let declaration = family.declaration();
        assert_eq!((declaration.scope_kind(), declaration.grant_class()), (ScopeKind::Cell, GrantClass::CellAdmin), "{family:?}");
        assert_eq!(grant(Principal::Node, declaration.grant_class()).write, None, "{family:?}");
        assert_eq!(grant(Principal::Node, declaration.grant_class()).read, Some(Reach::Scope), "{family:?}");
        assert!(grant(Principal::Control, declaration.grant_class()).write.is_some(), "{family:?}");
    }
}

#[test]
fn a_cell_create_only_declaration_is_structurally_cell_create() {
    for discipline in [WriteDiscipline::CreateOnly, WriteDiscipline::CreateThenDelete, WriteDiscipline::Cas, WriteDiscipline::CasThenDelete] {
        let declaration = ControlFamily::create_only(CreateOnlyScope::Cell, discipline, "probe", 1);
        assert_eq!((declaration.scope_kind(), declaration.grant_class()), (ScopeKind::Cell, GrantClass::CellCreateOnly));
    }
}

#[test]
fn retired_seat_hints_have_no_register_family_or_iam_grants() {
    for family in ControlFamily::ALL {
        let declaration = family.declaration();
        assert_ne!(declaration.family(), "route-seat-hint");
        assert_ne!(declaration.family(), "domain-seat-hint");
    }
    assert_eq!(grant(Principal::Ingress, GrantClass::PoolMutable).read, None);
    assert!(!terraform_template(Policy::Registers(Root::Pool)).contains("NodeShardPoolDiscovery"));
    assert!(!terraform_template(Policy::Registers(Root::Pool)).contains("NodePoolSeatHintsRead"));
}

#[test]
fn data_pool_members_read_the_control_roster_without_access_to_control_self_owned_keys() {
    let roster = ControlFamily::ControlMembers.declaration().grant_class();
    assert_eq!(roster, GrantClass::PoolMutable);
    for principal in [Principal::Node, Principal::Follower] {
        assert_eq!(grant(principal, roster).read, Some(Reach::EveryPool));
        assert_eq!(grant(principal, GrantClass::SelfOwned).read, Some(Reach::OwnPool));
    }
    let control = grant(Principal::Control, GrantClass::SelfOwned);
    assert_eq!(control.read, Some(Reach::EveryPool));
    assert_eq!(control.write, Some((Write::Swap, Reach::EveryPool)));
}

#[test]
fn control_swaps_a_member_record_and_neither_creates_nor_deletes_one() {
    let control = [section(None, "control"), section(None, "bucket")].concat();
    let key = format!("{REGISTERS}/registers/{}", ControlFamily::Member.key("p1", &["n1"]).unwrap());
    let request = |header| [("aws:SecureTransport", "true"), ("aws:PrincipalArn", CONTROL_ROLE), header];
    let (held, absent) = (request(("s3:if-match", "\"etag\"")), request(("s3:if-none-match", "*")));
    assert!(s3_allowed(&control, "s3:PutObject", &key, &held));
    assert!(!s3_allowed(&control, "s3:PutObject", &key, &absent));
    assert!(!s3_allowed(&control, "s3:PutObject", &key, &held[..2]));
    assert!(!s3_allowed(&control, "s3:DeleteObject", &key, &held));
}

#[test]
fn every_control_family_class_is_rendered_under_its_own_scope_kind() {
    let deployments = facts(Some("p1"));
    for family in ControlFamily::ALL {
        let declaration = family.declaration();
        assert!(CLASSES.contains(&declaration.grant_class()), "{family:?}");
        let (scope, reach, foreign) = match declaration.scope_kind() {
            ScopeKind::Cell => ("c1", Reach::Scope, "c12"),
            ScopeKind::Domain => ("d1", Reach::Scope, "d12"),
            ScopeKind::Pool => ("p1", Reach::OwnPool, "p12"),
        };
        let pattern = register_resource(
            RegisterNamespace::Class(declaration.grant_class()), reach, RegisterSelection::Descendants,
        ).paths(&deployments, Some("p1"));
        let [pattern] = <[String; 1]>::try_from(pattern).unwrap();
        let physical = |scope| format!("registers/{}", declaration.key(scope, &["probe"]).unwrap());
        assert!(covers(&pattern, &physical(scope)), "{family:?}");
        assert!(!covers(&pattern, &physical(foreign)), "{family:?}");
    }
}

#[test]
fn every_grant_reaches_scopes_its_class_has() {
    for principal in Principal::ALL {
        for class in CLASSES {
            let grant = grant(principal, class);
            let reaches = grant.read.into_iter().chain(grant.write.map(|(_, reach)| reach));
            for reach in reaches {
                assert_eq!(reach == Reach::Scope, class.scope_kind() != ScopeKind::Pool, "{principal:?} {class:?}");
            }
        }
    }
}

#[test]
fn a_node_writes_cell_create_only_with_if_none_match() {
    let node = section(Some("p1"), "node");
    let write = statement(&node, "NodeCellCreateWrite");
    assert_eq!(write["Effect"], "Allow");
    assert_eq!(strings(&write["Action"]), ["s3:PutObject"]);
    assert_eq!(strings(&write["Resource"]), [cell_create()]);
    assert_eq!(write["Condition"], json!({"StringEquals": {"s3:if-none-match": "*"}}));
    assert_eq!(grant(Principal::Node, GrantClass::CellCreateOnly).write, Some((Write::CreateOnly, Reach::Scope)));
}

#[test]
fn no_other_node_statement_allows_a_write_or_delete_over_cell_create() {
    let probe = format!("{REGISTERS}/registers/rtdb/cell/c1/cell-create/rtdb-cell-records/name-binding/00/probe");
    for statement in section(Some("p1"), "node") {
        if statement["Sid"] == "NodeCellCreateWrite" || statement["Effect"] != "Allow" {
            continue;
        }
        let writes = strings(&statement["Action"]).iter().any(|action| !matches!(action.as_str(), "s3:GetObject" | "s3:ListBucket" | "s3:HeadObject"));
        let covers = strings(&statement["Resource"]).iter().any(|resource| covers(resource, &probe));
        assert!(!(writes && covers), "{statement}");
    }
}

/// Whether the IAM resource pattern `pattern` (`*` matches any run of characters) matches `key`.
pub(super) fn covers(pattern: &str, key: &str) -> bool {
    let Some(first) = pattern.chars().next() else { return key.is_empty() };
    let below = &pattern[first.len_utf8()..];
    if first == '*' {
        return key.char_indices().map(|(at, _)| at).chain([key.len()]).any(|at| covers(below, &key[at..]));
    }
    key.chars().next().is_some_and(|next| (first == '?' || first == next) && covers(below, &key[next.len_utf8()..]))
}

#[test]
fn node_swap_and_delete_denials_cover_exactly_the_protected_classes_in_every_pool_and_the_cell() {
    let bucket = section(None, "bucket");
    let principals = json!(NODE_ROLES);
    let cas = statement(&bucket, "DenyNodeProtectedCompareAndSet");
    assert_eq!((cas["Effect"].clone(), cas["Principal"].clone()), (json!("Deny"), json!("*")));
    assert_eq!(strings(&cas["Action"]), ["s3:PutObject"]);
    assert_eq!(cas["Condition"], json!({"ArnLike": {"aws:PrincipalArn": principals}, "Null": {"s3:if-match": "false"}}));
    let delete = statement(&bucket, "DenyNodeProtectedDelete");
    assert_eq!((delete["Effect"].clone(), delete["Principal"].clone()), (json!("Deny"), json!("*")));
    assert_eq!(strings(&delete["Action"]), ["s3:DeleteObject", "s3:DeleteObjectVersion"]);
    assert_eq!(delete["Condition"], json!({"ArnLike": {"aws:PrincipalArn": principals}}));
    let protected = [
        format!("{REGISTERS}/registers/rtdb/pool/*/pool-create/*"),
        cell_create(),
        format!("{REGISTERS}/registers/rtdb/cell/c1/cell-admin/*"),
        format!("{REGISTERS}/registers/rtdb/cell/c1/cell-trust-create/*"),
    ];
    assert_eq!(strings(&cas["Resource"]), protected);
    assert_eq!(strings(&delete["Resource"]), protected);
}

#[test]
fn each_bucket_denies_every_unconditional_put_of_its_registers() {
    for (name, resource) in [("bucket", format!("{REGISTERS}/registers/rtdb/*")), ("log_bucket", format!("{LOG}/*"))] {
        let deny = statement(&section(None, name), "DenyUnconditionalWrites");
        assert_eq!(deny["Effect"], json!("Deny"));
        assert_eq!(deny["Principal"], json!("*"));
        assert_eq!(strings(&deny["Action"]), ["s3:PutObject"]);
        assert_eq!(strings(&deny["Resource"]), [resource]);
        assert_eq!(deny["Condition"], json!({"Null": {"s3:if-none-match": "true", "s3:if-match": "true"}}));
    }
    let policy = section(None, "log_bucket");
    let address = log_ref("d1");
    for key in [logkeeper_proto::locator::head_key(&address), logkeeper::head_annex_key(&address, "retirement-after")] {
        let denied = |request: &[(&str, &str)]| !s3_decisions(&policy, "s3:PutObject", &format!("{LOG}/{key}"), request).is_empty();
        assert!(denied(&[("aws:SecureTransport", "true")]), "{key}");
        assert!(!denied(&[("aws:SecureTransport", "true"), ("s3:if-match", "etag")]), "{key}");
    }
}

/// Of the roles' own statements only Control's names Logkeeper's bucket, for the census of the heads, and none names a head
/// or a hint in RTDB's bucket.
#[test]
fn no_role_reaches_a_register_of_rtdb_in_the_logs_bucket_or_a_head_in_its_own() {
    for (pool, name) in [(Some("p1"), "node"), (Some("p1"), "follower"), (Some("p1"), "worker"), (None, "ingress"), (None, "control"),
        (None, "issuer"), (None, "bucket"), (None, "member_node"), (None, "member_worker"), (None, "member_follower")]
    {
        let on_log = section(pool, name).into_iter().flat_map(|statement| strings(&statement["Resource"])).filter_map(|resource| {
            let log = resource.strip_prefix(LOG).map(str::to_owned);
            assert!(log.is_some() || resource.starts_with(REGISTERS), "{resource}");
            for root in ["/head/", "/head-annex/", "/hint/"] {
                assert!(!resource.starts_with(&format!("{REGISTERS}{root}")), "{resource}");
            }
            log
        }).collect::<Vec<_>>();
        // What a node or a follower does there is Logkeeper's to say (`log_clients`).
        assert_eq!(!on_log.is_empty(), name == "control", "{name}");
        for path in on_log {
            assert!(["", "/head/*", "/head-annex/d1/destroyed-stores/*"].contains(&path.as_str()), "{name}: {path}");
        }
    }
    let rendered = concrete(Policy::Log, &facts(None)).unwrap().to_string();
    assert!(!rendered.contains(REGISTERS) && !rendered.contains("registers/rtdb"), "{rendered}");
}

#[test]
fn terminal_revocations_are_cell_scoped_and_create_only_for_control() {
    let declaration = ControlFamily::TerminalPrincipalRevocation.declaration();
    assert_eq!(declaration.write_discipline(), WriteDiscipline::CreateOnly);
    let class = declaration.grant_class();
    assert_eq!(grant(Principal::Control, class).write, Some((Write::CreateOnly, Reach::Scope)));
    assert_eq!(grant(Principal::Node, class).read, Some(Reach::Scope));
    for principal in [Principal::Node, Principal::Follower, Principal::Worker, Principal::Ingress] {
        assert_eq!(grant(principal, class).write, None);
    }

    let prefix = format!("registers/{}", declaration.prefix("c1", &[]).unwrap());
    for (name, lists) in [("node", true), ("follower", false), ("worker", false)] {
        let sid = format!("{}{}BucketList", name[..1].to_uppercase(), &name[1..]);
        let prefixes = strings(&statement(&section(Some("p1"), name), &sid)["Condition"]["StringLike"]["s3:prefix"]);
        assert_eq!(prefixes.iter().any(|pattern| covers(pattern, &prefix)), lists, "{name}");
    }

    let scope = format!("{REGISTERS}/registers/{}*", declaration.prefix("c1", &[]).unwrap());
    let control = section(None, "control");
    let list = statement(&control, "ControlTerminalPrincipalRevocationList");
    assert_eq!(strings(&list["Action"]), ["s3:ListBucket"]);
    let bucket_prefix = format!("{REGISTERS}/");
    assert_eq!(list["Condition"]["StringLike"]["s3:prefix"], json!([scope.strip_prefix(bucket_prefix.as_str()).unwrap()]));
    let create = statement(&control, "ControlCellTrustCreateWrite");
    assert_eq!(strings(&create["Action"]), ["s3:PutObject"]);
    assert_eq!(create["Condition"]["StringEquals"]["s3:if-none-match"], "*");

    let bucket = section(None, "bucket");
    let foreign = statement(&bucket, "DenyForeignTerminalPrincipalRevocationWrites");
    let swap = statement(&bucket, "DenyTerminalPrincipalRevocationSwap");
    let delete = statement(&bucket, "DenyTerminalPrincipalRevocationDelete");
    for deny in [&foreign, &swap, &delete] {
        assert_eq!(deny["Effect"], "Deny");
        assert_eq!(strings(&deny["Resource"]), [scope.clone()]);
    }
    assert_eq!(foreign["Condition"]["ArnNotEquals"]["aws:PrincipalArn"], CONTROL_ROLE);
    assert_eq!(swap["Condition"]["Null"]["s3:if-match"], "false");
    assert_eq!(strings(&delete["Action"]), ["s3:DeleteObject", "s3:DeleteObjectVersion"]);
}

#[test]
fn principal_receipt_births_are_unlistable_by_pool_roles_and_immutable_in_control() {
    let family = ControlFamily::PrincipalReceiptBirth.declaration();
    let class = family.grant_class();
    assert_eq!(family.write_discipline(), WriteDiscipline::CreateThenDelete);
    assert_eq!(grant(Principal::Control, class).read, Some(Reach::Scope));
    assert_eq!(grant(Principal::Control, class).write, Some((Write::Conditional, Reach::Scope)));
    for role in [Principal::Node, Principal::Follower, Principal::Worker, Principal::Ingress] {
        assert_eq!(grant(role, class).read, None);
        assert_eq!(grant(role, class).write, None);
    }

    let prefix = format!("registers/{}", family.prefix("c1", &[]).unwrap());
    for (pool, name, sid) in [
        (Some("p1"), "node", "NodeBucketList"),
        (Some("p1"), "follower", "FollowerBucketList"),
        (Some("p1"), "worker", "WorkerBucketList"),
        (None, "ingress", "IngressBucketList"),
    ] {
        let list = statement(&section(pool, name), sid);
        let prefixes = strings(&list["Condition"]["StringLike"]["s3:prefix"]);
        assert!(!prefixes.iter().any(|grant| covers(grant, &prefix)));
        assert!(!prefixes.iter().any(|grant| covers(grant, "registers/rtdb/cell/c1/")));
    }

    let bucket = section(None, "bucket");
    let foreign = statement(&bucket, "DenyForeignPrincipalReceiptBirthAccess");
    let swap = statement(&bucket, "DenyPrincipalReceiptBirthSwap");
    assert_eq!(foreign["Condition"]["ArnNotEquals"]["aws:PrincipalArn"], CONTROL_ROLE);
    assert_eq!(swap["Condition"]["Null"]["s3:if-match"], "false");
    for rule in [foreign, swap] {
        assert_eq!(rule["Effect"], "Deny");
        assert_eq!(strings(&rule["Resource"]), [format!("{REGISTERS}/{prefix}*")]);
    }
}

#[test]
fn the_principal_receipt_birth_floor_is_nondeletable_and_control_only() {
    let family = ControlFamily::PrincipalReceiptBirthFloor.declaration();
    assert_eq!(family.write_discipline(), WriteDiscipline::Cas);
    let resource = format!("{REGISTERS}/registers/{}*", family.prefix("c1", &[]).unwrap());
    let bucket = section(None, "bucket");
    let foreign = statement(&bucket, "DenyForeignPrincipalReceiptBirthFloorAccess");
    let removal = statement(&bucket, "DenyPrincipalReceiptBirthFloorRemoval");
    for deny in [&foreign, &removal] {
        assert_eq!(deny["Effect"], "Deny");
        assert_eq!(deny["Principal"], "*");
        assert_eq!(strings(&deny["Resource"]), [resource.clone()]);
    }
    assert_eq!(strings(&foreign["Action"]), ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"]);
    assert_eq!(foreign["Condition"]["ArnNotEquals"]["aws:PrincipalArn"], CONTROL_ROLE);
    assert_eq!(strings(&removal["Action"]), ["s3:DeleteObject", "s3:DeleteObjectVersion"]);
    assert!(removal.get("Condition").is_none());
}

#[test]
fn the_authority_cut_rejects_all_deletions_and_limits_observation_and_order_to_control() {
    let family = ControlFamily::AuthorityCut.declaration();
    assert_eq!(family.write_discipline(), WriteDiscipline::Cas);
    let resource = format!("{REGISTERS}/registers/{}*", family.prefix("c1", &[]).unwrap());
    let bucket = section(None, "bucket");
    let foreign = statement(&bucket, "DenyForeignAuthorityCutAccess");
    let removal = statement(&bucket, "DenyAuthorityCutRemoval");
    for deny in [&foreign, &removal] {
        assert_eq!(deny["Effect"], "Deny");
        assert_eq!(deny["Principal"], "*");
        assert_eq!(strings(&deny["Resource"]), [resource.clone()]);
    }
    assert_eq!(strings(&foreign["Action"]), ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"]);
    assert_eq!(foreign["Condition"]["ArnNotEquals"]["aws:PrincipalArn"], CONTROL_ROLE);
    assert_eq!(strings(&removal["Action"]), ["s3:DeleteObject", "s3:DeleteObjectVersion"]);
    assert!(removal.get("Condition").is_none());
}

#[test]
fn the_issuer_can_read_cell_accounts_and_control_cannot_delete_them() {
    use rtdb_identity_records::issuer_records::accounts::account_key;
    use rtdb_domain::cell_account::AccountId;

    let key = account_key("c1", &AccountId::parse("000011112222").unwrap()).unwrap();
    let resource = format!("{REGISTERS}/registers/{key}");
    let issuer = section(None, "issuer");
    let read = statement(&issuer, "ReadMemberAccount");
    assert_eq!(strings(&read["Action"]), ["s3:GetObject"]);
    let scope = strings(&read["Resource"]);
    assert_eq!(scope.len(), 1);
    assert!(covers(&scope[0], &resource));
    assert!(!covers(&scope[0], &format!("{REGISTERS}/registers/rtdb/cell/c2/cell-admin/rtdb-identity-records/member-account/000011112222")));

    let bucket = section(None, "bucket");
    let writes = statement(&bucket, "DenyForeignMemberAccountWrites");
    assert_eq!(writes["Effect"], "Deny");
    assert_eq!(strings(&writes["Resource"]), scope);
    assert_eq!(writes["Condition"]["ArnNotEquals"]["aws:PrincipalArn"], CONTROL_ROLE);
    let delete = statement(&bucket, "DenyMemberAccountDelete");
    assert_eq!(delete["Effect"], "Deny");
    assert_eq!(strings(&delete["Resource"]), scope);
    assert_eq!(strings(&delete["Action"]), ["s3:DeleteObject", "s3:DeleteObjectVersion"]);
    let control = section(None, "control");
    assert!(strings(&statement(&control, "ControlCellAdminWrite")["Resource"]).iter().any(|grant| covers(grant, &resource)));
}

#[test]
fn the_issuer_can_only_point_read_pool_domain_records() {
    use rtdb_identity_records::issuer_records::PoolDomainRecord;

    let issuer = section(None, "issuer");
    let read = statement(&issuer, "ReadIssuerPoolDomain");
    assert_eq!(strings(&read["Action"]), ["s3:GetObject"]);
    let [resource] = <[String; 1]>::try_from(strings(&read["Resource"])).unwrap();
    let key = PoolDomainRecord::key("p1").unwrap();
    assert!(covers(&resource, &format!("{REGISTERS}/registers/{key}")));
    assert!(!covers(&resource, &format!("{REGISTERS}/registers/{key}-other")));
}

#[test]
fn the_issuer_holds_no_list_grant_to_infer_a_records_absence() {
    let issuer = section(None, "issuer");
    assert_eq!(issuer.iter().map(|statement| statement["Sid"].as_str().unwrap()).collect::<Vec<_>>(),
        ["ReadMemberAccount", "ReadIssuerPoolDomain"]);
    for statement in issuer {
        assert_eq!(strings(&statement["Action"]), ["s3:GetObject"], "{statement}");
        assert!(statement.get("Condition").is_none(), "{statement}");
    }
}

#[test]
fn only_worker_sections_receive_the_extra_binding_reads() {
    for (pool, names) in [
        (Some("p1"), &["worker", "node", "follower"][..]),
        (None, &["member_worker", "member_node", "member_follower", "control", "ingress"][..]),
    ] {
        for &name in names {
            let count = section(pool, name).iter().filter(|s| s["Sid"] == "WorkerReadPoolDomain").count();
            assert_eq!(count, usize::from(matches!(name, "worker" | "member_worker")), "{name}");
        }
    }
}

#[test]
fn a_worker_reads_its_own_pools_binding_and_control_lists_the_pools() {
    use rtdb_identity_records::issuer_records::PoolDomainRecord;

    let worker = section(Some("p1"), "worker");
    let context = [("aws:SecureTransport", "true")];
    for (pool, allowed) in [("p1", true), ("p2", false)] {
        let binding = format!("{REGISTERS}/registers/{}", PoolDomainRecord::key(pool).unwrap());
        assert_eq!(s3_allowed(&worker, "s3:GetObject", &binding, &context), allowed, "{pool}");
        assert!(!s3_allowed(&worker, "s3:PutObject", &binding, &[("s3:if-none-match", "*"), ("aws:SecureTransport", "true")]));
    }
    let media = format!("{REGISTERS}/registers/rtdb/domain/d1/domain-mutable/rtdb-identity-records/domain-media/names");
    assert!(s3_allowed(&worker, "s3:GetObject", &media, &context));
    let pools = [("aws:SecureTransport", "true"), ("s3:prefix", "registers/rtdb/pool/")];
    assert!(s3_allowed(&section(None, "control"), "s3:ListBucket", REGISTERS, &pools));
    assert!(!s3_allowed(&worker, "s3:ListBucket", REGISTERS, &pools));
}

#[test]
fn a_worker_writes_membership_only_in_its_pool() {
    let member = format!("{REGISTERS}/registers/rtdb/pool/p1/self/rtdb-cell-records/member/n1");
    let other_pool = member.replace("/p1/", "/p2/");
    let mut policy = section(Some("p1"), "worker");
    let profile = statement(&policy, "WorkerRegistersBucketProfile");
    assert_eq!(strings(&profile["Action"]), [
        "s3:GetBucketVersioning", "s3:GetBucketObjectLockConfiguration", "s3:GetLifecycleConfiguration",
    ]);
    assert_eq!(strings(&profile["Resource"]), [REGISTERS]);
    policy.extend(section(None, "bucket"));
    for (prefix, allowed) in [
        ("registers/rtdb/pool/p1/self/", true),
        ("registers/rtdb/pool/p2/self/", false),
        ("registers/rtdb/pool/p1/", false),
        ("", false),
    ] {
        let context = [("aws:SecureTransport", "true"), ("s3:prefix", prefix)];
        assert_eq!(s3_allowed(&policy, "s3:ListBucket", REGISTERS, &context), allowed, "{prefix}");
    }
    let etag = [("s3:if-match", "observed"), ("aws:SecureTransport", "true")];
    let create = [("s3:if-none-match", "*"), ("aws:SecureTransport", "true")];
    let unconditional = [("aws:SecureTransport", "true")];
    assert!(s3_allowed(&policy, "s3:PutObject", &member, &create));
    assert!(s3_allowed(&policy, "s3:PutObject", &member, &etag));
    assert!(s3_allowed(&policy, "s3:DeleteObject", &member, &etag));
    assert!(!s3_allowed(&policy, "s3:PutObject", &member, &unconditional));
    assert!(!s3_allowed(&policy, "s3:DeleteObject", &member, &unconditional));
    assert!(!s3_allowed(&policy, "s3:DeleteObject", &member, &[("aws:SecureTransport", "true"), ("s3:if-match", "*")]));
    assert!(!s3_allowed(&policy, "s3:PutObject", &other_pool, &create));
}

#[test]
fn ingress_only_reads() {
    for statement in section(None, "ingress") {
        assert!(strings(&statement["Action"]).iter().all(|action| matches!(action.as_str(), "s3:GetObject" | "s3:ListBucket" | "s3:GetBucketVersioning" | "s3:GetBucketObjectLockConfiguration" | "s3:GetLifecycleConfiguration")), "{statement}");
    }
}

#[test]
fn the_break_glass_statement_deletes_exactly_every_pools_domain_binding() {
    let rebind = statement(&section(None, "control_break_glass"), "BreakGlassDomainRebind");
    let [resource, media] = <[String; 2]>::try_from(strings(&rebind["Resource"])).expect("the pools' domains and the domain's media");
    assert_eq!(strings(&rebind["Action"]), ["s3:DeleteObject"]);
    let names = |domain: &str| format!("{REGISTERS}/registers/{}",
        rtdb_identity_records::issuer_records::MediaNames::key(&rtdb_store::register::Domain::new(domain)).unwrap().as_str());
    assert!(covers(&media, &names("d1")) && !covers(&media, &names("d2")), "{media}");
    for pool in ["p1", "p2", "a-pool-added-later"] {
        let binding = format!("{REGISTERS}/registers/{}", rtdb_identity_records::issuer_records::PoolDomainRecord::key(pool).unwrap().as_str());
        assert!(covers(&resource, &binding), "{resource} misses {binding}");
        assert!(!covers(&resource, &format!("{binding}-other")), "{resource}");
    }
}

#[test]
fn cell_statements_name_no_pool() {
    let template = terraform_template(Policy::Registers(Root::Cell));
    assert!(!template.contains("node_pools"));
    for (name, statements) in concrete(Policy::Registers(Root::Cell), &facts(None)).unwrap().as_object().expect("sections") {
        for statement in statements.as_array().expect("a statement list") {
            let statement = statement.to_string();
            assert!(!["/p1/", "/p2/", "/p3/"].into_iter().any(|name| statement.contains(name)), "{statement}");
        }
    }
}

#[test]
fn each_policy_selects_its_declared_terraform_file() {
    let registers = "registers-policy.generated.json.tftpl";
    let keys = "key-home-policy.generated.json.tftpl";
    let cell = "aws/terraform/rtdb-cell";
    let pool = "aws/terraform/rtdb-pool";
    for (policy, module, file) in [
        (Policy::Registers(Root::Cell), cell, registers),
        (Policy::Registers(Root::Pool), pool, registers),
        (Policy::KeyHome(Root::Cell), cell, keys),
        (Policy::KeyHome(Root::Pool), pool, keys),
        (Policy::Log, cell, "log-policy.generated.json.tftpl"),
        (Policy::Witness, cell, "witness-policy.generated.json.tftpl"),
    ] {
        assert_eq!((policy.root().module(), policy.template_file()), (module, file), "{policy:?}");
    }
}

#[test]
fn every_section_is_rendered_in_exactly_one_root() {
    let names = |policy: Policy| {
        let pool = (policy.root() == Root::Pool).then_some("p1");
        let mut names = concrete(policy, &facts(pool)).unwrap().as_object().expect("sections").keys().cloned().collect::<Vec<_>>();
        names.sort();
        names
    };
    assert_eq!(names(Policy::Registers(Root::Cell)), ["bucket", "control", "control_break_glass", "ingress", "issuer", "log_bucket", "member_follower", "member_node", "member_worker"]);
    assert_eq!(names(Policy::Log), ["follower", "node"]);
    assert_eq!(names(Policy::Registers(Root::Pool)), ["follower", "node", "worker"]);
    for principal in Principal::ALL {
        assert_eq!(Root::parse(Root::of(principal).as_str()), Some(Root::of(principal)));
    }
}

#[test]
fn member_resource_grants_use_the_same_scope_as_pool_identity_grants() {
    let cell = concrete(Policy::Registers(Root::Cell), &facts(None)).unwrap();
    let pool = concrete(Policy::Registers(Root::Pool), &facts(Some("p1"))).unwrap();
    let pool: Value = serde_json::from_str(&pool.to_string().replace("/pool/p1/", &format!("/pool/{MEMBER_POOL}/"))).unwrap();
    for role in ["node", "worker", "follower"] {
        let section = format!("member_{role}");
        let statements = cell[section.as_str()].as_array().unwrap().clone();
        let ids = |statements: &[Value]| statements.iter().map(|statement| statement["Sid"].as_str().unwrap().to_owned())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(ids(&statements), ids(pool[role].as_array().unwrap()));
        for statement in statements {
            assert_eq!(statement, pool[role].as_array().unwrap().iter().find(|other| other["Sid"] == statement["Sid"]).unwrap().clone());
        }
    }
}

#[test]
fn concrete_register_policy_refuses_unbound_or_invalid_data_pool_slots() {
    use rtdb_domain::names::{CellName, DomainName, PoolName};

    assert_eq!(concrete(Policy::Registers(Root::Pool), &facts(None)).unwrap_err().code, rtdb_value::errors::INVALID_POOL_NAME);
    for invalid in ["*", "${scope}", "p1/p2", "."] {
        assert!(PoolName::try_from(invalid.to_owned()).is_err());
        assert!(CellName::try_from(invalid.to_owned()).is_err());
        assert!(DomainName::try_from(invalid.to_owned()).is_err());
    }
    for reserved in ["control", "ingress", "keepers"] {
        assert!(PoolName::try_from(reserved.to_owned()).is_err());
    }
}

#[test]
fn a_node_and_a_follower_carry_logkeepers_own_statements() {
    use logkeeper::{ClientRights, ClientStores, KeyCopy, client_statements, statements_json};
    use logkeeper_proto::locator::Part;

    let (cluster, scope) = (logkeeper_contract::ClusterId::new("c1").unwrap(), logkeeper_contract::ScopeId::new("d1").unwrap());
    let stores = ClientStores {
        partition: "aws", cluster: Part::Id(&cluster), scope: Part::Id(&scope), registers: "cell-log-reg",
        primary: KeyCopy { bucket: "log-keys", kms_key: Some("arn:aws:kms:eu-west-1:1:key/log") },
        secondary: KeyCopy { bucket: "log-keys-replica", kms_key: Some("arn:aws:kms:eu-central-1:1:key/log") },
    };
    for (name, rights) in [("node", ClientRights::Writer), ("follower", ClientRights::Reader)] {
        assert_eq!(Value::Array(on_the_log(name)), serde_json::from_str::<Value>(&statements_json(&client_statements(rights, &stores))).unwrap());
    }
}

#[test]
fn the_pool_domain_head_boundary_uses_a_control_owned_create_only_binding() {
    let control = section(None, "control");
    let bucket = section(None, "bucket");
    let bind = statement(&control, "BindPoolDomain");
    let read = statement(&control, "ReadPoolDomain");
    let deny_writes = statement(&bucket, "DenyForeignPoolDomainWrites");
    let deny_swap = statement(&bucket, "DenyPoolDomainSwap");
    assert_eq!(bind["Condition"], json!({"StringEquals": {"s3:if-none-match": "*"}}));
    assert_eq!(deny_writes["Condition"], json!({"ArnNotEquals": {"aws:PrincipalArn": CONTROL_ROLE}}));
    assert_eq!(deny_swap["Condition"], json!({"Null": {"s3:if-match": "false"}}));
    assert_eq!(read["Resource"], bind["Resource"]);
    assert_eq!(read["Action"], json!(["s3:GetObject"]));
    assert_eq!(deny_writes["Resource"], bind["Resource"]);
    assert_eq!(deny_swap["Resource"], bind["Resource"]);
    let media = "/registers/rtdb/domain/d1/domain-mutable/rtdb-identity-records/domain-media/names";
    assert!(strings(&bind["Resource"]).iter().any(|resource| resource.ends_with(media)), "{bind}");
}

#[test]
fn a_cell_wide_grant_over_every_pool_covers_a_pool_added_later() {
    let ingress = statement(&section(None, "ingress"), "IngressPoolSelfRead");
    let probe = format!("{REGISTERS}/registers/rtdb/pool/a-pool-added-later/self/m/n");
    assert!(strings(&ingress["Resource"]).iter().any(|resource| covers(resource, &probe)), "{ingress}");
}

#[test]
fn pool_members_read_the_control_roster_and_only_their_own_pool_self_owned_members() {
    for (role, self_read, mutable_read) in [
        ("node", "NodePoolSelfRead", "NodePoolMutableRead"),
        ("follower", "FollowerPoolSelfRead", "FollowerPoolMutableRead"),
    ] {
        let statements = section(Some("p1"), role);
        let read = statement(&statements, self_read);
        assert_eq!(strings(&read["Action"]), ["s3:GetObject"]);
        let resources = strings(&read["Resource"]);
        let own = format!("{REGISTERS}/registers/rtdb/pool/p1/self/rtdb-cell-records/member/n1");
        assert!(resources.iter().any(|resource| covers(resource, &own)));
        for pool in ["p2", rtdb_identity_records::CONTROL_POOL] {
            let other = format!("{REGISTERS}/registers/rtdb/pool/{pool}/self/rtdb-cell-records/member/n1");
            assert!(!resources.iter().any(|resource| covers(resource, &other)));
        }

        let control_pool = rtdb_identity_records::CONTROL_POOL;
        let roster = format!("{REGISTERS}/registers/rtdb/pool/{control_pool}/pool-mutable/rtdb-cell-records/control-members/roster");
        let read = statement(&statements, mutable_read);
        assert!(strings(&read["Resource"]).iter().any(|resource| covers(resource, &roster)));
    }
}

#[test]
fn a_pool_root_writes_only_its_own_pool() {
    for name in ["node", "worker", "follower"] {
        for statement in section(Some("p1"), name) {
            let writes = strings(&statement["Action"]).iter().any(|action| matches!(action.as_str(), "s3:PutObject" | "s3:DeleteObject"));
            for resource in strings(&statement["Resource"]) {
                if writes && resource.contains("/rtdb/pool/") {
                    assert!(resource.starts_with(&format!("{REGISTERS}/registers/rtdb/pool/p1/")), "{statement}");
                }
            }
        }
    }
}

#[test]
fn control_can_list_and_read_the_physical_heads() {
    use logkeeper_proto::locator::HEAD_ROOT;

    let control = section(None, "control");
    let census = statement(&control, "ControlHeadCensusList");
    assert_eq!(census["Effect"], "Allow");
    assert_eq!(strings(&census["Action"]), ["s3:ListBucket"]);
    assert_eq!(strings(&census["Resource"]), [LOG]);
    assert_eq!(census["Condition"], json!({"StringLike": {"s3:prefix": [HEAD_ROOT]}}));
    let key = logkeeper_proto::locator::head_key(&log_ref("domain"));
    assert!(key.starts_with(HEAD_ROOT));
    let get = statement(&control, "ControlHeadCensusRead");
    assert_eq!(get["Effect"], "Allow");
    assert_eq!(strings(&get["Action"]), ["s3:GetObject"]);
    let [pattern] = <[String; 1]>::try_from(strings(&get["Resource"])).unwrap();
    assert_eq!(pattern, format!("{LOG}/{}*", HEAD_ROOT));
    assert!(covers(&pattern, &format!("{LOG}/{key}")));
    let evidence = statement(&control, "ControlKeeperEvidence");
    assert_eq!(strings(&evidence["Action"]), ["s3:GetObject"]);
    let [pattern] = <[String; 1]>::try_from(strings(&evidence["Resource"])).unwrap();
    assert_eq!(pattern, format!("{REGISTERS}/registers/rtdb/keepers/*/evidence/*"));
    let [records @ .., evidence] = sidecars("d1");
    assert!(covers(&pattern, &format!("{REGISTERS}/{evidence}")));
    for record in records {
        assert!(!covers(&pattern, &format!("{REGISTERS}/{record}")), "{record}");
    }
}

#[test]
fn each_terraform_template_is_its_rendered_policy() {
    for policy in Policy::ALL {
        let root = policy.root();
        let file = format!("{}/{}", root.module(), policy.template_file());
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..").join(&file);
        let checked_in = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        assert_eq!(
            checked_in, terraform_template(policy),
            "regenerate with `rtdb iam-policy {} {} > {file}`", root.as_str(), policy.as_str(),
        );
        assert_eq!((Root::parse(root.as_str()), Policy::parse(root, policy.as_str())), (Some(root), Some(policy)));
    }
    assert_eq!(Policy::parse(Root::Pool, Policy::Log.as_str()), None);
    assert_eq!(Policy::parse(Root::Pool, Policy::Witness.as_str()), None);
}

/// Terraform writes no path and no wrapping context of a register or a key of RTDB. The keepers' module is Logkeeper's.
#[test]
fn the_terraform_text_names_no_register_and_no_key() {
    let terraform = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../aws/terraform");
    let modules = ["rtdb-cell", "rtdb-cell/modules/member-account", "rtdb-pool", "rtdb-pool/modules/member-network"];
    for file in modules.iter().flat_map(|module| std::fs::read_dir(terraform.join(module)).unwrap()).map(|entry| entry.unwrap().path()) {
        if file.extension().is_none_or(|extension| extension != "tf") { continue; }
        let text = std::fs::read_to_string(&file).unwrap();
        for (number, line) in text.lines().enumerate().filter(|(_, line)| !line.trim_start().starts_with('#')) {
            for named in ["registers/rtdb", "/keys/", "due-signing/", "session-state/", "EncryptionContext:domain", "EncryptionContext:scope", rtdb_keys::custody::WRAPPING_CONTEXT, "dynamodb:LeadingKeys", "witness_name_hex"] {
                assert!(!line.contains(named), "{}:{}: `{named}` belongs to its owner in Rust", file.display(), number + 1);
            }
        }
    }
}

#[test]
fn a_follower_reads_data_and_writes_only_membership_in_its_pool() {
    let follower = section(Some("p1"), "follower");
    let node = section(Some("p1"), "node");
    let reads = |statements: &[Value]| {
        let mut reads = statements.iter()
            .filter(|statement| strings(&statement["Action"]).iter().any(|action| action == "s3:GetObject"))
            .flat_map(|statement| strings(&statement["Resource"]))
            .collect::<Vec<_>>();
        reads.sort();
        reads
    };
    let node_data_grants = node.into_iter().filter(|statement| statement["Sid"] != "NodeCellTrustCreateRead").collect::<Vec<_>>();
    assert_eq!(reads(&follower), reads(&node_data_grants));
    for statement in &follower {
        let writes = strings(&statement["Action"]).into_iter().filter(|action| matches!(action.as_str(), "s3:PutObject" | "s3:DeleteObject")).count();
        if writes > 0 {
            assert!(matches!(statement["Sid"].as_str(), Some("FollowerPoolSelfWrite" | "FollowerPoolSelfDelete")), "{statement}");
            assert_eq!(strings(&statement["Resource"]), [format!("{REGISTERS}/registers/rtdb/pool/p1/self/*")]);
        }
    }
}

fn s3_decisions<'a>(
    statements: &'a [Value], action: &str, resource: &str, request: &[(&str, &str)],
) -> Vec<&'a Value> {
    statements.iter().filter(|statement| {
        strings(&statement["Action"]).iter().any(|pattern| covers(pattern, action)) &&
            strings(&statement["Resource"]).iter().any(|pattern| covers(pattern, resource)) &&
            statement.get("Condition").is_none_or(|condition| {
                condition.as_object().unwrap().iter().all(|(operator, entries)| {
                    entries.as_object().unwrap().iter().all(|(key, expected)| {
                        let actual = request.iter().find_map(|(name, value)| (*name == key.as_str()).then_some(*value));
                        strings(expected).iter().any(|expected| match operator.as_str() {
                            "Null" => actual.is_none().to_string() == *expected,
                            "StringEquals" | "Bool" => actual == Some(expected.as_str()),
                            "StringLike" | "ArnLike" => actual.is_some_and(|actual| covers(expected, actual)),
                            "ArnNotEquals" | "StringNotEquals" => actual != Some(expected.as_str()),
                            _ => panic!("unhandled IAM operator {operator}"),
                        })
                    })
                })
            })
    }).collect()
}

fn s3_allowed(statements: &[Value], action: &str, resource: &str, request: &[(&str, &str)]) -> bool {
    let matches = s3_decisions(statements, action, resource, request);
    matches.iter().any(|statement| statement["Effect"] == "Allow")
        && !matches.iter().any(|statement| statement["Effect"] == "Deny")
}

#[test]
fn only_a_node_writes_the_heads_of_its_domain_and_only_under_a_condition() {
    use {logkeeper::head_annex_key, logkeeper_proto::locator::head_key};

    let keys = |domain| {
        let log = log_ref(domain);
        [head_key(&log), head_annex_key(&log, "retirement-after")].map(|key| format!("{LOG}/{key}"))
    };
    let bucket = section(None, "log_bucket");
    let effective = |statements: Vec<Value>| [statements, bucket.clone()].concat();
    let node = effective([section(Some("p1"), "node"), on_the_log("node")].concat());
    let follower = effective([section(Some("p1"), "follower"), on_the_log("follower")].concat());
    let others = [section(Some("p1"), "worker"), section(None, "issuer"), section(None, "ingress"), section(None, "control")].map(effective);
    let tls = [("aws:SecureTransport", "true")];
    let conditional = |header| [tls[0], ("aws:PrincipalArn", "arn:aws:iam::1:role/rtdb.c1.p1.node"), header];
    let set = conditional(("s3:if-match", "\"stale\""));
    let absent = conditional(("s3:if-none-match", "*"));
    for object in keys("d1") {
        assert!(s3_allowed(&node, "s3:GetObject", &object, &tls), "{object}");
        assert!(s3_allowed(&follower, "s3:GetObject", &object, &tls), "{object}");
        assert!(s3_allowed(&node, "s3:PutObject", &object, &set), "{object}");
        assert!(s3_allowed(&node, "s3:PutObject", &object, &absent), "{object}");
        assert!(!s3_allowed(&node, "s3:PutObject", &object, &tls), "{object}");
        assert!(!s3_allowed(&node, "s3:DeleteObject", &object, &set), "{object}");
        for role in others.iter().chain([&follower]) {
            for context in [&set, &absent] {
                assert!(!s3_allowed(role, "s3:PutObject", &object, context), "{object}");
                assert!(!s3_allowed(role, "s3:DeleteObject", &object, context), "{object}");
            }
        }
    }
    for object in keys("d12") {
        for (role, context) in [(&node, &set), (&node, &absent), (&follower, &absent)] {
            assert!(!s3_allowed(role, "s3:GetObject", &object, &tls), "{object}");
            assert!(!s3_allowed(role, "s3:PutObject", &object, context), "{object}");
        }
    }
    // A node reads which keeper builds its cell admits for every segment it places, and never states it.
    let zone = logkeeper_contract::Zone::new("euw1-az1").unwrap();
    let hints = |cell| [
        logkeeper_proto::locator::hint_members_key(cell, &zone, logkeeper_proto::HintBucket::ROOT),
        format!("{}_admission", logkeeper_proto::locator::hint_prefix(cell)),
    ].map(|key| format!("{LOG}/{key}"));
    for role in [&node, &follower] {
        for object in hints("c1") {
            assert!(s3_allowed(role, "s3:GetObject", &object, &tls), "{object}");
            for context in [&set, &absent] {
                assert!(!s3_allowed(role, "s3:PutObject", &object, context), "{object}");
            }
        }
        for object in hints("c12") {
            assert!(!s3_allowed(role, "s3:GetObject", &object, &tls), "{object}");
        }
    }
}

#[test]
fn control_creates_and_reads_an_operators_word_about_a_store_and_never_replaces_or_deletes_one() {
    use logkeeper_contract::{KeeperId, ScopeId, StoreIncarnation};

    let word = |domain: &str| {
        let key = logkeeper::destroyed_store_key(&ScopeId::new(domain).unwrap(), KeeperId(1), StoreIncarnation(2));
        format!("{LOG}/{key}")
    };
    let bucket = section(None, "log_bucket");
    let effective = |statements: Vec<Value>| [statements, bucket.clone()].concat();
    let request = |header| [("aws:SecureTransport", "true"), ("aws:PrincipalArn", CONTROL_ROLE), header];
    let read = [("aws:SecureTransport", "true")];
    let (absent, swap) = (request(("s3:if-none-match", "*")), request(("s3:if-match", "\"seen\"")));
    let control = effective(section(None, "control"));
    assert!(s3_allowed(&control, "s3:GetObject", &word("d1"), &read));
    assert!(s3_allowed(&control, "s3:PutObject", &word("d1"), &absent));
    assert!(!s3_allowed(&control, "s3:PutObject", &word("d1"), &swap));
    assert!(!s3_allowed(&control, "s3:PutObject", &word("d1"), &read));
    assert!(!s3_allowed(&control, "s3:DeleteObject", &word("d1"), &swap));
    assert!(!s3_allowed(&control, "s3:GetObject", &word("d12"), &read));
    assert!(!s3_allowed(&control, "s3:PutObject", &word("d12"), &absent));
    for (pool, name) in [(Some("p1"), "worker"), (None, "ingress"), (None, "issuer")] {
        let role = effective(section(pool, name));
        assert!(!s3_allowed(&role, "s3:GetObject", &word("d1"), &read), "{name}");
        assert!(!s3_allowed(&role, "s3:PutObject", &word("d1"), &absent), "{name}");
    }
    let node = effective([section(Some("p1"), "node"), on_the_log("node")].concat());
    let follower = effective([section(Some("p1"), "follower"), on_the_log("follower")].concat());
    for role in [&node, &follower] { assert!(s3_allowed(role, "s3:GetObject", &word("d1"), &read)); }
    assert!(!s3_allowed(&follower, "s3:PutObject", &word("d1"), &absent));
}

/// A node reads, writes and deletes what lies beside the heads of its domain, a follower reads it, and Control reads the
/// evidence alone. Evidence is created and never replaced.
#[test]
fn keeper_sidecars_are_conditional_registers_of_rtdb_and_evidence_is_create_only() {
    let bucket = section(None, "bucket");
    let effective = |pool, name| [section(pool, name), bucket.clone()].concat();
    let request = |header| [("aws:SecureTransport", "true"), ("aws:PrincipalArn", "arn:aws:iam::1:role/rtdb.c1.p1.node"), header];
    let read = [("aws:SecureTransport", "true")];
    let absent = request(("s3:if-none-match", "*"));
    let swap = request(("s3:if-match", "\"seen\""));
    let any = request(("s3:if-match", "*"));
    let node = effective(Some("p1"), "node");
    for key in sidecars("d1") {
        let evidence = key.contains("/evidence/");
        let object = format!("{REGISTERS}/{key}");
        assert!(s3_allowed(&node, "s3:GetObject", &object, &read), "{key}");
        assert!(s3_allowed(&node, "s3:PutObject", &object, &absent), "{key}");
        assert_eq!(s3_allowed(&node, "s3:PutObject", &object, &swap), !evidence, "{key}");
        assert!(!s3_allowed(&node, "s3:PutObject", &object, &read), "{key}");
        let directory = key.rsplit_once('/').map(|(directory, _)| format!("{directory}/")).unwrap();
        let listed = [read[0], ("s3:prefix", directory.as_str())];
        assert!(!s3_allowed(&node, "s3:DeleteObject", &object, &swap), "{key}");
        assert!(!s3_allowed(&node, "s3:ListBucket", REGISTERS, &listed), "{key}");
        for (pool, name, reads) in [(Some("p1"), "follower", true), (Some("p1"), "worker", false), (None, "ingress", false),
            (None, "issuer", false), (None, "control", evidence)]
        {
            let role = effective(pool, name);
            assert_eq!(s3_allowed(&role, "s3:GetObject", &object, &read), reads, "{name} {key}");
            let disposes = name == "control" && evidence;
            for context in [&absent, &swap] {
                assert!(!s3_allowed(&role, "s3:PutObject", &object, context), "{name} {key}");
            }
            assert_eq!(s3_allowed(&role, "s3:DeleteObject", &object, &swap), disposes, "{name} {key}");
            for blind in [&read[..], &any[..]] {
                assert!(!s3_allowed(&role, "s3:DeleteObject", &object, blind), "{name} {key}");
            }
            assert_eq!(s3_allowed(&role, "s3:ListBucket", REGISTERS, &listed), disposes, "{name} {key}");
        }
    }
    for key in sidecars("d12") {
        let object = format!("{REGISTERS}/{key}");
        assert!(!s3_allowed(&node, "s3:GetObject", &object, &read), "{key}");
        assert!(!s3_allowed(&node, "s3:PutObject", &object, &absent), "{key}");
        assert!(!s3_allowed(&node, "s3:DeleteObject", &object, &swap), "{key}");
    }
}

#[test]
fn effective_control_list_distinguishes_the_census_grant_from_bucket_listing() {
    let control = [section(None, "control"), section(None, "bucket"), section(None, "log_bucket")].concat();
    let family = ControlFamily::NameIndex.declaration();
    let exact = family.prefix("c1", &[]).unwrap();
    let scoped = family.prefix("c1", &["ns"]).unwrap();
    let exact = format!("registers/{exact}");
    let scoped = format!("registers/{scoped}");
    for (prefix, bucket_grant) in [
        ("head/", false),
        (exact.trim_end_matches('/'), true),
        (exact.as_str(), true),
        (scoped.as_str(), true),
        ("head/d1/", false),
        ("head-annex/", false),
        ("registers/rtdb/cell/c12/", false),
        ("", false),
    ] {
        let context = [("aws:SecureTransport", "true"), ("s3:prefix", prefix)];
        let matches = s3_decisions(&control, "s3:ListBucket", REGISTERS, &context);
        assert_eq!(matches.iter().any(|statement| statement["Sid"] == "ControlBucketList"), bucket_grant, "{prefix}");
        assert_eq!(s3_allowed(&control, "s3:ListBucket", REGISTERS, &context), bucket_grant, "{prefix}");
    }
    for (prefix, census) in [("head/", true), ("head/d1/", false), ("head-annex/", false), ("hint/c1/", false), (scoped.as_str(), false), ("", false)] {
        let context = [("aws:SecureTransport", "true"), ("s3:prefix", prefix)];
        assert_eq!(s3_allowed(&control, "s3:ListBucket", LOG, &context), census, "{prefix}");
    }
    assert!(!s3_allowed(&control, "s3:ListBucket", "arn:aws:s3:::foreign", &[("s3:prefix", "head/")]));
}

#[test]
fn pool_members_read_watermarks_but_only_control_can_publish() {
    let family = ControlFamily::ReceiptWatermark.declaration();
    let key = format!("{REGISTERS}/registers/{}", family.key("p1", &["through"]).unwrap());
    for (pool, role, arn, writes) in [
        (Some("p1"), "node", "arn:aws:iam::1:role/rtdb.c1.p1.node", false),
        (None, "control", CONTROL_ROLE, true),
    ] {
        let effective = [section(pool, role), section(None, "bucket")].concat();
        let ctx = [("aws:SecureTransport", "true"), ("aws:PrincipalArn", arn)];
        assert!(s3_allowed(&effective, "s3:GetObject", &key, &ctx));
        for condition in [("s3:if-match", "etag"), ("s3:if-none-match", "*")] {
            assert_eq!(s3_allowed(&effective, "s3:PutObject", &key, &[ctx[0], ctx[1], condition]), writes);
        }
        assert!(!s3_allowed(&effective, "s3:DeleteObject", &key, &ctx));
    }
}

#[test]
fn the_receipt_sweep_is_nondeletable_and_control_only() {
    let family = ControlFamily::ReceiptSweep.declaration();
    assert_eq!(family.grant_class(), GrantClass::CellControlOnly);
    assert_eq!(family.write_discipline(), WriteDiscipline::Cas);
    let resource = format!("{REGISTERS}/registers/{}*", family.prefix("c1", &[]).unwrap());
    let bucket = section(None, "bucket");
    let foreign = statement(&bucket, "DenyForeignReceiptSweepAccess");
    let removal = statement(&bucket, "DenyReceiptSweepRemoval");
    for deny in [&foreign, &removal] {
        assert_eq!(deny["Effect"], "Deny");
        assert_eq!(deny["Principal"], "*");
        assert_eq!(strings(&deny["Resource"]), [resource.clone()]);
    }
    assert_eq!(strings(&foreign["Action"]), ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"]);
    assert_eq!(foreign["Condition"]["ArnNotEquals"]["aws:PrincipalArn"], CONTROL_ROLE);
    assert_eq!(strings(&removal["Action"]), ["s3:DeleteObject", "s3:DeleteObjectVersion"]);
    assert!(removal.get("Condition").is_none());

    let key = format!("{REGISTERS}/registers/{}", family.key("c1", &["pools"]).unwrap());
    let control = [section(None, "control"), bucket.clone()].concat();
    let control_ctx = [("aws:SecureTransport", "true"), ("aws:PrincipalArn", CONTROL_ROLE)];
    let control_cas = [control_ctx[0], control_ctx[1], ("s3:if-match", "\"etag-1\"")];
    let control_create = [control_ctx[0], control_ctx[1], ("s3:if-none-match", "*")];
    assert!(s3_allowed(&control, "s3:GetObject", &key, &control_ctx));
    assert!(s3_allowed(&control, "s3:PutObject", &key, &control_cas));
    assert!(s3_allowed(&control, "s3:PutObject", &key, &control_create));
    assert!(!s3_allowed(&control, "s3:DeleteObject", &key, &control_ctx));
    assert!(!s3_allowed(&control, "s3:DeleteObjectVersion", &key, &control_ctx));

    for (pool, role, arn) in [
        (Some("p1"), "node", "arn:aws:iam::1:role/rtdb.c1.p1.node"),
        (Some("p1"), "follower", "arn:aws:iam::1:role/rtdb.c1.p1.follower"),
        (Some("p1"), "worker", "arn:aws:iam::1:role/rtdb.c1.p1.worker"),
        (None, "ingress", "arn:aws:iam::1:role/rtdb.c1.ingress"),
        (None, "issuer", "arn:aws:iam::1:role/rtdb.c1.issuer"),
    ] {
        let effective = [section(pool, role), bucket.clone()].concat();
        let ctx = [("aws:SecureTransport", "true"), ("aws:PrincipalArn", arn)];
        let cas = [ctx[0], ctx[1], ("s3:if-match", "\"etag-1\"")];
        assert!(!s3_allowed(&effective, "s3:GetObject", &key, &ctx), "{role} must not read ReceiptSweep");
        assert!(!s3_allowed(&effective, "s3:PutObject", &key, &cas), "{role} must not write ReceiptSweep");
        assert!(!s3_allowed(&effective, "s3:DeleteObject", &key, &ctx), "{role} must not delete ReceiptSweep");
    }
}

#[test]
fn every_cell_control_only_family_inherits_declaration_driven_denials_including_future_registers() {
    use rtdb_register_schema::register::RegisterFamily;

    let bucket = section(None, "bucket");
    let mut covered = 0usize;
    for family in ControlFamily::ALL {
        let decl = family.declaration();
        if decl.grant_class() != GrantClass::CellControlOnly {
            continue;
        }
        covered += 1;
        let stem = super::register_access::family_sid_stem(decl.family());
        let expected_resource = format!("{REGISTERS}/registers/{}*", decl.prefix("c1", &[]).unwrap());
        let foreign = statement(&bucket, &format!("DenyForeign{stem}Access"));
        assert_eq!(foreign["Effect"], "Deny");
        assert_eq!(strings(&foreign["Resource"]), [expected_resource.clone()]);
        assert_eq!(foreign["Condition"]["ArnNotEquals"]["aws:PrincipalArn"], CONTROL_ROLE);

        if !decl.write_discipline().allows_replace() {
            let swap = statement(&bucket, &format!("Deny{stem}Swap"));
            assert_eq!(swap["Effect"], "Deny");
            assert_eq!(strings(&swap["Action"]), ["s3:PutObject"]);
            assert_eq!(strings(&swap["Resource"]), [expected_resource.clone()]);
            assert_eq!(swap["Condition"]["Null"]["s3:if-match"], "false");
        }
        if !decl.write_discipline().allows_delete() {
            let removal = statement(&bucket, &format!("Deny{stem}Removal"));
            assert_eq!(removal["Effect"], "Deny");
            assert_eq!(strings(&removal["Action"]), ["s3:DeleteObject", "s3:DeleteObjectVersion"]);
            assert_eq!(strings(&removal["Resource"]), [expected_resource]);
            assert!(removal.get("Condition").is_none());
        }
    }
    assert!(covered >= 5, "expected ReceiptSweep, PrincipalReceiptBirth, PrincipalReceiptBirthFloor, AuthorityCut, RegionImport");

    // Ensure the explicit AuthorityCut statements remain 100% identical to the declaration-driven generator.
    let generated_cut = super::register_access::cell_control_only_denials(ControlFamily::AuthorityCut.declaration());
    let emitted_cut: Vec<_> = super::register_access::bucket_denials()
        .into_iter()
        .filter(|s| s.sid == "DenyForeignAuthorityCutAccess" || s.sid == "DenyAuthorityCutRemoval")
        .collect();
    assert_eq!(emitted_cut, generated_cut);

    // Synthetic future CellControlOnly registers across all four WriteDiscipline variants.
    let owner = ControlFamily::ReceiptSweep.declaration().owner();
    let cases = [
        (WriteDiscipline::CreateOnly, vec!["DenyForeignFutureProgressAccess", "DenyFutureProgressSwap", "DenyFutureProgressRemoval"]),
        (WriteDiscipline::CreateThenDelete, vec!["DenyForeignFutureProgressAccess", "DenyFutureProgressSwap"]),
        (WriteDiscipline::Cas, vec!["DenyForeignFutureProgressAccess", "DenyFutureProgressRemoval"]),
        (WriteDiscipline::CasThenDelete, vec!["DenyForeignFutureProgressAccess"]),
    ];
    for (discipline, expected_sids) in cases {
        let synthetic = RegisterFamily::new(GrantClass::CellControlOnly, discipline, owner, "future-progress", 1);
        let generated = super::register_access::cell_control_only_denials(synthetic);
        let sids: Vec<&str> = generated.iter().map(|s| s.sid.as_str()).collect();
        assert_eq!(sids, expected_sids, "discipline {discipline:?}");
    }

    // Non-CellControlOnly families emit no CellControlOnly denials.
    let pool_mutable = RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, owner, "other-progress", 1);
    assert!(super::register_access::cell_control_only_denials(pool_mutable).is_empty());
}

/// Every register family that a node of either side of a pool move touches: whether it reads one in the other side's pool,
/// and whether it writes one there. `dev/architecture/control-plane.md` says which step does so. A new access of a move
/// belongs in this table first.
#[test]
fn a_node_may_do_all_that_a_pool_move_asks_of_it() {
    for (family, reads_other, writes_other) in [
        (ControlFamily::Route, false, false),
        (ControlFamily::Name, false, false),
        (ControlFamily::NameIndex, false, false),
        // The guard of a move of a prepared fork, and the pool that is asked for a due of an attached one.
        (ControlFamily::PoolSegmentHold, false, false),
        (ControlFamily::DueReport, false, false),
        (ControlFamily::DueTimeIndex, false, false),
        (ControlFamily::DueBuckets, false, false),
        (ControlFamily::DueItemState, false, false),
        // The published membership of the pool that asks for dues, or that is asked.
        (ControlFamily::MembershipSummary, true, false),
        (ControlFamily::MembershipHistory(rtdb_cell_records::records::MembershipHistory::Checkpoint), true, false),
        (ControlFamily::MembershipHistory(rtdb_cell_records::records::MembershipHistory::Delta), true, false),
    ] {
        let declaration = family.declaration();
        let granted = grant(Principal::Node, declaration.grant_class());
        assert!(granted.read.is_some(), "{family:?}");
        if declaration.scope_kind() != ScopeKind::Pool { continue; }
        assert!(!reads_other || granted.read == Some(Reach::EveryPool), "{family:?} is read in the other pool");
        assert!(!writes_other, "{family:?}: a move writes nothing in the other pool, and no grant should let it");
        assert!(matches!(granted.write, Some((_, Reach::OwnPool))), "{family:?}");
    }
    // Why a node checks another pool's node by the published membership and not by its member record.
    assert_eq!(grant(Principal::Node, ControlFamily::Member.declaration().grant_class()).read, Some(Reach::OwnPool));
}
