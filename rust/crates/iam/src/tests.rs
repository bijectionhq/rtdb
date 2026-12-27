use rtdb_cell_records::records::{ControlFamily, CreateOnlyScope};
use rtdb_register_schema::register::{GrantClass, RegisterNamespace, ScopeKind, WriteDiscipline};
use serde_json::{Value, json};

use super::{
    CLASSES, Facts, KeyHomeFacts, MEMBER_POOL, Policy, Principal, Reach, RegisterSelection, Root, Write, concrete, grant, register_resource,
    terraform_template,
};

const REGISTERS: &str = "arn:aws:s3:::cell-reg";
const LOG: &str = "arn:aws:s3:::cell-log-reg";
const CONTROL_ROLE: &str = "arn:aws:iam::1:role/rtdb.c1.control";
const NODE_ROLES: &str = "arn:aws:iam::1:role/rtdb.c1.*.node";

pub(super) fn facts(pool: Option<&str>) -> Facts {
    Facts {
        registers: REGISTERS.into(), log_registers: LOG.into(), cell: "c1".to_owned().try_into().unwrap(), domain: "d1".to_owned().try_into().unwrap(),
        pool: pool.map(|pool| pool.to_owned().try_into().unwrap()),
        node_roles: NODE_ROLES.into(), control_role: CONTROL_ROLE.into(), key_home: KeyHomeFacts::example(),
    }
}

/// A section rendered in its own root: a pool's sections over `pool`, the cell's over none.
fn section(pool: Option<&str>, name: &str) -> Vec<Value> {
    let root = if pool.is_some() { Root::Pool } else { Root::Cell };
    concrete(root, Policy::Registers, &facts(pool)).unwrap()[name].as_array().unwrap_or_else(|| panic!("no section {name} in {root:?}")).clone()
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
    ["installed-keepers".to_owned(), "seal-preparations".to_owned(), "held-votes".to_owned(), format!("evidence/{digest}")]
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
    assert!(!terraform_template(Root::Pool, Policy::Registers).contains("NodeShardPoolDiscovery"));
    assert!(!terraform_template(Root::Pool, Policy::Registers).contains("NodePoolSeatHintsRead"));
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
fn the_bucket_denies_node_compare_and_set_and_delete_over_cell_create_and_cell_admin() {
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
    for denied in [&cas, &delete] {
        let resources = strings(&denied["Resource"]);
        assert!(resources.contains(&cell_create()), "{denied}");
        assert!(resources.contains(&format!("{REGISTERS}/registers/rtdb/cell/c1/cell-admin/*")), "{denied}");
        assert!(!resources.iter().any(|resource| resource.contains("cell-mutable") || resource.contains("pool-mutable")), "{denied}");
    }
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
    let group = logkeeper_contract::GroupRef { cluster: address.cluster, owner: address.owner };
    for key in [logkeeper_proto::locator::directory_head_key(&group), logkeeper_proto::locator::directory_delta_key(&group, 1)] {
        let denied = |request: &[(&str, &str)]| !s3_decisions(&policy, "s3:PutObject", &format!("{LOG}/{key}"), request).is_empty();
        assert!(denied(&[("aws:SecureTransport", "true")]), "{key}");
        assert!(!denied(&[("aws:SecureTransport", "true"), ("s3:if-match", "etag")]), "{key}");
    }
}

/// Every statement on Logkeeper's bucket names a head, a maintenance cursor, a hint or the census, and no statement names one of them
/// in RTDB's bucket.
#[test]
fn no_role_reaches_a_register_of_rtdb_in_the_logs_bucket_or_a_head_in_its_own() {
    for (pool, name) in [(Some("p1"), "node"), (Some("p1"), "follower"), (Some("p1"), "worker"), (None, "ingress"), (None, "control"),
        (None, "issuer"), (None, "keeper"), (None, "bucket"), (None, "member_node"), (None, "member_worker"), (None, "member_follower")]
    {
        let on_log = section(pool, name).into_iter().flat_map(|statement| strings(&statement["Resource"])).filter_map(|resource| {
            let log = resource.strip_prefix(LOG).map(str::to_owned);
            assert!(log.is_some() || resource.starts_with(REGISTERS), "{resource}");
            for root in ["/head/", "/head-annex/", "/dir/", "/hint/"] {
                assert!(!resource.starts_with(&format!("{REGISTERS}{root}")), "{resource}");
            }
            log
        }).collect::<Vec<_>>();
        let reads = matches!(name, "node" | "follower" | "control" | "member_node" | "member_follower");
        assert_eq!(!on_log.is_empty(), reads, "{name}");
        for path in on_log {
            assert!(path.is_empty() || ["/head/", "/head-annex/", "/hint/"].iter().any(|root| path.starts_with(root)), "{name}: {path}");
        }
    }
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
    use rtdb_identity::issuer_records::accounts::account_key;
    use rtdb_domain::cell_account::AccountId;

    let key = account_key("c1", &AccountId::parse("000011112222").unwrap()).unwrap();
    let resource = format!("{REGISTERS}/registers/{key}");
    let issuer = section(None, "issuer");
    let read = statement(&issuer, "ReadMemberAccount");
    assert_eq!(strings(&read["Action"]), ["s3:GetObject"]);
    let scope = strings(&read["Resource"]);
    assert_eq!(scope.len(), 1);
    assert!(covers(&scope[0], &resource));
    assert!(!covers(&scope[0], &format!("{REGISTERS}/registers/rtdb/cell/c2/cell-admin/rtdb-identity/member-account/000011112222")));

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
    use rtdb_identity::issuer_records::PoolDomainRecord;

    let issuer = section(None, "issuer");
    let read = statement(&issuer, "ReadIssuerPoolDomain");
    assert_eq!(strings(&read["Action"]), ["s3:GetObject"]);
    let [resource] = <[String; 1]>::try_from(strings(&read["Resource"])).unwrap();
    let key = PoolDomainRecord::key("p1").unwrap();
    assert!(covers(&resource, &format!("{REGISTERS}/registers/{key}")));
    assert!(!covers(&resource, &format!("{REGISTERS}/registers/{key}-other")));
}

#[test]
fn a_keeper_finds_and_reads_every_pools_binding_and_nothing_else_of_rtdb() {
    use rtdb_identity::issuer_records::PoolDomainRecord;

    let keeper = section(None, "keeper");
    let binding = format!("registers/{}", PoolDomainRecord::key("p1").unwrap());
    for (prefix, delimiter, allowed) in [
        ("registers/rtdb/pool/", Some("/"), true),
        (binding.as_str(), Some("/"), true),
        ("registers/rtdb/pool/", None, false),
        ("registers/rtdb/pool/p1/", Some("/"), false),
        ("registers/rtdb/cell/", Some("/"), false),
    ] {
        let request = [Some(("s3:prefix", prefix)), delimiter.map(|delimiter| ("s3:delimiter", delimiter))].into_iter().flatten().collect::<Vec<_>>();
        assert_eq!(s3_allowed(&keeper, "s3:ListBucket", REGISTERS, &request), allowed, "{prefix} {delimiter:?}");
    }
    assert!(s3_allowed(&keeper, "s3:GetObject", &format!("{REGISTERS}/{binding}"), &[]));
    assert!(!s3_allowed(&keeper, "s3:GetObject", &format!("{REGISTERS}/{binding}-other"), &[]));
    assert!(!s3_allowed(&keeper, "s3:PutObject", &format!("{REGISTERS}/{binding}"), &[("s3:if-none-match", "*")]));
    // `rtdb-cell/keepers.tf` splits this pattern at the pool's name to tell the hosts where the bindings are.
    let [pattern] = <[String; 1]>::try_from(strings(&statement(&keeper, "ReadKeeperPoolBindings")["Resource"])).unwrap();
    assert_eq!(pattern.split('*').collect::<Vec<_>>().join("p1"), format!("{REGISTERS}/{binding}"));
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
fn a_worker_reads_its_own_pools_binding_and_control_lists_the_pools() {
    use rtdb_identity::issuer_records::PoolDomainRecord;

    let worker = section(Some("p1"), "worker");
    let context = [("aws:SecureTransport", "true")];
    for (pool, allowed) in [("p1", true), ("p2", false)] {
        let binding = format!("{REGISTERS}/registers/{}", PoolDomainRecord::key(pool).unwrap());
        assert_eq!(s3_allowed(&worker, "s3:GetObject", &binding, &context), allowed, "{pool}");
        assert!(!s3_allowed(&worker, "s3:PutObject", &binding, &[("s3:if-none-match", "*"), ("aws:SecureTransport", "true")]));
    }
    let media = format!("{REGISTERS}/registers/rtdb/domain/d1/domain-mutable/rtdb-identity/domain-media/names");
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
        rtdb_identity::issuer_records::MediaNames::key(&rtdb_store::register::Domain::new(domain)).unwrap().as_str());
    assert!(covers(&media, &names("d1")) && !covers(&media, &names("d2")), "{media}");
    for pool in ["p1", "p2", "a-pool-added-later"] {
        let binding = format!("{REGISTERS}/registers/{}", rtdb_identity::issuer_records::PoolDomainRecord::key(pool).unwrap().as_str());
        assert!(covers(&resource, &binding), "{resource} misses {binding}");
        assert!(!covers(&resource, &format!("{binding}-other")), "{resource}");
    }
}

#[test]
fn member_head_grants_use_the_domain_selected_by_terraform() {
    let template = terraform_template(Root::Cell, Policy::Registers);
    assert!(!template.contains("node_pools"));
    for (name, statements) in concrete(Root::Cell, Policy::Registers, &facts(None)).unwrap().as_object().expect("sections") {
        if name.ends_with("_heads") { continue; }
        for statement in statements.as_array().expect("a statement list") {
            let statement = statement.to_string();
            assert!(!["/p1/", "/p2/", "/p3/"].into_iter().any(|name| statement.contains(name)), "{statement}");
        }
    }
}

#[test]
fn every_section_is_rendered_in_exactly_one_root() {
    let names = |root| {
        let pool = (root == Root::Pool).then_some("p1");
        let mut names = concrete(root, Policy::Registers, &facts(pool)).unwrap().as_object().expect("sections").keys().cloned().collect::<Vec<_>>();
        names.sort();
        names
    };
    assert_eq!(names(Root::Cell), ["bucket", "control", "control_break_glass", "ingress", "issuer", "keeper", "log_bucket", "member_follower", "member_node", "member_worker"]);
    assert_eq!(names(Root::Pool), ["follower", "node", "worker"]);
    for principal in Principal::ALL {
        assert_eq!(Root::parse(Root::of(principal).as_str()), Some(Root::of(principal)));
    }
}

#[test]
fn member_resource_grants_use_the_same_scope_as_pool_identity_grants() {
    let cell = concrete(Root::Cell, Policy::Registers, &facts(None)).unwrap();
    let pool = concrete(Root::Pool, Policy::Registers, &facts(Some("p1"))).unwrap();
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

    assert_eq!(concrete(Root::Pool, Policy::Registers, &facts(None)).unwrap_err().code, rtdb_value::errors::INVALID_POOL_NAME);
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
fn logkeeper_heads_are_read_created_and_swapped_only_within_the_nodes_domain() {
    let node = section(Some("p1"), "node");
    let read = statement(&node, "NodeKeeperHeadsAndHints");
    assert_eq!(strings(&read["Action"]), ["s3:GetObject"]);
    assert_eq!(strings(&read["Resource"]), [
        format!("{LOG}/head/d1/*"), format!("{LOG}/hint/c1/*"), format!("{LOG}/head-annex/d1/retirement-directory"),
        format!("{LOG}/head-annex/d1/*/*-after"),
    ]);
    let follower = section(Some("p1"), "follower");
    let follower_read = statement(&follower, "FollowerKeeperHeadsAndHints");
    assert_eq!(strings(&follower_read["Action"]), ["s3:GetObject"]);
    assert_eq!(strings(&follower_read["Resource"]), [format!("{LOG}/head/d1/*"), format!("{LOG}/hint/c1/*")]);
    for policy in [&node, &follower] {
        for prefix in ["", "hint/c1/", "dir/c1/d1/"] {
            let context = [("aws:SecureTransport", "true"), ("s3:prefix", prefix)];
            for bucket in [REGISTERS, LOG] {
                assert!(!s3_allowed(policy, "s3:ListBucket", bucket, &context), "{bucket} {prefix}");
                assert!(!s3_allowed(policy, "s3:ListBucket", bucket, &[]), "{bucket}");
            }
        }
    }

    let swapped = ["NodeKeeperHeadCreate", "NodeKeeperHeadSwap"];
    let written = |domain| {
        let log = log_ref(domain);
        [
            logkeeper_proto::locator::head_key(&log),
            logkeeper_proto::locator::retirement_directory_key(&log.owner.scope),
            logkeeper_proto::locator::MaintenanceCursor::Retirement.key(&log),
            logkeeper_proto::locator::MaintenanceCursor::Orphan.key(&log),
        ]
    };
    let mut cases = written("d1").map(|key| (key, &swapped[..])).to_vec();
    cases.extend(written("d2").map(|key| (key, &[][..])));
    cases.push((logkeeper_proto::locator::head_annex_key(&log_ref("d1"), "installed-keepers"), &[][..]));
    for (key, expected) in cases {
        let key = format!("{LOG}/{key}");
        let writes = node.iter().filter(|statement| {
            statement["Effect"] == "Allow"
                && strings(&statement["Action"]).iter().any(|action| action == "s3:*" || action == "s3:PutObject" || action.starts_with("s3:Delete"))
                && strings(&statement["Resource"]).iter().any(|resource| covers(resource, &key))
        }).map(|statement| statement["Sid"].as_str().unwrap()).collect::<Vec<_>>();
        assert_eq!(writes, expected, "{key}");
    }
    assert_eq!(statement(&node, "NodeKeeperHeadCreate")["Condition"], json!({"StringEquals": {"s3:if-none-match": "*"}}));
    assert_eq!(statement(&node, "NodeKeeperHeadSwap")["Condition"], json!({"Null": {"s3:if-match": "false"}}));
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
    let media = "/registers/rtdb/domain/d1/domain-mutable/rtdb-identity/domain-media/names";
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
        for pool in ["p2", rtdb_identity::CONTROL_POOL] {
            let other = format!("{REGISTERS}/registers/rtdb/pool/{pool}/self/rtdb-cell-records/member/n1");
            assert!(!resources.iter().any(|resource| covers(resource, &other)));
        }

        let control_pool = rtdb_identity::CONTROL_POOL;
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
    for (root, policy) in Root::ALL.into_iter().flat_map(|root| Policy::ALL.map(|policy| (root, policy))) {
        let file = format!("{}/{}", root.module(), policy.template_file());
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..").join(&file);
        let checked_in = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        assert_eq!(
            checked_in, terraform_template(root, policy),
            "regenerate with `rtdb iam-policy {} {} > {file}`", root.as_str(), policy.as_str(),
        );
        assert_eq!((Root::parse(root.as_str()), Policy::parse(policy.as_str())), (Some(root), Some(policy)));
    }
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
            for named in ["registers/rtdb", "/keys/", "due-signing/", "session-state/", "EncryptionContext:domain", "EncryptionContext:scope", "keyhome-context"] {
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
            .filter(|resource| !resource.starts_with(&format!("{LOG}/head-annex/")))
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
    assert_eq!(strings(&statement(&follower, "FollowerKeeperHeadsAndHints")["Action"]), ["s3:GetObject"]);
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
fn effective_log_bucket_policy_preserves_conditional_heads_and_maintenance_cursors() {
    use logkeeper_proto::locator::{MaintenanceCursor, head_key, retirement_directory_key};

    let keys = |domain| {
        let log = log_ref(domain);
        [(head_key(&log), true), (retirement_directory_key(&log.owner.scope), false),
            (MaintenanceCursor::Retirement.key(&log), false), (MaintenanceCursor::Orphan.key(&log), false)]
    };
    let bucket = section(None, "log_bucket");
    let tls = [("aws:SecureTransport", "true")];
    let node = [section(Some("p1"), "node"), bucket.clone()].concat();
    let node_context = [("aws:SecureTransport", "true"), ("aws:PrincipalArn", "arn:aws:iam::1:role/rtdb.c1.p1.node")];
    let conditional = |header| [node_context[0], node_context[1], header];
    let set = conditional(("s3:if-match", "\"stale\""));
    let absent = conditional(("s3:if-none-match", "*"));
    let wrong = conditional(("s3:if-none-match", "\"another-tag\""));
    let protected = [
        section(Some("p1"), "worker"), section(Some("p1"), "follower"),
        section(None, "issuer"), section(None, "ingress"),
    ];
    for (key, follows) in keys("d1") {
        let resource = format!("{LOG}/{key}");
        assert!(s3_allowed(&node, "s3:GetObject", &resource, &tls));
        assert!(s3_allowed(&node, "s3:PutObject", &resource, &set));
        assert!(s3_allowed(&node, "s3:PutObject", &resource, &absent));
        assert!(!s3_allowed(&node, "s3:PutObject", &resource, &wrong));
        assert!(!s3_allowed(&node, "s3:PutObject", &resource, &node_context));
        for other in ["arn:aws:s3:::foreign", REGISTERS] {
            assert!(!s3_allowed(&node, "s3:PutObject", &format!("{other}/{key}"), &absent));
            assert!(!s3_allowed(&node, "s3:GetObject", &format!("{other}/{key}"), &tls));
        }
        assert_eq!(s3_allowed(&protected[1], "s3:GetObject", &resource, &tls), follows, "{key}");
        for role in &protected {
            let effective = [role.to_vec(), bucket.clone()].concat();
            assert!(!s3_allowed(&effective, "s3:PutObject", &resource, &absent));
            assert!(!s3_allowed(&effective, "s3:PutObject", &resource, &set));
            assert!(!s3_allowed(&effective, "s3:DeleteObject", &resource, &set));
        }
    }
    for (key, _) in keys("d12") {
        let resource = format!("{LOG}/{key}");
        assert!(!s3_allowed(&node, "s3:GetObject", &resource, &tls));
        assert!(!s3_allowed(&node, "s3:PutObject", &resource, &set));
        assert!(!s3_allowed(&node, "s3:PutObject", &resource, &absent));
    }
    let zone = logkeeper_contract::Zone::new("euw1-az1").unwrap();
    let hint = |cell| format!("{LOG}/{}", logkeeper_proto::locator::hint_members_key(cell, &zone, logkeeper_proto::HintBucket::ROOT));
    assert!(s3_allowed(&node, "s3:GetObject", &hint("c1"), &tls));
    assert!(!s3_allowed(&node, "s3:GetObject", &hint("c12"), &tls));
    // A node reads which keeper builds its cell admits for every segment it places, and never states it.
    let admission = |cell| format!("{LOG}/{}_admission", logkeeper_proto::locator::hint_prefix(cell));
    assert!(s3_allowed(&node, "s3:GetObject", &admission("c1"), &tls));
    assert!(!s3_allowed(&node, "s3:GetObject", &admission("c12"), &tls));
    for context in [&set, &absent] {
        assert!(!s3_allowed(&node, "s3:PutObject", &admission("c1"), context));
    }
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
        (ControlFamily::ForkDisposition, true, false),
        (ControlFamily::PoolSegmentHold, false, false),
        (ControlFamily::DueReport, false, false),
        (ControlFamily::DueTimeIndex, false, false),
        (ControlFamily::DueBuckets, false, false),
        (ControlFamily::DueItemState, false, false),
        (ControlFamily::FiredRowDues, false, false),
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
