#[path = "authentication_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod authentication_step;
use authentication_step as step;
#[path = "authentication_w35_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod authentication_w35_step;

use std::{collections::{BTreeMap, BTreeSet}, time::Duration};
use rtdb_auth::{AccountIncarnation, AddressBlock, AuthConfig, Grants, LocalAccount, Method, MethodRule, OidcConfig, PasswordHash, PolicyGrant, Secret};
use super::yaml::{Yaml, YamlFields, scalar_string};
use rtdb_trust::rights::{Right, RightSet};
use rtdb_value::error::Result;
use rtdb_domain::typed_tables::TableName;
use super::{invalid, stated_grant::{self, Access, Stated}};

/// The launcher supplies the membership grammar. The same parser handles node and control policy.
pub type RoleParser = fn(&str) -> Result<Vec<MembershipEdit>>;

pub enum MembershipEdit {
    Grant { role: String, member: String },
    Revoke { role: String, member: String },
}

#[cfg(any(test, feature = "role-sql"))]
pub fn sql_roles(script: &str) -> Result<Vec<MembershipEdit>> {
    use rtdb_sql::{RoleChange, RoleScriptRefusal, parse_role_script};

    let edits = parse_role_script(script, &rtdb_budget::memory::MemoryBudget::new(8 << 20)).map_err(|refusal| invalid(match refusal {
        RoleScriptRefusal::Syntax => "Invalid role membership SQL",
        RoleScriptRefusal::NotARoleEdit => "Expected GRANT role TO user or REVOKE role FROM user",
    }))?;
    Ok(edits.into_iter().map(|edit| match edit.change {
        RoleChange::Add => MembershipEdit::Grant { role: edit.role, member: edit.member },
        RoleChange::Remove => MembershipEdit::Revoke { role: edit.role, member: edit.member },
    }).collect())
}

pub(super) fn decode(value: Yaml, parse_roles: RoleParser) -> Result<AuthConfig> {
    let (tag, mut fields) = YamlFields::tagged(value, "authn")?;
    let config = match tag.as_str() {
        "!SingleRootUser" => single_root(&mut fields)?,
        "!UserList" => user_list(&mut fields, parse_roles)?,
        "!OpenIdConnect" => open_id_connect(&mut fields)?,
        _ => return Err(invalid(format!("Unknown authentication configuration tag '{tag}'"))),
    };
    fields.finish()?;
    Ok(config)
}

fn single_root(fields: &mut YamlFields) -> Result<AuthConfig> {
    let insecure_local = fields.boolean("insecureLocal")?.unwrap_or(false);
    let password = fields.nullable_string("password")?;
    Ok(match (insecure_local, password) {
        (true, None) => AuthConfig::InsecureLocalRoot,
        (false, Some(password)) if !password.is_empty() => AuthConfig::SingleRootUser { password: Secret::new(password) },
        (true, Some(_)) => return Err(invalid("SingleRootUser insecureLocal and password are mutually exclusive")),
        (false, _) => return Err(invalid("SingleRootUser requires a nonempty password or insecureLocal: true")),
    })
}

fn user_list(fields: &mut YamlFields, parse_roles: RoleParser) -> Result<AuthConfig> {
    let mut users = BTreeMap::new();
    for (name, value) in YamlFields::new(fields.require("users")?, "users")?.into_entries() {
        let account = local_account(YamlFields::new(value, format!("users.{name}"))?)?;
        users.insert(name, account);
    }
    let grants = configured_roles(fields, &users, parse_roles)?;
    let config = AuthConfig::UserList { users, rules: rules(fields.sequence("rules")?)?, grants };
    names_only_accounts(&config)?;
    Ok(config)
}

fn open_id_connect(fields: &mut YamlFields) -> Result<AuthConfig> {
    let issuer_url = issuer_url(fields)?;
    let issuer_anchors = issuer_anchors(fields)?;
    let endpoint_hosts = fields.sequence("endpointHosts")?.unwrap_or_default().into_iter().map(endpoint_host).collect::<Result<_>>()?;
    let audience = required_audience(fields)?;
    let max_proof_age = authentication_w35_step::proof_age(fields.integer("maxProofAgeSeconds")?).map(Duration::from_secs)
        .ok_or_else(|| invalid("OIDC maxProofAgeSeconds must be in 1 through 86400"))?;
    let accepted_client_credentials = accepted_clients(fields)?;
    let config = OidcConfig {
        issuer_url, issuer_anchors, endpoint_hosts,
        allow_private: false,
        audience: Some(audience),
        client_id: fields.required_string("clientId")?,
        client_secret: Secret::new(fields.required_string("clientSecret")?),
        max_proof_age,
        accepted_client_credentials,
        rules: rules(fields.sequence("rules")?)?,
        grants: decode_grants(fields.take("grants"))?,
    };
    if config.rules.iter().any(|rule| rule.method == Method::Trust) {
        return Err(invalid("OpenIdConnect cannot have a TRUST rule, because its grants belong to subjects that the issuer proved"));
    }
    Ok(AuthConfig::OpenIdConnect(config))
}

fn issuer_url(fields: &mut YamlFields) -> Result<String> {
    let issuer_url = fields.required_string("issuerUrl")?;
    let parsed: url::Url = issuer_url.parse()
        .map_err(|_| invalid("issuerUrl must be an absolute HTTPS URL"))?;
    let credentials = !parsed.username().is_empty() || parsed.password().is_some();
    if !authentication_w35_step::issuer_admitted(
        parsed.scheme() == "https", parsed.host_str().is_some(), credentials, parsed.query().is_some(), parsed.fragment().is_some(),
    ) {
        return Err(invalid("issuerUrl must be an HTTPS URL without credentials, query, or fragment"));
    }
    Ok(issuer_url)
}

fn issuer_anchors(fields: &mut YamlFields) -> Result<rtdb_outbound::TrustAnchors> {
    let pem = fields.required_string("issuerCaCertificate")?;
    if !authentication_w35_step::bundle_fits(pem.len()) {
        return Err(invalid("issuerCaCertificate must be a PEM bundle up to 64 KiB"));
    }
    rtdb_outbound::TrustAnchors::from_pem(pem.as_bytes())
        .map_err(|_| invalid("issuerCaCertificate must contain valid pinned trust anchors"))
}

fn endpoint_host(value: Yaml) -> Result<String> {
    let host = scalar_string(&value, "endpointHosts")?;
    let host = url::Host::parse(&host).map_err(|_| invalid("endpointHosts must contain exact hostnames or IP literals"))?;
    Ok(host.to_string().trim_start_matches('[').trim_end_matches(']').to_owned())
}

fn required_audience(fields: &mut YamlFields) -> Result<String> {
    let audience = fields.required_string("audience")?;
    if audience.trim().is_empty() {
        return Err(invalid("OIDC requires a nonempty audience"));
    }
    Ok(audience)
}

fn accepted_clients(fields: &mut YamlFields) -> Result<BTreeSet<String>> {
    let mut accepted = BTreeSet::new();
    let Some(clients) = fields.sequence("acceptedClientCredentialIds")? else { return Ok(accepted); };
    if clients.is_empty() {
        return Err(invalid("OIDC acceptedClientCredentialIds needs at least one client"));
    }
    for id in clients {
        let id = scalar_string(&id, "acceptedClientCredentialIds")?;
        let blank = id.trim().is_empty();
        if !authentication_w35_step::names_a_client(blank, accepted.insert(id)) {
            return Err(invalid("OIDC acceptedClientCredentialIds requires distinct nonempty client ids"));
        }
    }
    Ok(accepted)
}

/// Refuses a grant or a login rule for a name that is no account of the list. The grant would belong to nobody, or to
/// whoever a trust rule lets in under that name. A misspelled name in a rule would send the real account to a later rule.
/// A list of local accounts has no issuer, so a rule for one of its methods lets nobody in, and it is refused too.
fn names_only_accounts(config: &AuthConfig) -> Result<()> {
    let AuthConfig::UserList { users, rules, grants } = config else { return Ok(()) };
    if let Some(name) = grants.keys().find(|name| !users.contains_key(*name)) {
        return Err(invalid(format!("The grants name '{name}', which is no account in 'users'")));
    }
    if let Some(name) = rules.iter().filter_map(|rule| rule.user.as_ref()).find(|name| !users.contains_key(*name)) {
        return Err(invalid(format!("An authentication rule names '{name}', which is no account in 'users'")));
    }
    check_local_methods(rules)
}

fn check_local_methods(rules: &[MethodRule]) -> Result<()> {
    if rules.iter().any(|rule| !step::local_method(rule.method == Method::DeviceAuth, rule.method == Method::ClientCredentials)) {
        return Err(invalid("UserList has the methods PASSWORD and TRUST only"));
    }
    Ok(())
}

/// A local account: `{incarnation: <uuid>, password: !Argon2id|!BCrypt <hash>}`. The operator assigns a new incarnation
/// whenever a name is given to another person and keeps it across password changes.
fn local_account(mut fields: YamlFields) -> Result<LocalAccount> {
    let incarnation = uuid::Uuid::parse_str(&fields.required_string("incarnation")?)
        .map_err(|_| invalid("A local account incarnation must be a UUID"))?;
    let incarnation = AccountIncarnation::new(incarnation.into_bytes())
        .map_err(|_| invalid("A local account incarnation must not be the nil UUID"))?;
    let Yaml::Tagged(tagged) = fields.require("password")? else {
        return Err(invalid("Password hashes require !Argon2id or !BCrypt tags"));
    };
    let encoded = scalar_string(&tagged.value, "password hash")?;
    let password = match step::password_kind(tagged.tag == "Argon2id", tagged.tag == "BCrypt") {
        Some(step::PasswordKind::Argon2id) => PasswordHash::Argon2id(encoded),
        Some(step::PasswordKind::BCrypt) => PasswordHash::BCrypt(encoded),
        None => return Err(invalid("Password hashes require !Argon2id or !BCrypt tags")),
    };
    fields.finish()?;
    Ok(LocalAccount::new(password, incarnation))
}

/// Compile the operator's complete membership script before publishing any account policy.
fn configured_roles(fields: &mut YamlFields, users: &BTreeMap<String, LocalAccount>, parse_roles: RoleParser) -> Result<Grants> {
    let mut grants = decode_grants(fields.take("grants"))?;
    let roles = decode_grants(fields.take("roles"))?;
    let Some(script) = fields.string("memberships")? else { return Ok(grants); };
    let mut members = BTreeSet::new();
    for edit in parse_roles(&script)? {
        edit_membership(edit, users, &roles, &mut members)?;
    }
    merge_roles(&mut grants, &roles, members)?;
    Ok(grants)
}

fn merge_roles(grants: &mut Grants, roles: &Grants, members: BTreeSet<(String, String)>) -> Result<()> {
    for (user, role) in members {
        let policy = grants.entry(user).or_default();
        let Some(role) = roles.get(&role) else { return Err(invalid("Unknown configured role")); };
        for (database, grant) in role {
            if !step::disjoint(policy.contains_key(database), policy.contains_key("*"), database == "*") {
                return Err(invalid("Role grants require disjoint, explicit databases without wildcard grants"));
            }
            policy.insert(database.clone(), grant.clone());
        }
    }
    Ok(())
}

fn edit_membership(
    edit: MembershipEdit, users: &BTreeMap<String, LocalAccount>,
    roles: &Grants, members: &mut BTreeSet<(String, String)>,
) -> Result<()> {
    let (member, role) = match &edit {
        MembershipEdit::Grant { member, role } | MembershipEdit::Revoke { member, role } => (member, role),
    };
    if !users.contains_key(member) { return Err(invalid("Unknown local role member")); }
    if !roles.contains_key(role) { return Err(invalid("Unknown configured role")); }
    match edit {
        MembershipEdit::Grant { member, role } => { members.insert((member, role)); }
        MembershipEdit::Revoke { member, role } => { members.remove(&(member, role)); }
    }
    Ok(())
}

fn decode_grants(value: Option<Yaml>) -> Result<Grants> {
    let Some(value) = value else { return Ok(Grants::new()); };
    YamlFields::new(value, "grants")?.into_entries().into_iter().map(|(subject, databases)| {
        let databases = YamlFields::new(databases, "granted databases")?.into_entries().into_iter()
            .map(|(database, grant)| Ok((database, decode_grant(grant)?)))
            .collect::<Result<_>>()?;
        Ok((subject, databases))
    }).collect()
}

fn decode_grant(value: Yaml) -> Result<PolicyGrant> {
    let mut grant = YamlFields::new(value, "database grant")?;
    let access = grant_access(&grant.required_string("access")?)?;
    let tables = grant.sequence("tables")?;
    let control = step::enabled(grant.boolean("control")?) || matches!(access, Access::Admin);
    let erase = step::enabled(grant.boolean("erase")?);
    if grant.take("export").is_some() {
        return Err(invalid("A database grant has no 'export': copy grants require a capability"));
    }
    grant.finish()?;
    if let Some(tables) = tables {
        return table_grant(access, control, erase, tables);
    }
    let given = stated_grant::give(Stated {
        access, control, erase,
    }).map_err(|why| invalid(why.reason()))?;
    let rights: RightSet = [
        (given.read, Right::Read), (given.write, Right::Write), (given.handoff, Right::HandoffWriter),
        (given.footprint, Right::ReadFootprint),
        (given.erase, Right::Erase),
    ].into_iter().filter_map(|(held, right)| step::held_right(held, right)).collect();
    let policy = PolicyGrant::rights(rights);
    if control { policy.with_control() } else { Ok(policy) }
}

fn table_grant(access: Access, control: bool, erase: bool, tables: Vec<Yaml>) -> Result<PolicyGrant> {
    if !step::table_reader_step(matches!(access, Access::Read), control, erase) {
        return Err(invalid("Named tables require READ without control or erase"));
    }
    let tables = tables.into_iter().map(|value| match value {
        Yaml::String(name) => TableName::try_from(name).map_err(invalid),
        _ => Err(invalid("A table must be a qualified schema.name")),
    }).collect::<Result<_>>()?;
    PolicyGrant::table_reader(tables)
}

fn grant_access(name: &str) -> Result<Access> {
    match name {
        "DENY" => Ok(Access::Deny),
        "READ" => Ok(Access::Read),
        "READ_AND_HANDOFF_WRITER" => Ok(Access::ReadAndHandoffWriter),
        "ADMIN" => Ok(Access::Admin),
        "ERASE" => Ok(Access::Erase),
        "READ_WRITE" => Ok(Access::ReadWrite),
        _ => Err(invalid("A grant's access is DENY, READ, READ_AND_HANDOFF_WRITER, READ_WRITE, ADMIN or ERASE")),
    }
}


fn rules(values: Option<Vec<Yaml>>) -> Result<Vec<MethodRule>> {
    values.unwrap_or_default().into_iter().map(login_rule).collect()
}

fn login_rule(value: Yaml) -> Result<MethodRule> {
    let mut fields = YamlFields::new(value, "authentication rule")?;
    let rule = MethodRule {
        method: login_method(&fields.required_string("method")?)?,
        user: fields.nullable_string("user")?,
        remote_address: fields.nullable_string("remoteAddress")?.as_deref().map(AddressBlock::parse).transpose()?,
    };
    fields.finish()?;
    if !authentication_w35_step::trust_is_bounded(rule.method == Method::Trust, rule.remote_address.is_some()) {
        return Err(invalid("A TRUST rule requires remoteAddress. To let in a name from everywhere without a proof, write 0.0.0.0/0 or ::/0"));
    }
    Ok(rule)
}

fn login_method(name: &str) -> Result<Method> {
    match name {
        "TRUST" => Ok(Method::Trust),
        "PASSWORD" => Ok(Method::Password),
        "DEVICE_AUTH" => Ok(Method::DeviceAuth),
        "CLIENT_CREDENTIALS" => Ok(Method::ClientCredentials),
        _ => Err(invalid("Unknown authentication method")),
    }
}

#[cfg(feature = "servers")]
#[derive(Debug)]
struct DatabaseAdministrators {
    administrators: BTreeSet<rtdb_domain::tenant::PrincipalIdentity>,
    creators: BTreeSet<rtdb_domain::tenant::PrincipalIdentity>,
}

#[cfg(feature = "servers")]
impl rtdb_adapter_services::admin::database::DatabaseAdminAuthority for DatabaseAdministrators {
    fn authorize(
        &self, actor: &rtdb_domain::tenant::PrincipalIdentity, action: rtdb_adapter_services::admin::database::DatabaseAdminAction<'_>,
    ) -> Result<()> {
        if self.administrators.contains(actor)
            || matches!(action, rtdb_adapter_services::admin::database::DatabaseAdminAction::Create { .. }) && self.creators.contains(actor)
        {
            return Ok(());
        }
        Err(rtdb_value::error::Anomaly::from_code(crate::errors::DATABASE_ADMIN_PRINCIPAL, "The authenticated principal has no database administration grant"))
    }
}

/// Parses an explicit host grant. Flight verifies the credential and scope before applying it.
#[cfg(feature = "servers")]
pub(super) fn database_administrators(
    administrators: Option<Vec<Yaml>>,
    creators: Option<Vec<Yaml>>,
) -> Result<Option<std::sync::Arc<dyn rtdb_adapter_services::admin::database::DatabaseAdminAuthority>>> {
    let administrators = administrator_selectors("databaseAdminPrincipals", administrators)?;
    let creators = administrator_selectors("databaseCreatePrincipals", creators)?;
    Ok(step::database_admin_enabled(administrators.len(), creators.len()).then(|| {
        std::sync::Arc::new(DatabaseAdministrators { administrators, creators }) as std::sync::Arc<dyn rtdb_adapter_services::admin::database::DatabaseAdminAuthority>
    }))
}

#[cfg(feature = "servers")]
fn administrator_selectors(
    field: &str, values: Option<Vec<Yaml>>,
) -> Result<BTreeSet<rtdb_domain::tenant::PrincipalIdentity>> {
    use rtdb_domain::tenant::DatabaseAudience;

    let mut principals = BTreeSet::new();
    for value in values.into_iter().flatten() {
        principals.insert(administrator_selector(field, value)?);
    }
    if principals.is_empty() { return Ok(principals); }
    DatabaseAudience::try_from(principals).map(BTreeSet::from)
}

#[cfg(feature = "servers")]
fn administrator_selector(field: &str, value: Yaml) -> Result<rtdb_domain::tenant::PrincipalIdentity> {
    use rtdb_domain::{names::CellName, tenant::PrincipalIdentity};

    let mut selector = YamlFields::new(value, field)?;
    let mut text = |name| match selector.require(name)? {
        Yaml::String(value) => Ok(value),
        _ => Err(invalid(format!("'{name}' in {field} must be a string"))),
    };
    let subject = text("subject")?;
    let principal = match text("kind")?.as_str() {
        "local" => PrincipalIdentity::Local {
            realm: CellName::try_from(text("realm")?)?, subject,
            incarnation: uuid::Uuid::parse_str(&text("incarnation")?).map(|id| AccountIncarnation::from_bytes(id.into_bytes()))
                .map_err(|_| invalid(format!("'incarnation' in {field} must be a UUID")))?,
        },
        "oidc" => PrincipalIdentity::Oidc { issuer: text("issuer")?, subject },
        _ => return Err(invalid(format!("{field} requires a local or oidc identity selector"))),
    };
    selector.finish()?;
    Ok(principal)
}

#[cfg(all(test, feature = "servers"))]
mod administration_tests {
    use super::*;
    use rtdb_adapter_services::admin::database::DatabaseAdminAction::{Create, Delete, Fork, Restore, Resume, Suspend};
    use rtdb_cell_registers::records::Db;
    use rtdb_domain::tenant::PrincipalIdentity;

    #[test]
    fn administration_grants_distinguish_issuer_realm_and_action() {
        let issuer = |issuer: &str| PrincipalIdentity::Oidc { issuer: issuer.into(), subject: "operator".into() };
        let reassigned = |realm: &str, incarnation| PrincipalIdentity::Local {
            realm: realm.to_owned().try_into().unwrap(), subject: "operator".into(), incarnation: AccountIncarnation::from_bytes([incarnation; 16]),
        };
        let local = |realm: &str| reassigned(realm, 1);
        let Yaml::Sequence(admins) = serde_yaml::from_str("[{kind: oidc, issuer: 'https://one.example', subject: operator}]").unwrap() else { panic!() };
        let Yaml::Sequence(creators) = serde_yaml::from_str("[{kind: local, realm: one, subject: operator, incarnation: 01010101-0101-0101-0101-010101010101}]").unwrap() else { panic!() };
        let authority = database_administrators(Some(admins), Some(creators)).unwrap().unwrap();
        let create = Create { name: "ledger" };
        let delete = Delete { database: Db(uuid::Uuid::from_u128(7)) };
        assert!(authority.authorize(&issuer("https://one.example"), delete).is_ok());
        assert!(authority.authorize(&issuer("https://two.example"), create).is_err());
        assert!(authority.authorize(&local("one"), create).is_ok());
        assert!(authority.authorize(&local("one"), delete).is_err());
        let database = Db(uuid::Uuid::from_u128(7));
        for order in [Fork { parent: database, name: "branch" }, Restore { database }, Suspend { database }, Resume { database }] {
            assert!(authority.authorize(&issuer("https://one.example"), order).is_ok(), "{order:?}");
            assert!(authority.authorize(&local("one"), order).is_err(), "a creator only creates: {order:?}");
        }
        assert!(authority.authorize(&local("two"), create).is_err());
        assert!(authority.authorize(&reassigned("one", 2), create).is_err(), "a reassigned name loses its predecessor's grant");
    }
}

#[cfg(test)]
mod grant_tests {
    use super::*;

    #[tokio::test]
    async fn local_erase_is_an_explicit_revisioned_right() {
        let hash = PasswordHash::bcrypt("fixture", rtdb_effects::system::entropy().as_ref()).unwrap();
        let policy = |extra: &str| -> Yaml {
            serde_yaml::from_str(&format!(r#"!UserList
users: {{kernel: {{incarnation: 00000000-0000-0000-0000-000000000001, password: !BCrypt '{}'}}}}
rules: [{{method: PASSWORD}}]
grants:
  kernel:
    source: {{access: READ_WRITE{extra}}}
    reader: {{access: READ}}
    ordinary: {{access: ADMIN}}
    removal: {{access: ERASE}}
"#, hash.encoded())).unwrap()
        };
        let realm = rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap();
        let revision = |extra| crate::config::configured_access(Some(policy(extra))).unwrap().policy_digest(&realm).unwrap();
        let node = decode(policy(", erase: true"), sql_roles).unwrap();
        assert_eq!(node.policy_digest(&realm).unwrap(), revision(", erase: true"));
        assert_eq!(revision(""), revision(", erase: false"));
        assert_ne!(revision(""), revision(", erase: true"));
        let auth = rtdb_auth::Authenticator::open(node, rtdb_budget::memory::MemoryBudget::new(1 << 20),
            rtdb_effects::system::monotonic(), None).await.unwrap();
        let local = auth.verify_password("kernel", "fixture").await.unwrap();
        assert!(local.require_erasure("source").is_ok());
        assert_eq!(local.rights_on("removal"), RightSet::only(Right::Erase));
        assert!(local.require_erasure("removal").is_ok());
        assert!(local.require_erasure("reader").is_err());
        assert!(local.require_erasure("ordinary").is_err());
        let control = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadFootprint);
        assert_eq!(local.rights_on("ordinary"), control, "Control adds the footprint read and nothing else");
    }

    #[test]
    fn a_grant_that_contradicts_itself_or_names_no_account_is_refused_by_its_reason() {
        let list = |rules: &str, subject: &str, grant: &str| decode(serde_yaml::from_str(&format!(
            "!UserList {{users: {{kernel: {{incarnation: 00000000-0000-0000-0000-000000000001, password: !BCrypt x}}}}, rules: [{rules}], grants: {{{subject}: {{db: {grant}}}}}}}"
        )).unwrap(), sql_roles);
        assert!(list("", "kernel", "{access: READ, labels: [a]}").is_err());
        let plain = "{access: READ}";
        assert!(list("{method: PASSWORD, user: kernel}", "kernel", plain).is_ok());
        for (rules, subject, grant, reason) in [
            ("", "kernel", "{access: DENY, erase: true}", "DENY cannot have erase: true"),
            ("", "kernel", "{access: READ, export: true}", "require a capability"),
            ("", "kernal", plain, "'kernal'"),
            ("{method: TRUST, remoteAddress: 127.0.0.1}", "kernal", plain, "'kernal'"),
            ("{method: TRUST, user: kernel}", "kernel", plain, "TRUST rule requires remoteAddress"),
            ("{method: CLIENT_CREDENTIALS}", "kernel", plain, "PASSWORD and TRUST only"),
            ("{method: PASSWORD, user: kernal}, {method: TRUST, remoteAddress: 127.0.0.1}", "kernel", plain, "'kernal'"),
        ] {
            let error = list(rules, subject, grant).unwrap_err();
            assert_eq!(error.code, crate::errors::INVALID_NODE_CONFIG);
            assert!(error.to_string().contains(reason), "{reason}: {error}");
        }
    }
}
