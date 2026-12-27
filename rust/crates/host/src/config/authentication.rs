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
use rtdb_value::scope::ScopeGrant;
use super::{invalid, stated_grant::{self, Access, Stated}};

pub(super) fn default_auth(environment: &impl Fn(&str) -> Option<String>) -> AuthConfig {
    match environment("RTDB_PASSWORD").filter(|password| !password.is_empty()) {
        Some(password) => AuthConfig::SingleRootUser { password: Secret::new(password) },
        None => AuthConfig::Disabled,
    }
}
pub(super) fn decode(value: Yaml, environment: &impl Fn(&str) -> Option<String>) -> Result<AuthConfig> {
    let (tag, mut fields) = YamlFields::tagged(value, "authn")?;
    let config = match tag.as_str() {
        "!SingleRootUser" => single_root(&mut fields, environment)?,
        "!UserList" => user_list(&mut fields)?,
        "!OpenIdConnect" => open_id_connect(&mut fields)?,
        _ => return Err(invalid(format!("Unknown authentication configuration tag '{tag}'"))),
    };
    fields.finish()?;
    Ok(config)
}

fn single_root(fields: &mut YamlFields, environment: &impl Fn(&str) -> Option<String>) -> Result<AuthConfig> {
    let insecure_local = fields.boolean("insecureLocal")?.unwrap_or(false);
    let password = root_password(fields, environment)?;
    Ok(match (insecure_local, password) {
        (true, None) => AuthConfig::InsecureLocalRoot,
        (false, Some(password)) if !password.is_empty() => AuthConfig::SingleRootUser { password: Secret::new(password) },
        (true, Some(_)) => return Err(invalid("SingleRootUser insecureLocal and password are mutually exclusive")),
        (false, _) => return Err(invalid("SingleRootUser requires a nonempty password or insecureLocal: true")),
    })
}

/// The environment gives the password only where the configuration does not mention one: an explicit null is no password.
fn root_password(fields: &mut YamlFields, environment: &impl Fn(&str) -> Option<String>) -> Result<Option<String>> {
    match fields.take("password") {
        None => Ok(environment("RTDB_PASSWORD").filter(|password| !password.is_empty())),
        Some(Yaml::Null) => Ok(None),
        Some(value) => scalar_string(&value, "password").map(Some),
    }
}

fn user_list(fields: &mut YamlFields) -> Result<AuthConfig> {
    let mut users = BTreeMap::new();
    for (name, value) in YamlFields::new(fields.require("users")?, "users")?.into_entries() {
        let account = local_account(YamlFields::new(value, format!("users.{name}"))?)?;
        users.insert(name, account);
    }
    let grants = configured_roles(fields, &users)?;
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
fn configured_roles(fields: &mut YamlFields, users: &BTreeMap<String, LocalAccount>) -> Result<Grants> {
    use rtdb_sql_syntax::{ParseBudget, parse_script};
    let mut grants = decode_grants(fields.take("grants"))?;
    let roles = decode_grants(fields.take("roles"))?;
    let Some(script) = fields.string("memberships")? else { return Ok(grants); };
    let mut budget = ParseBudget::new(rtdb_budget::memory::MemoryBudget::new(8 << 20));
    let statements = parse_script(&script, &mut budget).map_err(|_| invalid("Invalid role membership SQL"))?;
    let mut members = BTreeSet::new();
    for statement in statements {
        edit_membership(statement.statement, users, &roles, &mut members)?;
    }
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
    Ok(grants)
}

fn edit_membership(
    statement: rtdb_sql_syntax::ast::Statement, users: &BTreeMap<String, LocalAccount>,
    roles: &Grants, members: &mut BTreeSet<(String, String)>,
) -> Result<()> {
    use rtdb_sql_syntax::ast::Statement;
    let (names, user, edit) = match statement {
        Statement::Grant(edit) => (edit.privileges, edit.grantee.normalized(), step::role_edit(true, edit.target.is_some())),
        Statement::Revoke(edit) => (edit.privileges, edit.grantee.normalized(), step::role_edit(false, edit.target.is_some())),
        _ => return Err(invalid("Expected GRANT role TO user or REVOKE role FROM user")),
    };
    let edit = edit.ok_or_else(|| invalid("Expected GRANT role TO user or REVOKE role FROM user"))?;
    if !users.contains_key(&user) { return Err(invalid("Unknown local role member")); }
    for name in names {
        let role = name.normalized();
        if !roles.contains_key(&role) { return Err(invalid("Unknown configured role")); }
        let membership = (user.clone(), role);
        match edit {
            step::Membership::Add => { members.insert(membership); }
            step::Membership::Remove => { members.remove(&membership); }
        }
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
    let mut labels = YamlFields::new(grant.require("labels")?, "grant labels")?;
    let all_labels = step::enabled(labels.boolean("all")?);
    let control = step::enabled(grant.boolean("control")?);
    let erase = step::enabled(grant.boolean("erase")?);
    if grant.take("export").is_some() {
        return Err(invalid("A database grant has no 'export': a copy to a fresh audience asks for a capability, and a configured account has none"));
    }
    grant.finish()?;
    let scope = grant_scope(labels, all_labels)?;
    let given = stated_grant::give(Stated {
        access, all_labels, read_labels: !scope.read.is_empty(), write_labels: !scope.write.is_empty(), control, erase,
    }).map_err(|why| invalid(why.reason()))?;
    let rights: RightSet = [
        (given.read, Right::Read), (given.write, Right::Write), (given.handoff, Right::HandoffWriter),
        (given.footprint, Right::ReadFootprint), (given.protected, Right::ReadProtected),
        (given.erase, Right::Erase),
    ].into_iter().filter_map(|(held, right)| step::held_right(held, right)).collect();
    let policy = if all_labels { PolicyGrant::rights(rights) } else { PolicyGrant::scoped(rights, scope) };
    if control { policy.with_control() } else { Ok(policy) }
}

fn grant_access(name: &str) -> Result<Access> {
    match name {
        "DENY" => Ok(Access::Deny),
        "READ" => Ok(Access::Read),
        "READ_AND_HANDOFF_WRITER" => Ok(Access::ReadAndHandoffWriter),
        "READ_WRITE" => Ok(Access::ReadWrite),
        _ => Err(invalid("A grant's access is DENY, READ, READ_AND_HANDOFF_WRITER or READ_WRITE")),
    }
}

fn grant_scope(mut labels: YamlFields, all_labels: bool) -> Result<ScopeGrant> {
    // Beside `all`, a list of labels is a field that nobody asked for, and `finish` refuses it.
    let scope = if all_labels { ScopeGrant::default() } else {
        let mut decode_labels = |key| -> Result<_> {
            labels.sequence(key)?.unwrap_or_default().into_iter().map(|value| match value {
                Yaml::String(label) if step::valid_label(label.len()) => Ok(label.into_bytes()),
                _ => Err(invalid("A grant label must be a nonempty string")),
            }).collect()
        };
        ScopeGrant { read: decode_labels("read")?, write: decode_labels("write")? }
    };
    labels.finish()?;
    Ok(scope)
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
    administrators: BTreeSet<rtdb_domain::tenant::TenantSelector>,
    creators: BTreeSet<rtdb_domain::tenant::TenantSelector>,
}

#[cfg(feature = "servers")]
impl rtdb_adapter_server::admin::database::DatabaseAdminAuthority for DatabaseAdministrators {
    fn authorize(
        &self, actor: &rtdb_domain::tenant::TenantSelector, action: rtdb_adapter_server::admin::database::DatabaseAdminAction<'_>,
    ) -> Result<()> {
        if self.administrators.contains(actor)
            || matches!(action, rtdb_adapter_server::admin::database::DatabaseAdminAction::Create { .. }) && self.creators.contains(actor)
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
) -> Result<Option<std::sync::Arc<dyn rtdb_adapter_server::admin::database::DatabaseAdminAuthority>>> {
    let administrators = administrator_selectors("databaseAdminPrincipals", administrators)?;
    let creators = administrator_selectors("databaseCreatePrincipals", creators)?;
    Ok(step::database_admin_enabled(administrators.len(), creators.len()).then(|| {
        std::sync::Arc::new(DatabaseAdministrators { administrators, creators }) as std::sync::Arc<dyn rtdb_adapter_server::admin::database::DatabaseAdminAuthority>
    }))
}

#[cfg(feature = "servers")]
fn administrator_selectors(
    field: &str, values: Option<Vec<Yaml>>,
) -> Result<BTreeSet<rtdb_domain::tenant::TenantSelector>> {
    use rtdb_domain::tenant::TenantSelectors;

    let mut principals = BTreeSet::new();
    for value in values.into_iter().flatten() {
        principals.insert(administrator_selector(field, value)?);
    }
    if principals.is_empty() { return Ok(principals); }
    TenantSelectors::try_from(principals).map(BTreeSet::from)
}

#[cfg(feature = "servers")]
fn administrator_selector(field: &str, value: Yaml) -> Result<rtdb_domain::tenant::TenantSelector> {
    use rtdb_domain::{names::CellName, tenant::TenantSelector};

    let mut selector = YamlFields::new(value, field)?;
    let mut text = |name| match selector.require(name)? {
        Yaml::String(value) => Ok(value),
        _ => Err(invalid(format!("'{name}' in {field} must be a string"))),
    };
    let subject = text("subject")?;
    let principal = match text("kind")?.as_str() {
        "local" => TenantSelector::Local {
            realm: CellName::try_from(text("realm")?)?, subject,
            incarnation: uuid::Uuid::parse_str(&text("incarnation")?).map(|id| AccountIncarnation::from_bytes(id.into_bytes()))
                .map_err(|_| invalid(format!("'incarnation' in {field} must be a UUID")))?,
        },
        "oidc" => TenantSelector::Oidc { issuer: text("issuer")?, subject },
        _ => return Err(invalid(format!("{field} requires a local or oidc identity selector"))),
    };
    selector.finish()?;
    Ok(principal)
}

#[cfg(all(test, feature = "servers"))]
mod administration_tests {
    use super::*;
    use rtdb_adapter_server::admin::database::DatabaseAdminAction::{Create, Delete, Fork, Restore, Resume, Suspend};
    use rtdb_cell_records::records::Db;
    use rtdb_domain::tenant::TenantSelector;

    #[test]
    fn administration_grants_distinguish_issuer_realm_and_action() {
        let issuer = |issuer: &str| TenantSelector::Oidc { issuer: issuer.into(), subject: "operator".into() };
        let reassigned = |realm: &str, incarnation| TenantSelector::Local {
            realm: realm.to_owned().try_into().unwrap(), subject: "operator".into(), incarnation: AccountIncarnation::from_bytes([incarnation; 16]),
        };
        let local = |realm: &str| reassigned(realm, 1);
        let Yaml::Sequence(admins) = serde_yaml::from_str("[{kind: oidc, issuer: 'https://one.example', subject: operator}]").unwrap() else { panic!() };
        let Yaml::Sequence(creators) = serde_yaml::from_str("[{kind: local, realm: one, subject: operator, incarnation: 01010101-0101-0101-0101-010101010101}]").unwrap() else { panic!() };
        let authority = database_administrators(Some(admins), Some(creators)).unwrap().unwrap();
        let create = Create { name: "ledger" };
        let delete = Delete { name: "ledger" };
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
        let hash = PasswordHash::bcrypt("fixture").unwrap();
        let policy = |extra: &str| -> Yaml {
            serde_yaml::from_str(&format!(r#"!UserList
users: {{kernel: {{incarnation: 00000000-0000-0000-0000-000000000001, password: !BCrypt '{}'}}}}
rules: [{{method: PASSWORD}}]
grants:
  kernel:
    source: {{access: READ_WRITE, labels: {{all: true}}{extra}}}
    reader: {{access: READ, labels: {{all: true}}}}
    ordinary: {{access: READ_WRITE, labels: {{all: true}}, control: true}}
"#, hash.encoded())).unwrap()
        };
        let realm = rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap();
        let revision = |extra| crate::config::configured_access(Some(policy(extra))).unwrap().policy_digest(&realm).unwrap();
        let node = decode(policy(", erase: true"), &|_| None).unwrap();
        assert_eq!(node.policy_digest(&realm).unwrap(), revision(", erase: true"));
        assert_eq!(revision(""), revision(", erase: false"));
        assert_ne!(revision(""), revision(", erase: true"));
        let auth = rtdb_auth::Authenticator::open(node, rtdb_budget::memory::MemoryBudget::new(1 << 20),
            rtdb_effects::system::monotonic(), None).await.unwrap();
        let local = auth.verify_password("kernel", "fixture").await.unwrap();
        assert!(local.require_erasure("source").is_ok());
        assert!(local.require_erasure("reader").is_err());
        assert!(local.require_erasure("ordinary").is_err());
        let control = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected).with(Right::ReadFootprint);
        assert_eq!(local.rights_on("ordinary"), control, "Control adds the footprint read and nothing else");
    }

    #[test]
    fn a_grant_that_contradicts_itself_or_names_no_account_is_refused_by_its_reason() {
        let list = |rules: &str, subject: &str, grant: &str| decode(serde_yaml::from_str(&format!(
            "!UserList {{users: {{kernel: {{incarnation: 00000000-0000-0000-0000-000000000001, password: !BCrypt x}}}}, rules: [{rules}], grants: {{{subject}: {{db: {grant}}}}}}}"
        )).unwrap(), &|_| None);
        let plain = "{access: READ, labels: {all: true}}";
        assert!(list("{method: PASSWORD, user: kernel}", "kernel", plain).is_ok());
        for (rules, subject, grant, reason) in [
            ("", "kernel", "{access: READ_WRITE, labels: {}, erase: true}", "erase: true requires labels: {all: true}"),
            ("", "kernel", "{access: DENY, labels: {all: true}, erase: true}", "DENY cannot have erase: true"),
            ("", "kernel", "{access: READ, labels: {all: true}, export: true}", "asks for a capability"),
            ("", "kernel", "{access: DENY, labels: {read: [a]}}", "lists labels.read"),
            ("", "kernel", "{access: READ, labels: {write: [a]}}", "lists labels.write"),
            ("", "kernel", "{access: READ, labels: {read: [a]}, control: true}", "Control grant requires"),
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
