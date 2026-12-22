"""Mutation controls for the trust shells (spec/trust.allium): credentials, authorization and identity."""

from pathlib import Path
import tempfile

from gate import ROOT
from shell_gate import RULES, SourceTree, check_shell
from shell_tests.base import ShellCase


class TrustShellTests(ShellCase):
    def test_oidc_validity_mutants(self):
        for law, original, mutants in (
            ("OIDC validates a nonempty audience before discovery",
             'let audience = config.audience.as_ref().filter(|audience| !audience.trim().is_empty()).cloned()\n'
             '            .ok_or_else(|| Anomaly::from_code(crate::errors::OIDC_CONFIGURATION, "OIDC requires an audience"))?;',
             ('let audience = config.audience.unwrap_or_default();',)),
            ("UserInfo must contain the configured audience",
             '_ => false,\n        }\n    }\n\n    fn base_fields',
             ('_ => true,\n        }\n    }\n\n    fn base_fields',)),
            ("refresh verifies the subject and audience before replacing the token",
             'if verified.as_str() != subject {',
             ('',)),
            ("access tokens require a positive finite lifetime",
             'let expires_at = expires_at(body, started_at.tick())?;',
             ('let expires_at = expires_at(body, started_at.tick()).unwrap_or(started_at.tick() + Duration::from_secs(3600));',)),
            ("token expiry includes equality",
             'self.expires_at.saturating_duration_since(self.started_at.tick()), clock)',
             ('self.expires_at.saturating_duration_since(self.started_at.tick()) + Duration::from_secs(5), clock)',)),
            ("token requests anchor the deadline before the exchange",
             'let started_at = HeldSince::now(&self.monotonic);\n        let response = self.post_form(&self.token_endpoint, body, HttpAuth::None).await?;',
             ('let response = self.post_form(&self.token_endpoint, body, HttpAuth::None).await?;\n        let started_at = HeldSince::now(&self.monotonic);',)),
            ("cached tokens are checked on the current monotonic clock",
             'if !token.expired(self.provider.monotonic.as_ref()) {',
             ('if !token.expired(now) {',)),
            ("UserInfo requires a live token before and after the exchange",
             'self.require_live(token)?;\n        Ok(response)',
             ('Ok(response)',)),
            ("OIDC YAML refuses an omitted or empty audience",
             'let audience = fields.required_string("audience")?;',
             ('let audience = fields.nullable_string("audience")?.unwrap_or_default();',)),
        ):
            self.check_rejected_replacements("oidc-validity", law, original, mutants)

    def test_oidc_requests_take_destination_and_tls_only_from_the_issuer_exchange(self):
        for law, original, mutants in (
            ("the issuer exchange fixes the configured anchors for every OIDC request",
             "anchors: config.issuer_anchors.clone(), server_name: None, client_identity: None,",
             ("anchors: config.issuer_anchors.clone(), server_name: Some(\"other\".into()), client_identity: None,",)),
            ("only an admitted issuer endpoint can be requested",
             "destination: endpoint.0.clone(), security: self.security.clone(),",
             ("destination: endpoint.0.clone(), security: TransportSecurity::Plaintext,",)),
            ("discovered endpoints are admitted by the same exchange",
             "            exchange.admit(url)\n",
             ("            Destination::parse_http(url).map(IssuerEndpoint)\n",)),
        ):
            self.check_rejected_replacements("oidc-issuer-exchange", law, original, mutants)
        source = (ROOT / "rust/crates/auth/src/oidc.rs").read_text()
        manifest = RULES / "oidc-issuer-exchange.json"
        for law, inserted in (
            ("an OIDC request built outside the issuer exchange",
             "fn raw(destination: Destination) -> HttpRequest {\n    HttpRequest { destination, security: TransportSecurity::Plaintext, ..todo!() }\n}\n"),
            ("an OIDC exchange that bypasses the issuer exchange",
             "async fn raw(http: &dyn HttpExchange, memory: &Arc<MemoryBudget>, request: HttpRequest) {\n    let _ = JsonResponse::exchange(http, memory, request).await;\n}\n"),
        ):
            with self.subTest(law=law), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                target = root / "rust/crates/auth/src/oidc.rs"
                target.parent.mkdir(parents=True)
                target.write_text(source)
                self.assertEqual(check_shell(SourceTree(root), manifest), [])
                target.write_text(source + inserted)
                self.assertTrue(any(f"forbidden {law}" in failure for failure in check_shell(SourceTree(root), manifest)))

    def test_oidc_active_proof_mutants(self):
        for law, original, mutant in (
            ("discovery binds the configured issuer and supplies the introspection endpoint",
             'if string(&response.body, "issuer").ok() != Some(config.issuer_url.as_str()) {', 'if false {'),
            ("introspection binds an authenticated request to the exact access token",
             '("token", token.access.expose())', '("token", client)'),
            ("introspection binds an authenticated request to the exact access token",
             "HttpAuth::Basic {\n                username:", "HttpAuth::Bearer {\n                username:"),
            ("opaque and signed access tokens both require active issuer client and resource status",
             '|| status.get("active").and_then(Value::as_bool) != Some(true)', ""),
            ("opaque and signed access tokens both require active issuer client and resource status",
             '|| string(status, "client_id").ok() != Some(client)', ""),
            ("opaque and signed access tokens both require active issuer client and resource status",
             '|| string(status, "iss").ok() != Some(self.issuer.as_str())', ""),
            ("opaque and signed access tokens both require active issuer client and resource status",
             "|| !self.audience_matches(status)", ""),
            ("UserInfo and JWT claims agree with the verified status subject",
             '|| string(&claims, "sub").ok() != Some(subject.as_str())', ""),
            ("UserInfo and JWT claims agree with the verified status subject",
             '|| string(&userinfo.body, "sub").ok() != Some(subject.as_str())', ""),
            ("provider proof expiry and age are distinct monotonic limits",
             "Ok(proof_limit.min(expiry).min(age_limit))", "Ok(proof_limit.max(expiry).min(age_limit))"),
            ("provider proof expiry and age are distinct monotonic limits",
             "Ok(proof_limit.min(expiry).min(age_limit))", "Ok(proof_limit.min(expiry))"),
            ("a repeated token cannot renew beyond its existing proof cutoff",
             "if next.access.expose() == token.access.expose() {", "if false {"),
            ("an access JWT is signed by the matching issuer RSA key",
             "decode::<Value>(access_token, &key, &validation)", "decode_unverified::<Value>(access_token)"),
            ("an access JWT is signed by the matching issuer RSA key",
             '|| !matches!(header.typ.as_deref(), Some("at+jwt" | "application/at+jwt"))', ""),
        ):
            self.check_rejected_replacements("oidc-active-proof", law, original, (mutant,))

    def test_probe_cannot_run_maintenance(self):
        self.check_forbidden_replacements(
            "authz-deny-by-default", "probe HTTP has no operator action or account authority",
            '"/healthz/ready" => Probe::Ready,',
            ('"/system/finish-block" => Probe::Ready,', '"/healthz/ready" => self.finish_block().await,'),
        )

    def test_probe_cannot_scrape(self):
        self.check_forbidden_replacements(
            "authz-deny-by-default", "probe HTTP has no metrics route or telemetry reader",
            '"/healthz/ready" => Probe::Ready,',
            ('"/metrics" => Probe::Ready,', '"/healthz/ready" => self.metrics.sample().await,'),
        )

    def test_authz_diagnostic_disclosure_mutants(self):
        for law, original, mutants in (
            ("only a nonempty database tag identifies a database series",
             'self.tags().get("database").map(String::as_str).filter(|name| !name.is_empty())',
             ('self.tags().get("database").map(String::as_str)',
              'self.tags().get("family").map(String::as_str).filter(|name| !name.is_empty())')),
            ("SQL timers gauges and counters exclude series tagged for other session databases",
             "if metric.database_tag().is_some_and(|name| name != context.catalog.default_database.as_str()) {",
             ("if kind == SystemRelationId::MetricsGauges && metric.database_tag().is_some_and(|name| name != context.catalog.default_database.as_str()) {",
              "if false {")),
            ("the node role roster is refused at both catalog binding entries",
             "!matches!(id, SystemRelationId::PgUser | SystemRelationId::PgRoles)",
             ("!matches!(id, SystemRelationId::PgRoles)", "true")),
            ("the compatibility membership relation has fixed empty rows",
             "| SystemRelationId::PgAuthMembers => {}",
             ("| SystemRelationId::PgAuthMembers => expose_membership_rows()",)),
            ("all SQL syntax paths refuse role edits before passing on a parsed batch",
             "reject_role_edits(&parsed.statement)?;",
             ("",)),
            ("all SQL syntax paths refuse role edits before passing on a parsed batch",
             "ast::Statement::Explain(explain) => reject_role_edits(&explain.statement),",
             ("ast::Statement::Explain(_) => Ok(()),",)),
        ):
            self.check_rejected_replacements("authz-deny-by-default", law, original, mutants)

    def test_role_catalog_two_world_mutants(self):
        for law, original, mutant in (
            ("the role catalog worlds differ by configuration of exactly the unrelated account",
             "assert!(users.remove(TENANT_B).is_some());", ""),
            ("the role catalog worlds differ by configuration of exactly the unrelated account",
             "assert!(grants.remove(TENANT_B).is_some());", ""),
            ("the account-only catalog test compares complete definite role roster refusals",
             "for subject in [CATALOG_READER, TENANT_B]", "for subject in [TENANT_B]"),
            ("the account-only catalog test compares complete definite role roster refusals",
             "assert!(!wire::tags(&response).contains(&b'C'));", ""),
            ("the account-only catalog test compares complete definite role roster refusals",
             "World::start(Difference::OtherAccount, present).await;", "World::start(Difference::OtherAccount, false).await;"),
        ):
            self.check_rejected_replacements("authz-deny-by-default", law, original, (mutant,))

    def test_authz_deny_by_default_mutants(self):
        for law, original, mutants in (
            ("omitted login rules match no user-list or OIDC account",
             "values.unwrap_or_default().into_iter().map(|value|",
             ("values.unwrap_or_else(|| vec![implicit_trust()]).into_iter().map(|value|",)),
            ("missing account grants confer no database right and a named grant wins",
             "overrides.remove(\"*\").unwrap_or_else(|| PolicyGrant::scoped(RightSet::NONE, LabelScope::default()))",
             ("overrides.remove(\"*\").unwrap_or_else(|| PolicyGrant::rights(RightSet::ALL))",)),
            ("an absent or empty root password disables authentication",
             "None => AuthConfig::Disabled,",
             ("None => AuthConfig::InsecureLocalRoot,",)),
            ("passwordless root requires explicit opt-in and excludes a password",
             'fields.boolean("insecureLocal")?.unwrap_or(false)',
             ('fields.boolean("insecureLocal")?.unwrap_or(true)',)),
            ("passwordless root matches only a known loopback transport peer",
             ".filter(|address| address.to_canonical().is_loopback())",
             (".filter(|_| true)",)),
            ("disabled authentication refuses startup with any client service",
             "&& (pgwire.is_some() || grpc.is_some())",
             ("&& (pgwire.is_some() && grpc.is_some())",)),
            ("a passwordless listener requires a literal loopback address",
             "!address.is_some_and(|address| address.to_canonical().is_loopback())",
             ("address.is_some_and(|address| !address.to_canonical().is_loopback())",)),
            ("node and follower relays validate client authentication and loopback addresses",
             "sections.configuration.require_bound_local_root_loopback(Some(sections.client))?;",
             ("",)),
            ("the local listener checks each actual pgwire and gRPC bind",
             "config.require_bound_local_root_loopback(bound.as_tcp())?;",
             ("",)),
            ("listeners validate authentication and log the explicit insecure root mode",
             '::tracing::warn!("INSECURE LOCAL AUTHENTICATION ENABLED: loopback clients can log in as rtdb without a password");',
             ("",)),
            ("a whole operation checks rights before requiring unrestricted scope",
             "require_unrestricted_read(&self.authorize_scoped(database, right)?)",
             ("self.authorize_scoped(database, right).map(|_| ())", "require_unrestricted_read(&self.reader_scope(database))")),
            ("only unrestricted scope bypasses the typed row visibility refusal",
             "if *scope == ReaderScope::Unrestricted {",
             ("if *scope != ReaderScope::scoped(Default::default()) {",)),
            ("only unrestricted scope bypasses the typed row visibility refusal",
             '.with_context("feature", ROW_VISIBILITY.into())',
             ("",)),
            ("row visibility is an Unsupported anomaly",
             '"rtdb.auth/restricted-read-projection",\n    Kind::Unsupported(UnsupportedKind::Unsupported),',
             ('"rtdb.auth/restricted-read-projection",\n    Kind::Forbidden(ForbiddenKind::PermissionDenied),',)),
            ("Read without ReadProtected is public only even with all labels",
             "if !rights.contains(Right::ReadProtected) {",
             ("if !rights.contains(Right::Read) {",)),
            ("exact replicas use the admitted scoped right",
             "principal.authorize_scoped(&target.database, Right::Read)",
             ("principal.authorize_whole(&target.database, Right::Read).map(|()| ReaderScope::Unrestricted)",)),
            ("session admission uses the scoped right and preserves receipt projection",
             "principal.authorize_scoped(database.name(), right)",
             ("principal.authorize_whole(database.name(), right).map(|()| ReaderScope::Unrestricted)",)),
            ("owner feed interests project under their admitted scoped right",
             "let scope = self.check_interest(&principal).await?;",
             ("let scope = rtdb_value::labels::ReaderScope::Unrestricted;",)),
            ("sealed reads admit a configured scope and apply it to interests",
             "decoded.interests.admit(scope.clone())",
             ("decoded.interests.admit(ReaderScope::Unrestricted)",)),
            ("native wire preselection permits scoped admission to enforce labels",
             "principal.authorize_scoped(name, right).map(|_| ())",
             ("principal.authorize_whole(name, right)",)),
            ("missing and hidden attachment facts both deny any tenant member",
             "Self::Closed => false,\n            Self::Restricted { realm, identities, .. } => principal.is_some_and",
             ("Self::Closed => true,\n            Self::Restricted { realm, identities, .. } => principal.is_some_and",)),
            ("birth lookup resolves an explicit grant before the missing tenant policy",
             "let mut access = named.birth_access.clone();",
             ("let mut access = None;",)),
            ("hidden head bindings and missing birth records are refused before route lookup",
             "if access.is_hidden() || !admits(&access) {",
             ("if access.is_hidden() {", "if !admits(&access) {")),
            ("sealed reads check the same birth grant before observing terminal evidence",
             "head_evidence::admitted_birth(&records, &self.cell, db, |access| access.admits(user), may_read).await?",
             ("head_evidence::admitted_birth(&records, &self.cell, db, |_| true, may_read).await?",)),
            ("absent and unauthorized pool database names share one Gone refusal",
             "if !access.admits(user) {\n            return Err(unknown());",
             ('if !access.admits(user) {\n            return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), "Access denied"));',)),
            ("create binds the retry owner and records the admitted typed audience",
             "access: TenantAccess::restricted(audience.clone(), ceilings.clone()),",
             ("access: TenantAccess::Hidden,",)),
            ("genesis requires one creator and dispatches its checked grant",
             "access: access.clone(),",
             ("access: TenantAccess::Hidden,",)),
            ("a genesis retry verifies the permanent birth grant before completing",
             ".is_some_and(|birth| GenesisDatabase::matches_birth(name, &access, *statement, &birth.value))",
             (".is_some()",)),
            ("a genesis retry verifies the permanent birth grant before completing",
             "&& birth.birth_access.as_ref() == Some(access)",
             ("",)),
            ("a genesis retry verifies the permanent birth grant before completing",
             "&& birth.statement == Some(statement)",
             ("",)),
            ("a birth record that stands must carry the same grant and statement",
             "|| bound.birth.statement != named.statement",
             ("",)),
            ("plain and genesis create record a creator grant before publishing the name",
             "birth_access: Some(access),",
             ("birth_access: None,",)),
            ("plain and genesis create record a creator grant before publishing the name",
             "GenesisDatabase::matches_birth(&name, access, statement, &bound)",
             ("",)),
            ("a birth grant cannot be rewritten",
             "self.name_bindings().create(&key, &record).await",
             ("self.name_bindings().cas(&key, None, &record).await",)),
            ("a birth grant cannot be rewritten",
             "WriteDiscipline::CreateThenDelete, \"name-binding\"",
             ("WriteDiscipline::CasThenDelete, \"name-binding\"",)),
            ("the attachment keeps its resolved birth fact as an immutable value",
             "    access: AttachmentAccess,",
             ("    access: parking_lot::RwLock<AttachmentAccess>,",)),
            ("Data binding takes the capability target from the exact attachment",
             "Some(capability.authorize_database(pool, attachment.database_id(), birth_key, attachment.explicit_ceilings(),",
             ("Some(capability.authorize_database(capability.pool().as_str(), attachment.database_id(), birth_key, attachment.explicit_ceilings(),",)),
            ("database capability admission requires its verifying pool, exact birth and all rights",
             "let target = AccessTarget::Database { id, birth_key, labels };",
             ("let target = AccessTarget::Pool;",)),
            ("database capability admission requires its verifying pool, exact birth and all rights",
             "capability.coverage().admits(target), rights.bits(), needed.bits(),",
             ("capability.coverage().admits(target), rights.bits(), 0,",)),
            ("an interest proves exact capability coverage and passes the tenant check before obtaining reader scope",
             "call.interest_scope().await?;",
             ("",)),
            ("installation creation carries the receipt owner and the authenticated tenant member",
             "lifecycle.create_installation(request, &actor)",
             ("lifecycle.create_installation(request, &name_only_selector)",)),
            ("Cell lifecycle derives the creator from the same proved tenant member used by reads",
             "let creator = principal.stable_actor(capability.cell())?;",
             ("let creator = rtdb_domain::tenant::TenantSelector::from_member(capability.cell(), TenantMember::Local(principal.user_id()?))?;",
              "let creator = rtdb_domain::tenant::TenantSelector::from_member(capability.cell(), principal.tenant_member()?)?;",
              "let creator = principal.stable_actor(&self.cell)?;")),
            ("installation creation carries the receipt owner and the authenticated tenant member",
             "let actor = principal.stable_actor(&realm).ok_or_else(deny)?;",
             ("let actor = TenantSelector::from_member(&realm, principal.tenant_member().ok_or_else(deny)?).ok_or_else(deny)?;",
              "let actor = principal.stable_actor(&default_realm).ok_or_else(deny)?;")),
            ("restricted audiences match the same tenant selector that publication derives",
             "TenantSelector::from_member(realm, member).is_some_and(|selector| self.0.contains(&selector))",
             ("TenantSelector::from_member(realm, member).is_some()",)),
            ("logical pool placement records the audience before publishing the name",
             "birth_access: Some(rtdb_database::attached::TenantAccess::restricted(request.audience.clone(), request.ceilings.clone())),",
             ("birth_access: None,",)),
            ("create retry identity binds the typed audience",
             "json(&mut h, census)?;\n                json(&mut h, audience)?;",
             ("json(&mut h, census)?;",)),
            ("the node cell heads receive the cell registers without a node fallback",
             "let registers = DueStore::new(store.clone());",
             ("let registers = DueStore::in_memory();",)),
            ("the follower cell heads receive the cell registers without a node fallback",
             "let registers = DueStore::new(store.clone());",
             ("let registers = DueStore::in_memory();",)),
            ("key-only tenant identity comes from the admitted capability",
             "capability.tenant_member_key().map(|key_digest| TenantMember::CapabilityKey {",
             ("Some(capability.subject_key()).map(|key_digest| TenantMember::CapabilityKey {",)),
            ("creator membership stays pinned to the first verified delegator",
             "Ok((member, link))",
             ("Ok((link.delegate.digest(), link))",)),
            ("first attach bounds the admitted audience by the source and persists it in the first publication",
             "if !source.access.contains_audience(audience) {",
             ("if false {",)),
        ):
            occurrences = 2 if law == "the local listener checks each actual pgwire and gRPC bind" else 1
            self.check_rejected_replacements("authz-deny-by-default", law, original, mutants, occurrences=occurrences)
        self.check_forbidden_replacements(
            "authz-deny-by-default", "the retired global attachment policy is absent from configuration",
            'let auth = fields.take("authn")',
            ('let open = fields.boolean("openUnprovisionedAttachments")?; let auth = fields.take("authn")',),
        )

    def test_embedded_admission_mutants(self):
        self.check_forbidden_replacements(
            "authz-deny-by-default", "the former unchecked embedded username mode stays retired",
            "        2 | 3 => {",
            ('        1 => authenticator.authenticate_trusted(user),\n        2 | 3 => {',),
        )
        for law, original, mutant in (
            ("embedded authentication has only the configured owner or credential exchange",
             "authenticator.authenticate_default_trust()",
             "authenticator.authenticate_trusted(unsafe { text(user, user_length)? })"),
            ("the embedding's fixed owner cannot produce a proved account",
             "AccountProof::Named | AccountProof::EmbeddedOwner, .. }",
             "AccountProof::Named, .. }"),
            ("FFI database mismatches use the session's database admission refusal",
             "else { Err(rtdb_session::catalog_not_admitted()) }",
             'else { Err(invalid(format!("This region serves {}, not {name}", self.name))) }'),
        ):
            self.check_rejected_replacements("authz-deny-by-default", law, original, (mutant,))

    def test_explicit_erasure_mutants(self):
        for law, original, mutant in (
            ("erasure occupies ordinal nine outside the aggregate rights",
             "pub const ALL: Self = Self(0x7f);", "pub const ALL: Self = Self(0x27f);"),
            ("erasure uses its own assignment bit outside the default ceiling",
             ".with(Right::ReadFootprint).with(Right::ReadProtected).with(Right::Span).with(Right::RetirePool);",
             ".with(Right::ReadFootprint).with(Right::ReadProtected).with(Right::Span).with(Right::RetirePool).with(Right::Erase);"),
            ("assigned database erasure needs both explicit right and access",
             "if self.contains(Self::ERASE) {", "if self.contains(Self::WRITE) {"),
            ("erasure requires a proved actor and whole-target label coverage",
             "&& self.labels_on(database) == &LabelCoverage::All {", "{"),
            ("erase status and floor raising select different authorities and seats",
             "access: WriterAccess::Scoped(Right::Write), purpose: WriterPurpose::Serving,",
             "access: WriterAccess::Scoped(Right::Write), purpose: WriterPurpose::Erasure,"),
            ("public staging and publication reject erasing branches before storage dispatch",
             "if terminal.as_ref().is_some_and(Part::carries_erasure) {", "if false {"),
            ("native ordering rechecks erasure and other writes on the bound attachment",
             "if request.uses_other_writes() {", "if false {"),
            ("SQL and document erasure recheck before opening a staged write",
             "self.service.admit_staged_erasure(self.database(), &operation, &self.cancellation).await", "Ok(())"),
            ("SQL and document erasure recheck for fresh submission",
             "TxOp::EraseDocs { .. } => true,", "TxOp::EraseDocs { .. } => false,"),
            ("SQL and document erasure recheck for fresh submission",
             "self.admit_erasure(database, principal, placement, cancellation).await?;", ""),
            ("staging checks the operation against the attached principal",
             "self.node.admit_erasure(database, &self.identity, Some(&self.placement()), cancellation).await?;", ""),
            ("raw and prepared erasure share the syntax predicate",
             "matches!(&self.statement, ast::Statement::Erase(_))", "false"),
            ("prepared erasure evidence stays with the original SQL",
             "let erases = parsed.uses_erasure();", "let erases = false;"),
            ("prepared erasure evidence stays with the original SQL",
             "writes: TxOp::sql(self.data.source.clone(), arguments),", "writes: TxOp::sql(other, arguments),"),
            ("a mixed batch inspects all operations and a prepared batch preserves every erase",
             "ErasureCheck::Parsed(a || b)", "ErasureCheck::Parsed(b)"),
            ("a mixed batch inspects all operations and a prepared batch preserves every erase",
             "erasure: next.erasure", "erasure: self.erasure"),
            ("a mixed batch inspects all operations and a prepared batch preserves every erase",
             "_ => ErasureCheck::Inspect,", "_ => ErasureCheck::Parsed(false),"),
            ("the assignment root admits only Erase and Export beyond its ceiling, as birth-gated rights",
             "pub const BIRTH_GATED: RightSet = RightSet::only(Right::Erase).with(Right::Export);",
             "pub const BIRTH_GATED: RightSet = RightSet::only(Right::Erase).with(Right::Export).with(Right::RetirePool);"),
            ("the assignment root admits only Erase and Export beyond its ceiling, as birth-gated rights",
             "let rights = if assigned { ceiling.rights.union(BIRTH_GATED) } else { ceiling.rights };",
             "let rights = ceiling.rights.union(BIRTH_GATED);"),
            ("a birth-gated right applies only where the exact birth names the chain's stable key",
             "crate::rights::Right::Erase => !extended.erase,", "crate::rights::Right::Erase => false,"),
            ("rights named without a birth never include a birth-gated right",
             "self.rights_at_birth(&rtdb_domain::tenant::ExplicitCeilings::NONE)", "self.held_rights()"),
            ("database authorization takes the exact birth's explicit ceilings",
             "let rights = capability.rights_at_birth(ceilings);", "let rights = capability.held_rights();"),
            ("an inherited Attach never widens its source's explicit ceilings",
             "if !inherited.covers(declared) {", "if false {"),
            ("Control admits only extensions naming members of the final audience",
             "request.ceilings.require_within(&request.audience)?;", ""),
        ):
            self.check_rejected_replacements("authz-erasure", law, original, (mutant,))

    def test_signed_pool_ceiling_mutants(self):
        for law, original, mutant in (
            ("every signed link intersects its parent's pool ceiling",
             "|| !parent.pool_ceiling.contains(&link.pool_ceiling)", ""),
            ("every signed link intersects its parent's pool ceiling",
             "|| !parent.pool_ceiling.contains(&leaf.pool_ceiling)", ""),
            ("the presented pool must belong to both the root and the final leaf",
             "verified.0.pool_ceiling.admits(roots.pool()).then_some(verified).ok_or_else(invalid_capability)",
             "Ok(verified)"),
            ("a pool signer issues a leaf fixed to its one logical pool",
             "pool_ceiling: PoolCeiling::only(pool.clone()),", "pool_ceiling: PoolCeiling::CellWide,"),
            ("the signed root ceiling requires version one and canonical nonempty pool sets",
             "pools.last().is_some_and(|prior| prior >= &pool)", "pools.last().is_some_and(|prior| prior > &pool)"),
            ("owner feeds require the signed Home pool and exact admission in the serving owner pool",
             "authorize_database(owner_pool, self.database().0, &birth_key,\n            &rtdb_domain::tenant::ExplicitCeilings::NONE,",
             "authorize_database(capability.pool().as_str(), self.database().0, &birth_key,\n            &rtdb_domain::tenant::ExplicitCeilings::NONE,"),
            ("route and departure lookups require the resolved pool in the signed ceiling",
             "if !capability.leaf().pool_ceiling.admits(&destination) {", "if false {"),
        ):
            self.check_rejected_replacements("authz-signed-pools", law, original, (mutant,))

    def test_reaction_authority_mutants(self):
        for law, original, mutant in (
            ("reaction authority is bound to the exact authenticated event and birth",
             "let realm_matches = provenance.require_realm(&requested.cell).is_ok();", "let realm_matches = true;"),
            ("reaction authority is bound to the exact authenticated event and birth",
             "requested.birth_key.as_slice() == event_birth.key", "true"),
            ("reaction advancement uses one authority stream and incarnation",
             "current.incarnation() == admitted.incarnation() && ", ""),
            ("the recorded actor, grant and withdrawal all reach the compiled reaction decision",
             "actor_revoked, grant_revoked, grant_withdrawn)", "actor_revoked, false, grant_withdrawn)"),
            ("the recorded actor, grant and withdrawal all reach the compiled reaction decision",
             "actor_revoked, grant_revoked, grant_withdrawn)", "actor_revoked, grant_revoked, false)"),
            ("only the recorded policy preimage withdraws a configured or development grant",
             "let policy = observation.policy.ok_or_else(super::invalid_grant)?;\n            !policy.covers_write(&actor, labels)",
             "observation.policy.is_some_and(|policy| !policy.covers_write(&actor, labels))"),
            ("only the recorded policy preimage withdraws a configured or development grant",
             "PermitOrigin::Capability { .. } => false,", "PermitOrigin::Capability { .. } => observation.policy.is_some(),"),
            ("each decision class keeps its answer: revoked and lagging are classes, anomalous is an error",
             "decision::ReactionDecision::Lagging => Ok(ReactionAuthority::Lagging),",
             "decision::ReactionDecision::Lagging => Ok(ReactionAuthority::Revoked),"),
            ("each decision class keeps its answer: revoked and lagging are classes, anomalous is an error",
             "decision::ReactionDecision::Anomalous => Err(super::invalid_grant()),",
             "decision::ReactionDecision::Anomalous => Ok(ReactionAuthority::Lagging),"),
        ):
            self.check_rejected_replacements("authz-reaction-authority", law, original, (mutant,))
        for law, original, mutant in (
            ("only the recorded policy preimage decides configured write coverage",
             "if config.policy_digest(&realm)? != *recorded {", "if false {"),
            ("configured write coverage needs Write and every written label",
             "grant.rights.contains(Right::Write) && match", "true && match"),
            ("configured write coverage needs Write and every written label",
             "labels.iter().all(|label| scope.write.contains(label))", "!scope.write.is_empty()"),
        ):
            self.check_rejected_replacements("authz-reaction-authority", law, original, (mutant,))
        self.check_forbidden_replacements(
            "authz-reaction-authority", "reaction authorization reads no client tag",
            "provenance: &PermitProvenance,", ("provenance: &PermitProvenance, client_tag: &ClientAdmissionTag,",),
        )

    def test_firing_gate_rule_mutants(self):
        for law, original, mutant in (
            ("L5 one observation decides every recorded source of a gated decision",
             "Observed::Decided { observation, classes } if classes.len() == recorded.len() => (observation, classes),",
             "Observed::Decided { observation, classes } => (observation, classes),"),
            ("L3 a busy custody read withholds before any observation",
             "return Ok(GateVerdict::Withhold(authority.withheld()));", "{}"),
            ("L15 masked and absent sources retire and owner orders are live, decided by data",
             "SourceEvidence::Masked | SourceEvidence::Absent => SourceClass::Retire,",
             "SourceEvidence::Masked | SourceEvidence::Absent => SourceClass::Withhold,"),
            ("L15 masked and absent sources retire and owner orders are live, decided by data",
             "SourceEvidence::Owner(_) => SourceClass::Live,", "SourceEvidence::Owner(_) => SourceClass::Retire,"),
            ("L3 withhold dominates retire and only an all-live prefix judges the arm",
             "Ok(if withheld {", "Ok(if withheld && retired.is_empty() {"),
            ("L2 the retirement set is exactly the retire-class sources",
             "SourceClass::Live => {}", "SourceClass::Live => retired.push(source.clone()),"),
            ("drift answers the definite drift refusal and retires nothing",
             "Observed::Drift(refusal) => return Ok(GateVerdict::Drift(refusal)),",
             "Observed::Drift(_) => return Ok(GateVerdict::Withhold(authority.withheld())),"),
            ("a retained frameless sources-retired receipt replays as its recorded re-evaluate refusal",
             "if receipt.adapter.is_none() && !receipt.sources_retired() {",
             "if receipt.adapter.is_none() {"),
            ("a retained frameless sources-retired receipt replays as its recorded re-evaluate refusal",
             "Ok(Some(original)) => Ok(original.into_replay()),",
             "Ok(Some(_)) => Err(invalid_record()),"),
            ("the projection is decided from the receipt alone",
             "retirement(error).then(|| Refusal::Reaction(Box::new(error.clone())))",
             "Some(Refusal::Reaction(Box::new(error.clone())))"),
            ("only a frameless refusal can invoke the answer projection",
             "match (&self.adapter, &self.outcome) {\n            (None, Outcome::Refused { error })",
             "match (&self.adapter, &self.outcome) {\n            (_, Outcome::Refused { error })"),
            ("every TxStatus answer projects a sources-retired refusal",
             "self.writes.tx_status(key).await.map(Receipt::into_answer)", "self.writes.tx_status(key).await"),
            ("every TxStatus answer projects a sources-retired refusal",
             "self.writes.tx_status_scoped(key, labels, receipt_namespace).await.map(Receipt::into_answer)",
             "self.writes.tx_status_scoped(key, labels, receipt_namespace).await"),
            ("all writer routes project the same decision at the answer boundary",
             "}.map(Receipt::into_answer)", "}"),
            ("the original birth directory projects the same held answer",
             "OriginalReceipt::Recorded(receipt.into_answer())", "OriginalReceipt::Recorded(receipt)"),
            ("the fresh answer and an exact retry project a sources-retired refusal",
             "let receipt = receipt.into_answer();", "let receipt = receipt;"),
            ("the fresh answer and an exact retry project a sources-retired refusal",
             "reservation_guard: receipt.reservation_guard,", "reservation_guard: None,"),
        ):
            self.check_rejected_replacements("authz-firing-gate", law, original, (mutant,))

    def test_firing_gate_call_site_mutants(self):
        for law, original, mutant in (
            ("the retirement refusal is the recorded re-evaluate conflict",
             "rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ReactionSourcesRetired).code()",
             "rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict).code()"),
            ("L14 the gate runs after the exact-retry dedupe and before any arm is judged",
             "        let gated = self.gate_firing(request).await?;\n        if let super::firing_sources::Gated::Refuse",
             "        let gated = super::firing_sources::Gated::Judge;\n        if let super::firing_sources::Gated::Refuse"),
            ("a gated refusal is decided as the recorded refusal with no arm judged",
             ".with_answer_replays(&answer_replays).with_firing_refusal(firing);\n            return Box::pin(self.decide_validates_only(",
             ".with_answer_replays(&answer_replays);\n            return Box::pin(self.decide_validates_only("),
            ("a gated refusal is decided as the recorded refusal with no arm judged",
             ".with_answer_replays(&answer_replays).with_firing_refusal(firing);\n        let seat",
             ".with_answer_replays(&answer_replays);\n        let seat"),
            ("a lost-key re-decision dedupes and gates again",
             "let regated = self.gate_firing(request).await?;", "let regated = super::firing_sources::Gated::Judge;"),
            ("L13 the structural lane check refuses a stale arm before the gate",
             "let gated = index.gated_reaction_lane(roots, mutation.reaction, &mutation.place, *principal, at, mutation.commit).await?;",
             "let gated = index.open_reaction_lane_unguarded(roots, mutation.reaction, &mutation.place, at).await?;"),
            ("a writer without the cell's authority fails closed",
             "let authority = self.options.firing_authority.clone().ok_or_else(authority_unavailable)?;",
             "let authority = self.options.firing_authority.clone().unwrap_or_else(|| Arc::new(Answering(SourceClass::Live)));"),
            ("L6 the sealed prefix skips retired sources", "if gated.lane.is_retired(cursor) { continue; }", ""),
            ("L15 a masked source is decided from its mask fact before its admission",
             "return Ok(SourceEvidence::Masked);\n        }\n        if let Some(order)", "return Ok(SourceEvidence::Absent);\n        }\n        if let Some(order)"),
            ("L15 a member checks each matching transaction for masked events before authority",
             "return Ok(SourceEvidence::Masked);\n                        }", "return Ok(SourceEvidence::Owner(order));\n                        }"),
            ("a writer key names the slot whose mask is looked up, or the source is refused",
             "writer_change_ordinal(table, &event.iid, &event.writer_receipt).map(Some).ok_or_else(invalid_posting)",
             "Ok(writer_change_ordinal(table, &event.iid, &event.writer_receipt))"),
            ("L15 a family erase resolution is an owner order recognised from its record, not as a sweep",
             "if tx.is_family_erase_resolution() { return Ok(Some(OwnerOrder::FamilyEraseResolution)); }", ""),
            ("a non-keyed source retires nothing",
             "let (Some(_), Some(hash)) = (keyed.get(&source.edit), source.hash) else { continue; };",
             "let hash = source.hash.unwrap_or_default();"),
            ("a clock refusal leaves the sources and retry slot untouched",
             "time.retirement(view.cut, position, floor, census_moment)", "time.retirement(view.cut, position, floor, None)"),
            ("a clock refusal leaves the sources and retry slot untouched",
             "Err(refusal) => return Ok(Decision::Answer(answer(\n            &request.key, view.cut, Evidence::Unrecorded(Refusal::from(refusal)),",
             "Err(refusal) => return Ok(Decision::Answer(answer(\n            &request.key, view.cut, Evidence::Unrecorded(Refusal::Unauthorized),"),
            ("a clock refusal leaves the sources and retry slot untouched",
             "key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, replayed: false,",
             "key: request.key.clone(), basis: cut.basis, system_time: now, replayed: false,"),
            ("the gate's refusal is a frameless entry with no metadata and no effect",
             "reaction_retirements: firing.retirements.clone()", "reaction_retirements: None"),
            ("L6 a retired source never wakes its lane",
             "|at, receipt| lane.is_retired(WriterChangeCursor::event(at, receipt)))", "|_, _| false)"),
            ("L6 a retired source never returns on its lane's feed",
             "if lane.is_retired(WriterChangeCursor::event(at, row.writer_receipt)) { continue; }", ""),
            ("L16 every consume passes member progress in its own commit",
             "(Some((_, through)), Some(stored)) => Some(stored.consume(through)),",
             "(Some((_, through)), Some(stored)) => Some(stored),"),
            ("L16 a fresh slot starts member progress at the commit that created it",
             "Some(MemberProgress::fresh(reactions.version())),", "None,"),
            ("L16 a restore takes member progress from the selected reaction cut",
             "self.edit_member_progress_rewind(roots, historical, edits).await?;", ""),
        ):
            self.check_rejected_replacements("authz-firing-gate", law, original, (mutant,))

    def test_cell_firing_authority_mutants(self):
        for law, original, mutant in (
            ("every serving node's writers decide through the cell's firing authority",
             "ports.firing_authority = Some(firing);", "drop(firing);"),
            ("G4 an observation behind the Submit's own admission withholds",
             "if !covers(current, self.open(target.submit_admission)?.provenance.position()) {", "if false {"),
            ("G4 an observation covers only the same authority at or after the admission",
             "&& current.version() >= admitted.version()", "|| current.version() >= admitted.version()"),
            ("C1 only the recorded revision's verified preimage decides configured withdrawal, and drift is definite",
             "Err(drift) if drift.code == rtdb_trust::errors::CONFIGURATION_DRIFT => return Ok(Observed::Drift(drift)),",
             "Err(drift) if drift.code == rtdb_trust::errors::CONFIGURATION_DRIFT => return Ok(Observed::Withhold),"),
            ("each authority class keeps its gate class",
             "ReactionAuthority::Lagging => SourceClass::Withhold,", "ReactionAuthority::Lagging => SourceClass::Retire,"),
            ("each authority class keeps its gate class",
             "ReactionAuthority::Revoked => SourceClass::Retire,", "ReactionAuthority::Revoked => SourceClass::Live,"),
        ):
            self.check_rejected_replacements("authz-firing-gate", law, original, (mutant,))

    def test_cell_less_serving_is_test_only_mutants(self):
        for law, original, mutant in (
            ("the cell-less authenticator opens only in tests",
             '    #[cfg(any(test, feature = "test-support"))]\n    pub async fn open(', "    pub async fn open("),
            ("a production serving node outside any cell is refused",
             'None => Err(Anomaly::from_code(crate::errors::CELL_TRUST, "A serving node is placed in a cell")),',
             "None => Authenticator::open(config.auth.clone(), Arc::clone(&memory), Arc::clone(effects.monotonic()), oidc).await,"),
            ("the cell-less hosted opener is test-only",
             '    #[cfg(any(test, feature = "test-support"))]\n    pub async fn open_hosted_application(',
             "    pub async fn open_hosted_application("),
        ):
            self.check_rejected_replacements("authz-configured-construction", law, original, (mutant,))

    def test_configured_construction_mutants(self):
        self.check_forbidden_replacements(
            "authz-configured-construction", "raw configured proof constructor remains retired",
            "impl Principal {\n",
            ("impl Principal {\n    pub fn configured(account: AccountIdentity, policy: AccessPolicy) {}\n",),
        )
        for law, original, mutant in (
            ("configured account admission consumes the proved account",
             "pub fn configured(&self, account: ProvedAccount)", "pub fn configured(&self, account: AccountIdentity)"),
            ("configured Named admission preserves the proof class",
             "AccountIdentity::Local { name, incarnation }, AccountProof::Named, None",
             "AccountIdentity::Local { name, incarnation }, AccountProof::Proved, None"),
            ("the configured host fixture uses the verifier",
             'auth.verify_password(user, "fixture-password").await.unwrap()', 'auth.authenticate_trusted(user).unwrap()'),
        ):
            self.check_rejected_replacements("authz-configured-construction", law, original, (mutant,))

    def test_named_tenant_admission_positive_control_mutants(self):
        law = "the tenant proof regression controls for the same name and Trust rule on an open attachment"
        for original, mutant in (
            ("wire::Client::startup(&listener, TENANT_B, MAIN, None, None)",
             "wire::Client::startup(&listener, CATALOG_READER, MAIN, None, None)"),
            ('assert_eq!(wire::error_fields(&refusal).0, "42501");', 'assert!(!refusal.is_empty());'),
        ):
            self.check_rejected_replacements("authz-configured-construction", law, original, (mutant,))

    def test_copy_export_authority_mutants(self):
        for law, original, mutant in (
            ("Export is explicit and aggregate rights exclude it", "pub const ALL: Self = Self(0x7f);", "pub const ALL: Self = Self(0x47f);"),
            ("Copy export checks every required assignment bit", "self.contains(Self::READ.union(Self::SHAPE).union(Self::RECOVER).union(Self::EXPORT))",
             "self.contains(Self::READ.union(Self::SHAPE).union(Self::RECOVER))"),
            ("Export requires unrestricted raw scope and signed access", " || self.label_coverage() != &LabelCoverage::All", ""),
            ("Export requires unrestricted raw scope and signed access", "!self.access().is_some_and(Access::admits_copy_export) || ", ""),
            ("Export uses exact birth admission and both full-read rights", "RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Export);",
             "RightSet::only(Right::Read).with(Right::Export);"),
            ("Export uses exact birth admission and both full-read rights", "authorization::authorize(current, pool, id, birth_key, ceilings, needed)",
             "authorization::authorize(current, pool, id, &[0], ceilings, needed)"),
        ):
            self.check_rejected_replacements("authz-copy-export-authority", law, original, (mutant,))

    def test_copy_export_actor_custody_mutants(self):
        for law, original, mutant in (
            ("the export permit binds a realm-checked actor and the verified member key",
             "actor.member_in(&database.cell).ok_or_else(invalid_grant)?", "unqualified_member(&actor)"),
            ("the export permit binds a realm-checked actor and the verified member key",
             "if key_digest != verified_member", "if false"),
            ("recorded provenance consumes the same actor and root position",
             "if position.version() != database.positions.cell {", "if false {"),
            ("recorded provenance consumes the same actor and root position",
             "PermitOrigin::Capability { actor, member: database.chain_digest }",
             "PermitOrigin::Capability { actor: substituted_actor, member: database.chain_digest }"),
            ("the publication opens provenance from the sealed source permit",
             "permit.record_copy_export()", "permit.record_copy_export_as(proof.actor.clone())"),
            ("recorded provenance consumes the same actor and root position",
             "let position = database.position.ok_or_else(invalid_grant)?;", "let position = database.position.unwrap_or(fallback);"),
            ("the recorded position is the cell's grant-root stream in the active incarnation",
             " || *provenance.position().incarnation() != incarnation.into_bytes()", ""),
        ):
            self.check_rejected_replacements("authz-copy-export-actor", law, original, (mutant,))

    def test_receipt_namespace_encoding_mutants(self):
        for law, original, mutant in (
            ("every owner gives its names and its key to the encoder of its kind",
             "issuer: issuer.as_bytes(), subject", "issuer: subject.as_bytes(), subject"),
            ("a receipt key comes from the retry key's own derivation",
             'submit\\0", principal)', 'submit\\0", &[0; 32])'),
            ("a request digest hashes the whole encoded request under its domain",
             "domain_hash::of(domain, ", "domain_hash::of(SUBMIT, "),
        ):
            self.check_rejected_replacements("receipt-namespace-encoding", law, original, (mutant,))

    def test_birth_audience_mutants(self):
        for law, original, mutant in (
            ("every identity gives its names to the encoder of its kind",
             "issuer: issuer.as_bytes(), subject", "issuer: subject.as_bytes(), subject"),
            ("an audience digest hashes every identity and every ceiling",
             "erase: ceiling.rights.erase, export: ceiling.rights.export", "erase: ceiling.rights.erase, export: false"),
            ("the terms over an audience hold its digest",
             "audience: audience.digest() }", "audience: Audience::Open.digest() }"),
            ("a birth record signs the access it stores, or the digest a prepared fork was sent",
             "None => statement.over(TenantAccess::stored(self.birth_access.as_ref())),",
             "None => statement.over(TenantAccess::stored(None)),"),
            ("a stored access names its own audience",
             "Self::Hidden => Audience::Closed,", "Self::Hidden => Audience::Open,"),
            ("a birth signs the terms of the record that is written",
             "self.heads.birth(db, plan, named.terms(db)?, admission)", "self.heads.birth(db, plan, terms, admission)"),
            ("a regional replacement signs the access its record keeps",
             "self.statement.over(TenantAccess::stored(self.access.as_ref()))", "self.statement.over(TenantAccess::stored(None))"),
            ("Attach binds only the audience and ceilings the birth signed",
             "signed.admits(bound)", "bound.admits(bound)"),
        ):
            self.check_rejected_replacements("birth-audience", law, original, (mutant,))

    def test_receipt_f2_candidate_mutants(self):
        for law, original, mutant in (
            ("the capability candidate checks the exact birth and both pool facts",
             "|| !capability.leaf().pool_ceiling.admits(birth.pool)", ""),
            ("F2 capability authority binds the stable key and the full signed root coordinate",
             "capability.tenant_member_key().unwrap_or_else(|| capability.subject_key())", "capability.subject_key()"),
            ("F2 candidates use raw grant coverage",
             "encode_label_coverage(&mut coverage, raw_labels)", "encode_label_coverage(&mut coverage, &LabelCoverage::All)"),
            ("the account encoding distinguishes local realm and exact OIDC issuer",
             "text(hash, issuer);", "text(hash, subject);"),
            ("both candidate sources use the common canonical actor digest",
             "actor::digest(Purpose::ReceiptCandidate, &account.selector())", "actor::digest(Purpose::ReceiptOwner, &account.selector())"),
            ("actor digest purposes have distinct domain prefixes",
             'b"rtdb.authz/terminal-actor/v1\\0"', 'b"rtdb.auth/receipt-key-owner/v1\\0"'),
            ("the hashed address uses the compiled epoch and exact birth preimage",
             "&birth.database, &raw, birth.key", "&birth.database, &raw, &[]"),
            ("the canonical coverage encoder commits raw write labels separately",
             "for label in &scope.write {", "for label in &scope.read {"),
        ):
            self.check_rejected_replacements("authz-receipt-f2", law, original, (mutant,))

    def test_oidc_proof_is_preserved_in_login_and_chain_mutants(self):
        for law, original, mutant in (
            ("the verified account passes its credential proof into configured admission",
             "self.configured_with_proof(account.identity, AccountProof::Proved, account.refresh)",
             "self.configured_with_proof(account.identity, AccountProof::Proved, None)"),
            ("a proved principal carries its provider proof through extraction",
             "Some(ProvedAccount { identity: account.clone(), refresh: refresh.clone() })",
             "Some(ProvedAccount { identity: account.clone(), refresh: None })"),
            ("account capability renewal requires both credential proof and current roots",
             "                    credentials.revalidate(identity.subject()).await?;\n"
             "                    capability.check(WallTime::from_micros(now.0))?;",
             "                    capability.check(WallTime::from_micros(now.0))?;"),
            ("account capability renewal requires both credential proof and current roots",
             "credentials.revalidate(identity.subject()).await?;\n                    capability.check(WallTime::from_micros(now.0))?;",
             "credentials.revalidate(identity.subject()).await?;"),
            ("chain admission renews credential proof after waiting for roots",
             "            credentials.revalidate(identity.subject()).await?;\n"
             "        }\n        let admitted = roots.admit(&chain, proved_key, now)?;",
             "        }\n        let admitted = roots.admit(&chain, proved_key, now)?;"),
            ("subscription renewal checks the current principal before reusing its proof",
             "admitted.revalidate(rtdb_value::timestamp::Timestamp(now.as_micros())).await?;",
             ""),
        ):
            self.check_rejected_replacements("oidc-proof-lifetime", law, original, (mutant,))

    def test_bound_capability_use_mutants(self):
        for law, original, mutant in (
            ("root positions compare only for the same target chain and observation source",
             "same_target && same_source && self.target.chain_digest == capability.chain_digest(),",
             "same_target && self.target.chain_digest == capability.chain_digest(),"),
            ("root positions compare only for the same target chain and observation source",
             "&& self.target.id == id && self.target.birth_key.as_slice() == birth_key;",
             "&& self.target.id == id;"),
            ("session attachment checks advance the original capability decision",
             "permit.advance(capability, pool, ports.database.database_id(), birth_key, WallTime::from_micros(ports.node.now().0))",
             "capability.check(WallTime::from_micros(ports.node.now().0))"),
            ("session attachment checks advance the original capability decision",
             "self.advanced(permit)?;", "let _ = permit;"),
        ):
            self.check_rejected_replacements("capability-use", law, original, (mutant,))

    def test_aws_clients_are_composed_only_from_the_bound_credential_source(self):
        shell = "aws-credential-composition"
        manifest = RULES / f"{shell}.json"
        network = ROOT / "rust/crates/identity-aws/src/network.rs"
        source = network.read_text()
        for original, mutant in (
            ("        credentials.provide_credentials().await\n", "        let _ = &credentials;\n"),
            ("let grant = Infrastructure::new(Arc::clone(&self.network), endpoints, None)?;",
             "let grant = Infrastructure::new(Arc::clone(&self.network), endpoints, Some(MetadataService::Ecs))?;"),
            (".credentials_provider(scope.credentials().clone())", ".credentials_provider(ambient())"),
        ):
            with self.subTest(mutant=mutant), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                target = root / "rust/crates/identity-aws/src/network.rs"
                target.parent.mkdir(parents=True)
                self.assertIn(original, source)
                target.write_text(source)
                self.assertEqual(check_shell(SourceTree(root), manifest), [])
                target.write_text(source.replace(original, mutant, 1))
                self.assertTrue(check_shell(SourceTree(root), manifest))
        for ambient in (
            "let config = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;",
            "let http = AwsHttpClient::from_environment(network, memory)?;",
            "let objects = S3Objects::from_env(bucket).await;",
        ):
            with self.subTest(ambient=ambient), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                target = root / "rust/crates/identity-aws/src/network.rs"
                target.parent.mkdir(parents=True)
                target.write_text(source + "\nfn ambient() {\n    " + ambient + "\n}\n")
                self.assertTrue(any("forbidden" in failure for failure in check_shell(SourceTree(root), manifest)))

    def test_member_services_require_exact_live_channels(self):
        shell = "member-service-network"
        for law, original, mutant in (
            ("the dial checks the selected scope before opening a socket",
             "if target.scope != &self.scope() {", "if false {"),
            ("the exact dial verifies the cell, pool, class, process and published key before publishing the channel",
             "peer.node != target.node || target.key.is_some_and(|key| peer.key != key)",
             "target.key.is_some_and(|key| peer.key != key)"),
            ("the exact dial verifies the cell, pool, class, process and published key before publishing the channel",
             " || target.key.is_some_and(|key| peer.key != key)", ""),
            ("a member channel checks the address and its protocol's ALPN before admission",
             "if stream.alpn_protocol() != Some(P::ALPN) {", "if false {"),
            ("a member dial offers only its protocol's ALPN",
             "        let mut tls = peer.identity.client_config(peer.policy()?)?;\n        Arc::make_mut(&mut tls).alpn_protocols = vec![P::ALPN.to_vec()];",
             "        let tls = peer.identity.client_config(peer.policy()?)?;"),
            ("a peer listener hands a member ALPN to its route under the pool's member policy before cell admission",
             "        if let Some(config) = MemberRoute::chosen(&member_tls, hello) {\n            return Ok(config);\n        }\n", ""),
            ("checkout matches the current route and checks the pooled handshake",
             "if &pool.route == route {", "if true {"),
            ("the worker checks the channel after decoding and again before sending",
             "        check_live(&mut **stream.get_mut())?;\n        let token = cancellation.child_token();",
             "        let token = cancellation.child_token();"),
            ("a decoded reply can leave the cache fetch only if the channel is live at release",
             "        channel.check_live().map_err(|error| Error::Task(error.to_string()))?;\n        let pool = idle.entry",
             "        let pool = idle.entry"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            "membership", "the selected cutoff and exact current worker must both remain live",
            "now < worker.valid_before", ("now <= worker.valid_before",),
        )

    def test_logkeeper_issuance_uses_only_the_bound_data_pool_domain(self):
        shell = "logkeeper-domain-issuance"
        for law, original, mutant in (
            ("only a data pool can receive the domain SAN",
             'if subject.scope.is_data() {', 'if true {'),
            ("control, ingress and keepers are outside the data scope",
             'matches!(&self.pool, NodePool::Data(_))',
             '!self.is_control()'),
            ("admission checks the current pool binding against the deployed storage domain",
             '.filter(|bound| bound == expected)', '.filter(|_| true)'),
            ("the domain SAN uses the admitted binding",
             'subject = subject.with_domain(bound)?;', 'subject = subject.with_domain(other)?;'),
            ("the pool source reads the attested pools exact PoolDomain key",
             'PoolDomainRecord::key(pool.pool())?', 'PoolDomainRecord::key("other")?'),
            ("the issuer checks the deployment storage domain",
             'RTDB_ISSUER_STORAGE_DOMAIN   = local.domain', 'RTDB_ISSUER_STORAGE_DOMAIN   = "other"'),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_host_lifecycle_read_mutants(self):
        private = "the host read owns a private request with a private constructor and moves it out once"
        terminal = "a peer terminal read is minted only for an admitted seal from Control or a live pool member"
        recovery = "only Control dispatches the exact fence recovery under a host read"
        seal = "the peer seal consumes the terminal read and seals exactly its database and evidence"
        fold = "recovery consumes its own host read before selecting either fold"
        capture = "only a function's own async body carries its captured ADT inputs"
        for law, original, mutant in (
            (capture, "CoroutineSource::Fn", "CoroutineSource::Block"),
            (capture, "&& tcx.parent(*body) == definition", ""),
            (capture, "let owned = args.as_coroutine().upvar_tys().iter()", "let owned = body.args_iter()"),
            (private, "pub(crate) struct HostLifecycleRead", "#[derive(Clone)]\npub(crate) struct HostLifecycleRead"),
            (private, "    request: T,", "    pub(crate) request: T,"),
            (private, "fn admitted(request: T)", "pub(crate) fn admitted(request: T)"),
            (private, "fn into_request(self)", "fn into_request(&self)"),
            (terminal, "Request::Act(act) if peer.scope.is_control() || live_member", "Request::Act(act)"),
            (terminal, "Ok(live) => live,", "Ok(_) => true,"),
            (terminal, "acts.seal_peer_terminal(HostLifecycleRead::admitted(seal))", "acts.seal_terminal(seal.db, seal.evidence)"),
            (recovery, "Request::FenceRecovery(request) if peer.scope.is_control()", "Request::FenceRecovery(request)"),
            (recovery, "recover_fences(read, self.wall.as_ref())", "recover_fences(request, self.wall.as_ref())"),
            ("the shared dispatcher returns the terminal request intact before sealing",
             "return Ok(ActDispatch::SealTerminal(TerminalSeal { db, evidence }))", "self.seal_terminal(db, evidence).await"),
            (seal, "read: HostLifecycleRead<TerminalSeal>", "read: &HostLifecycleRead<TerminalSeal>"),
            (seal, "self.seal_terminal(db, evidence)", "self.seal_terminal(other, evidence)"),
            (fold, "read: HostLifecycleRead<FenceRecoveryRequest>", "read: &HostLifecycleRead<FenceRecoveryRequest>"),
            (fold, "match read.into_request()", "match other"),
            (fold, "self.read_fence_fold(Db(database.uuid()), None)", "self.read_fence_fold(other, None)"),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))
        for law, original, mutant in (
            ("another host read mint or implementation in the peer handler",
             "let peer = channel.peer().clone();", "let _ = HostLifecycleRead::admitted(request.clone());"),
            ("peer dispatch through the local desk or raw terminal seal",
             "acts.dispatch_act(act)", "acts.act(act)"),
            ("host read authority outside the node handler and its two consumers",
             "match acts.act(act.clone()).await", "match HostLifecycleRead::admitted(act.clone())"),
        ):
            self.check_forbidden_replacements("authz-read-release", law, original, (mutant,))

    def test_footprint_release_mutants(self):
        for advance, outcome, field, spaces in (
            ("registration catch-up", "RetainedFloorAdvanced", "retained: Some(baseline)", 44),
            ("restorable advance", "FloorsAdvanced", "floors: Some(next)", 36),
            ("collection advance", "RetainedFloorAdvanced", "retained: Some(next)", 32),
        ):
            message = "RestorableFloorsAdvanced" if outcome == "FloorsAdvanced" else outcome
            original = (f"yield FeedFrame::Released(Cleared::unerasable(vec![reply(Reply::{outcome}(proto::{message} {{\n"
                        f"{' ' * spaces}at: position, {field}, interests: ids,\n"
                        f"{' ' * (spaces - 4)}}}))], NoErasable::HistoryFloors), release);")
            control = original.replace("Released(Cleared::unerasable(vec![", "Control(").replace("], NoErasable::HistoryFloors), release);", ");")
            self.check_rejected_replacements(
                "authz-read-release", f"{advance} leaves as a released feed answer", original, (control,))
        for law, original, mutant in (
            ("a footprint permit requires the current root observation",
             "authorization::authorize_footprint(self.observed_roots(now)?,",
             "authorization::authorize_footprint(cached,"),
            ("a footprint permit requires whole labels and ReadFootprint on the exact birth",
             "if capability.label_coverage() != &crate::capability::LabelCoverage::All {",
             "if false {"),
            ("a footprint permit requires whole labels and ReadFootprint on the exact birth",
             "RightSet::only(Right::ReadFootprint))?;",
             "RightSet::only(Right::Read))?;"),
            ("a footprint permit requires whole labels and ReadFootprint on the exact birth",
             "let permit = authorize(observation, pool, id, birth_key,",
             "let permit = authorize(observation, pool, id, &[],"),
            ("the footprint release consumes its permit under both proof deadlines",
             "let FootprintTarget { fresh_until, expires_at } = self.target;\n        bounded_release(fresh_until, expires_at, sampled, wall)",
             "Ok(AnswerRelease::for_configured_read())"),
            ("a configured footprint release consumes a current whole footprint grant",
             "self.authorize_whole(database, Right::ReadFootprint)?;",
             "self.authorize_whole(database, Right::Read)?;"),
            ("a configured footprint release consumes a current whole footprint grant",
             "self.authorize_whole(database, Right::ReadFootprint)?;",
             "self.authorize_scoped(database, Right::ReadFootprint)?;"),
            ("a footprint is released on its bound pool and birth or the configured name",
             "capability.authorize_footprint(&binding.pool, *binding.database.as_bytes(), &key, now)",
             "capability.authorize_footprint(&binding.pool, *binding.database.as_bytes(), &[], now)"),
            ("a footprint is released on its bound pool and birth or the configured name",
             "permit.into_answer_release(sampled, now)",
             "Ok(AnswerRelease::for_configured_read())"),
            ("a footprint is released on its bound pool and birth or the configured name",
             "principal.configured_footprint(name)",
             "principal.configured_read(name)"),
            ("retained footprint mints after the observation",
             "let footprint = node.access.retained_footprint(pool, *database, node.footprint_inventory.as_ref()).await;\n        let release = grant.release(&binding)?;",
             "let footprint = node.access.retained_footprint(pool, *database, node.footprint_inventory.as_ref()).await;\n        let release = AnswerRelease::for_configured_read();"),
            ("logical census mints after the observation",
             "let result = node.access.logical_census(pool, *database, query.expected_head_version.get(), node.footprint_inventory.as_ref()).await;\n        let release = grant.release(&binding)?;",
             "let result = node.access.logical_census(pool, *database, query.expected_head_version.get(), node.footprint_inventory.as_ref()).await;\n        let release = AnswerRelease::for_configured_read();"),
            ("restorable floors mint after the observation",
             "let read = self.heads.floors_at(pool, *database, &database_id).await;\n        let release = grant.release(&binding)?;",
             "let read = self.heads.floors_at(pool, *database, &database_id).await;\n        let release = AnswerRelease::for_configured_read();"),
            ("retained floor mints after the observation",
             "let retained = self.heads.retained_floor_at(pool, *database, &database_id).await;\n        let release = grant.release(&binding)?;",
             "let retained = self.heads.retained_floor_at(pool, *database, &database_id).await;\n        let release = AnswerRelease::for_configured_read();"),
            ("feed floor admission mints after the observation",
             "let binding = self.footprint_access(database, grant).await?;\n        let release = grant.release(&binding)?;",
             "let binding = self.footprint_access(database, grant).await?;\n        let release = AnswerRelease::for_configured_read();"),
            ("retained footprint entries carry releases through batching",
             "UnaryAnswer::cleared(Cleared::unerasable(entry(Outcome::Footprint(footprint)), NoErasable::Footprint), release)",
             "UnaryAnswer::refused(entry(Outcome::Footprint(footprint)))"),
            ("logical census entries carry releases through batching",
             "UnaryAnswer::cleared(closure.over(entry(outcome)), release)",
             "UnaryAnswer::refused(entry(outcome))"),
            ("encoding and batching preserve every successful unary release",
             "released: self.released",
             "released: None"),
            ("encoding and batching preserve every successful unary release",
             ".reduce(AnswerRelease::and)",
             ".next()"),
            ("a footprint directory answer spends its release without opening a writer",
             "released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))",
             "Ok(answer.into_parts().0)"),
            ("a footprint directory answer spends its release without opening a writer",
             "self.unary_directory(verb, request, None,",
             "self.unary_directory(verb, request, epoch,"),
            ("RetainedFloor uses the released directory",
             "self.released_directory(Verb::RetainedFloor",
             "self.unary_directory(Verb::RetainedFloor"),
            ("RetainedFootprint uses the released directory",
             "self.released_directory(Verb::RetainedFootprint",
             "self.unary_directory(Verb::RetainedFootprint"),
            ("RetainedFootprint keeps its release through reply validation",
             "Ok(answer.map(|databases|",
             "Ok(answer.into_parts().0.map(|databases|"),
            ("RetainedFloor keeps its release through reply validation",
             "UnaryAnswer::cleared(Cleared::unerasable(reply(Outcome::Retained(retained)), NoErasable::HistoryFloors), release)",
             "UnaryAnswer::cleared(Cleared::unerasable(reply(Outcome::Retained(retained)), NoErasable::HistoryFloors), unchecked)"),
            ("RestorableFloors keeps its release through reply validation",
             "UnaryAnswer::cleared(Cleared::unerasable(reply(Outcome::Floors(floors)), NoErasable::HistoryFloors), release)",
             "UnaryAnswer::cleared(Cleared::unerasable(reply(Outcome::Floors(floors)), NoErasable::HistoryFloors), unchecked)"),
            ("LogicalCensus keeps its release through reply validation",
             "Ok(answer.map(|databases|",
             "Ok(answer.into_parts().0.map(|databases|"),
            ("only admitting interest authorities contribute ids and every footprint window",
             "if registered.is_some_and(|id| !members.contains(&id)) {",
             "if false {"),
            ("only admitting interest authorities contribute ids and every footprint window",
             "heads.bind(Arc::clone(&call.principal), None).floors_sealer(database_id)",
             "heads.bind(Arc::clone(&self.opened.principal), None).floors_sealer(database_id)"),
            ("only admitting interest authorities contribute ids and every footprint window",
             "joint.and(release)",
             "joint"),
            ("only admitting interest authorities contribute ids and every footprint window",
             "!sealer.signs() && admission.signs()",
             "false"),
            ("restorable floor delivery requires successful sealing and its joint release",
             "sealer.seal(floors).ok()?;",
             ""),
            ("retained floor delivery requires successful sealing and its joint release",
             "sealer.seal_retained(retained).ok()?;",
             ""),
            ("rows, cuts, floors and witness state are change feed answers",
             " | Outcome::RetainedFloorAdvanced(_)",
             ""),
            ("rows, cuts, floors and witness state are change feed answers",
             " | Outcome::FloorsAdvanced(_)",
             ""),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))

    def test_heads_release_mutants(self):
        for law, original, mutant in (
            ("only the authenticated actor admits its own enrollment page",
             "self.fence_actor(realm)? != actor", "false"),
            ("only the authenticated actor admits its own enrollment page",
             "capability: self.capability().cloned()", "capability: None"),
            ("only a configured fence actor can release without a chain window",
             "chain.observed_roots(wall)?", "old_roots"),
            ("the fence actor's capability bounds disposal observations",
             "observation.capability().expires_at(), sampled, wall", "WallTime::MAX, sampled, wall"),
            ("enrollment status revalidates the actor after observing disposal",
             "self.principal.revalidate(rtdb_value::timestamp::Timestamp(wall.now().as_micros())).await?;", ""),
            ("enrollment status revalidates the actor after observing disposal",
             "self.principal.fence_enrollment_read(&realm, actor.digest())?", "other"),
            ("the listing spends the release of the authenticated enrollment page",
             "self.released_directory(Verb::ListFenceEnrollments", "self.unary_directory(Verb::ListFenceEnrollments"),
            ("the listing spends the release of the authenticated enrollment page",
             "UnaryAnswer::cleared(Cleared::unerasable(enrollment_page(entries, limit, actor), NoErasable::FenceEnrollments), release)", "UnaryAnswer::refused(enrollment_page(entries, limit, actor))"),
            ("a directory page admits the requested selection at current roots",
             "authorization::authorize_directory_page(self.observed_roots(now)?, cell, page)", "authorization::authorize_directory_page(old, cell, page)"),
            ("the directory permit releases by value under both observation and chain deadlines",
             "let DirectoryPageTarget { fresh_until, expires_at } = self.target;\n        bounded_release(fresh_until, expires_at, sampled, wall)", "bounded_release(fresh_until, WallTime::MAX, sampled, wall)"),
            ("the directory permit releases by value under both observation and chain deadlines",
             "cell != capability.cell().as_str() || !admitted", "!admitted"),
            ("directory coverage checks feed intervals, every disclosed deadline birth, the routed pool or the whole cell",
             "reads(AccessTarget::Feed(ranges))", "true"),
            ("directory coverage checks feed intervals, every disclosed deadline birth, the routed pool or the whole cell",
             "births.iter().all", "births.iter().any"),
            ("directory coverage checks feed intervals, every disclosed deadline birth, the routed pool or the whole cell",
             "capability.reader_scope() == ReaderScope::Unrestricted", "true"),
            ("directory coverage checks feed intervals, every disclosed deadline birth, the routed pool or the whole cell",
             "capability.leaf().pool_ceiling.admits(pool)", "true"),
            ("directory coverage checks feed intervals, every disclosed deadline birth, the routed pool or the whole cell",
             "reads(AccessTarget::Cell)", "true"),
            ("unary rendering and ordered batches retain every successful release",
             "Self::cleared(closure.over(render(Ok(page))), release)", "Self::refused(render(Ok(page)))"),
            ("each confirmed head contributes its whole configured read to the batch",
             "UnaryAnswer::cleared(Cleared::unerasable(evidence, NoErasable::Directory), release)", "UnaryAnswer::refused(evidence)"),
            ("each confirmed head contributes its whole configured read to the batch",
             "name.or(published.as_deref())", "name"),
            ("directory reads recheck the same pool and current database authority",
             "if current.pool != pool {", "if false {"),
            ("directory reads recheck the same pool and current database authority",
             "watch.release_sealed_page(&self.heads, &self.principal, db)", "watch.release_sealed_page(&self.heads, &self.principal, other)"),
            ("fork openings release under the child after the pool check",
             "watch.release_fork_page(&self.heads, &self.principal, id)", "watch.release_fork_page(&self.heads, &self.principal, parent)"),
            ("both route authorities release after confirming the resolved placement",
             "pool: &pool, id: database.0, birth_key: &birth_key", "pool: capability.pool(), id: database.0, birth_key: &birth_key"),
            ("both route authorities release after confirming the resolved placement",
             "self.directory_release(db, route.pool.as_str())", "self.directory_release(db, other)"),
            ("journal changes, cursor floors and snapshots release under the whole cell",
             "Ok((outcome, self.journal_release()?))", "Ok((outcome, old))"),
            ("journal changes, cursor floors and snapshots release under the whole cell",
             "Ok((answer, self.journal_release()?))", "Ok((answer, old))"),
            ("seal and restore pages release after reading history",
             "self.directory_release(id, &pool)", "self.directory_release(other, &pool)"),
            ("seal and restore pages release after reading history",
             "self.directory_release(db, &pool)", "self.directory_release(other, &pool)"),
            ("reaction debt and both pending dues answers release after the post-read scope checks",
             "self.sealed_read_release(database).await?;\n        Ok((closure.over(proto::ReactionDebtObservation", "old;\n        Ok((closure.over(proto::ReactionDebtObservation"),
            ("reaction debt and both pending dues answers release after the post-read scope checks",
             "self.sealed_read_release(database).await?;\n                return Ok((restored, release))", "old;\n                return Ok((restored, release))"),
            ("reaction debt and both pending dues answers release after the post-read scope checks",
             "self.sealed_read_release(database).await?;\n        Ok((page, release))\n    }\n}\n\nconst PENDING_CURSOR", "old;\n        Ok((page, release))\n    }\n}\n\nconst PENDING_CURSOR"),
            ("discovery rechecks member births for every armed and fired database before release",
             "standing.deadlines.iter().map(|(armed, _)| armed.db.0).collect()", "Default::default()"),
            ("discovery rechecks member births for every armed and fired database before release",
             "standing.deadlines.iter().map(|(due, _)| due.db.0).collect()", "Default::default()"),
            ("discovery rechecks member births for every armed and fired database before release",
             "births: &births", "births: &[]"),
            ("owner counter recovery releases after checking the epoch and sealed scope again",
             "if current != serving", "if false"),
            ("owner counter recovery releases after checking the epoch and sealed scope again",
             "self.sealed_read_release(id).await?", "old"),
            ("the pool watch consumes a directory permit at a single clock sample",
             "permit.into_answer_release(sampled, now)", "permit.into_answer_release(self.monotonic.now(), now)"),
            ("the pool watch consumes a directory permit at a single clock sample",
             "DirectoryRead::Feed { pool: &self.pool, ranges }", "DirectoryRead::Journal"),
            ("feed positions, polls and replays release the requested ranges after reading",
             "Ok((position, release))", "Ok((position, old))"),
            ("feed positions, polls and replays release the requested ranges after reading",
             "Ok((read.closure.over(read.page), release))", "Ok((read.closure.over(read.page), old))"),
            ("feed positions, polls and replays release the requested ranges after reading",
             "Ok((reply, release))", "Ok((reply, old))"),
            ("each queued pool feed page carries its own release after dues and owner counters",
             "watch.release_feed(node, capability, target_ranges)", "watch.release_feed(node, opener, target_ranges)"),
            ("each queued pool feed page carries its own release after dues and owner counters",
             "tx.send(Ok((closure.over(page), release)))", "tx.send(Ok((closure.over(page), old)))"),
            ("each pending subscription event releases on the subscribed database after its read check",
             "watch.release_sealed_page(&node, &self.principal, self.database)", "watch.release_sealed_page(&node, &opener, self.database)"),
            ("sealed and fork reads use the admitted member and immutable child births respectively",
             "node.access.birth_feed_key(db).await?.ok_or_else", "node.access.birth_feed_key(parent).await?.ok_or_else"),
            ("the watch multiplexer keeps the release of each subscription answer",
             "WatchFrame::Event(event, release)", "WatchFrame::Event(event, old)"),
            ("the watch multiplexer keeps the release of each subscription answer",
             "WatchFrame::Page(page, release)", "WatchFrame::Page(page, old)"),
            ("watch session spends a release on each database event and pool page",
             "(Cleared::unerasable(Outcome::Event(event), NoErasable::Directory), release)", "return Ok(wire(Outcome::Event(event)))"),
            ("watch session spends a release on each database event and pool page",
             "UnaryAnswer::cleared(closure.over(wire(outcome)), release)", "UnaryAnswer::refused(wire(outcome))"),
            ("scope releases include the recovery coverage read and join every successful scope",
             "directory::release_scope(backend, reply, Verb::ServingScope).await", "Ok(UnaryAnswer::refused(reply))"),
            ("scope releases include the recovery coverage read and join every successful scope",
             "UnaryAnswer::batch(entries)", "UnaryAnswer::batch(Vec::new())"),
            ("a failed scope recheck removes its recovery coverage and returns only a refusal",
             "recovery_coverage: None", "recovery_coverage: reply.recovery_coverage"),
            ("both data directory reads spend their unary release",
             "pending_row_dues_reply(database_id, result));\n            released_reply(answer,", "pending_row_dues_reply(database_id, result));\n            released_reply(old,"),
            ("both data directory reads spend their unary release",
             "heads.reaction_debt(decoded).await", "old"),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(UnaryAnswer::cleared(Cleared::unerasable(page, NoErasable::OwnerCounters), release))", "Ok(Response::new(page))"),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::heads(", "raw(run(&admitted, verbs::heads("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::seals_after(", "raw(run(&admitted, verbs::seals_after("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::restore_chain(", "raw(run(&admitted, verbs::restore_chain("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::fork_filter_opening(", "raw(run(&admitted, verbs::fork_filter_opening("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::feed_position(", "raw(run(&admitted, verbs::feed_position("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::pool_watch(", "raw(run(&admitted, verbs::pool_watch("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::pool_head_replay(", "raw(run(&admitted, verbs::pool_head_replay("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::armed_deadlines(", "raw(run(&admitted, verbs::armed_deadlines("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::fired_deadlines(", "raw(run(&admitted, verbs::fired_deadlines("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::serving_scope(", "raw(run(&admitted, verbs::serving_scope("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::database_route(", "raw(run(&admitted, verbs::database_route("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::route_changes(", "raw(run(&admitted, verbs::route_changes("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::route_snapshot(", "raw(run(&admitted, verbs::route_snapshot("),
            ("every cell directory answer reaches the shared unary spend",
             "self.released(run(&admitted, verbs::confirm_scopes(", "raw(run(&admitted, verbs::confirm_scopes("),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))

    def test_viewed_query_delivery_mutants(self):
        for law, original, mutant in (
            ('a statement over a cut view keeps the view and the basis it was captured under',
             'InflightBasis::of(&masked)', 'InflightBasis::of(&head)'),
            ('a statement over a cut view judges every delivery against the erases that followed its capture',
             'self.source.check_erased_since(&self.inflight).await', 'Ok(())'),
            ('an analytical statement is opened with its delivery guard',
             'DeliveryGuard::Judged(delivery),', 'DeliveryGuard::Unguarded(Unguarded::Transport),'),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))

    def test_relayed_writer_read_mutants(self):
        for law, original, mutant in (
            ("a relayed writer read leaves only under its origin's witness",
             '.and_then(|answer| answer.admit(&egress)).ok_or_else(relay_read_deadline)?;', '.map(|answer| answer.witness).ok_or_else(relay_read_deadline)?;'),
            ("a relayed writer read leaves only under its origin's witness",
             'let egress = egress.ok_or_else(relay_read_deadline)?;', 'let egress = egress.unwrap_or_default();'),
            ('a routed writer read carries a witness no later than its release',
             'Some(origin_witness(database.serving(), &cutoff).await?)', 'None'),
            ('ingress requires the witness of every writer-port read',
             ' | data_paths::READ_GLOBAL_GENERATIONS', ''),
            ('a unary answer announces a cutoff within its custody and its release',
             'Some(release) => window.bounded_by(release),', 'Some(_) => Some(window),'),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))

    def test_applied_frontier_mutants(self):
        for law, original, mutant in (
            ('production reaches no whole applied head outside the writer',
             '    #[cfg(any(test, feature = "test-support"))]\n    pub async fn applied_head(', '    pub async fn applied_head('),
            ('the applied frontier carries no row and no catalog',
             '    pub holds_full_history: bool,\n', '    pub holds_full_history: bool,\n    pub head: HeadState,\n'),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))

    def test_grant_evidence_mutants(self):
        for law, original, mutant in (
            ('a grant reaches a transport only with the evidence that its answer was checked',
             '_closure: cleared::Cleared<()>', '_closure: ()'),
            ('a typed answer grants its custody only after its tracked checks passed',
             'Ok(UnjudgedGrant::new(self.0.grant().await?)', 'Ok(UnjudgedGrant::new(self.0.unchecked())'),
            ('a statement grants its own custody only when its guard judged it',
             'DeliveryGuard::Judged(_) =>', '_ =>'),
            ('a transport judges its page before it takes the evidence for one delivery',
             '        self.check_erased_since(basis, cancellation).await?;\n        Ok(crate', '        Ok(crate'),
            ('an rtdb.v1 page is judged beside its release on both of its targets',
             'let closure = replica.read.clear_erased_since(inflight, &call.cancellation).await.map_err(rtdb_wire::grpc::anomaly)?;', 'let closure = Cleared::judged((), Judged::StatementGuard);'),
            ('a batch of frames enters a stream only as a cleared value',
             'frames: Cleared<Vec<T>>', 'frames: Vec<T>'),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))

    def test_unit_page_mutants(self):
        for law, original, mutant in (
            ('a unit page seeks after the last entry it read and ends only at a window that came short',
             'let exhausted = keys.len() < wanted;', 'let exhausted = keys.len() <= wanted;'),
            ('a unit page seeks after the last entry it read and ends only at a window that came short',
             'unread = key_walk::after(false, unread, &index::units_key(unit, after), false);', 'unread = key_walk::after(false, unread, &index::units_key(unit, after), true);'),
            ('a unit page seeks after the last entry it read and ends only at a window that came short',
             'let keys: BTreeSet<_> = keys.into_iter().take(wanted).collect();', ''),
            ('a unit seek counts the entries the reader keeps',
             '.filter(|(_, history)| index == KeyIndex::Places || captured.visible(&table, history).is_some())', ''),
            ('an ordered seek counts the histories visible at its cut',
             'let counts = |events: &[StoredEvent]| self.visible(table, events).is_some();', 'let counts = |_: &[StoredEvent]| true;'),
        ):
            self.check_rejected_replacements("primary-row-page", law, original, (mutant,))

    def test_signed_count_mutants(self):
        for law, original, mutant in (
            ('a count takes a stored block sum only for a whole block whose selected entries the reader admits',
             'if clip.whole && ((read', 'if ((read'),
            ('a count takes a stored block sum only for a whole block whose selected entries the reader admits',
             '|| entries.iter().all(|entry| !selected(entry) || read.admits_version(entry))) {', '|| true) {'),
            ('a count takes a stored block sum only for a whole block whose selected entries the reader admits',
             'let selected = |entry: &SignedEntry| entry.at <= read.cut && selection.weight(entry) > 0;', 'let selected = |entry: &SignedEntry| entry.at < read.cut && selection.weight(entry) > 0;'),
            ('compaction drops a pair only at or below the horizon',
             'if first.time > horizon || second.time > horizon {', 'if first.time > horizon && second.time > horizon {'),
        ):
            self.check_rejected_replacements("section-coverage", law, original, (mutant,))

    def test_series_walk_mutants(self):
        for law, original, mutant in (
            ('a series probe seeks the gap before the staged start',
             'return Ok(source.seek(overlay, start, end, reverse, scratch, budget)?.or(staged));', 'return Ok(staged.or(source.seek(overlay, start, end, reverse, scratch, budget)?));'),
            ('a series probe seeks the gap before the staged start',
             'let gap = step::gap(staged.map(|(_, row)| row.at_micros), lo, hi, reverse);', 'let gap = step::gap(None, lo, hi, reverse);'),
            ('a series probe goes on right after the start it took',
             'let Some(rest) = step::rest(lo, hi, at, reverse) else { break };', 'let Some(rest) = step::rest(lo, hi, at, false) else { break };'),
        ):
            self.check_rejected_replacements("primary-row-page", law, original, (mutant,))

    def test_a_source_head_opens_only_through_a_read_admission(self):
        for law, original, mutant in (
            ("a source's head opens to rows only inside the crate that admits reads",
             'pub struct UnopenedHead(CapturedHead);', 'pub struct UnopenedHead(pub CapturedHead);'),
            ('a head opens under the family closure or, for a database with no family but itself, as it stands',
             ' && meta.succeeds_loss().is_none()', ''),
            ('a head opens under the family closure or, for a database with no family but itself, as it stands',
             '    pub(crate) fn opened_alone(', '    pub fn opened_alone('),
            ('only a test makes a read head of a raw head state',
             '#[cfg(any(test, feature = "test-support"))]\nimpl From<HeadState>', 'impl From<HeadState>'),
            ("a cut view and a seat's current head hold the replayed head unopened",
             'pub async fn applied_head(&self) -> Result<UnopenedHead>', 'pub async fn applied_head(&self) -> Result<CapturedHead>'),
            ('a local write cut opens under the family closure unless the database stands alone',
             '            None => head.opened(&self.observe_family_mask().await?),', '            None => head.unmasked(),'),
        ):
            self.check_rejected_replacements("owner-family-admission", law, original, (mutant,))

    def test_an_archived_run_holds_collection_back(self):
        for law, original, mutant in (
            ('an archived run holds the collection certificate back',
             'if keeps_archived_runs(&meta) { return Ok(true); }', ''),
            ('an archived run holds the collection certificate back',
             '\n                        || self.storage.open_head(&copy)?.is_some_and(|meta| keeps_archived_runs(&meta))', ''),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (mutant,))

    def test_exact_read_release_mutants(self):
        for law, original, mutant in (
            ("an answer release keeps its windows private and Trust alone bounds one",
             "pub(crate) fn bounded(window: ReleaseWindow) -> Self {", "pub fn bounded(window: ReleaseWindow) -> Self {"),
            ("an answer release keeps its windows private and Trust alone bounds one",
             "    bounds: Vec<ReleaseWindow>,\n}", "    pub bounds: Vec<ReleaseWindow>,\n}"),
            ("a joint release keeps every window of both authorities",
             "self.bounds.extend(other.bounds);", "drop(other);"),
            ("read release consumes the permit and requires the Read effect on the advanced chain",
             "pub fn into_answer_release(self, capability", "pub fn into_answer_release(&self, capability"),
            ("read release consumes the permit and requires the Read effect on the advanced chain",
             "if !self.target.needed.contains(Right::Read) || self.target.chain_digest != capability.chain_digest() {",
             "if !self.target.needed.contains(Right::Read) {"),
            ("read release is bounded by both proof deadlines",
             ".min(expires_at.duration_since(wall).ok_or_else(invalid_grant)?);", ";"),
            ("read release is bounded by both proof deadlines",
             "bounded_release(self.target.fresh_until, capability.expires_at(), sampled, wall)",
             "bounded_release(self.target.fresh_until, WallTime::MAX, sampled, wall)"),
            ("read release is bounded by both proof deadlines",
             "bounded_release(self.target.fresh_until, self.target.expires_at, sampled, wall)",
             "bounded_release(self.target.fresh_until, WallTime::MAX, sampled, wall)"),
            ("read release is bounded by both proof deadlines",
             "if allowance.is_zero() {\n        return Err(invalid_grant());\n    }\n", ""),
            ("read release is bounded by both proof deadlines",
             "\n        .and(AnswerRelease::bounded(through_suspend))", ""),
            ("read release is bounded by both proof deadlines",
             "SuspendSample::ThroughSuspend(self.judged.counted()?)", "SuspendSample::Wall(WallTime::MAX)"),
            ("release consumes the advanced exact database permit",
             "permit.into_answer_release(capability, self.monotonic.now(), self.wall.now())",
             "AnswerRelease::for_configured_read()"),
            ("a grant delivers a page only by consuming its release",
             "self.0.deliver(release, &handoff.0, work).await", "self.0.deliver(None, &handoff.0, work).await"),
            ("a stream's egress admits a page only by consuming its release",
             "(Some(relay), Some(release)) => Some(relay.earlier(&release)),", "(Some(relay), Some(_)) => Some(relay),"),
            ("a stream's body hands a frame on only through its gate, which closes the stream's egress when dropped",
             "                return Err(expired());\n            }\n        }\n        Ok(())", "            }\n        }\n        Ok(())"),
            ("a stream's body hands a frame on only through its gate, which closes the stream's egress when dropped",
             "    fn drop(&mut self) {\n        self.egress.close();", "    fn drop(&mut self) {\n        let _ = &self.egress;"),
            ("every frame of a call's body is checked against its stream's egress before and after it is produced",
             "if frame.is_some() && let Err(error) = this.gate.check(cx) {", "if false && let Err(error) = this.gate.check(cx) {"),
            ("the router serves every call under an answer egress of its own and fences its body",
             "call.await.map(|response| crate::egress::fenced(response, egress, connection))", "call.await"),
            ("an answer its client stopped reading leaves without being polled, and its connection after it",
             "let unread = held.body.take();", "let unread = ();"),
            ("an execution that holds rows runs only while its guard keeps serving them",
             "        let work = self.delivery.while_served(&self.cancellation, work);\n", ""),
            ("a held read is dropped once no judgement has served it for a delivery window",
             "self.monotonic.sleep_until(end)).await {", "std::future::pending::<()>()).await {"),
            ("a connection that waits for its client judges what it holds for it",
             "let release = protocol.release_held(", "let release = std::future::ready("),
            ("a held portal and an open transaction's read both go once their judgement refuses",
             "self.session.state_mut().judge_held_read().await;", ""),
            ("the release deadline and the grant's own deadline both bound the handoff",
             "(Some(own), Some(release)) => Some(own.earlier(&release)),", "(Some(own), Some(_)) => Some(own),"),
            ("the authority cutoff and the custody cutoff both apply",
             "cutoff.earlier(&authority)", "cutoff"),
            ("the first routed header is bounded by the current exact authority",
             "let cutoff = read_authority_cutoff(&admitted, &release, cutoff, &self.0.monotonic, &self.0.wall).await?;", ""),
            ("every Read page hands off under a release minted for it",
             "let authority = read_release(&admitted, &release).await?;\n                service.check_read(",
             "let authority = AnswerRelease::for_configured_read();\n                service.check_read("),
            ("a long-lived stream's batch is bounded by its release and one answer window",
             "Ok::<_, Anomaly>(earliest.earlier(&cutoff))", "Ok::<_, Anomaly>(earliest)"),
            ("no frame of a batch enters its stream after the release lapses",
             "if !self.cutoff.is_live() {", "if false {"),
            ("no frame of a batch enters its stream after the release lapses",
             "            self.frames.clear();\n", ""),
            ("rows, cuts, floors and witness state are change feed answers",
             "Outcome::Page(_) | Outcome::WitnessInvalidated(_) | Outcome::Restored(_)",
             "Outcome::Page(_) | Outcome::Restored(_)"),
            ("a change feed's answers enter its stream only under their release",
             "if crate::protocol::change_feed::answers(&reply) {", "if false {"),
            ("a change feed's answers enter its stream only under their release",
             "while let Some(reply) = frames.next_frame() {", "for reply in frames.into_frames() {"),
            ("an owner feed page is released by every interest's reader permit after its snapshot",
             "permit.into_answer_release(capability, sampled, now)", "Ok(AnswerRelease::for_configured_read())"),
            ("an owner feed page is released by every interest's reader permit after its snapshot",
             "authorities_released(|principal| self.release_interest(principal))",
             "authorities_released(|_| async { Ok(AnswerRelease::for_configured_read()) })"),
            ("a sealed page is released by the caller's authority confirmed after the read",
             "return watch.release_sealed_page(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error));",
             "return Ok(AnswerRelease::for_configured_read());"),
            ("both sealed changes routes release their page after the post-read checks",
             "let release = self.sealed_read_release(id).await?;\n        Ok((response, release))",
             "let release = AnswerRelease::for_configured_read();\n        Ok((response, release))"),
            ("a sealed read page is released after its hold and scope are confirmed",
             "let release = self.sealed_read_release(id).await?;", "let release = AnswerRelease::for_configured_read();"),
            ("a capability's sealed page release is a Read permit on its own pool's database birth",
             "rtdb_trust::rights::RightSet::only(Right::Read), now)?", "rtdb_trust::rights::RightSet::NONE, now)?"),
            ("a capability's sealed page release is a Read permit on its own pool's database birth",
             "|| capability.pool().as_str() != self.pool.as_str() {\n            return Err(forbidden());\n        }\n        let (sampled",
             "{\n            return Err(forbidden());\n        }\n        let (sampled"),
            ("an owner-scoped sealed page is released by the opener's reader permit after the read",
             "let release = port.release_interest(&opener).await?;", "let release = AnswerRelease::for_configured_read();"),
            ("a sealed answer carries its release out and only a refusal goes without one",
             "(Outcome::Page(page), Some(release))", "(Outcome::Page(page), None)"),
            ("a unary answer leaves only by spending its release",
             "ReleasedFrames::cleared(closure.over(vec![reply]), release, monotonic, wall)",
             "ReleasedFrames::cleared(closure.over(vec![reply]), AnswerRelease::for_configured_read(), monotonic, wall)"),
            ("both change feed paths are served through the per-stream release",
             "let mut replies = released_feed(verbs::change_feed(bound, open, Arc::new(port), commands, memory),",
             "let mut replies = verbs::change_feed(bound, open, Arc::new(port), commands, memory).map(release_unchecked)("),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))

    def test_authenticated_relay_release_mutants(self):
        MINT = ("a relayed mint consumes the peer and ends at the carried keeper witness, its certificate credential on that "
                "witness or thirty seconds, on monotonic clocks only")
        for law, original, mutant in (
            ("only the authenticated server of the routed data pool proves a relay",
             "self.usage != Usage::Server || ", ""),
            ("only the authenticated server of the routed data pool proves a relay",
             "!route || !peer.scope.is_data() || ", ""),
            ("only the authenticated server of the routed data pool proves a relay",
             " || peer.scope.pool() != pool", ""),
            ("only the authenticated server of the routed data pool proves a relay",
             "if self.peer.role != PoolRole::Member {", "if false {"),
            ("only the authenticated server of the routed data pool proves a relay",
             "self.own.same_pool(&peer.scope)", "true"),
            ("only the authenticated server of the routed data pool proves a relay",
             "self.own.is_ingress() && peer.role == PoolRole::Member", "self.own.is_ingress()"),
            ("one sealed relay proof carries the peer certificate as a credential fence and no host clock",
             "pub struct RelayPeer {\n    fence_us:", "pub struct RelayPeer {\n    pub fence_us:"),
            ("one sealed relay proof carries the peer certificate as a credential fence and no host clock",
             "pub struct RelaySession {\n    fence_us:", "pub struct RelaySession {\n    pub fence_us:"),
            ("one sealed relay proof carries the peer certificate as a credential fence and no host clock",
             "RelayPeer { fence_us: self.fence_us }", "RelayPeer { fence_us: i64::MAX }"),
            ("one sealed relay proof carries the peer certificate as a credential fence and no host clock",
             "not_after.duration_since(SystemTime::UNIX_EPOCH).ok()", "Some(not_after).and(None::<Duration>)"),
            (MINT, "peer: rtdb_identity::network_caps::RelayPeer", "peer: &rtdb_identity::network_caps::RelayPeer"),
            (MINT, "rtdb_value::relay::release_allowance(witness, counted, peer.credential_fence_us())?", "rtdb_value::relay::hop_allowance(witness, counted)?"),
            (MINT, "peer.credential_fence_us()", "i64::MAX"),
            (MINT, "let allowance = rtdb_value::relay::release_allowance(witness, counted, peer.credential_fence_us())?", "let allowance = Duration::from_secs(30)"),
            (MINT, "anchor.observe(monotonic)?", "RelayAnchor::sample(monotonic).observe(monotonic)?"),
            (MINT, ".min(Duration::from_secs(30))", ""),
            (MINT, "relay_owner: Some(Arc::clone(monotonic))", "relay_owner: None"),
            (MINT, "Some(Self::bounded(ReleaseWindow { sampled, clock: SuspendSample::ThroughSuspend(through_suspend), allowance, relay_owner: Some(Arc::clone(monotonic)) }))",
             "Some(Self::for_configured_read())"),
            (MINT, "SuspendSample::ThroughSuspend(through_suspend)", "SuspendSample::Wall(logkeeper_contract::effects::WallTime::MAX)"),
            ("the stream spends a bounded release before admitting a remote cutoff",
             "if release.windows().is_empty() {", "if false {"),
            ("the stream spends a bounded release before admitting a remote cutoff",
             "let cutoff = cutoff.bounded_by(&release).ok_or_else(|| transport(expired()))?;", ""),
            ("the stream spends a bounded release before admitting a remote cutoff",
             "prior.earlier(&cutoff)", "cutoff"),
            ("remote cutoffs keep every authority window",
             "if !window.applies_to(cutoff.0.monotonic()) {", "if false {"),
            ("remote cutoffs keep every authority window",
             "release.windows().iter().try_fold", "release.windows().iter().take(1).try_fold"),
            ("a reported authority limit uses the original clocks and can only shorten custody",
             "Some(self.earlier(&limit))", "Some(limit)"),
            ("only a single carried witness can be spent and forwarded unchanged under its peer release",
             "values.next().is_none().then_some(witness)", "Some(witness)"),
            ("only a single carried witness can be spent and forwarded unchanged under its peer release",
             "egress.admit_relay(self.release, self.cutoff).ok()?;", ""),
            ("only a single carried witness can be spent and forwarded unchanged under its peer release",
             "peer.answer(), &witness, anchor, monotonic", "peer.answer(), &witness, &RelayAnchor::sample(monotonic), monotonic"),
            ("the place census and placed read use their own authenticated connection",
             "answer.admit(&egress)", "Some(witness)"),
            ("the place census and placed read use their own authenticated connection",
             "peer.read_relay(self.ingress().ok_or_else(relay_read_deadline)?.pool())", "peer.read_relay(other_pool)"),
            ("the place census and placed read use their own authenticated connection",
             "                .and_then(|cutoff| cutoff.bounded_by(&authority))", "                "),
            ("a routed Changes batch carries the origin's fresh keeper witness of its own cutoff on every frame",
             "origin_witness(database.serving(), frames.cutoff())", "origin_witness(database.serving(), &window)"),
            ("a routed Changes batch carries the origin's fresh keeper witness of its own cutoff on every frame",
             "FeedWitness::Origin(_) => origin.clone(),", "FeedWitness::Origin(_) => None,"),
            ("every upstream Changes frame is released again under the meet of the witnesses it and its predecessors carried",
             "let judged = held.map_or(arrived, |held| held.meet(&arrived));", "let judged = arrived;"),
            ("every upstream Changes frame is released again under the meet of the witnesses it and its predecessors carried",
             "yield FeedFrame::Released(Cleared::relayed(vec![reply], &judged), release);", "yield FeedFrame::Control(reply);"),
            ("every upstream Changes frame is released again under the meet of the witnesses it and its predecessors carried",
             "session.answer(), &judged, &anchor, &ticks", "session.answer(), &judged, &RelayAnchor::sample(&ticks), &ticks"),
            ("the writer feed relay requests and spends per-frame witnesses from its anchor",
             "relayed_feed(Box::pin(replies), session,", "unchecked_feed(Box::pin(replies), session,"),
            ("the cached pool channel cannot reconnect under an earlier handshake proof",
             "!connection.closed.is_cancelled()", "true"),
            ("the cached pool channel cannot reconnect under an earlier handshake proof",
             "connection.relay_member(pool.as_str())?", "other.relay_member(pool.as_str())?"),
            ("a gRPC channel takes its one authenticated stream once and never redials",
             "stream.lock().unwrap_or_else(PoisonError::into_inner).take()", "redial()"),
            ("ingress spends each Changes frame through the pool channel that answered",
             "relayed_feed(Box::pin(stream), upstream.peer,", "relayed_feed(Box::pin(stream), other.peer,"),
            ("ingress requires one keeper witness on bounded adapter answers",
             "*response.body_mut() = Body::empty();", ""),
            ("ingress requires one keeper witness on bounded adapter answers",
             "if values.next().is_some() {", "if false {"),
            ("ingress requires one keeper witness on bounded adapter answers",
             "if bounded && !has_terminal_status(response.headers()) {", "if false {"),
            ("family steps and member exchanges spend the answering pool proof before forwarding",
             "let witness = self.fence_family_answer(&channel.peer, fence, witness, &anchor)?;", ""),
            ("family steps and member exchanges spend the answering pool proof before forwarding",
             "answer.admit(fence)", "Some(witness)"),
            ("a remote member page carries a release to the stream with its earlier cutoff",
             "egress.admit_relay(release, cutoff)", "Ok(())"),
            ("a remote member page carries a release to the stream with its earlier cutoff",
             "RelayAnswer::new(session, witness, anchor,", "RelayAnswer::new(session, witness, &RelayAnchor::sample(&self.monotonic),"),
            ("a remote descendant probe uses its own serving member",
             "self.member_delivery(&session, response.metadata(), &anchor)?", "unchecked()"),
        ):
            self.check_rejected_replacements("authz-read-release", law, original, (mutant,))
        self.check_forbidden_replacements(
            "authz-read-release", "a raw cutoff cannot enter stream egress", "impl StreamEgress {",
            ("impl StreamEgress { pub fn restrict(&self, cutoff: DeliveryCutoff) {}",),
        )

    def test_peer_io_lifetime_is_terminal(self):
        for law, original, mutant in (
            ("the earliest tick and checked wall remainder bound admission",
             "before.checked_add(remaining)", "after.checked_add(remaining)"),
            ("the earliest tick and checked wall remainder bound admission",
             "verify(&self, verified_at)?", "verify(&self, wall.now().to_system_time().unwrap())?"),
            ("observed expiry closes the exact handshake and cannot reopen",
             "if self.closed.is_cancelled() {\n            return false;\n        }", ""),
            ("observed expiry closes the exact handshake and cannot reopen",
             "|| !valid_wall(wall) || wall >= self.endpoint", "|| !valid_wall(wall) || wall > self.endpoint"),
            ("observed expiry closes the exact handshake and cannot reopen",
             "|| self.held.elapsed(clock) >= self.lifetime ", ""),
            ("terminal closure wakes the other I/O direction",
             "_ = closed.cancelled() => (),", ""),
            ("read, write, flush and shutdown all gate their actual I/O poll",
             "self.poll_peer_expiry(cx, true)?;\n        Pin::new(&mut *self.inner).poll_shutdown(cx)",
             "Pin::new(&mut *self.inner).poll_shutdown(cx)"),
            ("ingress verifies the presented client chain at the stream's paired sample",
             "self.clients.client(chain, now)?", "self.clients.client(chain, SystemTime::now())?"),
        ):
            self.check_rejected_replacements("peer-io-lifetime", law, original, (mutant,))

    def test_a_process_runs_and_writes_only_as_its_certificate_says(self):
        for law, original, mutant in (
            ("a process starts only under the role that its kind requires",
             "certified_as(&spec.role, &providers)?;", "let _ = certified_as(&spec.role, &providers);"),
            ("the check of a start reads the certificate and refuses",
             "if !certified.runs(process) {", "if false {"),
            ("a node and a worker start as writers",
             "(Role::Worker(_), Providers::Worker(_)) => ProcessKind::Worker,",
             "(Role::Worker(_), Providers::Worker(_)) => ProcessKind::Follower,"),
            ("a certificate's role is the one that its names state",
             "pool_role::stated(scope.pool.kind(), named, StatedAccess::from_uri_value(access))",
             "named.or(Some(PoolRole::of_pool(&scope.pool)))"),
            ("an issued certificate states the access of its role",
             "if let Some(access) = pool_role::access(subject.role) {", "if let Some(access) = Some(Access::Writer) {"),
            ("the right to write comes from the certificate's role",
             "crate::pool_role::may_write(self.role()).then(", "true.then("),
            ("a process advertises only what its certificate lets it run as",
             "if !certified.runs(self.process()) {", "if false {"),
        ):
            self.check_rejected_replacements("certificate-role", law, original, (mutant,))
