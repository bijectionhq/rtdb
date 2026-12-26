//! Locale defaults, name resolution and statement identity.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn lookup<T>(user: Option<T>, path: Seq<T>) -> (Option<T>, Seq<T>) {
    (user, path)
}

pub open spec fn repath<T>(asker: (Option<T>, Seq<T>), path: Seq<T>) -> (Option<T>, Seq<T>) {
    (asker.0, path)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "en"@,
))]
pub(crate) fn root_language() -> &'static str {
    "en"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "US"@,
))]
pub(crate) fn root_region() -> &'static str {
    "US"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "public"@,
))]
pub(crate) fn default_schema() -> &'static str {
    "public"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == language, out.1 == region, out.2@.len() == 0, out.3@.len() == 0,
))]
pub(crate) fn locale_fields(language: String, region: String) -> (String, String, String, String) {
    (language, region, String::new(), String::new())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0, out.1@) == lookup(user, seq![schema]),
))]
pub(crate) fn public_lookup<T>(user: Option<T>, schema: T) -> (Option<T>, Vec<T>) {
    let mut path = Vec::new();
    path.push(schema);
    (user, path)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0, out.1@) == repath((user, _old_path@), replacement@),
))]
pub(crate) fn change_path<T>(user: Option<T>, _old_path: Vec<T>, replacement: Vec<T>) -> (Option<T>, Vec<T>) {
    (user, replacement)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 is None, out.1@.len() == 0,
))]
pub(crate) fn anonymous() -> (Option<String>, Vec<String>) {
    (None, Vec::new())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (principal, path, database, version),
))]
pub(crate) fn statement_identity<'a>(
    principal: Option<&'a str>, path: &'a [String], database: &'a str, version: &'a str,
) -> (Option<&'a str>, &'a [String], &'a str, &'a str) {
    (principal, path, database, version)
}

/// The server heading and the numeric setting describe the same PostgreSQL release.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == "PostgreSQL 16"@, out.1@ == "160000"@,
))]
pub(crate) fn postgres_version() -> (&'static str, &'static str) {
    ("PostgreSQL 16", "160000")
}

/// A caller takes at most this many Unicode scalars from the trimmed revision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (trimmed@ != ""@ && trimmed@ != "unknown"@),
    out matches Some(limit) ==> limit == 7,
))]
pub(crate) fn revision_limit(trimmed: &str) -> Option<usize> {
    if trimmed == "" || trimmed == "unknown" { None } else { Some(7) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn replacing_a_search_path_preserves_the_complete_statement_identity() {
    let (user, path) = public_lookup(Some("sam".to_owned()), default_schema().to_owned());
    let replacement = vec!["a".to_owned(), "b".to_owned(), "a".to_owned()];
    let (user, path) = change_path(user, path, replacement.clone());
    let identity = statement_identity(user.as_deref(), &path, "tenant", "server");
    assert_eq!(identity, (Some("sam"), replacement.as_slice(), "tenant", "server"));
    let (user, path) = anonymous();
    let identity = statement_identity(user.as_deref(), &path, "tenant", "server");
    assert_eq!(identity, (None, &[] as &[String], "tenant", "server"));
}
