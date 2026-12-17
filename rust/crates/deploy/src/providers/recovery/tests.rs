use super::*;

#[test]
fn the_reader_session_policy_grants_only_the_admitted_prefix_before_its_expiry() {
    let reader = DeclaredLossReader {
        role_arn: "arn:aws:iam::123456789012:role/rtdb-loss/operation".into(),
        bucket: "lost-history".into(),
        region: "eu-west-1".into(),
    };
    let policy: serde_json::Value =
        serde_json::from_str(&session_policy(&reader, "recovery/source/cut", "2026-12-15T10:00:00Z").unwrap()).unwrap();
    let statements = policy["Statement"].as_array().unwrap();
    assert_eq!(statements.len(), 3);
    assert_eq!(statements[0]["Action"], "s3:GetObject");
    assert_eq!(statements[0]["Resource"], "arn:aws:s3:::lost-history/recovery/source/cut/*");
    assert_eq!(statements[0]["Condition"]["DateLessThan"]["aws:CurrentTime"], "2026-12-15T10:00:00Z");
    assert_eq!(statements[1]["Action"], "s3:ListBucket");
    assert_eq!(statements[1]["Resource"], "arn:aws:s3:::lost-history");
    assert_eq!(statements[1]["Condition"]["StringLike"]["s3:prefix"], "recovery/source/cut/*");
    assert_eq!(statements[1]["Condition"]["DateLessThan"]["aws:CurrentTime"], "2026-12-15T10:00:00Z");
    assert_eq!(statements[2]["Action"], "kms:Decrypt");
    assert_eq!(statements[2]["Condition"]["StringLike"]["kms:ViaService"], "s3.eu-west-1.*");
    assert_eq!(statements[2]["Condition"]["StringEquals"]["kms:EncryptionContext:aws:s3:arn"], "arn:aws:s3:::lost-history");
    assert_eq!(statements[2]["Condition"]["DateLessThan"]["aws:CurrentTime"], "2026-12-15T10:00:00Z");
    let unpartitioned = DeclaredLossReader { role_arn: "arn::iam::1:role/rtdb-loss/x".into(), ..reader };
    assert!(session_policy(&unpartitioned, "recovery/source/cut", "2026-12-15T10:00:00Z").is_err());
}

#[test]
fn only_no_such_key_or_an_exact_listing_without_the_key_reads_as_missing() {
    assert_eq!(unread(Some(404), true), Unread::Missing);
    assert_eq!(unread(Some(403), false), Unread::Denied);
    assert_eq!(unread(Some(403), true), Unread::Denied);
    for status in [Some(500), Some(503), None] {
        assert_eq!(unread(status, true), Unread::Unavailable, "{status:?}");
    }
    for status in [Some(500), Some(503), Some(404), None] {
        assert_eq!(unread(status, false), Unread::Unavailable, "{status:?}");
    }
    let locator = "recovery/source/cut/database/image";
    let page = |names: &[&str], more: bool| logkeeper_net::Page {
        keys_with_metadata: names.iter().map(|name| logkeeper_net::ListedObject {
            key: (*name).into(), size: None, e_tag: None,
        }).collect(),
        next: more.then(|| logkeeper_net::Continuation::new("next").unwrap()),
    };
    let sibling = "recovery/source/cut/database/image-2";
    assert!(listed_exactly(&page(&[locator], true), locator).unwrap());
    assert!(!listed_exactly(&page(&[], false), locator).unwrap());
    assert!(!listed_exactly(&page(&[sibling], true), locator).unwrap());
    for invalid in [page(&[], true), page(&["unrelated"], false), page(&[locator, sibling], false)] {
        assert_eq!(listed_exactly(&invalid, locator).unwrap_err().code, crate::errors::RECOVERY_READER);
    }
    assert_eq!(missing(locator).code, crate::errors::RECOVERY_OBJECT_MISSING);
}
