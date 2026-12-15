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
    assert_eq!(statements.len(), 2);
    assert_eq!(statements[0]["Action"], "s3:GetObject");
    assert_eq!(statements[0]["Resource"], "arn:aws:s3:::lost-history/recovery/source/cut/*");
    assert_eq!(statements[0]["Condition"]["DateLessThan"]["aws:CurrentTime"], "2026-12-15T10:00:00Z");
    assert_eq!(statements[1]["Action"], "kms:Decrypt");
    assert_eq!(statements[1]["Condition"]["StringLike"]["kms:ViaService"], "s3.eu-west-1.*");
    assert_eq!(statements[1]["Condition"]["StringEquals"]["kms:EncryptionContext:aws:s3:arn"], "arn:aws:s3:::lost-history");
    assert_eq!(statements[1]["Condition"]["DateLessThan"]["aws:CurrentTime"], "2026-12-15T10:00:00Z");
    let unpartitioned = DeclaredLossReader { role_arn: "arn::iam::1:role/rtdb-loss/x".into(), ..reader };
    assert!(session_policy(&unpartitioned, "recovery/source/cut", "2026-12-15T10:00:00Z").is_err());
}
