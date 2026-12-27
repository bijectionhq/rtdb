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
    let page = |names: &[&str], more: bool| bijection_object_store::s3::Page {
        keys_with_metadata: names.iter().map(|name| bijection_object_store::s3::ListedObject {
            key: (*name).into(), size: None, e_tag: None,
        }).collect(),
        next: more.then(|| bijection_object_store::s3::Continuation::new("next").unwrap()),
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

#[tokio::test]
async fn declared_loss_reads_only_complete_history_objects() {
    use aws_sdk_s3::{config::{BehaviorVersion, Region}, primitives::SdkBody};
    use aws_smithy_runtime_api::{
        client::{
            http::{HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn},
            orchestrator::{HttpRequest, HttpResponse},
        },
        http::StatusCode,
    };

    #[derive(Debug)]
    struct History(u16);
    impl HttpConnector for History {
        fn call(&self, _: HttpRequest) -> HttpConnectorFuture {
            let mut response = HttpResponse::new(StatusCode::try_from(self.0).unwrap(), SdkBody::from("history"));
            response.headers_mut().insert("content-length", "7");
            HttpConnectorFuture::new(async move { Ok(response) })
        }
    }

    for status in [200, 206] {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("fixture", "secret", None, None, "test"))
            .http_client(http_client_fn(move |_, _| SharedHttpConnector::new(History(status))))
            .build();
        let reader = HistoryReader { client: aws_sdk_s3::Client::from_conf(config), bucket: "lost-history".into() };
        let result = reader.get("recovery/source/cut/database/image").await;
        if status == 200 {
            assert_eq!(result.unwrap(), b"history");
        } else {
            assert_eq!(result.unwrap_err().code, crate::errors::RECOVERY_READER);
        }
    }
}
