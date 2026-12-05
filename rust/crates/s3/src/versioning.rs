use object_store::{Attribute, Attributes, path::Path};
use rtdb_unit_store::remote::ProviderVersioning;
use rtdb_value::position::S3ObjectNamespace;
use uuid::Uuid;

pub(crate) const S3_RETIREMENT_ATTRIBUTE: &str = "rtdb-retirement";

pub(crate) struct S3Versioning(pub S3ObjectNamespace);

impl ProviderVersioning for S3Versioning {
    fn namespace(&self) -> &S3ObjectNamespace { &self.0 }

    fn address(&self, path: &Path) -> (S3ObjectNamespace, String) {
        (self.0.clone(), path.to_string())
    }

    fn is_retirement_marker(&self, attributes: &Attributes) -> bool {
        attributes.get(&Attribute::Metadata(S3_RETIREMENT_ATTRIBUTE.into()))
            .and_then(|value| Uuid::parse_str(value.as_ref()).ok())
            .is_some_and(|token| !token.is_nil())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_nonzero_retirement_token_marks_an_s3_object() {
        let versioning = S3Versioning(S3ObjectNamespace { bucket: "cell".into(), endpoint: None, region: None });
        let mut attributes = Attributes::new();
        assert!(!versioning.is_retirement_marker(&attributes));
        for marker in ["invalid".to_owned(), Uuid::nil().simple().to_string()] {
            attributes.insert(Attribute::Metadata(S3_RETIREMENT_ATTRIBUTE.into()), marker.into());
            assert!(!versioning.is_retirement_marker(&attributes));
        }
        attributes.insert(Attribute::Metadata(S3_RETIREMENT_ATTRIBUTE.into()), Uuid::from_u128(1).simple().to_string().into());
        assert!(versioning.is_retirement_marker(&attributes));
    }
}
