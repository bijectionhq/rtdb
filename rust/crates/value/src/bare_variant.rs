//! A unit variant that refuses the fields it does not have.

use serde::{Deserialize, Deserializer};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoFields {}

/// Reads the content of a unit variant of an internally tagged enum, and refuses every field beside the tag.
///
/// serde skips such fields, although the enum says `deny_unknown_fields`: `{"kind":"all","only":["a"]}` would decode as `All`.
/// So each unit variant of an enum with `#[serde(tag = "..")]` states `#[serde(deserialize_with = "rtdb_value::bare_variant::alone")]`.
/// The encoding stays as it is.
pub fn alone<'de, D: Deserializer<'de>>(content: D) -> Result<(), D::Error> {
    NoFields::deserialize(content).map(|NoFields {}| ())
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
    enum Reach {
        #[serde(deserialize_with = "crate::bare_variant::alone")]
        Whole,
        Some { names: Vec<String> },
    }

    #[test]
    fn a_unit_variant_refuses_each_field_beside_its_tag() {
        assert_eq!(serde_json::to_string(&Reach::Whole).unwrap(), r#"{"kind":"whole"}"#);
        assert_eq!(serde_json::from_str::<Reach>(r#"{"kind":"whole"}"#).unwrap(), Reach::Whole);
        for refused in [r#"{"kind":"whole","names":["a"]}"#, r#"{"names":["a"],"kind":"whole"}"#, r#"{"kind":"whole","other":null}"#] {
            assert!(serde_json::from_str::<Reach>(refused).is_err(), "{refused}");
        }
        let some = Reach::Some { names: vec!["a".to_owned()] };
        assert_eq!(serde_json::from_str::<Reach>(r#"{"kind":"some","names":["a"]}"#).unwrap(), some);
    }
}
