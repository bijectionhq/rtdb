//! Secret positions in process YAML. Only the caller decides how to read a referenced value.

use std::path::PathBuf;
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};
use serde::Deserialize;
use serde_yaml::{Mapping, Value as Yaml, value::TaggedValue};

#[path = "secret_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod secret_step;

use secret_step::{self as step, Field, Node, Reference, Root, Scalar, Section, Source};

pub const INVALID_SECRET_REF: Code = Code::new("rtdb.deploy/secret-ref", Kind::Incorrect(IncorrectKind::Invalid));

/// The consumer of each explicitly declared reference in a secret field.
pub trait SecretVisitor {
    fn visit(&self, reference: &SecretRef, field: &mut Yaml) -> Result<()>;
}

/// The only configuration value that may reference external secret material: a file path or a variable in the
/// caller-supplied environment.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum SecretRef {
    /// Reads the secret from the UTF-8 file at this path (stripping one trailing line ending).
    File(PathBuf),
    /// Reads the secret from this variable name in the explicit environment map.
    Env(String),
}

impl SecretRef {
    /// Parses a YAML value in a secret position as a [`SecretRef`] (`!Env VAR`, `!File PATH`, `{env: VAR}`, or
    /// `{file: PATH}`). Plain strings and `null` return `Ok(None)`.
    pub fn from_yaml(value: &Yaml) -> Result<Option<Self>> {
        match step::reference(node(value)) {
            Reference::Plain => Ok(None),
            Reference::Tag(tagged) => Self::from_tagged(tagged).map(Some),
            Reference::Entry(entries) => Self::from_entry(entries).map(Some),
            Reference::Invalid => Err(invalid(NO_REFERENCE)),
        }
    }

    fn from_tagged(tagged: &TaggedValue) -> Result<Self> {
        let (source, entry) = step::from_tagged(tagged.tag.to_string().as_bytes(), &tagged.value)
            .ok_or_else(|| invalid(NO_REFERENCE))?;
        Self::named(source, entry, step::tag_expectation(source))
    }

    fn from_entry(entries: &Mapping) -> Result<Self> {
        let first = entries.iter().next().map(|(key, entry)| (key.as_str().map(str::as_bytes), entry));
        let (source, entry) = step::from_entry(first)
            .ok_or_else(|| invalid("A secret mapping must be either {env: NAME} or {file: PATH}"))?;
        Self::named(source, entry, step::key_expectation(source))
    }

    fn named(source: Source, value: &Yaml, expected: &'static str) -> Result<Self> {
        let scalar = step::scalar(node(value)).map(|scalar| {
            let text = match scalar {
                Scalar::Text(text) => text.to_owned(),
                Scalar::Boolean(value) => value.to_string(),
                Scalar::Number(value) => value.to_string(),
            };
            let length = text.trim().len();
            (text, length)
        });
        let (source, name) = step::named(source, scalar).ok_or_else(|| invalid(expected))?;
        Ok(match source {
            Source::Env => Self::Env(name),
            Source::File => Self::File(PathBuf::from(name)),
        })
    }
}

const NO_REFERENCE: &str = "A secret field must be a string, !Env/!File, or {env}/{file} SecretRef";

/// Visits [`SecretRef`] values ONLY in the secret fields of an `engine` YAML mapping (`authn` password and
/// clientSecret), and refuses `!Env` or `!File` tags on every non-secret field.
pub fn visit_engine_secrets(engine: &mut Yaml, visitor: &impl SecretVisitor) -> Result<()> {
    let null = engine.is_null();
    let mapping = match engine {
        Yaml::Mapping(root) => Some(root),
        _ => None,
    };
    match step::engine_root(null, mapping) {
        Root::Empty => Ok(()),
        Root::CheckTags => reject_secret_tags(engine, "engine"),
        Root::Sections(root) => visit_sections(root, visitor),
    }
}

fn visit_sections(root: &mut Mapping, visitor: &impl SecretVisitor) -> Result<()> {
    for (key, value) in root.iter_mut() {
        match step::section(key.as_str()) {
            Section::Authn => visit_authn(value, visitor)?,
            Section::Named(name) => reject_secret_tags(value, name)?,
            Section::Unnamed => reject_secret_tags(value, "engine")?,
        }
    }
    Ok(())
}

pub fn visit_authn(value: &mut Yaml, visitor: &impl SecretVisitor) -> Result<()> {
    let Yaml::Tagged(tagged) = value else {
        return reject_secret_tags(value, "authn");
    };
    visit_mapping_secrets(&mut tagged.value, &tagged.tag.to_string(), visitor)
}

fn visit_mapping_secrets(value: &mut Yaml, tag: &str, visitor: &impl SecretVisitor) -> Result<()> {
    let Yaml::Mapping(entries) = value else {
        return reject_secret_tags(value, "authn");
    };
    for (key, entry) in entries.iter_mut() {
        visit_field(step::field(tag, key.as_str()), entry, visitor)?;
    }
    Ok(())
}

fn visit_field(field: Field<'_>, entry: &mut Yaml, visitor: &impl SecretVisitor) -> Result<()> {
    match field {
        Field::Secret => visit_secret(entry, visitor),
        Field::Named(name) => reject_secret_tags(entry, &format!("authn.{name}")),
        Field::Unnamed => reject_secret_tags(entry, "authn"),
    }
}

fn visit_secret(entry: &mut Yaml, visitor: &impl SecretVisitor) -> Result<()> {
    match SecretRef::from_yaml(entry)? {
        Some(reference) => visitor.visit(&reference, entry),
        None => Ok(()),
    }
}

fn reject_secret_tags(value: &Yaml, path: &str) -> Result<()> {
    match value {
        Yaml::Tagged(tagged) => reject_tagged(tagged, path),
        Yaml::Sequence(items) => reject_items(items, path),
        Yaml::Mapping(entries) => reject_entries(entries, path),
        _ => Ok(()),
    }
}

fn reject_tagged(tagged: &TaggedValue, path: &str) -> Result<()> {
    if step::forbidden_tag(tagged.tag.to_string().as_bytes()) {
        return Err(invalid(format!(
            "Only Secret fields may use SecretRef ({}); '{path}' is not a secret field",
            tagged.tag,
        )));
    }
    reject_secret_tags(&tagged.value, path)
}

fn reject_items(items: &[Yaml], path: &str) -> Result<()> {
    for (index, item) in items.iter().enumerate() {
        reject_secret_tags(item, &format!("{path}[{index}]"))?;
    }
    Ok(())
}

fn reject_entries(entries: &Mapping, path: &str) -> Result<()> {
    for (key, entry) in entries {
        let child = match key.as_str() {
            Some(name) => format!("{path}.{name}"),
            None => path.to_owned(),
        };
        reject_secret_tags(entry, &child)?;
    }
    Ok(())
}

fn node(value: &Yaml) -> Node<&str, &serde_yaml::Number, &TaggedValue, &Mapping> {
    match value {
        Yaml::Null => Node::Null,
        Yaml::String(text) => Node::Text(text),
        Yaml::Bool(value) => Node::Boolean(*value),
        Yaml::Number(number) => Node::Number(number),
        Yaml::Sequence(_) => Node::Sequence,
        Yaml::Tagged(tagged) => Node::Tagged(tagged),
        Yaml::Mapping(entries) => Node::Mapping(entries.len(), entries),
    }
}

pub fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(INVALID_SECRET_REF, message)
}

/// Returns the secret text without one trailing line ending.
pub fn file_value(raw: &str) -> &str {
    raw.split_at(step::secret_length(raw.as_bytes())).0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tag_and_mapping_preserve_the_same_source_and_untrimmed_name() {
        let read = |s: &str| SecretRef::from_yaml(&serde_yaml::from_str(s).unwrap());
        for text in ["!Env ' NAME '", "{env: ' NAME '}"] {
            assert_eq!(read(text).unwrap(), Some(SecretRef::Env(" NAME ".into())));
        }
        for text in ["!File ' path '", "{file: ' path '}"] {
            assert_eq!(read(text).unwrap(), Some(SecretRef::File(" path ".into())));
        }
        for text in ["{1: a}", "{Env: a}", "!env a", "!File ' '", "{env: []}"] {
            assert_eq!(read(text).unwrap_err().code, INVALID_SECRET_REF, "{text}");
        }
    }

    struct WriteName;

    impl SecretVisitor for WriteName {
        fn visit(&self, reference: &SecretRef, field: &mut Yaml) -> Result<()> {
            let SecretRef::Env(name) = reference else { panic!("expected an environment reference") };
            *field = Yaml::String(name.clone());
            Ok(())
        }
    }

    #[test]
    fn only_a_reference_payload_accepts_a_boolean_or_number_as_text() {
        let read = |s: &str| SecretRef::from_yaml(&serde_yaml::from_str(s).unwrap());
        assert_eq!(read("env: true").unwrap(), Some(SecretRef::Env("true".into())));
        assert_eq!(read("file: 42").unwrap(), Some(SecretRef::File("42".into())));
        assert_eq!(read("env: ' NAME '").unwrap(), Some(SecretRef::Env(" NAME ".into())));
        for value in ["true", "42", "env: null", "file: '  '", "env: !File p", "{}", "{env: A, file: b}"] {
            assert_eq!(read(value).unwrap_err().code, INVALID_SECRET_REF, "{value}");
        }
    }

    #[test]
    fn only_the_providers_own_secret_field_reaches_the_visitor() {
        for (tag, field) in [("SingleRootUser", "password"), ("OpenIdConnect", "clientSecret")] {
            let mut engine: Yaml = serde_yaml::from_str(&format!("authn: !{tag} {{{field}: !Env NAME}}")).unwrap();
            visit_engine_secrets(&mut engine, &WriteName).unwrap();
            let Yaml::Tagged(authn) = &engine["authn"] else { panic!("expected a tagged provider") };
            assert_eq!(authn.value[field].as_str(), Some("NAME"));
        }
        for document in [
            "authn: !SingleRootUser {clientSecret: !Env NAME}",
            "authn: !OpenIdConnect {password: !Env NAME}",
            "authn: !Unknown {password: !Env NAME}",
            "authn: {password: !Env NAME}",
            "other: !SingleRootUser {password: !Env NAME}",
            "other: [!Wrapper {nested: !File path}]",
            "[!Env NAME]",
            "{1: !Env NAME}",
            "authn: !SingleRootUser {1: !Env NAME}",
        ] {
            let mut engine: Yaml = serde_yaml::from_str(document).unwrap();
            assert_eq!(visit_engine_secrets(&mut engine, &WriteName).unwrap_err().code, INVALID_SECRET_REF, "{document}");
        }
    }
}
