use rtdb_java_date::java_text::JavaString;
use super::owned::Values;

pub(in crate::registry) struct SchemaString {
    pub(in crate::registry) schema_type: Option<JavaString>,
    pub(in crate::registry) schema: Option<JavaString>,
    pub(in crate::registry) references: Option<Values<Option<Reference>>>,
    pub(in crate::registry) metadata: Option<Metadata>,
    pub(in crate::registry) rule_set: Option<RuleSet>,
    pub(in crate::registry) schema_tags: Option<Values<Option<SchemaTags>>>,
    pub(in crate::registry) max_id: Option<i32>,
}

#[cfg(test)]
pub(in crate::registry) struct Schema {
    pub(in crate::registry) subject: Option<JavaString>,
    pub(in crate::registry) version: Option<i32>,
    pub(in crate::registry) id: Option<i32>,
    pub(in crate::registry) schema_type: Option<JavaString>,
    pub(in crate::registry) references: Option<Values<Option<Reference>>>,
    pub(in crate::registry) metadata: Option<Metadata>,
    pub(in crate::registry) rule_set: Option<RuleSet>,
    pub(in crate::registry) schema: Option<JavaString>,
    pub(in crate::registry) schema_tags: Option<Values<Option<SchemaTags>>>,
}

pub(in crate::registry) struct Reference {
    pub(in crate::registry) name: Option<JavaString>,
    pub(in crate::registry) subject: Option<JavaString>,
    pub(in crate::registry) version: Option<i32>,
}

pub(in crate::registry) struct StringSet { pub(in crate::registry) values: Values<Option<JavaString>>, pub(in crate::registry) sorted: bool }
pub(in crate::registry) struct Properties { pub(in crate::registry) values: Values<(JavaString, Option<JavaString>)>, pub(in crate::registry) sorted: bool }
pub(in crate::registry) struct Tags { pub(in crate::registry) values: Values<(JavaString, Option<StringSet>)>, pub(in crate::registry) sorted: bool }

pub(in crate::registry) struct Metadata {
    pub(in crate::registry) tags: Option<Tags>,
    pub(in crate::registry) properties: Option<Properties>,
    pub(in crate::registry) sensitive: Option<StringSet>,
}

pub(in crate::registry) struct RuleSet {
    pub(in crate::registry) migration_rules: Option<Values<Option<Rule>>>,
    pub(in crate::registry) domain_rules: Option<Values<Option<Rule>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::registry) enum RuleKind { Transform, Condition }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::registry) enum RuleMode { Upgrade, Downgrade, UpDown, Write, Read, WriteRead }

pub(in crate::registry) struct Rule {
    pub(in crate::registry) name: Option<JavaString>,
    pub(in crate::registry) doc: Option<JavaString>,
    pub(in crate::registry) kind: Option<RuleKind>,
    pub(in crate::registry) mode: Option<RuleMode>,
    pub(in crate::registry) rule_type: Option<JavaString>,
    pub(in crate::registry) tags: Option<StringSet>,
    pub(in crate::registry) params: Option<Properties>,
    pub(in crate::registry) expr: Option<JavaString>,
    pub(in crate::registry) on_success: Option<JavaString>,
    pub(in crate::registry) on_failure: Option<JavaString>,
    pub(in crate::registry) disabled: bool,
}

pub(in crate::registry) struct SchemaTags {
    pub(in crate::registry) entity: Option<SchemaEntity>,
    pub(in crate::registry) tags: Option<Values<Option<JavaString>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::registry) enum EntityType { Record, Field }
pub(in crate::registry) struct SchemaEntity {
    pub(in crate::registry) path: Option<JavaString>,
    pub(in crate::registry) entity_type: Option<EntityType>,
    pub(in crate::registry) normalized_path: JavaString,
}
