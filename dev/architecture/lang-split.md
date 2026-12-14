# Splitting `rtdb-lang`

This is a historical record of the language split.
The current query engine compiles directly with Rust `regex` as described in [the crate taxonomy](README.md#5-query-engine).

This note records the crate split of `rtdb-lang` (`rust/crates/lang`) made on 2026-12-13.
Crates split for sharp, composable concepts, one concept per crate with dependencies pointing one way; every move is a pure equivalence change with a hard cutover.

## Module map

| Module | Concept | Imports within the crate | Users |
| --- | --- | --- | --- |
| `java_regex` (+ `failure`, `java_unicode`, `java_unicode_data`, `replacement`, `source`) | Java `java.util.regex` semantics over `fancy-regex`: pattern translation, Unicode 16.0 / Java 25 property tables, replacement templates, Java failure text | `errors` (7), `java_text` (4) | `regex` only |
| `java_text` (+ `iter`) | Java UTF-16 text carrier: `JavaString`, `JavaText`, unit and code-point iterators | `errors` (2) | `java_regex` only |
| `regex` | The query language's regex surface: `LIKE` translation, `RegexFlags`, the linear `RegexProgram`, `REGEXP_REPLACE` call admission | `errors`, `java_regex` | `functions::string`, `rtdb-eval`, `rtdb-query-operators` |
| `catalog`, `functions`, `aggregate`, `kernel`, `lift`, `cast`, `interval_cast`, `value_ops`, `types`, `series`, `context`, `env`, `pg_catalog`, `volatility`, `errors` | The single definition of the query language | each other | 13 crates |

`java_unicode_data.rs` is 85,294 of the crate's 98,265 lines.
Its header names a generator that is absent from RTDB.
The file moved byte for byte.

## Cycles

Within the language definition the non-test module graph has four two-module cycles: `catalog <-> aggregate`, `catalog <-> functions`, `kernel <-> lift` and `cast <-> value_ops`.
Each pair is one part of the definition seen from two sides (a catalog entry and its body, a kernel and its lift, a cast plan and the value operations it performs), so none is a concept boundary and the rest of `rtdb-lang` stays whole.

`java_regex` and `java_text` form a leaf: nothing in the crate reaches them except `regex`, and their only backward edges are to `errors`.

## Cuts

| Edge | Cut |
| --- | --- |
| `java_regex -> errors::{PATTERN_LIMIT, UNSUPPORTED_CONSTRUCT, INVALID_REPLACEMENT, ILLEGAL_ARGUMENT_EXCEPTION}` | The codes move down to the new crate's `errors`, their lowest raiser; `regex` names them from there. The code strings do not change. |
| `java_text -> errors::PATTERN_LIMIT` | Same code, same move. |
| `java_regex -> errors::OVERFLOW_ERROR` | Uses `rtdb_value::errors::OVERFLOW_ERROR`, the equal `Code` that `rtdb-value` already owns; `rtdb-lang` keeps its own for its other raisers. |
| `regex -> java_regex` | Becomes `rtdb-lang -> rtdb-java-regex`. The `QueryPattern` alias is removed and `rtdb-eval` names `rtdb_java_regex::Pattern`. |

`INVALID_FLAG`, `INVALID_PATTERN` and `REGEX_LIMIT` stay in `rtdb-lang`: only `regex` and `functions::string` raise them.

## Target crates

| Crate | Concept | Modules | Depends on |
| --- | --- | --- | --- |
| `rtdb-java-regex` (`rust/crates/java-regex`), Foundation | Java-compatible regular expressions and the Java UTF-16 text they match | `java_regex.rs` as `lib.rs`, its submodules at `src/`, `java_text`, a new `errors` holding the moved codes | `fancy-regex`, `regex-syntax`, `rtdb-budget`, `rtdb-value` |
| `rtdb-lang` | The single definition of the query language | everything else | `rtdb-java-regex` instead of `fancy-regex` and `regex-syntax` |

`java_text` stays inside `rtdb-java-regex`: its one consumer is the regex, and its size failure raises the regex's `pattern-limit` code, so it is not yet a concept of its own.
The `Shared Java text` section of `rust/crates/value/README.adoc`, which describes `java_text`, moves to the new crate's README.

The split is one batch.
`unicode-normalization` is declared by `rtdb-lang` and used by none of its modules; it is left for a separate tidy.
