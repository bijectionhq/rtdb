# Rust build blockers

## The collection and erasure audits collide on `DomainStorage`

`rust/crates/db/src/domain/collection.rs:925` and `rust/crates/db/src/domain/erasure.rs:564` fail with E0592 because both declare an inherent `DomainStorage::audit`.
`362cd1f7e9` added the collector's public audit, `2252ba41e5` added the competing content audit, and `cad4ea321e` changed the content audit's signature.
Options are to give the private erasure audit a distinct name or make it a module function with the same inputs.
Both options preserve the collector's public API and the erasure audit's coverage and failure checks.
