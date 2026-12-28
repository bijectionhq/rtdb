# RTDB database conformance

This crate is internal to RTDB.
Its only dependencies are `rtdb-client-api` and `rtdb-value`.
The embedded session test and the hosted Testkit test both call `check_database` on a fresh database.
The cases exercise reads at named cuts, submission decisions, recorded answer guards and whole-commit changes.

The native runners extend those cases with observations that the public database interface does not expose.
The embedded tests run the memory and recovery schedules.
The acceptance target owns the raw adapter, capability roster, refusal catalogue and family probes.

Run `cargo test --locked -p rtdb-embedded --test session embedded_database_contract` and `cargo test --locked -p rtdb-testkit --test hosted hosted_database_contract` for the shared contract.
Run `cargo test --locked -p rtdb-acceptance --test family_conformance` for the protocol and family cases.
With a disposable Atlas fixture, set `ATLAS_RTDB_FIXTURE` to its descriptor and run `cargo test --locked -p rtdb-acceptance --test family_conformance adapter_server -- --ignored`.
Atlas owns the upstream TLS connection, the disposable cell and cleanup.
The shared parent excludes terminal sealing and extra forks that would change its retention floor.
