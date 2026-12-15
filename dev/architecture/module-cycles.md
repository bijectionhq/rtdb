# Module cycles

## `rtdb-unit-store`

`artefact_io`, `passthrough`, `publication`, and `unit_store` implement the passive unit store's object I/O and publication path.
`UnitStore` uses local staging and claims when it seals and publishes objects, while artefact reads, plaintext writes, and claim publication and release call back through the same store for family routing and read admission.
A cut would require separating the local stager from the reserved-read helpers and giving claim and plaintext I/O a family-routing surface independent of the sealed-unit store.
