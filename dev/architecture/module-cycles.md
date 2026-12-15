# Module cycles

## `rtdb-unit-store`

`artefact_io`, `passthrough`, `publication`, and `unit_store` implement the passive unit store's object I/O and publication path.
`UnitStore` uses local staging and claims when it seals and publishes objects, while artefact reads, plaintext writes, and claim publication and release call back through the same store for family routing and read admission.
A cut would require separating the local stager from the reserved-read helpers and giving claim and plaintext I/O a family-routing surface independent of the sealed-unit store.

## `rtdb-writer`

`opener`, `pipeline`, `reclaim`, and `runtime` assemble and operate the same database writer.
The opener constructs the ordered pipeline and supplies its reclaim port, while domain reclaim uses the opener to read a parked database's floor and the runtime installs capabilities backed by that same pipeline.
A cut would require a parked-floor reader that can be built independently of the writer and a runtime installation built from the stream's authenticated opening and follower services after the pipeline is constructed.
