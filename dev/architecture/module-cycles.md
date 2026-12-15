# Module cycles

## `rtdb-unit-store`

`artefact_io`, `passthrough`, `publication`, and `unit_store` implement the passive unit store's object I/O and publication path.
`UnitStore` uses local staging and claims when it seals and publishes objects, while artefact reads, plaintext writes, and claim publication and release call back through the same store for family routing and read admission.
A cut would require separating the local stager from the reserved-read helpers and giving claim and plaintext I/O a family-routing surface independent of the sealed-unit store.

## `rtdb-writer`

`opener`, `pipeline`, `reclaim`, and `runtime` assemble and operate the same database writer.
The opener constructs the ordered pipeline and supplies its reclaim port, while domain reclaim uses the opener to read a parked database's floor and the runtime installs capabilities backed by that same pipeline.
A cut would require a parked-floor reader that can be built independently of the writer and a runtime installation built from the stream's authenticated opening and follower services after the pipeline is constructed.

## `rtdb-cell`

The remaining cycle joins `agent`, `node_dues`, and `peer` in the serving node's dispatch of admitted peer requests and durable timer work.
`Agent` assembles the node's due executor and uses peer dispatch for remote writers, while the due executor calls the agent's `Mover` to find and reach the writer that can carry out an already claimed job.
The peer listener's node handler admits sessions through `Agent` and runs requests against the same writer and residency state.
A cut requires a node composition boundary that owns authenticated request admission and assembles the peer and due endpoints over writer-job dispatch whose inputs include the claimed job and resolved writer.

## `rtdb-tx`

`adapter`, `family`, `index_derive`, `ledger`, `publication`, `request`, `time_window`, `transact`, and `typed` implement the ordered transaction and its replay.
Request encoding and publication share the admitted operations and fence evidence, the retry ledger reads the receipt from the transaction's predecessor, and window admission projects the concrete guarded write.
The same settlement derives typed and SQL index updates against one predecessor, including the text epochs it advances or retires.
A cut would require independently constructible request and receipt values with their canonical encoding, plus a shared index settlement that composes typed and SQL derivation at the same predecessor.

## `rtdb-fold-persisted`

`catalog`, `census`, `durable_roots`, `head`, `head_extension`, `history`, `index`, `meta`, `persisted`, `read`, and `snapshot` cooperate to open, advance, and read an authenticated database head.
Catalog opening constructs the head from a durable root and the schema inventory, while the head and its history registers apply catalog changes and rebuild census from the same persisted rows that support reads.
A cut would require root and checkpoint admission to produce an independently opened catalog and register image, and census reconstruction and index repair to consume captured row sources independently of the assembled head.
