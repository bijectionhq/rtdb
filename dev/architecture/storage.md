# Storage subsystem

Spec: [storage.allium](../../spec/storage.allium) · Lean namespace: `RTDB.Storage` · Crates: `rtdb-blob`, `rtdb-seal`, `rtdb-keys`, `rtdb-unit-store`, `rtdb-read-tiers`, `rtdb-scratch`, `rtdb-store`, `rtdb-store-fs`, `rtdb-s3`, `rtdb-gcs`, `rtdb-azure`.

## Scope and invariants

`rtdb-blob` defines the provider-neutral `BlobStore`, `BlobRetirement`, `ProviderProfile`, and disjoint `UnitSpace`/`ImmutableSpace`/`RegisterSpace`/`RetirementHandle` spaces.
`rtdb-seal` implements pure `Frames` and `Record` AEAD sealing with domain-separated `KeySource` and AAD `Binding`; `rtdb-keys` owns `KeyService`, dense per-database `DatabaseKeys`, publication `UnitKeyrings`, and protected-read tokens.
`rtdb-unit-store` consumes `OpenedProvider`'s private `UnitSpace` to seal, publish immutably, verify digests on read (`read_object` and `observe_object`), and settle `UploadIntent`s.
`rtdb-read-tiers` owns the sealed-byte disk cache and peer read tiers with no keys or plaintext; `rtdb-scratch` owns always-sealed local spill storage.
`rtdb-store` owns conditional directory registers: a `RegisterStore` holds one provider `RegisterSpace` (create-only `create`, tag-CAS `replace`, tagged delete), opened from a leaf provider (`rtdb-store-fs`, `rtdb-s3`, `rtdb-gcs`, `rtdb-azure`) wired only at Roots.
