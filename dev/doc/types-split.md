# Shared types ownership cut

W5a is complete.
`rtdb-types` was removed from the workspace and consumers import each contract from its owner.
The cell calls the domain's injected collection implementation and the session calls the injected write resolver through the transaction batch port.
The normal dependency graph stays within the programme's depth-11 bound.

| Former modules | Owner |
| --- | --- |
| `affinity`, `calendar`, `calendar_value`, `clojure_hash`, `decimal_arrow`, `decimal_float`, `decimal_text`, `epoch_timestamp`, `error`, `float_text`, `instant_text`, `interval_step`, `list_value`, `logical`, `murmur3`, `numeric`, `numeric_list`, `ordered`, `ordered_hex`, `pg`, `scalar_list`, `spatial_geometry`, `time`, `timestamp`, `transit_value`, `type_edn`, `tzdb`, `uri`, `utf8`, `value`, `zone` | `rtdb-value`. Arrow arrays and packed values opt in through `arrow`. |
| `allocation`, `future`, `kernel`, `lru`, `memory`, `runtime`, `version`, `HostClock` | `rtdb-budget`. This includes the allocation overflow anomaly, the typed-handle IID port and `EraseBy`. |
| The kernel's `LabelScope` | `rtdb-value::labels` owns the visibility scope shared by query, token and transaction admission. |
| `position` and the kernel's `Pos` and `WireBasis` | `rtdb-value::position` owns transaction and wire coordinates and physical publications. `rtdb-budget::position` owns packed log positions and catalog coordinates. `rtdb-s3::tombstone_target` owns S3 tombstone conditions. |
| `page_layout`, `copy_format`, `frame_digest`, `object_keys` | `rtdb-budget::page_layout` owns the passive page geometry shared by cryptography and columnar code. `rtdb-columnar` computes layouts and owns COPY selections, page digests and file keys. |
| `applied_cut`, `deadline`, `feed_key`, `fence_backed`, `frame_header`, `log_address`, `lost_end`, `seal_pack`, `sealed_frame`, `terminal_memo`, `writer_seal` | `rtdb-log` owns records and evidence verification. Format owns the durable restore payload and the transaction layer authenticates it through the log before replay. |
| `store` and its `append`, `error`, `hold`, `key`, `page_view`, `read`, `read::range`, `scope`, `scope::prefix` and `writer` modules, `store_watch_drain`, `tenant_access` | `rtdb-store`, with tenant policy in the named registration. The Store source-watch register serializes a typed payload supplied by its caller. |
| `capability` and its tests | `rtdb-identity::capability`. The cell owns the grant-root register's typed codec and transitions. The host assembles the keeper transport. |
| `id`, `lineage` | `rtdb-value` owns passive identities and the derived statistics seed. `rtdb-keys::lineage` owns derivation, lineage secrets and table IIDs. The fold owns ancestor state, Store owns the drop-label bound, and the cell owns deployment name validation. |
| `read_tokens`, `plaintext_delivery` | `rtdb-keys` owns token and plaintext-release contracts. Physical envelope codecs and keyring state live with the `rtdb-unit-store` that operates them. |
| `catalog`, `relation_types`, `term`, `source` | `rtdb-format` owns catalog entries, schema merging, replica terms, persisted source bindings and cursors, and internal table names shared by its encoders. Kafka Connect owns source settings and passes the properties and path to the transport. |
| `adapter`, `adapter_erase`, `transaction_api`, `transaction_api::request`, `transaction_api::settlement`, `transaction_api::submission`, `transaction_api::workload` | `rtdb-tx` owns admission, receipts and workload authority. Reclaim owns erasure receipt state, budget owns deadlines and allocation overflow, and keys owns the original family's claim scope. |
| `custody_release`, `erase_predicate`, `range_evidence`, `scoped_hold` | `rtdb-fold-persisted` owns the passive fold inputs and evidence. Keys owns the erased-key refusal. |
| `rtdb_v1` | Native API owns query capability names, log owns cut selection, and keys owns claims and branch-name validation. Format owns the written-basis column, the fold owns valid-time selectors and custody and ranked build records, and transaction admission owns ranked declaration authority. |
| `object_sort`, `text_fingerprint` | `rtdb-query-operators` and `rtdb-text`, respectively. |
| `lib`, `readset` and its tests | Removed. |

Search staging had already moved to `rtdb-unit-store` before the cut.
The source watch, restore envelope, grant roots, custody records and log seals retain their existing wire layouts and register keys.
