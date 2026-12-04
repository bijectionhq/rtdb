# Proof trace

| Obligation | Production correspondence | Lean theorem |
| --- | --- | --- |
| P2 `RecordCustodyIndex` | `format/src/custody_index.rs` `with_page` and `with`, and `format/src/metadata.rs` `LeafMetadata::measure` and `MetadataBuilder::write_leaf` | `file_never_omits_group`, `file_is_any_iff_over_bound` |
| P2 `CustodyIndexNeverASubset` | `format/src/custody_index.rs` `of_file` and `Summary::custody`, and `index/src/catalog` `TableCat::custody` and `BoundedCatalog::put_table` | `missing_index_is_any`, `table_covers_each_live_file`, `any_live_file_makes_table_any`, `table_records_known_live_files` |

P2 lives in `RTDB.Repr.Catalog.CustodyIndex`.
Its page input is the sequence of custody groups projected from put cells by `with_page`.
Its file input is the sequence of successfully written pages, and its table input is the sequence of descriptors enumerated by `live_files`.
The model represents each group's identity by equality and each listing by its membership, independent of wire order.
The correspondence to Arrow projection, descriptor decoding, and catalog persistence is by source review.

The Lean controls are `truncate_at_limit_loses_a_group`, `dropping_a_live_file_loses_its_group`, and `reading_missing_as_empty_loses_a_possible_group`.
