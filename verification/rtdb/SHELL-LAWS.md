# Shell laws

The live shells, the rules for a reviewed shell, and why a rule moved, changed or was retired.
A rule whose whole mechanism is deleted needs no entry: the commit that deletes both is its record.
The lists of rules that left with the sharded writer, and the audits of `ec352c5cfc` and `d3b8d044b9`, are in [the revision before they were cut](https://github.com/bijectionhq/rtdb/blob/f62204ad3a/verification/rtdb/SHELL-LAWS.md).

## Live shells

What each shell requires and forbids today, and the crates it reads.
Every section after this one records what became of an earlier law at the commit it names. It does not list the live laws.

<!-- begin index: live-shells. verification/rtdb/proof_index.py --write renders it from verification/rtdb/shells/*.json. Do not edit it by hand. -->

| Shell | Required laws | Forbidden forms | Structural checks | Reads |
| --- | ---: | ---: | --- | --- |
| [`adapter-controls`](shells/adapter-controls.json) | 23 | 3 | - | `adapter-services`, `erasure` |
| [`adapter-erase`](shells/adapter-erase.json) | 12 | 0 | - | `adapter-services`, `database`, `query`, `writer` |
| [`adapter-evidence`](shells/adapter-evidence.json) | 45 | 0 | - | `adapter-api`, `client`, `frame-evidence` |
| [`adapter-judge-step`](shells/adapter-judge-step.json) | 29 | 0 | - | `adapter-services`, `query`, `submit`, `tx` |
| [`adapter-read-witness`](shells/adapter-read-witness.json) | 23 | 0 | - | `adapter-api`, `client-api`, `client` |
| [`adapter-window`](shells/adapter-window.json) | 4 | 0 | - | `query`, `submit`, `tx` |
| [`adopted-census`](shells/adopted-census.json) | 16 | 0 | - | `erase-ledger`, `fold-persisted`, `tx`, `writer` |
| [`adopted-replay`](shells/adopted-replay.json) | 3 | 0 | - | `tx` |
| [`aligned-directory`](shells/aligned-directory.json) | 13 | 0 | - | `storage-encoding` |
| [`aligned-switch`](shells/aligned-switch.json) | 1 | 0 | - | `tx` |
| [`anchored-receipts`](shells/anchored-receipts.json) | 47 | 1 | - | `database`, `fold-core`, `fold-persisted`, `storage-encoding`, `tx-contract`, `tx-derive`, `tx`, `writer` |
| [`answer-guard`](shells/answer-guard.json) | 168 | 0 | - | `adapter-api`, `adapter-feeds`, `adapter-services`, `blob`, `cell`, `database`, `domain`, `erasure`, `fold-persisted`, `index-witness`, `log`, `query`, `read`, `reclaim-ledger`, `storage-encoding`, `tx-derive`, `tx`, `unit-store`, `writer` |
| [`answer-owners`](shells/answer-owners.json) | 7 | 0 | - | `adapter-feeds`, `fold-persisted`, `query`, `tx` |
| [`append-witness`](shells/append-witness.json) | 3 | 0 | - | `writer` |
| [`appended-nothing`](shells/appended-nothing.json) | 6 | 0 | - | `adapter-services`, `tx-contract`, `tx-derive`, `writer` |
| [`archive-floor-coordinates`](shells/archive-floor-coordinates.json) | 8 | 0 | - | `reclaim-ledger` |
| [`arrow-buffer-layout`](shells/arrow-buffer-layout.json) | 17 | 0 | - | `format`, `grpc`, `ipc`, `pgwire` |
| [`atomic-add`](shells/atomic-add.json) | 3 | 0 | - | `query`, `tx` |
| [`authz-admin-work-classes`](shells/authz-admin-work-classes.json) | 5 | 0 | - | `adapter-services`, `host-config`, `host` |
| [`authz-authority-cut`](shells/authz-authority-cut.json) | 42 | 0 | - | `auth`, `aws/terraform`, `cell-records`, `cell-registers`, `cell`, `host`, `iam`, `register-schema`, `session`, `trust` |
| [`authz-client-admission-commitment`](shells/authz-client-admission-commitment.json) | 2 | 0 | - | `tx` |
| [`authz-client-admission-ingress`](shells/authz-client-admission-ingress.json) | 3 | 1 | - | `adapter-services`, `host`, `native-api` |
| [`authz-client-admission`](shells/authz-client-admission.json) | 1 | 0 | - | `adapter-services` |
| [`authz-configured-construction`](shells/authz-configured-construction.json) | 7 | 1 | - | `auth`, `host` |
| [`authz-copy-export-actor`](shells/authz-copy-export-actor.json) | 4 | 0 | - | `trust` |
| [`authz-copy-export-authority`](shells/authz-copy-export-authority.json) | 4 | 0 | - | `trust` |
| [`authz-copy-publication`](shells/authz-copy-publication.json) | 2 | 0 | - | `cell`, `trust` |
| [`authz-deny-by-default`](shells/authz-deny-by-default.json) | 82 | 4 | - | `adapter-services`, `auth`, `cell-records`, `cell-registers`, `cell`, `crypto`, `database`, `domain`, `ffi-core`, `flight-sql`, `history`, `host-config`, `host`, `observe`, `query`, `session`, `sql`, `trust` |
| [`authz-embedded-work-classes`](shells/authz-embedded-work-classes.json) | 14 | 0 | - | `ffi-core`, `session` |
| [`authz-erasure`](shells/authz-erasure.json) | 21 | 0 | - | `adapter-services`, `cell`, `session`, `sql`, `trust` |
| [`authz-event-custody`](shells/authz-event-custody.json) | 10 | 0 | - | `fold-persisted`, `format`, `maintenance` |
| [`authz-feed-admission`](shells/authz-feed-admission.json) | 1 | 0 | - | `adapter-services` |
| [`authz-member-actor`](shells/authz-member-actor.json) | 2 | 0 | - | `adapter-api`, `crypto` |
| [`authz-ordered-admission`](shells/authz-ordered-admission.json) | 6 | 0 | - | `fold-persisted`, `tx` |
| [`authz-read-release`](shells/authz-read-release.json) | 103 | 4 | - | `adapter-services`, `cell-ingress`, `cell`, `database`, `fold-contract`, `grpc-transport`, `grpc`, `identity`, `native-api`, `pgwire`, `query`, `session`, `trust`, `verification/authz`, `writer` |
| [`authz-receipt-birth`](shells/authz-receipt-birth.json) | 68 | 3 | - | `cell-membership`, `cell-records`, `cell-registers`, `cell`, `domain`, `host`, `iam`, `maintenance`, `native-api`, `session`, `writer`, every crate |
| [`authz-receipt-f2`](shells/authz-receipt-f2.json) | 2 | 0 | - | `domain`, `trust` |
| [`authz-release-notes`](shells/authz-release-notes.json) | 2 | 0 | - | `rust/release` |
| [`authz-root-observation-cell`](shells/authz-root-observation-cell.json) | 4 | 0 | - | `auth`, `cell-registers` |
| [`authz-signed-pools`](shells/authz-signed-pools.json) | 8 | 0 | - | `adapter-services`, `trust` |
| [`authz-write-admission-evidence`](shells/authz-write-admission-evidence.json) | 8 | 0 | - | `domain` |
| [`automatic-expiry`](shells/automatic-expiry.json) | 10 | 1 | - | `fold-persisted`, `writer` |
| [`aws-credential-composition`](shells/aws-credential-composition.json) | 3 | 3 | - | `**`, `identity-aws` |
| [`aws-sdk-https`](shells/aws-sdk-https.json) | 0 | 2 | `cargo_aws_https` | `**/Cargo.toml` |
| [`binding-cross-owner`](shells/binding-cross-owner.json) | 3 | 0 | - | `adapter-api`, `tx` |
| [`birth-audience`](shells/birth-audience.json) | 20 | 0 | - | `cell-registers`, `cell`, `domain`, `dr-recovery`, `history` |
| [`birth-compose`](shells/birth-compose.json) | 1 | 0 | - | `fold-persisted` |
| [`birth-root-coordinates`](shells/birth-root-coordinates.json) | 36 | 1 | - | `cell`, `fold-persisted`, `tx`, `writer` |
| [`bound-attribution`](shells/bound-attribution.json) | 13 | 0 | - | `adapter-api`, `bounds`, `query`, `tx-derive`, `tx` |
| [`bound-judge`](shells/bound-judge.json) | 45 | 1 | - | `adapter-api`, `bounds`, `fold-persisted`, `query`, `schema`, `submit`, `tx-derive`, `tx` |
| [`bound-walk`](shells/bound-walk.json) | 5 | 0 | - | `writer` |
| [`boundary-basis`](shells/boundary-basis.json) | 14 | 1 | - | `tx`, `writer` |
| [`bounds-parents-placed-iid`](shells/bounds-parents-placed-iid.json) | 2 | 0 | - | `bounds`, `catalog`, `query` |
| [`budget-counters`](shells/budget-counters.json) | 83 | 0 | - | `budget`, `domain` |
| [`canonical-outputs`](shells/canonical-outputs.json) | 12 | 0 | - | `storage-encoding`, `value` |
| [`capability-use`](shells/capability-use.json) | 2 | 0 | - | `session`, `trust` |
| [`capacity-refusal`](shells/capacity-refusal.json) | 25 | 0 | - | `fold-persisted`, `history`, `tx`, `value` |
| [`captured-erasure`](shells/captured-erasure.json) | 114 | 3 | - | `adapter-feeds`, `database`, `domain`, `erase-ledger`, `erasure`, `fold-core`, `fold-persisted`, `format`, `native-api`, `query-scan`, `query`, `resolve`, `schema`, `session`, `sql`, `storage-encoding`, `tx`, `unit-store`, `value`, `writer` |
| [`cell-aligned`](shells/cell-aligned.json) | 2 | 0 | - | `fold-persisted` |
| [`cell-health-work-classes`](shells/cell-health-work-classes.json) | 7 | 0 | - | `host` |
| [`cell-ingress`](shells/cell-ingress.json) | 35 | 0 | - | `adapter-services`, `cell-ingress`, `cell`, `grpc`, `identity`, `wire` |
| [`cell-lifecycle-requests`](shells/cell-lifecycle-requests.json) | 4 | 0 | - | `adapter-services`, `cell` |
| [`cell-published-audience`](shells/cell-published-audience.json) | 4 | 0 | - | `adapter-services`, `cell` |
| [`certificate-role`](shells/certificate-role.json) | 9 | 0 | - | `cell-registers`, `host`, `identity` |
| [`certified-read-index`](shells/certified-read-index.json) | 25 | 0 | - | `adapter-services`, `cell-membership`, `cell`, `database`, `host`, `writer` |
| [`change-feed`](shells/change-feed.json) | 102 | 0 | - | `adapter-api`, `adapter-feeds`, `adapter-services`, `changes`, `database`, `fold-persisted`, `format`, `history`, `index-witness`, `native-api`, `query`, `session`, `writer` |
| [`change-scan`](shells/change-scan.json) | 2 | 2 | - | `query` |
| [`checkpoint-made`](shells/checkpoint-made.json) | 13 | 7 | - | `cell`, `fold-persisted`, `log`, `writer`, every crate |
| [`child-floor-is-birth`](shells/child-floor-is-birth.json) | 2 | 0 | - | `fold-persisted` |
| [`child-places`](shells/child-places.json) | 3 | 0 | - | `format` |
| [`claim-reads`](shells/claim-reads.json) | 11 | 0 | - | `domain` |
| [`collector`](shells/collector.json) | 3 | 0 | - | `erasure`, `reclaim-ledger` |
| [`column-layouts`](shells/column-layouts.json) | 47 | 0 | - | `columnar`, `format`, `storage-encoding` |
| [`complete-listing`](shells/complete-listing.json) | 7 | 3 | - | `blob`, `erasure`, `reclaim`, `store`, `unit-store` |
| [`control-header-time-cross-stream`](shells/control-header-time-cross-stream.json) | 1 | 0 | - | `frame-evidence` |
| [`control-stream-sites`](shells/control-stream-sites.json) | 1 | 0 | `frame_stream_matches` | `frame-evidence`, `tx` |
| [`copy-opening`](shells/copy-opening.json) | 10 | 0 | - | `pgwire` |
| [`cross-fold`](shells/cross-fold.json) | 6 | 0 | - | `format-keys`, `tx` |
| [`cursor-hold`](shells/cursor-hold.json) | 6 | 0 | - | `history`, `writer` |
| [`custody-destroy`](shells/custody-destroy.json) | 15 | 0 | - | `erase-ledger`, `erasure`, `fold-persisted`, `query`, `submit`, `tx-derive`, `writer` |
| [`cut-certificate`](shells/cut-certificate.json) | 2 | 0 | - | `database`, `tx` |
| [`cut-coordinate-ports`](shells/cut-coordinate-ports.json) | 3 | 0 | - | `tx`, `writer` |
| [`cut-verifier`](shells/cut-verifier.json) | 6 | 1 | - | `adapter-api`, `adapter-services`, `embedded`, `fold-contract`, `frame-evidence`, `read`, `rust/proto`, `writer` |
| [`database-runtime`](shells/database-runtime.json) | 12 | 8 | - | `adapter-feeds`, `cell`, `database`, `writer` |
| [`dated-unit-frame`](shells/dated-unit-frame.json) | 6 | 0 | - | `tx` |
| [`dated-work-admission`](shells/dated-work-admission.json) | 6 | 0 | - | `query`, `tx` |
| [`decimal-spelling`](shells/decimal-spelling.json) | 9 | 0 | - | `storage-encoding`, `tx-derive` |
| [`decision-lookup`](shells/decision-lookup.json) | 20 | 9 | - | `embedded`, `fold-contract`, `fold-persisted`, `tx`, `writer`, every crate |
| [`decisions-refuse`](shells/decisions-refuse.json) | 15 | 0 | - | `adapter-services`, `query`, `resolve`, `session`, `tx` |
| [`deletion-sites`](shells/deletion-sites.json) | 20 | 13 | - | `blob`, `cell-custody`, `cell-registers`, `reclaim-ledger`, `register-schema`, `store`, `unit-contract`, `unit-store`, every crate |
| [`derived-read-footprint`](shells/derived-read-footprint.json) | 68 | 0 | - | `adapter-feeds`, `adapter-services`, `changes`, `database`, `index-section`, `index-witness`, `query`, `read`, `token-issuer`, `tx`, `typed-index` |
| [`diagnostic-forms`](shells/diagnostic-forms.json) | 15 | 0 | - | `storage-encoding` |
| [`directory-sections`](shells/directory-sections.json) | 8 | 0 | - | `format` |
| [`disposal-tombstone`](shells/disposal-tombstone.json) | 45 | 5 | - | `adapter-services`, `cell-registers`, `cell`, `erasure`, `reclaim-ledger`, `reclaim`, `unit-store`, every crate |
| [`distance-rings`](shells/distance-rings.json) | 2 | 0 | - | `query`, `read` |
| [`domain-rendezvous`](shells/domain-rendezvous.json) | 4 | 0 | - | `domain` |
| [`drop-deadline`](shells/drop-deadline.json) | 57 | 8 | - | `adapter-services`, `cell-membership`, `cell-registers`, `cell`, `deploy-config`, `deploy`, `erasure`, `file-rewrite`, `fold-contract`, `fold-persisted`, `gc`, `host-config`, `host`, `maintenance`, `tx`, `writer` |
| [`due-report`](shells/due-report.json) | 55 | 1 | - | `cell`, `erasure`, `fold-contract`, `fold-persisted`, `history`, `writer` |
| [`durable-writes`](shells/durable-writes.json) | 17 | 12 | - | `catalog`, `fold-persisted`, `reclaim-ledger`, `tx`, `writer`, every crate |
| [`embedded-reservation`](shells/embedded-reservation.json) | 3 | 0 | - | `tx-contract`, `tx` |
| [`embedded-wal`](shells/embedded-wal.json) | 21 | 0 | - | `embedded` |
| [`erase-follow-up-dues`](shells/erase-follow-up-dues.json) | 19 | 2 | - | `cell`, `erasure`, `history`, `writer` |
| [`erase-retirement-refused-until-safe`](shells/erase-retirement-refused-until-safe.json) | 1 | 0 | - | `domain` |
| [`erase-retirement`](shells/erase-retirement.json) | 71 | 0 | - | `cell`, `database`, `erase-ledger`, `erasure`, `reclaim-ledger`, `tx`, `unit-store`, `writer` |
| [`erase-shards`](shells/erase-shards.json) | 21 | 0 | - | `erasure`, `unit-store` |
| [`erased-units`](shells/erased-units.json) | 96 | 1 | - | `bounds`, `catalog`, `erase-ledger`, `erasure`, `fold-core`, `fold-persisted`, `query`, `storage-encoding`, `tx-derive`, `tx`, `writer` |
| [`erasure-removal`](shells/erasure-removal.json) | 95 | 4 | - | `budget`, `catalog`, `domain`, `erase-ledger`, `erasure`, `file-rewrite`, `fold-core`, `fold-persisted`, `format`, `host-config`, `host`, `keys`, `maintenance`, `pgwire`, `query`, `tx-derive`, `tx`, `unit-store`, `writer` |
| [`error-as-answer`](shells/error-as-answer.json) | 5 | 4 | - | `blob`, `catalog`, `cell-registers`, `cell`, `erase-ledger`, `erasure`, `file-rewrite`, `fold-contract`, `fold-persisted`, `gc`, `history`, `keys`, `lineage`, `log`, `reclaim-ledger`, `reclaim`, `s3`, `store`, `token-issuer`, `unit-contract`, `unit-store`, `writer`, every crate |
| [`escrow-bounds`](shells/escrow-bounds.json) | 9 | 0 | - | `bounds`, `query` |
| [`every-place-authority`](shells/every-place-authority.json) | 3 | 0 | - | `adapter-services` |
| [`exact-before-fence`](shells/exact-before-fence.json) | 1 | 1 | - | `tx`, `writer` |
| [`exact-replica-admission`](shells/exact-replica-admission.json) | 8 | 0 | - | `native-api`, `session` |
| [`exact-sum-output`](shells/exact-sum-output.json) | 7 | 0 | - | `storage-encoding` |
| [`expiry-folded-total`](shells/expiry-folded-total.json) | 22 | 0 | - | `fold-persisted`, `index`, `query`, `read`, `tx` |
| [`expiry-sweep`](shells/expiry-sweep.json) | 8 | 0 | - | `bounds`, `query`, `submit`, `tx` |
| [`family-erase-seal`](shells/family-erase-seal.json) | 8 | 0 | - | `dr-recovery` |
| [`family-head`](shells/family-head.json) | 15 | 0 | - | `dr-recovery` |
| [`family-member-probe`](shells/family-member-probe.json) | 8 | 1 | - | `adapter-api`, `adapter-services`, `grpc` |
| [`fence-actor`](shells/fence-actor.json) | 1 | 0 | - | `trust` |
| [`ffi-tenant-fixtures`](shells/ffi-tenant-fixtures.json) | 0 | 1 | - | `ffi-core` |
| [`fixed-table-profile`](shells/fixed-table-profile.json) | 10 | 0 | - | `bench/scripts`, `host` |
| [`flight-upload-fixtures`](shells/flight-upload-fixtures.json) | 2 | 0 | - | `grpc` |
| [`floor-evidence`](shells/floor-evidence.json) | 6 | 0 | - | `reclaim-ledger`, `writer` |
| [`floor-raise`](shells/floor-raise.json) | 18 | 1 | - | `fold-persisted`, `writer-retention`, `writer` |
| [`floor-reads`](shells/floor-reads.json) | 9 | 0 | - | `database`, `fold-persisted` |
| [`floor-receipt-names-xact-and-tie-clamps`](shells/floor-receipt-names-xact-and-tie-clamps.json) | 1 | 0 | - | `adapter-services` |
| [`fold-meta`](shells/fold-meta.json) | 23 | 0 | - | `fold-persisted`, `history`, `storage-encoding`, `tx` |
| [`fold-subfolds`](shells/fold-subfolds.json) | 51 | 0 | - | `catalog`, `fold-persisted`, `history`, `log`, `maintenance`, `storage-encoding`, `tx`, `value`, `writer` |
| [`fork-discard-fence`](shells/fork-discard-fence.json) | 22 | 2 | - | `adapter-api`, `cell-registers`, `cell`, `erasure`, `frame-evidence`, `log` |
| [`format-tags`](shells/format-tags.json) | 21 | 0 | - | `blob`, `erase-ledger`, `erasure`, `fold-persisted`, `format`, `query-scan`, `reclaim-ledger`, `storage-encoding`, `unit-store` |
| [`founder-authority`](shells/founder-authority.json) | 26 | 0 | - | `cell-records`, `cell-registers`, `cell` |
| [`founder-database-create`](shells/founder-database-create.json) | 5 | 0 | - | `adapter-services`, `cell` |
| [`frame-address`](shells/frame-address.json) | 22 | 1 | - | `fold-persisted`, `frame-evidence`, `tx-derive`, `tx`, `writer` |
| [`frame-commitment`](shells/frame-commitment.json) | 61 | 1 | - | `adapter-api`, `adapter-services`, `file-rewrite`, `format`, `frame-evidence`, `history`, `keys`, `reclaim-ledger`, `tx`, `writer` |
| [`frame-extension`](shells/frame-extension.json) | 11 | 0 | - | `cell`, `log`, `reclaim-ledger`, `tx`, `writer` |
| [`frame-facts`](shells/frame-facts.json) | 8 | 4 | - | `**`, `adapter-api`, `adapter-services`, `frame-evidence`, `pool-feed`, every crate |
| [`frame-overhead`](shells/frame-overhead.json) | 5 | 0 | - | `frame-evidence`, `history` |
| [`funded-clock-range`](shells/funded-clock-range.json) | 51 | 1 | - | `database`, `fold-persisted`, `native-api`, `resolve`, `session`, `tx`, `writer` |
| [`generation-floor`](shells/generation-floor.json) | 10 | 1 | - | `adapter-api`, `adapter-services`, `storage-encoding`, `submit`, `tx-contract`, `tx`, `wire` |
| [`geometry-evaluation`](shells/geometry-evaluation.json) | 7 | 0 | - | `datum/geometry` |
| [`geometry-heights`](shells/geometry-heights.json) | 3 | 0 | - | `datum/geometry` |
| [`geometry-spatial`](shells/geometry-spatial.json) | 77 | 0 | - | `datum/geometry`, `geometry` |
| [`global-expectation`](shells/global-expectation.json) | 13 | 0 | - | `fold-persisted`, `query`, `tx-derive`, `tx` |
| [`group-commit`](shells/group-commit.json) | 85 | 1 | - | `cell`, `fold-persisted`, `tx`, `writer` |
| [`head-decisions`](shells/head-decisions.json) | 2 | 0 | - | `fold-persisted`, `storage-encoding` |
| [`held-copy-subject-erase`](shells/held-copy-subject-erase.json) | 14 | 7 | - | `adapter-feeds`, `database`, `fold-persisted`, `tx-derive`, `tx` |
| [`held-data-frame-reader`](shells/held-data-frame-reader.json) | 2 | 0 | - | `tx`, `writer` |
| [`held-image-erasure`](shells/held-image-erasure.json) | 24 | 1 | - | `catalog`, `domain`, `erasure`, `fold-persisted`, `maintenance`, `query`, `resolve`, `schema`, `storage-encoding`, `tx` |
| [`history-boundaries`](shells/history-boundaries.json) | 20 | 0 | - | `cell`, `log`, `reclaim-ledger` |
| [`history-evidence-requests`](shells/history-evidence-requests.json) | 3 | 0 | - | `adapter-services`, `client` |
| [`history-window-policy`](shells/history-window-policy.json) | 11 | 0 | - | `cell-registers`, `cell`, `fold-persisted`, `tx` |
| [`hold-capture-awaits-descendant-terminals`](shells/hold-capture-awaits-descendant-terminals.json) | 1 | 0 | - | `unit-store` |
| [`hold-capture-remote-seat`](shells/hold-capture-remote-seat.json) | 1 | 0 | - | `writer` |
| [`hold-claims-swept`](shells/hold-claims-swept.json) | 1 | 1 | - | `unit-store` |
| [`hold-close-due`](shells/hold-close-due.json) | 16 | 0 | - | `cell`, `history`, `unit-store`, `writer` |
| [`hold-fence-cas-binds-decision`](shells/hold-fence-cas-binds-decision.json) | 2 | 0 | - | `unit-store` |
| [`hold-fence-ticket-follows`](shells/hold-fence-ticket-follows.json) | 1 | 0 | - | `unit-store` |
| [`hold-fork-issuer-commits`](shells/hold-fork-issuer-commits.json) | 1 | 0 | - | `unit-store` |
| [`hold-gate-exempt-frames`](shells/hold-gate-exempt-frames.json) | 3 | 0 | - | `tx`, `unit-store` |
| [`hold-gate-no-append-io`](shells/hold-gate-no-append-io.json) | 2 | 0 | - | `unit-store` |
| [`hold-gate-per-unit`](shells/hold-gate-per-unit.json) | 4 | 0 | - | `tx`, `unit-store` |
| [`hold-gate-store-down`](shells/hold-gate-store-down.json) | 1 | 0 | - | `unit-store` |
| [`hold-issuer-handoff`](shells/hold-issuer-handoff.json) | 6 | 1 | - | `cell`, `unit-store`, `writer` |
| [`hold-lease-before-fence`](shells/hold-lease-before-fence.json) | 5 | 0 | - | `unit-store`, `writer` |
| [`hold-lease-settle`](shells/hold-lease-settle.json) | 25 | 0 | - | `erasure`, `reclaim-ledger`, `unit-store`, `writer` |
| [`hold-lease-unknown-tail`](shells/hold-lease-unknown-tail.json) | 5 | 1 | - | `unit-store`, `writer` |
| [`hold-no-rest`](shells/hold-no-rest.json) | 0 | 1 | - | `fold-contract`, `writer` |
| [`hold-private-rewind`](shells/hold-private-rewind.json) | 52 | 0 | - | `cell-registers`, `cell`, `writer` |
| [`hold-sibling-issuers`](shells/hold-sibling-issuers.json) | 5 | 0 | - | `unit-store` |
| [`hold-stream-takeover`](shells/hold-stream-takeover.json) | 4 | 0 | - | `fold-contract`, `writer` |
| [`hold-trail-floor`](shells/hold-trail-floor.json) | 3 | 0 | - | `fold-persisted` |
| [`hold-undone-everywhere`](shells/hold-undone-everywhere.json) | 6 | 0 | - | `unit-store`, `writer` |
| [`home-mark`](shells/home-mark.json) | 0 | 2 | - | `fold-persisted`, `tx`, `writer` |
| [`home-resume`](shells/home-resume.json) | 1 | 0 | - | `writer` |
| [`home-unit-prefix`](shells/home-unit-prefix.json) | 5 | 2 | - | `adapter-services`, `domain`, `fold-contract`, `fold-persisted`, `storage-encoding`, `tx` |
| [`host-effects`](shells/host-effects.json) | 43 | 0 | - | `buggify`, `clock`, `database`, `domain`, `effects`, `lang`, `value` |
| [`host-maintenance-authority`](shells/host-maintenance-authority.json) | 10 | 1 | - | `cell`, `query`, `submit`, `writer` |
| [`hosted-history-basis`](shells/hosted-history-basis.json) | 17 | 0 | - | `adapter-feeds`, `fold-persisted`, `history`, `tx`, `writer` |
| [`image-chain`](shells/image-chain.json) | 8 | 0 | - | `fold-persisted`, `tx`, `writer` |
| [`image-frontier`](shells/image-frontier.json) | 13 | 0 | - | `catalog`, `fold-persisted`, `maintenance`, `writer` |
| [`index-prefetch`](shells/index-prefetch.json) | 20 | 1 | - | `fold-persisted`, `tx` |
| [`inherited-restore`](shells/inherited-restore.json) | 45 | 0 | - | `adapter-services`, `cell-registers`, `cell`, `fold-persisted`, `history`, `reclaim-ledger`, `tx`, `writer-retention`, `writer` |
| [`interval-cut`](shells/interval-cut.json) | 4 | 0 | - | `lang` |
| [`invisible-name`](shells/invisible-name.json) | 9 | 1 | - | `adapter-services`, `database`, `flight-sql`, `native-api`, `pgwire`, `session` |
| [`iso-clocks`](shells/iso-clocks.json) | 8 | 0 | - | `storage-encoding` |
| [`judged-totals`](shells/judged-totals.json) | 4 | 0 | - | `query` |
| [`k12-refreeze-after-clear`](shells/k12-refreeze-after-clear.json) | 8 | 0 | - | `fold-core`, `writer` |
| [`keeper-certified-zones`](shells/keeper-certified-zones.json) | 3 | 0 | - | `aws/terraform`, `deploy` |
| [`keeper-zone-issuance`](shells/keeper-zone-issuance.json) | 6 | 0 | - | `identity-aws`, `identity` |
| [`keeper-zone-placement`](shells/keeper-zone-placement.json) | 1 | 0 | - | `deploy` |
| [`kept-evidence`](shells/kept-evidence.json) | 13 | 8 | - | `adapter-services`, `cell`, `fold-persisted`, `frame-evidence`, `pool-feed`, every crate |
| [`kept-settlement`](shells/kept-settlement.json) | 22 | 0 | - | `fold-persisted`, `tx` |
| [`kept-total-erasure`](shells/kept-total-erasure.json) | 7 | 2 | - | `adapter-api`, `fold-persisted`, `index`, `query`, `tx`, `typed-index` |
| [`key-range`](shells/key-range.json) | 3 | 0 | - | `storage-encoding` |
| [`keyed-adapters`](shells/keyed-adapters.json) | 42 | 0 | - | `storage-encoding` |
| [`keyed-changes`](shells/keyed-changes.json) | 4 | 0 | - | `adapter-feeds`, `history` |
| [`keyed-merge-carriage`](shells/keyed-merge-carriage.json) | 1 | 0 | - | `fold-persisted` |
| [`keyed-placed-erasure`](shells/keyed-placed-erasure.json) | 2 | 0 | - | `fold-persisted`, `tx` |
| [`keyring-lease`](shells/keyring-lease.json) | 97 | 1 | - | `cell-registers`, `domain`, `erasure`, `keys`, `read-token`, `reclaim-ledger`, `scratch`, `seal`, `session`, `token-issuer`, `unit-store`, `writer`, every crate |
| [`lazy-mask-per-unit`](shells/lazy-mask-per-unit.json) | 2 | 0 | - | `erase-ledger`, `unit-store` |
| [`ledger-partition-follows-place`](shells/ledger-partition-follows-place.json) | 1 | 0 | - | `erase-ledger` |
| [`lifecycle-receipts`](shells/lifecycle-receipts.json) | 85 | 7 | - | `adapter-services`, `cell-registers`, `cell`, `domain`, `trust`, `writer` |
| [`lineage-register`](shells/lineage-register.json) | 6 | 1 | - | `erasure`, `unit-store` |
| [`log-calls`](shells/log-calls.json) | 3 | 4 | - | `writer`, every crate |
| [`log-progress-coordinates`](shells/log-progress-coordinates.json) | 2 | 0 | - | `writer` |
| [`logkeeper-domain-issuance`](shells/logkeeper-domain-issuance.json) | 6 | 0 | - | `aws/terraform`, `identity-aws`, `identity-issuer`, `identity-records` |
| [`logkeeper-head-domains`](shells/logkeeper-head-domains.json) | 19 | 3 | - | `aws/terraform`, `cell-custody`, `cell-membership`, `cell-registers`, `deploy`, `host`, `iam` |
| [`lost-regions`](shells/lost-regions.json) | 29 | 0 | - | `cell`, `dr-export`, `erase-ledger`, `erasure`, `recovery-proof`, `unit-store`, `writer` |
| [`lost-roots`](shells/lost-roots.json) | 35 | 3 | - | `cell`, `erasure`, `gc`, `log`, `reclaim-ledger`, `reclaim` |
| [`mark-fold-inputs`](shells/mark-fold-inputs.json) | 3 | 0 | - | `tx`, `writer` |
| [`mark-fold`](shells/mark-fold.json) | 3 | 0 | - | `frame-evidence`, `storage-encoding` |
| [`member-account-control`](shells/member-account-control.json) | 3 | 0 | - | `cell`, `identity-records`, `identity` |
| [`member-account-issuer`](shells/member-account-issuer.json) | 18 | 0 | - | `aws/terraform`, `iam`, `identity-aws`, `s3` |
| [`member-account-readback`](shells/member-account-readback.json) | 8 | 0 | - | `adapter-services`, `cell`, `identity-records`, `identity` |
| [`member-network-ipv6`](shells/member-network-ipv6.json) | 32 | 13 | - | `aws/terraform`, `cell-membership`, `cell-registers`, `cell`, `deploy`, `domain`, `identity`, `net` |
| [`member-service-network`](shells/member-service-network.json) | 14 | 1 | - | `cell-membership`, `cell`, `host`, `identity`, `maintenance`, `read-tiers` |
| [`member-storage`](shells/member-storage.json) | 8 | 0 | - | `aws/terraform`, `identity-aws` |
| [`membership-gossip-network`](shells/membership-gossip-network.json) | 7 | 0 | - | `cell-membership`, `cell`, `identity` |
| [`membership`](shells/membership.json) | 118 | 6 | - | `adapter-services`, `cell-membership`, `cell-registers`, `cell`, `host`, `writer` |
| [`merge-readmission`](shells/merge-readmission.json) | 7 | 0 | - | `catalog`, `fold-core`, `fold-persisted` |
| [`multi-replay`](shells/multi-replay.json) | 58 | 1 | - | `cell`, `fold-persisted`, `frame-evidence`, `session`, `tx-contract`, `tx`, `value`, `writer` |
| [`multiplexed-replay`](shells/multiplexed-replay.json) | 1 | 0 | - | `tx` |
| [`n1-idle-floor`](shells/n1-idle-floor.json) | 40 | 3 | - | `adapter-services`, `cell`, `fold-persisted`, `frame-evidence`, `host`, `identity`, `rust/proto`, `wire`, `writer` |
| [`named-floor`](shells/named-floor.json) | 1 | 0 | - | `erasure` |
| [`native-before-lookup`](shells/native-before-lookup.json) | 1 | 0 | - | `session` |
| [`native-decisions`](shells/native-decisions.json) | 40 | 2 | - | `fold-core`, `fold-persisted`, `tx`, `writer` |
| [`no-place-owner`](shells/no-place-owner.json) | 0 | 1 | - | `cell-ingress`, `cell-membership`, `cell-registers`, `cell`, `database`, `host-config`, `host`, `tx` |
| [`oidc-active-proof`](shells/oidc-active-proof.json) | 7 | 0 | - | `auth` |
| [`oidc-issuer-exchange`](shells/oidc-issuer-exchange.json) | 3 | 2 | - | `auth` |
| [`oidc-proof-lifetime`](shells/oidc-proof-lifetime.json) | 5 | 0 | - | `auth`, `trust` |
| [`oidc-validity`](shells/oidc-validity.json) | 9 | 0 | - | `auth`, `host-config` |
| [`one-listener`](shells/one-listener.json) | 15 | 1 | - | `net`, every crate |
| [`one-placer`](shells/one-placer.json) | 16 | 1 | - | `cell-membership`, `cell-registers`, `cell`, `crypto`, `database`, `domain`, `keys`, `storage-encoding`, `tx-derive`, `tx` |
| [`one-refusal`](shells/one-refusal.json) | 16 | 0 | - | `columnar`, `lang`, `storage-encoding` |
| [`operator-authority`](shells/operator-authority.json) | 33 | 3 | - | `**`, `adapter-services`, `cell-registers`, `cell`, `host`, `identity`, `trust`, `wire`, `writer` |
| [`operator-names`](shells/operator-names.json) | 16 | 0 | - | `domain` |
| [`ordered-number`](shells/ordered-number.json) | 12 | 0 | - | `scalar`, `storage-encoding` |
| [`ordered-packs`](shells/ordered-packs.json) | 11 | 0 | - | `catalog`, `cow-tree`, `fold-persisted`, `index-section`, `unit-store` |
| [`ordered-principal-revocations`](shells/ordered-principal-revocations.json) | 5 | 0 | - | `fold-persisted`, `tx`, `writer` |
| [`ordered-stage-time`](shells/ordered-stage-time.json) | 4 | 6 | - | `maintenance`, `writer-index`, every crate |
| [`ordered-tuple-key`](shells/ordered-tuple-key.json) | 6 | 0 | - | `query`, `read`, `storage-encoding`, `value` |
| [`owner-archive-passive`](shells/owner-archive-passive.json) | 10 | 0 | - | `adapter-feeds`, `adapter-services`, `cell`, `writer` |
| [`owner-catalog-maintenance`](shells/owner-catalog-maintenance.json) | 7 | 1 | - | `maintenance`, `tx`, `writer` |
| [`owner-family-admission`](shells/owner-family-admission.json) | 8 | 4 | - | `adapter-feeds`, `database`, `fold-persisted`, `session`, `writer` |
| [`owner-feed-routed`](shells/owner-feed-routed.json) | 9 | 0 | - | `adapter-services`, `rust/release` |
| [`owner-idle-time-floor`](shells/owner-idle-time-floor.json) | 1 | 0 | - | `adapter-services` |
| [`owner-mask-fence`](shells/owner-mask-fence.json) | 21 | 0 | - | `cow-tree`, `erasure`, `fold-persisted`, `reclaim-ledger`, `storage-encoding` |
| [`owner-page-ct`](shells/owner-page-ct.json) | 2 | 0 | - | `adapter-services` |
| [`owner-page-handoff`](shells/owner-page-handoff.json) | 1 | 0 | - | `writer` |
| [`owner-page-mark`](shells/owner-page-mark.json) | 1 | 0 | - | `writer` |
| [`owner-page-routing`](shells/owner-page-routing.json) | 3 | 0 | - | `adapter-services`, `rust/proto` |
| [`owner-page-time-three-valued`](shells/owner-page-time-three-valued.json) | 7 | 0 | - | `adapter-api`, `rust/proto`, `writer` |
| [`owner-seal-archive`](shells/owner-seal-archive.json) | 5 | 0 | - | `reclaim-ledger`, `writer` |
| [`owner-segments`](shells/owner-segments.json) | 1 | 0 | - | `frame-evidence` |
| [`owner-single-log`](shells/owner-single-log.json) | 10 | 1 | - | `adapter-api`, `adapter-services`, `cell`, `frame-evidence`, `writer` |
| [`page-exclusion`](shells/page-exclusion.json) | 67 | 0 | - | `format-keys`, `format`, `ipc`, `lang`, `plan`, `query-scan`, `query`, `read`, `sql-indexes`, `storage-encoding` |
| [`page-successors`](shells/page-successors.json) | 101 | 0 | - | `catalog`, `erasure`, `file-rewrite`, `fold-persisted`, `keys`, `maintenance`, `unit-contract`, `unit-store`, `writer` |
| [`page-values`](shells/page-values.json) | 20 | 0 | - | `erasure`, `file-rewrite`, `fold-persisted`, `format`, `ipc` |
| [`partials-sum`](shells/partials-sum.json) | 2 | 7 | - | `cell-membership`, `cell-registers`, `cell`, `database`, `fold-contract`, `fold-persisted`, `tx-derive`, `tx`, `writer` |
| [`peer-io-lifetime`](shells/peer-io-lifetime.json) | 26 | 0 | - | `adapter-services`, `domain`, `net` |
| [`persisted-carrier-freeze`](shells/persisted-carrier-freeze.json) | 2 | 0 | - | `tx` |
| [`pin-floor`](shells/pin-floor.json) | 26 | 3 | - | `fold-persisted`, `history`, `maintenance`, `writer-retention`, `writer` |
| [`place-census`](shells/place-census.json) | 9 | 0 | - | `fold-persisted`, `index`, `tx-derive` |
| [`placed-erase-receipt`](shells/placed-erase-receipt.json) | 38 | 1 | - | `database`, `erase-ledger`, `erasure`, `keys`, `reclaim`, `unit-store`, `writer` |
| [`placed-only-descriptors-frozen`](shells/placed-only-descriptors-frozen.json) | 0 | 0 | `frozen_proto`, `open_admissions` | `catalog`, `fold-persisted`, `format`, `history`, `tx-contract` |
| [`placed-row-keys`](shells/placed-row-keys.json) | 44 | 0 | - | `fold-persisted`, `resolve`, `storage-encoding`, `tx` |
| [`placed-stage-binding`](shells/placed-stage-binding.json) | 1 | 0 | - | `writer` |
| [`placed-typed-reads`](shells/placed-typed-reads.json) | 16 | 3 | - | `adapter-feeds`, `adapter-services`, `fold-persisted`, `query`, `read`, `storage-encoding` |
| [`plaintext-egress`](shells/plaintext-egress.json) | 23 | 6 | - | `adapter-feeds`, `adapter-services`, `auth`, `blob`, `catalog`, `cell-membership`, `cell-registers`, `cell`, `cli`, `database`, `domain`, `effects`, `erasure`, `ffi-core`, `ffi-sql`, `ffi`, `file-rewrite`, `flight-sql`, `fold-contract`, `fold-persisted`, `gc`, `history`, `host-config`, `host`, `keys`, `lineage`, `log`, `maintenance`, `pgwire`, `query-scan`, `query`, `read-tiers`, `read`, `resolve`, `scratch`, `seal`, `session`, `telemetry`, `token-issuer`, `tx`, `unit-contract`, `unit-store`, `writer`, every crate |
| [`policy-codes`](shells/policy-codes.json) | 12 | 1 | - | `adapter-api`, `aws/terraform`, `trust`, `value` |
| [`pool-due-move`](shells/pool-due-move.json) | 26 | 0 | - | `cell`, `host`, `writer` |
| [`pool-feed`](shells/pool-feed.json) | 43 | 2 | - | `adapter-services`, `pool-feed` |
| [`predicate-erasure`](shells/predicate-erasure.json) | 50 | 0 | - | `database`, `domain`, `erase-ledger`, `erasure`, `fold-core`, `fold-persisted`, `host-config`, `log`, `storage-encoding`, `value`, `writer` |
| [`prepared-execution`](shells/prepared-execution.json) | 2 | 0 | - | `session` |
| [`primary-row-page`](shells/primary-row-page.json) | 19 | 0 | - | `adapter-feeds`, `fold-persisted`, `query`, `read` |
| [`public-health`](shells/public-health.json) | 4 | 0 | - | `host` |
| [`purge-receipt`](shells/purge-receipt.json) | 45 | 2 | - | `adapter-api`, `cell-membership`, `cell-registers`, `cell`, `database`, `erase-ledger`, `erasure`, `fold-contract`, `history`, `unit-store`, `writer` |
| [`queries-filter`](shells/queries-filter.json) | 14 | 0 | - | `adapter-api`, `query-scan`, `query`, `session` |
| [`quota-backstop`](shells/quota-backstop.json) | 6 | 1 | - | `adapter-services`, `cell-membership`, `cell-registers`, `cell`, `deploy`, `fold-contract`, `host-config`, `host`, `log`, `tx`, `writer` |
| [`r60-birth`](shells/r60-birth.json) | 2 | 0 | - | `fold-persisted`, `tx` |
| [`r79-applied`](shells/r79-applied.json) | 1 | 0 | - | `adapter-services` |
| [`r79-certified-fork`](shells/r79-certified-fork.json) | 0 | 1 | - | `cell` |
| [`r79-lineage-head`](shells/r79-lineage-head.json) | 2 | 0 | - | `adapter-api`, `cell` |
| [`r79-restore-certificate`](shells/r79-restore-certificate.json) | 1 | 0 | - | `adapter-services` |
| [`r97-shard-anchor`](shells/r97-shard-anchor.json) | 5 | 0 | - | `fold-persisted`, `storage-encoding`, `tx` |
| [`read-consistency`](shells/read-consistency.json) | 54 | 0 | - | `adapter-api`, `adapter-feeds`, `adapter-server`, `adapter-services`, `cell`, `changes`, `database`, `history`, `query`, `read`, `storage-encoding`, `tx-derive`, `writer` |
| [`reader-refuses-below-cutover-floor`](shells/reader-refuses-below-cutover-floor.json) | 1 | 0 | - | `cell` |
| [`receipt-extension`](shells/receipt-extension.json) | 13 | 1 | - | `tx-contract`, `tx` |
| [`receipt-handoff`](shells/receipt-handoff.json) | 8 | 1 | - | `submit`, `tx-contract`, `tx` |
| [`receipt-namespace-encoding`](shells/receipt-namespace-encoding.json) | 6 | 0 | - | `adapter-api`, `domain`, `query`, `submit`, `trust` |
| [`recent-counts`](shells/recent-counts.json) | 5 | 0 | - | `effects` |
| [`reclaim-kernel-step`](shells/reclaim-kernel-step.json) | 10 | 4 | - | `reclaim` |
| [`reclaim-wiring`](shells/reclaim-wiring.json) | 30 | 3 | - | `erasure`, `gc`, `unit-store`, every crate |
| [`record-extension`](shells/record-extension.json) | 7 | 1 | - | `fold-persisted`, `format-keys`, `host`, `tx`, `writer` |
| [`recorded-request`](shells/recorded-request.json) | 32 | 0 | - | `adapter-services`, `query`, `submit`, `tx-contract`, `tx-derive`, `tx` |
| [`recovery-certificate`](shells/recovery-certificate.json) | 104 | 3 | - | `adapter-api`, `adapter-services`, `cell`, `deploy`, `dr-export`, `dr-recovery`, `fold-persisted`, `recovery-proof`, `writer` |
| [`region-answer`](shells/region-answer.json) | 4 | 4 | - | `cell`, `database`, `host`, `writer`, every crate |
| [`region-exposure`](shells/region-exposure.json) | 6 | 0 | - | `cell`, `writer` |
| [`registered-retained-roots`](shells/registered-retained-roots.json) | 66 | 3 | - | `cell`, `erasure`, `fold-persisted`, `reclaim-ledger`, `tx`, `writer`, every crate |
| [`remote-port`](shells/remote-port.json) | 2 | 4 | - | `cell`, `writer` |
| [`request-facts`](shells/request-facts.json) | 4 | 0 | - | `query`, `read` |
| [`reservation-order`](shells/reservation-order.json) | 88 | 2 | - | `adapter-services`, `cell-records`, `cell-registers`, `cell`, `database`, `fold-persisted`, `format-keys`, `index-witness`, `tx-contract`, `tx-derive`, `tx`, `writer` |
| [`restorable-floor`](shells/restorable-floor.json) | 77 | 1 | - | `cell`, `erasure`, `fold-persisted`, `history`, `log`, `reclaim-ledger`, `reclaim`, `tx`, `writer`, every crate |
| [`restore-chain`](shells/restore-chain.json) | 36 | 0 | - | `adapter-feeds`, `adapter-services`, `cell`, `fold-persisted`, `frame-evidence`, `reclaim-ledger`, `writer` |
| [`restore-fork-cut-t-regression`](shells/restore-fork-cut-t-regression.json) | 2 | 0 | - | `fold-persisted` |
| [`restore-mark-versions`](shells/restore-mark-versions.json) | 1 | 0 | - | `cell-records` |
| [`restore-order`](shells/restore-order.json) | 5 | 0 | - | `writer` |
| [`restore-receipt-coordinates`](shells/restore-receipt-coordinates.json) | 9 | 0 | - | `adapter-services`, `cell-registers`, `cell`, `tx`, `writer` |
| [`restore-scales`](shells/restore-scales.json) | 38 | 2 | - | `catalog`, `cell`, `fold-persisted`, `frame-evidence`, `reclaim-ledger`, `tx`, `writer-retention`, `writer` |
| [`resumable-tokens`](shells/resumable-tokens.json) | 6 | 0 | - | `adapter-services`, `cell-registers` |
| [`retained-root-after-purge`](shells/retained-root-after-purge.json) | 3 | 0 | - | `fold-persisted`, `unit-store` |
| [`retained-trust-predecessor`](shells/retained-trust-predecessor.json) | 20 | 0 | - | `erasure`, `fold-persisted`, `reclaim-ledger`, `tx`, `writer` |
| [`retirement-gate`](shells/retirement-gate.json) | 9 | 4 | - | `domain`, `erase-ledger`, `erasure`, every crate |
| [`reverse-birth`](shells/reverse-birth.json) | 80 | 4 | - | `erasure`, `fold-persisted`, `frame-evidence`, `gc`, `lineage`, `reclaim-ledger`, `reclaim`, `unit-contract`, `unit-store`, `writer` |
| [`root-chain`](shells/root-chain.json) | 21 | 0 | - | `tx`, `writer` |
| [`root-publication-exclusive`](shells/root-publication-exclusive.json) | 8 | 0 | - | `unit-store`, `writer` |
| [`root-ranking-coordinates`](shells/root-ranking-coordinates.json) | 2 | 0 | - | `erasure`, `reclaim` |
| [`root-sketches`](shells/root-sketches.json) | 1 | 0 | - | `writer` |
| [`route-journal`](shells/route-journal.json) | 135 | 0 | - | `adapter-api`, `adapter-services`, `cell-membership`, `cell-records`, `cell-registers`, `cell` |
| [`router-pass`](shells/router-pass.json) | 13 | 0 | - | `writer` |
| [`row-addresses`](shells/row-addresses.json) | 29 | 5 | - | `adapter-feeds`, `adapter-services`, `fold-persisted`, `tx` |
| [`row-expiry`](shells/row-expiry.json) | 35 | 0 | - | `adapter-feeds`, `adapter-services`, `changes`, `domain`, `query-scan`, `query`, `schema`, `tx` |
| [`row-filter`](shells/row-filter.json) | 8 | 0 | - | `query`, `read` |
| [`row-lifetime`](shells/row-lifetime.json) | 2 | 0 | - | `query` |
| [`rows-only`](shells/rows-only.json) | 35 | 0 | - | `adapter-api`, `columnar`, `cow-tree`, `eval`, `fold-persisted`, `format`, `ipc`, `query` |
| [`s3e-typed-refusals`](shells/s3e-typed-refusals.json) | 18 | 0 | - | `cell`, `fold-persisted`, `history`, `rust/proto`, `tx`, `wire`, `writer` |
| [`scalar-list-reads`](shells/scalar-list-reads.json) | 12 | 0 | - | `storage-encoding` |
| [`scalar-trace`](shells/scalar-trace.json) | 43 | 1 | - | `cell-membership`, `datum/geometry`, `eval`, `geometry`, `host`, `index`, `lang`, `pgwire`, `plan`, `query-scan`, `query`, `scalar`, `sql-indexes`, `sql`, `storage-encoding`, `text`, `value`, `verification/rtdb` |
| [`scan-page-window-proof`](shells/scan-page-window-proof.json) | 2 | 0 | - | `frame-evidence` |
| [`scan`](shells/scan.json) | 21 | 5 | - | `fold-core`, `fold-persisted`, `query-scan` |
| [`scope-mail-deleted`](shells/scope-mail-deleted.json) | 1 | 1 | - | `cell`, `rust/**` |
| [`scoped-delivery`](shells/scoped-delivery.json) | 38 | 1 | - | `adapter-feeds`, `adapter-services`, `auth`, `cell-records`, `cell-registers`, `cell`, `clock`, `session`, `writer` |
| [`scoped-erase-publication`](shells/scoped-erase-publication.json) | 1 | 0 | - | `erasure` |
| [`scoped-erase`](shells/scoped-erase.json) | 5 | 0 | - | `erasure`, `tx-derive`, `writer` |
| [`scoped-feed-frontier`](shells/scoped-feed-frontier.json) | 7 | 0 | - | `adapter-services`, `host`, `native-api` |
| [`scoped-progress`](shells/scoped-progress.json) | 15 | 0 | - | `adapter-services`, `native-api`, `session` |
| [`scoped-text-corpus`](shells/scoped-text-corpus.json) | 11 | 0 | - | `host`, `query`, `read`, `text-epochs`, `tx-derive` |
| [`seal-evidence`](shells/seal-evidence.json) | 137 | 2 | - | `adapter-api`, `adapter-services`, `cell-custody`, `cell-registers`, `cell`, `erasure`, `frame-evidence`, `host`, `log`, `pool-feed`, `reclaim-ledger`, `rust/proto`, `session`, `submit`, `tx-contract`, `tx`, `unit-store`, `value`, `writer`, every crate |
| [`sealed-changes`](shells/sealed-changes.json) | 78 | 4 | - | `adapter-feeds`, `adapter-services`, `catalog`, `cell`, `changes`, `fold-persisted`, `format`, `host`, `maintenance`, `query`, `writer` |
| [`search-declaration`](shells/search-declaration.json) | 10 | 0 | - | `text` |
| [`seat-candidates`](shells/seat-candidates.json) | 1 | 0 | - | `cell-membership` |
| [`seat-roll`](shells/seat-roll.json) | 43 | 0 | - | `cell`, `writer` |
| [`section-coverage`](shells/section-coverage.json) | 26 | 2 | - | `adapter-services`, `fold-persisted`, `index-section`, `index`, `maintenance`, `query`, `sql-indexes`, `tx` |
| [`segment-unit-filter`](shells/segment-unit-filter.json) | 23 | 1 | - | `catalog`, `erasure`, `fold-core`, `fold-persisted`, `format`, `maintenance`, `writer` |
| [`series-slots`](shells/series-slots.json) | 10 | 0 | - | `fold-persisted`, `format` |
| [`session-state`](shells/session-state.json) | 40 | 0 | - | `session` |
| [`shard-clock`](shells/shard-clock.json) | 0 | 1 | - | `writer` |
| [`shard-completeness`](shells/shard-completeness.json) | 2 | 0 | - | `writer` |
| [`shard-disposal`](shells/shard-disposal.json) | 6 | 0 | - | `erasure`, `reclaim-ledger`, `writer` |
| [`shard-expiry`](shells/shard-expiry.json) | 2 | 0 | - | `tx` |
| [`shard-flush-erasure`](shells/shard-flush-erasure.json) | 14 | 0 | - | `reclaim`, `tx`, `writer` |
| [`shard-holder-reads`](shells/shard-holder-reads.json) | 2 | 2 | - | `domain`, `schema`, `storage-encoding`, `tx` |
| [`shard-lifecycle-guard`](shells/shard-lifecycle-guard.json) | 6 | 1 | - | `cell`, `fold-persisted`, `writer` |
| [`shard-placement`](shells/shard-placement.json) | 2 | 0 | - | `history` |
| [`shard-ranked-merge`](shells/shard-ranked-merge.json) | 5 | 1 | - | `index`, `query`, `read` |
| [`shard-records`](shells/shard-records.json) | 3 | 0 | - | `tx`, `writer` |
| [`shard-routers`](shells/shard-routers.json) | 7 | 0 | - | `cell`, `erasure`, `writer` |
| [`shard-shares`](shells/shard-shares.json) | 15 | 0 | - | `fold-persisted`, `query-scan`, `query` |
| [`shard-sweep`](shells/shard-sweep.json) | 2 | 1 | - | `tx`, `writer` |
| [`shard-text-epochs`](shells/shard-text-epochs.json) | 6 | 4 | - | `adapter-feeds`, `fold-persisted`, `text-epochs`, `tx-derive`, `tx` |
| [`shard-total-clearance-transfer`](shells/shard-total-clearance-transfer.json) | 0 | 1 | - | `tx` |
| [`sharded-serving`](shells/sharded-serving.json) | 4 | 0 | - | `fold-persisted`, `plan` |
| [`share-row-addresses`](shells/share-row-addresses.json) | 3 | 0 | - | `tx-contract`, `tx` |
| [`shared-reach`](shells/shared-reach.json) | 95 | 1 | - | `blob`, `erase-ledger`, `erasure`, `gc`, `reclaim-ledger`, `unit-contract`, `unit-store`, `writer` |
| [`signed-slice-replacement`](shells/signed-slice-replacement.json) | 6 | 0 | - | `index`, `maintenance` |
| [`sim-turns`](shells/sim-turns.json) | 22 | 0 | - | `sim` |
| [`sort-cutoff`](shells/sort-cutoff.json) | 13 | 1 | - | `query`, `sql-indexes`, `text` |
| [`span-admission`](shells/span-admission.json) | 1 | 0 | - | `adapter-services` |
| [`span-recording`](shells/span-recording.json) | 8 | 0 | - | `observe` |
| [`speculative-submit-settlement`](shells/speculative-submit-settlement.json) | 16 | 0 | - | `adapter-services`, `domain`, `fold-persisted`, `writer` |
| [`split-handoff`](shells/split-handoff.json) | 2 | 0 | - | `format-keys`, `tx` |
| [`sql-pinned-capture`](shells/sql-pinned-capture.json) | 31 | 1 | - | `cell`, `fold-persisted`, `plan`, `query-scan`, `query`, `sql-indexes` |
| [`sql-preparation-handoff`](shells/sql-preparation-handoff.json) | 6 | 0 | - | `pgwire`, `session` |
| [`stage-leases`](shells/stage-leases.json) | 21 | 1 | - | `fold-persisted`, `query`, `tx`, `writer-index`, `writer` |
| [`staged-publication`](shells/staged-publication.json) | 142 | 4 | - | `adapter-api`, `adapter-services`, `database`, `domain`, `erasure`, `fold-persisted`, `maintenance`, `reclaim-ledger`, `tx-contract`, `tx-derive`, `tx`, `writer-index`, `writer` |
| [`staged-remote`](shells/staged-remote.json) | 1 | 0 | - | `writer-index` |
| [`staging-disposal`](shells/staging-disposal.json) | 19 | 0 | - | `blob`, `cell`, `erasure`, `reclaim-ledger`, `unit-store` |
| [`standing`](shells/standing.json) | 27 | 1 | - | `cell-registers`, `cell`, `tx`, `writer` |
| [`stated-lengths`](shells/stated-lengths.json) | 3 | 2 | - | `cell-membership`, `maintenance`, `net`, `pgwire`, `read-tiers`, `unit-store`, every crate |
| [`stored-cover`](shells/stored-cover.json) | 2 | 0 | - | `datum/geometry`, `index` |
| [`stream-order`](shells/stream-order.json) | 1 | 0 | - | `frame-evidence` |
| [`strict-scan-producer`](shells/strict-scan-producer.json) | 6 | 0 | - | `adapter-api`, `adapter-feeds`, `adapter-services` |
| [`sub-reader-common-to`](shells/sub-reader-common-to.json) | 3 | 0 | - | `adapter-services` |
| [`submit-reader-scope`](shells/submit-reader-scope.json) | 9 | 0 | - | `adapter-services`, `rust/proto`, `trust`, `wire`, `writer` |
| [`suspension`](shells/suspension.json) | 141 | 3 | - | `adapter-services`, `cell-registers`, `cell`, `domain`, `erasure`, `log`, `reclaim-ledger`, `tx-contract`, `tx-derive`, `tx`, `unit-store`, `writer` |
| [`synced-answers`](shells/synced-answers.json) | 13 | 1 | - | `store-fs` |
| [`system-xact`](shells/system-xact.json) | 4 | 1 | - | `adapter-api`, `bounds`, `query`, `read`, `tx-contract`, `tx-derive`, `tx` |
| [`telemetry-network`](shells/telemetry-network.json) | 5 | 1 | - | `host`, `outbound`, `telemetry` |
| [`temporal-adapters`](shells/temporal-adapters.json) | 11 | 0 | - | `storage-encoding`, `value` |
| [`tenure-fences`](shells/tenure-fences.json) | 18 | 3 | - | `adapter-services`, `cell-membership`, `cell-registers`, `cell`, `identity`, `tx` |
| [`terminal-cut-time`](shells/terminal-cut-time.json) | 4 | 0 | - | `cell`, `writer` |
| [`terminal-disposal`](shells/terminal-disposal.json) | 23 | 0 | - | `cell`, `erasure`, `keys`, `reclaim`, `unit-store`, `writer` |
| [`terminal-principal-revocations`](shells/terminal-principal-revocations.json) | 21 | 0 | - | `cell-registers`, `cell`, `domain`, `fold-persisted`, `iam`, `identity` |
| [`terminal-split`](shells/terminal-split.json) | 9 | 0 | - | `cell-registers`, `cell`, `fold-persisted` |
| [`terminal-successor`](shells/terminal-successor.json) | 57 | 3 | - | `cell-registers`, `cell`, `erase-ledger`, `erasure`, `fold-persisted`, `history`, `unit-contract`, `unit-store`, `writer`, every crate |
| [`terraform-outputs`](shells/terraform-outputs.json) | 0 | 0 | `terraform_outputs` | `**/terraform` |
| [`text-labels`](shells/text-labels.json) | 5 | 0 | - | `tx-derive`, `tx` |
| [`text-scoring`](shells/text-scoring.json) | 23 | 0 | - | `text` |
| [`text-statistics-epoch`](shells/text-statistics-epoch.json) | 86 | 0 | - | `fold-persisted`, `query`, `read`, `text-epochs`, `tx-derive`, `tx`, `writer` |
| [`threshold-root`](shells/threshold-root.json) | 1 | 0 | - | `grpc` |
| [`time-window`](shells/time-window.json) | 4 | 0 | - | `tx`, `writer` |
| [`timed-global`](shells/timed-global.json) | 5 | 0 | - | `tx`, `writer` |
| [`top-page-salt`](shells/top-page-salt.json) | 6 | 0 | - | `fold-persisted` |
| [`total-bound`](shells/total-bound.json) | 8 | 0 | - | `adapter-api`, `schema`, `tx-derive` |
| [`typed-busy`](shells/typed-busy.json) | 22 | 2 | - | `adapter-api`, `adapter-feeds`, `adapter-services`, `log`, `pgwire`, `served`, `wire` |
| [`typed-place-hint`](shells/typed-place-hint.json) | 6 | 0 | - | `adapter-services`, `tx-derive` |
| [`typed-place`](shells/typed-place.json) | 14 | 2 | - | `adapter-api`, `cell-membership`, `cell-registers`, `cell`, `database`, `fold-contract`, `fold-persisted`, `query`, `read`, `schema`, `tx-derive`, `tx`, `writer` |
| [`typed-register-namespace`](shells/typed-register-namespace.json) | 8 | 0 | - | `blob`, `iam`, `register-schema`, `s3` |
| [`unit-binding-retirement`](shells/unit-binding-retirement.json) | 8 | 1 | - | `adapter-api`, `bounds`, `erase-ledger`, `fold-persisted`, `query`, `tx` |
| [`unit-lineage-attach`](shells/unit-lineage-attach.json) | 2 | 0 | - | `query` |
| [`unknown-fields`](shells/unknown-fields.json) | 1 | 5 | - | `datum/geometry`, `storage-encoding`, every crate |
| [`value-fields`](shells/value-fields.json) | 27 | 0 | - | `storage-encoding` |
| [`value-wide`](shells/value-wide.json) | 7 | 0 | - | `storage-encoding` |
| [`version-ordinal-index`](shells/version-ordinal-index.json) | 1 | 0 | - | `typed-index` |
| [`version-time`](shells/version-time.json) | 81 | 4 | - | `**`, `adapter-feeds`, `catalog`, `fold-core`, `fold-persisted`, `format`, `history`, `maintenance`, `query-scan`, `storage-encoding`, `tx-contract`, `tx-derive`, `tx`, `writer` |
| [`view-cache`](shells/view-cache.json) | 111 | 3 | - | `adapter-feeds`, `adapter-services`, `cell`, `database`, `erase-ledger`, `fold-persisted`, `host`, `native-api`, `query`, `resolve`, `session`, `writer` |
| [`whole-stream`](shells/whole-stream.json) | 6 | 2 | - | `adapter-services`, `grpc`, `wire`, every crate |
| [`window-pending`](shells/window-pending.json) | 55 | 0 | - | `domain`, `native-api`, `session`, `tx-contract`, `tx-derive`, `tx`, `writer` |
| [`witness-owners`](shells/witness-owners.json) | 2 | 0 | - | `tx` |
| [`witnessed-assignment`](shells/witnessed-assignment.json) | 10 | 0 | - | `tx`, `writer` |
| [`write-kinds`](shells/write-kinds.json) | 5 | 0 | - | `tx`, `writer` |
| [`writer-base-homes`](shells/writer-base-homes.json) | 4 | 0 | - | `writer` |
| [`xact-grouped`](shells/xact-grouped.json) | 2 | 0 | - | `writer` |

<!-- end index: live-shells -->

## Adapter validation and recorded commitments

After `b757ad66014`, adapter decisions call `validate_canonical` before choosing between retry and fresh judgment.
`window-pending` and `anchored-receipts` follow the cell depth and counter actor checks through the same helper before native encoding.
`staged-publication` follows the ordered digest through the helper that also returns the submission's commitments.
`recorded-request` follows those parts from the judge's cache to the record and checks how the record computes missing parts when the judge never requested a digest.
Both paths retain the primary commitment only when the record omits the arm.
The native path requires canonical bytes and refuses their absence.

## Ledger refusals before writer takeover

`terminal-successor` follows the observed standing through `Seats::read_seat`, the seat decision and takeover.
Only a settled refusal from the lost or unread entry lookup stops the seat on ledger evidence.
An error while looking up that evidence leaves the ledger check to opening.
The seat rejects a changed revision, an ended standing or a refused permit before inspecting the root.
The writer core and the tagged record travel together through takeover.
Only a returning log skips inspection because it cannot serve this pool until adoption.

## Cancellation during membership and idle reclamation

After `6bc969e2f80`, `logkeeper-head-domains` follows renewal and media confirmation through both cancellation branches.
Cancellation attempts withdrawal within a bounded time and refuses entry, while a completed confirmation passes any error to the entry decision.
`membership` checks the withdrawal budget and the displaced agent's park deadline, including the exit when cancellation wins the race with parking.
`authz-receipt-birth` follows a completed keeper report through the delay check to the incident counter even when the report failed.

## History collection under a standing revision

`restorable-floor` checks that writer selection and certification bound the raised position by the observed floor and the standing's collection progress.
The certificate uses the first retained position and the standing's floor frame, rechecks the root register and records the lease deadline against the observed revision.
`staging-disposal` follows that same database through the retirement and fork checks.
`reclaim-wiring` requires a matching parked root and a witnessed lower bound before collection can raise the floor.
The cell routes pruning by the observed stage, and `erase-follow-up-dues` checks the parked stage before waking a suspended database.

## Native database preselection

After `377eb6c0ce9`, `authz-deny-by-default` follows the scoped grant through `configured_answer` in the session admission steps.
The configured branch discards the scope only on success and passes the reason for a refusal to the same disclosure decision as the role branch.
The role branch requires a current capability and every requested right.
Only a read-only grant refusal reaches the caller unchanged.

## Scoped pool watch progress

After `632a1d2685a`, `seal-evidence` checks both the inputs assembled by `cursor_in_scope` and the decisions in `resume_scope` and `resume_cuts`.
The head must name the serving cell, pool and cursor database.
The head cut is required and the committed cut is optional.
Each supplied cut must decode and name that database.

After `78767b8ebc7`, a keeper hint prompts a fresh read of the database under one standing revision.
The cursor no longer carries a predecessor batch or a genesis for the adapter to reopen.
The signed path checks on links, reseals and segment identity remain in `seal-evidence` for the packet evidence that still carries them.

| Former pool watch check | Current enforcement |
| --- | --- |
| Reopen the held seal and link the next batch before delivery | `seal-evidence` checks the bracketed log sample, the exact end position in the standing and agreement on loss before classification. |
| Preserve the terminal batch and verify its tag | The feed reports the cause from the standing. The checks distinguish a drop, a sealed succession and a loss, and refuse a closed log without an end. |
| Bind the resumed head to its database and compare its version before advancing | Poll and subscription check the serving scope and cut identities before using progress. An equal revision can report a later commit. Only declared loss can lower the committed position. |

## Fork census and guard ordering

After `34afa4430fd`, `version-time` checks a delete against the full lineage for a tombstone and uses the masks excluding the parent's erases above the fork cut to decide whether the row ended independently.
The controls swap the two mask sets and challenge the count of lost images.
`adapter-judge-step` follows the greater of the cut position and the applied version through exact lookup failures and both retirement checks.
`version-time` requires the same frontier when an inherited erase prevents a guard from reading changes.

## Reader and pre-takeover root selection

After `ada89640df4`, `seal-evidence` follows the sampled end through both reader opening and the writer's pre-takeover `look`.
Only an unavailable log lets `look` proceed without an end, in which case it keeps the installed image and uses its position.
The controls target the two publication lookups independently and challenge error handling, the replay bound and the opening flag.

## Seek index rows during erasure compaction

After `346451fe381`, `held-image-erasure` checks the fork cap and held attachment selection before a source put can contribute an index key.
Compaction must apply the page mask and keep only entries allowed by the survivor set when one is present.
`erasure-removal` follows that set from the job basis through spill retries and the merge run to the reader for the requested segment and page.
The controls bypass the cap or mask, drop the survivor set at each handoff, or read the wrong segment.

## Session admission and receipt lookup

After `cd2ecd5a1fa`, `exact-replica-admission` checks tenant membership before either authorization path.
`authz-erasure` follows the original request through authorization and checks the erase right on the attached database.
`change-feed` preserves the context refusal, treats cancellation as interruption and checks the attachment again before reading.
`view-cache` follows receipt lookup through the same final attachment check as submission, keeping prior use uncertain on refusal.
The controls bypass each decision, conflate refusal with cancellation and release a receipt without checking its attachment.
Separate controls target submission and lookup so that either path can fail independently.

## Retired objects in purge receipts

After `0081c82e4cb`, the final refusal in `Collector::superseded` no longer covers every retired key.
`purge-receipt` follows the final retirement and earlier records through the kept-root check.
Only a row object still present in the store and read by another live family member takes the shared path.
A missing object still needs a settled retirement, even if a relative names it.
The controls drop either source of retired keys, admit the retiring member as its own reader and mistake a missing retirement record for settlement.

## Root retirement during a pending disposal

After `0081c82e4cb`, a disposed database can shed its root objects while a relative still needs some of its files.
The `reclaim-wiring` rule that requires a kernel deletion decision now covers both disposal sweeps.
The early sweep stops for any fork edge or birth root.
It probes the root keys before listing claims, refreshing family reachability and checking disposal again.
Only an unclaimed key with a deletion decision over all readers and a successfully closed probe can retire.

## Incidents and kept evidence without the segment protocol

After `d4251fa329f`, `c0431bbd851` and `78767b8ebc7` the writer holds no sealed batch of a rival history, and the three files that judged one are gone.

| Rule | Disposition |
| --- | --- |
| `standing` · the withdrawn writer bounds the held seal by the last acknowledgement before reporting | REPLACED. An incident holds no seal any more. The cell keeps the fault of a withdrawn writer in its tenancy, and an act goes on only once the fault is recorded (`cell/src/lifecycle/acts.rs`). |
| `standing` · only a successful record of the pending incident marks it recorded | REPLACED by two rules: an incident is settled only after its record, and its evidence is stored before the quarantine that names its digest (`cell/src/lifecycle/pool_heads.rs`). |
| `standing` · the writer performs no control-register I/O | KEPT. `writer/src/pipeline/quarantine.rs` is gone, so the list no longer names it. |
| `seal-evidence` · quarantine requires a head continuing the exact held batch; quarantine checks fresh and retained successors at the selected revision | DELETED. A clearance takes the log over and reads it back to its tip. `seat-roll` holds that rule. |
| `kept-evidence` · `left_at` and `published_boundary` judge kept evidence | DELETED with their files. Neither file is an exception any more, so the rule over all crates refuses such a judgment there. |

## One restore, by the seated writer

`78767b8ebc7` deleted the restore that a parked head hid, and the segments that a writer handed a root to.
Only the writer of a database restores it now, by one beacon in its own log, and Logkeeper owns every roll.

| Rule | Disposition |
| --- | --- |
| `hosted-history-basis` · a Restore marker is assigned with the R127 predecessor and keeper observation | REBOUND to `RewindPort`. It also asks that the marker states the assigned time. |
| `hosted-history-basis` · cold receipt retry checks the marker instant | REBOUND to `RecordedRestore::names_cut`, under a name without the cold path. |
| `hosted-history-basis` · a scoped restore steps past every ordered clock and inherited erase and observes both inclusive floors | DELETED with `HiddenPort`. The marker rule above takes both clocks of the seated writer. `n1-idle-floor` holds that the predecessor covers the inherited erases, and `group-commit` that the census moment covers both floors. |
| `checkpoint-made` · a cut root parks on its stored object read back, on its own masking record and at the compared end | REBOUND to `CutRoot::store`. The rule on the park beside it holds the masking mark, the end and the digest. |
| `checkpoint-made` · the four rules on `newest_rooted`, for a recovery roll, a segment roll and a withdrawn writer | DELETED. A serving writer moves the root of its log by a trim alone. `retained-trust-predecessor` and `restore-chain` hold that a trim names a registered root that was read back. |
| `checkpoint-made` · the packet that the fence closed, and the reserved opening of the private frame | DELETED. `durable-writes` holds that the marker lands as one reserved control, and `hold-private-rewind` that the receipt is settled only behind it. |
| `hold-private-rewind` · a finisher checks the kept end; a receipt names the erases; reopening a private receipt | DELETED. Nobody finishes the frame of another writer. The rule on the saved receipt holds its database, retry key and marker, and `restore-order` that the erases are read again on the live writer. |
| `hold-private-rewind` · a receipt is unreadable only when it is absent under a parked private head | DELETED. The rule on receipt and pending commit evidence holds what an absent receipt says, and the rule on a stored receipt that a damaged one is never refused as not applied. |

## Moves, ends and cuts on the scoped log

After `78767b8ebc7` a move takes the log over at the root where its source parked it, and the record of the database names each end.
No evidence of a foreign head is judged again on the way.

| Rule | Disposition |
| --- | --- |
| `terminal-successor` · pool adoption passes its checked source head for cut evidence | DELETED. `pool-due-move` holds that the destination takes the log only for the recorded move, at the end that it names. |
| `terminal-successor` · cold move rechecks the raised floor seal before the destination CAS; `database-runtime` · a parked move resolves the floor through the reader selected at the checked source opening | DELETED. No floor frame is read in a move. `seat-roll` holds that the log is parked again only at the tip and the durable root that the source left. |
| `terminal-successor` · pool adoption reads the logical birth version from the checked source fold | DELETED. The root goes along unchanged, and with it the birth version. |
| `seal-evidence` · the foreign keeper head supplies a verified departure before terminal interpretation | DELETED. `route-journal` holds that a standing read refuses a moving or departed database, and an End starts from that read. |
| `r79-certified-fork` · the unplaced fork compares the batch with an LSN from the parent stream map | DELETED. `seat-roll` holds that a fork is selected at the version asked, below the refreshed head. `suspension` holds that an ended parent has to retain that cut. |
| `terminal-split` · a recorded End is read at the position of the frame that states its version | REPLACED by two rules. A successor ends a database only at the parked end that its decision names, and an End is read at the position in that decision. |
| `suspension` · the version of a suspended cut is the one that the signed frame at it states | REBOUND to `Seats::parked_record`, under a name that also tells of the end that the parker recorded. |
| `seal-evidence` · a sealed cut opens through the retained view and the database's own log | REPLACED by two rules. The cell asks its retained view, and the view reads the applied prefix and the log of its own database, on a writer and on a follower. |
| `hold-private-rewind` · the eraser settles a pending private rewind | DELETED with the private rewind. |
| `hold-private-rewind` · a Drop judges unread restore evidence under the counter decision | DELETED with the hidden restore. `terminal-successor` holds the counter decision over unread ledgers. |
| `kept-evidence` · `overtaken_checkpoint`, `finish_from_receipt` and `read` judge kept evidence | DELETED with these functions. `flush.rs` and `restore.rs` of the writer are no exceptions any more, so the rule over all crates refuses such a judgment there. |

## Drops and parked receipts on the scoped log

| Rule | Disposition |
| --- | --- |
| `terminal-successor` · a Drop without a corroborated held batch binds its incident and ends only at a tail that Logkeeper certifies | REPLACED. The takeover of the log fences its writer, and the rule on an undisputed Drop holds that the tail is read behind it. `suspension` holds that the order names the observed quarantine, and `drop-deadline` that the end keeps it. The new rule holds that the end is written over the judged record, at the end that the route read. |
| `terminal-successor` · a Drop under a restore ends the base that the ledger, the standing and the order were judged on | DELETED with the hidden restore. The new rule above holds that a Drop judges and ends one record. |
| `seal-evidence` · a parked seal must match the committed checkpoint and hold the cut; a fork uses the parent parked seal if the keepers no longer hold it | DELETED. A fork reads its parent through a reader of the log or of the durable root, and looks for no seal. The rule on a parked head holds that a kept receipt is shown only for its database, position and writer epoch. |
| `erase-retirement` · archived retries resume closure and review without another rebuild | REBOUND to `review_images`. |

## Replay, awake recovery and version lines on the scoped log

A writer now replays its log through one ordered read, and its open of the log fences whoever still writes there.

| Rule | Disposition |
| --- | --- |
| `native-decisions` · quarantine precedes installation of the returned state | REBOUND to `replay` and `replay_from`, under a name that tells what is checked now. The quarantine stands in the record of the database, and the writer keeps only the fault of a log that contradicted its prefix. |
| `root-chain` · takeover propagates a digest conflict before advancing | DELETED with the takeover's own backfill. Replay is the only reader that binds digests, and the rule on a conflicting reread holds that it refuses. The rule on a missing digest window holds that a root reads the whole range from the log. |
| `tenure-fences` · the awake timer recovers a writer only over a certified quorum fence; a certified awake recovery seats only the exact revision | DELETED with `AwakeAct::Recover`. The timer has two acts left, and the rule beside them holds that it fences another node's writer only on a settled exact absence and retries an unresolved one. |
| `cut-coordinate-ports` · a database that committed nothing is on the line of its birth root | DELETED with the second derivation of the line. `birth-root-coordinates` holds that the writer takes its line from the committed prefix, and that a stored root has the line of its publication, its birth or its fork. |
| `fixed-table-profile` · sealed groups use append-bearing keeper syncs | DELETED. The benchmark no longer samples the keepers' write-ahead log. |
| `fixed-table-profile` · the round merges completed case snapshots | REBOUND to the end of a case, without that sample. |

## Collection, fork pins and holds on the scoped log

The scoped log and later extractions renamed what these laws read. Each behaviour still stands, so each law is rebound and none is deleted.

| Rule | Disposition |
| --- | --- |
| `shared-reach` · a raised floor can replace local root evidence only under aligned admission | REBOUND to the database that the pass read. It also holds now that the newest root must be the installed recovery basis. |
| `shared-reach` · an erase near its deadline; a pass over an incomplete point; `page-successors` · orphan collection witnesses before inventory | REBOUND to the same calls, which take the read database in place of a head and a log. |
| `lifecycle-receipts` · only the failed act preserves the original certainty of its refusal | REBOUND to `quarantined_during`, which names the quarantine. |
| `terminal-successor` · only the one record of a restore that ended with the database may lie past its end | REBOUND to the range that the order of the Drop judges. |
| `hold-issuer-handoff` · G7 one post-create re-scan | REBOUND. It also holds now that each member's stream is settled on the writer's own log. |
| `registered-retained-roots` · the child basis checks publication; awake selection includes covered roots | REBOUND to the parent's `RootCut`. The first law names the cut and no checkpoint. |
| `restore-scales` · the writer's exact child basis crosses the root opener as a version | REBOUND to `RootCut` and the contracted `needs_exact_cut`. |
| `funded-clock-range` · only single byte-key columns use byte bounds | REBOUND to `branch_table.rs` and the contracted `byte_range`. |

## Disposal and history pages from the standing

After `78767b8ebc7` the standing says that a database is over, and a history page rests on archived packets alone.

| Rule | Disposition |
| --- | --- |
| `drop-deadline` · the register disposal's proof, claim, recorded ends and foreign reservation | REBOUND to `RegisterDisposer::proven_over`. The standing replaces the head and its terminal evidence. |
| `drop-deadline` · a fence bars a birth in every pool of its storage domain | REBOUND. The standing retires an unborn id for the whole cell, so no route is asked. |
| `drop-deadline` · a failed drop-register read pages with an unknown deadline | DELETED. The deadline stands in the order that the disposal already holds, so paging reads nothing that can fail. |
| `disposal-tombstone` · only a stored order matching the selected record supplies the revision | SPLIT. The collection takes the revision of the standing's order, and `drop-deadline` holds that only an ordered drop has one. |
| `disposal-tombstone` · the child's parent through unlink and collection, the armed timer, the tail that opens | REBOUND to the scoped log, which needs no handle on the parent's log. |
| `archive-floor-coordinates` · the signed floor | DELETED. `restorable-floor` holds that retirement uses the frame of the raise in force. `reverse-birth` is rebound to the same bound. |
| `archive-floor-coordinates` · the genesis probe, the page advance, the retained batch, the anchor and the head recheck; `seal-evidence` · history links the next batch | DELETED with the segment protocol. `history-boundaries` holds that a page checks its retention twice and that its packets follow without a gap. A failed archive read now returns before the second check. |

## A declared loss without a boundary root

`c0431bbd851` deleted `writer/src/pipeline/fork/boundary.rs`, which derived a root at the sealed end of a lost database without a writer.
A loss now ends the log at the installed root that its successor continues, and Logkeeper proves that end.

| Rule | Disposition |
| --- | --- |
| `registered-retained-roots` · the seat, the settled erasure, the ledger reading, the reopened checkpoint, the cut, the staging and the masking bound of the boundary root | DELETED with the file. `checkpoint-made` holds what replaced them: the order is reserved only at the installed root, the declared cut must match the verified proof, and the successor is born only from that root. `lost-roots` holds that the loss ends at the cut that the birth records. |
| `registered-retained-roots` · boundary coverage arms erasure from the beginning of every ledger | MOVED to the seat. A root that no coverage record names stays withheld, and the writer that opens on it owes the erases from the start of every ledger (`writer/src/pipeline/seat.rs`). |
| `k12-refreeze-after-clear` · a root cut without a writer keeps what the pending resolution must name | DELETED with the file, which held the only shipped call of `LineageErasures::before_resolution`. The rule over that function stays while the function does. |

## Erase searches and declared-loss predecessors

After `0081c82e4cb`, `erase-retirement` distinguishes a key lease from an open upload when deciding whether to search an ended issuer's relatives.
Only success or a key lease clears the upload check.
The issuer must still have closed writer claims and no remaining roots.

`shared-reach` checks each relative named by a missing line before recording an unproven erase.
Only the issuer's declared-loss predecessor can count as destroyed before disposal settles.
It needs a recorded loss cut and a settled lost log whose last key lease has expired.
Each object, catalog page and erasure patch in its final retirement must be missing with retirement settled, and none may appear in the inventory of objects and claims.
The controls challenge the predecessor identity, both sources of row data and the issuer and predecessor lease checks independently.

## Protected catalogs after disposal

After `3b89ebc3603`, `erase-shards` checks the protected image on disposal and when the covered image is absent or empty.
The newest publication wins ties against fork edges and birth references and must pass a fresh publication check.
A winning pin identifies the catalog by database, position and digest even after its publication leaves the register.
If the pinned object is missing, erasure rechecks and opens the publication when one exists.
Only a missing object with no publication can turn a failed pinned lookup into absence.
The controls bypass each publication recheck independently, discard the fallback publication and extend fallback to other errors.
They also drop each pin source, change the ordering or identity and suppress lookup or decoding errors.

## Fallback roots and descendants born during erasure

After `277880251bb`, `registered-retained-roots` requires the writer to observe the installed seal only for its own image at the installed log position.
The controls drop each guard independently.
`erase-shards` requires the outside reader walk to exclude a newly opened descendant when any ancestor belongs to the erase subtree.
The controls check only the database itself or skip every outside reader.

## Retirement records after a transfer

After `08cd3e45d5c`, `shared-reach` and `reclaim-wiring` keep transferred objects out of the deletion list.
A transfer keeps work pending for final disposal, a reader in the same database or a page in the owner's directory.
The controls remove each condition, use the reader's directory, keep every record or overwrite an earlier wait.

## Lineage masks and punctures at the parked cut

After `aaf53c5d99c`, the five park laws below require `prepare_rest` to check the current erasure reading after finishing owed work and before flushing.
Either unresolved erasures or a nonempty set of unapplied masks at that reading's mark triggers `apply_lineage_masks`.
The controls omit the application, invert the guard or the emptiness test, require both triggers or discard an application failure.
The lookup itself uses `map_or(false, ...)`, so these laws do not establish that lookup errors stop the park.

After `08cd3e45d5c`, `durable-writes`, `registered-retained-roots`, `restore-chain`, `seat-roll` and `terminal-successor` require `prepare_rest` to log punctures after coverage and before opening the checkpoint.
The controls omit the call, change its writer epoch, ignore a failure or open the checkpoint first.

## Session send admission and receipt release

After `1de2cbaf568`, `authz-deny-by-default` follows the read-only grant check into `admission_step::read_only_refusal`.
Only a named refusal reaches the predicate, and the caller compares its code with `READ_ONLY_GRANT`.
`authz-erasure`, `scoped-delivery` and `view-cache` require `native-before-lookup` to preserve the refusal and return `Key::Uncompared` before a native write or receipt lookup.
The callers pass both values to `WriteEnd::before`.

After `8869137bc74`, `window-pending` follows the submission budget into `Budget::send_gate`.
Cancellation takes precedence over the zero-wait deadline check, and only `Send` admits another attempt.
The controls bypass cancellation, change the wait and let a lapsed call proceed.

`scoped-delivery` follows the ordered receipt and the final attachment check into `admission_step::release_receipt`.
The helper returns the original attachment error so that `WriteEnd::behind` preserves uncertainty about prior use.
The controls skip the check, release a refused receipt or treat an uncertain outcome as answered.

## Embedded session and cursor dispatch

After `b916cb6d400`, `authz-deny-by-default` follows the caller's database handle, catalog name and application through the four arguments of `OpenSession` to `session::open`.
The selected region supplies both the process owner and the catalog check.
The ban on unchecked username authentication covers the SQL slots and their submodules.

`authz-embedded-work-classes` follows `CursorSchema` from the embedded table through output ownership and handle lookup to `deliver_cursor_schema`.
The SQL arm writes the prepared schema only in the acceptance callback of the cursor's delivery claim.
The controls swap arguments, substitute handles, invert the Arrow release check and bypass the claim.

## Typed text corrections in tx-derive

After `5405c3711d`, `text-statistics-epoch` follows the correction evidence from `republish_erased_corpora` into `collect_erased_places`.
The replacement corpus uses the snapshot's lineage masks extended with staged erases and exact versions at the same cut.
For a write at a corrected place, `join_erase` assigns the source changes to that key and place before the author can publish a separate edit.
The controls discard the correction evidence, bypass the overlay, reset the erase ordinal or empty the joined changes.

## Read admission through the seated writer

After `883bf2a4f0`, `captured-erasure` follows `ReadWriter::committed_masks` through the writer's region-checked `read_masks`.
`owner-family-admission` checks that the same writer supplies the local head and the masks used to open it when the database has predecessors.
`view-cache` and `answer-guard` follow the seat's token binding through the port to the writer that holds the answers.

`read-consistency` checks that speculative admission forwards the generation, epoch and pool and rejects a position below the floor read from database standing.
The writer checks the published place, confirms that the seat is current and uses its epoch to check the latest grant for the same generation.
`scoped-delivery` follows the unchanged suspend adjustment in `HeldSince::until` to the clock crate.

## Suspension checks at writer admission and append

The `suspension` shell follows the database placement from the writer options into the seat's admission check and the refusal it returns.
For scoped requests the writer checks the pool, reads the seat epoch, confirms leadership with `led_now` and checks the held grant before the final live-seat and authority checks.
The append authority takes the log, seat, admission and placement from the same database.
Both initial sealing and resealing pass every frame through admission with that log's record codec and the frame's own record and sections.
The controls challenge the epoch comparison, leadership and seat checks, both calls to frame admission and the classification of every member of a group.

## Receipts at the parked end

The writer now parks the log on the stored image digest at the settled end.
`seal-evidence` requires `seat-roll` for archiving through that end before the root cut and withdrawing on an uncertain park.
It requires `checkpoint-made` for the chain and masking mark at that cut and for the log's comparison of both the sealed position and the root digest.

The cell checks the observed tenure before asking the held seat to park.
It keeps the receipt before recording the end against the standing it judged.
When the writer appended nothing, the cell can use an earlier receipt or an archived packet ending at that same position.
Certification reads the parked log again and pairs its digest and checked root with a verified packet ending there.
When showing a parked head, the cell opens the receipt for the observed database and position only if the writer epoch matches.

The `suspension` shell follows the selected serving revision through both routes to a suspended standing.
For a parked log, the cell compares against the prior standing and rereads it after an uncertain reply.
It can retry under the same seat with the new revision's successor.
For a writing log, the cell checks tenure, parks the seat and records the end and suspension in one standing write.
Both routes require a receipt unless the physical position and logical version are both zero.

## Planned writer handoff and uncertain outcomes

A planned move hands the successor a standing revision and the previous writer's identity.
The source no longer returns a fenced segment cut.
`membership` requires the observed tenure to match before withdrawal, stops the seat's tasks and follows the withdrawal through the writer's after-cut queue.
The writer closes the seat and waits for outstanding sends before answering.
The source releases the seat even on failure and returns the predecessor only on success.

`membership` also requires `seat-roll` for exclusion of sends after closure, `suspension` for the pinned wake permit and `seal-evidence` for recovery through the replayed tip under the current generation.
The handed permit must match both revision and writer even when the successor is the same node.

`operator-authority` requires a failed withdrawal to report uncertain prior use.
For a failed park it checks the original seat's occupancy under the database turn.
A vacant seat or a different epoch releases that tenure, while an adapter handoff keeps the redirect.

## Fork admission and image selection

`suspension` follows the birth plan through the open and write acts to the fresh observation of the parent at the requested cut.
An ended parent must retain that cut.
`hold-private-rewind` and `suspension` check that the restore frame is translated to a version before the undone interval is tested and that a live parent passes quarantine and suspension checks.

`database-runtime` follows the requested position into the fork image.
Only a seat that matches the observed tenure supplies the ordinary image.
The cold path selects a reader from the observed log and standing, opens its runtime and uses both ends of the keeper time window.

## Thread CPU time and core dumps through rustix

After `bdefa18474`, the `host-effects` shell follows the current thread's CPU clock through the checked seconds and nanoseconds conversions into the returned duration.
The read and both conversions must propagate failures with `THREAD_CPU`.
The `plaintext-egress` shell requires zero soft and hard core limits on Unix and `NotDumpable` on Linux.
Each operation must propagate its error before `disable` can report success.

## Sealed reads from database standing

Before End, the seats check the requested revision against the parked observation and require full Home history from its reader.
The `database-runtime` shell follows that reader to the recorded database for a parked live log.
The `sealed-changes` shell checks that the database still belongs to the pool and that its standing records a seal with a retained root.
The successor order supplies the hold deadline, which the reader checks against keeper time before checking disposal again.
The reader combines the recorded floor with the admitted view's floor and masks the applied head.
The terminal reader checks the closing root and the applied end, then refreshes the ledgers before returning.
The host builds the reader with the writer databases' opener, control records and configured log identities.

## Receipt release after a verified append

The `multi-replay` shell follows the verified cursor and the submitted frames into the settled batch and committed packet.
The writer pairs staged writes with the ordered speculative prefix, applies the group and checks the consumed cursor against the verified append.
The old checks for deferred evidence packs move to packet construction, retention and confirmation of ownership after installation.
Both installation and acknowledgement map the current tenure to the group's epoch before receipts can leave the writer.

## Writer placement and wake admission

The `terminal-successor` shell follows the observed stage and writer key through placement.
A writer without a seat remains unseated, and a database that left the pool gets its destination from the departure for its observed lifetime.
The `tenure-fences` shell follows demand and timer wakes through the shared writer lookup, which binds the standing record to the writing generation of that database.
The `suspension` shell checks that wake admission uses the standing and that a handoff carries its predecessor revision and writer into the seal.
The seat derives the grant and epoch floor from the observed standing, opens the writer with that grant and installs it after confirming the tenure.

## Key readiness and writer handoff

The `membership` shell follows the pool log's key readiness check on both nodes.
The source checks its keys before and after asking the ranked successor, and the answer must repeat the database, standing revision, successor and nonce.
The successor checks its own eligibility and the asking writer at that revision before reporting readiness.
The handoff checks the requested epoch against both the held seat and the observed writer before withdrawal.
The source releases the seat after withdrawal and returns the observed revision and writer only on success.
An uncertain withdrawal reports unknown prior use.

## Fork version coordinates

The `birth-root-coordinates` shell follows the writer's fork request through answer custody to the committed prefix that supplies its version line.
The cell selects the signed birth when present and reads its first frame.
For a parked fork without a kept birth, the cell decodes the observed database's durable root and delegates to the stored root's version line.
These checks replace the former writer runtime lookup and the cell's local match on fork roots.

## Pool maintenance during a move

`pool-due-move` follows the pending move in database standing through admission, adoption and retry.
The destination checks the order and revision, compares the source tip with the recorded cut before adoption and checks both the local tip and durable root before parking.
Even a retry that finds the log parked stages the parked report and index activations before returning success.
The source checks the selected move before clearing the generations it handed over.
Due execution uses the observed log and route, and a relative asking for work must pass the standing and pool check before the family comparison.

## Writes counted by lifecycle receipts

`lifecycle-receipts` follows Drop and successor orders through the same conditional End write.
Suspend either replaces the standing of a parked database or writes the suspension as it vacates the writer's seat.
Move counts the writes that begin and finish the move separately.
Only a confirmed conflict retracts the corresponding standing write from the count.
The seated writer's restore counts unless its refusal says `NotApplied`, and a successful restore returns the recorded marker position.
Logkeeper mutations retract their count only on `MutationError::Refused`.

## Drop and Loss at the observed standing

`lifecycle-receipts` checks that Drop judges the order before marking a suspension as relied on.
`suspension` compares the named writer with the epoch held by that suspension.
`terminal-successor` follows the ledger decision through takeover of a writing or returning log.
The pool reads the tip after takeover and refuses a scoped order that could precede a commit in the unsuspended epoch.

`drop-deadline` follows the parked cut or the tip through the write that stores the order and clears the seat against the observed tag.
Reading a quarantined Drop recovers the digest and the revision immediately before that write.
Reading a Loss requires the requested revision, the stored end position, the same successor and complete evidence.

## Suspensions and the writer seat

The `standing` shell follows a standing edit from the expected revision through the suspension guard to the comparison against the observed record tag.
An uncertain write can be confirmed only by a reread of the requested standing at a later revision.

The `suspension` shell follows both a new suspension and its retry to the packet kept at the original fence.
Resume checks the requested position and time and sets the lowest eligible successor epoch above the retired epochs.
The writer seat and the completed Resume share a single register write.
The caller compares the recorded completion revision and writer epoch with the seat it received.
Withdrawal checks that the selected Resume is still parked and compares against the record it read, so it cannot overwrite a concurrent completion.

## Restorable floors and collection under database standing

The `restorable-floor` shell follows a writer's floor raise through `put_floor` to the revision of the database standing it read.
The writer maps the version to its frame and retries a changed standing before collection.
A prepared checkpoint certifies the consumed cut and carries the floor already in force.
Committing its retention policy checks the settled writer, holds, floor and pins again.

Awake collection waits for the raise and reads the requested database through the writer's log.
Parked collection uses the standing returned by the raise.
Archive retirement uses the recorded frame, while root ranking uses the floor version and time and filters the witness against the observed log state.
Replacing the prior root requires the installed cursor and digest to identify the selected image and the archive to hold the required version within that image's position.

## Erasure delivery and staged retirement

`predicate-erasure` follows the writer's log handle alongside the earliest recorded deadline.
Delivery samples that log directly and refuses work with an outstanding deadline if the sample fails.
`staged-publication` requires settled authority and a current seat before using the log clock to retire unheld payloads.
Release retirement and root publication in `fold-subfolds` both use the floor position from the database standing.

## Pin admission after `d9070ea1fd`

`change-feed` checks the acknowledgement against the captured head before a covered cursor can return its existing grant.
The writer checks that grant against the pending lower bound, which the seat has already widened.
At ordering, the writer passes the live enrollment, start and expiry to `desk_step::same_pin` and refuses a mismatch before reserving a position.
The controls substitute the requested values for each live field and try reserving a beacon before the check.
For a new enrollment the writer checks the standing floor and the feed resume position, starts the window at the later of the folded and fresh lower bounds, and uses the fresh upper bound and the warning deadline.
`pin-floor` follows the same pending bound into the applied head that judges a placement.
`writer-base-homes` follows the time admitted against the database standing and the readable range through placement to the append bounded by that judgement.

## Restore through the database writer after `c0431bbd85`

`durable-writes` follows a restore through the same writer even when the database started parked.
The writer persists the masked census, carries its digest and the marker in one reserved control, and returns the opening after the seat admits the acknowledgement and the writer applies the packet.
Failed settlement puts the writer into recovery.
The restore module no longer has permission to cut or store a parked root or apply log records directly.

## Root certification with committed cursors

`image-chain` follows both ways the flush writer certifies a root.
The retention plan captures the consumed cursor of the pending cut whose frontier and metadata match the image, then checks the tip again before placement.
Direct certification selects the matching cut's cursor or the cursor at the applied head, and refuses missing evidence.
After `c0431bbd85` a loss successor opens the parent's installed root by database, position and digest.
It checks the returned bytes and the decoded parent cut before inheriting the image.

`durable-writes` follows the settled writer through complete coverage, certification, retirement registration and storage.
The former writerless boundary has no exemption to put a published root.
The loss path must open the published parent from the register, pin that image, register the child basis and store the birth root with the parent's witnessed time window.

## Archive and trim positions

`checkpoint-made` and `retained-trust-predecessor` follow the cut and image returned together by `PublishedCut::carried_image`.
The bounded lookup considers only published objects through the requested end and rechecks the selected object's database and publication.
`durable-writes` binds the errors that can signal collection of a root page.
`multi-replay` and `seal-evidence` require replay to try the installed root first and consult the register only for a collected page when that opening fails to advance.
Both openings check the end, image position and held stream before replay can advance.
An ordinary reader can advance to a newer publication through its sampled end, while `sealed-changes` keeps a retained terminal read on the installed closing root.

`registered-retained-roots` and `retained-trust-predecessor` require the trim plan to capture the head from the same prefix as the published root.
`registered-retained-roots`, `restore-chain` and `restorable-floor` require the writer to archive through the greatest of the cut, the root publication and that head, including any later coverage control already applied.
The gap check, packet lookup and verified trim cursor still refer to the cut.
The controls challenge a shorter archive, an ignored archive error and a cursor taken from the publication instead of the cut.

`registered-retained-roots`, `retained-trust-predecessor` and `suspension` follow the retirement attempt under the installed parked root after the drop limit and outstanding obligation checks.
Wake can proceed when the trim basis is refused or the archive lacks coverage (`PARK_TAIL_RETAINED`), the log mutation has no confirmed outcome (`LOG_UNKNOWN`), or the log is unavailable (`LOG_UNAVAILABLE`).
The writer leaves the retirement owed for a later pass in each case.
The controls require the attempt, challenge each of the three exceptions and require every other error to reach the caller.

## Keeper windows for individual and grouped writes

`witnessed-assignment` and `window-pending` bind the log's time window to the acknowledged position observed before the read.
The single-write path uses its lower timestamp for the decision and checks the live seat and writer authority after obtaining the census time.
`reservation-order` and `stage-leases` follow the same checks through staging.
Alongside `exact-before-fence` and `funded-clock-range`, the grant checks pass the census time and both bounds into `pipeline_step::grant_floor` and carry its result to the sequencer.
The `w10_wte_steps` area requires the maximum contract and challenges omission of the upper bound.

Each closed group starts with an empty clock.
Serial decisions and parallel waves ask that clock for the ordered sample without passing any prepared witness.
`window-pending` checks the live seat before reuse, compares the cached epoch and requires fresh authority and a live seat after the log answers.
Its controls substitute a prepared window, carry a clock across groups, split the wave clock or skip an authority check.

## Writer retries and recovered holds

The `group-commit` and `hold-lease-unknown-tail` shells follow the pinned reseal of a batch for the current generation before the writer asks for a fresh gate ticket.
Recovery derives the head from the replayed prefix accepted by the kept cursor and awaits settlement of the hold at that head.
The controls bypass resealing, substitute a different head, wait for a renewal or ignore a settlement error.

## Receipt lookup after a declared loss

The `authz-receipt-birth` shell follows the database comparison and optional feed key into `births_step::current_birth`.
The host verifies each declared loss against the database it is leaving and sends the full chain to the last successor.
Before returning a receipt or reporting a miss, the host rechecks the binding, the principal's scope and access to that successor.
The controls substitute a different database, ignore the feed, skip inherited lookup or omit the final checks.

## Parked floors and loss evidence during collection

The `restorable-floor` shell checks the parked root against the observed database, position and digest.
The floor raise uses the home frame of the candidate version within that root and submits the observed standing revision and image position.
A declared loss with no fresh witness keeps collection pending.
Verification of the loss proof uses the same database and propagates errors, and a log already reporting loss cannot certify history collection.

## Collection dues across retirement and retry

The `due-report` shell follows a missing standing or log state to the retirement row of the requested database.
For a standing database, the pending count includes parked retirement even when checkpoint shipment needs another pass.
The executor returns the collected counts after follow-up and passes the pending count and revisit time to `after_collection`.
The shell checks that decision in `collection_step`, where pending work takes precedence over the revisit time and only an empty pass without a revisit is done.

## Erase review after a declared loss

The `shared-reach` shell follows the patch reader decision into the review of outstanding erases before the disposal sweep.
An absent ending or a pending loss cut keeps the issuer on hold.
When the standing records a loss, the review propagates errors from reading the loss and advancing retirement.
The retirement row must supply a deadline for its own recorded end, and the time observation must put that deadline in the past.

## Recovery checkpoint shipping

The `shared-reach` shell checks that collection resumes closed root attempts before reading the database standing, log state and durable root.
It follows the newest published registration through image selection and a fresh read of the selected object.
The checkpoint must name the database, digest and position of that object.
The collector accounts for missing dependencies before shipping the root and announces the shipment before checking the register again.

## Upload coverage during reclamation

`reclaim-wiring` follows the reclamation log into the archive manifest read and checks both endpoints of each certified pack.
Root ranking uses the same log and the observed database state after stored coverage is known.
`reverse-birth` checks disposal coverage both before asking the birth owner and when confirming the leaf afterward.

For a pending terminal disposal, stored coverage must reach the checked end unless the log supplies the missing suffix.
Only the first position returned by `uncertified::held_from` can extend coverage through that end.
For a declared loss, `ContinuedLoss::end` comes from the verified cut cursor and supplies both the surviving position and the loss end.

`staging-disposal`, `lost-roots` and `restorable-floor` require the collector to capture retirement records and transfer rooted writer claims before retiring superseded root objects.
`shared-reach` follows the transfer through a fresh reachability check and requires a fresh claim listing after a nonempty transfer in record settlement.
Both transfers use the captured retirement records.
The collector walks back from published roots and the pages retired by final retirement, admitting a record only when its root has landed or the chain has retired its root page.
The walk continues until no more records qualify.
It accounts for superseded roots and the objects those records added or retired, while receipt packs still require membership in the database's archive manifest.

The `lost-roots` shell follows the collector's database observation into the archive floor and checks that the archive uses the lower bound sampled before listing claims.
For a writing database, the collector takes no tenure fence from the log.
A roll can advance the head version without ending the seated writer's tenure, so sampling the tip after a roll cannot prove that the writer has finished.
For a parked database, the registered epoch and the parked position supply the fence and its limit.
A closed, lost or absent log supplies neither, and a failed reading gives no credit toward coverage.

## Pool feed observations

The scoped log change in `78767b8ebc` replaced the adapter's segment retry with a complete head observation.
`pool-feed` follows a keeper's commit hint into the selected database's observation.
`seal-evidence` checks that the log sample reaches the hint unless the log is lost, and that the standing revision stays fixed across the sample.
The adapter skips a repeated change only when the held cursor covers both its version and its committed position.
The sampled cut carries no timestamp, and only a declared loss can move the committed position back.
The page derives the committed version from the same database's birth packet and retries a spill from the original position.
A sweep can claim a time only when the keepers supply a lower bound before the sweep takes its cursors and page count together.

## Home owner archives

`owner-archive-passive` follows the admitted database through the scoped log observation, the sealed or observed cut view and the archive source.
The archive verifies the frame against that database before copying its identity and the certified version into the owner certificate.
Only Home can disclose that identity, and a counter must match the full database identifier as well as the Home ordinal.
The live owner refuses a departure and reports an installed revision only for a writing log, using the standing revision from the same observation.

`n1-idle-floor` requires a writing log in the requested pool before a remote Beacon request.
The writer checks its epoch after reading the log clock and records the window against the acknowledged position.
The shared append path offers the outstanding reading to the continuing record and releases it if the record carries none.
An idle reply follows root publication and uses the committed lower bound only when it exceeds both the previous witness and the head system time.

## History boundaries and restore predecessors

`restorable-floor`, `floor-evidence`, `hold-undone-everywhere` and `restore-scales` require `history-boundaries`.
The shared shell follows the archive cut through the selected packet, its database and its append proof.
The history reader checks retention before reading and again before returning packets.
It checks each requested boundary for undo using the frame's cut version.
If the archive lacks a boundary, a scoped read of that single position can decide refusal.
Only the archive supplies packets for the page.

The newest restore opens by record position.
Earlier restores resolve by marker version through the retained index, which checks the resulting opening against its position and version.
The floor reader compares predecessor and current marker positions for strict descent.

The `restore-chain` shell follows the requested pool, database, writer epoch, marker and page limit into the history reader.
The reader refuses a departed or retired database and checks any requested epoch against the observed standing before walking the chain.
The adapter authenticates each entry and uses the verified floor version to close a page that ends at the floor.

The committed log record decides a restore even if the writer stops before updating the database standing.
The writer selects the newest marker in its own log, keeps its opening and any scoped retry receipt, and records the cut against the standing revision it read.
If the packet is missing, the writer reports the gap and can still record the decision.
An error finishing a durable restore puts the writer into recovery.
Both `restore-chain` and `registered-retained-roots` follow replay to the sampled tip, the seat check after replay and root registration before serving.
The trim path requires a settled writer, an unchanged publication and a complete archive through the cut.
A park can proceed with a reported gap, but retirement still requires archive coverage through the exact position in the trim basis.

The `restore-scales` survey reserves one slot for the live incarnation and confirms the standing revision after reading all pages and fork targets.
Only a missing fork birth permits a lookup of the inherited version from an unwritten parked root.
The `restorable-floor` and `floor-evidence` shells follow the recorded version through the archive search, bounded by the frame that raised the floor.
The `inherited-restore` shell checks the birth packet and carries the selected version and time through the adapter reply.

## Birth records in committed packets

`reverse-birth` follows a database's birth at log position one through the writer's retained packets and the archive.
The writer reuses a held packet or reads its exact frame range and checks it against the retained commit proof.
The archive verifies packet ownership and the proof against the scoped log before encoding the pack.
A retry may reuse a different proof only for the same frames.
The writer publishes the keys before the archive indexes the pack.

## Scoped delivery across parking, movement and loss

`scoped-delivery` follows a tagged standing record and the log state in the requested pool.
The cell checks the standing against the observed revision and cut, refuses movement and distinguishes retirement and departure before serving a local head.
Only a request for epoch zero before the first writer takes the admission path without a writer epoch comparison.
That path still checks quarantine, resumption and suspension.

The writer now holds batch admission before calling park on the log.
It withdraws before propagating an unknown outcome.
A move checks the standing again after parking and records departure against the parked revision and position.
The mutation cases cover bypassing the hold, returning before withdrawal and recording a different position.

A reserved loss can still land only for its intended successor at the recorded revision.
Sealed reads distinguish a drop from a terminal seal and preserve the successor of a loss even when the loss record is absent.
The controls also reject inferring a drop solely from a freed name.

## Restore floors and birth packets

`inherited-restore` reads the floor from the database standing and checks the inherited cut against the folded version and lineage.
The writer looks up the first physical record in its retained packets or the database archive.
The archive checks the packet owner, log proof and genesis header.
The loss path compares the imported image with the birth packet’s placement, predecessor, digest, version and time.
An exact cut uses the frame at the target’s log position and seals its opening with that same packet.
The scoped marker check follows the recorded time and proof from the exact cut into the restore section encoded beside the census.
Its controls include discarding the scope during encoding and writing the census in place of the restore.

`inherited-restore` and `seal-evidence` require `frame-extension` for the writer that opens a parked database to restore it.
The writer submits one beacon, retains the applied packet with its opening, and rereads the receipt under the order's retry digest.
The log verifies the packet payloads and cursor.
The receipt binds the source proof to the surviving cut and the physical predecessor to the authenticated marker.
The cell parks the writer before returning the marker position and carries the original evidence into the public receipt.

`suspension` follows the admitted version through parking and seat acquisition.
The seated writer must recheck the standing and last commit before submitting the ordered cut.
`hold-undone-everywhere` checks that the time and exact paths each hold the lineage party throughout the rewind.
`restore-order` follows both requests into the same writer and checks the selected version, retained root and marker position.
For an exact request at the head the writer first appends a beacon so the marker can point back to the requested cut.
The flush selects a registered publication covering the folded head's basis version.
The marker takes its root digest from that publication.
For a scoped restore the source ends immediately before the marker, while an as-of restore keeps the publication's physical position.
`restore-order`, `inherited-restore` and `durable-writes` check this choice before the writer persists the masked census.

`restore-scales` checks the observed generation, rejects loss and reads the applied frontier from a matching writer tenure or the reader for that observation.
A fork requires its inherited birth version.
`registered-retained-roots` checks that the cell binds a parked catalog to the durable root's image when judging the frontier and resolving time.
The writer binds a published image before installing it and refuses an ordinary catalog through the birth path.

## Scoped restore append and recovery

`hold-private-rewind` follows the seated writer's restore beacon through the shared append path.
The writer checks the hold gate after sealing and cancels an unsent ticket if a claim or the seat refuses the send.
Only a log roll sends the batch through sealing and admission again.
An uncertain landing or a failure to publish a landed batch goes to recovery with an unknown outcome.
Recovery settles the newest local marker using the order in the replayed prefix.

`hold-private-rewind` follows a final refusal from the restore statement to the database standing.
The cell records the retry under the database turn only when it holds the observed tenure or the writer is parked.
A conflicting write leaves the retry open.
The standing preserves a committed restore when marking a different retry and clears a matching mark when projecting a commit.

Replay settles the standing before reading the receipt for the requested database and retry.
The committed packet supplies the evidence that the old private head used to supply.
When the receipt is missing, a matching restore in the folded prefix or the standing keeps the outcome unknown.
Only after both checks can the writer return `RESTORE_GIVEN_UP` for the matching retry.

The private head and its wake timer are gone.
Before appending, the writer arms row expiry and index activation for the masked cut.
`registered-retained-roots` follows the registered publication into the restore sections and requires settlement and root registration before success.
Parking admits the writer's cut separately, then registers the installed root before cleanup.
`hold-private-rewind` checks that cleanup uses the ledger's trim basis for that database and the archive account through the same cursor.

## Writer takeover and replay

`group-commit` follows the census fence from the configured cell and database through the leased opening into writer startup.
The writer checks that the seat is still current after giving up the parked state and before serving.
Until the first record lands, a fork must also show the parent object named by its basis and the publication it inherited.

`multi-replay` follows the installed root and sampled tip of the leased database through replay and the epoch check.
A warmed prefix above the root must match the log through its codec, and a record above the root rules out relying on preloaded erase ledgers.
The controls change the replay target, bypass branch verification, reorder history recovery and drop the seat check.

## Receipt refresh and replay failures

`multi-replay` requires a serving writer to check the latest tip against the database log and codec before it can reuse an applied prefix.
The writer now propagates replay errors directly, so a failed read cannot produce receipt evidence from a seat probe.
A contradictory tip or replay leaves a regression fault and clears the exact mirror.
Receipt refresh refuses recovery, refreshes the erasure ledgers, compares the applied epoch with the seat generation and requires a log end matching the applied prefix.
For a retained receipt the serving path checks current leadership and the other path checks the end at the prefix.

## Writer root publication and retirement

`staged-publication` and `registered-retained-roots` check the writer against the seat authority and the applied prefix against the seat generation.
They require a live seat and a settled reservation frontier.
The checkpoint and register use the same replayed head, retained floor and installed root.
The writer certifies the image against the cursor consumed by the cut and rechecks the prepared tip before placement.

`image-frontier` follows both catalog publication paths through the newest root's version frontier.
The idle decision no longer reads a segment tail.
`registered-retained-roots` follows the applied publication and its coverage through the archive to a verified cursor at a packet boundary.
`retained-trust-predecessor` binds that cursor and the image digest to the trim reply after the writer rechecks the publication.
On success the writer adopts the resulting generation and checks the installed root against the published cut.
For `EndMismatch` or `StillNeeded`, the writer returns before adopting a generation or retiring history.
`shard-disposal` and `suspension` require the ledger to return the outstanding row unchanged on either refusal.
Both trim paths propagate every other error.

`suspension` checks the active limit after releasing read records and the parked limit before resuming retirement.
Both paths pass their evidence to the same retirement operation.
`restorable-floor` follows that evidence through the parent root reader and requires the resulting basis and archive account for retirement.

## Parking at the applied head

`durable-writes` follows the settled head through archive, root construction and storage before the writer asks its seat to park.
`checkpoint-made` follows that position and the stored image digest through the seat to the log writer.
The log writer accepts only a sealed reply with the same position and digest.
An ambiguous reply withdraws the writer and cannot supply a successful park.

`registered-retained-roots` binds admission to the serving epoch and head before the park.
After the park the writer reads the installed root from the database log.
Registration compares the admission and stored object with that root before accepting coverage.

`terminal-successor` follows the restore cap from the version of the cut into the cell's standing edit.
Suspension and erasure take the frame digest at that position.
A move uses the standing and position observed after the park.

For a cold restore the cell seats a writer, rechecks admission at the applied frontier and parks the writer after the scoped rewind.
The writer stores the root and registers it against the installed root before returning a successful park.
The cell reports the parked version with the restore marker's position, which can differ from the parked end.
On retry the writer compares the requested position and time with the recorded cut.
`frame-commitment` follows the marker digest and opening through the verified packet and checks the cap time separately from the marker commit time.

## Writer refresh before submission

`adapter-erase` follows the optional committed packet through the ordered database and writer entry points.
For both validation and writes, a seated writer refreshes the log before serial receipt lookup.
`adapter-erase` and `speculative-submit-settlement` require a refresh failure or withdrawal during refresh to stop the lookup with prior use unknown.
If the call started without a writer, it goes directly to receipt lookup.
A replay returns before the fresh basis check.
`ordered-principal-revocations` requires log refresh before comparing the observed epoch with current authority and appending the delta.

`multi-replay` requires settled refresh to reject recovery first.
Without a writer it checks the log end against the applied prefix through `current_receipts` instead of replaying the log.

## Erase coverage before root publication

`shard-flush-erasure` follows the unrooted mark through every issuer in the chain.
Only a confirmed `EndMark::Erases` skips the issuer's ledger lookup.
A failed closure read propagates before the mark can clear.
If the ledger cannot be listed or has entries past the mark, the writer attempts to record the root obligation before arming the job.
The mark clears only when every required job is carried or has run successfully.

## Read confirmation at a log end

`seat-roll` checks that the same database supplies the state and tip and that a closed or lost log refuses the read.
A writer needs a live lease or a current segment checked across the observation.
A reader catches up to the requested end and checks coverage again.
`certified-read-index` follows that end through certification under the admitted authority and checks the actor's lease on the leased path.
A suspended read checks the standing and writer epoch after the follower catches up.
`view-cache` requires the same leading seat and a fresh mask check before a published prefix can answer directly.
On the actor path, `view-cache` and `page-successors` require the head and ledger mark from the same confirmation.

## Writer admission, publication and recovery

`group-commit` follows a prepared group's charges, generation and gate ticket into the send.
The seat polls the append before returning and lets unfinished work continue if the caller leaves.
It keeps unknown claims in position order and closes on an unobserved send.
`append-witness` requires the sending seat to admit the committed answer before the writer binds the verified cursor to the prepared positions and digests.
Recovery settles outstanding claims, checks the tip against the protected ends and resumes witnesses from the replayed prefix under current authority.
`image-chain` checks that the fold consumes the verified append before installation.
`native-decisions` requires ownership after application and again before acknowledgement, with the packet retained at installation.

## Seat ownership across a backend roll

`seat-roll` follows a roll from the backend append answer to the writer that owns the batch.
The cell no longer rolls the seat on a timer.
The serial writer adopts the new generation only for a returned batch.
The burst writer first drains every later append and refuses to retry if any group may have committed.
Resealing keeps the writes and their end, updates the cut epoch and checks the cell fence before sending.
A fork preserves an admitted birth and passes the refreshed head in application coordinates as the ceiling for selection.

The last request schedules a visit for the same seat.
The visit reads standing when due and handles maintenance before attempting an idle park.
A cold park archives through the settled end, stores the image and passes its digest and end to the held writer.
An uncertain park withdraws the writer before reporting the error.
A move checks the parked standing at departure and the durable cursor and tip before parking the image again.

The backend owns the votes that fence an earlier writer.
RTDB checks that an adapter handoff publishes before closing the seat, returns the applied cut and schemas, and preserves uncertainty on a repeated handoff.
Quarantine recovery takes over an open log before reading its tip and requires replay to reach that exact position.

## Writer opening and flush cuts after backend-managed rolls

The log backend owns segment rolls, so opening a writer no longer requires a boundary record at each new segment.
`boundary-basis` checks genesis against the installed root and requires the current seat to serve the replayed tip before automatic expiry starts.
Serial appends adopt the new generation and reseal the returned batch.
A burst drains its outstanding appends and checks retry admission before adopting a roll.

`native-decisions` checks that a pending cut resumes only with its consumed cursor.
For a fresh cut the writer proves the applied head, appending a beacon if needed.
When superseding a pending cut it records that head as the physical boundary and the live index supplies the frozen transaction version.
`boundary-basis` checks adjacency on replay and follows the pending cut's cursor into root certification.
The writer checks the prepared tip again before placing the root.

## Frame authentication after the opaque payload cutover

In 0981922318 the seal began authenticating the appended payload.
`seal-evidence` checks that receipts re-encode the envelope and pass the original bytes to verification.
Signed tips translate both positions through the aligned header of the verified opening.
`frame-facts` requires authentication with the payload before constructing a verified opening.
`frame-commitment` checks the database, position, opening and applicable version before checking inclusion of the payload tag under the segment key.
The separate header and leaf commitment still binds the plaintext.

## Terminal cut time and successor evidence

`terminal-cut-time` follows the parked position into the standing record that supplies the time reported by Heads.
For a seal, the seat translates the observed position to a logical head version and reads the restore time at the fork version derived from the checked root and folded history.
Both the translated head and the recorded time must agree with the requested cut.

`terminal-successor` checks the standing revision and outstanding owner counters before it accepts the child manifest and published branch.
For a live parked database, the first writer is needed when a positive position lacks a receipt or when position zero translates to a nonzero inherited version.

## Birth slots in the cell standing

`fork-discard-fence` checks that the reader passes each decoded standing to `pool_heads_step::slot` and propagates failures.
Only an absent standing leaves the id free.
`route-journal` checks the slot before arming a birth and `founder-authority` checks that a route takes precedence over a fresh slot read.
A sealed or lost database keeps its founder, a dropped database also spends its fork id, and an unborn fence refuses a fresh birth.

## Fork refusal and replay after the scoped log cutover

A refused fork still has its parent and cut.
`fork-discard-fence` follows that request through the spent-id check, including the origin check before a spent id can be reported.
The scoped `ForkBirth` read takes only the child id.
The former log-cut replay with a parent and a separate origin judgment was removed in 78767b8ebc7.
The current caller, `restore_loss_birth`, uses a local declared-loss receipt, addresses the successor in its recorded pool and extracts only the birth bytes.
The replay driver sends birth, end and spent observations for that child to `replay_run`, whose contract gives an observed end precedence.

## Route changes at the observed standing

`route-journal` follows a Drop without an order from the unbound standing check to the conditional End at the same revision.
It follows a quarantine from the evidence digest and writer epoch to the mark on the observed standing.
Move refusal reads the selection and whether the source has been left, checks the adoption guard, and writes retirement only on the retire branch of `move_refusal`.
That decision is linked to `RTDB.System.Multi.Succession.moveRefusal`.
Disposal arms the late-birth timer before clearing the attempt's marker.

## Terminal operations on the scoped log

The cutover in 78767b8ebc7 removed the hidden restore head and the separate Drop over that head.
As specified in `spec/control-plane.allium`, a restore is a log record and a Drop ends the log through its last record.
The cell checks in `hold-private-rewind` now follow the resume settlement under the Drop turn, loss admission at the selected standing revision, and the terminal receipt read after preparation.
For a parked restore, the admitted version selects the writer and its applied frontier supplies the last commit for the second admission check.
The writer checks the database, pool and cell before looking up the retry key and takes the cut time from the exact basis.
If settlement fails after append, the writer enters recovery and reports that the restore may have taken effect.
The cell attempts to park the writer on either outcome.
A later finisher can replace the standing only at the observed parked revision, and the order checks for an existing receipt after settlement before judging a fresh attempt.
`drop-deadline` checks that the named evidence and current standing reach the same Drop plan at the revision that was read.

## Recovery from the installed root

The scoped log replaced the segment walk and its predecessor seals with an installed root and a writer seat.
`seal-evidence` follows the writer from takeover through the current-seat check and admission of the replayed tip.
A prewarmed prefix above the root must agree with the log before reuse.
On a replay restart the new root must advance, remain within the requested end and agree with any fixed stream.
The reader takes its recorded cut from the installed image and samples the latest end before fetching that image.

## Receipt evidence after the scoped log cutover

The writer now looks up a committed packet in memory and then in the archive.
`seal-evidence` follows a verified append into memory and checks the database, position and proof when the archive supplies the packet.
Only a missing object turns an archive read error into absence.
The writer stores each pack and publishes its keys before the index names it.

`restorable-floor` follows the receipt's version and time through packet lookup and the retention check on a miss.
For a recorded decision, only a replay without a quorum requirement can accept an absent packet.
The scoped log replaced the writer's walk through linked seals and retained votes with an append proof over the whole packet.
For a recent commit, the shell follows the verified cursor and submitted frames into the installed prefix and the writer's memory.
For an archived commit, it follows the original database, first position and ordered payloads through `CommittedPacket::verify` to the backend.
A cut requests one packet, while a range shares one packet budget across adjacent packs and stops at the first gap.

## Embedded decision lookup

The embedded writer began dispatching through the shared transaction fold in 317f8b8f67a.
The `decision-lookup` rule binds its single dispatch site to the reads prefetched at the engine head.
Further reads extend that set, and only the prepared decision encoded for the journal is adopted on the cloned engine.

## Embedded witness and read coverage

The place-census page, held range and occupancy reservation paths left typed-memory and typed-engine in 89f7982b945.
The retained put still posts occupancy, and the unchanged witness still authenticates its context before matching under the admitted erasures.
The place-census rules keep both checks.
After fc67ca8a07e, point reads no longer report copy-on-erase custody.

## Embedded family and erasure checks

The transition to opaque scope keys in 1792720c188 removed binding proposals, descendant probes and generation leases from embedded adjudication.
The remaining checks follow the admitted clock and lower bound, mask, requested unit versions and retained descendants.
After fc67ca8a07e, purge still seeks the selected posting prefixes and filters events by membership, without collecting held copies.
Filtered fork reservations left in fed3e8e9556.
The direct fork route checks the child and registers its birth against the retained parent cut.

## Size of a reviewed shell

`shell_gate.py` checks the source patterns that `shells/*.json` requires or forbids.
`shell_audit.py` asks another question: how much does a reviewed shell still decide by itself?
It reads each function with status `shell` in `census-classified.tsv`, and gives it a score:

`branches + 2 * swallowed + 3 * waits + loc // 10`

A swallowed place may drop an error or put a default in its place, and a wait is a retry loop or a timed wait.
The score ranks work and proves nothing.

- `shell_audit.py [PATH]` lists the shells to carve first. `--top N` sets how many, `--by-crate` gives one line for each crate, and `--json` prints the same as JSON.
- `shell_audit.py --check` refuses a shell above the ceiling of 8 that has no row in `shell-budget.tsv`, a shell above the budget of its row, and a row that no shell needs.
- `shell_audit.py --tighten` lowers each budget to the present score and drops the rows that are not needed.

When the check refuses a shell, move its decisions to a proved rule.
No command adds a budget row.
Add one by hand only when the function cannot leave its decisions to a proved rule, and say why in its reason.

## How often a reviewed shell row is wrong

A row says that its function decides nothing.
The census keeps such a function in scope with the status `shell` and does not count it as covered.
It leaves the function out of the second number, `decisions covered`, which divides by the functions that decide something.
A wrong row therefore hides an open decision from that number and from the list of open functions, and does not raise the strict coverage.
The score above does not find such rows: all 17 wrong rows of the reading of 1,983 rows had a score of 8 or less.

One sample measures the rest, drawn on 2026-12-23:

- Population: the 2,249 functions of reviewed rows with score 0 that the reviewer had not read one by one.
- Draw: 150 functions with the fixed seed 20261223, spread over the crates by their share (largest remainder).
- Method: each body is read against its reason. A row is wrong if the function chooses something that neither its reason nor a proved callee states.
- Result: 1 of 150 is wrong. `HostedDatabase::live_feed_hold` picks the lower end of the keeper's time interval as the time at which a hold lapses, and its row said that it passes the time on.
- Range: 0.7 %, with a 95 % interval from 0.02 % to 3.7 % (Clopper and Pearson). For the population that is about 15 wrong rows, and at most about 82.
- Borderline: `MemoryDomainKey::encrypt` chooses nothing itself, but its reason left out the open callee that checks whether the key is enabled. Counted as wrong too, the result is 2 of 150: 1.3 %, with an interval from 0.16 % to 4.7 %.

The reviewer who wrote many of the rows also read the sample, so the true rate can be higher than the interval says.
The interval speaks for the rows with score 0 on that day, and not for rows that came later.

The wrong rows found so far look alike.
Each has at least one of these marks:

- a fixed answer or argument where the caller expects a judgement (`|_| true`, a constant, `NotApplied`);
- a default for an absent value (`unwrap_or`, `is_ok_and`);
- one end of an interval, or an arithmetic step (`lower()`, `checked_sub`);
- a pick by order, first match or filter;
- a second effect beside the call, such as a report;
- a right or a scope that the function names itself.

Read a function with such a mark before you give it a row.
The marks only say where to look first: they come from the known wrong rows, so they say nothing about a function that has none.

## Laws that a sealed type replaces

| Prior law of `restorable-floor` | What enforces it now |
| --- | --- |
| `only the log's covered puncture reaches the record protection` | `RecordProtection::puncture` takes a `ReleasedRecord` by value, and only `ReleasedRecord::under` in `rtdb-tx-derive` constructs one. |
| `the puncture behind the basis stays private` | The functions behind `puncture_frame` take the same value. |
| `a frame is punctured only at a position its trim basis covers` | `ReleasedRecord::under` calls `codec_step::releases_record` with the database match, position and installed root’s cursor. The ledger checks the registered root separately in `collection/trim.rs`. |
| `a puncture without a basis exists in tests alone` | `puncture_fixture` needs `ReleasedRecord::fixture`, whose test gate is the one law left. |
| `only the ledger's register decision forms a trim cut` | `CollectionRecords::trim_basis` selects the registered checkpoint, checks storage readback and requires the same installed root in `rust/crates/reclaim-ledger/src/collection/trim.rs`. |
| `only the archive's index accounts for a history` | The same, for `account::by_archive`. |
| `only the ledger's stored ending gives up a history` | The same, for `ending::recorded`. |
| `only the ledger's trim decision forms a trim basis` | The tuple field of `TrimBasis` is private to the ledger's trim module. |
| `only the archive's index accounts for kept records` | `KeptRecords::of` is `pub(super)` and its field is private, so only `seal_archive` can make one. |

| Prior law of `recovery-certificate` | What enforces it now |
| --- | --- |
| `a recovery bucket is destroyed and closed only on a keeper round past its expiry`, its clause on `destroy` | `ExpiredBucket` and `DestroyedBucket` have a module of their own. `ExpiredBucket::of` alone makes the first, and `ExpiredBucket::destroy` takes it by value and alone makes the second. The law still binds the reading of the round. |

| Prior law of `keyring-lease` | What enforces it now |
| --- | --- |
| `the lease cache rejects replies at or after their original deadline` | The same text is in `a lease slot refuses to store a lease that has already expired`. That a lease does not run at its end is the Verus contract of `is_running` in `keys/src/keyrings/lease_step.rs`. |

| Prior law of `family-erase-seal` | What enforces it now |
| --- | --- |
| `time arithmetic cannot wrap a horizon into the past` | The Verus contract of `horizon` in `dr-recovery/src/family_head/retired_floor.rs`: a sum past the clock is no horizon. |

Between `rtdb-log` and `rtdb-reclaim-ledger` the edge does not separate modules: either crate could call these functions elsewhere in its own source.

| Prior law of `disposal-tombstone` | What enforces it now |
| --- | --- |
| The five on the field, the constructors and the `Default` or `From` of `CondemnedSeries` | The type has a module of its own, whose one constructor, `CondemnedSeries::decide`, takes the disposal facts. Its Verus contract condemns a series exactly where the kernel step answers `Gone`. |
| `CondemnedSeries has no second construction site in disposal` | `disposal.rs` cannot name the private field. |
| `the Gone branch mints the database's CondemnedSeries` | `reclaim-kernel-step` binds the call with the evidence's own database. |

| Prior law of `decision-lookup` and `group-commit` | What enforces it now |
| --- | --- |
| `one place makes the record of a decision` | An `Append` takes a `HeadDecision`, whose field is private to `writer/src/speculation/candidate.rs`. `UnpublishedDecision::of` is the one function there that makes one from a decision. |
| `only a candidate of the speculative head makes the record of a decision` | The same: a `RecordedDecision` made elsewhere fits no append. |
| `a candidate is made in one place` | A candidate holds a `HeadDecision`, so nothing outside that module can build one. |
| `an append that carries a decision is made only by stage_ordered` and `one place makes an append that carries a decision` | `stage_decided` takes the candidate by value and is what gives its `HeadDecision` out. It is not `Clone`. The laws that bind the call of `stage_decided` stay. |

| Prior law of `decision-lookup` | What enforces it now |
| --- | --- |
| `a decision is prepared in one place`, `a prepared append is rebound in two places` and `a prepared append is made by prepare or by a rebind` | A `PreparedAppend` holds a `LookedUp`. `Vacant::spend` makes one from the lookup that found nothing, by value, and a rebind takes it out of the append that it moves. It is not `Clone`, and its field is private to `receipts/vacant.rs`. |

| Prior law of `disposal-tombstone` | What enforces it now |
| --- | --- |
| `UnreadAdmission has a private field and one construction site` | `UnreadAdmission` is private to `reclaim/src/admission.rs`, and `UnreadAdmission::decide` is the one function there that makes one, from the kernel's own step. It is no longer `Copy`. `MarkCloseAdmission` beside it follows the same rule. |

| Prior law of `checkpoint-made` | What enforces it now |
| --- | --- |
| `one place makes a cut root` | The field of `CutRoot` is private to `writer/src/pipeline/flush/cut_root.rs`, which holds `cut_root` and `park` and nothing else. The rest of the flush cannot make one. |
| `a parked root is made in one place there` | `ParkedRoot::cut` is reached from that module alone: the law `only the writer's cut root makes a parked root` now excludes only it. |

| Prior law of `log-calls` | What enforces it now |
| --- | --- |
| `a restore is given up by the holder of its loss or of its settled fence` and `no other module gives a restore up` | `RestoreClaim::give_up` takes a `GivenUp` by value. It is private to `log/src/given_up.rs`, which makes one from a verified loss certificate or from the decision that a settled restore holds. |
| `one place finds a pending restore lost` | A `LostRestore` holds a `GivenUp`, so one made anywhere else needs the same verified certificate. |

| Prior law of `checkpoint-made` | What enforces it now |
| --- | --- |
| `nothing else makes a published checkpoint` | The fields of `PublishedCheckpoint` are private to `durable_roots/publication/published.rs`, which holds only its two reads of the root register and its accessors. |
| `one comparison makes what continues a loss` | The fields of `Continued` are private to `cell/src/decide/continued.rs`, where `Continued::of` compares and makes. It is no longer `Clone`. |

| Prior law of `lifecycle-receipts` | What enforces it now |
| --- | --- |
| The part of `hosted database lifecycle checks the verb in trust before dispatch` that names the access of each verb, and the four mutants of it | Verus `cell_call_access` pairs `verb_step::needed` with `access_step::lifecycle_admits`. Verus `leaf_rights` checks how `RoleRights::admits_lifecycle` applies coverage to a held act. The shell law still binds the calls and their order. |

| Prior law of `authz-erasure`, `staged-publication` and `suspension` | What enforces it now |
| --- | --- |
| The right and the seat that a call opens its writer with | `Call::bind` is private, and `Call::bind_writer` takes a `WriterVerb`, so no caller can name a right. Verus `writer_access` proves which right and seat each verb needs. A submit session and a read at the writer open through the same function, and only `reopens` answers a second ask. `suspension` still binds that the epoch of an EraseStatus request reaches `WriterVerb::EraseStatus`, and that `reopens` is given the real refusal and epoch. |
| The lock call in `the read handoff checks each page before it leaves` (`scoped-delivery`) and in `a read publishes its delivery view only for a page that passed its checked read` (`suspension`) | Both laws are unchanged. Their text names the call that recovers a poisoned lock, because production no longer unwraps it. |

| --- | --- |
| The comparison in each rule that bounds a continuation or a watermark, or that lets only one of two fields be present | Verus `field_shape` over `token` and `pair`. Each rule still binds which fields the decoder gives them, and with which limit. |

| Prior law of `every-place-authority` and `span-admission` | What enforces it now |
| --- | --- |
| The rights and the scope that `the live every-place read requires the current writer epoch or unrestricted Read over the database (R79 §3.6)` and `only Write and unrestricted Read admits the epoch-free guard (R79 S4)` combine | Verus `place_authority` over `reads_every_place` and `guard`. The rules still bind which facts of the principal the functions get, and the refusal. |

| Prior law of `cell-ingress` and `authz-read-release` | What enforces it now |
| --- | --- |
| The part of `a part's stale definition, erase or restore invalidates at any version` and of `a live invalidation names the earliest commit that caused it, and the judged cut only for the clock` (`derived-read-footprint`) that chooses the cut, and its mutants | Verus `live_verdict` over `judged`. The laws still bind the evidence that reaches it. |
| The comparisons of a version and a deadline with their ending cut in `a grouped residue checks original expiry and its admitted projection and place before it settles once` (`expiry-folded-total`) and in `grouped live carries settle only unexpired predecessor events and preserve their valid admission boundaries` (`kept-total-erasure`), and two mutants | Verus `kept_ending` over `ends`. The laws still bind each call and the cut that it names. |
| The part of `ingress requires the witness of every writer-port read` that lists the paths | Verus `ingress_route` over `needs_witness`. `unary_writer_read` takes a `WriterRead`, and the law covers every variant, so a new read of a writer port cannot be left out. The rule still binds the call. |
| The part of `only allowlisted RPCs may select a home and every selected pool must be in the live certificate` that selects the pool | Verus `ingress_route` over `authorizing_pool`. The rule still binds the path tables and the check of the certificate. |

| Prior law of `complete-listing`, `retirement-gate`, `authz-read-release` and `seal-evidence` | What enforces it now |
| --- | --- |
| `the evidence of a deletion is not copied` | Two `compile_fail` doctests on `Unneeded`: it is moved once, and it has no `clone`. |
| `only the checked constructor can issue retirement authority` | A `compile_fail` doctest that reads the private field of `EnabledRetirement`. |
| `an answer release keeps its windows private and Trust alone bounds one` | Two `compile_fail` doctests on `AnswerRelease`: its field is private, and `bounded` cannot be called from another crate. |
| `only the packet constructor can pair the signed witness with its ordered paths` | A `compile_fail` doctest that builds a `SealedFrames` literal. |

| Prior law of `fold-meta` | What enforces it now |
| --- | --- |
| `a raise of the history floor folds only above the floor raised last, at its position and its time` | The Verus contract of `RaisedFloor::above`, whose refusal `Retention::raise_floor` returns by `?` before it stores the floor. |

| Prior law of `binding-copy-vacancy`, `escrow-parent-placed`, `bound-judge` and `recorded-request` | What enforces it now |
| --- | --- |
| `Replay checks the local binding point for an unclosed incumbent` and `UB5 a binding create copy checks its own predecessor before staging` | No record is a copy. The decision reads the binding at its own predecessor, and the one writer folds the record right after it. |
| `home stages only its own bound deletes of a global definition` | One writer holds every bound row, so a staging has no owner to compare with and skips no effect. |
| `native bound block effects follow their durable block holder` | The same. `check_record` matches every effect of every record and takes no owner. |
| `replay routes by the binding points of the whole request, the withheld arm included` | Replay has no route. `check_record` has one form, which checks the whole record. |

| Prior law of `reservation-order` and `staged-publication` | What enforces it now |
| --- | --- |
| The four laws of the constraint domain read from the definitions (R45) | The check before a hold had no caller and is gone. `Candidate::check_constraints` clears every constraint that the decision moves, before the record exists. |
| `Stage registrations are opaque digests at exact cells` | One writer admits a stage, so no coordinator receives registrations. `StageUnits` holds the units alone. |

| Prior law on a pending merge of the bounded catalog | What enforces it now |
| --- | --- |
| Seven laws of `owned-mask`, three of `merge-readmission`, and one each of `birth-compose` and `sealed-changes` | Nothing: only tests made a merge pending, no stored image can hold one, and the code is deleted. `decode_top` refuses the retired image formats that did. |
| Five laws of `birth-compose` on a split and on a birth from several listings, and the split part of its law on `top_page`, of `floor-reads` and of `answer-owners` | Nothing: only tests split a catalog or composed several listings, a split was never encoded, and the code is deleted. A fork is born from one image. |

| Prior law of `owned-mask` | What enforces it now |
| --- | --- |
| The settling decision asks the live head's masks and everything it can open, and that includes the cold archive | `birth-root-coordinates`, without the masks. |
| Every other law of the shell, also where a later section names it as a binding | Nothing: no code wrote a mask, and the code that read one is deleted. A split child holds only its own rows from birth. |

| Prior law of `cross-fold` | What enforces it now |
| --- | --- |
| The share a participant folds is decoded by the share decoder. | The type. `share_transaction` is gone, and `TransactionRecord::from_carried` is the one decoder of a carried payload. |

| Prior law of `copied-tail` | What enforces it now |
| --- | --- |
| `COPIED_FRAME_AMBIGUOUS is declared ...` | Nothing: no code raised it, so the constant and the shell are deleted. |

| Prior law of `inherited-restore` | What enforces it now |
| --- | --- |
| `scoped cold restore replay compares the restored root and marker in physical log positions` | The Verus contract of `RestorePlace::agrees` in area `control_order`, whose positions are all of the log. |

| Prior law of `reverse-birth` | What enforces it now |
| --- | --- |
| `two-phase leaf birth release requires certified disposal without holds or registry` | The Verus contracts of `BirthReleaseCheck::may_check_kept` and `ready` in area `birth_release`. |

### The search of the listed roots

| Prior law of `retained-trust-predecessor` | What enforces it now |
| --- | --- |
| The two answers of a search, the first damage that it keeps and the choice of a sealed object over its siblings, as text | `RootSearch` and `Found` in `durable_roots/root_choice.rs` have private fields, and Verus `root_choice` proves each step. The rule keeps only what the caller passes in. |

### The history floor of a catalog

| Prior law of `sealed-changes` | What enforces it now |
| --- | --- |
| `the history floor moves only by the verified step` | `CatalogFloor` in `catalog/pages/floor_step.rs` has private fields. Its two changes are `raise` and `record`, and Verus `compaction_step` proves that neither lowers the floor. |
| `no other code assigns the history floor`, for the two fields | The same. The rule still refuses a floor that is replaced whole. |

### The salt of a top page

| Prior law of `top-page-salt` | What enforces it now |
| --- | --- |
| `only a cut whose root is published keeps a salt` and `nothing else writes a root under a kept salt` | `rewrite_root` takes the `RootPublish` of the root. It stores nothing where the catalog makes a root of another digest, whoever calls it. `write_salted`, which takes a catalog with its salt, is private to `catalog/roots.rs`. |

## Unit publication and lineage after filtered fork retirement

The filtered fork upload path left in `fed3e8e9556`.
The unit-store rules of `staging-disposal` now follow claims through publication, renewal and release, and check the collision path for both scratch and in-memory uploads.
Both uploads send owned ciphertext, so `keyring-lease` checks the scratch readback against the sealed digest and length before the bytes leave the attempt.

The birth records, family register and fork fence now live in `unit-store`.
`deletion-sites` counts the reviewed calls in the birth and fence modules and checks which lease, record and slot each call removes.
`reverse-birth` follows a retry from the register to the parent comparison in `lineage`.
`terminal-disposal` follows the recorded founder to the whole-lineage retirement check in `keys`.

## Receipt rows after removal of placed handoff

The former `retaining_places` filter was the only source of a missing receipt row or excluded deadline edits.
`receipt-handoff` now requires both resolution and replay to stage a receipt with its units. The writer takes a mandatory row and appends it before finalizing the buffer.
The controls suppress the row in either caller or in the writer, omit the submitted frame or restore an obsolete filter.
The receipt, fingerprint, namespace and anchor come from the same borrowed transaction. A control replaces its fingerprint during construction.
`staged-publication` binds both native receipt paths to the verified intent check. The controls assume evidence at either boundary or substitute the receipt fingerprint for the retained intent.
`receipt-extension` traces both writers through `Writer::receipt_len` and `Writer::write`. Controls drop the answer charge or adapter evidence, replace the outer prefix or bypass a generated leaf codec. Refusal controls alter the projected kind, default, prior-use flag, declared code and received label. The remaining bindings trace both calls to `try_map` and the head and cause checks after `paired`.

## Ordered keeper groups

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `append-witness` sends the original batch on the captured seat. | Strengthened. | The ordinary sender splits the entire batch before sending a range. The held sender preserves each checked descriptor and refines the writer claim before awaiting the reply. The controls change the input slice, byte count, refusal, range, ceiling or writer claim. No Verus area checks the partition since `rtdb-log` left it to Logkeeper. |
| The sender observes the same verified packet it received before retrying or publishing. | Rebound to one evidence transfer and a shared covering index. | The controls replace the selected source or sending opening, drop the original links or omit a prefix update. No Verus area checks the index since `cover.rs` was deleted. |
| Prepared submission matches every verified group. | Rebound to `prepared::bind`. | `append-witness` ties the native payload size, original digest, receipt identity, adjacency verdict and ceiling to the checked loop. No Verus area checks the count and the first mismatch since `rtdb-log` left the settlement to Logkeeper. |
| Reserved groups settle before the next send and a partial append reports Unknown. | Preserved in `append-witness` and `group-commit`. | Mutations bypass earlier authority checks, end the cancellation guard, discard the prefix or misclassify the failed suffix. Native cancellation and asynchronous order remain separate obligations. |

## Typed page planning and progress

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Ordinary Rows use bounded primary or ordered pages, and unit-backed reads stay out of the scalar range walk. | MOVED to the shared page operator decision. | The primary and unit laws bind selection, bounded hydration, and scalar exclusion. Mutants bypass the primary branch or admit primary or unit reads into the scalar fallback. |
| A sparse primary prefix never witnesses its unknown successor. | MOVED to the primary progress projection. | `primary-row-page.json` follows the complete source bound, input erasure capture, and the exhaustion, successor and partial states. Mutants give partial progress evidence or certify exhaustion with unread input. |
| Complete Groups require a covering ordered plan and visit every prefix. | MOVED to the shared operator check. | `derived-read-footprint.json` keeps the covered-plan refusal, full fold and contributor digest requirements. Mutants bypass the selected operator or stop the complete fold at the fragment work bound. |
| Hosted capture and embedded redemption use the answering cut, current mask and exact page. | MOVED to the shared typed-page evaluator. | `answer-guard.json` and `read-reply-edep.json` retain the original capture and post-read checks. Existing mask, endorsement and redemption controls still bind those callers. |
| The exact ranked position uses the operator's complete ordering. | Shared full comparator in the heap and exact frontier. | `answer-guard.json` binds both uses and preserves the logical replay and operator-suffix controls. Controls replace exact exclusion with a coarse prefix comparison, omit an eviction, ignore the work cut or drop a point slot. Additional controls skip vector sources, reuse a consumed slice, stop at an unordered text head or bypass spatial replay work. |
| Final page charge covers the issued cursor and the completed wire image. | Ranked finalization selects the charged position once. Live and sealed delivery measure the encoded ReadPage. | `answer-guard.json` binds both routes, with controls bypassing the ceiling or measuring an incomplete image. |
| A conflicting continuation batch is invalid before the exact ranked stale comparison. | Shared carrier-independent coordinate decision. | `answer-guard.json` binds the adapter to the common reducer. Mutants discard target agreement, accept conflicting cuts or forget a ranked intent on a later section intent. |
| Strict-scan continuation selects its sealed section coordinate. | MOVED to the section input of the common coordinate reducer. | `strict-scan-producer.json` requires the existing format opening for the strict-scan shape. The existing shape-omission mutant remains bound. |

## Inherited census replacement

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Replacement pages must match the folded declaration and recorded data time. | Preserved and strengthened for an inherited mask. | `adopted-census.json` binds both writer and replay to the same predecessor suffix and canonical encoder. The written replay regression swaps a stale root with equal declaration, data time, moment and totals. No mismatch passes. |
| An inherited mask advances only its committed issuer prefixes. | Strengthened to open the unreflected suffix before replay publication. | `adopted-census.json` binds the predecessor coverage and committed upper bound. The written ledger regression checks an uncommitted upper bound, a missing endpoint and an issuer advancing beyond the original bound. |
| A lineage mask signs its text correction against the same captured issuer suffix. | MOVED to the shared predecessor-prefix accessor. | `text-statistics-epoch.json` still binds the same lower and upper bounds, signed correction, and append. Its mutant still removes the lower bound. |
| Restore keeps the governing declaration and the cap's data time, and dates the census by the authenticated marker. | Preserved, with typed refusal of moment regression in preparation and replay. | `adopted-census.json` binds the marker and cap independently. The restore regression checks unchanged state after a regressing Restore moment before accepting a later marker. |

## Keeper replay ceiling

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Keeper expiry repair rejects a substituted, nested or inverted ceiling before keeper routing. | MOVED to `checked_replay_bounds`, including same-owner sequence order. | The existing host controls follow the shared validation. A mutant removes the source order. |
| Keeper replay settles proved progress before loss and consumes the examination budget even where nothing is disclosed. | Preserved on live repair, the only replay that is left. | `pool-feed.json` binds the returned range and progress before projecting and charges all examined coordinates. Mutants omit the examination charge or the prefix settlement. |

## Recorded-answer address and cut

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Guard and count redemption authenticate and open the retained body named by the handle. | Strengthened to pass the original handle to the shared body opener. | `answer-guard.json` binds the hosted count and ordered guard callers to the authenticated handle. Mutants reconstruct an address from the returned bytes. |
| Both live custody routes bind the dependency to its captured cut and admitted recipe or membership. | MOVED to `RecordedBody::open` for the common address and position checks. | `answer-guard.json` binds both hosted and embedded callers and preserves the recipe, erase and membership checks. Mutants bypass either opener or drop the address, position, recipe, erase or membership check. |
| Held aggregate state stays in its authenticated recipe until after the erasure check. | MOVED to the shared body opener for recorded position. | `derived-read-footprint.json` checks the same recipe digest, erase-before-restore sequence and recipe-free refusal of live aggregates. Its recipe and membership mutants follow the moved checks. |

## Native Changes source completion

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Native Changes takes one page and its delivery context from Session. | MOVED to the materialized delivery state. | `change-feed.json` requires the same admitted result in `grpc/changes.rs` and the consumed source context in `serving/multi.rs`. The context substitution mutant remains. |
| Attachment and delivery checks precede frame emission. | MOVED and extended to every frame, including restore metadata. | `change-feed.json` checks the post-read attachment check and the grant, current delivery and attachment checks at schema, restore, row and trailer handoff. The missing check and bypassed handoff mutants bind each exit. |
| Session revalidates the reader and attachment after collecting the page. | Preserved. | `change-feed.json` now follows `MaterializedDelivery` through both admission paths and retains the existing four authority and attachment mutants. |
| Source custody ends before materialized Changes egress. | Added for pc-d16 P3. The cutoff of a catalog read lease went with that lease, which no serving path ever set. | `change-feed.json` binds the consumed `QueryContext`, the delivery guard and both cancellations in `MaterializedDelivery`. The retained-source, kept-source and fresh-cancellation mutants cover this boundary. |

## Granted writer erasure

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| A granted erasure passes a suspended scope only under erase rights. | Strengthened to require erasure authority for every possible erasure before deciding which writer seat is eligible. | `suspension.json` checks the effect union before seat classification, including on an ordinary writer. Mutants remove the erasure check, classify only erase-exclusive requests or admit ordinary writes to the erasure seat. |
| A serial grant checks the scope using its erase rights. | Preserved at the fresh-order boundary and now propagates an authorization refusal from classification. | The existing bypass and ordinary-scope substitution mutants remain in `shell_gate.py`. |
| A capability erases under the Write right. | Strengthened to require the independent Erase right and preserve the original expiry check. | `suspension.json` and the mutation that substitutes Write for Erase. |
| The erasure wake and writer classify the same first submitted frame. | Preserved through a single decode before wake, plus explicit Erase admission before either seat is contacted. | `suspension.json` keeps the controls for replacing the decoded frame, dropping the alternate branch and changing the wake predicate. |

This document records the mandatory law check (per `holistic-rtdb/implementation/rules.md`, "Deleting a shell: mandatory law check") for every proof-shell rule removed or renamed in commits `ec352c5cfc` and `d3b8d044b9`.

Each rule is classified as:

- **MOVED**: the law still holds in live code; the exact shell, rule name, and file binding it at full strength (with `shell_gate.py` mutation tests) are cited.
- **RESTORED**: the rule bound code that is still live on `origin/main` (including under the SHARD-v1 coordinator hold) and was restored at full strength with `shell_gate.py` mutation tests in this commit.
- **GONE BY DESIGN**: the behaviour itself was removed by the design, citing the exact `passes/E-write-admission/RECONCILED.md` line(s). For SHARD-v1 runtime items removed in `d3b8d044b9`, further SHARD-v1 deletions are HELD pending owner ruling.

---

## 3. New shell `shard-clock.json` (shard-restore follow-up, SHARD design review 2026-12-07)

This shell adds two laws and drops none. When `d3b8d044b9` was restored, `sharded.rs::shard_granted` came back judging a workload grant's expiry on `self.options.wall.now()`. A core decision must never read a wall clock, so the expiry is now judged on the keepers' witnessed time.

| Shell | File | Rule | Kind | Mutants (`shell_gate.py`) |
| --- | --- | --- | --- | --- |
| `shard-clock.json` | `shard/src/**/*.rs` | `no shard decision reads a wall clock` | forbid `wall.now(` / `options.wall` | reintroduces `self.options.wall.now()` |
| `shard-clock.json` | `shard/src/multi/sharded.rs` | `a shard grant is refused once the keepers' witnessed upper bound reaches its expiry` | require | wall clock, witnessed `lower()`, strict `>` |

## 4. `own-wake.json`: a copied frame never drops a record (SHARD design ruling, 2026-12-08)

The rule `a copied frame never drops a record` binds `copied_frame` in `rust/crates/tx/src/log_entry.rs` to the shared continuing-entry encoder, which only admits a shard operation alone or a Beacon with sections that contain no shard operation.
The copy boundary reports a mixed entry as `rtdb.shard/copied-frame-ambiguous`.
The `shell_gate.py` test `test_a_copied_frame_never_drops_a_record` kills mutants that bypass the encoder, bypass either admission guard, discard the record, drop the refusal or alter its diagnostic name or kind.

## SHARD-v2 §5.1 R56: scoped from the first `Place` (lane r56-core-6, 2026-12-11)

The orchestrator's ruling with finish-rtdb deletes the unscoped mode of a placed database, the `ScopeSwitch` stages, the `switch-scope` verb and the operator's backfill. A database never placed registers nothing (§9's N = 1 bytes); its first split's `Prepare` turns registration on for good, home's registration scan registers its files and staged parts, and only then the first `Place` appends, which scopes the database. `scope-backfill.json` is renamed `first-split.json` and rebound to that scan.

| Shell | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `a scan with no staging ground is not durable where the owner holds staged parts, and is where it holds none` | **MOVED** | `first-split.json`, `a scan with no staging ground is refused where home holds staged parts`, on `shard/src/multi/writer/first_split.rs` + `shell_gate.py` mutants. |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `the scan covers every open staged part of the owner's staging root after its files` | **MOVED** | `first-split.json`, `the scan covers every open staged part of home's staging root after its files` + mutant. |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `a staged part whose unit an erase froze is deferred, never counted covered` | **GONE BY DESIGN** | No erase plans a scoped `Xact` before the first `Place`, so no freeze stands while the scan runs; a refusal fails the scan and the `Place` does not append. |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `a staged part registers only the pairs its owner has not marked, at the cells it owns` | **MOVED** | `first-split.json`, `the scan registers only the pairs home has not marked, once per place` + mutants (home owns every cell before the first `Place`). |
| `scope-backfill.json` | `shard/src/multi/plane.rs` | `a scan reads the owner's staged parts through the writer's staging ground` | **MOVED** | The split's own staging ground (`Sharded::staging`), bound by `first-split.json` `home flushes every row below the Prepare ...` and `a scan with no staging ground is refused ...`. |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `home's scan waits while another owner's scan due is still armed in the pool's registers` | **GONE BY DESIGN** | Only home scans, once, before its first `Place`; no other owner owes a scan. |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `a sidecar is built only for the catalog the database's writer takes derived publications into: home's` | **GONE BY DESIGN** | No file predates the fingerprint sets (hard cutover): every flush and compaction writes its set (`erasure-removal.json`, `owner-catalog-maintenance.json`). |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `a sidecar is built only for a file that carries no fingerprint set` | **GONE BY DESIGN** | As above. |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `the scan lists the head's live files in one total order and resumes strictly after the last it read` | **MOVED** | `first-split.json`, `the files are listed in one total order by table oid and data key, strictly after the last read`, on `HomeFiles` + mutants. |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `a file's rows are read as placed or unplaced by its table's placement at the scanned head` | **MOVED** | `first-split.json`, same law, on `shard/src/multi/writer/first_split.rs` + mutant. |
| `scope-backfill.json` | `cell/src/due_runner/node_executor.rs` | `a scan's sidecars are planned before it reads any file and published only once the job returned` | **GONE BY DESIGN** | No sidecar is backfilled (see above). |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `the operator's switch-over appends Registering only from the gate, and a repeated call appends nothing` | **GONE BY DESIGN** | The verb and `ScopeSwitch` are deleted; registration starts at the first `Prepare` (`first-split.json`, `the first Prepare turns registration on and the first Place scopes the database`). |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `only home switches the database over, never another shard` | **MOVED** | `first-split.json`, `the scan runs only at home, between the first Prepare and the first Place` + mutants. |
| `scope-backfill.json` | `cell/src/lifecycle/seats.rs` | `the switch-over reports the owners whose scan due is still armed until home appended Scoped` | **GONE BY DESIGN** | The verb is deleted. |
| `scope-backfill.json` | `cell/src/lifecycle/seats.rs` | `the switch-over is scoped only once home folded Scoped` | **MOVED** | `first-split.json`, `a database registers from its first Prepare and scopes its erases from its first Place, never before` + mutant. |
| `scope-backfill.json` | `cell/src/control.rs`, `cell/src/lifecycle/desk.rs` | `the operator's switch-over is admitted by the lifecycle desk under the operator's receipt key, never run outside it` | **GONE BY DESIGN** | The verb is deleted; request tag 20 is retired. |
| `scope-backfill.json` | `cell/src/control.rs`, `cell/src/lifecycle/desk.rs` | `a switch-over request is fingerprinted by its database` | **GONE BY DESIGN** | As above. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `the scan registers only the pairs this owner has not marked and only at cells it owns` | **MOVED** | `first-split.json`, `the scan registers only the pairs home has not marked, once per place` + mutants. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `a file whose unit an erase froze is deferred to the next pass, never published as covered` | **GONE BY DESIGN** | No freeze stands before the first `Place` (see above). |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `a file's sidecar is published only after its pairs are registered` | **GONE BY DESIGN** | No sidecar is backfilled. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `home appends Scoped only once its own scan is complete and every shard's is` | **MOVED** | `first-split.json`, `the first Place of a database never appends before its registration scan completes` (in-process and seated splits) + mutants. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `a scan fired before the database registers units waits for its switch, and runs nothing` | **MOVED** | `first-split.json`, `the scan runs only at home, between the first Prepare and the first Place` + mutants. |
| `scoped-erase.json` | `shard/src/owner/writer.rs` | `the switch-over arms the scan of every owner before it appends Registering, so a writer that stops in between arms them again` | **MOVED** | `first-split.json`, `each batch the scan registers is one durable FirstSplitScan record, so its progress survives a crash` and `the first Place ... never appends before ...`: a split interrupted mid-scan is run again and scans again. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `a scan is armed for every owner of the database, home and each shard that owns a place, and for no other` | **GONE BY DESIGN** | Only home scans, once. |
| `erasure-removal.json` | `catalog/src/publish.rs` | `a unit set sidecar is admitted over a file an erase has reached, being a superset of what remains (K11)` | **GONE BY DESIGN** | No file predates the sets, so no sidecar is derived; replaced by `a unit set is written with its file, never added to a live file by a derived publication (K11)` on `publish_record.rs` + mutants. |

Rebound in place (same law, new code): `scope-remote.json` (`run_scope_job(due.job, &jobs)`), `shard-placement.json` (the `Place` fold also scopes), `shard-records.json` (the `Prepare` fold also turns registration on), `shard-seat.json` (the first split's scan between `prepare_own` and `split_remote`), `staged-sharded.json` (`registration_effects`, `is_first_split_scan`), `scoped-erase.json` K12 (a member never placed resolves nothing).

## SHARD-v2 §5.1 R56: the anchor table is a page the root names (lane r56-core-6c, 2026-12-11)

A shard's anchor table leaves the placement snapshot (`ShardPlacementSnapshot.anchors = 17` is reserved) for one catalog page the top page names, written from the live rows whenever they changed and restored at install.
The post-purge compaction writes the owner's next root before it answers wherever the owner's current root names an older row of a purged unit, so no file rewrite of retained versions and no `RetainedScopes` ground remain.

| Shell | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| `anchor-table-compaction.json` | `fold-persisted/src/catalog/anchor_table.rs` | `a K11 rewrite maps each purged unit's row, whatever it held, to its tombstone, so no older place list of it remains` | **MOVED** | `anchor-table-compaction.json`, `a root names a new anchor-table page only where the head's rows changed, and none where it anchors no unit` and `a compaction is answered only once the owner's current root holds no older anchor row of a purged unit: the owner writes its root first` [home], [seat], on `catalog/pages/root.rs`, `shard/src/multi/sharded.rs`, `shard/src/multi/remote/seated.rs` + mutants. |
| `anchor-table-compaction.json` | `fold-persisted/src/catalog/anchor_table.rs` | `an anchor-table file's exact set is keyed by each anchored unit's digest` | **GONE BY DESIGN** | The owner reads the page its current root names, held in memory since install or flush (`ShardWriter::root_holds_purged_rows`); no Bloom filter or exact set has a reader. |
| `anchor-table-compaction.json` | `fold-persisted/src/catalog/anchor_table.rs` | `the rewrite reads the Bloom filter first and the exact set only on a hit, and a set that does not confirm the hit rewrites nothing` | **GONE BY DESIGN** | As above; an owner whose page holds no purged unit writes nothing (`an owner's current root owes the compaction while the anchor table it names holds a purged unit's row other than its tombstone` + mutants). |
| `anchor-table-compaction.json` | `fold-persisted/src/catalog/anchor_table.rs` | `a true hit is written as a new file, never over the old one` | **MOVED** | A root never rewrites a page: each root names a new page under a fresh name, and the older one retires with its root (`a root reaches its anchor-table page, which is collected only once no retained root names it` on `catalog/pages/read.rs` + mutant). |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `every retained version of the anchor table is rewritten to the tombstones, whether or not the live row had work` | **MOVED** | `anchor-table-compaction.json`, `a compaction is answered only once the owner's current root holds no older anchor row of a purged unit: the owner writes its root first` [home], [seat]: the check runs on every compaction, whatever the live row did. |
| `scoped-erase.json` | `fold-persisted/src/history/unit_scope.rs` | `a retained version of the anchor table is rewritten to the tombstone of each purged unit` | **MOVED** | `anchor-table-compaction.json`, `a root records its head's anchor table on a page of its own whenever it records the head` and `an install restores the head's anchors from the anchor-table page its root names` + mutants: a root's page is written from the compacted live rows. |

Rebound in place (same law, new code): `first-split.json` (the node's and each seat's scoped-erase jobs, now over the ledger receipts alone in `due_runner/node_executor.rs` and `shard_node.rs`: no node ground is installed), `scope-remote.json` [delivery] (`deliver_scope` takes the seat's flush).

## Raised history floor at a tied time (R70)

| Shell | Path | Law | Disposition | Enforcing rule and mutant |
| --- | --- | --- | --- | --- |
| `view-cache.json` | `fold-persisted/src/read.rs` | The index read applies the captured head history floor | **MOVED** | The same rule requires both floor checks before applying the time floor to the snapshot. Its dropped-witness mutant and the version predicate mutant in `floor-reads.json` keep the time floor and the inclusive version bound mounted. |
| `view-cache.json`, `floor-reads.json` | `fold-persisted/src/read.rs`, `fold-persisted/src/read/capture.rs` | Read admissions enforce the folded version floor | **MOVED** | The read and staged witnesses require `check_single_log_floor`; its witness checks the placement guard and the call into the version predicate. The existing placed admission witnesses in `floor-reads.json` gate the global cut. Each witness retains its dropped-witness mutant. |

## Ranked continuation coordinate (R70)

| Law | Disposition | Binding and mutants |
| --- | --- | --- |
| A signed text or vector continuation compares the valid start before physical row identity, and replay checks the original logical slice. | MOVED | `answer-guard` compares `(valid_from, version, ordinal)`. Its mutants move the valid start behind the physical coordinate, move the ordinal ahead of the version, and omit the replay valid start. |

## Raised version through birth (R70)

| Law | Disposition | Binding and mutant |
| --- | --- | --- |
| A child carries inherited state and starts its database-local registers fresh. | MOVED | `fold-subfolds` still binds the entire birth assembly and also requires the raised floor in inherited retention. The mutant drops the inherited raised floor while keeping the rest of the initializer. |

## Grouped residue coordinate (R70)

| Law | Disposition | Binding and mutants |
| --- | --- | --- |
| A grouped history compacts only groups below the floor. | MOVED | `expiry-folded-total` ends the compaction range before the first version at the floor and retains the inclusive-end mutant. |
| A grouped prefix reads admissions only through its pinned cut. | MOVED | `expiry-folded-total` binds the time and version comparison and the independent valid-time boundary. Mutants remove the cut, compare only its time, and make the valid end inclusive. |
| A fork inherits only the grouped residues through its selected cut and starts its local registers fresh. | MOVED | `expiry-folded-total` and `fold-subfolds` bind the exact cut passed into the birth fold. The unconditional inheritance mutant still fails. |

## Version-bearing row, erase and carry coordinates (R70)

| Shell | Rebound law | Disposition | Binding and mutants |
| --- | --- | --- | --- |
| `captured-erasure` | Historical epoch admission, coordinate masking and tombstones, bounded whole erases, exact erase slots, ledger-page fields, and page puncture | MOVED | The same rules bind the complete coordinate through capture, storage and rewrite. Mutants remove mask checks, ignore the coordinate or ordinal, drop the version at a tie, and substitute unbounded erases or slots. |
| `erased-units` | Ledger reads mask and close units, and only the reading database's own ledger resolves obligations | MOVED | The read records versioned feed boundaries. The same own and inherited merge checks bind separate boundary and obligation transfers. |
| `predicate-erasure` | Ledger reads preserve whole and exact subjects, and a later mask may invalidate work under an earlier one | MOVED | The recorded subject version and complete admission coordinate join the existing checks. Mutants remove whole subjects or treat any held mask as sufficient. |
| `page-values`, `text-statistics-epoch` | Patched blocks select the full row coordinate; text correction and republish retire only the covered versions | MOVED | Both paths carry the transaction version through their existing checks. Mutants omit the event coordinate or a selective mask. |
| `answer-guard`, `derived-read-footprint`, `cell-partials` | Totals respect cleared membership and owner scope, admit a carry once at its committing cut, and seed clocks from the pinned cut | MOVED | Settlement version enters the dedup key, exact lookup and cut bound. Mutants drop the count, deduplication or ownership check, or substitute another boundary. |
| `expiry-folded-total`, `kept-total-erasure` | Expiry source and authentication, carry subtraction, grouped predecessor admission and scoped floor compaction | MOVED | Rules compare the settlement and source versions and keep the independent valid-time and expiry bounds. Mutants drop authentication, widen predecessor selection, or include the history floor in compaction. |
| `fold-subfolds`, `expiry-folded-total` | A fork inherits only the selected carry prefix while allocating its own registers | MOVED | The whole assembly applies the selected time and version to both carry folds. The unconditional grouped carry and missing inherited floor mutants remain mounted. |
| `kept-settlement` | Exactly-once settlements under the authorised owner and row, with durable floor compaction | MOVED | Version enters the source identity and settlement record. Mutants drop the ledger write, change the mask selection, and drop or retain entries on the wrong side of the floor. |
| `text-partials`, `text-statistics-epoch` | Owner partials persist separately from sets and retain the sampled values across reopen | MOVED | The same snapshot fields carry the positioned source format. The existing controls remove partial persistence and omit the authenticated checkpoint payload. |

| Shell | Rebound law | Disposition | Binding and mutants |
| --- | --- | --- | --- |
| `text-partials`, `text-statistics-epoch` | Owner and single-log lineage corrections reflect the same admitted prefix as their census fold | MOVED | Both correction paths record the applying control version. The original owner, replay, and evidence omission mutants remain mounted. |
| `fold-subfolds` | A fork keeps shared state through its exact cut and starts its own deadline and settlement registers fresh | MOVED | Reflected prefixes count as shared state at their receiving cut. The existing fork assembly mutants stay, and new mutants remove the cut or exclude its final reflection. |

| Shell | Rebound law | Disposition | Binding and mutants |
| --- | --- | --- | --- |
| `erased-units` | Each ledger contributes masks and closures, while only this database's own ledger resolves its obligation | MOVED | The common merge now preserves the issuer of each boundary. The original dropped-closure and dropped-own-resolution controls remain. |
| `version-time` | Exact repair and text epoch admission read only the ordered erasure cut | MOVED | Both paths project the issuer position through the receiving history. Mutants remove the position from a repair or use the issuer's numeric version without projecting it. |
| `change-feed` | The routed page frontier bounds image materialization on all owner parts | MOVED | The same frontier reaches each owner with the shared line clock and order. The existing dropped-frontier mutant remains. |

| Shell | Rebound law | Disposition | Binding and mutants |
| --- | --- | --- | --- |
| `terminal-successor` | Persist the child's birth before indexing it, and distinguish a different birth from a missing child manifest | MOVED | The child edit binds the entire parent record, including the inherited source cut. New mutants omit link publication or collapse a missing manifest into a different birth. |
| `fold-subfolds` | Fork carries shared state through the selected cut while starting local subfolds fresh | MOVED | The ancestor prefix records the selected version. The checkpoint substitution mutant and existing fork assembly mutants are mounted. |
| `segment-unit-filter` | Share one exact page search by physical view and check section evidence even when its data is clean | MOVED | The cache includes the authenticated source cut. Controls omit the cut, substitute a data key for a metadata key, skip section evidence, or defeat sharing. |
| `held-image-erasure` | Patch held copies using the file's hold and image-generation selectors | MOVED | The attachment selection extends the authenticated version prefix mask. The control drops the added held sources. |
| `answer-guard` | Retire the matched held-answer evidence before settling the purge | MOVED | The authenticated answer's cut selects its common prefix. Controls skip the purge or substitute the issuer line for the answer's line. |
| `page-successors`, `terminal-disposal` | Register all targets before admission, bind every rebased swap to its generation and close all targets before regional follow and the reader deadline | MOVED | Read back each encoded descriptor before forming the registered sends. Split deferred merged punctures, retain uncertainty by dependency and withhold audit on a changed or incomplete recovery cut. The floor is durable in KeyHome. Expiry alone cannot discharge an in-flight swap. Collection must witness expiry before reading intents and fencing before fresh reach. |
| `erase-retirement` | Read the terminal archive after swap registration and repeat closure and image review before retirement | STRENGTHENED | A status call can archive an older observation while another sender pauses. Each live archive retains an exact invitation for late progress and later loss links. |
| `page-successors` | Reuse a resolved leaf, retain independent section and artefact checks, and audit raw and overlaid views | MOVED | Bind each shared view to the same source cut before patch reuse or content audit. The original leaf, derived-object and overlay controls remain. |
| `held-across-owners` | Judge a placed record through its authenticated manifest and never judge an individual part | MOVED | The decoded storage address authenticates either manifest or whole held evidence before judgement. Existing manifest and part controls remain. |

## Placement drain (R87 step 1, §2.10.1–§2.10-E)

| Existing law | Disposition | Binding |
| --- | --- | --- |
| A20 for topology records | MOVED | `placement-drain` binds versionless participant intake and Home's copy wait for Place and Stream. |
| A20 for other gating records and R60 M2 | MOVED | `xact-hold` and `shard-loss` retain the global decision wait and loss exemptions. `placement-drain` binds the pre-version withdrawal. |
| V1-H and V6′ | MOVED | `placement-drain` binds Home in the drain and settlement of the armed version. The Home appender still defers a versioned frame over older outstanding Home versions. |
| SPAN placement exclusion | MOVED | The SPAN check now reads live drains, including those with no version. |
| K5 owner coverage | MOVED | `scoped-erase` retains owner coverage and binds the live topology drain. Ticket admission will narrow the wait. |

## Scoped erase tickets (R87 step 1, §2.10-E)

| Existing law | Disposition | Binding |
| --- | --- | --- |
| A20-P intake | MOVED | Requested arms share their sequence source with erase tickets and test AC before draining. An admitted drain still completes independently of later reservation growth. |
| T2 and T4 | MOVED | AskEraseTurn answers a repeated independent key out of its own memo. The range-grant call chain is separate. |
| E1, E5, E9, E11 and E13 | Added | `erase-run-joins`, `erase-park-fifo`, `ticket-lapse` and `turn-budget-survives-park` bind the Home ticket transitions. |
| E.14 | Added | `split-arms-before-rest` binds shared FIFO admission before lane rest and the writer's continuation. |
| SHARD-v2 §2 and §5.1, R4, R28, R59 and R60 P1 | MOVED by R87 E.14 | `receiver-placed`, `first-split`, `db-references`, `shard-runtime`, `shard-kept-totals`, `shard-seat`, `shard-remote-run` and `r88-split-seat` follow the admitted handoff. The existing scan, merge retirement, park, loss and tenancy bindings follow the same record sites. |

## Scoped erase allocation (R87 step 1, §2.10-E)

| Existing law | Disposition | Binding |
| --- | --- | --- |
| K4, K12 and R97 | MOVED | The client and K12 share the turn loop, preserving the issuer ledger anchors and attempt-keyed freeze and clear. |
| K5, A20-P, m-b, m-c and SPAN | MOVED | Erase allocation binds the current ticket, grown reservation, freeze age and owner coverage. Ticketless Xacts still refuse on a conflicting drain. SPAN reads Draining and Armed. |
| HC1, HC2, SL′ and R79 | Kept | The existing Control slot and encoded ScopedGrant still carry the write-ahead scope. |
| X1–X10, V1-H and V5′ | Kept | The ticketed freeze is framed before the erase, the hold check remains after durable Control, and turns consume no version. |
| K6–K13, exact attempts, carried clears and SJ2 | Kept | Existing predecessor and carry predicates still control closure and clear. |
| Owner keeper window | MOVED | `window-pending` follows the bounds read by the common Xact allocation. |
| V9′, T1, T2 and T4 | Partial | Unknown tickets re-enter as asks and deferred grant outcomes keep the keyed reply. Registration release for ranges whose replies were lost still needs its own binding. |
| Never-placed N = 1 | Kept | Erase turns are entered only where the placement state scopes erasure. No durable descriptor changes. |

| Existing law | Disposition | Binding |
| --- | --- | --- |
| E1 coordinator joins | MOVED | `erase-run-joins` adds the in-process and seated ingress bindings to the existing one-ticket control. Equivalent authority and body are required for fanout of the leader's receipt. |
| Framed cross-owner attempt and definitive refusal | MOVED | The attempt body and refusal submission live in `multi/writer/cross_attempt.rs`. The bound verdict, hold timeout, scoped closure, predecessor and X7 recovery checks follow that body. No new owner-area allowance is added. |

| Existing law | Disposition | Binding |
| --- | --- | --- |
| E3, E6 and E7 snapshot identity and retry | MOVED | The attempt and its time stay with the snapshot for a stale allocation. Refreeze and parking invalidate the snapshot, and exact freeze refusal takes a new attempt. |

### R87 C.11 D4 scope mail cutover

MOVED: The R56 owner and epoch checks move from mail routing to the current owner stream's fenced writes and passive settlement.
MOVED: The one-job identity, retry and purge laws move from mail queues to owner-keyed durable dues, the seat timer and the current listing check.
MOVED: The scoped-erase coordinator and issuer arming bindings move to the owner fold, adoption and seat open. The receipt re-arm and witnessed freeze bound remain in force.
LOST under D4: Mail-only RPC authorization, message decoding, retries, bounded response caches and report consumption. The hard cutover retires that protocol.

## Erase-record retirement (Child-only units rev 2 §2.4, SHARD-v2 §5)

REDESIGNED: `retirement-gate` requires the existing `unit-binding-retirement` laws whenever it is checked.
The gate binds the three open conditions and the test-only constructor in `rtdb_domain::erase_retirement`, the typed setters in `rtdb-erasure` and the eligibility check in `rtdb-erase-ledger`.
Mutation controls remove a condition, bypass the checked authority and remove or break each required shell.
The configuration calls `EnabledRetirement::authorize` before handing the authority to the collector.

### CU1 lineage attachment

| Law | Disposition | Binding |
| --- | --- | --- |
| LW erase admission and identity | Opaque scope keys | `unit-lineage-attach` checks the open ancestor and key count before selecting versions and binds the erasure to its assigned position and submitted ordinal. |
| LW scan after an attachment becomes a binding | Strengthened | Family pages read both relations at one retained member cut and merge them with the same exclusive keyset under the current mask. |
| AD1 and AD2 | Moved | The existing mint, frontier and exact-point checks carry a route witness, and both backends use the common probe result and complete-batch checks. |
| PO-1 | Updated | The shared TxBatch descriptor advances for lineage attachment on both single-owner and placed databases. |

### Dated binding cutover (coordinator O6)

| Law | Disposition | Binding |
| --- | --- | --- |
| The unit binding codec admits undated RTDBIND1 bytes and untagged receipts | **GONE BY DESIGN** | Coordinator O6 removes undated binding units so every binding has a provable mint time. AD1 now binds dated-only wire, receipt and replay admission, including both descendant witness routes. |
| An undated proposal is refused at the ordered horizon | Moved | The checked RTDBIND2 decoder refuses undated references before any intent, retirement policy or probe is interpreted. The ordered horizon still refuses stale dated proposals. |
| Creation can skip the mint witness on an undated unit | **GONE BY DESIGN** | Coordinator O6 makes mint time mandatory. Embedded and hosted creation require a lower time witness independently of the horizon. |
| A plain Put refuses both bound-unit formats | Moved | RTDBIND2 remains the reserved binding format for plain Put admission. RTDBIND1 is no longer a binding format under O6. |
| Placed Publish admits the adopted request before dispatch | Moved | The control follows the admitted request through the intervening Home counter lookup. |

## Parked R130 erasure retirement

For every row below, the authority is the RTDB owner's 2026-12-12 freeze on new N > 1 features (`cell-scale/audit-16/PLAN.md:30`, RTDB owner ruling) and SHARD's seam review (`seam-review.md` §3, R130 deletion, and required change C3).
The seven staging commits supplied no production callers, persisted entry points or deployed format.
Bijection S3 still calls for a durable raise-only lineage declaration inherited at fork and declared-loss successor birth (`cell-scale/audit-16/PLAN.md`, S3).
The SWB1–SWB2 rows retire the staged helper and its checks.

| Former binding | Law | Disposition | Reason |
| --- | --- | --- | --- |
| `minmint-compacted` (MM1–MM2) | minimum mint comes from persisted exact erase marks | **GONE BY DESIGN** | Exact-mask mint compaction was staged only for closure-page replay windows. |
| `minmint-compacted` (MM1–MM2) | every decision floor precedes the earliest mark and is covered by the lineage lower bound | **GONE BY DESIGN** | Exact-mask mint compaction was staged only for closure-page replay windows. |
| `page-exempt-birth-cut` (MM3) | the origin replay window includes the mint version | **GONE BY DESIGN** | The page-specific mint exemption and birth-cut projection are deleted. |
| `page-exempt-birth-cut` (MM3) | the page's mint bound never narrows an ancestor-line window | **GONE BY DESIGN** | The page-specific mint exemption and birth-cut projection are deleted. |
| `page-residue-covers-subtree` (RS-P/W1) | every member of the holder's subtree must clear the page | **GONE BY DESIGN** | Retirement publishes no page residue for a member or its subtree. |
| `page-residue-covers-subtree` (RS-P/W1) | descendant windows end at their authenticated census heads | **GONE BY DESIGN** | Retirement publishes no page residue for a member or its subtree. |
| `page-residue-covers-subtree` (RS-P/W1) | every ancestral projection clamps to the intervening birth cut | **GONE BY DESIGN** | Retirement publishes no page residue for a member or its subtree. |
| `page-content-address` (RN1) | immutable retirement evidence is verified by type and content on read | **GONE BY DESIGN** | Closure pages, censuses and their separate digest-set namespace are deleted. |
| `page-content-address` (RN1) | the unit root is written at the retirement namespace for the origin partition | **GONE BY DESIGN** | Closure pages, censuses and their separate digest-set namespace are deleted. |
| `page-content-address` (RN1) | retirement digest sets survive erasure selector removal | **GONE BY DESIGN** | Closure pages, censuses and their separate digest-set namespace are deleted. |
| `page-gc` (PAGE-GC) | page release requires committed origin retirement and no holders | **GONE BY DESIGN** | There is no closure-page holder roster to release or edit. |
| `page-gc` (PAGE-GC) | a released page cannot acquire another reference holder | **GONE BY DESIGN** | There is no closure-page holder roster to release or edit. |
| `page-gc` (PAGE-GC) | a roster edit replaces only the observed revision | **GONE BY DESIGN** | There is no closure-page holder roster to release or edit. |
| `stale-work-bound` (SWB1–SWB2) | lowering a declared bound is a typed refusal | **GONE BY DESIGN** | The staged value helper had no registry field, control caller or birth binding. |
| `stale-work-bound` (SWB1–SWB2) | birth takes the maximum of the inherited and declared bounds | **GONE BY DESIGN** | The staged value helper had no registry field, control caller or birth binding. |
| `stale-work-bound` (SWB3) | the deadline uses the bound recorded at retirement decision | **GONE BY DESIGN** | The staged plain-unit fence horizon is deleted. |
| `stale-work-bound` (SWB3) | elapsed time starts at the decision and uses the witnessed lower bound | **GONE BY DESIGN** | The staged plain-unit fence horizon is deleted. |
| `stale-work-bound` (SWB3) | an undeclared bound does not release a plain-unit fence | **GONE BY DESIGN** | The staged plain-unit fence horizon is deleted. |
| `retired-after-publication` (RN-H1) | both granted and publishing instances constrain retirement | **GONE BY DESIGN** | The staged retirement predicate is deleted. |
| `retired-after-publication` (RN-H1) | the family slot blocks inclusive positions and incomparable issuers | **GONE BY DESIGN** | The staged retirement predicate is deleted. |
| `page-hand-down` (COVER-P) | hand-down starts strictly below the retiring issuer or holder | **GONE BY DESIGN** | Retirement performs no closure-page hand-down. |
| `page-hand-down` (COVER-P) | only a live covering ref skips the subtree of a candidate | **GONE BY DESIGN** | Retirement performs no closure-page hand-down. |
| `page-hand-down` (COVER-P) | hand-down enumerates the current family against the original windows | **GONE BY DESIGN** | Retirement performs no closure-page hand-down. |
| R130 §1.2 | A closure page binds the origin partition, retired interval, exact unit set, mint lower bound, closing cut and census | **GONE BY DESIGN** | Closure pages have no production writer or reader. |
| W1 / PageCover | Every unit’s replayable frames are contained in the page’s per-line windows | **GONE BY DESIGN** | The closure-page replay-window proof task is retired. |
| W1 / PageCover | The ancestor window ends at the origin's birth cut projected onto the ancestor's line | **GONE BY DESIGN** | The birth projection was specific to closure-page replay. |
| PAGE-GC | One family roster records durable page-ref holders by member and partition with the origin's retirement state | **GONE BY DESIGN** | Retirement has no page refs or roster. |
| PAGE-GC | A holder leaves the roster after its ref retires, and origin retirement is marked after the head commits | **GONE BY DESIGN** | The page-ref and origin settlement transitions are deleted with the roster. |
| COVER-P / PageCover | Each hand-down publication precedes a fresh family enumeration before the final swap | **GONE BY DESIGN** | The staged hand-down cutover obligation is retired. |
| SWB1 / R130 registry cutover | A raise is durable in the lineage registry before acknowledgement | **GONE BY DESIGN** | The R130 registry cutover obligation is retired. S3 still needs the durable declaration and its raise rule. |
| RN-H1 / R130 retirement swap | The family slot check is ordered against the retirement swap | **GONE BY DESIGN** | The proof task belonged to the staged retirement predicate. |

## Erase B founder authority

| Law | Binding and rejected mutation |
| --- | --- |
| Committed founder identity and authorized signer | `founder-authority` checks the same-cell Control member certificate against the regional trust, binds its exact key to the signature and checks the signed founder identity against the register key. The controls remove the cell or signing-key binding. |
| SWB2 family inheritance | **REDESIGNED** for the E1 family policy read. The member's immutable birth record addresses the same live signed founder declaration. The control substitutes the member's ID for the inherited founder. |
| SWB1 founder initialization | The Control dispatcher creates the signed entry before a hosted Create goes to the pool. The control removes the create-time write. |
| SWB1 raise-only declaration | **REDESIGNED** for the E1 Control register. `founder-authority` binds a lowering to its typed retained refusal and an equal raise to the unchanged signed revision. The former R130 helper remains retired. |
| Operator raise admission | `founder-authority` binds the stamped operator key and principal to the existing authorized raise. The control substitutes a server-generated key, which would assign a new outcome on retry. |


| Law | Binding and rejected mutation |
| --- | --- |
| R83 maximal paging addresses | `resumable-tokens` includes the authenticated envelope and its discriminator in both ingress ceilings. Its mutations reject a short limit and omitted envelope overhead. |

## Publish receipt precedence

| Law | Disposition | Binding |
| --- | --- | --- |
| Publish must pass its fresh writer binding before reading its receipt | **GONE BY DESIGN** | pc-d11 F1 permits only identity and serving prerequisites before classification. |
| R60 Publish receipt replay before fresh order | **MOVED** | staged-publication and reservation-order require replay after accepted-prefix refresh and before scope, grant, epoch and turn checks. The controls reject promoting fresh gates above the lookup and dropping the indeterminate effect. |
| P11 support for a ticket or a conflict grant request | **MOVED** | No request of the wire carries either form any more, so the hosted laws of reservation-order are gone with them. staged-publication requires the mounted-policy check on the vacant path. |
| Hosted scope and terminal part admission | **MOVED** | staged-publication binds the requested epoch to fresh order, the current serving scope to disclosure, and the bounded terminal part to both verbs. |
| R56 K7 and K8 masking before acknowledgement | **MOVED** | staged-sharded requires the same masking work for first settlement and replay through the indeterminate error projection. |

## K11 family-head proof preparation

| Law | Binding and rejected mutation |
| --- | --- |
| Family visibility and original outcome | The retired `FamilyHead` TLA+ model required both create-only preparations and one quorum-selected journal. A lease-only read can expose the mask at a former leader's saved prefix after the majority commits a closure. An erased voter reusing its identity can provide the second vote for a leader missing the committed entry. |
| Closed-set purge and held custody | The same journal orders the pin, exact authorization, freeze and terminal certificate. The attachment control authorizes a version shared by A and B using only closed B, allowing destruction while A holds the version. Cases also exercise the forced boundary, exact proof pages, rewrite reopening and dirty restore invalidation. |
| Recovery shipping | The proof covers each admitted destination through its terminal outcome and four destruction facts. The controls exercise an unregistered shipment and a late rollover from an admitted first destination into an unregistered second bucket. |
| Replica inventory identity | `recovery-certificate` requires the exact database, position and operation ordinal at the witnessed freeze. A frozen sibling erasure at the same batch position supplies no evidence. |
| Recovery bucket opening | `recovery-certificate` requires shipment preparation and restore to consume the live opening for the exact bucket before object I/O, including the recorded class window and witnessed expiry. Written controls change a key generation or window and test admission on either side of expiry. |
| Recovery certificate shipment retry | `recovery-certificate` binds the reported digest and exact partner copy to the first region's create-only, authenticated certificate. The written control interrupts publication between the two regional copies and retries with a fresh envelope and with a different cut. |
| Regional replacement admission | `recovery-certificate` requires monotone exposure, exact ordered closure obligations, a fresh Cell view after settlement and signature verification before Control admission. |
| Recovery base closure marks | `recovery-certificate` requires the checked base image to reproduce the signed issuer marks before closure replay. The written controls omit an issuer or substitute its position or digest. |
| Recovery evidence while disabled | `recovery-certificate` binds the read to the exact database and writer generation, current unrestricted Read and typed unavailability. Coverage and affirmative absence require an activated authority. |
| Recovery evidence attestation | `recovery-certificate` binds both history coordinates, the sealed bytes, both family heads and the bucket generations to the selected pool signing slot and outstanding route and challenge. Independent live eligibility is required at dispatch. |
| Recovery evidence opening | `recovery-certificate` reuses regional image and closure verification without granting restore exposure. The read discards the checked image and reopens the live bucket and quorum head before projecting evidence. |
| Whole-Cell certified projection | `recovery-certificate` requires each certified database of a verified Cell cut to carry the bucket end from its live class window and the verifying view's witness time. |
| Recovery barrier numbers | `recovery-certificate` requires the Cell record of the witness to count its barriers. Its rule that witness time is never below a stored time is retired: no record holds a witness time. The written control returns a number and does not keep it. |
| Recovery publication selection | `recovery-certificate` reopens the newest eligible publication after regional verification. Only the exact same committed selection releases the result, and an ambiguous newer publication holds coverage. |
| Deployment | E2 and E4 activation require the final-phase TLC results and E2 consensus fault evidence in `VERIFY-DEBT.md`. Existing strict D1, R97 and positional purge law bindings remain active until their owning cutovers. |
| K11 staged family-head protocol | `family-head` binds witness-first reads, the scope and digest check, both preparations before the CAS, and recovery of the original journal revision. Controls remove the second preparation, take the selected digest from a region, skip digest verification, or substitute the live tip for the original winner. |
| K11 canonical regional header opening | `family-head` requires the material port to return the committed bytes and the passive protocol to verify the exact witness-selected revision, digest and scope. The written controls corrupt and extend the regional bytes, substitute the predecessor and remove the scope or digest check. |
| K11 preparation custody | `family-head` requires the original quorum-confirmed outcome before settling either regional preparation. An open epoch stays pending. Settlement is retryable outside the commit result and fences late writes. The model exercises exact loser reclamation and rejects reclaim before the epoch closes or while the committed chain references a shared digest. |
| K11 exact view inspection | **MOVED** within `page-successors` to the shared file-content reader and both callers. Source scope and physical view still key routed matches, and the audit reads exact pages through the footer on metadata key loss. Controls remove the unrouted audit, treat every fault as puncture, drop examined pages from accounting, or lose source scope in the planner cache. |
| PC-D15 ordered reachability proof preparation | The shared `FamilyHead` model stages the verified catalog under existing custody. One witness advance publishes its root and inventory. The controls cover an unchecked diff, split visibility, net-only deltas, allocation gaps, missing grant fences, equality at the segment floor, direct retirement from log intent, and physical key reuse. |
| PC-D10 ordered binding proof preparation | The shared model rejects target-only closure, stale keeper witness, ignored retirement floor, a re-signed extended expiry, acceptance at expiry, out-of-cut source evidence, off-head registration and historical reliance on the live source. Strict D1 and the R97 admission bindings remain active pending E1 and E4. |
| E4 time-only closure retirement | It never runs in a shipped build (`EraseActivation`). `family-erase-seal` requires the closure and clock allowance, latest applicable mint, and latest exact work expiry to be strictly behind a witnessed lower bound. The pending transition carries a monotone floor and still requires the exact terminal purge evidence. |
| E1 dated unit mint origin | `dated-unit-frame` binds the receipt's database, aligned version and R127 system time to the frame at seal and authenticated open. A restore marker cannot share a frame with a transaction batch. The written controls change the database, position, wire mint stamp or signed header time, or combine a transaction batch with a restore marker. |
| E1 committed mint reuse | `dated-work-admission` requires a mint on the deciding line to precede the new decision by position even if its claimed time is older. |

## R74 fixed fan-out

The cleared keyed-fanout design's “Deletions and proof dispositions” and “Laws and mutation controls” authorize the following cut.
Retained R62, R73 and R79 admission, receipt identity, erasure-mask and pin checks follow the base runtime.

| Previous law | Disposition and current authority |
|---|---|
| An interior split keeps both successor ranges and an adjacent merge authenticates both revisions | **GONE BY DESIGN** for the topology commands. The fixed grid gives total, disjoint ownership and the layout-independent run map preserves every exclusive frontier through a count change. The routing, clipping, monotone advance and layout-only write controls in `keyed-changes` carry the conservation laws. |
| Firing lookup joins neighbors and unions their work observations | **GONE BY DESIGN** for neighbor reads. `keyed-changes` checks the exact pending UUID, the lane guard and its exclusive receipt frontiers. |
| The exact consumed prefix may end within a commit | **NEW** The keyed posting seek applies each window frontier and the exact inclusive receipt before opening candidates. The control broadens a partial commit end to the entire commit. |
| Guarded progress and successors install together | **REBOUND** to generation, revision, exact pending event, retained receipt validation, progress write and checkpoint under the same reservation. CheckFiring uses the same firing guard and returns before progress or slot changes. |
| CheckFiring names its consumed prefix | **NEW** The public edit and private canonical request bind the exact consumed cursor, and the pending lane checks the retained prefix before judging effects. The controls supply an implicit cursor, omit it from the private comparison, or skip the retained-prefix check. |
| An old replacement wakes only lanes with outstanding work | **REBOUND** to the old exact event and the new layout at the winning deadline root. Per-window exclusive seeks conserve debt when a whole-lane newest receipt has already been consumed. The durable old-generation fired range, pre-armed successor timers and head CAS retain idle conversion obligations. |
| Due recovery and retained history | **REBOUND** to rediscovering exact old firings after restore, pool movement and writer recovery. Fork opens the last parent checkpoint through the inherited version of its registered birth. |
| Restore reopens checkpointed progress with fresh revisions and a fork seeds its own history | **REBOUND** to the R60 marker or child birth generation. The original run map and selected count survive restore, and a fork inherits the selected count with a complete child-birth frontier. |
| A read-cut rebase invalidates the remembered predecessor key registry | **REBOUND** to clear both the protected columns and their witnessed layout authority. Ordered layout witnesses also recheck the read scope, enroller, incarnation and exact layout. |
| Old topology message scopes and keyed address are recognized | **GONE BY DESIGN** at the zero-user cut. Retired tags are reserved by name and number and checked at nested ingress, and the keyed address and enclosing persisted schema reject pre-generation data. |

## PC-D35 · Single-parent wakeup projection

| Law | Disposition | Binding and control |
| --- | --- | --- |
| A row at Home comes from its own listing, and ordinary rows come only from the listing whose share selects them. | GONE BY DESIGN | S3E supplies one parent deadline root. The per-share selectors and mutants are deleted under PC-D35 §5.1. |
| Several listings join a custody slot by the transfer rule, and each listing contributes only slots in its selector. | GONE BY DESIGN | S3E supplies one parent wakeup checkpoint. PC-D35 §5.1 checks that every projected slot is wakeup-only and its child address is empty. The old join and selector mutants are deleted. |
| Exact restore checks an adoption against each former custody root, and retirement or settlement scans or covers sibling slots. | GONE BY DESIGN | PC-D35 §3 retires the multi-root adoption and sibling coverage mechanism. Rewind, bounded fired conversion, and exact pending-event consumption keep their existing controls. |

## B4 pre-lands for the S3 reader cutover

| Law | Disposition | Binding and rejected mutation |
| --- | --- | --- |
| The hosted sealed reader uses configured writer storage | **MOVED** in G3 | `sealed-changes` binds construction from the installed opener, the Beacon mount and attachment. The control substitutes the earlier opener. |
| A never-placed owner requests idle time through the single-log queue or an authenticated Mark-only request | **MOVED** in G3 | `n1-idle-floor` binds the checked archive gates, same-pool held seat, lazy route and strict advancement before live and unary refresh. The controls remove the first-Place or hot-log gate, accept an equal reply, change the wire principal or skip eligibility and refresh. |
| R96 live owner registration and principal-bound Marks | **MOVED** in G2 | `owner-idle-time-floor` binds the subscription's selected installation, first Place from the current archive, one successful registration, revalidation after the page, and the passive unary opening. The controls create a fresh route, bypass registration or first Place, skip the installation check, or send unary history through the subscription opening. |
| R96 time-only pages require strictly newer time | **MOVED** in G2 | `owner-idle-time-floor` binds the driver's position/event progress predicate and the strict time comparison when that predicate is false. The control accepts any present time. |

S3-R7 and reconciliation C.1 assign these moves to the B4 pre-lands.

## PC-D21 closed-unit redaction

| Shell | Law | Disposition | Binding and controls |
|---|---|---|---|
| `captured-erasure` | Read and frozen flush retain the masked valid-time overlay and hide its signed entries | MOVED | Decoded reads, encoded scans and frozen rows consume the shared event mask. The controls bypass attachment reads, use the wrong disposition, and retain removed index entries. |
| `held-image-erasure` | Hold and generation attachments reach the same operation in reads and compaction | MOVED | Compaction persists the mask result for the stored attachment selection. The controls require all units to match, select the ordinary attachment column for held postings, and substitute a delete in the merge. |
| `erasure-removal` | X20 checks every merge under a closure and removes the put payload without an exact report | MOVED | The encoded mask checks the same attachment column used by storage evidence and emits redaction on a match. The controls skip the mask, ignore closures, require every attachment to match, and keep the put. |
| `captured-erasure` | A redaction preserves its original event identity and nonempty extent | NEW | The event batch validates position or origin and writes the null operation leg. The controls allow a redaction with no identity or an empty extent. |

## PC-D4 scalar characterization

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| Operator pull order and first typed failure | New oracle and baseline | `RTDB.Query.ScalarTrace` records the row/root/effect prefix through the first failure. The projection fixture distinguishes the current width-one division from the width-two overflow. The column-major trace witnesses the difference. |
| Demand, phase and effect custody | New baseline | `scalar_trace_locates_strict_null_fold_divergence` distinguishes eager fold failure from the unoptimized row and Arrow null result. The SQL fixture distinguishes suppressed work from one reached sleep. |
| SQL membership once evaluation and truth | New oracle and baseline | `RTDB.Query.ScalarTrace` stops on the first match and carries unknown through a miss and negation. The deterministic evaluator control distinguishes one original draw from two cloned equalities. SQL fixtures pin that eight and nine candidates both stop at an equal one, and bind skipped candidates for legality. |
| Membership schema and independent protocol expectation | Baseline in `spec/sql.allium` | `scalar-trace` binds the SQL matrix to Describe, Execute and emitted Arrow fields. A null-only singleton and nullable Boolean OR have distinct layouts. The host wire control checks that a prepared null-only membership is described as OID 25, and the pgwire signature control refuses a Boolean execution schema against the null-only expectation. Mutations replace the null-only case, discard the expectation or substitute OID 16. |

The shell binds the source of the characterization controls.
Their runtime and proof verification is recorded in `VERIFY-DEBT.md`.

## Revision R catalog format 29

| Law | Disposition | Binding |
| --- | --- | --- |
| The publication digest, physical catalog name and installed image match. | MOVED | `multi-replay` checks the same exact root through the delta and store paths, compares the publication digests at its physical position, and requires authenticated schema admission before the reference codec opens. |
| An image without authenticated placement admission cannot carry placed references. | KEPT | `multi-replay` checks both publication and retained opening, including the typed refusal and the mutant that lets the base arm return empty references. |
| Runtime selection comes from authenticated admission. | MOVED | `aligned-switch` and `shared-reach` bind retained replay and collection to admission even with an empty listing, and preserve the signed-time and aligned-floor guards. |
| Placed tables flush to their shared prefix and placed catalogs cannot prune away history they do not own. | MOVED | `shard-catalogs` checks the installed codec, Home and partitioned file routing, and the local pruning decision before the maintenance horizon. |
| Mask and merge state live in a format a reader must understand before using the graph. | MOVED | `owned-mask` checks the section framing, the admitted-format discriminator, and the typed refusal when a required section cannot be opened. |
| Collection reaches each mask page and the file it qualifies. | MOVED | `owned-mask` follows the checked association from the top through the table and leaf prefix, including with a warm cache. `reverse-birth` and `shared-reach` bind the same installed codec on collection paths. |
| The base structural golden fails for a placed encoding, any merge, or any file mask. | MOVED | `owned-mask` binds the structural regression to the same discriminator as format selection and retains the independent merge and file checks. |
| The top's anchor table remains a checked reach dependency. | MOVED | `anchor-table-compaction` binds the top projection and the page walk. |
| Checkpoint compaction uses the exact catalog read floor. | KEPT | `expiry-folded-total` still binds compaction before recording checkpoint sections. |
| Format 28 masked tails and format-27 typed roster tails are readable. | GONE BY DESIGN | Revision R catalog hard cutover reserves both legacy placed layouts. The same durable facts are represented in the format-29 section. |

## Revision R successor retirement indexes

| Law | Disposition | Binding |
| --- | --- | --- |
| The composed birth references each owner and records its retirement before writing the catalog. | MOVED | `r60-dprime` follows the installed lineage call from the writer into SHARD and binds both index writes. |
| Owner disposal requires materialization and every still-live cursor strictly past the recorded cut. | MOVED | `r60-dprime` binds the predecessor, materialized ancestry, and each strict hold comparison in `shard/src/multi/loss/home_loss/disposal.rs`. |
| The successor's history-floor receipt waits for each required disposal receipt and its elapsed lease. | MOVED | `r60-dprime` binds the selected lineage opening and exact predecessor before waiting in Erasure. It rejects omitting the owner index or accepting a different predecessor or a missing reciprocal record. |

## Serialized writer admission

The `window-pending` and `group-commit` bindings follow an unpublished decision through staging.
The writer rechecks generation, predecessor metadata, transaction basis, receipt and pending identity before the first conflict-window mutation.
The `window-pending` controls also change the strict horizon comparison, inclusive cap, folded lower bound, completeness check and recorded sample.
The staged and follower controls duplicate a staged write or drop checked effects.
The `group-commit` handoff follows queue reservation through boxed prefetch, FIFO transfer and loss of the reply sender.
Its applied-receipt controls remove the database, retry identity, original-receipt or mapped-position comparison.
The serial and burst bindings compare the complete staged request.
`Writer.Outcome.sealed_member_accounting` derives the charge at each original offset and the required applied end from the same ordered payload list.
The `group-commit` controls remove the reserve or the budget installation after deadline preparation.
`adapter-judge-step` distinguishes a reached observation guard from a mutation check.
`seal-evidence` follows a supplied Home receipt through the durable row, optional entry disclosure and authenticated clock.
`RecoveredImage.Run.physical_order` derives ordered coverage from physical replay without requiring a caller observation.
`Writer.Outcome.poll_cannot_locate_handoff` separates this actor evidence from what the caller can observe.
`RecoveredImage.granted_order` uses the sequencer step at the ordered predecessor and `packet_reply` covers the single-packet case under verified physical evidence.
The corresponding Lean laws are `Retained.judge_append`, `ordered_read`, `System.Multi.serialized_ordered` and `serialized_mutations`.
The shell checks are source bindings and do not establish codec or Rust refinement.

## Retained positioned-frame binding

| Law | Disposition | Binding |
| --- | --- | --- |
| The retained decoder validates a critical operation at its physical position using installed record facts. | MOVED | `record-extension` follows Tx through Log and the selected frame agreement to the SHARD header opening. Controls omit the installed fact check, the agreement call, and the positioned admission. |
| X1-S checks Held using its actual physical position in both entry readers. | MOVED | `held-data-frame-reader` binds the retained decoder's position argument and the protected record admission separately. |
| L2 keeps opaque interpreted header fields in the installed placed runtime. | RESTORED | The unconditional `frame-facts` boundary check applies to Tx again. The log passes the authenticated frame to its installed agreement. |
| R63 replay publishes a folded Adopted to its waiting readers. | RESTORED | `deadline-adopted` mutates the current replay call so only local state advances and the waiting reader receives no signal. |
| R73 copied operations cover custody without the coordinator's guard. | RESTORED | `reaction-custody` now mutates the shared record projection's Copy branch into the guarded decision branch. |

## Revision R critical successor genesis

| Law | Disposition | Binding |
| --- | --- | --- |
| The Exact singleton birth must authenticate before a caller reads its lineage or first version. | MOVED | `frame-facts`, `inherited-restore` and `restore-chain` require a verified opening, the same database, and the exact singleton position. |
| The critical composed loss arm supplies F′ strictly above the physical position. | MOVED | `restore-scales` binds canonical private fields, the loss scope, and the strict comparisons. Replay compares the composed digest and first version to the authenticated registered birth. |
| A signed aligned loss birth with a surviving prefix opens its own F′ above its physical position (S3E P1, R3). | MOVED | `restore-chain` binds `history::AlignedFacts::succession_first` and the Exact, same-database chain end. Its mutants remove the surviving-cut or singleton check, replace the signed position, or accept a version at the physical position. The placed delegation control stays in `restore-scales`. |
| Only continuing frames may carry PLACED. | GONE BY DESIGN | The R79 amendment reserves `GENESIS | PLACED` for the one composed loss birth. `mark-fold` refuses other variant bytes and the common decoder keeps base genesis and continuing arms distinct. |
| Fork and loss floors keep their scope, cut, and Exact evidence ordering. | KEPT | `inherited-restore` and `restore-chain` bind the same checks through the installed birth interpreter. |
| An aligned cold restore opens its source cut and Exact marker at the successor epoch using the existing public fields. | KEPT | `restore-receipt-coordinates` pins the base wire fields and delegates verification to the selected frame facts. Controls drop the byte comparison, omit marker verification, substitute the marker version, and permit equal epochs. |

## D21 post-review redaction disclosure

| Law | Disposition | Binding |
| --- | --- | --- |
| A reader with restricted row authority resolves a redaction as ordinary delete coverage. | MOVED | `captured-erasure` binds the shared event projection and SQL's effective row access before the temporal resolver. |
| Point and ordered histories apply the same disclosure before returning or resolving their slices. | NEW | `captured-erasure` binds the declaration at the admitted point cut, in-place point projection, ordered history projection, and typed version consumption. |
| The receipt and before-image paths enforce restricted disclosure while retaining opaque receipt order and slice coverage. | MOVED | `captured-erasure`, `change-feed`, `sealed-changes`, `carried-delete-before-image` and `keyed-changes` bind governed receipt access, ordinary delete coverage and the original writer receipt. |
| The header-only point fast path cannot bypass table visibility or read past a closed attachment. | ADDED | `captured-erasure` binds the visibility gate before choosing the fast path and the attachment gate before opening headers. |

## S3E P7 due and lifecycle base answers

| Law | Disposition | Binding |
| --- | --- | --- |
| A hold-close visit to a one-log writer leaves no work. | MOVED | `hold-close-due` binds the base `Nothing` before the placed closure. Mutants remove or invert the runtime guard, or rearm a base visit. The existing dispatch, waiting and byte checks remain bound. |
| A restore waiting behind a standing hold re-arms its issuer's hold-close due. | ADDED | `hold-close-due` rejects dropping the arm from the Busy restore branch. The standing one-log regression checks that the re-arm survives the visit and the issuer's successor seat settles the hold. |
| The checked move cut names every member and ended owner. | MOVED | `pool-due-move` binds the home-only base membership and the placed stream and ended-owner inventory. Mutants lose home, reverse placement selection, or omit the placed subjects. |
| The exact parked terminal predecessor holds all history at home. | MOVED | `sealed-changes` binds the base full-history predicate, the placed predicate and the typed refusal. Mutants bypass either predicate, reverse selection or skip the refusal. |

## PC-D23 fork upload admission

| Law | Disposition | Binding |
| --- | --- | --- |
| The upload intent and current attempt admission precede provider publication. | STRENGTHENED | `staging-disposal` binds unarmed admission before allocation, exact attachment before the first payload request, and the same path for sealed bytes and files. Mutants allocate before admission, transfer before attachment, and bypass the file gate. |
| A raced or uncertain attachment cannot authorize a late payload. | ADDED | `staging-disposal` binds the open tagged update, exact entry comparison, and tagged read of the same open attachment after an uncertain reply. Mutants omit the exact entry comparisons. |
| Recovery fences a submitted upload and checks the recorded content before removing its custody. | MOVED | `staging-disposal` guards provider absence with the attached cancellation result and preserves pending entries in the drain. The independent ordinary intent checks still apply. |
| The due arm, witnessed deadline, exact-state removal, and Logkeeper and disposal ordering rules remain in force. | KEPT | The existing bindings and controls in `staging-disposal` are unchanged. |

### Wave 3 fork staging equivalence

| Law | Disposition | Binding |
| --- | --- | --- |
| Disposal waits for the child's unresolved fork staging before deleting anything. | MOVED | `staging-disposal` and `custody-destroy` bind the exact child's staging check through the shared collection gate and retain the original disposal order. Mutants bypass the shared gate or delete before the guard. |
| Retirement keeps upload tags and history collection waits while staging is unresolved. | ADDED | `staging-disposal` binds both existing callers to the same guard. Mutants allow early tag removal or history collection. |
| A materialized or capped birth uses its attempt for output and the genesis upload tag. | ADDED | `staging-disposal` binds both existing birth paths to the shared selection. Mutants omit custody from a caller or the tag store. |

## S3E P8 placed held-answer redemption

| Law | Disposition | Binding |
| --- | --- | --- |
| A certified follower without a shard runtime redeems a placed set over the owner heads it follows. | GONE BY DESIGN | The S3-R5 extension in the S3E inventory §7 retires this redemption path and its two mutants. |
| Placed records opened at rest are judged against every owner's head. | GONE BY DESIGN | `answer-guard` covers the surviving Home judgment under the recorded dependencies. |
| A custody reader redeems an authenticated whole record and refuses a placed manifest. | REBOUND | `answer-guard` and `view-cache` bind `adapter-feeds/src/read_tokens/custody.rs` to the authenticated body, record discriminator, and typed refusal. The controls omit the discriminator or replace the returned body. |
| The attachment uses the writer handle's buffer pool for held-answer storage. | MOVED | `view-cache` binds database assembly. `answer-guard` binds the writer's custody registration and the digest on a fresh get from `reclaim-ledger/src/held_answers.rs`. |

## D21 L2 legacy redaction liveness

| Law | Disposition | Binding |
| --- | --- | --- |
| Closed-unit redaction carries an authenticated identity and the covered valid slice. | MOVED | `held-image-erasure` binds the shared mask consumer and `erasure-removal` binds preservation of existing identity, derivation from descriptor digest and original page and row, and output schema. Mutants omit coordinates, replace the digest, overwrite existing origins, or omit the origin column. |
| An unidentified legacy redaction refuses before publication, and a definite worker refusal parks only that exact input and counts it as blocked work. | GONE BY DESIGN | The owner’s live-d21c L2′ ruling adopts SHARD’s content-derived origin from the authenticated input address. See [the compaction spec](../../spec/compaction.allium) and [the format record](../../dev/architecture/compaction.md). |
| The deadline throttle evaluates each owner with the same keeper witness and retains erasure-first ordering. | MOVED | `erasure-removal` binds the owner's witness and standing, the projected completion of actual hits, and forwarding reprioritization to the erasure-first planner. Mutants force the projection or the planner's exclusive flag. |
| The preliminary redaction refusal and mixed-position layout refusal block publication. | GONE BY DESIGN | The owner's live-d21c L2′ ruling retires the preliminary refusal. The live-d21d ruling admits mixed layouts with the same input-addressed identity and retires the layout refusal. `erasure-removal` rejects a mutant that restores the guard. |
| Mixed compaction preserves positioned identities and derives missing legacy origins from the authenticated input address. | MOVED | `erasure-removal` binds layout selection, preserved position bytes, the shared derivation, and null position decoding with a required origin. Its controls reject missing origin admission, loss of a mixed layout on the next pass, and a return to the strict encoder. |

## D21 post-review attachment column reservation

| Law | Disposition | Binding |
| --- | --- | --- |
| Application declarations cannot claim the stored attachment column. | NEW | `captured-erasure` binds the typed refusal and the name shared with storage, the SQL binder after normalization, the DDL executor before staging, and the typed identifier grammar. |

## D17 keeper repair prefixes

| Law | Disposition | Binding |
| --- | --- | --- |
| A verified keeper prefix settles before a later gap. | REBOUND | `pool-feed` checks the settled position independently of projected changes. It distinguishes a consumed excluded prefix or terminal transition from an unchanged cursor with a watermark. The gap retains its original range position. |
| Cancellation ends the subscription while a keeper page is pending. | REBOUND | `pool-feed` checks the cancellation-first race before page settlement. The held-wait race keeps its existing control. |
| Examined source work advances a continuing keeper cursor. | NEW | `pool-feed` rejects a stationary continuing page after examining any entry, including one excluded from the projection. |
| Keeper range rollover without retained continuity gives scoped loss. A stale keyed wakeup generation requires re-sampling. | RETAINED | `pool-feed` keeps replay within the sampled control ranges and scopes its loss. `keyed-changes` checks the current database lane generation before reusing a guard. The written regressions exercise splits and merges on both paths. |

## D17 ordered cursor-pin acknowledgements

| Law | Disposition | Binding |
| --- | --- | --- |
| An acknowledgement cannot advance beyond the admitted head. | REBOUND | `change-feed` checks the admitted writer head before the retained cut lookup, using the existing invalid request category. |
| An eligible repeat or earlier acknowledgement returns the same live enrollment without a pin write. | NEW | `change-feed` binds the predecessor's enrollment, start, deadline, and monotone comparison before reservation. Replay still demands a strict advance for an actual pin move. |
| An already covered acknowledgement settles after its cut retires. | REBOUND | `change-feed` checks the current live enrollment, pending keeper lower bound and acknowledged commit before the floor lookup. Equality settles the no-op. A nonadvancing record remains invalid on replay. |

## S3E P6 · Base idle-owner peer

| Classification | Law and control | Binding |
| --- | --- | --- |
| MOVED | The idle requester uses the authenticated Home route and Mark-only request. The principal and destination mutations travel with it. | `n1-idle-floor.json` on `cell/src/head_access/remote_idle_beacon.rs`, `test_n1_idle_floor_mutants` |
| REBOUND | The common TLS listener verifies certificate and expiry, dispatches the negotiated protocol, and sends the typed opening result. A member must have live membership before opening a held Home. | `n1-idle-floor.json` on `cell/src/peer.rs` and `cell/src/peer/idle_owner.rs`, `test_n1_idle_floor_mutants` |
| REBOUND | The host mounts the base Mark service on the common listener. | `n1-idle-floor.json` on `host/src/process.rs`, plus `remote-port.json` for ALPN registration and the listener boundary. |
| GONE BY DESIGN | The placed Grant, scope-mail, and remote write descriptor. | The base Mark wire contract is bound to `rust/proto/rtdb.peer.v1.proto`. |
| MOVED | The production sealed-changes reader uses the configured writer storage. The wrong-opener mutant stays on the base reader construction. | `sealed-changes.json` on `host/src/process.rs` |

`n1-idle-floor.json` also binds the byte-exact opening and Mark descriptor, the typed retry limit and reply, and the unconditional node registration to omission or replacement controls.

## Authz deny by default post-review

| Classification | Law and control | Binding |
| --- | --- | --- |
| NEW | Account admission requires an explicit login rule and database grant. Default-rule and default-grant substitutions are rejected. | `authz-deny-by-default` on host authentication configuration and account grants |
| NEW | Passwordless root requires explicit local opt-in, a known loopback peer, validated listener binds and a warning. A disabled authenticator refuses client startup. | `authz-deny-by-default` on auth, host assembly, configuration and runtime |
| NEW | A configured whole-database operation requires an unrestricted reader scope and returns `Unsupported(row-visibility)` for a narrower scope. Sessions, replicas and feeds apply their admitted scope. | `authz-deny-by-default` on the right checks, scope projection and serving ports |
| NEW | Cell heads and pool reads use the resolved birth grant, and hidden or unauthorized pool attachments answer exactly as absent. Plain Create and genesis publish an immutable creator grant with the birth. | `authz-deny-by-default` on the register projection, pool admission, heads and lifecycle |
| REBOUND | The native receipt namespace uses raw label authority before deriving the public or scoped read projection. | `anchored-receipts` on the scoped result of session admission |
| REBOUND | An unpublished fork yields no admission birth key. | `route-journal` on the resolved access state |
| REBOUND | Opening a cursor pin requires the same write right as a named hold. | `change-feed` on the whole-right admission gate |
| GONE BY DESIGN | The distinct `rtdb.multi/adapter-access` diagnostic for a present but unauthorized pool name exposed its existence. | `authz-deny-by-default` binds both cases to one typed Gone refusal. |

## Authz diagnostic disclosure post-review

| Classification | Law and control | Binding |
| --- | --- | --- |
| NEW | A nonempty database tag identifies a database series. The controls reject a different tag key and treating an empty tag as a database name. | `authz-deny-by-default` on `CatalogMetric::database_tag` |
| NEW | SQL timers, gauges and counters filter out other databases' series before projecting a row. The controls reject filtering gauges alone and bypassing the filter. | `authz-deny-by-default` on the shared metrics relation scan |
| NEW | The probe listener has no scrape route or telemetry reader. | `authz-deny-by-default` and `public-health` |
| NEW | The SQL authorization catalog refuses both role relations before binding and serves a fixed empty membership descriptor from the statement's catalog. The controls reject reopening either role relation or restoring membership rows. | `authz-deny-by-default` on `CatalogSnapshot::require_system_relation` and `catalog_pages` |
| NEW | SQL batch parsing refuses grants and revocations before any statement reaches binding. The controls reject bypassing the syntax decision or skipping EXPLAIN. | `authz-deny-by-default` on `parse_statement_syntax` |

## Authorization graph entrypoints

| Classification | Law and control | Binding |
| --- | --- | --- |
| NEW | A transport callback identified by its compiled request trait must be classified even when a profile omits it. The controls add peer, extension, adapter, Flight and tonic callbacks outside the inventory, then check that classified callbacks still cannot bypass an authority consumer. | `test_call_graph.CallGraphTests.test_mutant_protocol_callbacks_escape_the_profile_inventory` on `compiled_graph` |
| NEW | A compiled C ABI function starts a fresh authority path even when reachable only through the ABI table. The controls omit calling convention evidence, omit a private cursor callback from the profile, and route that callback directly to a protected external sink. | `test_call_graph.CallGraphTests.test_mutant_a_function_table_callback_escapes_the_profile_inventory` on `compiled_graph` |

## Keyed firing prefix

| Classification | Law and control | Binding |
| --- | --- | --- |
| NEW | A checked firing ends at an exact owed receipt or at a complete cursor over an owed prefix. The controls accept an earlier receipt in place of the terminal receipt, accept an empty prefix, skip predecessor retention, or reuse the ordinary embedded advance gate. | `keyed-changes` on `contains_firing_cursor` and both owner paths |
| NEW | Any definitively revoked source prevents the entire arm and only revoked sources retire. Unverified evidence withholds retirement as well. The controls order a mixed or empty arm, drop later decisions, ignore unverified evidence or return retired sources on re-evaluation. | `lean-AuthzWakeupFiring.json` on `RTDB.Trust.WakeupFiring` |
| NEW | A completed source retirement has its own typed definite refusal. The controls collapse the kind into credential revocation or omit its definite effect at a mutating handoff. | `keyed-changes` on `reason_for_anomaly` and `effect_for` |

## Recorded admission opening

| Classification | Law and control | Binding |
| --- | --- | --- |
| REBOUND | Append, replay and retained feed release verify the complete typed body after checking canonical encoding. The controls omit canonical encoding, substitute the local account incarnation, drop the optional tag or replace its wire version. The retained-byte regression distinguishes a duplicated singular tag from its merged protobuf value. | `authz-feed-admission` and `authz-write-admission-evidence` on `decode_write_admission` |
| NEW | The typed body does not authorize use in a foreign realm. The controls bypass the realm check at exact open or wakeup re-authorization. | `authz-write-admission-evidence` and `authz-wakeup-authority` on `open_write_admission` and `authorize_recorded_write` |

## C cursor egress

| Classification | Law and control | Binding |
| --- | --- | --- |
| NEW | A prepared Arrow schema or batch is written to the caller only after the producing session and read are re-admitted and custody is checked. The controls bypass the schema claim, skip read admission or omit the final cutoff check. | `authz-embedded-work-classes` on `deliver_schema`, `claim_delivery` and `grant_retained_delivery` |

## Native receipt birth binding

| Classification | Law and control | Binding |
| --- | --- | --- |
| NEW | The first CAS records the exact birth together with the bounded Native cutoff or its omission. The controls discard the cutoff and reuse the prior private format. | `authz-receipt-birth` on `ReceiptBirth` and the Control family declaration |
| REBOUND | A concurrent or later proposal returns the original birth and horizon together. The controls substitute the requested binding for either an existing binding or the CAS winner. | `authz-receipt-birth` on `bind_receipt_birth` |
| NEW | The conditional first binding orders under the same accepted cell observation that checks the actor. The controls bypass the guarded write or release its observation before the conditional write completes. | `authz-receipt-birth` and `terminal-principal-revocations` on `bind_receipt_birth` and `AcceptedRevocations::order` |
| NEW | Retained and joined Native retries compare the original operation at its retained horizon. The controls use the new request horizon at the comparison, encoder or writer order. | `window-pending` on `retained_retry_fingerprint` and its callers |
| NEW | The retirement model requires the original birth's authenticated receipt retirement and ordered lower bound strictly beyond its immutable cutoff. The controls omit retirement, substitute a foreign birth, retire at equality, or retire an unbounded key. | `lean-AuthzReceiptScope.json` on `retireBirth` |

## Cell head tenant non-disclosure

| Classification | Law and control | Binding |
| --- | --- | --- |
| REBOUND | Cell route and sealed-read lookups give a denied tenant the same Gone result as absence. | `authz-deny-by-default` checks the tenant before routing or opening terminal evidence. |

## Explicit tenant provisioning

| Classification | Law and control | Binding |
| --- | --- | --- |
| REBOUND | Configured account rights and capability coverage intersect the birth audience. Tenant denial on Cell heads and pool reads uses the same Gone outcome as absence. | `authz-deny-by-default`, `change-feed`, `family-member-probe` |
| REBOUND | Creator and declared membership belong to the immutable birth. The lifecycle desk requires the admitted typed audience, and Create and first Attach retries bind that same audience. | `authz-deny-by-default`, `lifecycle-receipts` |
| NEW | A feed checks the verified member, the exact birth and pool, and the operation right before retaining reader scope. | `threshold-root`, `authz-deny-by-default`, `change-feed` |
| NEW | First Attach cannot widen the source audience and an unpublished fork remains closed to clients. | `authz-deny-by-default` |
| GONE BY DESIGN | Startup configuration could opt a serving process into opening every unprovisioned attachment. | SHARD B2. `authz-deny-by-default` rejects any restored global flag. |

## S3E

### Moved base laws

- The idle-owner Mark service keeps its original ALPN, opening, method path and field numbers.
- The owner archive uses the neutral owner ordinal that the single-log certificate authenticates.
- `sql-pinned-capture` binds the checked pool opener in `cell/src/followers.rs`.
  It and `database-runtime` reject removal of the shared handle's runtime check before delivery in `cell/src/pool_reads.rs`.
- `s3e-typed-refusals` binds retired scope and erase key refusal during queue selection in `cell/src/due_queue.rs`.
  Rebuild conditionally deletes the observed version of each retired time-index entry and advances over durable keys to admit surviving work.
  Paged repair advances over any remaining retired keys without deleting them.
  The controls remove the tagged deletion, restore the abort independently in rebuild and repair, drop repair paging, change the reported refusal code, or stop summary refresh at a retired key.
  The cursor carries the range revision so an empty repair page can advance until the range announces earlier work.
  The controls restore the retired-only page rewind by removing the revision comparison.
  `scope-mail-deleted` retains D4's malformed-key refusal and rejects treating corruption as retired work.
  It rejects moving generation-bound payload admission after relocation in `cell/src/due_runner/firing.rs` and binds explicit row-target refusal before direct firing or fired-index cleanup.
  Split-only routing and the missing-slot fault retire with their controls.
- D3 delta (rv-p5 finding 1). The retained time search skips versions in any undone restore interval.
  At cut 21 between restores 20 and 40, the signed owner time comes from frame 10 instead of frame 11.
  The witness and verified time serialize into `owner_complete_through`.
- The aligned declared-loss birth, ordinary feed addresses and Home retirement owner keep their base bindings.
- D3 delta. A Changes open carrying retired tag 13 (`reuse_certificates`) is refused with `InvalidArgument` before protobuf decoding.

### Post-S3E client evidence

- The Home verifier authenticates the requested cell window and signed time.
  The window mutant substitutes the full cell range.
- Restore marker position, version and cap bind to the signed Home record fields.
  The restore mutants substitute the logical version for the physical position or cap.
- The placement trail fold, split hash scopes and placement stream markers retire with their mutants.

### Post-S3E Home decisions

- A published binding rejudges a closure detected at its selected unit before the staging settlement.
  Its mutant returns the closure instead of rejudging.
- Cross-owner role replans, escrow displacement and grant propagation checks retire with their mutants.

### Shared descriptors

The frozen descriptor bindings use the source tokens from the immediate pre-S3E shard build.
The current base descriptor checks include the already-landed keyed fan-out and operator-fence changes.
No shared descriptor source changed in S3E.

### MOVED base bindings

- `owner-archive-passive` · S3-R9 a single-log archive certifies through the base Home stream · `rust/crates/cell/src/head_access/owner_archive.rs`
- `owner-archive-passive` · SHARD-v2 §9 a single-log page cursor reads the recorded Home time · `rust/crates/cell/src/head_access/owner_archive.rs`
- `cutover-before-open-replay` · The base first open checks tail schema admission before interpreting or folding the frame (S3-R9 R18) · `rust/crates/tx/src/replay.rs`

### MOVED base admission and evidence

- `anchored-receipts` · An anchor-addressed recovery checks its receipt and fingerprint in the durable lookup · `rust/crates/writer/src/pipeline/writer.rs`
- `writer-base-homes` · The census folds the local head under the current erase mask · `rust/crates/writer/src/pipeline.rs`
- `writer-base-homes` · Maintenance uses its local retirement owner · `rust/crates/writer/src/pipeline/writer/ports.rs`
- `writer-base-homes` · A named pin checks its local floor before appending the hold · `rust/crates/writer/src/pipeline/backup.rs`
- `view-cache` · an active query carries the captured head and its admission into its admitted read · `rust/crates/session/src/serving/multi.rs`
- `view-cache` · planned head control confirms the same settled writer head it returns · `rust/crates/writer/src/pipeline/writer/ports.rs`
- `view-cache` · The query role admits the selected cut · `rust/crates/session/src/serving/multi.rs`
- `view-cache` · SQL statements use the admitted cut · `rust/crates/session/src/serving/multi.rs`
- `funded-clock-range` · a session write resolves at a linearizable read with every table resident · `rust/crates/session/src/serving/multi.rs`
- `staged-publication` · an exact Publish retry answers before opening released staging pages · `rust/crates/writer/src/pipeline/writer/publication.rs`
- `cut-verifier` · A retired critical placed opening refuses before protobuf decoding · `rust/crates/adapter-api/src/status/retired_wire.rs`
- `cutover-before-open-replay` · The base first open checks tail schema admission before interpreting or folding the frame (S3-R9 R18) · `rust/crates/tx/src/replay.rs`

### MOVED base lifecycle, wire, and custody

- `answer-guard` · the database publishes the held ranges and seals only their authenticated address · `rust/crates/adapter-feeds/src/read_tokens.rs`
- `witnessed-assignment` · a witnessed time steps past the pipeline's predecessor · `rust/crates/writer/src/speculation.rs`
- `suspension` · the cold restore checks suspension against the head it will replace · `rust/crates/cell/src/lifecycle/acts/verbs.rs`
- `terminal-successor` · Heads delivers the cut time from the same head observation · `rust/crates/cell/src/head_evidence.rs`
- `terminal-successor` · pool adoption reads the logical birth version from the checked source fold · `rust/crates/cell/src/lifecycle/seats.rs`
- `adapter-read-witness` · D5 oneof preserves scalar presence · `rust/proto/rtdb.v1.proto`
- `typed-place-hint` · Home and cell zero are distinct in the Place response (R87 R91) · `rust/proto/rtdb.v1.proto`
- `typed-place-hint` · the hint derives the base row cell from one catalog (R87 R91) · `rust/crates/tx-derive/src/typed/placer.rs`

### MOVED base reservation laws

- `reservation-order` · A shared database refuses dedicated redemption before reading the book · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · a conflict from a prior incarnation cannot replay its reservation grant · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · A deciding conflict replays its original grant only for its caller before any live limit or lease · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · One Redeemed record binds the grant sequence, caller and deciding conflict · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · The writer makes the redemption durable before answering its grant · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · The reservation clock applies the keeper lower bound · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · The redemption's recorded footprint comes from the authenticated conflict · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · Redemption records a lapsed turn before its grant · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · Conflict redemption goes through the writer's after-cut control · `rust/crates/writer/src/pipeline/writer/ports.rs`

### MOVED base replay laws

- `multi-replay` · a trimmed prefix needs a published root or a fork basis at its floor · `rust/crates/tx/src/replay.rs`
- `multi-replay` · replay refuses until the applied position reaches the selected end · `rust/crates/tx/src/replay.rs`
- `multi-replay` · resuming rechecks the applied record before extending the prefix · `rust/crates/tx/src/replay.rs`
- `multi-replay` · replay uses the applied-record comparison · `rust/crates/tx/src/replay.rs`
- `multi-replay` · continued replay checks its next position before decoding · `rust/crates/tx/src/replay.rs`
- `multi-replay` · open chooses a root only after reading the bounded retained frames · `rust/crates/tx/src/replay.rs`

### MOVED base bindings

- `change-feed` · a family advance invalidates live change delivery and the idle wait under the original baseline · `rust/crates/adapter-services/src/data/adapter/change_feed.rs`
- `change-feed` · a local slot requires its original table visibility and an absent image · `rust/crates/adapter-feeds/src/feeds/adapter_changes.rs`
- `change-feed` · a routed marker requires a whole table read and scope and has no competing row image · `rust/crates/adapter-feeds/src/feeds/adapter_changes.rs`
- `change-feed` · an owner page that stops early bounds the positioned feed before image materialization · `rust/crates/adapter-feeds/src/feeds/adapter_changes.rs`
- `change-feed` · the positioned feed scans signed Home addresses from its inclusive receipt with bounded work · `rust/crates/adapter-feeds/src/feeds/adapter_changes.rs`
- `change-feed` · the signed address supplies a missing event only for its owner table and admitted reader · `rust/crates/adapter-feeds/src/feeds/adapter_changes.rs`
- `change-feed` · the single-owner writer admits cursor pins at a retained cut against fresh keeper time · `rust/crates/writer/src/pipeline/backup.rs`
- `change-feed` · the writer orders cursor enrollment on its own task · `rust/crates/writer/src/pipeline/writer/ports.rs`
- `database-runtime` · only the authenticated opening selects the factory · `rust/crates/writer/src/runtime.rs`
- `drop-deadline` · the control process's desk takes the deployment's stated legal erasure bound (K11) · `rust/crates/host/src/control.rs`
- `erase-retirement` · the collector reads an archived receipt and publishes the retirement before deleting its entry · `rust/crates/erasure/src/passes/collection/erase_retirement.rs`
- `page-successors` · the final owed set retains failed, unfinished, recovery, retirement and staging work · `rust/crates/erasure/src/passes/erasure.rs`
- `shard-routers` · a router follow-up stays owed until the Home retirement witness is recorded · `rust/crates/cell/src/maintenance/executor.rs`

### MOVED base bindings

- `certified-read-index` · a certified replica read admits the live floor and family closure and must apply and select its exact cut · `rust/crates/database/src/serving.rs`
- `cut-coordinate-ports` · receipt and restore project a version through the writer's stream map · `rust/crates/writer/src/pipeline/cut_evidence.rs`
- `adapter-read-witness` · D5 admits only matching cut and dependency openings · retired with dependency openings
- `erased-units` · local member resolution uses ordered apply or a scoped derived erase and marks the result (R56 K12) moves to local member resolution uses ordered apply and marks the result (R56 K12) · `rust/crates/writer/src/pipeline/erasure.rs`
  The scoped derived-erase branch is GONE-WITH-MECHANISM.
  The local pending-erase loop, ordered apply, stage discard and ledger mark stay bound.
- The placed `OwnerReader` branch and continuation to another owner part are GONE-WITH-MECHANISM.
  The hosted family page still binds the table scan, admitted cut and exclusive keyset through the single-log reader and returned cursor.
- The scoped head's R79 placed opening and nonempty placement evidence are GONE-WITH-MECHANISM.
  The v15 predecessor opening keeps the two empty slots, and both base evidence slots are encoded and decoded in order.
- The placed fork image arm and collection wrapper are GONE-WITH-MECHANISM.
  Terminal fork bounds and reconciliation before loss release stay bound.
- `page-successors` · a failing pass retains previous unresolved erases and every unprocessed position · `rust/crates/erasure/src/passes/erasure.rs`
- `read-consistency` · a head read is captured only after the writer confirms it; a replica read only once its cut is applied · `rust/crates/database/src/serving.rs`
- `read-consistency` · a speculative read admits its position and family closure and passes the generation to delivery · `rust/crates/database/src/serving.rs`
- `shard-routers` · a model is retired only once the erase purged its stored copy (SHARD-v2 ix-routers I3) · `rust/crates/writer/src/pipeline/writer.rs`
- `tenure-fences` · the fence page captures one committed home head (R84 Section 3.1) · `rust/crates/database/src/serving.rs`

### MOVED base bindings

- `cut-certificate` · a critical frame cannot be returned as aligned Exact evidence · `rust/crates/database/src/serving.rs`
- `database-runtime` · a parked move resolves the floor through the reader selected at the checked source opening · `rust/crates/cell/src/lifecycle/seats.rs`
- `erase-follow-up-dues` · the issuer arms Home router retirement for a ledger entry naming a router model · `rust/crates/writer/src/pipeline/erasure.rs`
- `expiry-folded-total` · compaction combines an exact count per place strictly below the floor · `rust/crates/fold-persisted/src/history/erasure.rs`
- `fold-subfolds` · fork carries shared state at its selected cut and starts local state fresh · `rust/crates/fold-persisted/src/history/fork_child.rs`
- `hold-close-due` · A hold-close visit reparks a transient seat and retries only an unreachable Home · `rust/crates/cell/src/maintenance/executor.rs`
- `hold-close-due` · a one-log hold close leaves no placed fence work · `rust/crates/cell/src/maintenance/executor.rs`
- `inherited-restore` · the former birth and restore slots and their ordering belonged to the retired RTDB head codec. Logkeeper owns the scoped head.
- `lifecycle-receipts` · the due runner uses the named Cell code when its extension is missing · `rust/crates/cell/src/dues/due_runner/firing.rs`
- `lost-roots` · a fresh lost head waits on the release marker · `rust/crates/erasure/src/passes/collection.rs`
- `owner-mask-fence` · the pass publishes landed work before the separate settlement and audit (SHARD-v2 R53) · `rust/crates/erasure/src/passes/erasure.rs`
- `pin-floor` · the history floor keeps the oldest live pin and the wakeup lane hold · `rust/crates/writer/src/pipeline/fork.rs`
- `predicate-erasure` · the entry captures admission time scope and configured bound · `rust/crates/writer/src/pipeline/erasure.rs`
- `r79-certified-fork` · the unplaced fork compares the batch with an LSN from the parent stream map · `rust/crates/cell/src/lifecycle/seats/fork.rs`
- `r79-lineage-head` · a fork adopts the birth root together with its authenticated parent cut (R79 §6) · `rust/crates/cell/src/lifecycle/seats/fork.rs`
- `r97-shard-anchor` · every transaction batch is framed under the current descriptor · `rust/crates/tx/src/transact/entry.rs`
- `record-extension` · the host copies the selected record facts into pool ports · `rust/crates/host/src/database_runtime.rs`
- `registered-retained-roots` · cell lifecycle births and loss successors adopt the registered image · `rust/crates/cell/src/lifecycle/seats.rs`
- `registered-retained-roots` · normal and retried cell fork adoption use the registered birth image · `rust/crates/cell/src/lifecycle/seats/fork.rs`
- `registered-retained-roots` · declared loss checks the registered checkpoint and the tail before creating a successor · `rust/crates/writer/src/pipeline/fork.rs`
- `restorable-floor` · collection gets its database from the log whose head it used · `rust/crates/erasure/src/passes/collection.rs`
- `restorable-floor` · the collection receipt is bounded by the settled segment frontier · `rust/crates/erasure/src/passes/collection/history_floor.rs`
- `restorable-floor` · the signed floor uses the aligned stream position for its version · `rust/crates/tx/src/replay.rs`
- `restorable-floor` · Logkeeper owns head and annex readback. The adapter requests the durable root by database in `rust/crates/log/src/lib.rs`.
- `restore-receipt-coordinates` · the ordinary cold receipt requires successor epoch, exact source and signed marker · `rust/crates/adapter-services/src/verbs/lifecycle.rs`
- `shard-lifecycle-guard` · a loss successor of a Fork or Empty durable point passes the lost log through the unplaced proof before its successor root is written (SHARD-v2 R60 H3) · `rust/crates/cell/src/lifecycle/seats.rs`
- `shard-records` · replay refuses a shard record one stream never appends before its witness folds · `rust/crates/tx/src/replay.rs`
- `sub-reader-common-to` · SR1 cap the read at through · `rust/crates/adapter-services/src/data/adapter.rs`
- `tenure-fences` · a fence birth enrolls before the cold head is published (R84 F5) · `rust/crates/cell/src/lifecycle/seats.rs`
- `terminal-disposal` · erasure rewrites and judges punctures against the ledger deadline even on held roots · `rust/crates/erasure/src/passes/erasure.rs`
- `write-kinds` · the actor seals a durable receipt between submissions · `rust/crates/writer/src/pipeline/writer.rs`

### MOVED base bindings

- `database-runtime` · seated and cold ordinary forks use the checked lifecycle · `rust/crates/cell/src/lifecycle/seats/fork.rs`
- `floor-evidence` · one-log collection uses the checked head without owner evidence · `rust/crates/writer/src/pipeline/flush.rs`
- `restorable-floor` · awake collection waits for the raise and passes its returned head · `rust/crates/writer/src/pipeline/flush.rs`
- `frame-address` · a genesis frame is sealed under home's aligned coordinates · `rust/crates/tx/src/log_entry.rs`
- `inherited-restore` · every successful head reports its floor · `rust/crates/adapter-services/src/cell/heads.rs`
- `multi-replay` · writer activation follows replay and an epoch check · `rust/crates/writer/src/pipeline/seat.rs`
- `owner-edep` · R103 a read joins the owner value at its cut with the admitted mask · `rust/crates/adapter-feeds/src/read_capture.rs`
- `owner-page-mark` · the aligned writer resumes at or above the durable Mark floor · `rust/crates/writer/src/pipeline/seat.rs`
- `read-reply-edep` · R103 a refused point read has already observed its cut and mask · `rust/crates/adapter-feeds/src/feeds/adapter_read.rs`
- `read-reply-edep` · R103 census status and page carry the admitted maximum · `rust/crates/adapter-services/src/data/service.rs`
- `read-reply-edep` · R103 embedded census pages and refusals use the same report · retired with the place census
- `receipt-handoff` · the receipt flag is not encoded, so every record a log holds decodes it clear · `rust/crates/tx/src/transact/outcome.rs`
- `restore-scales` · floor projection compares the requested version against the applied version frontier · `rust/crates/writer/src/pipeline/fork.rs`
- `restore-scales` · the writer signs the inherited version of its authenticated cold birth · `rust/crates/writer/src/pipeline/seat.rs`
- `shard-routers` · a router follow-up is owed only once the erase reached what it waits on (SHARD-v2 ix-routers I3) · `rust/crates/cell/src/maintenance/executor.rs`
- `shard-runtime` · the writer resumes after the aligned replay version · `rust/crates/writer/src/pipeline.rs`

### C1 MOVED aligned transaction captures

- `funded-clock-range` · the attachment seals its recorded reads at the original linearizable cut · `rust/crates/session/src/session_write/placed_write.rs`
- `funded-clock-range` · the claim is sealed from the recorded evidence · `rust/crates/session/src/session_write/placed_write.rs`
- `funded-clock-range` · the resolver uses the supplied read and the attachment resources · `rust/crates/session/src/node_runtime/database.rs`
- `funded-clock-range` · materialization looks an entity and its locality up in the same base capture · `rust/crates/resolve/src/resolver/writer_batch.rs`

### C1 MOVED base erase and unit checks

- `erased-units` · an erase by unit closes each of its units in its own decision · `rust/crates/tx/src/transact/candidate.rs`
- `expiry-folded-total` · the family resolution applies the carry at the assigned erase cut · `rust/crates/tx/src/transact/decide/resolve.rs`
- `held-copy-subject-erase` · an ordinary write checks every unit it lands, including the units of a held row · `rust/crates/tx/src/transact/candidate.rs`

### C1 MOVED retained catalog bindings

- `anchor-table-compaction` · the top's authenticated anchor reference is a page-walk dependency · `rust/crates/fold-persisted/src/catalog_image/pages/codec.rs`
- `erase-shards` · the purge plans objects through each retained root of the member · `rust/crates/erasure/src/passes/erasure/plan.rs`
- `sealed-changes` · an aligned head holds the full history without a retired admission · `rust/crates/fold-persisted/src/head.rs`

### C1 MOVED aligned catalog checks

- `expiry-folded-total` · checkpoint compaction uses the catalog's surviving read floor · `rust/crates/fold-persisted/src/catalog_image/pages/root.rs`
- `multi-replay` · catalog opening refuses retired schema admission before walking references · `rust/crates/fold-persisted/src/catalog_image/pages/root.rs`
- `owned-mask` · the aligned baseline rejects composed merges and reads of masked files · `rust/crates/writer/src/pipeline/tests/differential.rs`

### C1 MOVED aligned cut evidence

- `cut-verifier` / a head observation is checked with the installed cut verifier, never a named implementation moves to A head observation uses the Home verifier.
- `cut-verifier` / the heads, restore chain and lifecycle replies take the verifier the composition installed moves to Head, restore-chain, restore, suspension and resumption replies check aligned evidence.
- The framed parent opening is now a typed refusal at `SealedBirth::decode`.

### C1 MOVED aligned fold, binding and captures

- `answer-guard` / hosted erasure checks the held subjects against both current unit closures and version masks moves to A held answer checks the live unit closures and version masks.
- `binding-copy-vacancy` / UB5 the owner faults before applying a create with an occupied predecessor moves to Replay checks the local binding point for an unclosed incumbent.
- `binding-cross-owner` / UB2 a never-placed candidate keeps its Home marker check moves to The Home marker remains part of the ordered erasure check.
- `erased-units` / a closed proposal cannot create a new live binding moves to The candidate cannot install a closed proposal.
- `erased-units` / the binding cell's owner is checked at the ordered predecessor before resolving a point moves to The binding point uses the declared logical cell before judging a proposal.
- `erased-units` / a unit is closed once its marker holds a version at the decision's head or in its own writes moves to A published marker or a same-arm closure refuses the unit.
- `erased-units` / a typed submit's judge reads a unit its fork family's erase ledgers name as closed (R5b) moves to The judge checks the committed family mask before the local marker.
- `erasure-removal` / each database is evaluated against its own standing (K11) moves to Maintenance uses the database's own removal identity.
- `head-decisions` / an aligned head always names Home as owner moves to The sole Home owner keeps wire ordinal zero.
- `head-decisions` / checkpoint validation receives the ownership generation from its installed codec moves to The base checkpoint validates the aligned retained history.
- `kept-settlement` / an inherited expiry carry uses the original erase time and settles an expiry projection at its cell owner once moves to An inherited expiry carry uses its original erase time and settles once on Home.
- `keyed-placed-erasure` / placed exact erasure routes carry the row cell, owner and marker admission at the erase version moves to Exact erasure preserves its signed receipt and keyed routing coordinates.
- `mark-fold-inputs` / the aligned codec leaves applied tables unchanged (R79 CR8) moves to The fold publishes the staged Home head.
- `reservation-order` / the base restore fence uses the durable bound supplied by shard (SHARD-v2 R60 §3) moves to A restore fences the local journal through the durable issued floor.
- `reservation-order` / the base register folds Reservation records and snapshots its own journal (SHARD-v2 R40) moves to The base register folds and snapshots the dedicated reservation journal.
- `row-addresses` / address authoring requires admission and only a database of shards authors routing evidence (SHARD-v2 R61) moves to The Home writer consults schema admission before authoring address slots.
- `row-addresses` / the addresses are authored in the staged sections with the commit moves to The writer publishes signed Home slots and keyed coordinates together.
- `row-addresses` / an address keeps only its table, its cell, the owner at the cut and whether its table is governed (SHARD-v2 R61: no erased key material) moves to A Home address slot retains the table and opaque writer receipt.
- `scoped-erase` / the units a decision lands are its puts' units and the units it registers (SHARD-v2 §5.1 K9) moves to The units a decision lands are listed by its puts.
- `shard-holder-reads` / a kept count lies in the partial of the owner of its row's cell, and a shard that re-applies an erase without that partial never counts it again (SHARD-v2 ix-guard, R28, R57 §3.1) moves to A kept count checks its source receipt and settles once on Home.
- `shard-shares` / home alone is read whole moves to The admitted Home read serves one whole partition.
- `staged-publication` / staging uses the typed transaction closure predicate for every staged unit moves to Stage checks every staged unit against the ordered closure predicate.
- `staged-publication` / protected Stage captures the decision fold set from the admitted owner and ledger moves to Protected Stage carries the database mark and lineage mask in its fold set.
- `text-statistics-epoch` / erasure replaces the affected text corpus before the same stage is installed moves to Replay settles exact corrections before publishing the refreshed text corpus.
- `view-cache` / a statement binds against the admitted head and cut with no table resident moves to The statement binds against the admitted Home cut without loading tables.
- `view-cache` / a statement opens the tables it scans at the admitted head and cut moves to The statement opens its selected stored tables at that same cut.

## K11 E3 purge progress disposition

| Law | Disposition | Surviving coverage |
| --- | --- | --- |
| `purge-receipt` RE5(a) · A placed owner's rewrite waits for a durable root that records the completion | **GONE BY DESIGN** | Home erase settlement still requires a completed attributed claim, clear staging or settled disposal, and both key regions. |
| `purge-frontier` RE5(a) and RE5(b) · Log, checkpoint and compare placed completions and re-purge inherited files | **GONE BY DESIGN** | S3E removed the live producers and E3 retires the progress facts. Registered fork roots, source cuts and independent coverage checks still govern inherited bases. |
| `purge-receipt` · Only authenticated supported progress facts can discharge a family member | **REBOUND** | The digest-verified progress codec denies unknown fact kinds and fields before folding them. |
| `shard-lifecycle-guard` · At R60 H3, select a surviving placed loss route or refuse if its inherited root requires re-purge | **GONE BY DESIGN** | The failure to open a placed catalog is now typed at selection. Either retired RE5 catalog admission triggers this check. Home loss still authenticates the selected birth and tail before serving. |

### PC-D11 after S3E

| Law | Disposition and control |
| --- | --- |
| A placed staging ground checks every owner root before puncture | GONE BY DESIGN with owner handoff. The Home custody law still rejects retiring through an unsettled prefix, a newer claim, a held reference, or a foreign lineage. The both-region settlement law stays at the custody ledger. |
| A first-split scan can skip an unreadable staged part only with exact retirement proof | GONE BY DESIGN with the first split, along with selective split registration and its resume cursor, the scan's file reader (`first-split-cell-coverage`) and its hold in the root register (`first-split-live-scan`). A fresh Home Publish still requires every named body to open and agree with its retained custody. Stage still checks the body and its cell before holding it. |
| A placed lapse discard releases only leased parts at the witnessed deadline | RESTORED for the Home directory on 2026-12-25: `Directory::discard_lapsed`, bound in `stage-leases` with six mutants. It went with the placed runtime, its only caller, and nothing took its work over, so the parts of a publisher that ended before its Publish kept their room for good. The earlier entry: GONE BY DESIGN with placed lapse discard. The Home lease shell requires the append cutoff to include both deadlines, rejects equality at append and at Publish, and keeps the bound on new leases. The Home regression holds stock through lapse and releases it through Abandon. |
| Shared wakeup admission checks every decoded edit | MOVED to the Home request and Stage paths, preserving validation of both arms and rejecting inline Repartition. The deleted placed publication admission predicate does not apply to a catalog the selector already refuses. |

## K11 E3 family inventory and ledger disposition

| Law | Disposition | Surviving coverage |
| --- | --- | --- |
| `erase-shards` R5c · Install listed independent roots and project the placed owner inventory | **GONE BY DESIGN** | The walk follows durable child edges and reaches each member's current, retained and registered birth roots. Out-of-scope readers' retained roots continue to protect their files. |
| `erase-shards` and `owner-mask-fence` R53 · Retired owners supply settled disposal after the regional key lease | **REBOUND** | A departed family member stays in the window from the original claims and discharges only after exact disposal and witnessed lease expiry. |
| `owner-mask-fence` R53 and R37 · Complete family claims and exact staged custody | **REBOUND** | The issuer skips a claim only with no other rooted member and no prior claimed window. Each member's authenticated root and custody index determine its staging hold. |
| `owner-mask-fence` R52/R53 · Placed owner fence progress | **GONE BY DESIGN** | Strict D1 and the per-member ordered closure resolution continue to guard writes and reads. |
| `ledger-partition-follows-place` K8 · Publish and reread historical publisher marks | **GONE BY DESIGN** | `placed-erase-receipt` still binds original key publication before the one Home mark and readback. The mark rejects retired fields and remains monotone. |
| `lazy-mask-per-unit` LF1 · Open a selected publisher's closure pages | **REBOUND** | The fresh Home mark selects the committed prefix, and ordinary exact digests or authenticated bulk candidates answer closure. |
| `r97-shard-anchor` K12 · Carry issuer lookup anchors into a placed resolution | **GONE BY DESIGN** | `erased-units` retains exact digest closure and the distinct member-local resolution rule, and the ledger rejects the retired field. |
| `scoped-erase-publication` R28 · Per-owner kept-total confirmations | **GONE BY DESIGN** | The original sealed issuer ledger contributes the kept totals to the Home receipt. |
| `shard-routers` I3 · Wait for independent placed router owners | **GONE BY DESIGN** | Each model still requires a post-erase retirement from the exact issuer. |

### S3E MOVED reworded base laws

- `anchor-table-compaction` · the top's authenticated anchor reference is a page-walk dependency (SHARD-v2 §5.1 §2) moves to the top's authenticated anchor reference is a page-walk dependency · `rust/crates/fold-persisted/src/catalog_image/pages/codec.rs`
- `anchored-receipts` · recovery propagates the fingerprint to the owner or durable Home lookup moves to An anchor-addressed recovery checks its receipt and fingerprint in the durable lookup · `rust/crates/writer/src/pipeline/writer.rs`
- `answer-guard` · placed and local answers both seal the combined observation at the captured cut moves to A local answer seals the combined observation at the captured cut · `rust/crates/adapter-services/src/data/adapter.rs`
- `change-feed` · positioned feed scans signed historical owners at its inclusive receipt with bounded work moves to the positioned feed scans signed Home addresses from its inclusive receipt with bounded work · `rust/crates/adapter-feeds/src/feeds/adapter_changes.rs`
- `change-feed` · the writer orders cursor enrollment and first activation on its own task moves to the writer orders cursor enrollment on its own task · `rust/crates/writer/src/pipeline/writer/ports.rs`
- `database-runtime` · a seated or certified fork image goes through the selected lifecycle moves to seated and cold ordinary forks use the checked lifecycle · `rust/crates/cell/src/lifecycle/seats/fork.rs`
- `fold-subfolds` · fork carries shared state and Home anchors and starts database local subfolds fresh (HP-2) moves to fork carries shared state at its selected cut and starts local state fresh · `rust/crates/fold-persisted/src/history/fork_child.rs`
- `funded-clock-range` · a session write resolves at a linearizable read with every table resident, across shards every part at one version moves to a session write resolves at a linearizable read with every table resident · `rust/crates/session/src/serving/multi.rs`
- `funded-clock-range` · materialization looks an entity up in the base and every other part holding its table, keeping the first found moves to materialization looks an entity and its locality up in the same base capture · `rust/crates/resolve/src/resolver/writer_batch.rs`
- `funded-clock-range` · the anchor chooses only the request's place and the claim is sealed from the evidence alone moves to the attachment seals its recorded reads at the original linearizable cut · `rust/crates/session/src/session_write/placed_write.rs`
- `held-copy-subject-erase` · no subject erase masks, purges or refuses a held copy: a decision checks and registers every unit a held copy lands, none exempted by the erase that writes it (R75, SHARD-v2 §5.1 K3) moves to an ordinary write checks every unit it lands, including the units of a held row · `rust/crates/tx/src/transact/candidate.rs`
- `hold-close-due` · Standing-fence wait outcomes are gone with the placed visit.
  A hold-close visit reparks a transient seat and retries only an unreachable Home.
  The peer decoder admits the existing `Nothing` and `Elsewhere` results and refuses retired replies.
- `hold-close-due` · a one-log hold close leaves nothing without a running hold-closing runtime moves to H.2.5 local hold-close dispatch settles at the held Home · `rust/crates/cell/src/maintenance/executor.rs`
- `multi-replay` · the authenticated admission selects the catalog reference interpreter moves to catalog opening refuses retired schema admission before walking references · `rust/crates/fold-persisted/src/catalog_image/pages/root.rs`
- `n1-idle-floor` · An unseated same-pool caller reaches only a held seat unless a placed endpoint takes precedence moves to An unseated same-pool caller must find a held seat after the live member check · `rust/crates/cell/src/peer/idle_owner.rs`
- `n1-idle-floor` · The node installs the owner-time client and protocol independently of the placed extension moves to The node installs the owner-time client and protocol · `rust/crates/host/src/process.rs`
- `owned-mask` · the N = 1 structural law refuses a root in the critical placed format, holding a merge, or reading a file masked (SHARD-v2 R60 P1 §8, BYTES) moves to the aligned baseline rejects composed merges and reads of masked files · `rust/crates/writer/src/pipeline/tests/differential.rs`
- `owner-single-log` · MB5 Home owns every window below the first Place moves to MB5 Home owns every window on the single-log line · `rust/crates/writer/src/pipeline/cut_evidence/home_archive.rs`

| Wave 3 retirement law | Disposition |
| --- | --- |
| The shard runtime moves bounds alone under the system receipt scope, and that scope carries only a movement. | GONE BY DESIGN. The movement operation and receipt scope are retired. |
| A recorded system movement touches only the escrow tables. | GONE BY DESIGN for the retired record. The commit judge still owns writes to native bound tables. |
| Folding an ended shard owner's block deletes its row. | GONE BY DESIGN with owner movement. Native bounds still delete a definition's ended parent and every listed block in the same commit, as bound in `bound-judge`. |
| No client wire carries standalone bound movement. | KEPT by removal of the operation and reservation of its private transaction tag. A decoded mutation still requires an admitted kind. |
| An invalid archive owner hint refuses as shard movement. | GONE BY DESIGN for the retired outcome. MB5 keeps the owner and window checks with the existing certificate-invalid outcome. |
| `shard-quota` · Block-bounded admission and growth, local spends and refunds, renewal at shortfall or lapse, and exact overload after other owners return their headroom. | GONE-WITH-MECHANISM. The database accounts its unpublished bytes directly against U. |
| `shard-quota` · System movements alone bypass the block, restate it, and fold ended or inherited blocks after merge, fork, declared loss or restore at every seat. | GONE-WITH-MECHANISM. Runtime blocks and their movement are retired. |
| `shard-quota` · No static shares or second runtime escrow parent. | GONE-WITH-MECHANISM. There is one database budget with no distributed account. |
| `escrow-bounds` · Volatile restatement and debt, lapsed-only reclaim, failed reclaim closure, returning an asked-for grant, and the asymmetric spend window. | GONE-WITH-MECHANISM. The declared-total conservation, reclaim, lease and debt laws remain bound in `escrow-bounds`. |
| `volatile-escrow-fence` and `volatile-escrow-restatement` · Fence the spent grant before borrowing or returning, await a committed replacement, and retry durable return requests at idle seats. | GONE-WITH-MECHANISM. No runtime grant is returned or replaced. |
| `erasure-removal` · A system Xact bypasses the erasure throttle. | GONE-WITH-MECHANISM for the retired request. Erasure still bypasses the physical-removal throttle. |

- `page-successors` · the final owed set retains audit failures, lagging regional copies and unsettled retired shards moves to the final owed set retains failed, unfinished, recovery, retirement and staging work · `rust/crates/erasure/src/passes/erasure.rs`
- `pin-floor` · a database's pinned floor is the lowest of its own pins and home's moves to the history floor keeps the oldest live pin and the wakeup lane hold · `rust/crates/writer/src/pipeline/fork.rs`
- `registered-retained-roots` · the declared-loss checkpoint passes the inventory guard before fork or D prime composition moves to declared loss checks the registered checkpoint and the tail before creating a successor · `rust/crates/writer/src/pipeline/fork.rs`
- `reservation-order` · a Shared Home refuses a dedicated request before reading its book (P11) moves to A shared database refuses dedicated redemption before reading the book · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · a lapsed turn is recorded lapsed (SHARD-v2 R40) moves to Redemption records a lapsed turn before its grant · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · a redemption holds the one guard its deciding attempt conflicted on (SHARD-v2 R40) moves to The redemption's recorded footprint comes from the authenticated conflict · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · a redemption is judged by the one rule the single-log writer shares: the same attempt of the same caller replays its original grant, live, settled or lapsed, and any other caller is refused, before any limit or lease (SHARD-v2 R40) moves to A deciding conflict replays its original grant only for its caller before any live limit or lease · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · a redemption is one Redeemed record that grants the turn and consumes the identity together (SHARD-v2 R40) moves to One Redeemed record binds the grant sequence, caller and deciding conflict · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · a turn is durable in home's log before its ticket is answered (SHARD-v2 R40) moves to The writer makes the redemption durable before answering its grant · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · a turn lapses on the time the effects port witnessed, never below the keepers' witness (SHARD-v2 R40) moves to The reservation clock applies the keeper lower bound · `rust/crates/writer/src/pipeline/turns.rs`
- `reservation-order` · conflict redemption reaches the Home authority only through the running runtime (SHARD-v2 R40) moves to Conflict redemption goes through the writer's after-cut control · `rust/crates/writer/src/pipeline/writer/ports.rs`
- `restorable-floor` · the floor's log position is home's last frame at or below it at N > 1, the stream's own position at one stream (engine audit A9) moves to the signed floor uses the aligned stream position for its version · `rust/crates/tx/src/replay.rs`
- `sealed-changes` · an aligned head holds the full history only without placed admissions or owner roots (S3-R9) moves to an aligned head holds the full history without a retired admission · `rust/crates/fold-persisted/src/head.rs`
- `shard-runtime` · home resumes after the newest version replay found on its stream moves to `multi-replay` · today's writer resumes its sequencer at the greater of the mapped head and the decided frontier · `rust/crates/writer/src/pipeline/writer.rs`
- `typed-place-hint` · the hint derives the base row cell and its owner from one catalog (R87 R91) moves to the hint derives the base row cell from one catalog (R87 R91) · `rust/crates/tx-derive/src/typed/placer.rs`
- `view-cache` · the Multi query role takes the admitted read path moves to The query role admits the selected cut · `rust/crates/session/src/serving/multi.rs`
- `view-cache` · the Multi statement query role routes its statements on the admitted read path moves to SQL statements use the admitted cut · `rust/crates/session/src/serving/multi.rs`
- `writer-base-homes` · A never-placed census folds only its home head (S3-R9 R7) moves to The census folds the local head under the current erase mask · `rust/crates/writer/src/pipeline.rs`
- `writer-base-homes` · Maintenance uses the local retirement owner before the shard runtime runs (S3-R9 R6) moves to Maintenance uses its local retirement owner · `rust/crates/writer/src/pipeline/writer/ports.rs`
- `writer-base-homes` · The local pin register already holds the named floors (SHARD-v2 R76) moves to A named pin checks its local floor before appending the hold · `rust/crates/writer/src/pipeline/backup.rs`

- `kept-settlement` · a kept event names the shard owning its row's cell at the cut moves to a kept event names the owner authenticated for the ending record · `rust/crates/tx/src/transact/db_writer.rs`
- `owner-catalog-maintenance` · a shard's root names its shard as the owner, home's names none (SHARD-v2 §2) moves to a retained job root names a non-Home owner and omits the Home ordinal · `rust/crates/maintenance/src/jobs.rs`

### S3E GONE-WITH-MECHANISM additional placed laws

- `cut-certificate` / a requested placed cut is certified and a placed anchor cannot be served as single-log evidence (R79 §3.5, CR5)
  Placed certification is retired.
  The aligned Exact evidence path binds the refusal of critical frames.
- `cut-verifier` / a critical placed opening requires the installed verifier before verification
  The installed verifier is retired.
  The retired critical placed opening now refuses before protobuf decoding.
- `erase-follow-up-dues` / a router retirement is owed for the issuer and every shard database the entry names (SHARD-v2 ix-routers I3, R52)
  Per-shard router retirement routing is retired.
  The issuer still arms the Home follow-up.
- `erase-shards` / the purge plans objects through every retained home root and its listed shards
  Traversal of listed shard roots is retired.
  The purge still walks the retained roots of each family member.
- `floor-evidence` / a database of shards collects with every shard's evidence, and a database of one shard with none (SHARD-v2 R1, N = 1)
  Collection no longer assembles per-shard evidence.
  The checked-head collection law binds the surviving single-log pass.
- `funded-clock-range` / the placed resolver uses the supplied read and the attachment resources
  The placed resolver is retired.
  Session writes use their admitted linearizable read.
- `home-mark` / no shard lane or unsharded writer runs an idle timer (SHARD-v2 §3 and R96)
  The shard lane and its idle timer machinery were deleted.
- `model-laws` / the model's grant takes no lease, registry or gate at N = 1
  The placed grant model was deleted with the lease, registry and gate it modeled.
- `sealed-changes` / placed indexed sealed changes read home alone only after certifying that home holds every owner's cells, streams and roots (SHARD-v2 §2, R46, R60 P1 §4)
  Certification of placed cells, owner streams and roots is retired.
  The indexed feed still checks complete Home history.
  The preflight between local and placed resolution is retired.
- `shard-routers` / a follow-up stays owed until its owner's witness is recorded, a shard another node runs included (SHARD-v2 ix-routers I3, R52)
  Remote shard-owner follow-up is retired.
  The Home retirement witness still settles the follow-up.
- `stage-leases` / a database of shards refuses no lease at the writer: its owner enforces the cutoff at its own append (SHARD-v2 R37, R71)
  The placed owner's append and lease-cutoff route is retired.
- `cursor-hold` / a sharded database is no longer refused a cursor pin
  The placed enrollment decision is retired.
  The remaining cursor hold checks bind single-log enrollment and supersession.
- `place-census` / a placed database's held census is served over every owner, never refused unsupported (R81)
  The cross-owner census is retired.
  Hosted held census still reads the admitted local occupancy frontier.
  The placed runtime no longer calls that port.
  The remaining deadline checks bind settlement of the frame's removals and edits.

## K11 E3 erase due disposition

| Law | Disposition | Surviving coverage |
| --- | --- | --- |
| `erase-follow-up-dues` R52/R53 · Placed owner, kind and placement coordinates | **GONE BY DESIGN** | The existing Home router due still binds one issuer and original erase position, and replays against its own witness before any wake. |
| `owner-mask-fence` R52/R53 · The placed mask-fence due has its own token | **GONE BY DESIGN** | Strict D1 still checks publication through the issuer's settled hold fence. |
| `scope-mail-deleted` D4 · Startup deletion of obsolete scoped-erase timers | **GONE BY DESIGN** | The selector records typed unsupported invitations and leaves their generations intact. Malformed keys still refuse the scan. The continued scan is covered by `s3e-typed-refusals`. |
| `hold-close-due` H.2.5 and `s3e-typed-refusals` · Only admitted work wakes or reaches a writer | **REBOUND** | Hold close keeps the Home payload, key, claimant and issuer binding. Retired erase due kinds and marker tokens refuse before the runner can claim them. |

## PC-D15 Home retirement preparation

| Law | Disposition | Surviving coverage |
| --- | --- | --- |
| `shared-reach` · Read the additional listed images in a placed retirement record | **GONE BY DESIGN** | The Home path still asks the reachability kernel about each exact removal candidate and protects retained readers and registered birth roots. |
| `shared-reach` · Re-admission protects the same object from its retirement record | **REBOUND** | The added set excludes its keys from both deletion and puncture. |
| `shared-reach` · A pending catalog can include keys missing from the delta | **REBOUND** | Every physical name visited after staging must pass the same admission register that the collector sampled before checking reach. |
| `shared-reach` · A delayed unit create can outlive its sender | **REBOUND** | A send without a definite answer prevents closure even if another upload returned identical content. |
| `shared-reach` · Retire bound successors with the exact original objects | **REBOUND** | Ordinary and final settlement share the successor-before-recorded-object order. |

## PC-D10 binding after E3

| Law | Disposition | Surviving coverage |
| --- | --- | --- |
| `binding-cross-owner` UB8 · Changing a placed grant's participant roles triggers another grant | **GONE BY DESIGN** | The Home judge reads the missing binding at the same predecessor for the selected carrier and its exact reference. |
| `bound-judge` R59 · A binding or bound update requiring another owner plans a placed transaction before staging | **GONE BY DESIGN** | Home still loads any unread bound rows at the same predecessor and judges the whole batch against the exact bound. |
| `unscoped-erase-mixed-unreachable` R114 · Erase bypasses the mixed-global placed route | **GONE BY DESIGN** | The placed route has no Home counterpart. The current R97 selector and generation-floor checks remain mounted. |
| `staged-publication` and `adapter-window` · An unpublished closure or missing binding re-enters the ordered judge | **REBOUND** | An exact closure in the selected binding verdicts causes an internal replan before any staged part settles. Other candidate errors and the selected arm attribution remain intact. |
| R97 · Generation selection and the surviving floor input | **UNCHANGED** | Each exact selector has its own closure digest and the highest selected generation feeds that protection's floor. |

## Gate debt · hosted Changes

| Shell and law | Classification | Live binding and control |
| --- | --- | --- |
| `answer-guard` · a held answer enters the same positioned Changes witness index under its own authority | MOVED | `adapter-services/src/verbs.rs::register` resolves the registration handle, passes its admission and reservation to the held witness opener, and installs the charged target under that handle. The mutant selects the ordinary witness opener. |
| `answer-guard` · the recipe-backed wire arm carries both tokens to the same charged interest admission | MOVED | The same registration passes the held handle and recipe to the charged opener. The mutant omits the recipe. |
| `change-feed` · the erased address wire shape requires its receipt and carries only its table | MOVED | `adapter-api/src/typed/changes.rs` emits empty place, id and image data and the decoder refuses any of those fields or a missing receipt. Mutants omit the receipt and image checks. |
| `change-feed` · positioned erased images reuse their receipt after interest and visibility admission | MOVED | `adapter-protocol/src/pages.rs` selects row matches with their image context, then checks the reading scope and visibility before making the original writer receipt. Mutants bypass visibility or substitute the receipt key. |
| `change-feed` · a partial hosted page bounds event count and encoded row groups | REBOUND | The hosted projector counts each original receipt and interest once and selects complete fragments at that coordinate. The encoded prefix includes shared before and put images, and the cursor names the last delivery. Controls overrun the delivery limit, charge fragments instead of deliveries, merge different interests, skip the byte limit or choose the first cursor. |
| `change-feed` · exposed positioned page count and byte limits | STRENGTHENED | Reply validation counts the same ordered receipt and interest pairs and checks the full event and image fields through the shared size codec. Controls charge fragments instead of deliveries or omit the image fields. |
| A first indivisible delivery settles alone above the soft page byte target. | REBOUND | `change-feed` budgets complete row receipt-and-interest deliveries and `pool-feed` accounts for a single control transition. The next item stays outside that page, including for the same database. A live spill narrows the original keeper sample. |
| A hard transport overflow returns the admitted item's typed position. | NEW | Positioned Data repacks the prepared prefix after adding seal evidence and exact reply framing. Cell accounts for the projected transition and checks reply and resume framing. Source controls distinguish the soft target from the hard limit. |
| `change-feed` · the live stream emits cursor progress at the same commit | MOVED | `verbs.rs` compares the commit and event position and advances the cursor before delivering the page. The mutant ignores the event position. |
| `change-feed` · idle placed-owner certificate progress and certificate reuse clauses of the same-commit law | GONE WITH MECHANISM | S3E/P7 and the certificate cutover `48657d9f12` removed the placed-owner certificate state from this feed. Home cursor progress keeps the preceding binding. |
| `change-feed` · failed authority checks are collected by handle | MOVED | `adapter-protocol/src/interests.rs::authorities_lapsed` passes the authority through the async check and returns failures with their handle. The mutant drops the failure. |
| `change-feed` · a table-only marker requires a whole table interest with no row filter | MOVED | `adapter-protocol/src/interests.rs::reading_markers` reads only every-place interests without a predicate and keeps the held handle's scope. The mutant accepts filtered interests. |
| `change-feed` · hosted redacted events keep the receipt of the writer event without reading its images | MOVED CONTROL | `adapter-feeds/src/feeds/adapter_changes.rs` checks the resume and scan limits before disclosing a redacted image. The original mutants now change each limit around the live redaction-disclosure step. |
| `derived-read-footprint` · live registration redeems the seal under its own authority before admitting its read | MOVED | `data/adapter/change_feed.rs::admit_witness` rechecks the supplied registered admission before opening the seal under its scope and after evaluating the witness. Mutants bypass the opener or substitute the incarnation. |
| `derived-read-footprint` · positioned pages judge a witnessed interest independently of its row receipt | MOVED | `change_feed.rs::change_page` selects the witness head from the index independently of the row cursor and passes the witnessed scan position to judgment. Mutants suppress the head on partial pages or drop it from the read. |
| `derived-read-footprint` · positioned witnesses drain the observation before invalidation ends their row stream | MOVED | `verbs.rs` consults the wrapped witness interest using the event cursor's partial flag before unregistering the target. The mutant accepts a partial cursor at the observed commit. |
| `derived-read-footprint` · an owner advance can wake a witnessed feed even with no local row progress (R43) | GONE WITH MECHANISM / MOVED | S3E/P7 deleted independent shard-reader advances. The Home law `Home applies watched witness changes from the earlier of the witness and row cursors (R43)` binds `database/src/serving.rs::adapter_wait_applied`. Mutants start the scan at the row cursor or skip the scoped router probe. |
| `derived-read-footprint` · witness progress is the judged version and advances separately from the row cursor (R43) | MOVED | `verbs.rs` passes the witness version into the watched read and advances it with the judged observation. The mutant overwrites it with the row cursor. |
| `read-consistency` · indexed Changes admits the registration scope and charges retained evidence before installation | MOVED | `change_feed.rs::admit_indexed_selection` checks the registered authority, captures and charges the admitted scope, judges the witness, and rechecks authority. Mutants substitute an unrestricted scope or skip charging. |
| `read-consistency` · indexed Changes captures from the preceding complete cut of a partial cursor | MOVED | `verbs.rs::register` passes the preceding complete cut and charged handle admission to the indexed witness opener. The mutant takes the partial commit as complete. |
| `change-feed` · a local slot requires its original table visibility and an absent image | MOVED CONTROL | `adapter_changes.rs::collect_address_markers` is Home-only and uses the absent cell scope to select the local route. The mutant drops that scope check. |
| `change-feed` · the signed address supplies a missing event only for its owner table and admitted reader | MOVED CONTROL | `collect_address_markers` checks the signed Home owner instead of a dynamic shard id. The mutant drops the Home owner check. |
| `change-feed` · a routed marker requires a whole table read and scope and has no competing row image | MOVED CONTROL | `adapter_changes.rs` carries routed access alongside the marker. The mutant removes the separate access check. |

## Gate debt · writer residence

| Shell and law | Classification | Live binding and control |
| --- | --- | --- |
| `view-cache` · the domain opens a residence under its discovered fork family | MOVED | `writer/src/opener.rs::open` still checks erase retirement and confines units to the discovered founder. Record protection now goes directly into `WriterCore::open` with the same database and founder. Mutants substitute the database for the founder in each confinement path or pass unrelated protection. |

## pc-d3 principal decision visibility

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `decisions-refuse` · Native transactions carry the admitted principal scope | **REBOUND** | Session dispatch uses `Principal::decision_visibility`. Replacing it with unrestricted visibility fails the check. |
| `decisions-refuse` · A SQL read recorded in an OCC claim uses decision visibility | **REBOUND** | The tracked read uses the principal's decision projection. Rebuilding it from the reader scope fails the check. |
| `decisions-refuse` · SQL write admission uses the same decision visibility for open and submit | **ADDED** | Both dispatches pass the decision projection derived after Write admission. Substituting unrestricted visibility at either dispatch fails the check. |

## pc-d3 native labelled receipts

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `anchored-receipts` F2 · Native receipt namespace binds raw authority before forming the reader projection | **REBOUND** | Session still derives the slot before projecting and keeps the write labels. Reintroducing the verb test on the reader projection fails the check, as do the existing substitutions for the raw birth and coverage inputs. |

## pc-d3 capability root observation

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `scoped-delivery` · One fresh snapshot supplies both root register positions and validates the leaf root | **ADDED** | `AdmittedCapability::observed_roots` uses one validated snapshot and binds it to the capability. Reading the positions separately, trusting the carried root as current or accepting expiry equality all fail the check. |

## pc-d3 PlaceCensus footprint authority

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `place-census` · A place census checks both rights on its authenticated target before opening occupancy | **ADDED** | The bound opener uses the actual pool and birth, both rights and the current authority check. Substituting an empty birth or omitting Read fails the law. |

## pc-d3 native receipt attachment refusal

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `scoped-delivery` · Native attachment refusal after an ordered receipt keeps prior use indeterminate | **ADDED** | The pre-order check stays before dispatch. The final attachment check runs against the returned receipt and preserves the refusal's reason with `MAY_HAVE_APPLIED` on failure. Omitting the check or its effect conversion fails the law. |

## pc-d3 immutable Session admission

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `anchored-receipts` F2 · Native receipt namespace binds raw authority before forming the reader projection | **REBOUND** | `ServiceAdmission` builds the private coordinate selection with the same raw slot and reader projection. The existing birth, coverage and verb mutations remain applicable. |
| `change-feed` · The unscoped feed opens its read context and reconfirms the attachment before reading | **REBOUND** | The feed opens the main-coordinate context and checks the attachment before reading with the scope held by admission. |
| `change-feed` · The change feed re-checks authority and attachment after the ordered read | **REBOUND** | Main-coordinate and projected reads still converge at the final authority and attachment check. The existing omission mutations remain applicable. |
| `scoped-delivery` · Native attachment refusal after an ordered receipt keeps prior use indeterminate | **REBOUND** | The same receipt-phase check now consumes the immutable admission's ports. The existing omission mutations remain applicable. |
| `authz-deny-by-default` · Session admission uses the scoped right and preserves receipt projection | **REBOUND** | The ServiceAdmission entry checks the same named right and stores the effective reader scope inside the admitted request alongside its coordinates. The whole-target substitution remains the negative control. |
| `view-cache` · Native Transact and TxStatus use Session admission, and TxStatus decodes its anchor and rechecks the attachment around its read | **REBOUND** | Both wire paths pass admission before execution. TxStatus decodes the anchor before routing, selects the same attached writer with its admitted coordinate scope and checks attachment before and after the read. The bypass and omission mutations remain applicable. |

## PC-D14 recovery slot retirement

| Law | Disposition | Surviving coverage |
| --- | --- | --- |
| `restorable-floor` · Only a regional acknowledgement for the exact key enables recovery slot retirement and journal settlement | **MOVED** | Collection passes the sealed acknowledgement and recorded extent to the passive database log before storing a lease deadline and settling the row. The log checks the database, uses the acknowledged segment identity and requires the exact recovery slot effect to succeed. The controls bypass the database check, change the extent, ignore a recovery error, or expose the raw segment slot retirement port. |

## Gate debt · history and reclamation

| Shell and law | Classification | Live binding or retirement reason |
| --- | --- | --- |
| `restore-scales` · unchanged restore and optional kept fork use the recorded frontier | MOVED CONTROL | `cell/src/lifecycle/acts/verbs.rs` checks the same frontier and passes that frontier through the fork port. Both version substitutions remain covered. |
| `restore-scales` · R60 shard rewind cut, replay, serving branch and receipt | GONE WITH MECHANISM | S3E/P7 retired the in-place rewind of separately seated owners. Its four placed laws no longer have source. The Home restore controls remain. |
| `adopted-replay` · placed `Adopted` fold, root composition, and selection of the mover's cells and effects | GONE WITH MECHANISM | S3E/P7 removed the placed handoff tail, root-of-roots merge and `retaining_places` fold path. The rooted frontier and typed row-cell controls still bind live code and were retained. |
| `receipt-handoff` · retaining_places marks the receipt elsewhere | GONE WITH MECHANISM | The filter and its state are gone. The controls require receipt staging on both paths and exclude any restoration of the flag. |
| `cut-coordinate-ports` · restore forwards its typed cut into birth evidence | MOVED CONTROL | `tx/src/restore_proof.rs` passes the typed version together with frame facts. The mutant still passes its raw number. |
| `frame-overhead` · no stored frame exceeds its ciphertext and FRAME_OVERHEAD_MAX | MOVED CONTROL | `log/src/segment_log/commitment.rs` selects genesis by `is_genesis` and uses the ordinary continuing bound after the idle-witness case. Both cap substitution mutants still apply. |
| `frame-commitment` · puncture names the unit at the frame's address | MOVED CONTROL | `writer/src/record_protection.rs` also propagates an unsupported record-extension refusal. The mutants still trust the clear digest or bypass the decoded restore-kind check. |
| `multi-replay` · open checks the published catalog and fold digests after installation | MOVED CONTROL | `fold-persisted/src/catalog/roots.rs` computes both digests at the published position. The mutants still remove each comparison separately. |
| `reclaim-wiring` · a loss durable point comes only from the checked head RootBasis::Lost | MOVED CONTROL | `log/src/lost_end.rs` matches the checkpoint as a struct variant and uses its authenticated position. The mutant still substitutes zero. |
| `disposal-tombstone` · only the observed immutable tombstone version is deleted | MOVED CONTROL | The control targets the standalone create in `reclaim-ledger/src/collection.rs::write_tombstone` after the segment-drop claim added a second create. The mutant substitutes a replace on the tombstone only. |

## Gate debt · read and custody evidence

| Shell and law | Classification | Live binding and control |
| --- | --- | --- |
| `derived-read-footprint` · the ordered decision routes authenticated witness evidence to its complete-commit judge | MOVED CONTROL | `tx/src/transact/adapter_resolve/predecessor.rs` matches the derived variant of the opened evidence. The mutant bypasses its judge. |
| `decisions-refuse` · a typed submit places the admitted principal scope on the writer decision | MOVED CONTROL | `adapter-services/src/data/adapter.rs` sends the previously checked decision visibility directly. The mutant still substitutes unrestricted visibility. |
| `read-reply-edep` · R103 both live refusal exits and the sealed refusal carry the examined evidence | MOVED CONTROL | `adapter-services/src/verbs.rs` shares a verifier-free response encoder. Mutants now bypass each live exit independently and omit the evidence from the shared encoder. |
| `edep-merge-final-register` and `edep-xact-share` · PO-1 empty cover registers are omitted | MOVED CONTROL | `fold-persisted/src/history.rs` now checks a nonempty register at encoding and at validation. The mutant targets the encoding branch and makes it write an empty register. Both shells now require the guard on encoding itself. |
| `shard-tenure-fences` · an unavailable register refuses a fresh claim with indeterminate prior use | MOVED CONTROL | `tx/src/transact/fences.rs` contains the production error and now also an assertion using its constant. The mutant substitutes the production code only. |

## Gate debt · serving, runtime opening and due routing

| Shell and law | Classification | Live binding or retirement reason |
| --- | --- | --- |
| `sharded-serving` · serving across shards at selected cuts, merging feeds over per-owner births, and suppressing cross-stream duplicates | GONE WITH MECHANISM | S3E/P7 removed multi-shard serving and feeds. The controls for erasure pending checks and statement place derivation still bind live code and were retained. |
| `typed-place` · typed submissions reach a set of cells and placed point, scan and index reads open per-owner cuts | GONE WITH MECHANISM | S3E/P7 removed owner-set routing and separately captured read paths. Typed placement declarations and row locality still have controls. |
| `typed-place` and `no-place-owner` · declaration, locator and owner-call forbids | MOVED CONTROL | The forbidden constructs are now injected at the typed table definition and its surviving table-scoped place and cell locators. |
| `placed-typed-reads` · section collection does no ordering | MOVED CONTROL | `adapter-feeds/src/feeds/adapter_read.rs::owner_sections` delegates to the single Home source. The mutants still introduce sorting or a heap in section collection. |
| `record-extension` · the shared record family cannot select the placed runtime | MOVED CONTROL | `fold-persisted/src/catalog_image/placed.rs` lists retired identifiers by their stored names. The mutant puts the surviving operation family on that list. |
| `drop-deadline` · node startup does not scan drop records to restore timers | MOVED CONTROL | `cell/src/agent.rs::run` now moves the final cancellation token into the writer tick. The mutant still adds a restoration scan at startup. |
| `erase-follow-up-dues` · the erase job does not reach the issuer's writer directly | MOVED CONTROL | `cell/src/due_runner/node_executor.rs` removed the old router helper. The negative control introduces it adjacent to the current follow-up entry point. |
| `member-network-ipv6` · the Logkeeper module consumes the Cell's trusted IPv6 list | MOVED CONTROL | The Terraform assignment uses one space before the equals sign. The mutant still substitutes an empty list. |

## Gate debt · erasure and hold

| Shell and law | Classification | Live binding or retirement reason |
| --- | --- | --- |
| `scoped-erase` · R71 guard-only owners, owners of reads, guard ranges and claim footprints | GONE WITH MECHANISM | S3E/P7 removed multi-owner scoped erase, including the guard-only routing leg. A single Home decision still checks its ordered guards, claims and row scope. |
| `scoped-erase` · placed carry binding by the carrier's place | GONE WITH MECHANISM | S3E/P7 retired the placed carry and its `binding_at(point, carrier.place())` lookup. The old control also used a literal placeholder as its law name. Live anchor and marker controls remain. |
| `shard-flush-erasure` · shard file masks and root-of-roots merge before puncture | GONE WITH MECHANISM | S3E/P7 removed the extra shard flush and root-of-roots merge. Mark minima and Home ledger refresh before upload still have controls. |
| `hold-trail-floor` · H.10.1 the base reservation checkpoint retains the pre-H.10 schema identity | GONE BY DESIGN / MOVED | P11 replaced the mixed placement snapshot with a dedicated reservation family and typed refusal for the retired snapshot. The control bypasses `ReservationRegister::refuse_retired_snapshot` in the Home checkpoint decoder. |
| `hold-fork-issuer-commits` · a fork issues a hold as the founder does | MOVED CONTROL | `writer/src/pipeline/erasure/hold.rs::prepare_family_hold` no longer checks registration state. The strengthened binding rejects a new fork-only early return between the hold-unit check and ordinary erasure admission. |
| `hold-no-rest` · front hold writes and recovery hooks stay removed | MOVED CONTROL | The forbidden recovery hook is injected next to `prepare_family_hold` after `shard_ordinary` disappeared. |
| `hold-private-rewind` · a fenced-empty recovery is gated again | MOVED CONTROL | The control selects the original `hold_gate` rewind branch in `writer/src/pipeline/restore.rs` and replaces the explicit unsent cancellation. Another recovered branch now uses the same ticket expression. |
| `expiry-folded-total` · logged folded counts match the submit and family resolution applies the carry at the assigned cut | MOVED CONTROL | Replay compares the folded lists directly and Home executes the exact resolution operations through its simplified port. Mutants drop the list comparison or execute no carry. |
| `captured-erasure` · a decoded redaction preserves its original event without the payload | MOVED CONTROL | `fold-persisted/src/erasure.rs` now has two redaction branches. The binding requires both and the mutant targets the ordinary decoded-event branch. |

## Gate debt · embedded admission and bound accounting

| Shell and law | Classification | Live binding or retirement reason |
| --- | --- | --- |
| `embedded-reservation` · only a strictly earlier intersecting turn with a covered requirement blocks a reserved attempt | MOVED / GONE BY DESIGN | The fence-owned escrow and dedicated-turn cutover `dd0b638c55` removed per-turn standing as a rival filter. Strict earlier sequence and footprint intersection stay bound in `typed/src/reservation.rs` with separate mutants. |
| `embedded-reservation` · deferred attempts publish nothing and recorded retries precede fresh admission | MOVED CONTROL | `typed-memory/src/memory/submissions.rs` checks the single reservation book and passes the admitted cover when replaying. Mutants bypass deferral or swap the replay entry point. |
| `bound-judge` · only complete committed live group rows may clear the admitted token (R64) | GONE BY DESIGN | The escrow cutover `dd0b638c55` removed token clearance from the deciding transaction. The old controls mutated a deleted scope-to-clearance decision. The independent index laws for full support and masked committed evidence remain. |

## Gate debt · staged publication

| Shell and law | Classification | Live binding and control |
| --- | --- | --- |
| `staged-publication` · the named Stage and Abandon scope surrounds the writer lookup | MOVED CONTROL | `adapter-services/src/data/adapter.rs::bind_writer` has identical calls on both sides. Mutants remove each one independently. |
| `staged-publication` · queued publication checks grant expiry and bound epoch, and Stage checks closures before allocation and installation | MOVED CONTROL | The new retry branch duplicates checks in the writer. Controls target the queued order's expiry check and the initial closure check by their following statements. The Stage binding now requires the early check before deriving the unchanged prefix. The existing bound-epoch and installation closure mutants remain. |

## Gate debt · text statistics and kept counts

| Shell and law | Classification | Live binding or retirement reason |
| --- | --- | --- |
| `shard-text-epochs` · routed owner pins, cross-owner budget and charges, owner evidence and clock, and raw reads in the shard layer | GONE WITH MECHANISM | S3E/P7 removed the placed pinned-reader implementation. The Home read passes the selected cut's version, system time, admitted scope and remaining budget into the shared function. Controls still substitute the owner head time, exceed the budget or widen visibility. |
| `shard-text-epochs` · publication and prefetch may not be gated on placement | MOVED CONTROL | The forbidden mutants introduce the old placement gate on the surviving erase publication and prefetch paths. These match the prohibited predicate form that each binding already recognizes. |
| `partials-sum` · consumers cannot access raw shares, read a partial's label or take a partial type | MOVED CONTROL | `adapter-feeds/src/feeds/adapter_read.rs` delegates to the shared text statistics path. The negative controls inject the same raw operations at this consumer. The removed giver and cut-sum controls injected into the retired handoff. |
| `partials-sum` · sum kept-count owner timelines and carry absorbed counts into an exact count | GONE WITH MECHANISM | Home has one indexed kept-count timeline. S3E/P7 deleted the placed-reader loop and absorbed-count merge. The live residue calculation and the separate text-share sum still have their original controls. |

## History time selection for retention holds

| Shell and law | Classification | Live binding and control |
| --- | --- | --- |
| `hosted-history-basis` · signed open interval, inclusive marker, greatest eligible version and separate asked time | MOVED | The typed time selection supplies either an eligible version or the authenticated restore link. AsOf turns the link into its existing refusal and still opens the selected version through Exact. The boundary, tie and recorded Head controls follow the shared decision. |
| `version-time` · logical version of the batch that wrote at a time | RETAINED | `batch_written_at` still returns a logical version and retains its LSN substitution control. |
| `version-time` · latest eligible position, with ties resolved to the later version | MOVED | History bisects the surviving prefix. The inclusive comparison still rejects strict or reversed comparison mutants. The raw lookup and its database wrapper are retired. |
| `hosted-history-basis` and `floor-raise` · a time-based hold protects the cap inside a refused interval | ADDED | Hold admission, explicit floor clamping and projected floor clamping consume the same observed time map. Controls substitute an undone position or its marker, omit the restore links, or reintroduce raw lookups at the callers. |

## Gate debt · predecessor and retained history controls

| Shell and law | Classification | Live binding and control |
| --- | --- | --- |
| `witnessed-assignment` · witnessed time steps past the pipeline predecessor | STRENGTHENED | Derive the predecessor from the speculative pipeline before combining its time with the durable witness and restore times. The control substitutes the durable cut for the speculative one. |
| `restorable-floor`, `floor-evidence`, `hold-undone-everywhere` · signed boundary version is checked for undo | STRENGTHENED | Require the undo check to act on a matched restoration by refusing it. The control that filters away every matched restoration now fails each law. |
| `captured-erasure` · exact tombstones retain their original slice and discard the payload | STRENGTHENED | Bind redaction both in a masked batch write and at the ordinary decoded-event reader. A sibling branch can no longer satisfy the reader's control. |

## Gate debt · Move and lifecycle receipts

| Shell and law | Classification | Live binding and control |
| --- | --- | --- |
| `hold-issuer-handoff` · End drains issuer holds and declared loss remains exempt | MOVED CONTROL | Drop and End have distinct seal arms. The controls bypass the End drain and add a drain to DeclareLost. |

## Gate debt · suspension and Resume

| Previous clause | Classification | Live binding and reason |
| --- | --- | --- |
| Standing steps through suspension, parks under it, and releases tenancy | MOVED | PC-D18 moved publication from a separate register step to the keeper Park seal in `5568879342`. Bind the same-cut Begin and Complete transition, the selected Park annex, and tenancy release before reporting and hygiene. Mutants omit completion, the selected standing, or tenancy release. |
| Verification extends the previous verified head and stops at the first non-erasure | MOVED | The verified prefix now lives in the suspended standing. The checks bind the exact predecessor position and version, preserve the original fence, and freeze the verified prefix after the earliest non-erasure. |
| Resume clears at the verified park and a matching retry reuses its register decision | REPLACED | PC-D18 selects Resume at the exact witnessed park, seats only its selected successor, and then completes. A matching retry reuses the pending keeper decision and its version or returns the completed receipt. Controls alter the checked head, epoch retirement, retry order, or seating version. |

## Gate debt · ordered staging release

| Previous clause | Classification | Live binding and reason |
| --- | --- | --- |
| Scoped erasure gives the order point both the removal and retired payload inventory | REPLACED | Publication cutover `7589339e41` replaces the detached inventory with a release ledger in the same staging edit. Each affected manifest and exact stock delta is recorded at the erasure commit, and the writer folds the edit into that transaction before append. Controls zero the release amount, omit its ledger, or omit the fold. |

## Gate debt · surviving cuts and scoped Drop

| Previous clause | Classification | Live binding and reason |
| --- | --- | --- |
| The retained batch-time port resolves a timestamp to a database version | MOVED | History cutover `414dcd99ee` unifies Head, Exact, and AsOf in the shared basis opener. The fork catalog passes the request and its retained floor to that opener, while `hosted-history-basis` binds the typed AsOf selection and its signed restore interval. The fork control substitutes Head for the request. |
| A restore marker resolves its cap before the batch predecessor | MOVED | The same cutover gives the writer one surviving-history read. A separate binding follows the cap preference to the shared decoder, with controls that widen the marker boundary or return the older batch time. |
| Drop stamps the checked keeper lower bound under the desk's configured erasure bound | MOVED CONTROL | The hosted scoped path now obtains the lower bound inside the desk, after looking for a recorded deadline. Bind both hosted entry points and retain the configured-bound stamp in the desk. |

## Gate debt · pinned Logkeeper append admission

| Shell and law | Classification | Live binding and reason |
| --- | --- | --- |
| `logkeeper-seat-roll` · a keeper counts only if its signed append position matches the writer chain | MOVED | Logkeeper pin `568b6d4c` passes the zero nonce to the shared verifier together with the segment bounds and membership. Bind the caller's exact inputs, chain match, and rejection before acknowledgement, and bind the verifier's nonce and certified-zone comparisons. |

## pc-d18 explicit keeper seals

| Law | Disposition | Binding |
| --- | --- | --- |
| Park publishes the original cut and selected standing at one exact predecessor. | MOVED | The immutable cut is addressed by the Park coordinates and prepared annex. Only the matching Cold CAS opens it. The cut time, frame digest, and Restore exposure checks still bind the same evidence. |
| Resume grants only the selected Cold revision and matching annex. | MOVED | The scoped Heads boundary requires explicit Set and admits the selected Resume kind and bytes. The register checks the preparation under the envelope digest and verifies the successor genesis before installing the Hot epoch. |
| Terminal and split End use the exact predecessor and selected evidence. | MOVED | The RTDB wrapper builds the annex and the pinned keeper seals it by one tagged CAS. The register checks the terminal record and tag before accepting the End. |
| Frozen terminal deadline roots are selected by the terminal CAS. | MOVED | Deadline settlement prepares the frozen slots and fired root in the same annex carried by the terminal envelope. |
| Ordinary reprepare carries the latest annex at the same logical seal. | KEPT | Logkeeper returns the refused CAS observation. RTDB checks the new revision and logical seal before constructing another envelope. |
| Cross-pool Move retains immutable cut, image, feed key and annex. | KEPT | The separate adoption preserves its exact Move evidence and tagged predecessor. |
| Legacy scope-based Park, Resume and terminal bindings. | GONE BY DESIGN | The corresponding safety laws bind the explicit envelope and conditional register write. |

## PC-D20 Wave 4 · signed valid slices

| Shell and law | Disposition | Binding |
| --- | --- | --- |
| `signed-slice-replacement` · a slice replacement selects the original overlapping assertions and preserves their outside fragments | KEPT | The common geometry selects original half-open overlapping slices and computes survivor fragments from those slices only. Mutants change either partition boundary or retain the wrong edge. |
| `signed-slice-replacement` · original retractions and surviving fragments carry the source image at the replacing position | KEPT | Every projection that stores the row's valid slices uses those exact keys under the original image with the new application stamp. Mutants swap asserted and surviving keys or splice unfiltered edges into retained state. |

## PC-D25 typed transaction batch

| Shell and law | Disposition | Binding |
| --- | --- | --- |
| `cross-fold` · batch masking follows the application's effects | MOVED | The typed application arm supplies the effects. An absent batch and a trust observation both leave the batch non-masking. |
| `hold-gate-exempt-frames` · hold classification uses the application write effects | MOVED | The same decoded application arm supplies the write footprint. The original control exclusion and restore classification still apply. |
| `ordered-principal-revocations` · trust-only replay uses the ordered position and inclusive root coverage | STRENGTHENED | The typed trust arm requires a Beacon and checks the authenticated cell where available before folding uncovered observations. |
| `suspension` · scan distinguishes applications beyond erasure from permitted work | MOVED | The typed application still enters the existing effect and metadata predicate. The original control and Stage decisions retain their order. |

## PC-D25 exact family framing and named pins

| Law | Disposition | Binding |
| --- | --- | --- |
| Family and identity both match before an owner opens its payload. | KEPT | `Framed::decode` retains the family-first check and then compares the exact ID. The unused trait predicate had no callers. |
| A served named pin preserves its selected cut and cursor semantics. | CORRECTED | The current identity supports cursor omission. A mismatched identity with the same bytes refuses. A future incompatible activation must preserve the pin through authenticated replacement or obtain the owner's terminal discharge. |

## PC-D34 Wave 4 · private write candidates

| Shell and law | Disposition | Binding and control |
| --- | --- | --- |
| `reservation-order` · decide before taking the grant and discard a refused candidate | STRENGTHENED | The read rounds hold the candidate privately through the reservation comparison and memory hold. Failure drops the candidate before its key, effects or footprint enter the pipeline. Controls omit reservation error propagation, memory custody or grant correspondence. |
| `reservation-order` · reservation lapse at assigned time | KEPT | The exclusive lapse comparison reads the candidate cut's ordered system time at its own position. The control admits equality. |
| `group-commit` · a staged decision records what it wrote | MOVED | Candidate construction derives its footprint. Installation inserts that same footprint beside the staged write, after checking append room, freshness of the position, staging bytes and cut correspondence. The controls omit footprint installation, position ordering or the room limit. |
| `reservation-order`, `scoped-erase` and `group-commit` · withdrawing a staged suffix ends its generation | KEPT | Full and suffix withdrawal use the generation-ending removal path. The controls omit generation advancement or capture invalidation. |
| `window-pending` · only an append candidate may take its grant | KEPT | A pending or immediate answer leaves the candidate path before stage and position allocation. The control consumes a grant on the pending arm. |
| `funded-clock-range`, `window-pending` and `witnessed-assignment` · witnessed grant correspondence | KEPT | The ordered draft keeps its granted version and scoped witness inputs. Allocation checks the current stream mapping and following coordinate before mutating either the speculative prefix or sequencer. The controls substitute the frame, witness or grant, omit alignment or advance from the wrong position. |
| `timed-global` · the decided transaction frame carries its own entry | MOVED | The encoded entry of the installed candidate supplies the transaction frame's sections. The control substitutes an empty entry. |

## PC-D5 catalog file section references

| Shell and law | Disposition | Binding and control |
| --- | --- | --- |
| `section-coverage` · a required file contributes a held or missing term | MOVED | `file_section` supplies the advertised or missing verdict for that projection and generation. Omitting the missing term still breaks the binding. |
| `ordered-packs` · a pinned file opens only the requested runs under its cap | MOVED | The selector supplies a keyed run iterator and the read opens each run with the captured cap. The controls select a foreign key or strip the cap. |
| `ordered-packs` · both projection identity and generation select each run | KEPT | The catalog still compares the full key. The controls omit either component or substitute a fixed one. |
| `pin-floor` and `ordered-packs` · a missing or damaged file section requires reconstruction | MOVED | A file at generation equality with no runs remains missing. Read repair drops a partial result and derives from the captured file. The controls skip equality, report missing as predating, retain partial runs or return an empty stream. |
| `place-census` · a missing occupancy section refuses the census | MOVED | Occupancy consumes the same file selector and refuses missing evidence under its existing refusal. The control skips the missing file. |
| `section-coverage` · compaction preserves a complete input section | ADDED BINDING | Compaction opens the selected runs under the file cap and discards a partial result before deriving an input again. The control leaves the partial result in the merge. |

## Erase B E1 · ordered binding references

| Shell and law | Disposition | Binding |
| --- | --- | --- |
| `staged-publication` · the staging directory includes every sealed proposal in its protected unit set | MOVED | The staged descriptor consumes the same ordinal-bearing references as Stage diagnostics. Every reference in both arms contributes its canonical unit. |
| `staged-publication` · Stage registers newly carried units in both arms and condition creates | KEPT | Stage custody and Submit use the carrier's original reference slice. Stage still locates each carrier at its exact cell and includes ordinary writes and condition counter creates. |

## Erase B E1 · founder bound at birth

| Shell and law | Disposition | Binding |
| --- | --- | --- |
| `founder-authority` · Hosted Create installs the founder authority before sending the lifecycle act | KEPT | The common dispatcher still completes founder commissioning before forwarding Create. |
| `founder-authority` · Control selects the initial founder bound from the exact birth reservation | ADDED BINDING | A granted Create commits the original requested bound to its fingerprint and reservation. The dispatcher reads the exact database's reservation, checks its pool and copies its optional bound. |
| `founder-authority` · The create-only founder entry starts at revision one with the selected bound | ADDED BINDING | The signed body carries the initial declaration in revision one. An existing authentic entry survives commissioning retries and subsequent raises. |
| `route-journal` · granted creation dispatches only through the reserved pool and name | KEPT | The same request, pool and name checks precede dispatch, with the original bound also compared against the reservation. |

## Land4 Wave 3 · Flight upload regressions

| Shell and law | Disposition | Binding |
| --- | --- | --- |
| `flight-upload-fixtures` · the LZ4 fixture reads the wire length independently | ADDED BINDING | The fixture reads eight little-endian bytes before understating the extent. The control restores the removed helper call. |
| `flight-upload-fixtures` · nested admission renders the typed resource refusal on gRPC | ADDED BINDING | The fixture checks both the outer gRPC status and the structured busy kind. The control restores the stale outer status. |

## PC-D5 Wave 4 · ordered stage planning

| Binding | Disposition | Law and control |
| --- | --- | --- |
| `ordered-stage-time` · `MaterializeMissingSections` | STRENGTHENED | Section enumeration and job construction use one passive gate. The prospective stage time is the checked R127 successor of the ordered head, or the greater folded witness. The wall-clock and missing-successor mutants fail. |
| `ordered-stage-time` · `StageIndex` and legacy expiry | STRENGTHENED | Retirement discovery, invitation arming and replay use the common exclusive deadline predicate with their existing ordered inputs. Both directions of a raw comparison fail. The mandatory static hook enforces these forbids. |

## PC-D5 Wave 4 · census moment naming

| Binding | Disposition | Law and control |
| --- | --- | --- |
| `exact-before-fence`, `funded-clock-range`, `witnessed-assignment`, `window-pending`, `erased-units`, `hosted-history-basis` | MOVED BINDING | Existing gate controls follow the renamed census value and preserve their original operands and refusal ordering. |
| `stage-leases`, `staged-publication` | MOVED BINDING | Lease, staging settlement and erase controls follow the renamed value at their existing decision and replay anchors. The private transaction field 7 remains byte-compatible. |

## Land4 Wave 3 · COPY FROM opening

| Shell and law | Disposition | Binding |
| --- | --- | --- |
| `copy-opening` · COPY file reserves before refusing footer disagreement | ADDED BINDING | A tight decoder budget refuses before a mismatched second footer block. The control moves footer agreement ahead of the grant. |
| `copy-opening` · COPY file layout consumes the same parsed message as preflight | ADDED BINDING | Footer inventory is checked against the parsed continuation and header. The control changes the block classification. |
| `copy-opening` · COPY completion opens the whole Arrow input before submitting any batch | ADDED BINDING | Structural and budget refusals occur before the page loop. The control bypasses whole-input opening. |
| `copy-opening` · serving refuses further writes in a failed COPY transaction | ADDED BINDING | The COPY error marks the explicit transaction failed before reporting ReadyForQuery. The control drops that transition. |

## Land4 Wave 3 · persisted-carrier freeze

| Shell and law | Disposition | Binding |
| --- | --- | --- |
| `persisted-carrier-freeze` · the frozen standalone Stage fixture proves time advances without a root change | ADDED BINDING | A timed singleton keeps the exact old and new roots and moves the ordered publication clock. The control expects the initial clock. |
| `persisted-carrier-freeze` · receipt freeze compares the stored bytes and checks redacted key occupancy | ADDED BINDING | The canonical redacted receipt preserves its key and has no fingerprint. The control drops the check for the original receipt. |

## Erase B E1 · database Create authority

| Binding | Disposition | Check |
| --- | --- | --- |
| `founder-database-create` · database Create crosses Control | ADDED BINDING | The admitted Admin request goes through the Control peer into the same lifecycle dispatcher as genesis and granted Create. The authenticated live member determines the database's pool. |
| `founder-database-create` · pool peers cannot dispatch Create | ADDED BINDING | The pool desk refuses local dispatch and the peer gate excludes Create from writer forwarding. |

## PC-D5 Wave 4 · census exclusion from index stage gates

| Binding | Disposition | Law and control |
| --- | --- | --- |
| `ordered-stage-time` · stage planning, invitation arming and replay | STRENGTHENED | The mandatory hook rejects Census timing in stage planning and derivation, invitation arming and legacy index-expiry replay. Source controls reintroduce a Census fold or transaction census field at these gates. The ordered deadline inputs and exclusive edge remain bound. |

## Land4 Wave 3 · retained trust admission

| Shell and law | Disposition | Binding |
| --- | --- | --- |
| `ordered-principal-revocations` · trust-only Beacon, database cell and original applying position | MOVED | The checked opener validates the Beacon and cell before the candidate folds the same typed observation above inclusive root coverage. |
| `retained-trust-predecessor` · exact earlier identities and physical covered admission | ADDED BINDING | Position-bound checking requires the eager batch and earlier revocation enrollment. Covered entries use the predecessor map. At the nominated through cut replay compares both the complete map and the original chain. |
| `retained-trust-predecessor` · final fold before promotion | ADDED BINDING | The caller owns a private candidate across residency and the last fold. A refusal drops the candidate and preserves the predecessor. |
| `retained-trust-predecessor` · protected active trim boundary | ADDED BINDING | A new trim send, including a retry, needs a protected published basis at the end of the segment. Reconciliation may observe earlier sends. |
| `cutover-before-open-replay`, `s3e-typed-refusals`, `shard-records` · base and admission refusals | MOVED | The admission and stream checks run before residency or any witness fold. |
| `frame-commitment`, `frame-extension`, `record-extension` · verified frame opening and refusal | MOVED | The log still verifies signed custody before releasing bytes to its caller. The ordered replay opening defers only the trust body to its predecessor-bound owner. Ordinary reads, fork opening and puncture retain full agreement and typed refusal. |
| `multi-replay` · bounded retained scan and newest nomination | MOVED | Root discovery follows the bounded keeper scan. The latest exact publication and any physical predecessor basis are checked before exposing a replayed prefix. |
| `suspension` · segment retirement respects the suspension limit | KEPT | The writer applies the same suspension read limit together with the protected replay basis bound. |

## Erase B E1 · checked founder opening and trust history

| Binding | Disposition | Check |
| --- | --- | --- |
| `founder-authority` · exact authenticated Create opening | ADDED BINDING | A Create opens its database's founder under the commissioning pool before the birth writer runs. A matching keeper head cannot backfill a missing declaration. |
| `founder-authority` · recorded anchor history | STRENGTHENED | A committed entry selects its recorded signing revision. A new anchor set extends the prior set's digest under Control's authority and commits by CAS. Old entries and exact decisions remain readable through the recorded history. |
| `founder-authority` · original decision predecessor | STRENGTHENED | Control records the actual predecessor revision on every keyed decision under the same CAS that commits the outcome. An accepted decision reopens only the signed bound and permitted revision. |

## Erase B E1 · selected binding label precedence

| Binding | Disposition | Check |
| --- | --- | --- |
| `unit-binding-retirement` · ordered writes | Opaque scope keys | The judge collects all closures before applying the batch and checks each put against those closures and the predecessor ledger. |
| `erased-units` · binding write authority is checked before observing the point | STRENGTHENED | The selected arm's label check precedes the call that can observe a binding point. The source control skips the label check while keeping the point read. |

## Erase B E4 · family erase seal

No shipped build runs what these rows bind, because `EraseActivation` always refuses.

| Binding | Disposition | Check |
| --- | --- | --- |
| `family-erase-seal` · joint activation | ADDED BINDING | A private token gates every seal entry and its production constructor refuses until final qualification. |
| `family-erase-seal` · one live head | ADDED BINDING | The quorum-selected header supplies the target and source checks, and source preparation is bound to the selected predecessor. |
| `family-erase-seal` · one source registration and seal decision | ADDED BINDING | The family witness decides the exact successor. A superseded preparation yields its original winner and grants no seal. |
| `family-erase-seal` · exact source group | ADDED BINDING | The operation commits the exact log, tenure, position range, effect, units and each issuance proof. Existing D1 and R97 laws remain bound in the current epoch. |
| `family-erase-seal` · exclusive append cutoff | STRENGTHENED | A fresh seal requires the ordered cutoff to exceed the fresh keeper lower bound and the same head's committed retirement floor. Source registration commits that exact cutoff with the group. |

## Erase B E1 · fixed expiry judgment

| Binding | Disposition | Check |
| --- | --- | --- |
| `dated-work-admission` · exact request | ADDED BINDING | The fresh judgment matches the authenticated expiry to the selected request identity and caps it at the immutable issuance window. |
| `dated-work-admission` · positive unit evidence | ADDED BINDING | Every selected unit opens a committed admission or a first mint at the exact own predecessor. A policy change can affect only first mints. |
| `dated-work-admission` · exclusive cutoff | ADDED BINDING | A fresh witnessed lower bound must precede the request and all applicable unit expiries. The batch records the original writer stamp and the first mint's fixed expiry. |

## Erase B E2 · witnessed Replica inventory

| Binding | Disposition | Check |
| --- | --- | --- |
| `recovery-certificate` · complete frozen shipment coverage | STRENGTHENED | The gated settlement entry takes the exact erase and authenticates its frozen inventory against the quorum-selected family state. Unknown inventory stays pending. |
| `recovery-certificate` · exact bucket evidence | STRENGTHENED | Each returned disposition must match its registered bucket and generations. A missing outage timestamp stays pending. |
| `recovery-certificate` · signed restorable floor | STRENGTHENED | Each live bucket opening checks the covered cut against the same signed floor before regional publication or restore reads. A later charged read reopens the floor before releasing bytes to the builder. |
| `recovery-certificate` · eligibility at publication | STRENGTHENED | The publisher reopens bucket eligibility after the exact partner readback before reporting coverage. The written Rust control expires the bucket or advances the signed floor during the readback. |
| `recovery-certificate` · certified image and issuer intervals | STRENGTHENED | Preparation and restore share one checked image opening. They bind the database, keeper position and time and require coverage for retirements starting at the certified revision. The independent database version can differ from the keeper position. Preparation checks eligibility and verifies both regional readbacks before signing. |

## Cell membership dispatch and caller deadline

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| A direct absence leaves an in-progress summary read available. | Rebound to the concurrent authority and page join and the caller's final publication check. | `membership.json` requires the join. The mutant consumes only direct coverage. A delayed positive summary still wins over an empty page. |
| A partial publication must cover every possible arrival window before releasing a first Create. | GONE BY DESIGN. The admitted dispatch evaluates its own key and eligibility. | The cold result may carry an independently verified point read. A sibling failure or stalled summary still leaves that positive available. The mutant waits for the summary before it can return a direct positive. |
| A redirect replaces the first element in a cached database rank. | GONE BY DESIGN. A redirect resolves the named writer for its own request. | The redirect regression checks that the published rank still names its original first target. |
| Selected writer identity and freshness precede every protected frame. | Preserved with the caller cutoff on both dial and exchange. | The membership and tenure-fences bindings still require the same certificate and after-TLS freshness checks. The Mover and handoff bindings still require the exact candidate. |
| Membership, peer retries, and forwarding share the caller deadline. | Strengthened to reject an attempt at equality and to allow a late waiter one fresh probe within its own deadline. | The mutants restore a private retry delay or remove the late waiter's replacement attempt. |
| A durable original decision takes precedence over another lifecycle dispatch. | Preserved on normal admission and strengthened for an elapsed exchange whose request may have been used. | Replay opens the same receipt and checks the fingerprint before returning its outcome. Existing receipt-watermark, expiry, adoption and source cleanup bindings retain their order. |

## Control retirement grant order

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| The forwarding node must be live and the retirement grant must still be valid before Control dispatches. | Preserved and strengthened to check the grant before querying membership and to recheck the grant before disclosing the membership result or dispatching. | The Cell receipt and membership shells follow the same chain, live-member and dispatch checks. The written two-world regression compares the full peer refusal before and after the forwarding advertisement is present. |

## Home writer relay and caller cutoff

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| The member TLS exchange checks the exact selected cell, pool, role, node and writer key. | MOVED to the shared sealed writer evidence and authenticated frame release. The last raw address-and-identity peer dispatch was removed. | The tenure-fence and membership shells bind both the exact identity comparison and its position before the exchange. The recovery transport fixture also exercises the adapter opening with a substituted member and publication expiry. |
| Idle requests use the original authenticated Home protocol, retry only peer I/O, and deliver an in-band refusal exactly. | Preserved with one caller cutoff across Home resolution, TLS and each Mark attempt. | The existing Mark-only and exact opening checks remain. The added mutant creates a fresh budget in Home lookup. The integration control also resolves an already held writer at its caller cutoff and expects Unknown. |
| Maintenance and scope jobs require the established claim and local serving seat. | Preserved. Forwarding authenticates the exact current writer before sending either existing private frame. | The wire and deciding receiver law remain bound. |

## PC-D37 private Cell handoff cut

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Mover authenticates the selected live successor before sending a frame. | Rebound to the pinned `SealHandoff` produced only after the source fence confirms. | `membership.json` still binds the selected writer and post-TLS freshness, and now checks the pinned frame and authenticated source key. |
| A handoff can fall through to an ordinary wake when the predecessor changes. | GONE BY DESIGN under PC-D37 §2 and the coordinator's zero-user retirement ruling. | The pinned action compares the original Hot revision and writer. The exact keeper seal cannot rebase across an annex edit. There is no unpinned request variant. |
| A voluntary move fence invalidates the segment lease before leaving the source. | Preserved and strengthened to return the checked revision only after verification of the confirmed fence. | `scoped-delivery.json` retains the pre-fence lease check. `membership.json` and the written mutations bind the source capture, sender key, receiver seal and keeper predecessor. |
| Resume validates the held grant and epoch, handoff checks ordered standing, and fence-register recovery checks the observed epoch. | Rebound to the moved seat implementation and the typed ordinary-seal call. | `standing.json`, `suspension.json` and `tenure-fences.json` keep those comparisons. |
| A cold loss birth passes its authenticated predecessor into seat acquisition. | The writer builds genesis from the empty loss or imported root. | `inherited-restore.json` follows the predecessor into the applied birth packet and through both seat writes to the standing. |

`boundary-basis` and `restore-chain` require the writer to archive genesis before settling the last restore and registering roots.
An archive failure must reach the startup error path that withdraws the writer.
This startup check alone cannot establish that a later trim retains birth evidence.

## PC-D37 segment due seating

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Fence or Orphan runs the selected segment's keeper operation. | Preserved. Only a verified certificate authorizes seating, and the same checked Hot revision is passed to the exact seal. | `membership.json` binds the predecessor checked before the fence, certificate verification and the exact recovery call. A missing current segment and a changed head remain retryable. |

## PC-D37 planned handoff source cutoff

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| The caller's deadline governs planned membership selection and the successor exchange. | Extended to admission at the source's database turn. | `membership.json` checks the same budget at selection, turn admission and frame dispatch. The written mutant bypasses the cutoff while waiting for the turn. |

## Fence lineage per actor and name

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| The enrollment directory lists only the authenticated namespace. | Strengthened: the listed namespace is the authenticated actor's lineage of the requested name, derived in one `BoundHeads::fence_namespace`. | `tenure-fences.json` binds the derivation from `submit_principal` and the listing through it. Mutants replace the actor with a constant or bypass the derivation. |
| The admitted operator passes the same deadline into the rebuild. | Preserved; the rebuild now names an actor and a lineage name and derives the one lineage it rebuilds. | `tenure-fences.json` keeps the operator check and deadline mutants and adds a mutant that rebuilds the bare actor namespace. |
| (new) An ordinary swap, Home fence admission, an operator override and both submit decoders act only in the authenticated actor's named lineage. | Added. | `tenure-fences.json` binds the swap route, `submit.fence_namespace(*principal)` before the register read, the operator derivation, the lineage hash inputs and name bounds, and the native and canonical lineage-with-write checks. Each has a written mutant. |

## Gate debt 2: time-only erase retirement

The selftest controls follow `822db90f21` (retire settled tombstones by witnessed time) and the shell alignment in `a04d9dc2d8`.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `erase-retirement-refused-until-safe`: enabled retirement refuses until the readiness check passes, and startup, domain assembly and database open each call it. | GONE BY DESIGN. The readiness check was a constant `true` and was removed with its three callers. | `EnabledRetirement::authorize` is the sole authority gate, and it refuses while a condition in `OPEN_CONDITIONS` is open. Mutants take the list as empty or give the authority whatever it holds. |
| `retirement-gate`: authorize checks readiness before the producer. | MOVED to the refusal while a condition in `OPEN_CONDITIONS` is open. The check that the configuration declares `typed.unit-binding-adoption` left with the unit proposals in `1792720c18`. The authority rests on the question for closed units too: `erase_ledger::closes_one` refuses a unit that has to be looked up, nothing else judges the three answers, and a new caller that asks memory alone is refused until it was read. | Mutants disable the refusal, take the open answer for closed or for open, or ask past `closes_one`. The `retire_through` signature mutant is anchored on its archive parameter so it cannot match `retire_bulk_through`. |
| Only a position strictly below the signed family floor can retire. | GONE BY DESIGN. Ordinary retirement no longer consults history roots; the published floor is `through + 1`. | `erase-retirement.json` binds the strictly monotonic frontier and the checked floor. Mutants weaken the frontier comparison, skip the elapsed check or drop the `+ 1`. |
| The signed floor covers recursive forks and applies the least checked published floor. | GONE BY DESIGN with the signed lineage floor. | Time-only retirement instead requires each resolved ancestor's own retirement record before advancing. The mutant skips that check. |
| `shared-reach`: a placed lineage member cannot supply an aligned signed floor. | GONE BY DESIGN. `SignedLineageFloor` no longer exists. | No control remains. |
| Retirement needs both elapsed windows against the witnessed lower bound. | Strengthened. The law now also binds the in-flight deadline comparison and both callers' use of the witnessed lower bound, which the narrowed regex had lost. | Mutants drop the decision window, relax the strict witness or in-flight comparison, or pass the upper bound from either caller. |
| Exact unit retirement | Bulk entries removed. lazy-mask-per-unit binds the ordered set commitment and moved ancestor check. | Drop a digest or skip the mask. |
| Exact review precedes hosted archive publication. | Strengthened at `ErasureRecords::archive_settled` and `NodeDueExecutor::fire_after_erase`. | Mutants omit the arm, admit an unsettled receipt, clear the live invitation or skip frame review. |
| `unit-binding-retirement` AD1: existing retirement heads activate the horizon when configuration is absent. | MOVED to the admission frontier's windows. | The mutant ignores a head when no configuration is present. |

## Gate debt 2: erase settlement in `rtdb-erasure`

The selftest controls follow `d6c90114bc`, which moved purge settlement, retired-erase lookup and erase-state assembly from `rtdb-database`'s adapter into `rtdb_erasure::settlement` behind `ErasureRecords`.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `scoped-erase`: a landed purge receipt and the adapter's Purged answer read the same settlement. | MOVED to `ErasureRecords::purge_landed` and `ErasureRecords::state`. | Mutants answer landed unconditionally, read Pending as landed, or bypass the settlement. |
| `placed-erase-receipt`: the receipt returns the bound from its ledger entry, including the committed lookup and the unknown-erasure refusal. | Split. The bound stays on `state`; the lookup and refusal MOVED to the existing law "an erase status with no committed ledger entry finds no erase". | Mutants shift the looked-up position or the refusal code, and drop the erase site's masking marks from `ErasureRecords::new`. The forbidden legal-deadline recomputation is planted beside the entry-time cut. |
| A later erase counts toward a receipt only once its entry is committed; hosted status uses the configured marks; the family mask does not wait for member purge. | MOVED to `ErasureRecords::committed` and `family_receipt`. | Existing mutants re-pointed to the `self.` receivers. |
| `purge-receipt`: an originating erase by unit settles only through its family window; an unsettled staging claim is refused distinctly. | MOVED with the settlement, whose refusal now uses `crate::errors`. | Existing mutants re-pointed. |
| `purge-receipt`: a receipt never reads a wake or a peer reply. | Strengthened. The forbid now also covers `erasure/src/settlement.rs`, where the receipt reads moved. | The family-resolution read is planted in `family_receipt`. |
| `erased-units`: the family receipt includes each settled position's evidence and counts each log once; a family member's ledger read closes every named unit. | MOVED to `MemberPurge::read(self, …)`, `ErasureRecords`' store fields and `ledger.masks`. | Existing mutants re-pointed. |
| `shard-routers`: purge status checks the original issuer for router retirements. | MOVED to `ErasureRecords::retired_routers`. | The mutant substitutes a zero issuer. |

## Gate debt 2: typed unit sets, planned marks and erasure custody

The selftest controls follow `8e2a8127ad` (typed published unit sets and index backfills), `c1f3db7218`, `b66b1d223d` and the fork-cut refusal's move to `rtdb_fold_persisted::errors`.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `erasure-removal` K11: a unit set is written with its file, never added to a live file by a derived publication. | MOVED. A derived file must now be intrinsic entity-history for one trie, so a unit set can no longer appear as a derived artefact. | Mutants disable or invert the derived-file kind check. |
| `erasure-removal` K11: a flushed and a compaction descriptor name their unit set. | MOVED to the typed `unit_set` and `unit_count` fields. | Mutants drop the unit set or its count from either descriptor. |
| `erasure-removal`: compaction opens sealed inputs as recorded by the catalog. | Strengthened. The law now binds both the current-thread `PrimaryData::stored` path added by `b66b1d223d` and the `cached` path. | One mutant per path substitutes an unrecorded expected object. |
| `page-successors`: missing marks count as old. | MOVED to `planned_before`, where a missing mark leaves no newest entry. | The mutant counts a missing mark as new. |
| `segment-unit-filter`: a merge re-admits the giver's live file with its whole descriptor. | Strengthened. The law had matched any of three `admit` calls; it now binds the giver's re-admission and the whole-file insert inside `Leaves::admit`. | Mutants replace or drop the inserted file, or re-admit a default file. |
| `terminal-disposal`: erasure rewrites against the ledger deadline; fork admission leaves the hold's deadline untouched. | MOVED to the checkpointing `match` on `swap.rebuild` and to the `rtdb_fold_persisted` cut-retired refusal. | Existing mutants re-pointed. |

## Gate debt 2: typed Arrow put path

The selftest controls follow `88f89b8483` (stage and project typed rows directly through Arrow), which added a second put path to `tx/src/transact/candidate.rs`. Its `typed_puts` field of the record body is gone: the author and a replay encode a put with one function, `document` in `tx-derive/src/typed/cells.rs`, from the cells of the record.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `erased-units`: every row a decision puts is checked against the units closed at its head before it is written. | Strengthened. The law bound only the judged put path; it now also binds the staged Arrow put path. | Mutants drop or discard the check on either path. |
| `held-copy-subject-erase`: an ordinary write checks every unit it lands, including the units of a held row. | Strengthened to require the check on both put paths. | Mutants filter or empty the units on the judged path and empty them on the staged path. The no-exemption forbid is planted on the judged path. |
| `authz-ordered-admission`: the ordered stage and the replay stage each stage the record through one function. | MOVED to the record body that both stages build. | One mutant per stage. |

## Gate debt 2: index, due runner and retired page controls

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `derived-read-footprint`: count contributors bind their places and immutable originating versions with both signs. | MOVED to the single canonical `entry.version.to_bytes()` digest input. | Mutants hash a default version or drop it. |
| `derived-read-footprint`: membership nets signed coverage inside its fixed valid window. | MOVED to the signed summary's native width product. | The mutant nets the unsigned summary. |
| `s3e-typed-refusals`: a top page refuses the retired anchor-table reference. | MOVED to `super::extension::retired_layout`. | The mutant decodes the reference without refusing. |

## Gate debt 2: log head writes

The selftest controls follow `9e723ac61e` (gate conditional head writes on the bytes they swap) and `8ad3020982` (route annex changes through one update and refuse unencodable heads).

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `restorable-floor`, `inherited-restore`, `terminal-successor`: annex-only and moved-head encodings keep the cut epoch, birth slot, cut and last seal. | MOVED to the fallible `encode_with_birth(…)?`. | Existing mutants re-pointed. |
| `tenure-fences` R84 G3: marking a ledger stamp compares the observed head version. | MOVED to `open_annex(observed.head)`, whose annex names its head. | The mutant opens the annex of another head. |

## Gate debt 2: bounded key custody leases

The selftest controls follow `ab850df181` (bound key custody leases across nodes).

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `keyring-lease`: a fresh lease starts before the key home read and rejects expiry. | Split. The start-before-read order is in `UnitKeyrings::range_lease`, and the expiry refusal MOVED into the lease slot's `store`. | The new law "a lease slot refuses to store a lease that has already expired" binds `leases.rs`. Mutants reorder the deadline after the read, relax `>=` or disable the refusal. |
| `keyring-lease`: a fresh assignment starts its lease before reading the same ring. | MOVED into the two-attempt loop. | Mutants serve a cached lease, reorder the deadline after the read or drop the post-read deadline check. |
| `frame-commitment`: record puncture updates the home before evicting its lease. | MOVED. Puncture now clears the held slot under its lock before updating the home. | The mutant skips the slot clear. |

## Gate debt 2: index crate split and verb refusal status

The selftest controls follow `19f593963f`, which split out `rtdb-index-witness` and `rtdb-text-epochs`, and `8fce8f38ca`, which added verb-derived refusal effects.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `derived-read-footprint`: membership interval and whole-commit total comparisons. | MOVED to `rtdb-index-witness`, which now reaches `rtdb_index::{derive,total}` across the crate boundary. | Existing mutants re-pointed. |
| `partials-sum` R57: a head's text share is the exact sum of its partials. | MOVED to `rtdb_text_epochs::epochs::sum_partials`. | Existing mutants re-pointed. |
| `typed-busy`: adapter local anomaly status uses the shared typed renderer. | Strengthened. The law now also binds `status_from_verb_anomaly`, which `8fce8f38ca` added beside `status_from_anomaly`. | One mutant per function substitutes a connection overload. |

## Gate debt 2: writer submit probe

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `unit-binding-retirement` AD2: Submit propagates a failed probe without retrying the decision. | MOVED to the `let`-chain over `after_refusal` in the reshaped writer loop. | The mutant turns a failed probe into a retry. |

## Logkeeper 0.23.0 repin (`83970bd3`)

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Trim moves each original commitment into the trimmed history before it advances the base. | Rebound to the windowed keeper history. | `logkeeper-frame-commitment.json` binds `history.push_commit(record.plain_commit)` for every position below the new base, then the base chain and base. The mutant pushes a zero commitment. |
| Trimmed and held commitments resolve at their original positions. | Rebound to `batch_commits`. | The trimmed page indexes from the genesis base and held records answer their own commitment. The mutant indexes from the current base. |
| Dropping replaces the live segment with its tombstone. | Rebound to `Tombstone::of(live)`. | The tombstone keeps the genesis bounds, scope and writer key (store version 7). |
| Seal reads carry the envelope, other reads carry the bound input, and the seal CAS and its readback carry the original envelope. | Rebound from `Objects` to Logkeeper's `HeadRegister` field. | `logkeeper-restorable-floor.json` and `logkeeper-unborn-retirement.json` bind `self.register`; the existing mutants are unchanged. |
| The segment key write is create only. | Rebound to the generation-bound segment key envelope. | `logkeeper-seat-roll.json` binds `seg_aad(pool, Some(generation), ..)` and `seg_payload(pool, generation, ..)` before the create-only commit. It already failed at `ad94dcf1`. |
| RTDB's head judge is reached by every head read and seal of a client. | Strengthened. | `ScopedHeadRegisters` implements `HeadRegister` and no longer `Objects`, so no client can address it as a plain store; plain stores reach Logkeeper only through the blanket `HeadRegister` defaults, which refuse register inputs and move controls. |

## PC-D37 awake recovery over a certified quorum fence

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| The awake timer fences another node's writer only on its settled exact absence and retries an unresolved one. | Preserved and rebound to `AwakeAct::Wake`. | `tenure-fences.json`; the Unknown mutant now returns a reevaluating wake. |
| The awake timer redirects to a live writer and answers Done without a fence. | GONE BY DESIGN. A live member's writer is recovered only over a certified quorum fence of its own segment, and an unknown round leaves the due to retry instead of answering Done. | `tenure-fences.json` binds the Live branch to `DatabaseLog::quorum_fence` and `certified_predecessor`. Mutants: an unknown round recovering, a certificate for any segment, a foreign certificate settling as `Ok(None)`, and the Live branch reevaluating. |
| A certified recovery seats only the exact Hot revision it confirmed. | Added. | Binds `self.acts.handoff(certified.database, certified.predecessor)` with `HeadMoved` retried. The mutant wakes ordinarily. |
| A quorum fence is certified only when its certificate verifies again where it is read, and an unknown round stays unknown. | Added. | Binds `QuorumFence::verify` against the segment under the log's verifier, the database and writer-binding check, and `Unknown` mapping to `QuorumFenced::Unknown`. Mutants: skipping verification, certifying an unknown round, and dropping the database check. |

## PC-D37 awake live redirect before the quorum fence

The `tenure-fences` rules bind the exact membership read to `awake_standing` and the resulting action to `awake_basis`.
The `w9_cilq_steps` area and the in-place cell manifest require `executor_step::awake_dispatch` and challenge all three cases.

| Writer at the exact read | Contract | Shell binding |
| --- | --- | --- |
| Live | Ask the writer without a quorum round. | The writer is asked to settle the hold lease. A redirected wake returns `NotYet`. |
| Settled absent | Wake with the original absence evidence. | Trace the nomination and pass that evidence to `WakeBasis::Absent`. |
| Unresolved | Request a quorum fence. | Only a certificate for the bound segment permits recovery over the exact predecessor. An unknown round leaves the due to retry. |

## Redundant shell retirement

Five shells whose every law another live shell already bound are deleted.
A law counts as redundant only when the surviving shell holds the same expression over the same paths, so each binding below keeps its full strength.
The audit compared every `require` and `forbid` expression with its globbed paths across all shells; laws that differ only in their wording but share one expression and one path set were treated as one law.
Each retired shell's inventory row is marked `retired`.

| Retired shell · law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `own-wake` · COPIED_FRAME_AMBIGUOUS is declared `rtdb.shard/copied-frame-ambiguous` with kind `Kind::Incorrect(IncorrectKind::Invalid)` | MOVED. The wake laws that named this shell were already retired, and this declaration law was its only remaining law. | `copied-tail.json` binds the same law in `tx/src/errors.rs`. Its `OWNER_CODES` row in `shell_tests/owner_codes.py` keeps the kind and renamed-code mutants; the duplicate `own-wake` row is removed. |
| `terminal-retention` · held disposal defers before releasing or retiring roots | MOVED. | `terminal-disposal.json`, same law name, `erasure/src/passes/collection.rs`. |
| `terminal-retention` · direct disposal checks retention before authorization | MOVED. | `terminal-disposal.json`, same law name, `erasure/src/passes/collector.rs`. |
| `terminal-retention` · each floor CAS attempt refuses a raise against an ended head | MOVED. | `terminal-disposal.json`, same law name, `log/src/restorable_floor.rs`. |
| `terminal-retention` · an erase timer runs the erase pass regardless of lifecycle | MOVED. | `terminal-disposal.json`, same law name, `cell/src/due_runner/node_executor.rs`. |
| `terminal-retention` · a sweep on a terminal decision still runs collection for custody destroys | RESTATED. | `terminal-disposal.json`: "a collect timer runs the collection pass regardless of lifecycle", `cell/src/maintenance/executor.rs`. The sweep timer that the old law read was never armed and is gone. |
| `terminal-retention` · the predicate job completes from the exact retained terminal root | MOVED. | `terminal-disposal.json`, same law name, `cell/src/databases.rs`. |
| `terminal-retention` · settlement measures the hold on the keepers and publishes its expiry with the decision | MOVED. | `terminal-disposal.json`, same law name, `cell/src/lifecycle/acts/terminal.rs`. |
| `terminal-retention` · the serving tier caps a hold before ordering the end | MOVED. | `terminal-disposal.json`, same law name, `cell/src/lifecycle/desk/admission.rs`. |
| `terminal-retention` · only a witnessed lower bound reaching the deadline releases disposal | MOVED. | `terminal-disposal.json`, same law name, `reclaim/src/kernel_step.rs`. |
| `terminal-retention` · DISPOSAL_RETAINED is declared `rtdb.multi/disposal-retained` with kind `Kind::Busy(BusyKind::Busy)` | MOVED. | `terminal-disposal.json`, same law name, `erasure/src/errors.rs`, with its `OWNER_CODES` row; the duplicate `terminal-retention` row is removed. `test_terminal_retention_does_not_allow_disposal_or_folding_or_skip_an_erase` already ran every mutant against both shells and now runs them against `terminal-disposal` alone. |
| `cutover-before-open-replay` · The base first open checks tail schema admission before interpreting or folding the frame (S3-R9 R18) | MOVED. | `s3e-typed-refusals.json` binds the same expression in `tx/src/replay.rs` as "An unreadable tail admission refuses before the entry advances the replay". Its mutant in `test_s3e_refuses_retired_artifacts_before_interpreting_them` discards `require_reads`. |
| `edep-merge-final-register` · PO-1 unenrolled owner checkpoints omit the register | MOVED. | `edep-xact-share.json` binds the same expression in `fold-persisted/src/history.rs` as "PO-1 an unstamped checkpoint omits the cover register". `test_r123_xact_share_mutants` carries the identical empty-register mutant, so the duplicate `test_r123_ordinary_handoff_mutants` is removed. |
| `sql-stage-shares` · an explicit SQL preparation checks its lease and installs stage metadata | MOVED. | `section-coverage.json`, same law name, `tx/src/transact/candidate.rs`. |
| `sql-stage-shares` · SQL activation checks complete coverage and a matching lease on populated generations | MOVED. | `section-coverage.json`, same law name, `tx/src/transact/decide/sql_indexes.rs`. `test_sql_activation_uses_guarded_coverage_and_preparation` now targets `section-coverage`, with unchanged mutants. |
| `sql-stage-shares` · SQL activation matches the exact staged definition at the deciding time | MOVED. | `section-coverage.json`, same law name, `tx/src/transact/decide/sql_indexes.rs`. |
| `sql-stage-shares` · covered placed SQL declarations activate through the same decision as home (wave 46 I5/I9) | MOVED. This forbid was the shell's only law with no copy elsewhere. | Added unchanged to the `sql_indexes.rs` check of `section-coverage.json`. The `placed_activation` mutant in `test_sql_activation_uses_guarded_coverage_and_preparation` now targets `section-coverage`. |
| `sql-stage-shares` · a refused record carries no metadata, and write effects only beside its typed frame | MOVED. | `section-coverage.json`, same law name, `tx/src/transact/state.rs`. |
| `sql-stage-shares` · the shared activation rule checks coverage and the dialect's preparation requirement | The preparation API was retired. | `section_activation` checks `SectionCoverage::complete` in `index/src/lifecycle.rs`. The `section-coverage` shell checks that router activation passes the observed coverage to `router_rules::activated`. |

`edep-mask-hit` binds the same expression as the `read-reply-edep` law "R103 owner archives emit the observed maximum even when it is zero", but it is kept because `PROOF-TASKS.md` maps PO-1 to it by name.
The 57 other laws that another shell's identical expression over the same or fewer paths already implies sit inside shells that keep laws of their own, so they stay where their owning feature reads them.

## Fence lineages keyed by the stable actor (`fix(fence)`, lane fence-actor)

Every rebound law keeps its strength; the old expressions named the grant-scoped receipt principal as the fence actor, which the fix removes.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `tenure-fences` · an ordinary lineage swap acts only in the authenticated actor's named lineage | STRENGTHENED. | The derivation now takes `NodeHeads::fence_actor` (the stable actor) instead of `submit_principal`. The existing zero-namespace mutant and a mutant that rekeys the lineage by `submit_principal` are both killed. |
| `tenure-fences` · the enrollment directory lists only the authenticated namespace | STRENGTHENED. | Same derivation as the swap; the zero-actor and zero-namespace mutants are killed. |
| `tenure-fences` · home admits fence writes only in the authenticated principal's named lineage | STRENGTHENED. | Binds `request.fence_namespace()`, the bound actor's lineage; the bare-principal namespace mutant is killed. |
| `tenure-fences` · a lineage namespace binds both the actor and the lineage name | REBOUND. | `of_lineage` takes a typed `FenceActor`; dropping either the actor or the name update is killed. |
| `tenure-fences` · an operator override names one actor's one lineage | REBOUND. | The operator-named digest is typed as `FenceActor`; the bare-namespace mutant is killed. |
| `tenure-fences` · a canonical request carries a fence submit's lineage name with its fence writes | STRENGTHENED. | The decoded prefix restores the actor with the name; the dropped write/name check is killed. |
| `authz-receipt-f2` · actor digest purposes have distinct domain prefixes | STRENGTHENED. | Adds the `rtdb.fence/actor/v1` purpose to the enumerated domains. |
| `adapter-judge-step` · submit refusal work is bound to the admitted erasure snapshot | REBOUND. | `submit_bound` takes the session's fence actor; the law and its mutants are otherwise unchanged. |
| `suspension` · typed erases carry the serving scope into ordered admission; the wake and the writer classify erasure from the same decoded first frame | REBOUND. | Same, for the added `fence_actor` argument. |
| `adapter-erase` · the actor orders typed submits, erases included, in its write queue | REBOUND. | The builder chain gains `.with_fence_actor(options.fence_actor.take())`; the existing mutants are unchanged. |

New shell `fence-actor.json` binds the one derivation (`Principal::fence_actor`), its cell qualification (`NodeHeads::fence_actor`), the submit session and refusal, the writer binding, the canonical carriage and the judgment and replay reads, plus a forbid on any receipt-principal key in the fence paths.
`test_fence_actor_mutants` kills a mutant for each.

## One shared fence actor derivation (`tidy(fence)`, lane fence-actor)

The fence-purpose digest moves into the former auth helper `fence_actor_digest`, which `Principal::fence_actor` calls with its own stable actor, so a later operator read can share it.
The forced swap's actor parse moves into `protocol::fences::operator_actor`.
Every rebound law keeps its strength.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `fence-actor` · the fence actor is the fence-purpose digest of the proved stable selector in the realm | REBOUND. | Binds the body of `fence_actor_digest` (the typed no-stable-actor refusal and the `FenceActor` purpose); a mutant that digests under `ReceiptOwner` is killed. |
| (new) `fence-actor` · a principal's fence actor is the shared digest of its own stable actor | ADDED. | `Principal::fence_actor` is exactly `fence_actor_digest(self.stable_actor(realm))`; the receipt-namespace mutant is killed. |
| (new) `fence-actor` · only the shared derivation computes a fence actor digest | ADDED. | Forbids `Purpose::FenceActor` in every crate source outside `auth/src/lib.rs` and `trust/src/actor.rs`; an inline digest in `NodeHeads::fence_actor` is killed. |
| `tenure-fences` · an operator override names one actor's one lineage | STRENGTHENED. | Binds `operator_actor` (force check and the 32-byte digest typed as `FenceActor`) and the namespace over it; the bare-namespace mutant and a dropped force check are killed. |
| `fence-actor` · no fence lineage is keyed by a receipt principal or grant-scoped namespace | UNCHANGED. | The operator-namespace forbid mutant follows the new `operator_actor(request)?` text. |

## Configured policy revision (authz root item 3)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-authority-cut` · a cell node decides no configured read, write or revalidation at a drifted policy | **ADDED** | `authorize_scoped`, `authorize_control` and `revalidate` each require the node's configured policy position. Removing any one of the three checks fails. |
| `authz-authority-cut` · a configured write Permit records its grant id at the recorded policy position | **ADDED** | The provenance takes the recorded position and the grant id of the entry that decides the written database. Substituting the `*` entry fails. |
| `authz-authority-cut` · a configured position is the revision that recorded the node's own digest | **ADDED** | Dropping the digest comparison, so any recorded revision admits, fails. |
| `authz-authority-cut` · Control records the configured policy after the assignment-root genesis | **ADDED** | Removing the recording fails. |
| `authz-authority-cut` · a configured session write records its configured provenance | **ADDED** | Recording none for a configured Permit fails. |
| `authz-authority-cut` · Control opens the authority epoch before its first grant root | **REBOUND** | The epoch result is now bound to `active`, which gates the policy recording. The LegacyClosed substitution remains the mutation. |
| `authz-erasure` · native ordering rechecks erasure and other writes on the bound attachment | **REBOUND** | `write_provenance` now also names the database, whose configured grant id it records. The existing mutation remains applicable. |
| `drop-deadline` · the control process's desk takes the deployment's stated legal erasure bound (K11) | **REBOUND** | The destructured sections now also carry `configured_access`. The default-bound substitution remains the mutation. |
| `funded-clock-range` · each session attempt guards its resolved operations with its claim | **REBOUND** | Each attempt's request now also carries the submit Permit's provenance; the law binds that call too. The existing mutations remain applicable. |
| `submit-reader-scope` · typed Submit takes the rights of its effects and the row visibility of its caller to the writer | **REBOUND** | The rights that the effects need and the row visibility of the session remain bound. |

## Terminal revocations in the grant-root snapshot (authz root item 6)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-authority-cut` · the grant-root set carries accepted terminal revocations without removing or replacing a row | **ADDED** | The successor folds the carried rows before the accepted snapshot. Dropping the carried rows fails. |
| `authz-authority-cut` · a data host reads terminal revocations from its grant-root observation | **ADDED** | Reading none of the carried rows fails. |
| `authz-authority-cut` · Control start carries its accepted terminal revocations | **ADDED** | Removing the start-time catch-up fails. |
| `authz-authority-cut` · a carry of revocations that lost to another publication is repeated over the set that won | **ADDED** | Stopping at the first lost publication fails. |
| `authz-authority-cut` · Control carries what the published grant roots lack at a steady pace | **ADDED** | Not starting the job fails. |
| `authz-authority-cut` · a carry of revocations that keeps failing reaches an operator | **ADDED** | Forgetting the failures fails. |

## Stable fence actor digest reads (`feat(fence)`, lane fence-actor)

New laws only; no prior law changes.

| Law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `fence-actor` · an operator-named actor is a valid member of the operator's own realm | ADDED. | `named_stable_actor` is `from_member(realm, selector.member_in(realm)?)`; accepting the selector as written is killed. |
| `fence-actor` · a bound principal's reported fence actor is the node's derivation for that principal | ADDED. | `BoundHeads::fence_actor` delegates to `NodeHeads::fence_actor`; a constant actor is killed. |
| `fence-actor` · the operator fence actor read resolves a named identity in the control plane's own cell through the shared derivation | ADDED. | Realm from the plane's cell and `fence_actor_digest(named_stable_actor(..))`; a hard-coded realm and an unchecked selector are killed. |
| `fence-actor` · swap and enrollment replies report the authenticated actor that keys their lineage | ADDED. | Replies take the actor from `heads.fence_actor()`; a namespace-as-actor and a zero actor are killed. |
| `fence-actor` · the caller's fence actor read reports its own authenticated actor | ADDED. | `Data.ReadFenceActor` reads `self.heads(..)?.fence_actor()`; a refusal-only body is killed. |
| `fence-actor` · the caller's fence actor read names nothing | ADDED. | `ReadFenceActorRequest` stays empty; a request field is killed. |
| `fence-actor` · the data listener never builds a fence actor from request bytes | ADDED (forbid). | `FenceActor::new(` with a non-literal argument in `data/service/fences.rs`; an actor parsed from the request is killed. |

`test_fence_actor_read_mutants` carries every mutant.

## Gate debt 3: cell crate split and register boundaries

The selftest controls follow `4534a75bb7` (records, membership and due move into `rtdb-cell-records`, `rtdb-cell-membership` and `rtdb-cell`), `065c92ab38` (register and timer orchestration split), `e407df6769` (typed row seeks from event pages) and `f9cece9350` (conflicting progress writes propagate).
Every failure was a stale control; no law was loosened and none was a code regression.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Cell refusal codes, record constants, `RestoredCut`, `DropOrigin`, `seal_history` and `pool_name::data_pool` named through `crate::` (`pool-due-move`, `route-journal`, `restore-receipt-coordinates`, `lifecycle-receipts`, `tenure-fences`, `drop-deadline`, `restore-scales`, `disposal-tombstone`, `inherited-restore`, `terminal-split`, `terminal-successor`, `s3e-typed-refusals`, `suspension`, `authz-receipt-birth`). | MOVED to `rtdb_cell_registers::`. | Existing mutants re-pointed. |
| `crate::wall_millis` in due ranking, member admission, named-writer settlement, idle-owner opening and founder installation. | MOVED to `rtdb_cell_registers::timing::wall_millis`. | Existing mutants re-pointed. |
| `terminal-principal-revocations`: one deadline covers both scans. | MOVED to `crate::timing::ACT_TIMEOUT` inside `rtdb-cell-records`. | Existing mutant re-pointed. |
| `n1-idle-floor`: the shared listener writes the typed opening result. | MOVED to `rtdb_cell_membership::peer_protocol::write_frame`. | Existing mutant re-pointed. |
| `route-journal`: the pool rendezvous winner fences the previous appender. | MOVED to `self.authority.owns(pool)` in `cell-registers/src/records/routes/appender.rs`. | The mutant skips the ownership check. |
| `drop-deadline`: control checks the retained drop record before cleanup. | MOVED to the `self.0.control_records()` receiver. | Existing mutant re-pointed. |
| `row-expiry`: an unchanged guard's expiring inputs are live at its basis. | MOVED to the event-page filter `.filter(\|event\| !event_after(event, basis))`. | The mutant filters by `live_at` instead. |
| `placed-erase-receipt`: an erase-job progress fact is create only under its value digest and preserves a racing winner. | REBOUND by `f9cece9350`, which propagates `ConflictingObject` instead of swallowing it. An identical racing winner still succeeds, because the unit store compares the opened plaintext of an occupied unit; only divergent content at a digest-named key now refuses. | Mutants discard the write's result, restore the swallowing `match`, or write under another digest. |

## One stable-actor derivation at the adapter (`refactor(adapter)`, lane gate-debt3)

Database administration and pool lifecycle binding now call `rtdb_auth::Principal::stable_actor(realm)` (`7dc55e9ad1`) instead of deriving the selector inline from `tenant_member()`.
The behaviour is unchanged: `stable_actor` is exactly `TenantSelector::from_member(realm, self.tenant_member()?)`, and both call sites keep their refusal.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `authz-admin-work-classes` · Admin checks the exact proved actor and erasure before dispatch | REBOUND, STRENGTHENED. | Binds `principal.stable_actor(&realm).ok_or_else(deny)?` immediately followed by `authority.authorize(&actor, …)`. Mutants restore the inline derivation or name another realm. |
| `authz-deny-by-default` · database creation carries the receipt owner and the authenticated tenant member | REBOUND. | Binds the same call. Mutants restore the inline derivation or name another realm. |
| `authz-deny-by-default` · Cell lifecycle derives the creator from the same proved tenant member used by reads | REBOUND. | Binds `principal.stable_actor(capability.cell())?`. Mutants derive from a local user, restore the inline derivation, or name another cell. |

## Explicit Erase/Export ceilings (authz root item 5)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-erasure` · the assignment root admits only Erase and Export beyond its ceiling, as birth-gated rights | **ADDED** | Widening the birth-gated set, or extending any root's ceiling, fails. |
| `authz-erasure` · a birth-gated right applies only where the exact birth names the chain's stable key | **ADDED** | Releasing a gated Erase regardless of the birth's extension fails. |
| `authz-erasure` · rights named without a birth never include a birth-gated right | **ADDED** | Substituting the held rights fails. |
| `authz-erasure` · database authorization takes the exact birth's explicit ceilings | **ADDED** | Authorizing on the held rights fails. |
| `authz-erasure` · Control admits only extensions naming members of the final audience | **ADDED** | Removing the membership check fails. |
| `authz-copy-export-authority` · Export uses exact birth admission and both full-read rights | **REBOUND** | The authorization also takes the source birth's ceilings; the birth-key substitution remains the mutation. |
| `authz-copy-publication` · first attachment requires explicit Export before resolving a fresh source; Control verifies the source route and signed chain before admitting Export; the exact published Copy stores the evidence in the same disposition as its audience | **REBOUND** | The pre-check reads the held rights (Control decides the gated Export at the source birth), Control passes the source binding's ceilings, and the publication record carries its ceilings. Existing mutations remain applicable. |
| `authz-deny-by-default` · nine laws over the chain root parent, exact replicas, birth lookup, create, genesis, placement, retry identity, Data binding and database admission | **REBOUND** | Each binds the same check with the ceilings now threaded beside the audience or birth; every existing mutation remains applicable. |
| `authz-signed-pools`, `owner-feed-routed`, `scoped-feed-frontier` · owner feed admission | **REBOUND** | A Read is never birth-gated, so the owner feed passes no extension; the pool and database substitutions remain the mutations. |
| `exact-replica-admission`, `place-census`, `submit-reader-scope`, `founder-authority`, `threshold-root` | **REBOUND** | Each now names the attachment's or birth's ceilings (or the admin create's extensions); the existing mutations remain applicable. |

## Live original-slot selection for name-only Native keys (authz root item 5)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-receipt-birth` · a name-only Native Transact binds its key to the named birth before the writer admits it | **ADDED** | Discarding the resolved origin before the writer transaction fails. |
| `authz-receipt-birth` · a name-only TxStatus resolves its key's original birth before reading a receipt | **ADDED** | Answering a fixed unbound origin fails. |
| `authz-receipt-birth` · a key bound to another birth of the name is indeterminate, never fresh work | **ADDED** | Admitting a rebound origin fails. |
| `authz-receipt-birth` · a pool node binds the exact Control birth of the named database for its principal's stable actor | **ADDED** | Comparing against the proposed birth instead of Control's winner fails. |
| `authz-receipt-birth` · a binding at another database or birth key is rebound | **ADDED** | Dropping the database comparison fails. |
| `authz-receipt-birth` · every placed pool node resolves Native keys through Control's bindings | **ADDED** | Presence of the port at the only production placement; omitting it fails. |
| `authz-receipt-birth` · existing birth beats the proposed birth and CAS conflict reads the winner | **REBOUND** | The first-claim check compares the birth key in its at-birth form, so a database created without a feed key can be bound; comparing the raw stored key is the new mutation, and the existing mutations remain applicable. |
| `view-cache` · rtdb.v1 passes transactions and receipt reads through session admission; an anchored receipt read decodes its anchor, then is admitted, then reads through the admitted session | **REBOUND** | Both now also require the key's original-birth resolution between admission and the receipt read; the existing mutations remain applicable. |

## One access-policy input and distinct refusal identities (policy-codes, Bijection repin-31 items 2 and 3)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `fence-actor` · a fence-writing submit without a stable actor is refused before ordering | **REBOUND** | Binds `Reason::NoStableActor(proto::Empty {})`; deleting the arm and restoring the generic `Reason::Unauthorized` are both killed. |
| (new) `policy-codes` · a drifted configured policy is refused with its own definite identity, never unavailable grant roots | **ADDED** | Restoring `GRANT_ROOTS` for a differing recorded revision is killed. |
| (new) `policy-codes` · configuration drift is a definite forbidden leaf | **ADDED** | Declaring the code unavailable is killed. |
| (new) `policy-codes` · the stable-actor refusal is its own forbidden leaf | **ADDED** | Declaring it `PermissionDenied` is killed. |
| (new) `policy-codes` · each refusal leaf's code name is its native code | **ADDED** | A generic `rtdb.error/forbidden-…` name is killed. |
| (new) `policy-codes` · the encoder carries each refusal leaf as its own error kind | **ADDED** | Encoding drift as `ForbiddenPermissionDenied` is killed. |
| (new) `policy-codes` · the decoder restores a declared detail only when its kind agrees | **ADDED** | Substituting tag 188 or skipping the kind check is caught. |
| (new) `policy-codes` · each refusal leaf maps to its own Data refusal arm | **ADDED** | Mapping no-stable-actor to `Unauthorized` is killed. |
| (new) `policy-codes` · Control records the cell's one configured access policy | **ADDED** | Rendering the raw nullable variable is killed. |
| (new) `policy-codes` · the pool contract carries the same configured access policy | **ADDED** | A constant contract policy is killed. |
| (new) `policy-codes` · every pool node takes its authn from the pool contract's configured access policy | **ADDED** | A constant node `authn` is killed. |
| (new) `policy-codes` · no pool renders its own node authn | **ADDED** | Forbids an `authn:` line in `rtdb-pool/main.tf`; the previous hard-coded `!UserList` section is the excluded shape. |
| (new) `policy-codes` · the launcher appends the node's authn after any engine settings | **ADDED** | Dropping the `RTDB_AUTHN` append is killed. |

## Firing gate, slices 0 and 1a: one-observation source decision (authz root item 4)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-wakeup-authority` · wakeup authority is bound to the exact authenticated event and birth | **REBOUND** | The realm check now feeds the decision as `realm_matches` (an anomaly) instead of returning early; forcing it true and dropping the birth-key comparison fail. |
| `authz-wakeup-authority` · the recorded actor and grant both reach the compiled wakeup decision | **GONE BY DESIGN** | Replaced by the law below: the decision also takes the recorded withdrawal and answers classes instead of a typed revocation error. |
| `authz-wakeup-authority` · the recorded actor, grant and withdrawal all reach the compiled wakeup decision | **ADDED** | Dropping the grant tombstone or the withdrawal fails. |
| `authz-wakeup-authority` · only the recorded policy preimage withdraws a configured or development grant | **ADDED** | Treating a missing preimage as covered, or letting a policy withdraw a capability grant, fails. |
| `authz-wakeup-authority` · each decision class keeps its answer: revoked and lagging are classes, anomalous is an error | **ADDED** | Answering Lagging as Revoked, or an anomaly as Lagging, fails. |
| `authz-wakeup-authority` · only the recorded policy preimage decides configured write coverage | **ADDED** | Skipping the recorded-digest comparison fails. |
| `authz-wakeup-authority` · configured write coverage needs Write and every written label | **ADDED** | Dropping the Write right or the per-label check fails. |
| Verus `capability_admission` · `recorded_write_decision` | **REBOUND** | The pure decision splits `Unverified` into `Anomalous` (other event, realm, or authority) and `Lagging` (an observation below the admitted position), and adds `grant_withdrawn`. Controls: `fire_other_event`, `fire_other_realm`, `fire_other_authority`, `wait_for_other_authority`, `fire_after_rollback`, `revoke_on_lagging_observation`, `fire_after_actor_revoke`, `fire_after_grant_revoke`, `fire_after_grant_withdrawn`, `attribute_revocation_to_unverified_authority`. |

## Operator fence rebuild, frozen lineage census and disposal receipts (lane fence-rebuild)

Control serves `Operator.RebuildFenceRegisters` on its operator listener under the certified name and key.
The rebuild freezes a complete member census before publication, and `Operator.DisposeFenceRebuildMember` records one durable receipt per member.

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `tenure-fences` · the admitted operator passes the same deadline into the rebuild | **REBOUND** | Binds `ControlPlane::rebuild_fence_lineage`: the permit is admitted before the rebuild, which receives the thirty-minute budget. Mutants drop the admission or pass a standard budget. The framed lineage-derivation mutant is GONE BY DESIGN with the framed arm; the identity now comes from the census binding. |
| `tenure-fences` · an expired directory lookup cannot turn into a partial success | **REBOUND** | Binds the same expiry check ahead of the census directory match in `census_enrollments`. |
| `tenure-fences` · an unreadable member directory refuses the census instead of omitting the member | **ADDED, STRENGTHENED** | The old projection skipped an unreadable data log. Mutant: an unreadable page yields an empty directory. |
| `tenure-fences` · the census reads every head that has not ended, wherever its route points | **ADDED** | Mutant: skip the heads of another pool. |
| `tenure-fences` · a head in another pool than its route is a born member | **ADDED** | Mutant: read a route to another pool as none. |
| `tenure-fences` · every operator fence call is authorized for its exact lineage before any effect and re-advanced before release | **ADDED** | Mutant: release a disposal answer without advancing the permit. |
| `tenure-fences` · an operator fence operation targets the named lineage and only a census read is a read | **ADDED** | Mutant: classify a disposal as a read. |
| `tenure-fences` · a census disposal drops at the frozen writer epoch under a receipt key fixed by the rebuild and database | **ADDED** | Mutant: a fresh random receipt key per retry. |
| `tenure-fences` · an unborn member settles only from its head: born drops, retired records, absent refuses | **ADDED** | Mutant: an absent head settles as retired. |
| `tenure-fences` · an ordinary enrollment rechecks the rebuild admission after writing its directory entries | **ADDED** | Mutant: drop the recheck. |
| `tenure-fences` · a draining lineage refuses ordinary enrollment | **ADDED** | Mutant: admit enrollment while draining. |
| `tenure-fences` · the indexed census keeps every enrollment attempt of the lineage | **ADDED** | Mutant: skip the disposal-index backfill. |
| `tenure-fences` · a rebuild identity binds its lineage before any rebuild effect | **ADDED** | Mutant: skip the binding. |
| `tenure-fences` · a rebuild that has no lineage to end with is refused before it marks anything | **ADDED** | Mutants: ignore what the ledgers gave; ask nothing. |
| `tenure-fences` · the census freezes under the drain admission before the directory is restored and the lineage published | **ADDED** | Mutant: restore the directory before freezing. |
| `tenure-fences` · the census is the union of the disposal index and the complete projection | **ADDED** | Mutants: census from the projection alone or the index alone. |
| `tenure-fences` · a rebuild identity bound to another lineage is refused | **ADDED** | Mutant: accept any binding. |
| `tenure-fences` · a frozen census never takes again and only the current take freezes | **ADDED** | Mutant: freeze against the pre-claim tag. |
| `tenure-fences` · each take writes its members under its own take number | **ADDED** | Mutant: share one member key space across takes. |
| `tenure-fences` · a disposal keeps its first receipt and refuses another caller label | **ADDED** | Mutant: answer any label with the first receipt. |
| `tenure-fences` · no member is disposed before its census freezes | **ADDED** | Mutant: dispose from a census still taking. |
| `tenure-fences` · the operator listener hands each call the operator its handshake proved | **REBOUND** | Substituting a fixture actor breaks the handshake binding. |
| `tenure-fences` · the framed admin protocol carries no fence register rebuild | **ADDED** (forbid) | Only the typed operator methods may rebuild. |
| `terminal-principal-revocations` · only a same-cell operator certificate admits a connection | **REBOUND** | The verifier must check both identity class and cell. |
| `member-account-readback` · the operator server registers one operator service | **REBOUND** | The admitted actor becomes tonic connection information. |
| `operator-authority` · the actor carries the certified name, key and cutoff | **REBOUND** | No peer entry constructs the actor and every command advances its permit before release. |
| `typed-busy` · hosted Busy names its producer and only a dimensioned overload uses Overloaded | **REBOUND** | The generic Busy arm also carries `FenceCensusUnsettled`. |

## Firing gate, slices 1b and 2: lane retirement domain and its recorded carrier (authz root item 4)

No shell law is rebound or retired. The lane retirement domain (typed lanes: guard bump, owed-only sources, prune at the containing window's frontier, member progress) and the `rtdb.fold.ReactionRetirements` lazy owner section (frameless `ReactionSourcesRetired` refusal only, folded by the writer's row-deadline edits with a wakeup cut) carry written Rust regressions; their shell laws land with the writer gate slice that first reaches them.

## Gate debt 4: the replication policy reaches the log evidence checks

`66a861e2e6` (single-keeper local replication) threads `logkeeper_contract::Replication` through every RTDB check of segment, seal and opening evidence, and renames `KeeperBoundary::new` to `KeeperBoundary::standard`.
All 33 failing laws in the full gate came from that commit; the code still holds each property, now under the replication policy of the log's own verifier.
Every policy is read from `verifier.replication()`, from a `ScopedHeadRegisters` set by `LogTier::new` from its `KeeperBoundary`, or is pinned to `Replication::Standard`; none is read from evidence bytes.
No law was loosened, nothing went GONE BY DESIGN, and none was a code regression.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `append-witness` · the placed append updates the witness at the acknowledged end and checks that end | REBOUND, STRENGTHENED. | Binds `let quorum = seat.log.verifier.replication().quorum();`, both `landed.group(&witnessed, quorum, …)` calls and the `appended.stamps.keepers() < quorum` refusal in `Landed::group`. Mutants set the quorum to 1 or to the local policy's quorum, or drop the keeper-count refusal. |
| `inherited-restore` · the scoped `decode_birth` | REBOUND. | Binds `decode_birth(db, bytes, replication: Replication)` and `SealedBirth::decode_with_replication(bytes, replication)`. Mutants restore the Standard-only decoder or pin the local policy. |
| `inherited-restore` · the singleton birth frame | REBOUND. | Binds `!genesis.well_formed_with_replication(self.frame.replication)`. Mutants restore `well_formed()` or pin the local policy. |
| `inherited-restore` · the carried fork birth decodes and verifies the original signed opening | REBOUND. | The decoded `FrameProof` carries the caller's `replication`. The mutant pins the local policy. |
| `inherited-restore` · a parked restore exposes its authenticated marker; disposal never drops a forked genesis without a durable birth copy | REBOUND. | Binds `SealedRestore::decode_with_replication(…, log.facts(), log.verifier.replication())` and `Archive::new(…, log.verifier.replication())`. |
| `frame-commitment` · certificate openings name their segment; the public opening verifies under the signed root; readback checks the signed opening | REBOUND. | Binds `well_formed_with_replication(replication)` with `verifies_plain_commitment_with_replication(…, replication)`, `VerifiedOpening::verify(…, replication)` and `verify_stored_frame(…, self.replication())`. Mutants pin the local policy at each site. |
| `frame-extension` · opaque-frame refusal (two laws) and typed restore-evidence refusals | REBOUND. | Binds `verify_stored_frame(…, self.replication())` and `decode_restores(…, facts, replication)`. The mutant pins the local policy. |
| `frame-facts` · a verified opening is built after seal authentication; the takeover CAS classifies both frames | REBOUND. | Binds `authenticate_frame(…, at, replication)` and both `verify_opening(…, replication)` calls. Mutants drop the authentication or pin the local policy. |
| `seal-evidence` · Exact frame opening, writer receipts and Exact certificates | REBOUND. | Binds `matches_seal(…, replication)`. The certificate derives its replication from its genesis. The writer opens canonical receipt headers under the verified batch and its segment's policy. Both use the same signed position and version projection. |
| `seal-evidence`, `reverse-birth` · the pack lands before the key is released; the birth batch is archived | REBOUND. | Binds `seal_pack::encode(…, log.verifier.replication())`. The mutant pins the local policy. |
| `restorable-floor` · terminal predecessors, root retirement, prior-root replacement | REBOUND. | Binds `well_formed_with_replication(self.verifier.replication())` and the `replication` passed to `collect_orphans`, `retire_root_objects` and `Archive::new`. The mutant pins the local policy. |
| `lost-roots` · a fresh lost head waits on the release marker | REBOUND. | Binds the policy taken from the log, or Standard when there is none, passed to `collect_retired`. |
| `reclaim-wiring` · coverage projects stored roots and sealed packs | REBOUND. | Binds `Archive::new(…, logkeeper_contract::Replication::Standard)`, since `certified_ranges` reads only the manifest. |
| `terminal-successor` · restore exposure, carried floor evidence, inherited version | REBOUND. | Binds `self.replication` on `decode_birth`, `decode_restores` and `encode_restores`. |
| `keeper-zone-placement` · in-process placement uses the same keeper members | REBOUND. | Binds `KeeperBoundary::standard(port, Placement::Static(…))`. |

## Firing gate, slice 3 part 1: the pure gate rule and the gated-arm scope (authz root item 4)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-firing-gate` · L5 one observation decides every recorded source of a gated decision | **ADDED** | Accepting an observation with a different number of classes fails. |
| `authz-firing-gate` · L3 a busy custody read withholds before any observation | **ADDED** | Dropping the early Withhold fails. |
| `authz-firing-gate` · L15 masked and absent sources retire and owner orders are live, decided by data | **ADDED** | Withholding a masked or absent source, or retiring an owner-order source, fails. |
| `authz-firing-gate` · L3 withhold dominates retire and only an all-live prefix judges the arm | **ADDED** | Retiring beside a Withhold fails. |
| `authz-firing-gate` · L2 the retirement set is exactly the retire-class sources | **ADDED** | Retiring a Live source fails. |
| `authz-firing-gate` · drift answers the definite drift refusal and retires nothing | **ADDED** | Answering drift as a retryable Withhold fails. |
| `authz-firing-gate` · the retirement refusal is the recorded re-evaluate conflict | **ADDED** | Presence of `Conflict(ReactionSourcesRetired)`. |
| `authz-ordered-admission` · only an authenticated entry or a carried payload opens the recorded decision binding | **REBOUND** | The record check is `check_owner_sections`; no record carries a write admission any more. |
| `authz-ordered-admission` · application event selection | **REBOUND** | Recording and reopening use `carries_application_events`. Controls remove instant edits, admit refusals or bypass either caller. |
| `authz-ordered-admission` · a wakeup retirement rides only the frameless sources-retired refusal | **ADDED** | Admitting a retirement beside effects or metadata fails. |

## Firing gate, slice 4: the sources-retired receipt path (authz root item 4)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-firing-gate` · a retained frameless sources-retired receipt replays as its recorded re-evaluate refusal | **ADDED** | Dropping the projection from `retained` (so an exact retry answers a key conflict) fails. |
| `authz-firing-gate` · the projection is decided from the receipt alone | **ADDED** | The kind check selects only the retirement conflict. |
| `authz-firing-gate` · only a frameless refusal can invoke the answer projection | **ADDED** | An existing adapter result precludes the projection. |
| `authz-firing-gate` · every TxStatus answer projects a sources-retired refusal | **ADDED** | All status methods project the original answer. |
| `authz-firing-gate` · every submission projects the same decision at the answer boundary | **ADDED** | Every submission uses one projection. |
| `authz-firing-gate` · the original birth directory projects the same held answer | **ADDED** | A directory hit returns that receipt after projection. |
| `authz-firing-gate` · the fresh answer and an exact retry project a sources-retired refusal | **ADDED** | Both callers use the same adapter reply and keep the reservation guard. |

## Verus and Rust-type supersession audit

Every shell law was checked against the Verus areas whose `required_functions` bind the same production file, and every construction-only forbid against the Rust visibility of the item it guards.
A law counts as superseded only when its owner already rejects every mutant the law rejects, on `main`, without the shell.

| Retired shell · law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `disposal-tombstone` · CondemnedSeries is constructed only by disposal_verdict | RETIRED. Rust visibility enforces it. | The law forbade `CondemnedSeries::from_gone` in the seven other `reclaim/src` modules. Each is a sibling of `disposal` under the crate root, so a call to the module-private `from_gone`, or a `CondemnedSeries(..)` over its private field, fails to compile there. The surviving `disposal.rs` laws "CondemnedSeries has a private field and only a module-private from_gone constructor", "CondemnedSeries cannot expose a public field" and "CondemnedSeries cannot expose a public constructor" keep both items private. |
| `scalar-trace` · signed comparison clears invalid payloads before publication | RETIRED. Verus `truth_rows` proves it for every kernel. | A comparison over words answers through `TruthRows::compared`, whose private words make a row unknown wherever a null stands, whatever its cell holds. The control `a_null_row_answers_its_cell` replaces the mutant. |
| `due-report` · lease discovery pages the register family | RETIRED. The mechanism is gone. | No row hints at owed segment work. `collection/log-retirement/<db>` is the one record of what a log owes. |
| `due-report` · first demand is advertised under a fresh identity before lease publication | RETIRED. The mechanism is gone. | As above. |
| `due-report` · cleanup fences the empty lease before deleting just the sampled marker | RETIRED. The mechanism is gone. | As above. |
| `retained-trust-predecessor` · discovery records the installed keepers for exactly the listed segment | RETIRED. The mechanism is gone. | RTDB keeps no journal of keepers: Logkeeper retires a log by its position, and its keepers sweep. |
| `retained-trust-predecessor` · handover retains the keeper obligation for the exact segment | RETIRED. The mechanism is gone. | As above. |
| `retained-trust-predecessor` · an empty extent transfers its keepers after recovery and before settlement | RETIRED. The mechanism is gone. | As above. |
| `retained-trust-predecessor` · recovery hands over each confirmed segment before retiring its lease | RETIRED. The mechanism is gone. | As above. |
| `due-report` · the due active object invokes rtdb_reclaim::due_items directly for Erase, Collect and Dispose | RETIRED. The function is gone. | No production code called `report_reclaim`. The law "reclaim due derivation invokes rtdb_reclaim::due_items directly for Erase, Collect and Dispose" binds the one projection, `derive_from_reclaim` in the writer. |

Twenty-seven laws in nine shells pin bodies of functions that a Verus area proves in place.
Those shells are `adapter-window`, `lifecycle-receipts`, `lost-roots`, `merge-readmission`, `reverse-birth`, `terminal-disposal`, `reclaim-kernel-step`, `membership` and `disposal-tombstone`.
Their areas are `adapter_submit_judge`, `receipt_step`, `membership_step`, `reclaim_kernel_step` and `catalog_publish`, and each has a mutation control or a `laws.rs` proof for the defect its law states.
None of them is retired.
The Verus jobs for `adapter_submit_judge`, `receipt_step`, `membership_step` and `reclaim_kernel_step` failed at that baseline.
The reclamation law now names coverage and the tombstone gate, with execution still deferred.
The `catalog_publish` Verus job passes, but its Verus-to-Lean link job fails, so a mutant that weakens `erase_covers_input` together with `erase_witness_covers_input` reaches no live gate except the `merge-readmission` law.
Each of these laws is retired once its area and link job pass again in CI.
No shell law duplicates a `tools/crate-graph` rule: the only shell that reads a Cargo manifest, `aws-sdk-https`, checks feature flags that the crate graph does not.

## Inherited family roots and per-region recovery seals (qualify, re-points after `9f041afa2e` and `521580c4b0`)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `custody-destroy` · the founder can destroy the lineage key only after its last child and edge are gone | **REBOUND** | A parentless tombstone's family root (`birth_records::family_root`: its own family, or an inherited family whose founder has no birth here) replaces `is_founder`; only that root destroys the family key, named by its founder, after `lineage::remove`. Mutants that compute a root for a child or destroy under the member's own id fail. |
| `disposal-tombstone` · the founder destroys the family before forgetting its tombstone | **REBOUND** | Same root binding; the key destruction and birth forgetting still precede `forget_left_child` / `forget_tombstones`. Same mutants. |
| `recovery-certificate` · shipping opens the live bucket with its fixed policy and keeper tenure | **REBOUND** | The eligible bucket is dropped before the tenure read; the order is unchanged. |
| `recovery-certificate` · certificate publication checks the signed floor before both regional writes | **REBOUND** | Each regional write opens that region's generation and checks the cut first: the first region in `publish`, the partner in `ship_regional`. Mutants weakening either check fail. |
| `recovery-certificate` · certificate publication checks eligibility again after the exact partner readback | **REBOUND** | The recheck follows `ship_regional`, whose readback must open under the partner generation to the exact signed bytes. Dropping the recheck fails. |
| `recovery-certificate` · both registered regional readbacks and the keeper tenure precede signing | **REBOUND** | Plaintext objects verify against the inventory, the image check precedes registration, and every region's `ship_regional` readback opens to the exact plaintext before signing. Accepting any openable readback fails. |
| `recovery-certificate` · the first region's authenticated certificate bytes decide the partner copy and coverage digest | **REBOUND** | The first region's authenticated winner's signed bytes are sealed for the partner and digested into the manifest. Digesting the stored ciphertext fails. |
| `recovery-certificate` · checked log position and database identity precede issuer replay | **REBOUND** | After `9df1ffa88e` the image cut also checks the signed logical version; the law now requires that check too. |
| `authz-deny-by-default` · a birth grant cannot be rewritten | **REBOUND** | After `a56c8d80c1` the birth record has no replace path: the `NameBinding` family is create-only (`CreateThenDelete`) and `create_named` writes by create. Mutants that write by CAS or declare the family CAS fail. |
| `reservation-order` · a birth record's ordering provision cannot be replaced under its current tag (P11) | **REBOUND** | Same create-only binding: no tag can replace a birth record, so its ordering provision is fixed at birth. Same mutants. |

## Relayed copy-publication consent

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-copy-publication` · first attachment requires explicit Export before resolving a fresh source | **REBOUND** | The fresh disposition is now a struct variant that carries the client's consent; the Export pre-check is unchanged. Same mutant. |
| `authz-copy-publication` · Control verifies the source route and signed chain before admitting Export | **REBOUND** | Control admits the relayed chain for the key whose consent it opened, not for a key digest the host relays. Same mutant. |
| `authz-copy-publication` · Control admits the relayed chain only for the key whose consent names exactly this publication | **NEW** | `copy_export` opens the `CopyPublication` over the exact cell, child, reservation's retry key, name, audience and ceilings before admitting the chain. Mutants zero the retry key or drop the ceilings from the expected statement. |
| `authz-copy-publication` · the publication permit binds the consented ceilings | **NEW** | `CopyAttachPermit::source` compares the ceilings with the audience. A mutant drops the comparison. |
| `authz-copy-publication` · a consent opens only under its own key for exactly the requested publication | **NEW** | `CopyPublication::open` verifies under the relayed SubjectPublicKeyInfo and compares the whole statement. A mutant compares only the child. |
| `authz-copy-publication` · a fresh audience and its publication consent are given together | **NEW** | Decoding refuses either without the other. A mutant inherits the audience when a consent arrives alone. |

## Original receipt lookup and member erasure

| Classification | Law and control | Binding |
| --- | --- | --- |
| REBOUND | Both admitted Native calls settle a rebound at the stored birth before current work. Controls skip resolution or substitute the current birth. | `authz-receipt-birth`, `view-cache` |
| NEW | A quorum-confirmed directory covers the first claim and only a complete miss releases the caller's key. Controls use a local head, exclude equality or collapse an error into a miss. | `authz-receipt-birth`, `lean-AuthzReceiptScope.json` |
| NEW | Retirement requires strictly later witnessed time and conditional deletion of the original claim. The control retires at equality. | `authz-receipt-birth` |
| NEW | Every matching member transaction checks signed writer events for masks before authority. The control admits a masked member as owner. | `authz-firing-gate` |

## Composed loss successor retirement (kernel3 lane 11)

The composed loss successor of "Revision R critical successor genesis" had no producer: no caller constructed `HeaderInput::SuccessorGenesis`, no `RecordProtection` encoded one, and `DbHead::with_succession` and `DbHead::with_carried_holds` had only test callers. Every birth head starts with no restore mark (`fork_child_at_root_with_valid_time` drops the parent's restores, `imported_birth` resets the lineage), so `birth_succession` was `None` and no `Restored` could name `F′` as its predecessor. The rows below supersede that section.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| The critical composed loss arm supplies F′ strictly above the physical position. | **GONE BY DESIGN** | `SuccessorGenesis`, `HeaderInput::SuccessorGenesis`, `RecordProtection::{successor_genesis, encode_successor_genesis}` and replay's `expected_composed_birth` are deleted. The `restore-scales` rules and their `log.py` mutants go with them. |
| A signed aligned loss birth with a surviving prefix opens its own F′ above its physical position (S3E P1, R3). | **GONE BY DESIGN** | No restore chain ends at a birth. `AlignedFacts::succession_first`, `VerifiedOpening::opens_birth_of`, `Predecessor::Succession`, `ChainEnd::Succession`, `verify_succession_birth` and `RestoreChainPage.succession` (field 5, now reserved) are deleted. An imported birth's aligned offset stays checked by `rtdb-tx` `agrees_with_header` (Imported arm) and `GenesisAppend::Imported`. |
| A restore's predecessor is a Restored opening the index resolves, or the successor's birth whose F′ it is. | **REBOUND** | `restore-scales` binds `SealHistory::predecessor` to the indexed `Restored` opening or `Unsealable`, and `floors.rs` to a predecessor strictly below the marker that names it. Mutants change the refusal or admit an equal marker (`log.py`). |
| Only continuing frames may carry PLACED. | **RESTORED** | The decoder refuses `GENESIS \| PLACED` as a malformed header. `mark-fold` binds the variant arms; a new mutant re-admits the placed genesis arm (`history.py`). |
| A fork child's replay fixes its line from its birth root's cap, as D′'s from F′. | **REBOUND** | `r60-birth` binds `fork_line_start` alone. The mutant drops the line start (`writer.py`). |
| The Exact singleton birth must authenticate before a caller reads its lineage or first version. | **KEPT** | `inherited-restore` binds the singleton batch in `verified` and `decode_birth`. `frame-facts` no longer carries `singleton_birth_of`, whose only reader was `succession_first`. |

## Installed history and custody

* The writer observes the installed version and segment tenure. An annex can advance the head without replacing the writer. Resume additionally checks the held grant and epoch. Failed hold-close parking releases an unserved seat.
* The annex readback requires the same seal nonce and the shared settlement decision. The keeper signs its accepted chain with ZERO_NONCE when fencing.
* A predecessor drop requires a tiled journal prefix, including the barrier itself. A missing keeper description cannot substitute for regional tombstones. Collection stops at outstanding leases.
* The exact unit set replaces bulk pages. The admission gate checks each written unit at moved ancestor marks. The retirement commitment includes each digest.
* Idle and receipt advancement recheck authority after sampling. A receipt requires both committed and published coverage. Replay folds per-answer offline bounds and keeps the widest required policy.

### Phase 11 composition boundaries

* The append and group shells require the verified observation for the exact sending opening. Historical settlement does not mint a pending clock sample. Terminal disposal reads the policy with the retained lower. A stronger floor invalidates a weaker observation.
* Window admission follows lookup of the typed identity. The canonical request binds its own window. Joined retries compare both digests. Anchored adapter lookup additionally requires an unexpired matching body and the recorded admission.
* Staging disposal follows the exact attempt through transfer or durable cancellation. A foreign receipt, an absent member in Writing or a failed provider probe supplies no release evidence.

These are source bindings. The gate and mutation suite still need independent execution.

### Recovery across packet and checkpoint boundaries

* The keeper dependency shells require the certified response vector to select the cut and match the last signed span.
  An interior commitment requires the path for its own position in the original packet.
  No shell infers that plaintext is available from the existence of a commitment.
* The writer keeps every packet's opening through deadline reservation, observation and installation.
  After awaiting evidence the caller rechecks ownership before acknowledging.
* Joined retries read the durable anchored receipt again.
  A later erase in the same group can redact that answer.
  A missing intent or unavailable body cannot authorize a fresh publication.
* The restore chain stops strictly below the observed floor.
  The archive fallback requires a signed version from the selected database.

These bindings and their mutation controls are unexecuted.

## Checkpoint and key authority after interruption

| Binding | Evidence carried | Limit |
| --- | --- | --- |
| `logkeeper-checkpoint-made` | `Checkpoint::verify` admits a checkpoint only when it names a root and its evidence holds, including the quorum of a loss. It reads no root. | The ledger reads the stored root back before it issues a trim basis (`CollectionRecords::trim_basis`). The root still needs publication, application decoding and custody. |
| `floor-raise` | A retained checkpoint selector survives through `object_at` and the registered catalog identity check. | An unrelated publisher at the same physical position cannot supply that reference. |
| `logkeeper-restorable-floor` | A guarded replacement carries one generation, preserves the floor and compares the original primary tag. Closure consumes the current revision and follows the selected result. | A closed generation may have landed earlier. Ambiguous results require reconciliation. |
| `keyring-lease` | Prepared, range and comparison reads acquire their lease after ciphertext I/O. Cache hits preserve the original deadline and require the active ring. Chunk derivation and return check the lease. Retirement uses the effective rate, post-settlement upper bound and later lower bound. | Reader clock coverage, synchronous process custody and witnessed time remain X-5, X-6 and X-7. |

## Erase stamp at the witness ceiling (Phase 20 lane 01)

| Binding | Evidence carried | Limit |
| --- | --- | --- |
| `witnessed-assignment` · an erase is stamped only at its keeper-witnessed ceiling, by Logkeeper's origin | `rtdb_tx::time_window::erase_stamp` takes `rtdb_domain::lapse::stamp` (`logkeeper_law::stamp`, Lean `Datum.WitnessedTime.Stamp.assign`) and admits only a time equal to the ceiling. A time above it refuses `erase-stamp-pending`; one below it, or no ceiling, refuses `erase-unwitnessed`. Replaces the deleted `tx/src/time.rs` `assign` binding. | The writer must set `Frame::witnessed_upper` from the grant's witness. Paths without it refuse erases, which affects liveness only. |
| `witnessed-assignment` · a decision that records an erasure takes its stamp at the frame's witnessed ceiling | `transact/decide.rs` `decide_request` gates on `Effect::records_erasure`. The typed adapter judgment, the family resolution and both rebind paths carry the same gate. | Only the `decide_request` site is shell-bound. The others are source-reviewed. |
| `witnessed-assignment` · a single witnessed write decides at its witnessed grant's frame | The frame now carries `with_witnessed_upper(witnessed.upper())`. `first_reads` takes the kernel request, as on main. | Unexecuted. |

These bindings are unexecuted, and no mutation control was added.

## Logkeeper dependency rebind at the native pin (`f8a2d88a`)

Every dependency anchor that no longer located was rebound against Logkeeper `f8a2d88a`, the revision `Cargo.toml` and `Cargo.lock` select.
31 anchors had already stopped locating at the previous native pin `2a42fc46`, and 33 did not locate at `f8a2d88a`.
The two new ones come from the fence acceptance rewrite and the writer vote module.
Every rebound law keeps its key, except the two unborn retirement laws, whose receipt no longer stores a head version.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Fence recovery checks identities under the predecessor segment and returns the certified quorum. | Rebound, with membership moved into the Verus law. | `FenceCertificate::check_for` passes a `FenceMember` roster (keeper, store, zone) and `FenceReply` values to `law::fence_end`, which returns the selected chain itself. The store incarnation and certified zone comparison, previously done by the caller through `member_of`, is now inside the law. A replacement store still never counts under a member's keeper id. |
| Fence recovery counts only distinct verified members at or above the predecessor end, and the recovered chain agrees at the end. | Rebound to `is_member`, `fence_reply_eligible`, `seen_before` and the final chain pass of `fence_end`. | The bound text refuses a duplicate keeper, a reply below the predecessor end or off the base chain at it, a reply with another store or zone, and a second chain at the selected end. No mutation control was added. |
| The signed path uses the original entire packet and exact position. | Rebound to `packet_matches`. | The claim checks span, content commitment and batch signature on the whole `PlainBatch`, whose construction already checked the ordered root. `authenticated_position` returns `batch.commit(pos)` and needs no detached path. |
| An installed cut cannot split the packet or substitute a batch. A live claim is admitted only through a quorum-held packet and never excluded. Only an installed cut excludes. | Rebound to `law::AppendEvidence` and `law::LiveQuorum`. | `settle_append` takes one evidence value. `Installed { end, own_packet }` is the only case that can exclude, and `Live(Short)` is the only `Undecided`. The installed path walks signed links back from the tip before it accepts the claim's own packet. |
| The opening checks signature position and signed root. | Split. | `verifies_plain_commitment_with_replication` requires `opens_plain_commitment` (index, path fold, root) and the genesis, bound, span and batch signature checks. |
| Trim moves the original commitment before advancing the base. Trimmed and held commitments resolve at their original positions. | Rebound to `SegmentLog::advance_trim` and `batch_commits`. | The decided base still advances only after the chain at `to - 1` is taken. `advance_trim` pushes each original commitment before it advances `history_base` and releases the window, and publication defers that call until WAL sync. |
| The move target uses the record identity and only Move changes its pool. A roll seal admits only its exact Hot predecessor. | Moved from `seal.rs` to `ClientScope::predecessor` in `src/seal_plan.rs`. | The scope derives the target from the record read, refuses a move to a foreign or the same pool, judges `seal_over` and `roll_admits`, and returns `SealBasis`. |
| A counted stamp lands exactly on a writer endpoint with the same chain. | New dependency law. | `law::stamp_in_ends` and `stamp_endpoint` replace the writer's inline binary search, and each lane verifies the stamp against its own member only. |
| Each attempt derives the recovered end from its own fenced quorum. | Rebound to the member-keyed certificate collection. | Each fenced state is signed for the member that answered it, and a held batch admits only `held_fence_reply` samples, before `certificate.check` selects the end. Logkeeper's later `collect_fences` (`d7774096`) will need this anchor moved again. |
| An append acknowledges only after a quorum has accepted its batch. | Rebound to `votes::take_quorum` in `src/writer/votes.rs`. | Two new laws bind `votes::record` (one vote per member, at or above the batch end, within its wall ceiling) and `take_quorum` (nothing below a nonzero quorum). The writer still verifies the assembled `Appended` before it moves `commit`. |
| The retirement receipt is derived from the child, feed key, reservation and decision. A stored receipt decodes with nothing left over. | Renamed, because the head version field is gone. | Only an absent-slot write installs the receipt, so it has no version to store or compare. |
| The canonical envelope refuses changed parts under a pinned digest. | Rebound to `logkeeper/seal-envelope/v4`. | The digest also binds the optional held recovery seal. |

These anchors were located by source inspection at `f8a2d88a`, and `shell_gate.py --logkeeper-root` was not run.

## Anchored receipt ports without a caller

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `anchored-receipts` · the read-only database port carries the exact request fingerprint to anchored status | RETIRED. The port has no caller and is deleted. | A recovered submit reads its answer through `recorded_adapter_answer`, and the parked head compares the fingerprint in `rtdb-cell` `seats/physical.rs`. |
| `anchored-receipts` · anchored status carries the recorded coordinator opening into and out of the database port | REBOUND to `a recorded answer carries the frame of its whole receipt`. | The two mutants drop the admission and the reservation guard from the receipt before its frame is opened. |
| `suspension` · the append admission judges each write of a group | REBOUND to `Authority::prepare`, which every append passes, a burst of client commits too. | One mutant removes the check of each write, the other sends a group past `land`. |
| `authz-signed-pools` · route and departure lookups require the resolved pool in the signed ceiling | REBOUND to `covers`, which both lookups ask for the pool that they resolved. | The mutant asks only for the right to read. |

## One admission of a feed window

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `version-time` · an owner feed projects its age floor on the Home surviving line | MERGED into `an expired feed reports the first version at its time floor or the raised version`. | The row feed and the owner feed are admitted by one function, `open_window`, which looks the floor up on the Home line for both. |

## One line of table definitions

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `version-time` · a definition successor at the time floor does not evict its predecessor | RETIRED. Verus `definition_line` proves it for every line. | `line::unread` counts what an eviction takes, and no read at or after the floor, by time or by version, resolves to a definition that it counts. The control `a_definition_at_the_floor_ends_its_predecessor` replaces the mutant. |
## The kind of a record effect

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `placed-row-keys` · a placed delete never masks | RETIRED. | The Verus contract of `EffectKind::erases` states it, and its control `a_placed_delete_masks` takes a placed delete for an erase. |
| `placed-row-keys` · a placed delete commits beyond erasure | RETIRED. | The contract of `EffectKind::commits_beyond_erasure` states it, with the control `a_suspension_admits_a_placed_delete`. |
| `suspension` · erase tallies may pass but puts are commits | RETIRED. | The same contract, with the controls `a_count_stops_an_erase` and `a_suspension_admits_a_put`. |

## Splitting and joining the evidence of several owners

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `keyed-changes` · an owner share keeps only the keyed routes of its retained receipts (R74) | RETIRED. Only tests split the addresses of a commit. | One writer holds every place, so `RowAddresses::retaining` is deleted. |
| `row-addresses` · filtering preserves the original receipt rather than renumbering the addresses | RETIRED with the filter. | Every address keeps the receipt it was signed with, because nothing rebuilds the list. |
| `placed-typed-reads` · owner authority decodes the place from the signed key and propagates errors | RETIRED. Only tests filtered sections by an owner's places. | The cell window of a holder read (`IndexSections::retaining`) stays. |
| `answer-owners` · empty, stale and mixed-cut unions refuse before mask combination | RETIRED. Only tests joined the sections of two owners. | `IndexSections::union` and `EraseMask::union` are deleted, and `require_read_owner` still refuses a head that is not the single owner. |

## Logkeeper dependency rebind at `3d88539e` (checkpoints, frames, segments, splits, unborn ends)

Between `31200199` and `3d88539e` Logkeeper moved many decisions of its shells into small functions with Verus contracts.
27 laws of five manifests no longer located. Every property still holds, and every law keeps its key.
Where a decision moved, one law pins the call and a new law pins the function, so that neither can change alone.
The seat roll and restorable floor manifests are rebound separately.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| A checkpoint verifies only over the stored root that its request found. Verification separates misses from outages. | Rebound to `RootLookup::found`. | `RootRequest::resolve` hands the found root to `finish`. A new law pins that only a found root is an answer. |
| A seal's own checkpoint is fetched with the inputs, and so is the basis of a parked head. | Rebound to `admit_rule::check` and `successor_rule`. | New laws pin that only a declared loss may go without a fetched root, that its checkpoint is then the end which the hot genesis records, and that a parked head is the one whose basis is fetched. |
| The durable point of a loss is fetched before its End can be committed. | Rebound to `birth::rooted`. | A new law refuses a checkpoint of another database and never skips one. |
| Completion supplies the original reference and both stored verifiers. The opening checks signature position and signed root. | Rebound to `require` and `granted`. | A new law pins these helpers of `law/src/refusal.rs`, with a control for each. |
| A lost basis verifies its recorded certificate before its durable point. | Rebound to `RootBasis::certified` and `RootBasis::behind`. | A new law pins the cut that each basis must state. |
| Split release checks the enclosing basis and resolves a successor-owned request. | Rebound to `Rerooting`. | New laws pin that a basis of the parent bars the release for good, that only a fetched basis of the successor's own gives it, how a genesis shows its checkpoints, and `split_successor_releases`. |
| The signed path uses the original entire packet and exact position. | Rebound to `Lsn::within` and `seal_matches`. | The span test has its own law. |
| An installed cut cannot split the packet or substitute a batch. | Rebound to `CutWalk`. | New laws pin the walk (own packet first, checked links after) and `AppendSettlement::judged`. |
| A live claim is admitted only through a quorum-held packet and never excluded. | Rebound to `judge_held` and `recovered_quorum`. | New laws pin both, and `same_seal` over every field and the signature. |
| The signed leaf hashes the position and commitment. | Rebound to `digest::sha256` over a list of parts. | A new law pins that every part is hashed. |
| A captured plan is opened by the plaintext root of its own seal. | Rebound to `cold::open_plan`. | A new law pins that the cold path passes the root check on. |
| A drop is decided only on a fenced slot whose own key this keeper read as retired. | Rebound to `retired_key::drop_asked`. | `dropping` takes the key name, the ends and the fence from the live slot. A new law pins the decision. |
| Wake and handover references require a real root in the same database at the admitted cut. | Rebound to `genesis_shape.rs`. | The law now also pins the handed-over checkpoint, the closed seal and the segment identity. |
| A continued segment ends just below the base of its successor. | Rebound from `Predecessor::ends_below` to `just_below`. | No production code calls `ends_below` any more, so a law on it would guard nothing. |
| Fence recovery, a certificate, a full fence and a recovery cut each pass their own identities, chain seed and cutoff. | Rebound to `demand` and `unrefused`. | A new law pins both helpers. |
| Zone mismatch is a refused transport call, and unreachable to the caller of the port. | Rebound to `elsewhere` and `src/port_error.rs`. | New laws pin the comparison and the mapping. |
| The split end codec reads and writes only an ordered digest per child. The terminal split end keeps the pairs from its decision. | Rebound to `put_split`, `read_split`, `cold_step`, `hot_step`, `after_cold` and `after_fence`. | These laws had no control. `test_logkeeper_keeps_the_digest_of_every_split_successor` gives them eight. |
| A stored receipt decodes its tagged fields with nothing left over. | Rebound to `read_receipt`, `tagged_body` and `Cursor::ended`. | One law for each, each with a control. |
| Unborn retirement occupies the same head key by a create-only write. | Rebound to `read_back::retired`. | A new law pins that only the very receipt that was sent counts as ours. |

The control `mute` of the dependency area `receipt_lifetime` named a line of `lease.rs` that neither revision holds.
It now names the line in `Lease::expire` that both hold.

## Logkeeper dependency rebind at `190d51250` (seals, fences, walks to a cut, appends)

Between `3d88539e` and `190d51250` Logkeeper gave the steps of a seal types of their own and moved more choices into functions with Verus contracts.
18 laws of five manifests no longer located. Every property still holds, and every law keeps its key.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| A seal checks its inputs before it fences or commits. | Rebound to `Cleared` and `close_hot`. | Only `cleared` makes a `Cleared`, after `check_seal_inputs`. The function that stops the writer and fences takes one. New controls take the parameter away and stop the writer first. |
| An installed cut cannot split the packet or substitute a batch. The walk from the cut admits only the claim's own packet, reached over checked links. | Rebound to `CutWalk::start`, which keeps both checks for the entire walk. | New controls weaken the check of a link, and exchange it in the middle of a walk. |
| A seal CAS carries the annex chosen by the envelope. | Rebound to `Cleared::nonce`, `Closed` and `Replacement::leave(prepared)`. | A new control writes the nonce of the old record. |
| The move target uses the record identity and only Move changes its pool. A move pulls only from another pool of the domain into this node's own. | Rebound to `Pools`. | `place` compares the pools itself. A new law pins that only a Move names a pool. |
| The hot seal prepares its fresh segment and key before the register CAS. Prepare waits for the segment key before it can return ready. | Rebound to `Prepared<Fresh>`. | The controls are the same. |
| A successful writer install follows the won CAS. The losing CAS keeps the prepared key and returns head moved. Only the head this process's own CAS installed is an election. | Rebound to `settle` and its answers `Won`, `Lost` and `Open`. | The first had no control and has two now. New controls lose the fence of an unused segment, and take an unknown put for a lost one. |
| A plan after a fence takes the recovery of the round that was just sent. | Rebound to `close_hot` and `Closed`. | A new control plans without the recovery. |
| A roll seal admits only its exact Hot predecessor on the record read. | Rebound to `require` and `moves_to`. | The controls are the same. |
| Only the last of four rounds settles with a quorum. | Rebound. `Rounds` also keeps why the last round failed. | The control is the same. |
| Recovery verifies its certificate against the chosen segment chain and end. | Rebound to one `tip`, held or recovered. | The control is the same. |
| An append acknowledges only after a quorum has accepted its batch. | Rebound to `front::next` and `proven`. | An append behind a failed one is refused in `front::next` now. A new law pins that, and another that votes which do not verify prove nothing. |
| A segment key is held only once its create was answered inside the lease. | Rebound to `key_span::stored`. | A new law pins that a lapse is an error. |
| A birth takes an empty slot and a seal the tag of the head that it leaves. | Rebound. `Departed` has one more parameter. | The controls are the same. |

## Laws of the retired place handoff

No owner hands a place to another one, and the functions that carried its state had no caller.

| Prior law | Status | Reason |
| --- | --- | --- |
| `home-unit-prefix`: a Place carries anchors by decoded cell. | Retired. | `UnitScopes::moved` is deleted. The law that forbids a numeric cell from an anchor prefix stays, with a control in `rtdb-tx`. |
| `r97-shard-anchor`: R97 handoff selects whole anchors by their bound cells. | Retired. | The same function. |
| `kept-settlement`: an absorbed grouped partial is set under its own (giver, Place version). | Retired. | `with_absorbed_grouped_carries` is deleted. A stored residue with an origin still opens, and a read sums it. |
| `held-copy-subject-erase`: a handoff carries a held copy's hold and generation units with its source place. | Retired. | It named only a test of the deleted functions. |

| Prior law of `appended-nothing` | What enforces it now |
| --- | --- |
| `a moved decision passes the check of its record before it is a candidate` | A `PreparedAppend` holds an `Appendable`, which only the strict check makes. A moved decision is a `MovedAppend`, and only `MovedAppend::checked_after` makes an append of it. The law that is left names the head it is checked over. |

| Prior law of `authz-firing-gate` | What enforces it now |
| --- | --- |
| `what is lost ends where the writer can name every change` | The contract of `named_step::Line::lost` (Verus area `named_step`): the line names every version after the stated loss and none in it. The law that is left names the facts and the range that it is asked over. |
| `the reason of a loss is read from the head and is the first that holds` | The same contract gives the reason of the last version lost. The law that is left names the facts of the head and the class of each reason. |

## The anchor table of units

No writer changes an anchor and no head holds one. `effect_of` in `rtdb-tx` refuses a stored anchor change or marker as an unsupported extension.

| Prior law | What enforces it now |
| --- | --- |
| `scoped-erase`: an anchor registers no place under a freeze or a closure, and holds at most one plan. | Retired. `UnitAnchor` is deleted. |
| `scoped-erase`: an anchor and a marker are read from the owner's unit scopes at the read's head. | Retired. The head answered none to each of these reads, and no decision asked for one. |
| `scoped-erase`: a tombstone keeps no place, parent, child or freeze. | Retired. Nothing compacts an anchor. |
| `attemptless-freeze-never-matches`: a standing freeze requires a present matching attempt. | Retired with `UnitAnchor::frozen_under`. |
| `same-plan-other-coordinator-refused`: only the same coordinator may replace its old attempt. | Retired with `FreezeAttempt::supersedes`, which only the anchor called. |
| `first-split`: registration is one-way, and a database scopes its erases from its first Place. | Retired. `Registration` is deleted, and a database has one shard. |
| `held-copy-subject-erase`: a restore installs a hold's registrations as they stood at the cut. | Retired. It named only a test of the deleted type. |

| Prior law | What enforces it now |
| --- | --- |
| `hosted-history-basis`: the loop over the restores in "AsOf refuses the signed open interval before using the observed Head" | The contract of `surviving_span` in the Verus area `time_span`. The shell law keeps the call and the refusal. |
| `hosted-history-basis`, `version-time`: the comparisons and the hint inside the two loops of a search by time | The contracts of `LastSeen` and `FirstReached` in the Verus area `time_search`. The shell laws keep the loops, which read what the search asks for and return its answer. |
| `kept-settlement` / An inherited expiry carry uses its original erase time and settles once on Home | The laws `the rows of an inherited mask settle once each at the unchanged row cut` and `a masked row counts where it did at its erase: alive then in the totals that keep erased rows, expired then in those that fold` of `kept-settlement`. |
| `restore-chain` / A definition is set by a cap iff it has no time or one at or below the cap | `Line::set_by`, `Line::reached_by` and `newest` in the Verus area `definition_line`. The shell keeps the place of each definition on its line. |
| `fold-subfolds` / materialization retires only caps covered through its position | The contract of `Caps::clear` in the Verus area `settled_values`. |
| `cell-aligned` / a Place range boundary is a whole 64-bit cell, and a Prefixes range is the cells its prefixes name | The contracts of `PlacedRange::bounds` and `PlacedRange::holds` in the Verus area `settled_values`. |



| Prior law | What enforces it now |
| --- | --- |
| `shard-sweep`: a receiver's adoption of moved expiries only adds. | Retired. No owner hands its expiries to another one. |
| `scan` / a captured database is masked by the erasures its admission admits | The law `a read keeps the masks that its head was admitted under` of `captured-erasure`, over the same function. |
| `bound-judge`: recovery materializes only the live signed slices of the admitted cut. | Retired. `materialize_total_clearance` is deleted: no head keeps a clearance image. |
| `bound-judge`: hosted clearance never walks signed postings. | Retired. No read key asks for a clearance. |
| `bound-judge`: the owner image is masked before judgement. | Retired with the image. Who may learn of a full bound is decided from the request (`spec/trust.allium` `DecisionScopeSupport`). |

## The slot of the flush cut

| Prior law of `group-commit` | What enforces it now |
| --- | --- |
| `only the actor takes the next barrier and a blocking cut stops fresh intake`, its three arms of the bar | The contract of `CutBar::of` in the Verus area `writer_turns`. The law keeps the call and what it is given. |
| `the last retention search and completed cut phases stop fresh intake`, its two arms of `blocks_intake` | The contract of `CutTask::blocks_intake` in the Verus area `cut_attempt`. The law keeps that each step asks its own task whether it has finished. |

## The parents of the bounds

| Prior law of `bounds-parents-placed-iid` | What enforces it now |
| --- | --- |
| `a checkpoint rejects a row whose IID is legacy (R87 §2.7.2)`, `a retained put refuses to replay without the authored placed IID (R87 §2.7.2)`, `opening checks the checkpoint before replaying its rows (R87 §2.7.2)` | RETIRED with the checks. Every root names the fold encoder, and `opened_base` refuses a root of another one. The parents were placed before encoder 8, so no root that opens holds an unplaced parent row. |

## The local turn authority of the writer

`TurnAuthority`, its in-process book and the pipeline trait `WritePipeline` had no caller but tests. A hosted order goes through `WriterCore::check_local_turn` and `redeem_local_conflict`, which open the book of the applied head.

| Prior law | What enforces it now |
| --- | --- |
| `reservation-order`: the reservation is judged on the authority's own clock, the check ends the lapsed turns first, the deadline only shortens the turn | The same three laws, over `redeem_local_conflict` and `check_local_turn`. |
| `reservation-order`: a turn is stored and judged on the wall clock, which the keepers' time vouches for, floored at their bound | `The reservation clock applies the keeper lower bound`, over `reservation_now`, and the rule of an N = 1 reservation, over `vouch_for_wall`. |
| `reservation-order`: the authority's verbs name no instant, and the base binding supplies the writer's own book | Retired with the trait and its port. |
| `reservation-order`: a ticket of the succeeded database names the successor and the cut | The same law. The lineage of the head names the predecessor, so no opener has to. |
| `database-runtime`: the aligned bundle invokes aligned turn admission directly | Retired with `WritePipeline::turns`. |
| `multi-replay`: the base writer projects both receipt paths identically | Retired with `WritePipeline::{receipt, anchored_receipt}`. `resumable requests stop on an uncertain status before resolution` and the law on the simulated status hold the projection where it is called. |

## The position that a replica tells its feeds

| Prior law | What enforces it now |
| --- | --- |
| `log-progress-coordinates`: replica publishes the applied LSN from the installed snapshot | The type `Lsn` of `AppliedHead::position`. A feed waits for the published head itself, and no second channel repeats its position. |

## The census fence of a writer

| Prior law | What enforces it now |
| --- | --- |
| `group-commit`: an entry whose census moment cannot be read is refused | RETIRED with the check of each append group against a fence read beside it. The writer reads the fence once, after the head names it, and grants no batch a moment below it: the two laws of `group-commit` on the census fence. `RTDB.Read.CensusFence.every_promise_is_read` says why one read is enough. |

## The form of a decided submit

| Prior law | What enforces it now |
| --- | --- |
| `embedded-reservation`: a digest of the source text of each stored type, file and name | The stored shape itself, stated type by type beside the form's name: the derived codecs, the serde attributes and the members in order. A type may move, and its order and methods may change. A changed member, a codec written by hand or an unlisted type fails and is named. |

## The files outside `stated-lengths`

`stated-lengths` forbids memory for a number that is cast in the same expression. A file is left out for one of these reasons.

| File | Why its number is a size |
| --- | --- |
| `format/src/segment_bitmap/wire.rs`, `format/src/timeseries/retraction_frame.rs`, `seal/src/frames.rs` | The count is held to the bytes that are there, or to a limit of the format, in the line before it. The first two have a contract. |
| `format/src/timeseries/block_frame.rs` | The number of columns has sixteen bits. |
| `format/src/ipc/file.rs`, `read-tiers/src/disk_cache.rs`, `store-fs/src/blob_store.rs` | The range was placed inside a file of known length. |
| `scratch/src/lib.rs` | At most one block of the format. |
| `format/src/run_index.rs`, `log/src/seal_pack.rs`, `log/src/seat.rs`, `tx/src/transact/recorded.rs`, `tx/src/transact/receipts/body.rs` | Bytes that this process writes, or a constant. |
| `session/src/analytical/slice_step.rs` | The number of slices is the operator's setting. |
| `typed-model/src/procedure.rs`, `query/src/procedure.rs`, `tx/src/reservation.rs`, `columnar/src/batch_contract.rs` | A checked limit of 4,095, and two tests. |
| `acceptance/src/pgwire.rs` | The client of the acceptance tests. |

## The admission of a history pin

| Prior law | What enforces it now |
| --- | --- |
| `capacity-refusal`: ordinary and cursor admissions judge the selected account first | The contract of `history_pin::take_slot`, which both reach. |
| `capacity-refusal`: class admission projects only the selected register members, account admission uses exactly the scoped id and the same count step | The contracts of `charges` and `is_paid_by`. That every member of the register is given is the new law `both placements are judged against every member of the register`. |
| `change-feed`: folding a repeated pin keeps the later expiry | The contract of `history_pin::place`. |
| `cursor-hold`: a supersession never carries the old deadline forward | `fold_cursor_pin` has one answer, the pin that was asked. `a durable cursor pin moves a live generation forward without changing its deadline` requires it. |

| Prior law of `mark-fold` and `mark-compose-incremental-same-root` | What enforces it now |
| --- | --- |
| The part of `a range proof verifies only when ...` that names the size and the length of the run | The contract of `opens` in `storage-encoding/src/merkle/opening.rs`. |
| `the trail's peaks merge once per trailing set bit of its size` and `an edited left path keeps the untouched right branch` | Nothing: `Peaks` and `MerkleTree` had no caller and are gone. |

## Restore marker placement and record key release

`frame-commitment` binds the sealer's coordinates to `marker_fits` and the read of a released record to each variant of `Evidence`.
The contracts of `marker_fits` and `may_puncture` in `w21_c01_steps` now decide placement and key release.
The shell still requires the actual key operation to follow a positive verdict and every unresolved error to propagate.

## Bound maintenance timers

`automatic-expiry` now requires both bound walks to consult `may_walk` with their own armed state and current writer role, then check write admission before reading the retry clock.
The `bound_walk` contract excludes a follower and a disarmed walk.

## Rules over the source of Logkeeper

RTDB has no rule that reads the private Rust source of Logkeeper.
The eight files `dependencies/logkeeper-*.json`, their mutants in `shell_tests/logkeeper.py` and the option `--logkeeper-root` are deleted.
They matched the words of another repository, so each new pin broke rules whose promise had not changed.

| Deleted rules | Disposition |
| --- | --- |
| `checkpoint-made`, `frame-commitment`, `log-calls`, `restorable-floor`, `seat-roll`, `segment-continuity`, `split-digests`, `unborn-retirement` over the source of Logkeeper | RETIRED. Logkeeper owns these laws and their proofs. RTDB states what it relies on as a contract in `rust/release/logkeeper-reliance.json`, and each release records whether Logkeeper attested it. |
| `shells/{checkpoint-made,frame-commitment,log-calls,restorable-floor,seat-roll,seal-evidence,fork-discard-fence}.json` | LIVE. They read the source of RTDB, how it calls the contract and what it does with each answer. |
| The Verus areas under `dependencies/<area>/area.json` | LIVE. A proof that mounts a contract fails to compile when the contract changes. It does not match text. |

Earlier sections name the deleted files as they were at the commits that they describe.

## 2026-12-27: heads without root bytes, and logs that begin at position 0

Logkeeper's head no longer holds the root of a database, and every log begins at position 0, the log of a fork child too.
RTDB keeps the masking position in the annex of the head.
The rules below still hold, but they read another place or promise something else than before.
No rule was deleted.

| Rule | Disposition |
| --- | --- |
| `reverse-birth` · the birth segment of every log, a fork child's too, starts at position 1 | MOVED to `writer/src/pipeline/cut_evidence/own_birth.rs`. It said that a child's segment starts one past its birth edge. |
| `restore-scales` · fork genesis opens an empty log and states the selected version of its authenticated fold; the unseated fork is recognized by its empty log and exposes the inherited version | CHANGED. The position of the parent's cut no longer tells anything about the child's log. The catalog and the version are still checked. |
| `frame-address` · every genesis is sealed at offset 0, but a fork's on a line above what the child inherits, and an import's at the point it names | CHANGED. A fork at a point was an exception. Now every fork has its own version line. |
| `r79-lineage-head` · a fork is born on its registered birth root, which names its parent cut | CHANGED. The birth root is registered before the log is created, and the head names its digest. |
| `disposal-tombstone` · an UnsealedFork ends where its log is born | CHANGED. The end is compared with position 0 and not with the inherited cut. |
| `reclaim-wiring` · an unsealed ending is a fork in the lineage that ended where its log is born; a loss durable point comes only from the end of a declared loss in the head | CHANGED. The head states a loss as the cause of its end and no longer as the basis of a root. |
| `lost-roots` · the log of a lost database goes only after its cut is recorded and its pins are released | The successor is settled by a law of its own: an ended log is retired only once its successor no longer reads it and its end is recorded. |
| `log-progress-coordinates` · log freshness compares the head of the log with the committed position | NARROWER. It also compared the masking position, which is now in the annex of the head. |
| `seal-evidence` · the Cold install checks the planned base, limit and predecessor | NARROWER. The segment has no masking base any more. The planted error for it is deleted. |
| `seal-evidence` · only the exact Resume envelope opens its prepared control digest | MOVED from `log/src/scoped_head/annex_records.rs`, which is gone, to `log/src/scoped_head/seal_preparations.rs`. |
| `seal-evidence` · kept evidence that is gone is told as missing, and other bytes under its digest as damaged | MOVED from the same file to `log/src/scoped_head/kept_evidence.rs`. It said that evidence that is gone is damaged. |

## 2026-12-27: the masking bound, parked roots and evidence after the head lost its root bytes

A segment and a checkpoint no longer name the last masking record, and a head names the root object by its digest.
RTDB gets the masking bound from its own fold, and it proves a root by reading the stored object back.

| Rule | Disposition |
| --- | --- |
| `registered-retained-roots` · masking folds nonempty pages of the sealed segment through its exact end | DELETED. The boundary does not read these pages again. Its promise MOVED to four rules: the opened root or the last masking record below the first frame starts the bound, a cold open takes it from the root, and each applied masking record advances it (`tx/src/replay.rs`), and the boundary root names it (`writer/src/pipeline/fork/boundary.rs`). |
| `registered-retained-roots` · the reopened boundary checks the signed checkpoint against the database and its sealed end; the boundary settles erasure before it derives and publishes its root | NARROWER. Both also compared the masking base of the segment, which no longer exists. The planted errors for it are deleted. |
| `registered-retained-roots` · park registration takes the catalog from the stored image and holds its object to the installed head's checkpoint | CHANGED. The head has no root bytes to take the catalog from. |
| `format-tags` · kept evidence opens only under its digest and behind the tag of its kind and version | MOVED from `log/src/scoped_head/annex_records.rs`, which is gone, to `log/src/scoped_head/kept_evidence.rs`. It named the control records of the annex, which are now inline. |
| `format-tags` · a JSON annex object is decoded only behind its tag | MOVED from the same file to `log/src/scoped_head/seal_preparations.rs`. |
| `archive-floor-coordinates` · a floor's physical boundary has its own optional field in the persisted annex, apart from its version | CHANGED. The field had a tag of its own, and the annex now has one tag for all its fields. |
| `multi-replay` · a trimmed prefix needs a published root, and only the first record of a log can name its fork basis | STRONGER. The log of a fork child began one past the cut of its parent, so a fork basis could also stand at a later floor. |
| `staging-disposal` · the unborn fence is built from the receipt that the head register answers for this retirement | MOVED. The comparison with the receipt of the order is in `log/src/scoped_head.rs`, where a new rule holds it. |
| `staging-disposal`, `terminal-disposal` · an unsealed fork ends before the first record of its own log | CHANGED. The end is compared with position 0 and not with the inherited cut. |
| `restorable-floor` · only the public head and a proven root name a checkpoint that permits a reclaim; the terminal entry checks its ending, its settled successors and the identity of each local predecessor; collection gets its database from the log whose head it used, and a damaged loss is never collected as a drop | STRONGER. The proven root, the settled successors and the refusal of a damaged loss are new. |
| `seat-roll` · the cell of a segment admits its writer only by its own write fence | NEW. The check was inline in two rules, and they now quote the call of the function that has it. |

## 2026-12-27: heads that are open, sealed or ended, and roots that are read back before a seal

Logkeeper no longer reads the root that a seal names, so RTDB stores each root and reads it back before the seal.
RTDB also keeps splits and the successors of losses in the annex of the head, and writes prepared seals and kept evidence to separate files.
The other rules of these shells were only written again for the new names.

| Rule | Disposition |
| --- | --- |
| `durable-writes` · the boundary without a writer reads the sealed segment once, for its masking position | DELETED. The boundary reads no segment any more. `writer/src/pipeline/fork/boundary.rs` is no longer an exception of `these modules read a segment beside SegmentLog::page, and none of them replays`, so that rule now refuses any such read. |
| `durable-writes` · a parked root is put by the park, a restore and the wake | STRONGER. Only `writer/src/pipeline/flush/cut_root.rs` and `writer/src/pipeline/restore.rs` put one. |
| `durable-writes` · a park cuts its root when it is settled and puts it once the seal holds that end | CHANGED. The object is stored at the fenced end and read back before the seal names it. |
| `checkpoint-made` · a wake stores the root of its head again unless a whole copy of it is stored | MOVED. No head names a root that was not read back, so a wake repairs nothing. What the rule said of the put itself stays under a new name. `terminal-successor` · a wake reads the erase ledgers before it moves the head holds that a wake reads the parked root and does not seal over one that it cannot read. |
| `checkpoint-made` · a parked root ends at its compared end; the seal of a park names the bytes, the end and the floor of its parked root; a cut root parks on its own bytes, end and floor | CHANGED. The seal names a digest and no bytes. The root must be read back, and its chain is compared too. The masking position goes to the annex. |
| `checkpoint-made` · a withdrawn writer, a recovery roll and a segment roll hand over the newest published root | MOVED. They share `newest_rooted` in `writer/src/recovery.rs`. Two new rules hold that function and the call of the segment roll. |
| `frame-commitment` · segment puncture verifies the covering root at the keeper checkpoint and starts at the segment genesis base | MOVED in part. The digest of the root is checked in `reclaim-ledger/src/collection/trim.rs`, where a new rule holds it with the two planted errors for it. |
| `fork-discard-fence` · the unborn fence is the matching receipt of the retirement derived from the child, reserved feed key and discard order | MOVED in part. The comparison of the receipts is in `log/src/scoped_head.rs`, where a new rule holds it. |
| `terminal-successor` · the staged Park cut binds the database revision root position chain and annex; the private attachment verifies the same genesis, batch and cut before preparation | MOVED from `log/src/scoped_head/annex_records.rs`, which is gone, to `log/src/scoped_head/seal_preparations.rs`. |
| `terminal-successor` · a contender cannot overwrite or borrow a different prepared Park cut | MOVED. Prepared cuts are in `log/src/scoped_head/seal_preparations.rs`. Kept evidence is in `log/src/scoped_head/kept_evidence.rs`, where a new rule holds the same promise. |
| `r60-birth` · a fork child's replay fixes its line from its birth root's cap (SHARD-v2 R60 P1 §4) | CHANGED. The log of a child begins at position 0, so its line starts there from the cut that its birth took. |

## 2026-12-27: declared change interests in place of reactions

RTDB schedules no reaction any more.
So the rules over lanes, layouts, cursors, debts, conversions, retirements and the authority of a firing have no subject.
Each of them is GONE BY DESIGN, and none was given up while its code stayed.
The earlier sections of this file still tell what those rules said and when they came.

| Shell | Rules | Why nothing holds them now |
| --- | --- | --- |
| `adapter-evidence` | 6 | The three lookup calls are gone from the wire. |
| `authz-ordered-admission` | 1 | No refusal carries a retirement. |
| `authz-wakeup-authority` | 8 | RTDB keeps no authority of a recorded commit for a later decision. The shell is deleted. |
| `floor-raise` | 3 | An interest has no cursor, so it holds no history. |
| `fold-subfolds` | 2 | The fold stores no retirement of a source. |
| `keyed-changes` | 75 | No lane, layout, cursor, conversion or repartition exists. The rules that are left hold the feed of one place and the hash range of its keys. |
| `row-addresses` | 1 | No feed is divided between lanes, so no erase is told to another one. |
| `wakeup-debt` | 15 | No debt is counted. The deadline table and its listings are the only account of what is armed and fired. The shell is deleted. |

The rules by name:

- `adapter-evidence` · An enrollment sends the exact firing with a present empty host cursor
- `adapter-evidence` · The lane read decodes the host before consulting the keyed firing route
- `adapter-evidence` · The layout lookup binds the writer read to the supplied database and wakeup
- `adapter-evidence` · The same scoped layout supplies the released cut generation count and witness
- `adapter-evidence` · The scoped writer returns the matching lane or member answer and preserves typed history loss
- `adapter-evidence` · The writer must report the erased reason and exact frontier
- `keyed-changes` · a series retains the ordinary signature and joins the edit floor to the history floor
- `keyed-changes` · exact pending authentication requires a fired slot with the supplied UUID (R74)
- `authz-firing-gate` · C1 only the recorded revision's verified preimage decides configured withdrawal, and drift is definite
- `authz-firing-gate` · G4 an observation behind the Submit's own admission withholds
- `authz-firing-gate` · G4 an observation covers only the same authority at or after the admission
- `authz-firing-gate` · L13 the structural lane check refuses a stale arm before the gate
- `authz-firing-gate` · L14 the gate runs after the exact-retry dedupe and before any arm is judged
- `authz-firing-gate` · L15 a family erase resolution is an owner order recognised from its record, not as a sweep
- `authz-firing-gate` · L15 a masked source is decided from its mask fact before its admission
- `authz-firing-gate` · L15 a member checks each matching transaction for masked events before authority
- `authz-firing-gate` · L15 a series source whose committed sample is erased is masked
- `authz-firing-gate` · L15 masked and absent sources retire and owner orders are live, decided by data
- `authz-firing-gate` · L16 a fresh slot starts member progress at the commit that created it
- `authz-firing-gate` · L16 a restore takes member progress from the selected wakeup cut
- `authz-firing-gate` · L16 every consume passes member progress in its own commit
- `authz-firing-gate` · L2 the retirement set is exactly the retire-class sources
- `authz-firing-gate` · L3 a busy custody read withholds before any observation
- `authz-firing-gate` · L3 withhold dominates retire and only an all-live prefix judges the arm
- `authz-firing-gate` · L5 one observation decides every recorded source
- `authz-firing-gate` · L5 one observation decides every recorded source of a gated decision
- `authz-firing-gate` · L6 a keyed range without a source needs a complete cut over a signed line
- `authz-firing-gate` · L6 a non-keyed prefix is found by the postings of its place, one seek for each commit
- `authz-firing-gate` · L6 a non-keyed range is judged only over a signed line
- `authz-firing-gate` · L6 a retired source never returns on its lane's feed
- `authz-firing-gate` · L6 a retired source never wakes its lane
- `authz-firing-gate` · L6 a series range is found by every edit that the head retains in it
- `authz-firing-gate` · L6 no keyed lane over an instant series reads as one without a change
- `authz-firing-gate` · L6 the sealed prefix skips retired sources
- `authz-firing-gate` · a clock refusal leaves the sources and retry slot untouched
- `authz-firing-gate` · a firing can consume each record that is applied before it, with or without a batch
- `authz-firing-gate` · a gated refusal is decided as the recorded refusal with no arm judged
- `authz-firing-gate` · a loss is asked over the facts of the line and the range of the caller
- `authz-firing-gate` · a loss is stated only where the gate judges it
- `authz-firing-gate` · a lost-key re-decision dedupes and gates again
- `authz-firing-gate` · a mask ends no arming of a wakeup slot
- `authz-firing-gate` · a mask wakes the wakeups of its places in its own append
- `authz-firing-gate` · a non-keyed source retires nothing
- `authz-firing-gate` · a restore asks for the rows and the series that the wakeups of its cut followed
- `authz-firing-gate` · a restore names each row under a mask that had a version at its cut
- `authz-firing-gate` · a restore tells every enrollment where a retired erase names no row
- `authz-firing-gate` · a retained frameless sources-retired receipt replays as its recorded re-evaluate refusal
- `authz-firing-gate` · a row that a mask takes wakes every lane of its place, since no address names its lane
- `authz-firing-gate` · a wakeup observes the series edits of a commit beside its row effects
- `authz-firing-gate` · a withdrawal that gives nothing up is refused before its append while work is owed
- `authz-firing-gate` · a writer key names the slot whose mask is looked up, or the source is refused
- `authz-firing-gate` · a writer without the cell's authority fails closed
- `authz-firing-gate` · an erase that takes a sample wakes the wakeups of its place
- `authz-firing-gate` · an exact erase that reached a version signs its ledger entry
- `authz-firing-gate` · both consumes start their judged part after the stated loss
- `authz-firing-gate` · drift answers the definite drift refusal and retires nothing
- `authz-firing-gate` · each authority class keeps its gate class
- `authz-firing-gate` · every serving node's writers decide through the cell's firing authority
- `authz-firing-gate` · lost history is passed only by the exact statement of its caller
- `authz-firing-gate` · member progress comes from the same root whose wakeup slot was quiet
- `authz-firing-gate` · missing history is refused and never reads as an empty range
- `authz-firing-gate` · no wakeup fires for a row whose erase left its rows in the ledger
- `authz-firing-gate` · no wakeup of a placed database is judged from the home's line alone
- `authz-firing-gate` · only a frameless refusal can invoke the answer projection
- `authz-firing-gate` · only the requested wake names the predecessor checkpoint
- `authz-firing-gate` · only the test authority repeats a supplied class for each source
- `authz-firing-gate` · the append ends no owed work that its withdrawal did not give up
- `authz-firing-gate` · the append of a mask reads the enrollments that it wakes
- `authz-firing-gate` · the authority judges the labels of series edits too
- `authz-firing-gate` · the authority receives the recorded subsequence in source order with the original firing and labels
- `authz-firing-gate` · the gate's refusal is a frameless entry with no metadata and no effect
- `authz-firing-gate` · the projection is decided from the receipt alone
- `authz-firing-gate` · the reason of a loss is read from the head and keeps its name
- `authz-firing-gate` · the retirement refusal is the recorded re-evaluate conflict
- `authz-firing-gate` · every TxStatus answer projects a sources-retired refusal
- `authz-firing-gate` · every submission projects the same decision at the answer boundary
- `authz-firing-gate` · the original birth directory projects the same held answer
- `authz-firing-gate` · the fresh answer and an exact retry project a sources-retired refusal
- `authz-ordered-admission` · a wakeup retirement rides only the frameless sources-retired refusal
- `authz-wakeup-authority` · FORBID wakeup authorization reads no client tag
- `authz-wakeup-authority` · configured write coverage needs Write and every written label
- `authz-wakeup-authority` · each decision class keeps its answer: revoked and lagging are classes, anomalous is an error
- `authz-wakeup-authority` · only the recorded policy preimage decides configured write coverage
- `authz-wakeup-authority` · only the recorded policy preimage withdraws a configured or development grant
- `authz-wakeup-authority` · the recorded actor, grant and withdrawal all reach the compiled wakeup decision
- `authz-wakeup-authority` · wakeup advancement uses one authority stream and incarnation
- `authz-wakeup-authority` · wakeup authority is bound to the exact authenticated event and birth
- `floor-raise` · a capped hold reads the matching checkpoint at zero floor and propagates missing evidence errors
- `floor-raise` · the live hold comes from the current local log and its observed head
- `floor-raise` · the parked hold checks both retained deadline roots on the observed lineage and version window
- `fold-subfolds` · retirement readback pairs both policy fields and validates every lane
- `fold-subfolds` · retirement source uniqueness uses both cursor coordinates and the previous hash
- `fork-wakeup-version` · single stream fork wakeups select the inherited version of the registered image
- `fork-wakeup-version` · the child opens only the last wakeup checkpoint through the inherited version
- `keyed-changes` · CheckFiring requires its explicitly supplied consumed cursor
- `keyed-changes` · CheckFiring validates the retained prefix under the exact pending guard
- `keyed-changes` · Submit admission validates every decoded wakeup edit, Repartition among them (R74)
- `keyed-changes` · a birth keeps the wake and the start of each keyed lane that owes a change under the layout that it opens
- `keyed-changes` · a changed read cut discards the earlier captured wakeup keys (R74)
- `keyed-changes` · a firing cursor ends in a live window and cannot authenticate an empty prefix
- `keyed-changes` · a guarded lane advance ends the exact pending firing in its staged cursor and slot publication (R74)
- `keyed-changes` · a hosted owner page seeks each constituent cursor and stops at its last examined matching receipt (R74)
- `keyed-changes` · a keyed lane must read under a live pin covering its least advanced frontier (R74)
- `keyed-changes` · a keyed owner seeks from the stricter lane or transport frontier (R74)
- `keyed-changes` · a keyed owner seeks only the requested key selector's namespace (R74)
- `keyed-changes` · a lane edit derives its selector range and initial frontier from the authenticated enrollment (R74)
- `keyed-changes` · a lane guard compares the exact cursor revision before an ordered edit (R74)
- `keyed-changes` · a lane owes an erase that names no lane until its frontier passes the commit (R74)
- `keyed-changes` · a lane passes the birth only by the proved step
- `keyed-changes` · a lane tests a receipt against its own exclusive hash window (R74)
- `keyed-changes` · a lane without an owed change still owes the newest erase that names no lane and that its wake observed (R74)
- `keyed-changes` · a replacement arms only successors with matching work after their own frontier (R74)
- `keyed-changes` · a retired prefix reports a definite mutation refusal even after handoff
- `keyed-changes` · a sealed layout guard compares authenticated predecessor layout and authority (R74)
- `keyed-changes` · a signed put and delete retain the bound column coordinate (R74)
- `keyed-changes` · a successor due finds its newest receipt by a bounded back seek (R74)
- `keyed-changes` · a wake owes the exact loss seen from the retained frontier
- `keyed-changes` · a woken lane without a named change still hears of the loss that its wake has seen
- `keyed-changes` · an active declared key covers Changes only since its enrollment (R74)
- `keyed-changes` · an advance applies the monotone frontier only inside the lane (R74)
- `keyed-changes` · an advance that leaves a part of a loss behind wakes its lane again
- `keyed-changes` · an embedded birth keeps the wake and the start of each keyed lane that owes a change
- `keyed-changes` · an embedded erase that names no lane wakes each lane of the place (R74)
- `keyed-changes` · an erase is signed for a column only under the one value of every image that the row showed, or of the newest put that it takes alone (R74)
- `keyed-changes` · an exact erase signs the ledger and repair routes before folding the receipt index (R74)
- `keyed-changes` · an idle lane passes no wake of an older layout
- `keyed-changes` · an ordered put guards the declared key before changing the arm overlay (R74)
- `keyed-changes` · canonical widths route each hash to exactly one derived lane (R74)
- `keyed-changes` · conversion coalesces only owed receipts in canonical successor lanes (R74)
- `keyed-changes` · conversion reserves successors before the head CAS (R74)
- `keyed-changes` · conversion retires only the exact old generation and coalesces current slots (R74)
- `keyed-changes` · conversion seeks from each exclusive window of surviving history (R74)
- `keyed-changes` · embedded boundary postings use the shared exclusive lane frontier (R74)
- `keyed-changes` · embedded due processing converts superseded armed and pending wakes before ordinary firing (R74)
- `keyed-changes` · embedded firing requires an owed retained posting through its exact bound
- `keyed-changes` · embedded registration opens the current lane owned by the enroller (R74)
- `keyed-changes` · embedded rewind keeps superseded slots at their checkpoint addresses (R74)
- `keyed-changes` · fired conversion is supplied by a bounded old-generation durable range (R74)
- `keyed-changes` · firing lookup uses the shared exact pending-event test (R74)
- `keyed-changes` · keyed candidates use original positions and the ordinary visibility and mask projection (R74)
- `keyed-changes` · layout views clip every run without replacing its exclusive cursor (R74)
- `keyed-changes` · live keyed Changes requires certified history and the current bound lane (R74)
- `keyed-changes` · one reserved deadline checkpoint holds both successor guards and successor dues (R74)
- `keyed-changes` · only a canonical lane of the selected checkpoint layout reopens under the marker (R74)
- `keyed-changes` · only a keyed lane with a pending wake holds history
- `keyed-changes` · only the commit that wakes an idle lane moves it up, in the reservation of its wake
- `keyed-changes` · only the exact event of an older wakeup generation converts (R74)
- `keyed-changes` · owner checkpoints rebuild keyed postings and drop them with their signed receipt (R74)
- `keyed-changes` · persisted rewind keeps superseded slots at their checkpoint addresses (R74)
- `keyed-changes` · place progress materializes in the posting reservation and keeps its seed (R74)
- `keyed-changes` · repartition guards and replaces only the by-ID layout (R74)
- `keyed-changes` · restore preserves progress and changes the layout generation without reusing its guard (R74)
- `keyed-changes` · retired wakeup sources have a distinct typed refusal
- `keyed-changes` · selected Submit lane commands carry their decided receipt index into the reserved append (R74)
- `keyed-changes` · signed keyed observations settle at their current lane addresses (R74)
- `keyed-changes` · the append reserves the deadline roots produced by its lane edit (R74)
- `keyed-changes` · the embedded decision replaces predecessor cursor and dues in one state (R74)
- `keyed-changes` · the embedded predecessor gives the ordered judge the keys bound by its registry (R74)
- `keyed-changes` · the hosted predecessor binds declared keys from the captured deadline register (R74)
- `keyed-changes` · the layout image binds the read cut and owner to the named generation and count
- `keyed-changes` · the owner posting seek stops at the exact inclusive receipt or complete cut
- `keyed-changes` · the private canonical request retains the checked cursor
- `keyed-changes` · the restored layout checks its lane count and visibility at the witnessed cut
- `keyed-changes` · the selected keyed enrollment supplies same-arm receipt coordinates (R74)
- `keyed-changes` · the wire keyed selector cannot fall through to ordinary Changes without certified routing (R74)
- `keyed-changes` · the writer checks prefix retention and owed firing bounds at its accepted predecessor
- `row-addresses` · a lane page looks for the erases of its rows that another lane is told of
- `wakeup-debt` · a fork routes the resulting slots through the debt-maintaining fold
- `wakeup-debt` · a restore routes the rewound slots through the debt-maintaining fold
- `wakeup-debt` · conversion retires the superseded slot and stages its successor rows in one fold
- `wakeup-debt` · embedded slot replacement and retention update the captured projection and restore rebuilds it
- `wakeup-debt` · every wakeup-purpose slot projects into its exact table, enrollment and place including ordinary and superseded keyed addresses
- `wakeup-debt` · hosted admits unrestricted visibility before reading and rechecks the database's scope before delivering
- `wakeup-debt` · hosted checks live custody and returns the same slot root and cut that supplied both states
- `wakeup-debt` · hosted reads the exact count and at most one first due at the same slot root through the shared observation
- `wakeup-debt` · legacy coverage is built from the same authoritative slot projection before count edits
- `wakeup-debt` · no missing counter certifies zero for an uncovered legacy enrollment
- `wakeup-debt` · retiring the minimum clears its due entry and equal dues keep separate slot addresses
- `wakeup-debt` · the due seek takes the first entry within the exact place prefix
- `wakeup-debt` · the persisted fold applies debt edits to the same slot root as the slot replacements
- `wakeup-debt` · the wire cut uses the database identity and cut of the selected holder
- `wakeup-debt` · embedded admits unrestricted visibility and uses the same bounded exact-place observation

## Timers of a repeated restore on the scoped log

The former `inherited-restore` check on `Ask::Keeps` decided whether this pool owed timer work.
Both answers led to `Shown::Rewind` in the old `AnswerRun`.
The receipt survives a pool move.
Under `spec/history.allium` the restore record decides the order and a repeat reads its receipt.
The writer arms row expiry and index activation before appending that record.
`inherited-restore` requires `hold-private-rewind` for that ordering and for settlement before the due reads the head.
It requires `pool-due-move` for the placement read, handover and dispatch of both kinds of timer.
The executor passes the current head to the dispatch functions of `w9_cilq_steps` and propagates a failed read.
An ended database cannot be woken by row expiry or have its index activated here.

## Cold restore evidence on the scoped log

The first batch of a new segment no longer identifies a restore.
Under the cold restore rule in `spec/history.allium`, a root publication or a beacon can precede the marker on the same log.
`r79-restore-certificate` requires `frame-commitment` to bind the opening to the database, physical position and committed header.
It requires `restore-receipt-coordinates` to follow that opening from the retained packet through the wire receipt and compare the successor's pool and cell and the record digest.
The adapter checks strict physical order and a 32-byte root, then compares the signed versions and cap time with both cuts.
The writer separately checks that the stored scoped receipt names the immediate predecessor of the marker as its source end.

## Keeper time for sealed reads

The scoped log replaced the fleet clock bounds that `answer-guard` checked before encoding a sealed page.
Opening the sealed view now requires a fresh keeper sample from the reader's pool.
The log converts that sample to a finite interval, rejecting overflow and the reserved upper endpoint.
The lower bound determines whether the retention hold has expired.
After bounding the encoded page, the adapter confirms the hold again before release and discards the work if confirmation fails.

## Time evidence of a prepared write

| Prior law of `group-commit` | What enforces it now |
| --- | --- |
| `caller and refresh use the same authority and read budget`, its parts on a stamp that preparation or refresh takes | RETIRED with `witness_time`, `RefreshCohort` and `PreparedWitness`. No preparation carries time. `window-pending` holds that every write is witnessed by the keepers and that a closed group shares only its own window under the same seat and epoch. The law keeps the authority, the visibility, the writer epoch and the one read admission of both paths. |

## ConfirmScopes test coverage

The mixed directory batch test calls `verbs::confirm_scopes` under `#[cfg(test)]`.
`authz-read-release` requires that guard and follows each decoded database through scope validation, optional recovery coverage, directory release and the ordered batch.
Coverage requires a verified latest cut for the same cell and database with no fence on the view.
A failed release replaces the entire entry with a refusal that carries no coverage, birth or audience salt.

The scoped log change removed the separate regional replacement check in `directory::confirm_scope`.
A fenced view suppresses coverage but does not refuse the scope itself.
The test helper therefore supplies no evidence that a production caller can renew permission to serve held rows after regional replacement.
Any production implementation needs its own regional authority check and a binding to the shipped call path.

## Decisions, claims, tenures and image suffixes on the scoped log

The scoped log and later extractions moved what these laws read. No law is deleted.

| Rule | Disposition |
| --- | --- |
| `read-consistency` · ordered Submit and Publish lower a literal union | REBOUND to `tx-derive/src/model.rs`, where `typed_request` now stands. |
| `group-commit` · a stale receipt skips only its own order; a missing round yields its own read credit | REBOUND without the invalidation of the group clock. No member carries a provisional ordered sample any more: every group time comes from the writer's own witness under the same seat and epoch. |
| `group-commit` · a group that names claimed objects | REBOUND to the database log as the time source and to the ticket that `prepare_send` returns. |
| `group-commit` · a wait for room ends when the writer is asked to leave | REBOUND. The wait is now the landing of a sent batch. A batch that landed wins; a writer that is overdue to leave closes its seat and leaves the outcome unknown. A second law keeps the whole landing wait and its restart once no command stands. |
| `root-chain` · an image suffix extends the chain; `recovery-certificate` · an image with an erase | REBOUND to `Committed::apply`, which takes no log. |
| `root-chain` · the anchor starts at the newest root's chain | REBOUND to the renamed floor of the state. |
| `recovery-certificate` · a writer tenure is stated only from a verified checkpoint | REPLACED. A statement comes from a packet that the log verified as committed, and names the epoch and the positions of that packet. |
| `recovery-certificate` · recorded and read tenure statements pass the same check | REBOUND to the contracted `tenure_holds`. |
| `standing` · Resume cannot complete using a different held grant or an old epoch | REPLACED. A held seat answers only while the observed record names its tenure at its writer epoch. |
| `seal-evidence` · a subscription reports an end by its version | REBOUND to `cut`, which converts each reported position. Its part on a held seal is RETIRED: the event carries no seal, which `peer/watch.proto` allows. |

## Restore markers on the writer's frame chain

The former `root-chain` law looked for a restore that linked a single frame directly to a parked root.
The writer now flushes its current frontier, names the registered root in the restore marker and lands that marker as a control record.
The intervening frames matter because the registered root can precede the marker by more than one position.

The replacement laws follow the marker from the flush to the accepted group and require the sent record and the applied frame to carry the same digest.
Publication applies the group to the existing prefix, where the reread law binds the tail's exact digest and passes it to the chain.
A new position must immediately follow the chain tip to extend it.
The existing scan laws cover reconstruction from the newest root when a digest window is missing.
A park computes the chain through its end, and publication requires the chain to cover the root's exact physical position.

## Exact evidence for a stated cut

The former `seal-evidence` span check treated the version of a cut as a physical log position.
A covering seal could reach that position without opening the frame that states the version.
Now `fields::sealed_at` accepts absent evidence when both fields are absent and rejects either field alone.
When evidence is present, only an Exact seal with an inline genesis and a frame can pass.

The replacement laws follow the payload, index and tags into the named segment.
They require the index to select a member of a nonempty batch inside the segment and the opening to authenticate at that member's position.
The `frame-commitment` dependency binds the payload, tag membership and signature check to that same batch.
The service compares the database from the genesis and the version projected from the authenticated header with the requested cut.
This check alone does not establish that the cell certified the writer.

## Laws whose text moved into named steps

These laws read text that a later extraction renamed or moved.
Each keeps its meaning, and no law is deleted.

| Rule | Disposition |
| --- | --- |
| `pool-due-move` · a request for dues is judged for a live member of the asking pool; `authz-read-release` · a peer terminal read is minted only for an admitted seal | REBOUND. The answer carries the writer's hold as `Box<dyn WriterHold>`, which `InUse` implements. The order of admission, dispatch, write and release is unchanged. |
| `authz-read-release` · a gRPC channel takes its one authenticated stream once | REBOUND to the contracted `initial_stream` and `take_stream`. |
| `global-expectation` · publication assembly carries one agreed incarnation | REBOUND to the contracted `agree_incarnation`. |
| `window-pending` · the session binds the supplied statement timeout | REBOUND to the contracted `statement_budget_ns`. |
| `window-pending` · each monotonic interval is consumed once | REBOUND to the contracted `wait_completed`. A cancelled wait returns before the elapsed time is sampled and charged. |
| `window-pending` · the statement timeout, the planned wait and the charge of a completed wait | SPLIT at the contracted `submission_budget`, `plan_retry` and `charge_wait` of `session/src/txn/key_step.rs`. The caller laws hold what is passed to each step, and three new laws hold what each step does with it. |
| `window-pending` · the session binds the supplied statement timeout | REBOUND to the contracted `SubmissionKey::initial_budget`. The law holds the timeout that the constructor passes, and the key horizon and timeout that `initial_budget` passes on. |
| `authz-receipt-birth` · a client's key leaves its call only as a digest under its own horizon, of its own kind | REBOUND to the contracted `SubmissionKey::ledger_parts`. The law holds the pair of identity and kind, and that `ledger_key` digests that pair. |
| `suspension` · the append guard checks the exact recorded effect kind | REBOUND to the public `kind` and `commits_beyond_erasure`. |
| `temporal-adapters` · the default interval spans all representable times | MOVED to `value/src/time/interval.rs`. |

## Writer quota on the scoped log

The old `quota-backstop` law read the quota from the writer takeover result.
The scoped log returns a writer without that configuration.
The serving node now supplies the published pool quota when constructing its database opener.
Two new laws follow that quota through the opener and into the writer options alongside the unpublished limit.
The writer law requires a typed refusal below the limit before the seat can be leased.
The startup check remains independent.

## Births and tenures judge no kept evidence

On the scoped log the packet that holds a birth and the packet behind a tenure are verified by the log itself.
Neither `cell/src/head_access.rs` nor `dr-recovery/src/family_head/recovery/witness/tenure.rs` calls a kept form of Logkeeper's evidence any more.
Both files are no exceptions now, so the rule over all crates refuses such a judgment there, and their own rules on "no other function" go with the exceptions.

| Rule | Disposition |
| --- | --- |
| `kept-evidence` · `signed_binding` judges kept evidence | REPLACED. `inherited-restore` holds that the kept birth packet is verified for its own database at the birth position. The new rule holds that the binding is refused unless that birth states this database and the recorded terms. |
| `kept-evidence` · `verified` judges kept evidence; a tenure is stated only after its committed checkpoint verified for the same hold | DELETED with `TenureStatement::verified`. `recovery-certificate` holds that a tenure is stated only from a packet that the log verified as committed, with the epoch and the positions of that packet. |

## The due of an unfinished restore

A restore used to hide the head behind a mark, and a due of its own finished the restore or took the mark back.
The scoped log has no such mark: the restore record is in the log or it is not, and `spec/history.allium` gives a restore no due.

| Prior law | What enforces it now |
| --- | --- |
| `hold-private-rewind` · a restore that stays unfinished for an hour tells an operator with the last error | RETIRED with the due and its metric. `hold-private-rewind` holds that a due settles a committed restore before it reads the head. A settlement error fails that due, and `RtdbDueOverdue` tells an operator of a due that keeps failing. |

## Recovery keeps the tip of its log

The scoped log settles each claim itself, so a recovering writer no longer walks the resolution of a segment.
It asks what became of its claims, reads the tip, and keeps that tip only where it holds what the writer acknowledged and what landed.

| Prior law | What enforces it now |
| --- | --- |
| `control-writer` · writer recovery consumes each exclusive operation before asking for the next | RETIRED with `Resolution` and its loop, and the shell with its only law. `group-commit` holds that recovery settles the opening writer before it adopts a generation, that a pending settlement blocks recovery, and that the seat removes a claim only after a decisive settlement. `append-witness` holds the whole order of the recovery, with the check of the seat before and after the replay. |
| `funded-clock-range` · recovery keeps the fresh head against the acknowledged end and the recovered installation (Verus cursor::kept) | REBOUND to `Tip::recovers`, which takes the furthest landed claim in the place of the installation. The law now also holds that a tip below either end stops the writer for good. |
| `funded-clock-range` · a replay resumes the sequencer above the decided versions and the next log position above both | REBOUND to the serving head that `serve_recovered` names once. |

## Segment boundaries, parked heads and fork parents on the scoped log

The backend of the log owns segment rolls, and a fork reads its parent through a reader.
So a writer owes no record at a roll, and no fork compares two seals of one terminal batch.

| Prior law | What enforces it now |
| --- | --- |
| `group-commit` · the first record of a continuing segment is its boundary cut or a fork's genesis | RETIRED with `SegmentStart` and `require_segment_start`. `boundary-basis` holds that only a writer at an unwritten birth root appends a genesis, that a fork's genesis matches its registered cut, and that a boundary cut follows its named end on replay. `n1-idle-floor` holds that a genesis is alone in its batch. |
| `seal-evidence` · a parked fence answer verifies against trusted keeper identities offline | REPLACED. A parked head is shown with the writer's seal or with none, and one backed by a fence is refused. The new rule holds that the head stands at the end of its log and that the batch of a shown seal ends there. `batch_end` verifies that seal, under the rule beside it. The offline check of a fence stays in `frame-evidence`, under its own rule. |
| `seal-evidence` · a fork authenticates both terminal batches when their commit claims differ | RETIRED with the parked seal of a fork's parent. `database-runtime` holds which reader a fork opens its parent through. |

## Refusals of session admission

`request_result` and `context_result` choose the refusal that a caller hears, and the two laws on their callers follow them.
Each function has a rule of its own: `authz-deny-by-default` holds that only a read-only refusal is told as it is, and `change-feed` that a refused read context keeps its reason.

`request_source` chooses between a capability and the configured grants, and `release_delivery` withholds a feed answer whose last check failed.
The laws on their callers follow them, and each function has a rule of its own.
`authz-deny-by-default` holds that a refused capability never falls through to a configured grant, and `change-feed` that an answer leaves only when the check after its read passed.

## Takeovers of a log that contradicts itself

| Law | What became of it |
| --- | --- |
| `tenure-fences` · every takeover seal reports a contradicted fence before it answers the refusal | REPLACED, and the behaviour is back in the source. `78767b8ebc` removed the report together with the hot seal. A takeover goes through `take_log` now, whose refusal is `IntegrityFault` where the evidence of the log proves no single history. The new rule holds that exactly this refusal raises an incident before the caller hears it. |
| `seat-roll` and `terminal-successor` · takeover adopts a returning log and opens a writer otherwise | REBOUND. Both also hold that the refusal passes the report. |

The `tenure-fences` incident rule follows the seat from `take_seat` through write admission in `Seats::take` to `take_log`.
Its mutations bypass admission, open a writer outside the reporting helper, or send a returning or ordinary log down the wrong branch.

## The birth copy that a trim owes

| Law | What became of it |
| --- | --- |
| `inherited-restore` · disposal never drops a forked genesis without a durable birth copy | REBOUND. The birth is the first record of its log, and the archive keeps its packet, so no step copies it apart any more. A trim of a parked log needs the archive's account of the whole history. The contract of `whole_through` (Verus area `seal_index`) says that an index that let nothing go gives that account only if its first pack holds the birth or starts at the first record. The trim of a running writer stops at the first record from the birth on that the archive lacks. The rule holds both, and `restore-chain` and `restorable-floor` hold that each trim asks. The birth pack leaves the archive only below a raised floor. The standing keeps the birth that its seat recorded, under the rule beside this one. |

## Claims on a follower's cut views

The cold follower law of `view-cache` follows the scoped pool log through both the seat and the cut views.
It requires the follower to open the pool claim service before use and to pass that service and the cell's control records to the views.
Three companion laws require recorded and live seats to ask for a claim and propagate a refusal for the database and tip they ask about.

## Session floor installation

The portable image law of `scoped-progress` used to stop at the call to `restore_progress`.
It now follows the incoming floor through the merge with the session's current floor and the charge for the merged entries.
The session installs that floor only after restoring the preparations and settings can no longer fail.
For direct updates, the shell follows the authority check and charge into `charged_floor`, where a refusal must leave the held floor intact.
An invalid await token must return its decoding error before the setter can clear the floor.

## Session floors after a restore

The `view-cache` rule used to match the definition of `names_undone` and the call to `forget` even if the session ignored the predicate.
It now follows the held floor through placement and requires `released_cut` to apply the predicate to that cut.
Only a `CutUndone` refusal naming its position permits removal of the attached database's entry.
The session charges the remaining entries before replacing its floor, so a failed charge leaves the original floor in place.

## Exact replica grants

The capability law of `exact-replica-admission` follows both authorization paths into `release_step::replica_grant`.
Only an absent capability selects the configured account.
A capability for another cell and a refusal of either grant both reach the caller as `catalog_not_admitted`.
The scoped right law of `authz-deny-by-default` follows the same step and holds that the admission carries the granted authority.

## Session attachment before release

The scoped right and receipt projection in `authz-deny-by-default` establish how the session constructs an admission.
The release rules follow that admission through `check_still_attached` and `attached_admission`.
The `capability-use` rule connects the attachment check to the current authority.
Both `grant_check` and `attached_admission` must propagate its refusal before the caller can use the admission.

## Exact mirror positions

The mirror law of `log-progress-coordinates` requires a typed position in both the retained state and the returned view.
Previously the parameter of `VerifiedExactState::capture` could satisfy the rule even if the stored field lost its type.
Separate mutations change each field to a raw integer.
The writer's obligation to record a served claim before publication remains open.

## Embedded journal admission

The append law of `embedded-wal` used to start at `decision.next()`, after the journal limit check.
It now follows the entry through `append_body` into the decision for the successor version.
The transaction path supplies the removal flag to the image limit decision, while every entry must fit the journal limit.
The checkpoint rules follow the base, write, table and stream comparisons into the four decisions contracted in `w32_c01_steps`.
When a comparison fails, the incremental path returns `None` and publication measures the successor before appending.
The accounting rules follow the helper calls into the byte calculations for answers, signed addresses, batches and staged events.
An index entry from another version, a repair of an uncovered section or an event that fails the lineage retention check forces exact measurement.
The exact path measures the captured snapshot and keeps the stream layouts from that capture.
These checks do not prove that the byte bound covers every serialized image.

## Replica wakeups, single offers and repeated family readings

The replica turn samples follower state, subscriptions and deadlines before selecting a wakeup.
`replica_step::wakeups` disables all four log wakeups after regression or end and suppresses certified hints during retry.
Commands and the unread deadline remain independent.
`progress_read` renews the age of a prefix only after a successful head read.
On failure it preserves the error unless the replica holds an unregressed committed prefix of an ended log.

The register exchange sends each offer once.
`answer_step::offer_reply` preserves the returned tag or failure and distinguishes a definite refusal from a lost reply.
Only the lost reply asks the shell to read back the write before the exchange can decide whether to retry.

A family walk spends a round on repeated list or read work.
`readings_step::repeat_round` returns the next count or refuses with the first database still due at exhaustion.
The shell stores a count only on success.

## The split session shells

Each law below quoted one body that is two functions now.
It still requires both bodies, and it requires the call that joins them with its arguments.

| Law | What it joins now |
| --- | --- |
| `multi-replay`: only a definite comparison attests a taken key, and a stopped turn sends nothing | `submit` with `receipt_or_fate` and `sends_again` |
| `multi-replay`: resumable requests stop on an uncertain status before resolution | `Attempts::decided` with `admit_round`, `probe_status` and `heed_status` |
| `session-state`: only a typed key loss carries the key loss marker | `loss` with `unnamed_loss` |
| `session-state`: token checks and issuance share the cut and history of the same read | `build_captured_admission` with `admitted_history` and `captured_token` |
| `invisible-name`: held egress waits only for its producing placement | `delivering` with `reopened_producer`, `replacement` and `reopen_settled` |
| `view-cache`: replay binds the actual log producer and the transaction guard keeps its base | `open_captured_context` with `open_transaction_context` |
| `view-cache`: both session paths check their sole durable partition before token issuance | `build_captured_admission` up to its call of `captured_token` |
| `window-pending`: each monotonic interval is consumed once and a completed wait charges its full request | `execute_action` with `slept_through` |

## The split maintenance shells

Each law below quoted one body of a merge that is two functions now.
It still requires both bodies, and it requires the call that joins them with its arguments.

| Law | What it joins now |
| --- | --- |
| `erasure-removal`: the closed-unit predicate runs in every merge under a mask that closes a unit | `unmasked_rows` with `mask_leaves` |
| `erasure-removal`: mixed compaction selects a mixed position layout when input layouts differ | `merged_schema` with `output_positions` |
| `erasure-removal`: a carried section names no erased version | `read_carried` with `carry_input` and `route_section` |
| `held-image-erasure`: K11 persists the shared operation using the held attachment selection | `unmasked_rows` with `mask_leaves` |
| `fold-subfolds`: a merge judges a row behind a drop before the rows of one time meet | `living_rows` with `undropped_rows` |
| `signed-slice-replacement`: a row an archived run holds keeps every version | `deal_rows` with `kept_whole` |
| `section-coverage`: compaction opens each selected run or discards the partial input before repair | `carry_sections` with `supplied_by_all` and `read_carried`, and that with `unless_closed`, `empty_runs`, `carry_input` and `route_section` |

## Composition laws of 2027-01-01

Everything in this section is implemented and contracted, and awaits solver verification.
It was written by reading: this section records no run of Verus, Lean, TLC or Cargo.

| Commit | What the code decides now | Law | What stays open |
| --- | --- | --- | --- |
| `bf3ae35e13` | `stamped::after` gives the writer's next position, and refuses a group that leaves no position after it. | `AppendedFrames.fits`: no written frame, nor the position after it, reaches `2 ^ 64`. | No link area compares Lean's `after` with the Rust one. |
| `15c890d081` | `Committed::require_folded` compares a prefix that a read brought past the writer's own group with that group by digest, through `packet::holds`. Another digest, or none, withdraws the writer. | `AcknowledgedFold.acknowledged_fold`, with the control `positions_are_not_enough`. | `CertifiedRoot::of` still compares positions alone. No test drives a writer whose prefix passed its own group. |
| `a116dd0225` | `joins::ask_first` and `AskedRoots::finish` let an erasure receipt out only after each pending root of the first reading and each pending or owed root of the later one was judged, with no failed audit unanswered. | `ReceiptRoots.emitted_receipt_leaves_no_row`, with the control `a_receipt_over_a_running_job_leaves_a_row`. The `predicate-erasure` and `purge-receipt` patterns over `judged_roots` follow the code. | No proof joins the running erasure to the steps of the model. |
| `edf27e502a` | `first_to_hold` names the pin that keeps the oldest history. | `HeldVersions.held_stays`: after a raise clamped to the oldest hold, collection deletes no version that an active hold covers. | That the writer clamps against every live hold of its head is a premise. |
| `d146f387f0` | `filter::meaning::selected` keeps a row exactly where the filter is true of it. | `a_live_row_is_selected` and `a_row_that_ends_in_the_window_is_selected` in Verus area `filter_meaning`. | `Denotes` and `PlaceClosed` of Q11 (B32) are still missing for the index, scan, overlay and cell code. |
| `af141ebcd4` | Control answers `Empty` for a pool only when its index was read from its start, named no database, and nothing else needs the pool. | `none_listed` and `holds_nothing` in `cell/src/control/pool_databases_step.rs`. | No operator RPC asks this yet, so B4/B41 stays open. `retire_route_pool_at` refused a pool in use before, and still does. |
| `3c273ac369`, `090751226f` | `rtdb-arrow-ipc` decides types, unions, dictionaries and framing in contracted rules. | Verus areas `decoder_counts` and `decoder_types`. The census holds the crate to the kernel tier instead of trusting it. | Its remaining functions without a contract are reviewed shells. |
| `4bd013f3e5` | No Rust changed. | The TLA+ models `WriterReclaimCompaction` and `PoolMemberWriteFence`, with a control for each dropped guard. They bring `verification/tla` to 25 modules. | A model is not linked to the Rust that it describes. |
