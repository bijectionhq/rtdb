# Shell Law Audit (`ec352c5cfc` and `d3b8d044b9`)

## Live shells

What each shell requires and forbids today, and the crates it reads.
Every section after this one records what became of an earlier law at the commit it names. It does not list the live laws.

<!-- begin index: live-shells. verification/rtdb/proof_index.py --write renders it from verification/rtdb/shells/*.json. Do not edit it by hand. -->

| Shell | Required laws | Forbidden forms | Structural checks | Reads |
| --- | ---: | ---: | --- | --- |
| [`adapter-controls`](shells/adapter-controls.json) | 8 | 0 | - | `adapter-server` |
| [`adapter-erase`](shells/adapter-erase.json) | 12 | 0 | - | `adapter-server`, `database`, `typed`, `writer` |
| [`adapter-judge-step`](shells/adapter-judge-step.json) | 29 | 0 | - | `adapter-server`, `tx`, `typed-memory`, `typed` |
| [`adapter-window`](shells/adapter-window.json) | 10 | 0 | - | `tx`, `typed` |
| [`adopted-census`](shells/adopted-census.json) | 11 | 0 | - | `erase-ledger`, `fold-persisted`, `tx`, `writer` |
| [`adopted-replay`](shells/adopted-replay.json) | 3 | 0 | - | `tx` |
| [`aligned-switch`](shells/aligned-switch.json) | 1 | 0 | - | `tx` |
| [`anchored-receipts`](shells/anchored-receipts.json) | 45 | 1 | - | `database`, `fold-core`, `fold-persisted`, `tx`, `value`, `writer` |
| [`answer-guard`](shells/answer-guard.json) | 124 | 0 | - | `adapter-api`, `adapter-server`, `blob`, `database`, `erasure`, `fold-persisted`, `index-witness`, `index`, `reclaim-ledger`, `tx`, `typed-memory`, `typed`, `unit-store`, `writer` |
| [`answer-owners`](shells/answer-owners.json) | 7 | 0 | - | `database`, `fold-persisted`, `tx`, `typed` |
| [`append-witness`](shells/append-witness.json) | 14 | 0 | - | `log`, `writer` |
| [`appended-nothing`](shells/appended-nothing.json) | 6 | 0 | - | `adapter-server`, `tx`, `writer` |
| [`archive-floor-coordinates`](shells/archive-floor-coordinates.json) | 11 | 0 | - | `cell-records`, `erasure`, `log`, `reclaim-ledger` |
| [`arm-observations`](shells/arm-observations.json) | 9 | 0 | - | `tx`, `typed-memory`, `typed` |
| [`authz-admin-work-classes`](shells/authz-admin-work-classes.json) | 5 | 0 | - | `adapter-server`, `host` |
| [`authz-authority-cut`](shells/authz-authority-cut.json) | 34 | 0 | - | `auth`, `aws/terraform`, `cell-records`, `cell`, `deploy`, `host`, `session`, `store`, `trust` |
| [`authz-client-admission-commitment`](shells/authz-client-admission-commitment.json) | 6 | 0 | - | `tx`, `value` |
| [`authz-client-admission-ingress`](shells/authz-client-admission-ingress.json) | 5 | 0 | - | `adapter-server`, `host`, `native-api`, `writer` |
| [`authz-client-admission`](shells/authz-client-admission.json) | 6 | 0 | - | `adapter-server`, `rust/proto`, `value`, `wire` |
| [`authz-configured-construction`](shells/authz-configured-construction.json) | 7 | 1 | - | `auth`, `host` |
| [`authz-copy-export-actor`](shells/authz-copy-export-actor.json) | 4 | 0 | - | `cell`, `trust` |
| [`authz-copy-export-authority`](shells/authz-copy-export-authority.json) | 4 | 0 | - | `trust` |
| [`authz-copy-publication`](shells/authz-copy-publication.json) | 15 | 0 | - | `adapter-server`, `cell`, `trust` |
| [`authz-deny-by-default`](shells/authz-deny-by-default.json) | 60 | 4 | - | `adapter-server`, `auth`, `cell-records`, `cell`, `database`, `domain`, `ffi`, `host`, `observe`, `query`, `session`, `sql`, `trust` |
| [`authz-embedded-work-classes`](shells/authz-embedded-work-classes.json) | 6 | 0 | - | `ffi`, `session` |
| [`authz-erasure`](shells/authz-erasure.json) | 21 | 0 | - | `adapter-server`, `auth`, `cell`, `session`, `sql`, `trust` |
| [`authz-event-custody`](shells/authz-event-custody.json) | 8 | 0 | - | `fold-persisted`, `format`, `maintenance` |
| [`authz-feed-admission`](shells/authz-feed-admission.json) | 4 | 0 | - | `adapter-server`, `database`, `wire` |
| [`authz-firing-gate`](shells/authz-firing-gate.json) | 69 | 0 | - | `database`, `fold-persisted`, `host`, `row-deadlines`, `tx`, `writer` |
| [`authz-member-actor`](shells/authz-member-actor.json) | 7 | 0 | - | `adapter-api`, `adapter-server`, `crypto`, `rust/proto`, `wire` |
| [`authz-ordered-admission`](shells/authz-ordered-admission.json) | 13 | 0 | - | `fold-persisted`, `tx` |
| [`authz-reaction-authority`](shells/authz-reaction-authority.json) | 7 | 1 | - | `auth`, `trust` |
| [`authz-read-release`](shells/authz-read-release.json) | 128 | 5 | - | `adapter-server`, `auth`, `cell`, `database`, `delivery`, `fold-persisted`, `grpc`, `identity`, `native-api`, `pgwire`, `query`, `session`, `trust`, `verification/authz`, `writer` |
| [`authz-receipt-birth`](shells/authz-receipt-birth.json) | 59 | 2 | - | `cell-due`, `cell-membership`, `cell-records`, `cell`, `deploy`, `host`, `log`, `maintenance`, `native-api`, `session`, `tx`, `writer` |
| [`authz-receipt-f2`](shells/authz-receipt-f2.json) | 8 | 1 | - | `trust` |
| [`authz-release-notes`](shells/authz-release-notes.json) | 2 | 0 | - | `rust/release` |
| [`authz-root-observation-cell`](shells/authz-root-observation-cell.json) | 4 | 0 | - | `cell-records`, `trust` |
| [`authz-signed-pools`](shells/authz-signed-pools.json) | 6 | 0 | - | `adapter-server`, `trust` |
| [`authz-write-admission-evidence`](shells/authz-write-admission-evidence.json) | 8 | 0 | - | `domain`, `wire` |
| [`automatic-expiry`](shells/automatic-expiry.json) | 4 | 1 | - | `row-deadlines`, `writer` |
| [`aws-credential-composition`](shells/aws-credential-composition.json) | 3 | 3 | - | `**`, `identity-aws` |
| [`aws-sdk-https`](shells/aws-sdk-https.json) | 0 | 2 | `cargo_aws_https` | `**/Cargo.toml` |
| [`binding-cross-owner`](shells/binding-cross-owner.json) | 4 | 0 | - | `tx`, `typed` |
| [`birth-audience`](shells/birth-audience.json) | 14 | 0 | - | `cell-records`, `cell`, `database`, `domain`, `history`, `keys` |
| [`birth-compose`](shells/birth-compose.json) | 2 | 0 | - | `fold-persisted` |
| [`birth-deadlines`](shells/birth-deadlines.json) | 22 | 0 | - | `adapter-server`, `cell`, `history`, `keys`, `log`, `row-deadlines`, `writer` |
| [`birth-root-coordinates`](shells/birth-root-coordinates.json) | 22 | 1 | - | `cell`, `fold-persisted`, `tx`, `writer` |
| [`bound-attribution`](shells/bound-attribution.json) | 14 | 0 | - | `adapter-api`, `tx`, `typed` |
| [`bound-fit-condition`](shells/bound-fit-condition.json) | 13 | 0 | - | `tx`, `typed` |
| [`bound-judge`](shells/bound-judge.json) | 42 | 2 | - | `adapter-api`, `fold-persisted`, `index`, `tx`, `typed-memory`, `typed` |
| [`boundary-basis`](shells/boundary-basis.json) | 14 | 1 | - | `tx`, `writer` |
| [`bounds-parents-placed-iid`](shells/bounds-parents-placed-iid.json) | 5 | 0 | - | `catalog`, `tx`, `typed` |
| [`capability-use`](shells/capability-use.json) | 2 | 0 | - | `session`, `trust` |
| [`capacity-refusal`](shells/capacity-refusal.json) | 18 | 0 | - | `fold-persisted`, `history`, `tx`, `value` |
| [`captured-erasure`](shells/captured-erasure.json) | 97 | 2 | - | `cell`, `database`, `delivery`, `erase-ledger`, `erasure`, `fold-core`, `fold-persisted`, `format`, `lineage`, `native-api`, `query-scan`, `query`, `resolve`, `session`, `sql`, `trust`, `tx`, `typed`, `value`, `writer` |
| [`cell-aligned`](shells/cell-aligned.json) | 1 | 0 | - | `fold-persisted` |
| [`cell-health-work-classes`](shells/cell-health-work-classes.json) | 7 | 0 | - | `host` |
| [`cell-ingress`](shells/cell-ingress.json) | 24 | 0 | - | `adapter-api`, `adapter-server`, `cell`, `grpc`, `identity` |
| [`cell-lifecycle-requests`](shells/cell-lifecycle-requests.json) | 4 | 0 | - | `adapter-server`, `cell` |
| [`cell-published-audience`](shells/cell-published-audience.json) | 4 | 0 | - | `adapter-server`, `cell` |
| [`certificate-role`](shells/certificate-role.json) | 7 | 0 | - | `cell-records`, `host`, `identity` |
| [`certified-read-index`](shells/certified-read-index.json) | 24 | 0 | - | `adapter-server`, `cell-membership`, `database`, `host`, `log`, `writer` |
| [`change-feed`](shells/change-feed.json) | 75 | 0 | - | `adapter-api`, `adapter-server`, `database`, `format`, `history`, `index-witness`, `native-api`, `query`, `session`, `typed-memory`, `writer` |
| [`change-scan`](shells/change-scan.json) | 3 | 2 | - | `typed` |
| [`checkpoint-made`](shells/checkpoint-made.json) | 27 | 11 | - | `cell`, `fold-persisted`, `log`, `writer`, every crate |
| [`child-floor-is-birth`](shells/child-floor-is-birth.json) | 2 | 0 | - | `fold-persisted` |
| [`collector`](shells/collector.json) | 3 | 0 | - | `erasure`, `reclaim-ledger` |
| [`complete-listing`](shells/complete-listing.json) | 5 | 3 | - | `blob`, `erasure`, `lineage`, `reclaim`, `unit-store` |
| [`control-header-time-cross-stream`](shells/control-header-time-cross-stream.json) | 2 | 0 | - | `history`, `log` |
| [`control-stream-sites`](shells/control-stream-sites.json) | 2 | 0 | `frame_stream_matches` | `history`, `log`, `tx` |
| [`control-writer`](shells/control-writer.json) | 1 | 0 | - | `log` |
| [`copy-opening`](shells/copy-opening.json) | 4 | 0 | - | `format`, `pgwire` |
| [`cross-fold`](shells/cross-fold.json) | 6 | 0 | - | `format`, `tx` |
| [`cursor-hold`](shells/cursor-hold.json) | 6 | 1 | - | `history`, `writer` |
| [`custody-destroy`](shells/custody-destroy.json) | 16 | 0 | - | `erase-ledger`, `erasure`, `fold-persisted`, `tx`, `typed`, `writer` |
| [`cut-certificate`](shells/cut-certificate.json) | 2 | 0 | - | `database`, `tx` |
| [`cut-coordinate-ports`](shells/cut-coordinate-ports.json) | 5 | 0 | - | `log`, `tx`, `writer` |
| [`cut-verifier`](shells/cut-verifier.json) | 7 | 1 | - | `adapter-api`, `adapter-server`, `history`, `rust/proto`, `typed-memory`, `typed`, `writer` |
| [`database-runtime`](shells/database-runtime.json) | 14 | 8 | - | `cell`, `database`, `writer` |
| [`dated-unit-frame`](shells/dated-unit-frame.json) | 5 | 0 | - | `tx` |
| [`dated-work-admission`](shells/dated-work-admission.json) | 6 | 0 | - | `tx`, `typed` |
| [`deadline-copies`](shells/deadline-copies.json) | 68 | 2 | - | `cell-due`, `cell`, `erasure`, `fold-persisted`, `keys`, `log`, `reclaim-ledger`, `row-deadlines`, `tx`, `writer` |
| [`decision-lookup`](shells/decision-lookup.json) | 12 | 8 | - | `fold-persisted`, `tx`, `writer`, every crate |
| [`decisions-refuse`](shells/decisions-refuse.json) | 17 | 0 | - | `adapter-server`, `query`, `resolve`, `session`, `tx`, `typed`, `value` |
| [`default-writer`](shells/default-writer.json) | 0 | 1 | - | `log` |
| [`deletion-sites`](shells/deletion-sites.json) | 7 | 5 | - | `cell-due`, `cell`, `reclaim-ledger`, `row-deadlines`, `writer`, every crate |
| [`derived-read-footprint`](shells/derived-read-footprint.json) | 61 | 0 | - | `adapter-server`, `database`, `index-witness`, `index`, `tx`, `typed-memory`, `typed`, `unit-store` |
| [`disposal-tombstone`](shells/disposal-tombstone.json) | 58 | 4 | - | `adapter-server`, `cell-records`, `cell`, `erasure`, `lineage`, `log`, `reclaim-ledger`, `reclaim`, every crate |
| [`distance-rings`](shells/distance-rings.json) | 2 | 0 | - | `typed` |
| [`drop-deadline`](shells/drop-deadline.json) | 42 | 8 | - | `adapter-server`, `cell-due`, `cell-membership`, `cell-records`, `cell`, `deploy`, `erasure`, `fold-persisted`, `host`, `maintenance`, `tx`, `writer` |
| [`due-coordinates`](shells/due-coordinates.json) | 3 | 0 | - | `adapter-server`, `cell` |
| [`due-report`](shells/due-report.json) | 58 | 2 | - | `cell-due`, `cell`, `erasure`, `reclaim-ledger`, `writer` |
| [`durable-writes`](shells/durable-writes.json) | 11 | 14 | - | `fold-persisted`, `log`, `reclaim-ledger`, `tx`, `writer`, every crate |
| [`edep-birth-stamp`](shells/edep-birth-stamp.json) | 3 | 0 | - | `fold-persisted`, `tx` |
| [`edep-carried-on-place`](shells/edep-carried-on-place.json) | 1 | 0 | - | `fold-persisted` |
| [`edep-mask-hit`](shells/edep-mask-hit.json) | 1 | 0 | - | `adapter-server` |
| [`edep-pinned-cover`](shells/edep-pinned-cover.json) | 2 | 0 | - | `fold-core`, `typed` |
| [`edep-publish-scoped-cover`](shells/edep-publish-scoped-cover.json) | 2 | 0 | - | `erase-ledger`, `tx` |
| [`edep-restore-head-stamp`](shells/edep-restore-head-stamp.json) | 2 | 0 | - | `tx`, `writer` |
| [`edep-upper-bound`](shells/edep-upper-bound.json) | 1 | 0 | - | `fold-persisted` |
| [`edep-wire-cutover`](shells/edep-wire-cutover.json) | 23 | 0 | - | `adapter-api`, `adapter-server`, `rust/proto` |
| [`edep-xact-share`](shells/edep-xact-share.json) | 6 | 0 | - | `fold-persisted`, `tx` |
| [`embedded-reservation`](shells/embedded-reservation.json) | 18 | 0 | `positional_form` | `history`, `index`, `tx`, `typed-memory`, `typed`, `value` |
| [`erase-follow-up-dues`](shells/erase-follow-up-dues.json) | 12 | 2 | - | `cell-due`, `cell`, `erasure`, `writer` |
| [`erase-retirement-refused-until-safe`](shells/erase-retirement-refused-until-safe.json) | 1 | 0 | - | `erase-ledger` |
| [`erase-retirement`](shells/erase-retirement.json) | 30 | 0 | - | `cell-due`, `cell`, `database`, `erase-ledger`, `erasure`, `reclaim-ledger` |
| [`erase-shards`](shells/erase-shards.json) | 15 | 0 | - | `erasure`, `lineage`, `unit-store` |
| [`erased-units`](shells/erased-units.json) | 74 | 1 | - | `adapter-server`, `catalog`, `erase-ledger`, `erasure`, `fold-core`, `fold-persisted`, `tx`, `typed`, `value`, `writer` |
| [`erasure-removal`](shells/erasure-removal.json) | 80 | 4 | - | `catalog`, `cell`, `erase-ledger`, `fold-core`, `fold-persisted`, `format`, `history`, `host`, `maintenance`, `pgwire`, `query-operators`, `tx`, `unit-store`, `writer` |
| [`error-as-answer`](shells/error-as-answer.json) | 0 | 2 | - | `adapter-server`, `cell-due`, `cell-membership`, `cell-records`, `cell`, `erase-ledger`, `erasure`, `host`, `keys`, `lineage`, `log`, `maintenance`, `pool-feed`, `reclaim-ledger`, `reclaim`, `session`, `unit-store`, `writer` |
| [`escrow-bounds`](shells/escrow-bounds.json) | 9 | 0 | - | `typed` |
| [`every-place-authority`](shells/every-place-authority.json) | 3 | 0 | - | `adapter-server` |
| [`exact-before-fence`](shells/exact-before-fence.json) | 2 | 1 | - | `log`, `tx`, `writer` |
| [`exact-replica-admission`](shells/exact-replica-admission.json) | 4 | 0 | - | `native-api`, `session` |
| [`expiry-folded-total`](shells/expiry-folded-total.json) | 21 | 0 | - | `fold-persisted`, `index`, `tx`, `typed` |
| [`expiry-sweep`](shells/expiry-sweep.json) | 7 | 0 | - | `tx`, `typed` |
| [`family-erase-seal`](shells/family-erase-seal.json) | 7 | 0 | - | `keys` |
| [`family-head`](shells/family-head.json) | 6 | 0 | - | `keys` |
| [`family-pool-relay`](shells/family-pool-relay.json) | 14 | 0 | - | `adapter-api`, `adapter-server`, `cell`, `grpc` |
| [`family-subjects`](shells/family-subjects.json) | 22 | 0 | - | `adapter-api`, `adapter-server`, `cell`, `database`, `erase-ledger`, `erasure`, `typed-memory`, `typed` |
| [`fence-actor`](shells/fence-actor.json) | 23 | 3 | - | `**`, `adapter-server`, `auth`, `rust/proto`, `trust`, `tx`, `writer` |
| [`ffi-tenant-fixtures`](shells/ffi-tenant-fixtures.json) | 1 | 1 | - | `ffi` |
| [`fired-row-dues`](shells/fired-row-dues.json) | 29 | 0 | - | `adapter-server`, `cell-due`, `cell`, `history`, `row-deadlines`, `writer` |
| [`fixed-table-profile`](shells/fixed-table-profile.json) | 11 | 0 | - | `bench/scripts`, `host` |
| [`flight-upload-fixtures`](shells/flight-upload-fixtures.json) | 2 | 0 | - | `grpc` |
| [`floor-evidence`](shells/floor-evidence.json) | 7 | 0 | - | `cell-records`, `reclaim-ledger`, `writer` |
| [`floor-raise`](shells/floor-raise.json) | 10 | 1 | - | `fold-persisted`, `history`, `writer` |
| [`floor-reads`](shells/floor-reads.json) | 5 | 0 | - | `fold-persisted` |
| [`floor-receipt-names-xact-and-tie-clamps`](shells/floor-receipt-names-xact-and-tie-clamps.json) | 1 | 0 | - | `adapter-server` |
| [`fold-meta`](shells/fold-meta.json) | 25 | 0 | - | `fold-persisted`, `history`, `tx`, `value` |
| [`fold-subfolds`](shells/fold-subfolds.json) | 38 | 0 | - | `catalog`, `fold-persisted`, `history`, `maintenance`, `tx`, `typed-memory`, `value`, `writer` |
| [`fork-discard-fence`](shells/fork-discard-fence.json) | 29 | 0 | - | `adapter-server`, `cell-records`, `cell`, `erasure`, `log` |
| [`fork-filter-opening`](shells/fork-filter-opening.json) | 49 | 0 | - | `adapter-server`, `cell`, `fold-persisted`, `history`, `log`, `rust/proto`, `tx`, `unit-store`, `writer` |
| [`fork-reaction-version`](shells/fork-reaction-version.json) | 4 | 0 | - | `cell`, `row-deadlines`, `writer` |
| [`format-tags`](shells/format-tags.json) | 15 | 0 | - | `blob`, `erase-ledger`, `erasure`, `log`, `query-scan`, `reclaim-ledger`, `unit-store` |
| [`founder-authority`](shells/founder-authority.json) | 25 | 0 | - | `cell-records`, `cell`, `log`, `tx` |
| [`founder-installation-create`](shells/founder-installation-create.json) | 5 | 0 | - | `adapter-server`, `cell` |
| [`frame-address`](shells/frame-address.json) | 19 | 0 | - | `fold-persisted`, `history`, `log`, `tx`, `unit-store`, `writer` |
| [`frame-commitment`](shells/frame-commitment.json) | 67 | 1 | - | `adapter-api`, `adapter-server`, `format`, `history`, `keys`, `log`, `maintenance`, `tx`, `unit-store`, `writer` |
| [`frame-extension`](shells/frame-extension.json) | 9 | 0 | - | `log`, `tx`, `writer` |
| [`frame-facts`](shells/frame-facts.json) | 10 | 5 | - | `**`, `adapter-api`, `adapter-server`, `history`, `log`, `pool-feed`, every crate |
| [`frame-overhead`](shells/frame-overhead.json) | 6 | 0 | - | `history`, `log` |
| [`funded-clock-range`](shells/funded-clock-range.json) | 51 | 1 | - | `database`, `fold-persisted`, `native-api`, `resolve`, `session`, `tx`, `writer` |
| [`generation-floor`](shells/generation-floor.json) | 28 | 0 | - | `adapter-api`, `adapter-server`, `erase-ledger`, `fold-persisted`, `rust/proto`, `tx`, `typed-memory`, `typed`, `value`, `writer` |
| [`global-expectation`](shells/global-expectation.json) | 18 | 0 | - | `adapter-api`, `adapter-server`, `database`, `fold-persisted`, `tx`, `typed` |
| [`group-commit`](shells/group-commit.json) | 74 | 1 | - | `fold-persisted`, `log`, `tx`, `writer` |
| [`head-annex-budget`](shells/head-annex-budget.json) | 3 | 0 | - | `log` |
| [`head-decisions`](shells/head-decisions.json) | 2 | 0 | - | `fold-persisted`, `value` |
| [`held-copy-subject-erase`](shells/held-copy-subject-erase.json) | 23 | 2 | - | `adapter-api`, `catalog`, `erase-ledger`, `rust/proto`, `tx`, `typed-memory`, `typed` |
| [`held-data-frame-reader`](shells/held-data-frame-reader.json) | 2 | 0 | - | `tx`, `writer` |
| [`held-image-erasure`](shells/held-image-erasure.json) | 22 | 0 | - | `catalog`, `erasure`, `fold-persisted`, `maintenance`, `resolve`, `tx`, `typed-memory`, `typed`, `value` |
| [`history-evidence-requests`](shells/history-evidence-requests.json) | 9 | 0 | - | `adapter-server` |
| [`hold-after-older-erase`](shells/hold-after-older-erase.json) | 1 | 0 | - | `typed` |
| [`hold-capture-awaits-descendant-terminals`](shells/hold-capture-awaits-descendant-terminals.json) | 1 | 0 | - | `lineage` |
| [`hold-capture-large`](shells/hold-capture-large.json) | 3 | 0 | - | `tx`, `typed` |
| [`hold-capture-remote-seat`](shells/hold-capture-remote-seat.json) | 1 | 0 | - | `writer` |
| [`hold-claims-swept`](shells/hold-claims-swept.json) | 1 | 1 | - | `lineage` |
| [`hold-close-due`](shells/hold-close-due.json) | 11 | 0 | - | `cell-due`, `cell`, `writer` |
| [`hold-fence-cas-binds-decision`](shells/hold-fence-cas-binds-decision.json) | 2 | 0 | - | `lineage` |
| [`hold-fence-n1-split`](shells/hold-fence-n1-split.json) | 1 | 0 | - | `writer` |
| [`hold-fence-ticket-follows`](shells/hold-fence-ticket-follows.json) | 1 | 0 | - | `lineage` |
| [`hold-fork-issuer-commits`](shells/hold-fork-issuer-commits.json) | 3 | 0 | - | `lineage`, `writer` |
| [`hold-gate-exempt-frames`](shells/hold-gate-exempt-frames.json) | 3 | 0 | - | `lineage`, `tx` |
| [`hold-gate-no-append-io`](shells/hold-gate-no-append-io.json) | 2 | 0 | - | `lineage` |
| [`hold-gate-per-unit`](shells/hold-gate-per-unit.json) | 4 | 0 | - | `lineage`, `tx` |
| [`hold-gate-store-down`](shells/hold-gate-store-down.json) | 1 | 0 | - | `lineage` |
| [`hold-issuer-handoff`](shells/hold-issuer-handoff.json) | 6 | 1 | - | `cell`, `lineage`, `writer` |
| [`hold-lease-before-fence`](shells/hold-lease-before-fence.json) | 5 | 0 | - | `lineage`, `writer` |
| [`hold-lease-settle`](shells/hold-lease-settle.json) | 11 | 0 | - | `lineage`, `log`, `writer` |
| [`hold-lease-unknown-tail`](shells/hold-lease-unknown-tail.json) | 5 | 1 | - | `lineage`, `writer` |
| [`hold-no-rest`](shells/hold-no-rest.json) | 0 | 1 | - | `writer` |
| [`hold-private-rewind`](shells/hold-private-rewind.json) | 61 | 0 | - | `cell-records`, `cell`, `log`, `writer` |
| [`hold-sibling-issuers`](shells/hold-sibling-issuers.json) | 5 | 0 | - | `lineage` |
| [`hold-stream-takeover`](shells/hold-stream-takeover.json) | 4 | 0 | - | `writer` |
| [`hold-trail-floor`](shells/hold-trail-floor.json) | 3 | 0 | - | `fold-persisted` |
| [`hold-undone-everywhere`](shells/hold-undone-everywhere.json) | 9 | 0 | - | `cell-records`, `lineage`, `writer` |
| [`home-mark`](shells/home-mark.json) | 0 | 2 | - | `fold-persisted`, `tx`, `writer` |
| [`home-resume`](shells/home-resume.json) | 1 | 0 | - | `writer` |
| [`home-unit-prefix`](shells/home-unit-prefix.json) | 12 | 2 | - | `adapter-server`, `domain`, `fold-persisted`, `rust/proto`, `rust/release`, `tx`, `value` |
| [`host-maintenance-authority`](shells/host-maintenance-authority.json) | 9 | 1 | - | `cell`, `writer` |
| [`hosted-history-basis`](shells/hosted-history-basis.json) | 18 | 0 | - | `database`, `fold-persisted`, `history`, `tx`, `writer` |
| [`image-chain`](shells/image-chain.json) | 12 | 0 | - | `log`, `tx`, `writer` |
| [`image-frontier`](shells/image-frontier.json) | 6 | 0 | - | `catalog`, `fold-persisted`, `maintenance`, `writer` |
| [`index-prefetch`](shells/index-prefetch.json) | 7 | 1 | - | `fold-persisted`, `tx` |
| [`inherited-restore`](shells/inherited-restore.json) | 43 | 0 | - | `adapter-server`, `cell-records`, `cell`, `fold-persisted`, `history`, `log`, `tx`, `writer` |
| [`invisible-name`](shells/invisible-name.json) | 9 | 1 | - | `adapter-server`, `database`, `flight-sql`, `native-api`, `pgwire`, `session` |
| [`k12-refreeze-after-clear`](shells/k12-refreeze-after-clear.json) | 7 | 0 | - | `fold-core`, `writer` |
| [`keeper-certified-zones`](shells/keeper-certified-zones.json) | 12 | 2 | - | `aws/terraform`, `deploy`, `log` |
| [`keeper-zone-issuance`](shells/keeper-zone-issuance.json) | 8 | 0 | - | `identity-aws`, `identity` |
| [`keeper-zone-placement`](shells/keeper-zone-placement.json) | 3 | 0 | - | `deploy`, `log` |
| [`kept-settlement`](shells/kept-settlement.json) | 28 | 0 | - | `fold-persisted`, `tx`, `typed-memory` |
| [`kept-total-erasure`](shells/kept-total-erasure.json) | 8 | 1 | - | `adapter-api`, `fold-persisted`, `index`, `tx`, `typed` |
| [`keyed-changes`](shells/keyed-changes.json) | 64 | 0 | - | `adapter-api`, `adapter-server`, `cell-due`, `database`, `fold-persisted`, `history`, `row-deadlines`, `tx`, `typed-memory`, `typed`, `writer` |
| [`keyed-merge-carriage`](shells/keyed-merge-carriage.json) | 1 | 0 | - | `fold-persisted` |
| [`keyed-placed-erasure`](shells/keyed-placed-erasure.json) | 2 | 0 | - | `fold-persisted`, `tx` |
| [`keyring-lease`](shells/keyring-lease.json) | 37 | 1 | - | `erasure`, `keys`, `log`, `reclaim-ledger`, `seal`, `unit-store`, every crate |
| [`lazy-mask-per-unit`](shells/lazy-mask-per-unit.json) | 3 | 0 | - | `erase-ledger`, `lineage` |
| [`ledger-partition-follows-place`](shells/ledger-partition-follows-place.json) | 1 | 0 | - | `erase-ledger` |
| [`lifecycle-receipts`](shells/lifecycle-receipts.json) | 69 | 6 | - | `adapter-server`, `cell-records`, `cell`, `trust`, `writer` |
| [`lineage-register`](shells/lineage-register.json) | 5 | 1 | - | `erasure`, `lineage` |
| [`log-calls`](shells/log-calls.json) | 7 | 11 | - | `log`, `writer`, every crate |
| [`log-progress-coordinates`](shells/log-progress-coordinates.json) | 5 | 0 | - | `database`, `log`, `writer` |
| [`logkeeper-domain-issuance`](shells/logkeeper-domain-issuance.json) | 6 | 0 | - | `aws/terraform`, `identity-aws`, `identity-issuer`, `identity` |
| [`logkeeper-head-domains`](shells/logkeeper-head-domains.json) | 21 | 3 | - | `aws/terraform`, `cell-membership`, `cell-records`, `deploy`, `host` |
| [`lost-regions`](shells/lost-regions.json) | 13 | 0 | - | `cell`, `erasure`, `keys`, `lineage` |
| [`lost-roots`](shells/lost-roots.json) | 30 | 3 | - | `adapter-server`, `erasure`, `log`, `reclaim-ledger`, `reclaim` |
| [`mark-compose-incremental-same-root`](shells/mark-compose-incremental-same-root.json) | 1 | 0 | - | `history` |
| [`mark-fold-inputs`](shells/mark-fold-inputs.json) | 3 | 0 | - | `tx`, `writer` |
| [`mark-fold`](shells/mark-fold.json) | 4 | 0 | - | `history` |
| [`member-account-control`](shells/member-account-control.json) | 3 | 0 | - | `cell`, `identity` |
| [`member-account-issuer`](shells/member-account-issuer.json) | 18 | 0 | - | `aws/terraform`, `deploy`, `identity-aws` |
| [`member-account-readback`](shells/member-account-readback.json) | 9 | 1 | - | `adapter-server`, `cell`, `identity` |
| [`member-network-ipv6`](shells/member-network-ipv6.json) | 31 | 13 | - | `aws/terraform`, `cell-membership`, `cell-records`, `cell`, `deploy`, `identity`, `net` |
| [`member-service-network`](shells/member-service-network.json) | 14 | 1 | - | `cell-membership`, `cell`, `host`, `identity`, `maintenance` |
| [`member-storage`](shells/member-storage.json) | 8 | 0 | - | `aws/terraform`, `identity-aws` |
| [`membership-gossip-network`](shells/membership-gossip-network.json) | 7 | 0 | - | `cell-membership`, `cell`, `identity` |
| [`membership`](shells/membership.json) | 95 | 6 | - | `cell-membership`, `cell-records`, `cell`, `host`, `log`, `writer` |
| [`merge-readmission`](shells/merge-readmission.json) | 7 | 0 | - | `catalog`, `fold-core`, `fold-persisted` |
| [`multi-replay`](shells/multi-replay.json) | 63 | 2 | - | `cell`, `fold-persisted`, `history`, `log`, `session`, `tx`, `value`, `writer` |
| [`multiplexed-replay`](shells/multiplexed-replay.json) | 1 | 0 | - | `tx` |
| [`n1-idle-floor`](shells/n1-idle-floor.json) | 30 | 3 | - | `adapter-server`, `cell`, `fold-persisted`, `history`, `host`, `identity`, `log`, `rust/proto`, `wire`, `writer` |
| [`named-floor`](shells/named-floor.json) | 1 | 0 | - | `erasure` |
| [`named-global-stream`](shells/named-global-stream.json) | 3 | 0 | - | `database`, `fold-persisted` |
| [`native-decisions`](shells/native-decisions.json) | 44 | 2 | - | `fold-persisted`, `log`, `tx`, `writer` |
| [`no-place-owner`](shells/no-place-owner.json) | 0 | 1 | - | `cell-due`, `cell-membership`, `cell-records`, `cell`, `database`, `host`, `tx` |
| [`oidc-active-proof`](shells/oidc-active-proof.json) | 7 | 0 | - | `auth` |
| [`oidc-issuer-exchange`](shells/oidc-issuer-exchange.json) | 3 | 2 | - | `auth` |
| [`oidc-proof-lifetime`](shells/oidc-proof-lifetime.json) | 5 | 0 | - | `auth` |
| [`oidc-validity`](shells/oidc-validity.json) | 9 | 0 | - | `auth`, `host` |
| [`one-placer`](shells/one-placer.json) | 7 | 1 | - | `cell-due`, `cell-membership`, `cell-records`, `cell`, `crypto`, `database`, `domain`, `keys`, `tx`, `value` |
| [`operator-authority`](shells/operator-authority.json) | 24 | 3 | - | `**`, `adapter-api`, `adapter-server`, `cell-records`, `cell`, `host`, `identity`, `trust` |
| [`ordered-packs`](shells/ordered-packs.json) | 11 | 0 | - | `catalog`, `cow-tree`, `fold-persisted`, `format`, `index`, `unit-store` |
| [`ordered-principal-revocations`](shells/ordered-principal-revocations.json) | 7 | 0 | - | `fold-persisted`, `tx`, `writer` |
| [`ordered-stage-time`](shells/ordered-stage-time.json) | 6 | 7 | - | `maintenance`, `tx`, `writer`, every crate |
| [`ordered-tuple-key`](shells/ordered-tuple-key.json) | 5 | 0 | - | `typed`, `value` |
| [`owned-mask`](shells/owned-mask.json) | 16 | 0 | - | `catalog`, `fold-persisted`, `maintenance`, `writer` |
| [`owner-archive-passive`](shells/owner-archive-passive.json) | 8 | 0 | - | `adapter-server`, `cell`, `database`, `host`, `writer` |
| [`owner-catalog-maintenance`](shells/owner-catalog-maintenance.json) | 7 | 1 | - | `maintenance`, `tx`, `writer` |
| [`owner-edep`](shells/owner-edep.json) | 5 | 0 | - | `adapter-server`, `database`, `erase-ledger`, `fold-persisted`, `tx` |
| [`owner-family-admission`](shells/owner-family-admission.json) | 7 | 4 | - | `database`, `fold-persisted`, `session`, `writer` |
| [`owner-feed-routed`](shells/owner-feed-routed.json) | 11 | 0 | - | `adapter-server`, `rust/release` |
| [`owner-idle-time-floor`](shells/owner-idle-time-floor.json) | 1 | 0 | - | `adapter-server` |
| [`owner-mask-fence`](shells/owner-mask-fence.json) | 19 | 0 | - | `cow-tree`, `erasure`, `fold-persisted`, `reclaim-ledger`, `value` |
| [`owner-page-ct`](shells/owner-page-ct.json) | 2 | 0 | - | `adapter-server` |
| [`owner-page-handoff`](shells/owner-page-handoff.json) | 1 | 0 | - | `writer` |
| [`owner-page-mark`](shells/owner-page-mark.json) | 1 | 0 | - | `writer` |
| [`owner-page-routing`](shells/owner-page-routing.json) | 3 | 0 | - | `adapter-server`, `rust/proto` |
| [`owner-page-time-three-valued`](shells/owner-page-time-three-valued.json) | 5 | 0 | - | `adapter-api`, `rust/proto`, `writer` |
| [`owner-seal-archive`](shells/owner-seal-archive.json) | 3 | 0 | - | `reclaim-ledger`, `writer` |
| [`owner-segments`](shells/owner-segments.json) | 5 | 0 | - | `history`, `log` |
| [`owner-single-log`](shells/owner-single-log.json) | 6 | 1 | - | `adapter-api`, `adapter-server`, `cell`, `history`, `writer` |
| [`page-exclusion`](shells/page-exclusion.json) | 44 | 0 | - | `format`, `lang`, `plan`, `query-operators`, `query-scan`, `sql-indexes`, `typed`, `value` |
| [`page-successors`](shells/page-successors.json) | 76 | 0 | - | `blob`, `catalog`, `erasure`, `fold-persisted`, `keys`, `lineage`, `maintenance`, `unit-store`, `writer` |
| [`page-values`](shells/page-values.json) | 9 | 0 | - | `format`, `maintenance` |
| [`partials-sum`](shells/partials-sum.json) | 2 | 7 | - | `cell-due`, `cell-membership`, `cell-records`, `cell`, `database`, `fold-persisted`, `tx`, `writer` |
| [`peer-io-lifetime`](shells/peer-io-lifetime.json) | 5 | 0 | - | `adapter-server`, `net` |
| [`pending-dues-scope`](shells/pending-dues-scope.json) | 22 | 0 | - | `adapter-server`, `cell` |
| [`persisted-carrier-freeze`](shells/persisted-carrier-freeze.json) | 2 | 0 | - | `tx` |
| [`pin-floor`](shells/pin-floor.json) | 15 | 3 | - | `fold-persisted`, `history`, `tx`, `typed-memory`, `writer` |
| [`place-census`](shells/place-census.json) | 33 | 0 | - | `adapter-server`, `database`, `fold-persisted`, `index`, `tx`, `typed-memory`, `typed`, `writer` |
| [`placed-erase-receipt`](shells/placed-erase-receipt.json) | 37 | 1 | - | `database`, `erase-ledger`, `erasure`, `keys`, `reclaim`, `unit-store`, `writer` |
| [`placed-evidence-carrier`](shells/placed-evidence-carrier.json) | 1 | 0 | - | `log` |
| [`placed-only-descriptors-frozen`](shells/placed-only-descriptors-frozen.json) | 0 | 0 | `frozen_proto`, `open_admissions` | `catalog`, `fold-persisted`, `format`, `history`, `tx` |
| [`placed-row-keys`](shells/placed-row-keys.json) | 44 | 0 | - | `fold-persisted`, `resolve`, `tx`, `value` |
| [`placed-stage-binding`](shells/placed-stage-binding.json) | 2 | 0 | - | `adapter-server`, `writer` |
| [`placed-typed-reads`](shells/placed-typed-reads.json) | 13 | 3 | - | `adapter-server`, `database`, `fold-persisted`, `typed-memory`, `typed` |
| [`plaintext-egress`](shells/plaintext-egress.json) | 11 | 6 | - | `adapter-server`, `blob`, `catalog`, `cell-due`, `cell-membership`, `cell-records`, `cell`, `cli`, `database`, `effects`, `erasure`, `ffi`, `flight-sql`, `fold-persisted`, `history`, `host`, `keys`, `lineage`, `log`, `maintenance`, `pgwire`, `query-operators`, `query-scan`, `query`, `read-tiers`, `resolve`, `scratch`, `seal`, `session`, `tx`, `typed`, `unit-store`, `writer`, every crate |
| [`policy-codes`](shells/policy-codes.json) | 11 | 1 | - | `adapter-api`, `auth`, `aws/terraform`, `trust`, `value`, `wire` |
| [`pool-due-move`](shells/pool-due-move.json) | 19 | 0 | - | `cell-due`, `cell`, `host`, `log`, `writer` |
| [`pool-feed`](shells/pool-feed.json) | 46 | 5 | - | `adapter-server`, `host`, `pool-feed` |
| [`predicate-erasure`](shells/predicate-erasure.json) | 35 | 0 | - | `database`, `erase-ledger`, `erasure`, `fold-core`, `fold-persisted`, `history`, `host`, `log`, `value`, `writer` |
| [`prepared-execution`](shells/prepared-execution.json) | 2 | 0 | - | `session` |
| [`primary-row-page`](shells/primary-row-page.json) | 15 | 0 | - | `database`, `fold-persisted`, `typed-memory`, `typed` |
| [`public-health`](shells/public-health.json) | 4 | 0 | - | `host` |
| [`publication-pages`](shells/publication-pages.json) | 6 | 0 | - | `adapter-api`, `adapter-server` |
| [`purge-receipt`](shells/purge-receipt.json) | 33 | 2 | - | `adapter-api`, `cell-due`, `cell-membership`, `cell-records`, `cell`, `database`, `erase-ledger`, `erasure`, `lineage`, `writer` |
| [`queries-filter`](shells/queries-filter.json) | 8 | 0 | - | `query-scan`, `query`, `session`, `value` |
| [`quota-backstop`](shells/quota-backstop.json) | 4 | 1 | - | `adapter-server`, `cell-due`, `cell-membership`, `cell-records`, `cell`, `deploy`, `host`, `log`, `tx`, `writer` |
| [`r60-birth`](shells/r60-birth.json) | 2 | 0 | - | `fold-persisted`, `tx` |
| [`r79-applied`](shells/r79-applied.json) | 2 | 0 | - | `adapter-server`, `conformance` |
| [`r79-certified-fork`](shells/r79-certified-fork.json) | 1 | 1 | - | `cell` |
| [`r79-lineage-head`](shells/r79-lineage-head.json) | 2 | 0 | - | `adapter-api`, `cell` |
| [`r79-restore-certificate`](shells/r79-restore-certificate.json) | 1 | 0 | - | `adapter-server` |
| [`r97-shard-anchor`](shells/r97-shard-anchor.json) | 3 | 0 | - | `fold-persisted`, `tx`, `value` |
| [`ranked-window`](shells/ranked-window.json) | 8 | 0 | - | `typed` |
| [`reaction-debt`](shells/reaction-debt.json) | 15 | 0 | - | `adapter-server`, `cell`, `row-deadlines`, `typed-memory`, `typed` |
| [`read-consistency`](shells/read-consistency.json) | 42 | 0 | - | `adapter-api`, `adapter-server`, `cell`, `database`, `index`, `tx`, `typed`, `writer` |
| [`read-reply-edep`](shells/read-reply-edep.json) | 13 | 0 | - | `adapter-server`, `database`, `rust/proto`, `typed-memory` |
| [`reader-refuses-below-cutover-floor`](shells/reader-refuses-below-cutover-floor.json) | 1 | 0 | - | `cell` |
| [`receipt-extension`](shells/receipt-extension.json) | 13 | 1 | - | `tx` |
| [`receipt-handoff`](shells/receipt-handoff.json) | 9 | 2 | - | `tx`, `typed-memory`, `typed` |
| [`receipt-namespace-encoding`](shells/receipt-namespace-encoding.json) | 3 | 0 | - | `adapter-api`, `trust`, `typed` |
| [`reclaim-kernel-step`](shells/reclaim-kernel-step.json) | 12 | 4 | - | `reclaim` |
| [`reclaim-wiring`](shells/reclaim-wiring.json) | 27 | 3 | - | `erasure`, `lineage`, `log`, every crate |
| [`record-extension`](shells/record-extension.json) | 10 | 1 | - | `fold-persisted`, `format`, `host`, `log`, `tx`, `writer` |
| [`recorded-request`](shells/recorded-request.json) | 22 | 0 | - | `adapter-server`, `tx`, `typed` |
| [`recovery-certificate`](shells/recovery-certificate.json) | 61 | 4 | - | `adapter-api`, `adapter-server`, `cell`, `crypto`, `fold-persisted`, `keys`, `s3`, `writer` |
| [`region-answer`](shells/region-answer.json) | 5 | 1 | - | `cell`, `host`, `writer`, every crate |
| [`region-exposure`](shells/region-exposure.json) | 5 | 0 | - | `cell`, `writer` |
| [`registered-retained-roots`](shells/registered-retained-roots.json) | 61 | 3 | - | `cell`, `erasure`, `fold-persisted`, `reclaim-ledger`, `tx`, `typed-memory`, `writer`, every crate |
| [`registry-discovery-edep`](shells/registry-discovery-edep.json) | 5 | 0 | - | `adapter-server`, `typed` |
| [`remote-port`](shells/remote-port.json) | 2 | 4 | - | `cell`, `writer` |
| [`reservation-order`](shells/reservation-order.json) | 97 | 2 | - | `adapter-server`, `cell-records`, `cell`, `database`, `fold-persisted`, `format`, `index-witness`, `tx`, `typed`, `writer` |
| [`restorable-floor`](shells/restorable-floor.json) | 86 | 2 | - | `cell-records`, `cell`, `erasure`, `fold-persisted`, `history`, `host`, `log`, `reclaim-ledger`, `reclaim`, `tx`, `writer`, every crate |
| [`restore-chain`](shells/restore-chain.json) | 37 | 0 | - | `adapter-server`, `cell-records`, `cell`, `database`, `fold-persisted`, `history`, `log`, `reclaim-ledger`, `writer` |
| [`restore-fork-cut-t-regression`](shells/restore-fork-cut-t-regression.json) | 2 | 0 | - | `fold-persisted` |
| [`restore-mark-versions`](shells/restore-mark-versions.json) | 4 | 0 | - | `adapter-server`, `cell-records`, `cell`, `log` |
| [`restore-receipt-coordinates`](shells/restore-receipt-coordinates.json) | 8 | 0 | - | `adapter-server`, `cell-records`, `cell`, `tx`, `writer` |
| [`restore-scales`](shells/restore-scales.json) | 32 | 2 | - | `catalog`, `cell-records`, `cell`, `fold-persisted`, `history`, `log`, `reclaim-ledger`, `tx`, `writer` |
| [`resumable-tokens`](shells/resumable-tokens.json) | 8 | 0 | - | `adapter-server`, `cell-records` |
| [`retained-root-after-purge`](shells/retained-root-after-purge.json) | 3 | 0 | - | `fold-persisted`, `lineage` |
| [`retained-trust-predecessor`](shells/retained-trust-predecessor.json) | 18 | 0 | - | `erasure`, `fold-persisted`, `log`, `reclaim-ledger`, `tx`, `writer` |
| [`retirement-gate`](shells/retirement-gate.json) | 4 | 0 | - | `cell`, `erase-ledger`, `erasure` |
| [`reverse-birth`](shells/reverse-birth.json) | 69 | 4 | - | `erasure`, `fold-persisted`, `history`, `lineage`, `log`, `reclaim-ledger`, `reclaim`, `writer` |
| [`root-chain`](shells/root-chain.json) | 13 | 0 | - | `tx`, `writer` |
| [`root-publication-exclusive`](shells/root-publication-exclusive.json) | 9 | 0 | - | `lineage`, `writer` |
| [`root-ranking-coordinates`](shells/root-ranking-coordinates.json) | 2 | 0 | - | `erasure`, `reclaim` |
| [`root-sketches`](shells/root-sketches.json) | 1 | 0 | - | `writer` |
| [`route-journal`](shells/route-journal.json) | 117 | 0 | - | `adapter-api`, `adapter-server`, `cell-membership`, `cell-records`, `cell` |
| [`row-addresses`](shells/row-addresses.json) | 30 | 5 | - | `adapter-server`, `database`, `fold-persisted`, `tx` |
| [`row-deadline-head`](shells/row-deadline-head.json) | 31 | 0 | - | `adapter-api`, `adapter-server`, `history`, `log`, `pool-feed`, `row-deadlines`, `typed-memory`, `typed`, `writer` |
| [`row-deadline-move`](shells/row-deadline-move.json) | 9 | 0 | - | `cell-due`, `cell`, `log`, `row-deadlines` |
| [`row-expiry`](shells/row-expiry.json) | 31 | 0 | - | `adapter-server`, `database`, `tx`, `typed` |
| [`row-filter`](shells/row-filter.json) | 8 | 0 | - | `typed` |
| [`row-lifetime`](shells/row-lifetime.json) | 4 | 0 | - | `adapter-api`, `typed` |
| [`row-settle`](shells/row-settle.json) | 2 | 0 | - | `tx`, `writer` |
| [`s3e-typed-refusals`](shells/s3e-typed-refusals.json) | 20 | 0 | - | `adapter-api`, `cell-due`, `cell`, `fold-persisted`, `rust/proto`, `tx`, `writer` |
| [`saturating-adds`](shells/saturating-adds.json) | 17 | 0 | - | `adapter-server`, `tx`, `typed` |
| [`scalar-trace`](shells/scalar-trace.json) | 14 | 1 | - | `cell-membership`, `eval`, `geometry`, `host`, `index`, `lang`, `pgwire`, `query-operators`, `query-scan`, `query`, `sql-indexes`, `sql`, `text`, `value`, `verification/rtdb` |
| [`scan-page-window-proof`](shells/scan-page-window-proof.json) | 1 | 0 | - | `history` |
| [`scan`](shells/scan.json) | 12 | 5 | - | `fold-core`, `fold-persisted`, `query-scan` |
| [`scope-mail-deleted`](shells/scope-mail-deleted.json) | 1 | 1 | - | `cell-due`, `rust/**` |
| [`scoped-delivery`](shells/scoped-delivery.json) | 31 | 0 | - | `adapter-server`, `cell`, `effects`, `log`, `session`, `trust`, `writer` |
| [`scoped-erase-publication`](shells/scoped-erase-publication.json) | 1 | 0 | - | `erasure` |
| [`scoped-erase`](shells/scoped-erase.json) | 5 | 0 | - | `erasure`, `tx`, `writer` |
| [`scoped-feed-frontier`](shells/scoped-feed-frontier.json) | 6 | 0 | - | `adapter-server`, `host`, `native-api` |
| [`scoped-head-cas`](shells/scoped-head-cas.json) | 3 | 0 | - | `log` |
| [`scoped-progress`](shells/scoped-progress.json) | 6 | 0 | - | `adapter-server`, `native-api`, `session` |
| [`scoped-text-corpus`](shells/scoped-text-corpus.json) | 8 | 0 | - | `host`, `query`, `text-epochs`, `typed` |
| [`seal-evidence`](shells/seal-evidence.json) | 152 | 2 | - | `adapter-api`, `adapter-server`, `cell-records`, `cell`, `erasure`, `fold-persisted`, `history`, `host`, `log`, `pool-feed`, `reclaim-ledger`, `rust/proto`, `tx`, `unit-store`, `value`, `writer`, every crate |
| [`sealed-changes`](shells/sealed-changes.json) | 57 | 4 | - | `adapter-server`, `catalog`, `cell`, `database`, `fold-persisted`, `format`, `host`, `maintenance`, `typed-memory`, `typed`, `writer` |
| [`seat-candidates`](shells/seat-candidates.json) | 1 | 0 | - | `cell-membership` |
| [`seat-roll`](shells/seat-roll.json) | 49 | 1 | - | `cell`, `host`, `log`, `writer` |
| [`section-coverage`](shells/section-coverage.json) | 34 | 3 | - | `adapter-server`, `fold-persisted`, `index`, `maintenance`, `sql-indexes`, `tx`, `typed` |
| [`segment-unit-filter`](shells/segment-unit-filter.json) | 20 | 1 | - | `catalog`, `erasure`, `fold-core`, `fold-persisted`, `format`, `maintenance`, `writer` |
| [`shard-arm-observations`](shells/shard-arm-observations.json) | 3 | 0 | - | `tx` |
| [`shard-capacity`](shells/shard-capacity.json) | 1 | 0 | - | `log` |
| [`shard-clock`](shells/shard-clock.json) | 0 | 1 | - | `writer` |
| [`shard-completeness`](shells/shard-completeness.json) | 2 | 0 | - | `writer` |
| [`shard-disposal`](shells/shard-disposal.json) | 8 | 0 | - | `cell`, `reclaim-ledger`, `writer` |
| [`shard-due-route`](shells/shard-due-route.json) | 9 | 1 | - | `cell-due`, `cell-records`, `cell`, `row-deadlines`, `typed`, `writer` |
| [`shard-expiry`](shells/shard-expiry.json) | 2 | 0 | - | `tx` |
| [`shard-flush-erasure`](shells/shard-flush-erasure.json) | 10 | 0 | - | `fold-core`, `reclaim`, `writer` |
| [`shard-holder-reads`](shells/shard-holder-reads.json) | 7 | 1 | - | `cell`, `tx`, `typed`, `value` |
| [`shard-lifecycle-guard`](shells/shard-lifecycle-guard.json) | 6 | 1 | - | `cell`, `fold-persisted`, `writer` |
| [`shard-placement`](shells/shard-placement.json) | 2 | 0 | - | `history` |
| [`shard-ranked-merge`](shells/shard-ranked-merge.json) | 4 | 1 | - | `index`, `typed` |
| [`shard-records`](shells/shard-records.json) | 3 | 0 | - | `tx`, `writer` |
| [`shard-routers`](shells/shard-routers.json) | 7 | 0 | - | `cell`, `erasure`, `writer` |
| [`shard-shares`](shells/shard-shares.json) | 18 | 0 | - | `fold-persisted`, `query-scan`, `query` |
| [`shard-sweep`](shells/shard-sweep.json) | 3 | 1 | - | `tx`, `writer` |
| [`shard-tenure-fences`](shells/shard-tenure-fences.json) | 1 | 0 | - | `tx` |
| [`shard-text-epochs`](shells/shard-text-epochs.json) | 6 | 4 | - | `database`, `fold-persisted`, `text-epochs`, `tx` |
| [`shard-total-clearance-transfer`](shells/shard-total-clearance-transfer.json) | 0 | 1 | - | `tx` |
| [`sharded-serving`](shells/sharded-serving.json) | 3 | 0 | - | `fold-persisted`, `plan` |
| [`share-row-addresses`](shells/share-row-addresses.json) | 3 | 0 | - | `tx` |
| [`shared-reach`](shells/shared-reach.json) | 48 | 1 | - | `blob`, `erasure`, `reclaim-ledger`, `unit-store`, `writer` |
| [`signed-slice-replacement`](shells/signed-slice-replacement.json) | 6 | 0 | - | `index`, `maintenance` |
| [`slice-handoff`](shells/slice-handoff.json) | 1 | 1 | - | `tx` |
| [`sort-cutoff`](shells/sort-cutoff.json) | 12 | 1 | - | `query-operators`, `sql-indexes`, `text` |
| [`span-admission`](shells/span-admission.json) | 1 | 0 | - | `adapter-server` |
| [`speculative-submit-settlement`](shells/speculative-submit-settlement.json) | 11 | 0 | - | `adapter-server`, `writer` |
| [`split-handoff`](shells/split-handoff.json) | 2 | 0 | - | `format`, `tx` |
| [`sql-pinned-capture`](shells/sql-pinned-capture.json) | 27 | 1 | - | `cell`, `fold-persisted`, `host`, `query-scan`, `query`, `sql-indexes` |
| [`sql-preparation-handoff`](shells/sql-preparation-handoff.json) | 2 | 0 | - | `pgwire`, `session` |
| [`stage-leases`](shells/stage-leases.json) | 13 | 1 | - | `fold-persisted`, `tx`, `writer` |
| [`staged-publication`](shells/staged-publication.json) | 129 | 2 | - | `adapter-api`, `adapter-server`, `database`, `erasure`, `fold-persisted`, `reclaim-ledger`, `tx`, `typed`, `writer` |
| [`staged-remote`](shells/staged-remote.json) | 1 | 0 | - | `writer` |
| [`staging-disposal`](shells/staging-disposal.json) | 39 | 0 | - | `blob`, `cell`, `erasure`, `log`, `reclaim-ledger`, `s3`, `store`, `unit-store`, `writer` |
| [`standing`](shells/standing.json) | 23 | 1 | - | `cell-records`, `cell`, `log`, `tx`, `writer` |
| [`stream-order`](shells/stream-order.json) | 1 | 0 | - | `history` |
| [`strict-scan-producer`](shells/strict-scan-producer.json) | 4 | 0 | - | `adapter-api`, `adapter-server` |
| [`sub-reader-common-to`](shells/sub-reader-common-to.json) | 3 | 0 | - | `adapter-server` |
| [`sub-reader-pin-bound`](shells/sub-reader-pin-bound.json) | 3 | 0 | - | `adapter-server`, `database` |
| [`submit-reader-scope`](shells/submit-reader-scope.json) | 12 | 0 | - | `adapter-api`, `adapter-server`, `auth`, `rust/proto`, `trust`, `writer` |
| [`suspension`](shells/suspension.json) | 110 | 3 | - | `adapter-server`, `cell-records`, `cell`, `erasure`, `lineage`, `log`, `tx`, `typed`, `writer` |
| [`system-xact`](shells/system-xact.json) | 5 | 1 | - | `adapter-api`, `rust/proto`, `tx`, `typed` |
| [`telemetry-network`](shells/telemetry-network.json) | 5 | 1 | - | `host`, `outbound` |
| [`tenure-fences`](shells/tenure-fences.json) | 87 | 4 | - | `adapter-server`, `cell-membership`, `cell-records`, `cell`, `database`, `fold-persisted`, `identity`, `log`, `rust/proto`, `tx`, `typed`, `writer` |
| [`terminal-cut-time`](shells/terminal-cut-time.json) | 4 | 0 | - | `cell`, `writer` |
| [`terminal-disposal`](shells/terminal-disposal.json) | 35 | 1 | - | `adapter-server`, `cell`, `erasure`, `keys`, `lineage`, `log`, `reclaim`, `writer` |
| [`terminal-principal-revocations`](shells/terminal-principal-revocations.json) | 17 | 0 | - | `adapter-server`, `cell-records`, `deploy`, `domain`, `fold-persisted`, `identity` |
| [`terminal-split`](shells/terminal-split.json) | 11 | 0 | - | `adapter-server`, `cell-records`, `cell`, `fold-persisted`, `log` |
| [`terminal-successor`](shells/terminal-successor.json) | 67 | 0 | - | `cell-records`, `cell`, `database`, `erase-ledger`, `erasure`, `fold-persisted`, `history`, `lineage`, `log`, `writer` |
| [`terraform-outputs`](shells/terraform-outputs.json) | 0 | 0 | `terraform_outputs` | `**/terraform` |
| [`text-labels`](shells/text-labels.json) | 5 | 0 | - | `tx` |
| [`text-statistics-epoch`](shells/text-statistics-epoch.json) | 74 | 0 | - | `fold-persisted`, `query`, `text-epochs`, `tx`, `typed`, `writer` |
| [`threshold-root`](shells/threshold-root.json) | 13 | 1 | - | `adapter-server`, `grpc`, `trust` |
| [`time-window`](shells/time-window.json) | 5 | 0 | - | `tx`, `writer` |
| [`timed-global`](shells/timed-global.json) | 6 | 0 | - | `tx`, `value`, `writer` |
| [`top-page-salt`](shells/top-page-salt.json) | 6 | 0 | - | `fold-persisted` |
| [`total-bound`](shells/total-bound.json) | 8 | 0 | - | `adapter-api`, `tx`, `typed` |
| [`typed-busy`](shells/typed-busy.json) | 13 | 1 | - | `adapter-api`, `adapter-server`, `database`, `log`, `pgwire`, `wire` |
| [`typed-place-hint`](shells/typed-place-hint.json) | 4 | 0 | - | `adapter-server`, `rust/proto`, `tx` |
| [`typed-place`](shells/typed-place.json) | 15 | 2 | - | `adapter-api`, `cell-due`, `cell-membership`, `cell-records`, `cell`, `database`, `fold-persisted`, `tx`, `typed`, `writer` |
| [`typed-register-namespace`](shells/typed-register-namespace.json) | 8 | 0 | - | `blob`, `deploy`, `identity-aws`, `store` |
| [`unit-binding-retirement`](shells/unit-binding-retirement.json) | 29 | 1 | - | `adapter-api`, `adapter-server`, `erase-ledger`, `fold-persisted`, `tx`, `typed-memory`, `typed`, `writer` |
| [`unit-lineage-attach`](shells/unit-lineage-attach.json) | 7 | 0 | - | `database`, `tx`, `typed-memory`, `typed` |
| [`version-ceiling`](shells/version-ceiling.json) | 10 | 0 | - | `log` |
| [`version-ordinal-index`](shells/version-ordinal-index.json) | 12 | 0 | - | `tx`, `typed-memory`, `typed` |
| [`version-time`](shells/version-time.json) | 67 | 4 | - | `**`, `catalog`, `database`, `fold-core`, `fold-persisted`, `format`, `history`, `maintenance`, `query-scan`, `session`, `tx`, `value`, `writer` |
| [`view-cache`](shells/view-cache.json) | 91 | 3 | - | `adapter-server`, `database`, `erase-ledger`, `fold-persisted`, `host`, `log`, `native-api`, `query`, `resolve`, `session`, `writer` |
| [`whole-stream`](shells/whole-stream.json) | 6 | 2 | - | `adapter-api`, `adapter-server`, `grpc`, `native-api`, every crate |
| [`window-pending`](shells/window-pending.json) | 45 | 0 | - | `log`, `native-api`, `session`, `tx`, `writer` |
| [`witness-owners`](shells/witness-owners.json) | 2 | 0 | - | `tx` |
| [`witnessed-assignment`](shells/witnessed-assignment.json) | 10 | 0 | - | `tx`, `writer` |
| [`write-kinds`](shells/write-kinds.json) | 5 | 0 | - | `tx`, `writer` |
| [`writer-base-homes`](shells/writer-base-homes.json) | 4 | 0 | - | `writer` |
| [`xact-grouped`](shells/xact-grouped.json) | 2 | 0 | - | `writer` |

<!-- end index: live-shells -->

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

A row says that its function decides nothing, and the census then counts the function as covered.
A wrong row therefore hides an open decision, and the coverage number is only as true as this register.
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
| `only the log's covered puncture reaches the record protection` | `RecordProtection::puncture` takes a `ReleasedRecord` by value, and only `ReleasedRecord::of`, private to the log crate, makes one. |
| `the puncture behind the basis stays private` | The functions behind `puncture_frame` take the same value. |
| `a frame is punctured only at a position its trim basis covers` | The Verus contract of `ReleasedRecord::of`. The law on `trim_basis.rs` still binds the segment's own check. |
| `a puncture without a basis exists in tests alone` | `puncture_fixture` needs `ReleasedRecord::fixture`, whose test gate is the one law left. |
| `only the ledger's register decision forms a trim cut` | `held` is a function of `rtdb-log-release`, which only `rtdb-log` and `rtdb-reclaim-ledger` may depend on (`EXCLUSIVE` in `tools/crate-graph/ideal.py`). Cargo refuses the name in any other crate. |
| `only the archive's index accounts for a history` | The same, for `account::by_archive`. |
| `only the ledger's stored ending gives up a history` | The same, for `ending::recorded`. |
| `only the ledger's trim decision forms a trim basis` | `DatabaseLog::confirm_trim` takes a `TrimCut` by value. The ledger gives one to `CollectionRecords::trim_basis` alone. |
| `only the archive's index accounts for kept records` | `KeptRecords::of` is `pub(super)` and its field is private, so only `seal_archive` can make one. |

| Prior law of `recovery-certificate` | What enforces it now |
| --- | --- |
| `a recovery bucket is destroyed and closed only on a keeper round past its expiry`, its clause on `destroy` | `ExpiredBucket` and `DestroyedBucket` have a module of their own. `ExpiredBucket::of` alone makes the first, and `ExpiredBucket::destroy` takes it by value and alone makes the second. The law still binds the reading of the round. |

| Prior law of `keyring-lease` | What enforces it now |
| --- | --- |
| `the lease cache rejects replies at or after their original deadline` | The same text is in `a lease slot refuses to store a lease that has already expired`. That a lease does not run at its end is the Verus contract of `is_running` in `keys/src/keyrings/lease_step.rs`. |

| Prior law of `family-erase-seal` | What enforces it now |
| --- | --- |
| `time arithmetic cannot wrap a horizon into the past` | The Verus contract of `horizon` in `keys/src/family_head/retired_floor.rs`: a sum past the clock is no horizon. |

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
| The part of `hosted database lifecycle checks the verb in trust before dispatch` that names the access of each verb, and the four mutants of it | Verus `cell_call_access` over `needed` and `gate` in `cell/lifecycle/verb_step.rs`. The law still binds the calls and their order. |

| Prior law of `authz-erasure`, `staged-publication` and `suspension` | What enforces it now |
| --- | --- |
| The right and the seat that a call opens its writer with | `Call::bind` is private, and `Call::bind_writer` takes a `WriterVerb`, so no caller can name a right. Verus `writer_access` proves which right and seat each verb needs. A submit session and a read at the writer open through the same function, and only `reopens` answers a second ask. `suspension` still binds that the epoch of an EraseStatus request reaches `WriterVerb::EraseStatus`, and that `reopens` is given the real refusal and epoch. |
| The lock call in `the read handoff still checks its custody delivery grant` (`scoped-delivery`) and in `a read publishes its delivery view only for a page that passed its checked read` (`suspension`) | Both laws are unchanged. Their text names the call that recovers a poisoned lock, because production no longer unwraps it. |

| Prior law of `resumable-tokens`, `pending-dues-scope`, `owner-page-routing` and `authz-copy-publication` | What enforces it now |
| --- | --- |
| The comparison in each rule that bounds a continuation or a watermark, or that lets only one of two fields be present | Verus `field_shape` over `token` and `pair`. Each rule still binds which fields the decoder gives them, and with which limit. |

| Prior law of `every-place-authority` and `span-admission` | What enforces it now |
| --- | --- |
| The rights and the scope that `the live every-place read requires the current writer epoch or unrestricted Read over the database (R79 §3.6)` and `only Write with explicit SPAN and unrestricted Read admits the epoch-free guard (R79 S4)` combine | Verus `place_authority` over `reads_every_place` and `guard`. The rules still bind which facts of the principal the functions get, and the refusal. |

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

| Prior law of `edep-upper-bound` and `owner-edep` | What enforces it now |
| --- | --- |
| `D5 records first presence and only strict increases` and `R103 only a strictly greater stamp raises the owner register` | The register holds a `ValueLine`, whose entries are private to `history/value_line.rs`. `join_at` matches all four answers of `ValueLine::rise`, whose Verus contract is `rise_of`, and `ValueLine::enter` refuses a version that the line already reaches. |
| `D5 checkpoint validates both coordinate and dependency order` | The decoder has no other way to build a line than `rise` and `enter`. |
| `D5 trim retains the predecessor at the floor` | The Verus contract of `ValueLine::trim_below`: what stays is `kept`, which answers each cut from the floor on as before (`kept_reads`). |
| `R103 a read uses the retained prefix at its cut` | The Verus contract of `ValueLine::at`. |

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

### The history of the census declarations

| Prior law of `deadline-copies` | What enforces it now |
| --- | --- |
| `a replaced declaration leaves once its successor is older than the floor` | `DeclaredLine` in `history/declared_line.rs` has private fields and `forget_below` is its one step that drops a value for a floor. Verus `declared_line` proves which values leave, and that no readable cut changes its answer. |

## Receipt rows after removal of placed handoff

The former `retaining_places` filter was the only source of a missing receipt row or excluded deadline edits.
`receipt-handoff` now requires both resolution and replay to stage a receipt with its units. The writer takes a mandatory row and appends it before finalizing the buffer.
The controls suppress the row in either caller or in the writer, omit the submitted frame or restore an obsolete filter.
The receipt, fingerprint, namespace and anchor come from the same borrowed transaction. A control replaces its fingerprint during construction.
`typed-place` checks application of every carried row deadline. The mutation skips an edit.
`staged-publication` binds both native receipt paths to the verified intent check. The controls assume evidence at either boundary or substitute the receipt fingerprint for the retained intent.
`receipt-extension` traces both writers through `Writer::receipt_len` and `Writer::write`. Controls drop the answer charge or adapter evidence, replace the outer prefix or bypass a generated leaf codec. Refusal controls alter the projected kind, default, prior-use flag, declared code and received label. The remaining bindings trace both calls to `try_map` and the head and cause checks after `paired`.

## Ordered keeper groups

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `append-witness` sends the original batch on the captured seat. | Strengthened. | The ordinary sender splits the entire batch before sending a range. The held sender preserves each checked descriptor and refines the writer claim before awaiting the reply. The controls change the input slice, byte count, refusal, range, ceiling or writer claim. Verus `append_groups` checks the partition, the copied descriptors and the two keeper claim constructors. |
| The sender observes the same verified packet it received before retrying or publishing. | Rebound to one evidence transfer and a shared covering index. | The controls replace the selected source or sending opening, drop the original links or omit a prefix update. Verus `packet_cover` checks the index against the full settlement history. |
| Prepared submission matches every verified group. | Rebound to `prepared::bind`. | `append-witness` ties the native payload size, original digest, receipt identity, adjacency verdict and ceiling to the checked loop. Verus `append_groups` checks the count, first mismatch and Logkeeper refinement direction. |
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
| Replacement pages must match the folded declaration and recorded data time. | Preserved and strengthened for an inherited mask. | `adopted-census.json` binds both writer and replay to the same predecessor suffix and canonical encoder. The written replay regression swaps a stale root with equal declaration, data time, moment and totals. A mismatch passes only where the definitions show a commit that dropped a table and defined it again, and only in the moments of such a table and of the ungrouped rows. One mutant drops each condition. |
| An inherited mask advances only its committed issuer prefixes. | Strengthened to open the unreflected suffix before replay publication. | `adopted-census.json` binds the predecessor coverage and committed upper bound. The written ledger regression checks an uncommitted upper bound, a missing endpoint and an issuer advancing beyond the original bound. |
| A lineage mask signs its text correction against the same captured issuer suffix. | MOVED to the shared predecessor-prefix accessor. | `text-statistics-epoch.json` still binds the same lower and upper bounds, signed correction, and append. Its mutant still removes the lower bound. |
| Restore keeps the governing declaration and the cap's data time with moments at the authenticated marker. | Preserved, with typed refusal of moment regression in preparation and replay. | `adopted-census.json` binds the marker and cap independently. The integral regression now checks unchanged state after a regressing Restore moment before accepting a later marker. |

## Sampled PoolHeadReplay ceiling

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| A replay starts at the decode-checked continuation when present and returns the position actually consumed. | MOVED to `PoolFeed::read_replay_page` for selection of the starting position, with the adapter retaining position encoding. | `pool-feed.json` follows both decoded endpoints and the continuation to the bounded owner. Mutants omit the continuation or return the wrong position. |
| Replay returns `Complete` only when there are no undelivered transitions. | Strengthened to require exact settlement at the sampled ceiling, including pages that use the entire examination budget. | The Cell law binds every retained read to its sampled endpoint and forbids a live read. The adapter law retains both the output framing and retry checks. Mutants remove the bound or claim completion early. |
| Keeper expiry repair rejects a substituted, nested or inverted ceiling before keeper routing. | MOVED to `checked_replay_bounds` and shared with public replay admission, including same-owner sequence order. | The existing host controls follow the shared validation. Mutants remove source order or the nested ceiling comparison. |
| Keeper replay settles proved progress before loss and consumes the examination budget even where nothing is disclosed. | Preserved on live repair and added to the sampled path. | The sampled owner checks the returned range and progress before projecting and charges all examined coordinates. Mutants omit the bound check, the examination charge or the prefix settlement. |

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
| Source custody ends before materialized Changes egress, and the original cutoff continues to bound release. | Added for pc-d16 P3. | `change-feed.json` binds the consumed `QueryContext` and requires its original cutoff in `MaterializedDelivery`. The retained-source and cleared-cutoff mutants and the written floor and cutoff regressions cover this boundary. |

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

## 1. Commit `ec352c5cfc` (`refactor(writer): retire multi/sequencer.rs and replace with direct WriteGrant`) — RESTORED (owner ruling 2026-12-07 21:12, "(a) Keep SHARD-v1")

`ec352c5cfc` was reverted as a restoration onto current `origin/main` in lane `shard-restore`: `rust/crates/writer/src/pipeline/sequencer.rs`, `Speculation::grant`, and `Speculation.sequencer` are restored; 22 of the 23 rules removed from `verification/rtdb/shells/funded-clock-range.json` are **MOVED BACK** at full strength with `shell_gate.py` mutation tests (plus `Speculation::grant_witnessed` retained). Rule 19 (`Record::Refuse` terminal rollback) remains **GONE BY DESIGN** because the two-record timed-write protocol (`Record::{Settle, Refuse}`) was deleted in `9d2d9492d5`.

### All 23 rules from `ec352c5cfc` (`verification/rtdb/shells/funded-clock-range.json`)

| # | Prior file | Prior rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `writer/src/multi/sequencer.rs` | `the sequencer grants time after the database-wide predecessor at its batch's maximum floor` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 2 | `writer/src/multi/sequencer.rs` | `a grant's floor is the maximum floor of its batch` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 3 | `writer/src/multi/sequencer.rs` | `an aligned grant starts at the larger of the version above the last taken and the next log position's version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 4 | `writer/src/multi/sequencer.rs` | `an aligned grant checks every version against its record's log position` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 5 | `writer/src/multi/sequencer.rs` | `a framed request takes the next version for its terminal and a single one takes none` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs` (SHARD-v1 §6 cross-shard `Slot`/`Settle` framed grants) + `shell_gate.py` mutant. |
| 6 | `writer/src/multi/sequencer.rs` | `a batch's versions and log positions advance together by each request's slots` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 7 | `writer/src/multi/sequencer.rs` | `a request takes one version, or two with its terminal` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 8 | `writer/src/multi/sequencer.rs` | `every production ask takes the observed time at its floor with no lead` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 9 | `writer/src/multi/sequencer.rs` | `a transaction with a terminal takes the framed slots` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 10 | `writer/src/multi/sequencer.rs` | `a grant's observation is replaced by its batch's floor` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 11 | `writer/src/multi/sequencer.rs` | "the owner of every global record has no ceiling" | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 12 | `writer/src/multi/sequencer.rs` | `a grant's last version is its terminal's, else its own` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 13 | `writer/src/multi/sequencer.rs` | `a grant's frame carries its versions and its time` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Grant::frame` in `writer/src/multi/sequencer.rs` (`Frame::at(self.version).granted(self.time)`, adapted for `9d2d9492d5` removing `Frame.terminal`) + `shell_gate.py` mutant. |
| 14 | `writer/src/multi/sequencer.rs` | `taking a grant raises the last version to the grant's last` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Sequencer::took` in `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 15 | `writer/src/multi/sequencer.rs` | `resuming sets the last version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Sequencer::resume` in `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 16 | `writer/src/multi.rs` | `the home writer's grant follows its pipeline's applied predecessor` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Speculation::grant` in `writer/src/multi.rs`. |
| 17 | `writer/src/multi.rs` | `the home writer grants one request at the owner's gate` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Speculation::grant` in `writer/src/multi.rs` (alongside `Speculation::grant_witnessed`). |
| 18 | `writer/src/multi.rs` | `an appended decision takes its grant at the next log position and moves past its last` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Speculation::took` in `writer/src/multi.rs` + `shell_gate.py` mutants. |
| 19 | `writer/src/multi/writer.rs` | `a Refuse frees the versions after its terminal and resumes the sequencer there` | **GONE BY DESIGN** | `Record::Refuse` / `decide_terminal` deleted in `9d2d9492d5` (`passes/E-write-admission/RECONCILED.md:107-110,262,277`). |
| 20 | `writer/src/multi/writer.rs` | `a reload resumes the sequencer at the head's version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/writer.rs`. |
| 21 | `writer/src/multi/writer.rs` | `a replay resumes the sequencer above the decided versions and the next log position above both` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/writer.rs`. |
| 22 | `writer/src/multi/writer.rs` | `a write recovery resumes the sequencer above the decided versions and the next log position above both` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/writer.rs`. |
| 23 | `writer/src/multi/writer.rs` | `an installed writer resumes on the same line above the head and every decision` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/writer.rs`. |

---

## 2. Commit `d3b8d044b9` (`refactor(writer,cell,session,resolve,tx,format): delete production shard runtime and cross-shard read/write plumbing`) — RESTORED (owner ruling 2026-12-07 21:12, "(a) Keep SHARD-v1")

`d3b8d044b9` (together with `9c1f00bc77`) was reverted as a restoration onto current `origin/main` in lane `shard-restore` per `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/E-write-admission/RECONCILED.md` ("SHARD-v1 stands (owner ruling, 2026-12-07 21:12)"): the production shard runtime (`shard/src/lib.rs`, `shard/src/**`), cross-shard read/write plumbing (`database/src/sharded_read.rs`, `session/src/connection/placed_route.rs`, `ShardBase`, `Resolver::open_across`, `ShardParts`, `EngineParts`, `Across`, `merged_changes`, `open_sharded*`), and `node/tests/sharded.rs` are restored and adapted to current APIs (`WriterCore`, Pass B sections, `KeeperTime`, single-record timed writes).

All 46 shard-runtime shell rules that had been classified `GONE BY DESIGN` below (6 in `aligned-switch.json`, 4 in `shard-image.json`, 12 in `lost-own.json`, 13 in `own-wake.json`, 3 in `funded-clock-range.json`, 2 in `global-stamp.json`, 3 in `placed-row-keys.json`, 3 in `window-pending.json`), plus the repointed sharded branch in `view-cache.json` and the `shard-records.json` mutation test in `shell_gate.py`, are **MOVED BACK** at full strength with `shell_gate.py` mutation tests.

### 2.1 `aligned-switch.json` (14 rules: 8 RESTORED in `1db01892bc`, 6 MOVED BACK)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `tx/src/replay.rs` | `a root of roots or an own stream opens a home replay multiplexed` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py` (`test_an_aligned_replay_turns_multiplexed_at_the_first_multiplexed_frame`). |
| 2 | `tx/src/replay.rs` | `the switch records every retained applied frame on home's stream at its aligned version, then reads multiplexed` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 3 | `tx/src/replay.rs` | `an aligned home replay switches at the first multiplexing frame, before anything of it is read` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 4 | `tx/src/replay.rs` | `outside a multiplexed log a cross-shard or stage-2 record is refused` | **RESTORED** | Restored in `aligned-switch.json` (also bound in `shard-records.json`). |
| 5 | `tx/src/replay.rs` | `another stream's frame, a split's Place or Adopted, a cross-shard record and each stage-2 record multiplex` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 6 | `tx/src/replay.rs` | `a replay folds a frame's witness into its fold metadata whenever it replays home's log, and never in a shard's scope` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 7 | `tx/src/replay.rs` | `a replay read multiplexed from its opening marks the log's start` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 8 | `tx/src/replay.rs` | `an opened replay retaining a multiplexing frame turns multiplexed at its position` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 9 | `shard/src/multi/home.rs` | `home ships every stage-2 record to the shards` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/multi/home.rs` + `shell_gate.py`. |
| 10 | `shard/src/multi/home.rs` | `home's timed globals ship through ships_to_shards` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/multi/home.rs` (adapted from deleted `TimedGlobals::step` to single-record `Record::Tx` in `ships_to_shards` after `9d2d9492d5` retired `Record::{Settle, Refuse}`) + `shell_gate.py`. |
| 11 | `shard/src/multi/topology.rs` | `a shard's global records are the frames home ships` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/multi/topology.rs`. |
| 12 | `shard/src/owner/writer.rs` | `every shard writer folds Prepare, Stream and VersionLease at their versions` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| 13 | `shard/src/owner/writer.rs` | `home's writer of shards folds every frame's witness after a split, as its replay of home's log does` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| 14 | `shard/src/catalog_flush.rs` | `a root of roots folds the witnesses home's log carries and those its group's first frame carries` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/catalog_flush.rs` + `shell_gate.py`. |

### 2.2 `shard-image.json` (12 rules: 8 RESTORED in `1db01892bc`, 4 MOVED BACK)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 3 | `fold-persisted/src/pages/pages.rs` | `an image records its frontier only where it differs from its position, and reads the position otherwise` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages.rs` + `shell_gate.py`. |
| 4 | `fold-persisted/src/pages/pages.rs` | `a catalog's frontier is its image's at the root's own position` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages.rs`. |
| 5 | `fold-persisted/src/pages/pages.rs` | `a catalog records its frontier in its image` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages.rs`. |
| 6 | `format/src/envelope/chained.rs` | `a checkpoint publication writes a frontier only where it differs from its position and refuses one equal to it` | **MOVED** | The XTDB `CheckpointPublish` envelope is deleted (pass B X6-h); the law is restated as `a root publish section writes a frontier only where it differs from its position and refuses one equal to it` in `shard-image.json` at `rust/crates/fold-persisted/src/sections/catalog.rs` (`RootPublish`), with a refusal and a write mutant in `shell_gate.py`. |
| 7 | `tx/src/replay.rs` | `frames_in holds the frames above after and at or below through` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/tx/src/replay.rs`. |
| 8 | `fold-persisted/src/pages/pages/tables.rs` | `image_complete compares versions against the root's frontier` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages/tables.rs` + `shell_gate.py`. |
| 9 | `shard/src/catalog_flush.rs` | `a shard's root records the frontier and position its entry carries` | **MOVED BACK** | Restored in `shard-image.json` on `shard/src/catalog_flush.rs` + `shell_gate.py`. |
| 10 | `shard/src/catalog_flush.rs` | `a shard's flush publishes its root only when its image is complete, as home's flush does` | **MOVED BACK** | Restored in `shard-image.json` on `shard/src/catalog_flush.rs` + `shell_gate.py`. |
| 11 | `shard/src/owner/reads/exact.rs` | `plan_exact plans every shard's part from its read root and its stream above that root's frontier` | **MOVED BACK** | Restored in `shard-image.json` on `shard/src/owner/reads/exact.rs` + `shell_gate.py`. |
| 12 | `shard/src/owner/reads/exact.rs` | `a part's suffix is its streams' frames in (frontier, v]` | **MOVED BACK** | Restored in `shard-image.json` on `shard/src/owner/reads/exact.rs`. |

### 2.3 `lost-own.json` (12 rules: all 12 MOVED BACK)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `shard/src/multi/home/own.rs` | `an unresolved lost append at or below a version blocks completeness through it` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 2 | `shard/src/multi/home/own.rs` | `a lost append records its versions as lost and its owed batches with them` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 3 | `shard/src/multi/home/own.rs` | `the read back starts below the lowest lost version` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 4 | `shard/src/multi/home/own.rs` | `a lost frame the read holds is reported landed and an owed one it does not hold is owed again` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 5 | `shard/src/multi/home/own.rs` | `a landed frame is forwarded at most once` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 6 | `shard/src/multi/home.rs` | `completeness checks the lost appends` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home.rs` + `shell_gate.py`. |
| 7 | `shard/src/multi/own/own_log.rs` | `the port resolves a lost append only from a read after taking the database over` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 8 | `shard/src/multi/own/own_log.rs` | `the writer's reopen resolves a lost append only from a read after taking the database over` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 9 | `shard/src/multi/own/own_log.rs` | `a failover resolves a lost append only after the takeover and the epoch fence` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 10 | `shard/src/multi/own/own_log.rs` | `a copied tail past U is refused` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 11 | `shard/src/multi/own/own_log.rs` | `an adopted copied tail is bounded by U before the receiver applies it` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 12 | `shard/src/multi/own/own_log.rs` | `a merged copied tail is bounded by U before home's writer applies it` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |

### 2.4 `own-wake.json` (13 rules: all 13 MOVED BACK)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `shard/src/multi/sharded.rs` | `the wake takes each shard database over, then reads its stream by version above the listed root's frontier, with home's global records over the same versions` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 2 | `shard/src/multi/sharded.rs` | `the woken writer replays its stream with the global records, and home learns the replayed head` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 3 | `shard/src/multi/sharded.rs` | `a woken root above Stream is the own gate's and one at or below it is home's log's` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 4 | `shard/src/multi/sharded.rs` | `the wake ends with home's beacon` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 5 | `shard/src/multi/sharded.rs` | `an own log is trimmed only after the root of roots listing its root is published` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 6 | `shard/src/multi/sharded.rs` | `an own log is trimmed only through a listed root above Stream, below the own gate's replay start` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 7 | `shard/src/multi/own/own_log.rs` | `the tail across reads home's log through Stream and the own log above it, by version` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 8 | `shard/src/multi/writer/adoption.rs` | `a replayed stream applies every global record below a frame before it, then the rest` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/writer/adoption.rs` + `shell_gate.py`. |
| 9 | `shard/src/multi/writer/adoption.rs` | `a copied adopted tail folds only the giver frames at or below its Place` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/writer/adoption.rs` + `shell_gate.py`. |
| 10 | `shard/src/multi/home/own.rs` | `resumed_own raises the stream's head to the replayed head` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 11 | `shard/src/multi/home.rs` | `a home over a lease resumes above its version and time` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/home.rs` + `shell_gate.py`. |
| 12 | `shard/src/multi/home.rs` | `a version of the old lease above the stream's head is not complete` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/home.rs` + `shell_gate.py`. |
| 13 | `shard/src/owner/flush.rs` | `the trim point is the lowest replay start, at most the tail` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/owner/flush.rs` + `shell_gate.py`. |

### 2.5 Trimmed rules in surviving shells (`d3b8d044b9`) — all 11 MOVED BACK

| Shell | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| `funded-clock-range.json` | `session/src/connection/placed_write.rs` | `the anchor chooses only the request's place and the claim is sealed from the evidence alone` | **MOVED BACK** | Restored in `funded-clock-range.json` on `session/src/connection/placed_write.rs` (with `route.anchor` via `placed_route.rs`) + `shell_gate.py`. |
| `funded-clock-range.json` | `resolve/src/resolver/writer_batch.rs` | `an across batch's base is home's part re-cut at the read's version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `resolve/src/resolver/writer_batch.rs` + `shell_gate.py`. |
| `funded-clock-range.json` | `resolve/src/resolver/writer_batch.rs` | `materialization looks an entity up in the base and every other part holding its table, keeping the first found` | **MOVED BACK** | Restored in `funded-clock-range.json` on `resolve/src/resolver/writer_batch.rs` + `shell_gate.py`. |
| `global-stamp.json` | `shard/src/owner/reads/exact.rs` | `an exact image folds a global transaction's table-free effects at its version and the time it took` | **MOVED BACK** | Restored in `global-stamp.json` on `shard/src/owner/reads/exact.rs` + `shell_gate.py`. |
| `global-stamp.json` | `shard/src/owner/writer.rs` | `a live shard writer folds a global transaction's table-free effects at its version and the time it took` | **MOVED BACK** | Restored in `global-stamp.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `placed-row-keys.json` | `shard/src/owner/writer.rs` | `a DeletePlaced is routed to the place of its row's iid at its locality value` | **MOVED BACK** | Restored in `placed-row-keys.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `placed-row-keys.json` | `shard/src/owner/writer.rs` | `a placed delete is row work, not home's alone` | **MOVED BACK** | Restored in `placed-row-keys.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `placed-row-keys.json` | `shard/src/owner/writer.rs` | `a placed delete never gates a grant` | **MOVED BACK** | Restored in `placed-row-keys.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `window-pending.json` | `shard/src/owner/writer.rs` | `a shard writer judges a write's not_before on its grant's keeper-witnessed lower bound` | **MOVED BACK** | Restored in `window-pending.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `window-pending.json` | `shard/src/owner/writer.rs` | `a shard writer's window-pending answer releases its versions and writes no frame` | **MOVED BACK** | Restored in `window-pending.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `window-pending.json` | `shard/src/owner/writer/cross.rs` | `a cross-shard coordinator judges a write's not_before on its grant's keeper-witnessed lower bound and answers window-pending without a frame` | **MOVED BACK** | Restored in `window-pending.json` on `shard/src/owner/writer/cross.rs` + `shell_gate.py`. |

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

REDESIGNED: `retirement-gate` requires the existing `family-subjects`, `placed-family-member-point` and `unit-binding-retirement` laws whenever it is checked.
The gate binds the private authority, the readiness call and both producer declarations in `EnabledRetirement::authorize`, both typed setters, and the typed eligibility check.
Mutation controls drop each producer, skip readiness, bypass the checked authority and remove or break each required shell.
The existing readiness checks at configuration decode, domain assembly and database open remain bound.

### CU1 lineage attachment

| Law | Disposition | Binding |
| --- | --- | --- |
| LW admission and atomic replacement | New | `unit-lineage-attach` binds the common descendant witness, closure, create-only subject record, Adopt cleanup, and the anchor owner's replay verdict. |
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

## Governed live pending dues

| Law | Binding and rejected mutation |
| --- | --- |
| R78 owner, row range and coordinate isolation | `pending-dues-scope` keeps owner-limited opens, owner-root binding for raw continuations, coordinate filtering for fired and suspended slots, and the authority-bound watermark. Its controls reject scanning other owners and ignoring coordinate or selection bindings. |
| R12 holder identity and durable firing | `shard-slots-move` follows the holder check into the captured pending page. `fired-row-dues` retains its durable firing and handoff laws and checks the owner image and admitted scope used for disclosure. |
| Raw deadline discovery and watch authority | `fired-row-dues` binds armed and fired pages, pool-watch polls and WatchSession pool feeds to the unrestricted scope check before cursor or feed I/O. It rejects bypasses and signed due delivery on the per-database subscription. |
| Unrestricted deadline holders | `fired-row-dues` requires masked liveness at HOME and permits a shard custodian to supply its unrestricted due from the pending slot. Its controls reject bypassing HOME liveness, requiring a visibility declaration at HOME, and forcing the shard custodian through the HOME check. |
| Authorized deadline frontier | `pending-dues-scope` rejects collecting fired or suspended dues before row visibility, using an address outside the disclosed page as the watermark, binding to a raw data position in place of its mask, and signing traversal rows. |
| Opaque continuation and watermark | `history-evidence-requests` and `pending-dues-scope` require authenticated opening against the admitted selection, cell, pool and capture. The targeted mutations reject plaintext decode and plaintext emission. |
| R83 maximal paging addresses | `resumable-tokens` includes the authenticated envelope and its discriminator in both ingress ceilings. Its mutations reject a short limit and omitted envelope overhead. |

## Publish receipt precedence

| Law | Disposition | Binding |
| --- | --- | --- |
| Publish must pass its fresh writer binding before reading its receipt | **GONE BY DESIGN** | pc-d11 F1 permits only identity and serving prerequisites before classification. |
| R60 Publish receipt replay before fresh order | **MOVED** | staged-publication and reservation-order require replay after accepted-prefix refresh and before scope, grant, epoch and turn checks. The controls reject promoting fresh gates above the lookup and dropping the indeterminate effect. |
| P11 support for a ticket or a conflict grant request | **MOVED** | reservation-order binds both request forms to the queued turn requirement. staged-publication requires the mounted-policy check on the vacant path. |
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
| Recovery publication selection | `recovery-certificate` reopens the newest eligible publication after regional verification. Only the exact same committed selection releases the result, and an ambiguous newer publication holds coverage. |
| Deployment | E2 and E4 activation require the final-phase TLC results and E2 consensus fault evidence in `VERIFY-DEBT.md`. Existing strict D1, R97 and positional purge law bindings remain active until their owning cutovers. |
| K11 staged family-head protocol | `family-head` binds witness-first reads, the scope and digest check, both preparations before the CAS, and recovery of the original journal revision. Controls remove the second preparation, take the selected digest from a region, skip digest verification, or substitute the live tip for the original winner. |
| K11 canonical regional header opening | `family-head` requires the material port to return the committed bytes and the passive protocol to verify the exact witness-selected revision, digest and scope. The written controls corrupt and extend the regional bytes, substitute the predecessor and remove the scope or digest check. |
| K11 preparation custody | `family-head` requires the original quorum-confirmed outcome before settling either regional preparation. An open epoch stays pending. Settlement is retryable outside the commit result and fences late writes. The model exercises exact loser reclamation and rejects reclaim before the epoch closes or while the committed chain references a shared digest. |
| K11 exact view inspection | **MOVED** within `page-successors` to the shared file-content reader and both callers. Source scope and physical view still key routed matches, and the audit reads exact pages through the footer on metadata key loss. Controls remove the unrouted audit, treat every fault as puncture, drop examined pages from accounting, or lose source scope in the planner cache. |
| PC-D15 ordered reachability proof preparation | The shared `FamilyHead` model stages the verified catalog under existing custody. One witness advance publishes its root and inventory. The controls cover an unchecked diff, split visibility, net-only deltas, allocation gaps, missing grant fences, equality at the segment floor, direct retirement from log intent, and physical key reuse. |
| PC-D10 ordered binding proof preparation | The shared model rejects target-only closure, stale keeper witness, ignored retirement floor, a re-signed extended expiry, acceptance at expiry, out-of-cut source evidence, off-head registration and historical reliance on the live source. Strict D1 and the R97 admission bindings remain active pending E1 and E4. |
| E4 time-only closure retirement | `family-erase-seal` requires the closure and clock allowance, latest applicable mint, and latest exact work expiry to be strictly behind a witnessed lower bound. The pending transition carries a monotone floor and still requires the exact terminal purge evidence. |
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

## PC-D35 · Single-parent reaction projection

| Law | Disposition | Binding and control |
| --- | --- | --- |
| A row at Home comes from its own listing, and ordinary rows come only from the listing whose share selects them. | GONE BY DESIGN | S3E supplies one parent deadline root. The per-share selectors and mutants are deleted under PC-D35 §5.1. |
| Several listings join a custody slot by the transfer rule, and each listing contributes only slots in its selector. | GONE BY DESIGN | S3E supplies one parent reaction checkpoint. PC-D35 §5.1 checks that every projected slot is reaction-only and its child address is empty. The old join and selector mutants are deleted. |
| Exact restore checks an adoption against each former custody root, and retirement or settlement scans or covers sibling slots. | GONE BY DESIGN | PC-D35 §3 retires the multi-root adoption and sibling coverage mechanism. Rewind, bounded fired conversion, and exact pending-event consumption keep their existing controls. |
| A child that continues its parent arms every deadline live at the cut, and a branch arms none. | MOVED | `birth-deadlines` binds the armings of the registered image, the parent's floor and masks, the child-specific event, the branch's floor and the restore that reads it. Controls drop the mask or a floor, read the parent at another cut, keep the parent's event, or swap a purpose. |
| The resolved inherited version opens the parent's exact reaction checkpoint and writes one child checkpoint. | MOVED | `fork-reaction-version` binds the registered image and checkpoint selection. `birth-deadlines` binds the projection invariants, slot staging and child origin. Controls substitute the latest checkpoint, remove an invariant, or omit the origin or final checkpoint. |
| Fork reopens the selected keyed layout, rekeys each surviving ordinary wake and maintains debt in the projected root. | MOVED | `keyed-changes`, `fired-row-dues` and `reaction-debt` bind the child layout generation, absence of inherited parent receipts, child-specific armed event and shared debt fold. Controls retain an old layout, import a parent wake, hash without the child birth, retain a pending fire, or omit slot/debt staging. |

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
| SQL membership once evaluation and truth | New oracle and baseline | `RTDB.Query.ScalarTrace` stops on the first match and carries unknown through a miss and negation. The deterministic evaluator control distinguishes one original draw from two cloned equalities. SQL fixtures pin the pre-cutover duration split at eight and nine candidates and bind skipped candidates for legality. |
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
| A pending read opens only the owner's roots in scope and a snapshot checks home row visibility before sharing a pending slot. | MOVED | `pending-dues-scope` follows the owner filter into the captured-head deadline lookup. Mutants broaden the read or bypass its visibility check. |
| A never-placed row or reaction deadline is held at home and has no shard roots to open. | MOVED | `shard-due-route` and `pending-dues-scope` bind the captured and seated home answers before the placed calls. Mutants reverse the gates or change the home holder. |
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
| A custody reader redeems an authenticated whole record and refuses a placed manifest. | REBOUND | `answer-guard` and `view-cache` bind `database/src/read_tokens/custody.rs` to the authenticated body, record discriminator, and typed refusal. The controls omit the discriminator or replace the returned body. |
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
| Keeper range rollover without retained continuity gives scoped loss. A stale keyed reaction generation requires re-sampling. | RETAINED | `pool-feed` keeps replay within the sampled control ranges and scopes its loss. `keyed-changes` checks the current database lane generation before reusing a guard. The written regressions exercise splits and merges on both paths. |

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
| REBOUND | A fork-filter opening requires the feed grant or a whole child read. | `fork-filter-opening` on the configured whole-right callback and the capability path |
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
| NEW | Any definitively revoked source prevents the entire arm and only revoked sources retire. Unverified evidence withholds retirement as well. The controls order a mixed or empty arm, drop later decisions, ignore unverified evidence or return retired sources on re-evaluation. | `lean-AuthzReactionFiring.json` on `RTDB.Trust.ReactionFiring` |
| NEW | A completed source retirement has its own typed definite refusal. The controls collapse the kind into credential revocation or omit its definite effect at a mutating handoff. | `keyed-changes` on `reason_for_anomaly` and `effect_for` |

## Recorded admission opening

| Classification | Law and control | Binding |
| --- | --- | --- |
| REBOUND | Append, replay and retained feed release verify the complete typed body after checking canonical encoding. The controls omit canonical encoding, substitute the local account incarnation, drop the optional tag or replace its wire version. The retained-byte regression distinguishes a duplicated singular tag from its merged protobuf value. | `authz-feed-admission` and `authz-write-admission-evidence` on `decode_write_admission` |
| NEW | The typed body does not authorize use in a foreign realm. The controls bypass the realm check at exact open or reaction re-authorization. | `authz-write-admission-evidence` and `authz-reaction-authority` on `open_write_admission` and `authorize_keyed_reaction` |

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
| REBOUND | Configured account rights and capability coverage intersect the birth audience. Tenant denial on Cell heads and pool reads uses the same Gone outcome as absence. | `authz-deny-by-default`, `fork-filter-opening`, `change-feed`, `family-subjects` |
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
- `shard-due-route` binds Home's matching event, fired-index record, and checked head CAS in `cell/src/due_runner/row_deadlines.rs`.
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

### GONE-WITH-MECHANISM

- `adapter-judge-step`
  - a placed indexed guard unions every owner's registry part by cell at the ordered predecessor and refuses an unnamed cell (SHARD-v2 R43, R57 §3)
  - a placed indexed Unchanged guard judges the registry once over every owner's part, and missing evidence is unavailable (SHARD-v2 R43)
  - every indexed guard in the requested round uses all owner parts at the ordered pin (SHARD-v2 R43)
  - a placed indexed guard's basis takes the version line's one time, Home's where held, else the greatest any owner records (SHARD-v2 R36)
- `adopted-replay`
  - apply_tail restricts to the moved cells or those the receiver's placement map gives it
  - adopt takes the giver's frames above its root through the Place, and drops what the receiver's head holds
  - a replay of an Adopted skips a frame the opened root or the moving cut already holds
  - a merge's Adopted drops the giver's entry from the root of roots and keeps every other
  - the Adopted arm folds only on a multiplexed log and only above the opened root
  - a replay of an Adopted restricts each frame to home's own cells by the placement map at the fold
  - home's cut time covers every adopted frame
  - a merge composes the root the root of roots lists under the giver and the digest, refused otherwise, at the Adopted's version (SHARD-v2 R60 P1)
  - the merge's composition runs only for an unrooted, uncomposed Adopted of home's log of a database of shards (SHARD-v2 R60 P1)
- `age-flush`
  - a full Mark that lands makes the previous full Mark's w the age-bounded flush's bound (SHARD-v2 R60 F2)
  - home posts the age-bounded flush after every Mark it writes (SHARD-v2 R60 F2)
  - the age-bounded flush reaches every owner below the previous full Mark that holds something above its root, and only those (SHARD-v2 R60 F2)
  - a shard holds something above its root by its durable issued bound, never by its retracting last grant (SHARD-v2 R60 F1, F2)
  - a lagging owner owes FlushThrough of the previous full Mark (SHARD-v2 R60 F2)
- `aligned-switch`
  - home ships every stage-2 record to the shards
  - home's committed globals ship through ships_to_shards
  - a shard's global records are the frames home ships
  - every shard writer folds Prepare, Stream and Mark at their versions
  - home's writer of shards folds every frame's witness after a split, as its replay of home's log does
  - a root of roots folds the witnesses home's log carries and those its group's first frame carries
  - an aligned home replay switches at the first multiplexing frame, before anything of it is read
  - outside a multiplexed log a cross-shard or stage-2 record is refused
  - another stream's frame, a split's Place or Adopted, a cross-shard record and each stage-2 record multiplex
  - authenticated admission opens retained Home replay multiplexed
- `anchor-attempt-qualifiers`
  - PO-2 a copy preserves its share's placed-only sections
  - PO-3 an attempt-bearing birth root holds the schema admission
  - PO-3 genesis repeats the attempt-bearing root's admission
- `anchor-table-compaction`
  - the head installs the anchor page rows and requires admission for attempt-bearing rows (SHARD-v2 §5.1 §2, R56)
  - the placement snapshot carries no anchor: its field is reserved (SHARD-v2 §5.1 §2)
  - an owner's current root owes the compaction while the anchor table it names holds a purged unit's row other than its tombstone (SHARD-v2 §5.1 §2)
  - a compaction is answered only once the owner's current root holds no older anchor row of a purged unit: the owner writes its root first (SHARD-v2 §5.1 §2) [home]
  - a compaction is answered only once the owner's current root holds no older anchor row of a purged unit: the owner writes its root first (SHARD-v2 §5.1 §2) [seat]
- `anchored-receipts`
  - seated writes and status carry the same mandatory namespace field (F2)
  - internal peer writes carry their own action and never a principal namespace
  - seated status reads only the admitted principal slot at its anchor (F2)
  - typed retries answer retained receipts before fresh placement (receipt anchor ruling)
  - pre-Place decisions keep their Home receipt and placed retries search stored identities (receipt anchor ruling)
  - a pending merge reads the retained anchor from its giver until composition
  - recovery checks the same exact receipt on the fresh placed owner
  - selected receipt status reads the current anchor with its namespace and fingerprint and rechecks placement
  - the legacy owner and selected reader use the same anchored receipt lookup
- `answer-owners`
  - an answer guard's witness is judged by the common merge over every owner at the one pinned predecessor (SHARD-v2 R38)
  - the signed kept-count partials of the same owners at the same pin accompany an answer (SHARD-v2 R45)
  - only the owners of a place at the pinned predecessor contribute its partial, never a giver's remnant
  - the owners of a place are named at the pinned predecessor, and a place whose owners cannot be named refuses
  - every owner's partial of a place is summed, own and absorbed, merged by admission time
  - a decision with peers serves its signed answer replays between its read rounds (SHARD-v2 R38)
  - every owner of a signed answer's places is named at the pinned predecessor (SHARD-v2 R38)
  - an owner of a place whose head the pin did not collect names no evidence, never a smaller set (SHARD-v2 R38)
  - an owner answers for the places it held at the pinned predecessor, never a giver's remnant (SHARD-v2 R38, R30)
  - a place's text statistics lie with the owner of its anchor cell at the pin (SHARD-v2 R38, R57 §3.1)
- `automatic-expiry`
  - a remotely seated owner wakes for its own deadlines even without a client submission
  - the production remote writer arms from its own clock
- `binding-copy-vacancy`
  - UB5 the installed receipt interpreter checks the opening before selecting the binding predecessor check
- `binding-cross-owner`
  - UB1 the predecessor evidence agrees with the granted cut and tenure
  - UB1 the epoch belongs to the reader that supplied the durable prefix
  - UB7 only placement progress restarts a moved binding plan
  - RM2 a closure rejudges with the current roles unless placement moved
  - HP-3 binding anchor evidence routes by the decoded anchor cell
  - UB7 the ordered role and closure replans share a six-replan cap
  - UB3 a W share is kept for the point owner and the decoded anchor owner
  - UB6 and UB11 failed participants refuse with the same incomplete Busy
  - RM2 Xact append closure uses the applied receipt to identify the binding
  - UB8 only proposals in the applied arm trigger binding closure replans
  - RM2 local append closure uses the applied receipt to identify the binding
  - X3 a coordinated refusal preserves the unrecorded judge response
  - UB8 an unapplied Publish returns its binding refusal before staged retirement
- `birth-deadlines`
  - a birth judges a deadline's custody at its version u, never at the map's head (SHARD-v2 R60 P1 §4 D-a)
  - at a birth's u only a root of the owner at or below u proves its adoption (SHARD-v2 R60 P1 §4 D-a)
  - a birth's reaction custodians are the member place's owners at u (SHARD-v2 R60 P1 §4 D-a)
  - at D′ a cell whose owner had not adopted its Place by C takes the giver's slots, the owner just below that Place (SHARD-v2 R60 P1 §4, owner's ruling)
  - a fork refuses a cell whose owner had not adopted its Place at u, retryably (SHARD-v2 R60 P1 §4)
  - at D′ a holder that cannot be determined is refused retryably, never guessed (SHARD-v2 R60 P1 §4, owner's ruling)
  - a birth's holder reads the database that held its stream at u (SHARD-v2 R60 P1 §4)
  - a birth's deadline holders at u take an unadopted owner's cells from its giver at D′ and refuse them at a fork (SHARD-v2 R60 P1 §4, owner's ruling)
  - only a root at or below u proves an adoption at a birth's u (SHARD-v2 R60 P1 §4 D-a) (holders)
  - a birth's holders are each cell's at u, judged on pieces no Place bound cuts (SHARD-v2 R60 P1 §4)
  - a fork's deadline holders refuse an unadopted owner and D′'s take the giver (SHARD-v2 R60 P1 §4, owner's ruling)
  - a reaction custody slot is held by every holder of a cell of its member place at u (SHARD-v2 R60 P1 §4)
  - a row's folded deadlines at the cut are read from the listing that holds its slots, home's at Cell::Home, a holder with no catalog listing leaving its cells to the listing that owns them (SHARD-v2 R60 P1 §4)
  - the custody a Place carried after a holder's newest reaction checkpoint is carried again from each giver at the Place, up to u (SHARD-v2 R60 P1 §4, R73)
  - a holder whose checkpoint the trail does not reach is refused, never carried without a Place (SHARD-v2 R60 P1 §4, R73)
  - the physical root address and digest select the folded placement version (SHARD-v2 R60 P1 §4 D-a)
  - a birth judges a giver's adoption at its u, not at the version below the Place it is asked at (SHARD-v2 R60 P1 §4, owner's ruling)
  - a fork child born on a composed catalog is re-purged before its head is adopted (SHARD-v2 R60 RE5(b), P1 §4)
  - every listing's database is a predecessor of a composed child's re-purge, over the child's own root (SHARD-v2 R60 RE5(b), P1 §4)
  - the selected lifecycle composes deadlines from its own opened reader
- `birth-root-coordinates`
  - a composed birth uses its version cap and line time while its edge and child head use the physical position (§5.0)
  - the listed birth takes its root time over the heads that resolve its cut (§5.0)
  - the child catalog is published at the root time and the live index follows the child head (§5.0a)
  - the fork cap is derived from the inherited version line (SHARD-v2 R60 P1 §4)
  - the awake birth takes its root time over all flushed heads (§5.0)
  - D′ passes every head used to resolve the cut to the birth (§5.0)
  - D′ takes the root time over all its resolved heads including home (§5.0)
  - D′ composes at the BirthPoint cut and addresses its catalog by the physical checkpoint (SHARD-v2 R60 P1 §4)
- `both-parties-lost-unmarked`
  - Clamp the holder root after joining the log and applied frontiers
  - An undecided coordinator contributes its own open fold
  - Read the issued bound from the durable placement after failover
  - The terminal has to belong to the rooted physical prefix
  - Home checks the proposed frontier before accepting an owner root
  - The owner checkpoint cannot trim an unsettled Held
  - The remote flush requests the cap for its physical prefix
- `bound-judge`
  - a shard's own write is decided as a single shard's, so a bound row another shard holds is never staged there (SHARD-v2 R59)
  - a write whose spend moves a bound row elsewhere runs again as an Xact with the parent's owner (SHARD-v2 R59)
  - a block is read at the deciding shard and, across shards, at every participant (SHARD-v2 R59)
  - a shard without peers never reads a foreign bound parent as absent (R59 and R87 §2.7.1)
  - a reclaim that reads an owner outside the transaction is a miss, and the retry names every shard (SHARD-v2 R59)
  - a recorded refusal of a total bound installs no owner's staging settlement, so a denied Publish leaves its parts staged (SHARD-v2 R65)
  - a recorded refusal of a total bound closes no share: a refused scoped erase closes nothing (SHARD-v2 R65)
  - each owner's settlement checks its own directory and erasures at its granted predecessor (P11, R37)
  - the pregrant plan collects typed write cells from the shared reach
  - the holder prediction follows the current owner of each cell
- `carried-delete-before-image`
  - R113 binds both original cell owners and requires adoption for carried history
  - R113 checks both retained addresses at their original receipts
- `carried-freeze-cleared`
  - E.9 carries arm a freeze clear before the receiver submits Adopted
  - E.9 a loss merge arms carried clears before Home appends Adopted
  - E.9 the current owner arms its earliest folded freeze
- `cell-aligned`
  - a Place of no cell is refused
  - no Place range boundary is masked, shifted or truncated by the fold that carves the map
- `cell-owner`
  - a cell is never owned by two shards at one cut: a Place carves its cells out of the map before it gives them to its shard (SHARD-v2 R57 §4)
  - the owner of a cell is the range with the greatest start at or below it, and home outside it
  - the map a Place leaves is the carved copy, never an edit in place
  - a snapshot's ranges are nonempty, disjoint and in cell order
  - home names its gap ranges: a shard's cells are the runs of the whole cell space it owns, home's the gaps between the others'
  - a Place joins the range it inserts with its neighbours of one owner: the canonical form, validated on fold (SHARD-v2 R57 §7)
  - a snapshot refuses two adjacent ranges of one owner: canonical form is checked as it decodes, never a per-place count
  - the trail shares structure: the map and epochs are persistent maps, so a Place costs the ranges it changes
  - the live map is never edited in place: only a Place's carved copy replaces it
  - no clone of a std map per trail step, and no cap on the slices of a place (SHARD-v2 R57 §7)
- `cell-partials`
  - a giver's partial of a place moves only when every cell it owned of the place just below the Place lies in the moved ranges (SHARD-v2 R57 §3.1)
  - the giver's cells are read from the placement map just below the Place, never at its head
  - a receiver that owned a cell of the place absorbs the giver's partial and one that did not takes it as its own
  - a split place's read takes the statistic its anchor published at the read's cut, from the anchor cell's owner then (SHARD-v2 R57 §3.1)
  - the anchor of a placed place is the owner of its anchor cell at the read's cut (SHARD-v2 R57 §3.1)
  - no read of a split place sums the owners' sections or refuses it for want of a sole owner (SHARD-v2 R57 §3.1)
  - a giver's aggregate deltas never replay from its tail: a partial moves whole, by its carry
  - a handoff absorbs the giver's partial under its (shard, Place version) where the receiver holds other cells
- `cell-tiling`
  - each owner's answer names exactly the cells it owns at the pinned cut (SHARD-v2 R57 §4)
  - the answers are judged against the placement at the pinned cut, and a cut below the trail floor refuses PLACEMENT_TRIMMED
  - the named cells tile the window with no gap and no overlap
  - a gap, an overlap or a stray range refuses the read incomplete
  - an owner's claim is what it names inside the window
  - a placed table's Coverage is tiled by its owners' answers at the pinned version before it is conjoined (SHARD-v2 R57 §4)
  - each owner names its cells by its own placement map, the shard's by the head it answered from
  - the owners asked a placed table's Coverage are the answers the tiling judges
  - a pinned read of places tiles each place's cell space at the pinned cut (SHARD-v2 R57 §4)
  - a ranked read tiles each place's cell space at the pinned cut (SHARD-v2 R57 §4)
  - a cut's owners name their cells by their own pinned head's placement map, judged against the reader's
  - an owner whose head has not folded a Place at or below the cut is refused, never answered for by the reader's map (SHARD-v2 R57 §4)
  - an owner's answer is named by its own map at the pinned cut
  - a witness's owners name their cells by their own pinned heads' maps, judged at the pinned cut (SHARD-v2 R57 §4)
  - a map stands behind a cut where the reader's map folded a Place it did not, in the window after it (SHARD-v2 R57 §4)
- `certificate-reuse-across-leaf`
  - R105 a reused certificate binds the preceding digest, database and unchanged trail leaf
  - R105 cached evidence is expanded before applying the shared verifier to the new selection and cut
- `certified-cut`
  - a certification round starts only once the round before it ended (SHARD-v2 R49)
  - the round leaves the forming slot as it starts, so a later caller forms the next round and never joins one that began before it arrived
  - a follower pins the owner parts at the certified version, never at a head
  - home reads its newest granted version first and answers it only once a durable Mark under its tenure covers it (SHARD-v2 R49)
  - a port that cannot reach home's tenure certifies nothing
  - the certified cut is served from home's tenure (SHARD-v2 R49 wire)
  - the call is routed
  - a remote port certifies through home, never from a local head
  - a follower may ask home for a certified cut
- `change-scan`
  - a page resumes strictly after the last event it returned, inside a commit as at its edge (SHARD-v2 R61)
  - an owner reports an event only where it owns the event's cell at the pinned cut
  - a page always holds an event if the owner has one
  - a merged page ends at the least position an unfinished owner reached
  - no event above the bound is merged
  - a reader is admitted to a marker by the table its address names (SHARD-v2 R61)
  - a delivered marker is the position and the table, never the cell
  - the live scan admits an event only where the owner holds its cell at the pinned cut
  - the historical scan admits an event where the owner held a copy of its cell from the commit to the cut (SHARD-v2 R61)
  - a historical owner is found from the placement trail, from the event's commit to the cut
  - the owners of a page are asked once per cell and commit, from the trail, never by walking the log
  - a page examines a bounded number of events, and always one, whatever it admits (SHARD-v2 R61)
  - an event's position is its commit and the original writer receipt its address was signed with
  - a routing-only section proves no receipt, so it names its commit and invents no position
  - an event's position never derives from its index in a section: no independent position hash
- `child-floor-is-birth`
  - placed fork restore and rewind enforce the birth boundary
  - the selected lifecycle joins both checked floor sources
  - the placed writer checks both floors on the registered source
  - a placed loss successor checks its final cut before composing the birth
  - a claim's cut time is read on every placed shard, home and the decider
  - a placed row's point is read on the shard owning its cell
  - a decision across shards reads every other shard at the version below its own and merges the reads
  - a decision or read over a placed table at N > 1 does not proceed with peers None: it refuses retryably
  - the peers' version is the one below the decision's
- `completeness-cache-proves-or-asks`
  - a gap clears the owner vector before its next ask (R87 T5)
  - the cached grant bound must be covered by the durable head (R87 T5)
  - an inconclusive vector asks Home for completeness (R87 T5)
  - a requested cut uses the grant proof when the applied head falls short (R87 T5)
  - a fresh read judges completeness at its applied stream head (R87 T5)
  - a memo replay supplies gossip after cloning the memoed grant (R87 T5)
- `condemned-holder-slots`
  - Only versions above the lost coordinator's declared cut are condemned
  - An unstarted hold releases both slots and an in-flight hold awaits settlement
  - A durable condemned Held keeps the read gate until undo and only releases the terminal grant
- `control-header-time-cross-stream`
  - HC3 composes the Mark at the version stamped under the Control lock
  - HC3 takes the composed Mark record from the stamped top
  - HC3 replay and record opening accept legacy Untimed and require matching committed time and commitment
  - HC3 encodes only the optional line time of the Control Mark
  - HC3 keeps sealed Control time out of the recovered batch time
  - HC3 uses the Control Mark time when preparing its frame
- `control-only-after-prepare`
  - replay refuses Control when the predecessor placement fold is absent
  - replay reads preparation from the placement fold including the opening checkpoint
  - home resume refuses Control when the predecessor placement fold is absent
  - placement Control requires non-absent predecessor placement
- `control-stream-sites`
  - Control and Shard bits are mutually exclusive
  - Control is no shard stream
  - tail checks the stream before the cut and uses the reserved digest words
  - an owner treats Control as foreign
  - the follower uses Control Marks without including Control in Home reach
  - certificate search tests the frame stream before its version bound
  - lost globals are matched only on Home
  - Control Mark uses the durable lease and checks its fold digest
  - Lease opens tenure at its explicit first grant
  - the versioned append path stamps Home and Shard at ordinal zero
  - Control records use only Control and carry no sections
  - restore chooses its cut from the recorded batch times
  - a listed fork resolves the cut on the version line of the heads it composes
  - D-prime replays shipped globals only through its cut
  - lost globals read back only from the Home stream
  - a stream round reports only the requested shard frontier
  - reopen takes its frontier from the requested stream read-back
  - pushed frames are versioned copies of the requested shard
  - batch-at finds recorded transaction times and ignores Control frames
  - only a Control or legacy Home Mark can judge
  - decoding and encoding an owner refuse the reserved Control ordinal
- `control-writer`
  - Control allocates its address from the granted top and its own ordinal (R87 HC1, HC2)
  - Control never advances the Home stream (R87 HC1)
  - Control falls outside the versioned Home grant path (R87 HC1)
  - A blocked Mark does not claim the Control slot (R87 HC2, CR6)
  - Control composition returns a refusal only to that entry (R87 §2.10.7 m-k)
  - Lease renewal allows two Control rounds and reseal (R87 §2.10.7 m-j)
  - Home checkpoints retain the durable Control fold (R87 HC2)
  - A landed Control entry folds once at or below E (R87 SL′)
  - An unlanded Mark loses its composition before it is queued again (R87 SL′)
  - Versioned retries start with the suffix after E (R87 SL′)
  - A Lease excluded by E restarts from current lease demand (R87 SL′)
  - The prepared-root checkpoint can keep the mixed-stream top (R87 HC2)
- `coordinator-trim-x9`
  - the coordinator batches one durable observation per named participant (R87 X9)
  - participant stream registration is no durable copy evidence (R87 X9)
  - every participant must have durable evidence through the decision version (R87 X9)
  - X9-E retains every holder's terminal, empty committed shares and a mixed global's owners included (R87 X.19, X.28 Z11)
  - the old XactFloor wire declaration has no live dispatcher (R87 hard cutover)
- `copied-tail`
  - each adopted frame folds at its own version above the head, restricted to home's cells
  - the merge back copies the frames it applies, read from its own log, up to the Place
  - the merge ends the giver after its Adopted and appends Stream nil, and disposes of no database: P2′ keeps the giver (SHARD-v2 R60 P1 §4)
  - a failover takes the own database over before home's fence
  - only a prepared database no Stream names is disposed of
  - a copied Adopted folds only the giver frames at or below its Place
  - a unit test pins that decode_copied inverts copied_frame on records, beacons and sections entries
  - a unit test pins that copied_frame refuses a record with sections and round-trips a Beacon with sections
  - the placed copied frame opens the complete canonical body after its version
- `cross-coordinator`
  - each round reads its own keys at its head and every other shard's at that shard's state below the decision
  - a cross-shard transaction is admitted only at its anchor's owner
  - the shares partition the decision's effects by owner, the coordinator always keeps one, and a share outside the participants is a miss
  - a peer is read only once it is complete through the version below the decision
  - a peer's forwarded frames are folded through the version below only under the head they were read above
  - a peer whose head lies above the version below is read by MVCC there at the version line's time at that version (SHARD-v2 V11, R70)
  - a coordinator's peer read waits on completeness and published heads only, never on a writer's grant
  - the peer reads of a decision at v are at v − 1
  - a committed Xact is admitted only with every participant's hold acknowledged and writes for participants only
  - a share's receipt row folds only where the folding shard owns the anchor, by its placement at the fold
  - replay folds a share at the decision's version with home's receipt
  - an exact fold folds each frame at its decision's version through the read's version once, a share with its own receipt
  - a single-shard decision with peers reads every other shard at v − 1 too
  - a write on several shards is a cross-shard transaction that the writes queued before it share the append of
  - a coordinator reads each peer through that shard's running writer's read side
  - an Xact commits only a writing decision every participant answered within its window, and every other decision refuses with no write
  - an unknown Xact outcome is resolved by the coordinator's fence and the transaction's end, and a refused or voided committed attempt answers a definite Stale
  - a committing coordinator folds its own share from its Xact before it answers
  - SHARD-v2 §6 and R127 judge the granted instant and preserve Keeper admission at the Xact append
  - a coordinator waits for its participants at most slot_window_max, then refuses
  - a share folds at its decision's version
- `cross-fold`
  - an Xact folds its coordinator's share and a Copy the participant's, at the decision's version, unless a root holds the frame
  - an adopted share is held at its giver frame's version and folds at the decision's version
  - a shard writer folds a share at the decision's version
  - an exact read places a share at its decision's version and folds it there
  - outside a multiplexed log a cross-shard record is refused before the frame's stream is read and its witness folds
  - the cross-shard records are Xact, Copy and Held (R87 X.11)
  - only a committed decision exposes nonempty participant shares
  - the local transaction selects only the coordinator’s nonempty share or an installed nonempty copy
  - the participant decodes a share through its installed record facts
- `cursor-hold`
  - a cursor hold only moves up (SHARD-v2 R62)
  - a lapsed or foreign enrollment is refused cut-retired
  - only a live hold clamps, on the keepers' witnessed lower bound
  - the pre-lapse signal is a function of the keepers' clock alone
  - a later enrollment supersedes a live hold only from a cut no lower, ending no sooner (SHARD-v2 R62)
  - an acknowledgement never renews the fixed deadline
  - a re-enrollment never extends the old hold's deadline: the old window is dropped with the hold, never written
  - a shard's read floor is the lower of its leases and the cursor holds
  - a live cursor hold is a floor on every shard the placement names, home included
  - what a shard certifies as collected never passes a live cursor hold
  - the plane routes an enrollment to home's cursor holds
  - the plane routes an acknowledgement to home's cursor holds
  - home resumes the live cursor pins of its head, at their last acknowledged cut and fixed deadline
  - a home that starts or takes over holds the cursor pins its head already records
  - a position no certified cut covers is refused, home certifying a newer cut only for a position above the newest durable Mark
  - every owner the placement names, home included, is pinned at the cut through home's read leases
  - an owner whose own folded floor retired the cut refuses the enrollment
  - the cut's time is the line's time from home's ledger or the owners' durable streams
  - a lease that lapsed during the cover refuses it
  - the plane covers a cursor pin through the running shard runtime (SHARD-v2 R62)
- `cut-certificate`
  - the reply certificate is verified for the requested selection before serving (R79 §3.3, CR1–CR4)
  - the retained trail proof opens the same tiling, tables, and owner rows as the durable trail (R79 §3.1, CR6)
  - a feed boundary proof covers one version and the trail leaf at that version (R79 §3.3)
  - the inventory publishes client state only after the shared verifier and the authenticated coverage agree (R79 CR1)
  - the certificate producer takes an incarnation LSN separately from the cut version (R79 §3.3 and §6)
  - a retained cut takes its incarnation from the folded marker position (R79 §6)
  - the incarnation reaches the verifier unchanged (R79 §6)
  - a reused judge checks the same physical marker as a fresh judge (R79 §6)
  - R112 SF1 stops at the next retained placement boundary in the captured Mark trail
- `cut-time`
  - the time at a cut is that of the last timed grant at or below it on the one version line (SHARD-v2 ix-interface 2, R36)
  - home records the time of each timed grant on the version line it grants
  - home answers the time of a cut from its one ledger
  - a cut takes home's time where home holds it
  - a cut asks home's time once every owner is complete through it
  - the fallback time is the greatest time any stream of the database records at the cut
  - a line-clock cut with no time from home holds every other stream of the database through it
  - a point cut uses an exact timed frame from its pinned owners or refuses when Home has no time (recovery boundary §1 F4, RF1 and RF2)
  - no time source depends on the owners a read touches: the fallback never folds only self.parts' heads
  - a ranked read takes the cut's one time
  - no pinned read derives a time of its own from an owner's head
  - a witness is judged at the cut's one time
  - no witness read takes a time of its own
- `cut-verifier`
  - the placed verifier judges with that authenticated Mark header and refuses v > w (R79 §3.3 step 1)
  - the judge's tenure, incarnation, undone intervals and a known loss bound the cut (R79 §3.3 step 2)
  - the owners are exactly home and the shards meeting a window, each row proven under E_v and J (CR1)
  - the placement run is contiguous and tiles every window (CR1)
  - every owner is sealed in [min(last_grant, v), J.w] or fenced at or past that bound and no later than J.w (CR2, L-V5, R87 X.36)
  - a non-home frame's epoch and database are the row's in force at u, its segment J's at L, its home epoch a tenure's at u (CR3, CR4)
  - a segment entry holds L only below the next entry of its (shard, epoch), and names the frame's genesis (S1, S2)
  - no client watermark, floor or known loss rises before every check passed (R79 §3.3 step 6)
  - a head read stays above the watermark and a feed crosses no placement trail leaf (R79 step 5)
  - a placed owner page's carried time witness is opened only by the placed verifier, before its time is judged (SHARD-v2 seam F1)
  - the installed verifier applies the one shared R79 verifier to a delivered or carried placed certificate (R79 §3.3, SHARD-v2 seam F1)
  - an Exact read's frame is a sealed owner of its placed certificate at the read's own cut (R79 §3.3, SHARD-v2 seam F1)
  - an evidenced head's roster is verified under its own placed certificate (R79 §3.5, SHARD-v2 seam F1)
  - wire decoding requires the judge, trail and paired owner evidence (R79 §3.3)
  - the shard composition installs the rtdb-shard-proof verifier
  - a carried placed time witness opens only under its own tag (SHARD-v2 seam F1)
  - the judge is home's Mark of D over its fold's digest at a certified cut w at or below its position, only an untimed Control Mark below it (R79 §3.3 step 1, R87 X.36.1)
- `cutover-checked-snapshot`
  - Only prepared snapshots can acquire the checked marker
  - A checked placement wraps exactly the same Mark-fold bytes
  - An unchecked placed snapshot is readable under the same schema as a checked one
  - Opening a marked never-prepared snapshot is refused
  - A durable marker retains its original signed coordinate and cannot move
- `cutover-is-a-floor`
  - The cutover floor is at or above the checked marker
  - Publish the marker roots before raising the floor
  - A history pin below the intended floor refuses the writable open
- `cutover-marker-home-data`
  - The decoder requires the checked marker envelope
  - A cutover marker has its exact signed time on Home data
- `cutover-open-finishes-after-crash`
  - A previously checked open finishes every missing owner root and floor raise
  - Exactly named listed roots cover the checked marker
  - Open pauses grants before serving owners and finishes the checked cutover before releasing that pause
  - A folded cutover raise reaches replica admission before writable open completes
  - An idle owner receives a real frame before publishing a root through the marker
  - The floor raise is durably ordered after root publication
- `cutover-owner-roster`
  - The projection uses only authenticated Home data after the selected checkpoint
  - The cutover scans both current and retired physical databases
  - The current roster includes a placed owner before its Stream lands
  - The scan uses the named physical log and only settled retirement permits absence
  - The roster is verified before reading the prefix
  - The retained owner search is driven by the authenticated projection
  - An absent physical prefix requires settled disposal of a retired database
- `cutover-reader-selected-prefix`
  - The read-only scanner uses the selected Home prefix
  - A sealed opening opens the selected prefix without a running reader
- `cutover-refuses-orphan-mark-debt`
  - A cutover propagates read and decode errors
  - A retained kindless decision blocks the cutover
  - Only a retained decision from the coordinator data stream resolves debt
  - Preflight reads Mark debt from the installed Home data and Control streams
  - A legacy checkpoint needs a retained full Mark and a covering suffix
  - An actual full Mark replaces older Mark debt
  - Remaining Mark or ledger debt refuses the cutover
  - The cutover scans copied operations under their authenticated giver
  - An adopted tail enqueues every copied frame with its giver
  - Preflight scans through each physical log's installed end
  - A copied frame reaches the scan-only decoder after checking its canonical envelope
  - The retained scan classifies kind absence before any strict replay
  - A legacy record must be from its coordinator's data stream
  - Copied and physical legacy frames must occupy the reserved decision version
- `cutover-scan-classifies-kind-absent`
  - The scan tests canonical wire bytes before opening its dedicated decoder
  - Only an absent kind is classified as legacy
  - An absent kind does not hide a later malformed role
  - The placed Xact share reserves the optional kind at its additive tag
  - A cutover classification propagates malformed data before returning KindAbsent
  - A Void always requires typed shares
  - An Xact reaches the dedicated scan before the normal record conversion
  - The cutover scan reads only the known placed operation schema
- `cutover-scan-covers-retained-givers`
  - the cutover scan covers every merged giver's retained database that merged_streams still lists (R87 X.37.4 point 1)
  - a placement that carries the checked marker is never re-scanned, so a successor inherits it without reading a sealed predecessor (R87 X.37.4 point 4)
  - the checked marker is published once, at the time Home grants its own version (R87 X.37.4 point 3)
  - a placed first writable open publishes the marker under its own pause, before any owner is granted, and then finishes Z8 (R87 X.37.4 point 2)
  - only Home's data stream carries the marker: a sealed owner never gets one (R87 X.37.4 point 4)
- `cutover-scoped-ledger-debt`
  - The scan starts scoped debt from the checkpoint and adds its suffix before inspecting decisions
  - The checkpoint covers every physical frame omitted from the retained scan
  - A retained grant already folded into the checkpoint cannot re-open scoped debt
  - Only a durable masking boundary clears the scoped debt it covers
- `database-runtime`
  - the aligned writer admits the placed families before handing the stream to Home
  - the shard factory constructs Home from the base stream before releasing aligned append authority
  - a placed reader resolves its Home lazily once and owns the registration lease
  - the selected reader forwards the admitted principal and validates its generation on each side of the Mark
  - the selected writer takes the current Home turn authority or delegates to the aligned turn authority
  - the placed follower folds owner streams at the captured Home prefix
  - the follower does not use a Mark as Home's streamed position
  - the selected follower owns the base replay capture without a Plane call
  - the seated owner feed checks its binding after a lease or Mark
  - the selected reader uses the seated Home head and rechecks its binding
  - Home applies the stream's family erasures before returning its head
  - the placed factory checks seat readiness before opening
  - an unsized runtime delegates its fork position to base
  - an unsized runtime delegates its retained fork floor and unseated certificate probes to base
  - an inherited loss birth uses the base deadline path even with placed admission
  - the shard lifecycle refuses a missing loss composition
  - the seated Home and its owner logs share their deadline sink
  - the placed reader projects the first Place and next boundary from one captured head
- `db-references`
  - a reference names a giver's own database, and none for a giver in home's log (SHARD-v2 R60 P1 §6)
  - a merge's reference from home to the giver stands before its Place (SHARD-v2 R60 P1 §6)
  - a remote merge's reference from home to the giver stands before its Place (SHARD-v2 R60 P1 §6)
  - a split's receiver refers to its giver before the Place, here and on another node (SHARD-v2 R60 P1 §6)
  - a shard database refers through home's root of roots, home's alone (SHARD-v2 R60 P1 §6)
- `deadline-adopted`
  - a deadline holder is answered for a moved cell only once its owner's stream holds the Adopted of the Place that gave it the cell, else retryably (SHARD-v2 R63)
  - the seat's deadline holder is judged by the one placement rule the cell's hot-home replay judges by, with its owner's own stream as the only further evidence (SHARD-v2 R63)
  - the hot-home replay of a head judges a deadline holder by the placement rule the seat judges by, from the head's placement and its listed shard roots (SHARD-v2 R63)
  - a handoff's slot snapshot is read again once the receiver holds it, and only a snapshot the giver still shows is the handoff's (SHARD-v2 R63)
  - every Adopted a shard's stream shows is told to its readers, which answer the deadline holder from it (SHARD-v2 R63) (the writer)
  - every Adopted a shard's stream shows is told to its readers, which answer the deadline holder from it (SHARD-v2 R63) (a replayed stream)
  - every Adopted a shard's stream shows is told to its readers, which answer the deadline holder from it (SHARD-v2 R63) (a forwarded or reopened frame)
  - a root of the receiver's own listed above a Place is an adoption done, told to its readers (SHARD-v2 R63) (a seated start)
  - a root of the receiver's own listed above a Place is an adoption done, told to its readers (SHARD-v2 R63) (a restart)
  - a follower's participant head carries the adoptions its stream tail and listed root show (SHARD-v2 R63)
  - the custody Place of a cell is the newest Place that moved it to its current owner and epoch (SHARD-v2 R63)
  - a Place is adopted by its receiver once home recorded the receiver's Adopted at or below the cut, or a root of the receiver's own that home lists lies above the Place (SHARD-v2 R63)
  - a custody at a cut judges its owner's adoption at that same cut; only a birth judges a giver's at its u (SHARD-v2 R63, R60 P1 §4)
  - an adoption names a placed shard other than home and a Place the map folded below the record, and a repeat keeps the first record's version (SHARD-v2 R63)
  - the adoption evidence is part of the placement snapshot, so a root and a restart carry it (SHARD-v2 R63)
  - a snapshot's adoption evidence is read back into the map it was written from (SHARD-v2 R63)
  - home records a receiver's Adopted once, as a control record that gates no grant, and never for home (SHARD-v2 R63)
  - an Adopted that landed is told to home after it is durable, in the background (SHARD-v2 R63)
  - home repairs the adoptions its receivers' streams hold that its placement map does not (SHARD-v2 R63)
  - a shard of its own log tells home of its landed Adopted (SHARD-v2 R63) (stage 2)
  - a shard attached to home has the adoptions its stream holds reconciled (SHARD-v2 R63)
  - home's Adoption record is shipped to every shard and folded into home's placement, as its Mark is (SHARD-v2 R63)
  - a shard of stage 1 tells home of its landed Adopted (SHARD-v2 R63) (stage 1)
  - a replay folds home's Adoption record into the placement map with its other control records (SHARD-v2 R63)
  - the Adoption record is its own tag of the log envelope, additive (SHARD-v2 R63)
  - the placement map folds home's Adoption record into the evidence of adoption it keeps (SHARD-v2 R63)
- `derived-read-footprint`
  - each place belongs to the part of the shard that owns it at the pinned cut (SHARD-v2 ix-guard)
  - a row routes to the owner of its cell at the cut's own version (SHARD-v2 R57 §3)
  - every owning shard's part is read at the head the cut published for it
  - an owner that cannot be named at the cut refuses the read instead of dropping its place
  - the parts are judged together at the cut's version
- `dprime-after-cutover-reads-kinded-only`
  - A birth requires all the lost database listed roots to cover the marker
  - A historical survivor's selected base also covers the marker
  - A listing from another owner database cannot cover the marker
  - Root coverage gates survivor takeover and replay
- `dprime-birth-copy-is-not-a-terminal`
  - Only the transient seat appends a birth copy at its fold version
  - Birth replay has no continuing owner port
  - A transient replay cannot submit any owner report or frame
  - Birth code never reopens a continuing hold
- `dprime-cut-at-v-keeps-coordinator-share`
  - CUT-T selects the coordinator Xact at an inclusive decision cut and replays appended participant copies
  - CUT-T replay sees the birth copies the retiring stream durably appended
  - CUT-T replay applies each selected share at stream_record's version
  - CUT-T the committed Xact folds its coordinator's own nonempty share at v
- `dprime-cut-keeps-copy-above-cut`
  - CUT-T keeps an above-cut Copy at its decision version and reuses the base only if replay is empty
  - X0 identifies an already-retained Copy by its decision version
  - X0-1 snaps the cut over the replayed owner heads and composes the birth at that cut
  - X0-3 Copy evidence for every kind comes from the survivor's own stream
  - X0-3 validates CUT-T order before filtering any retained frames
  - X0-3 applies V1 to the first owed copy before appending the group
  - X0-1 bounded replay notes an above-cut selected frame at the cut with its original LSN
  - R3-2 frames noted at the same cut keep the greatest LSN
  - X0-1 the survivor root publishes the noted frontier and physical through LSN
  - X0-2 only a Copy with a nonempty Xact share uses its decision version
- `due-inventory`
  - the inventory coverage is home and every shard with cells at the cut, tiling every cell (R82, R79 CR1)
  - a due inventory page is certified for exactly its covering owners at its cut (R82)
  - a due inventory cursor is sealed over the request binding and every field (R82)
  - a resumed due inventory recomputes its coverage at the cursor's cut (R82)
  - an owner whose slots lie in home's index is listed through home's entry (R82, R12)
- `e11-budget-counts-voids`
  - E12 a same-Home void ends a budgeted turn
- `edep-birth-stamp`
  - R123 a placed restore rewinds before it joins the client stamp
- `edep-carried-on-place`
  - R103 a carried dependency requires the pre-Adopted carry publication
- `edep-cross-owner-max`
  - R103 the cut takes the maximum of every admitted selected owner at the read version
  - R103 time-only streams contribute no register to the selected window
- `edep-mask-hit`
  - R103 a scoped ledger entry carries its trusted stamp before raising the mark
- `edep-merge-final-register`
  - RG-merge carries the giver register at its installed end
  - RG-merge replays the taken-over giver through its end
  - RG-merge replays the suffix above the named root through the end
  - RG-merge folds every suffix frame over the named root
  - RG-merge replay joins the same saved cover at Adopted after the copied rows
  - CO-CARRY a split checkpoints the giver's cut at Place before adoption
- `edep-pinned-cover`
  - CO-EDEP takes each selected owner at the read cut
  - CO-EDEP joins selected owner and admitted mask contributions
  - CO-EDEP keeps refusing registry-owner evidence before resolving the section
- `edep-publish-scoped-cover`
  - R123 erase evidence takes the stamp from the admitted share before extracting rows
  - R123 a scoped erase joins the stamp of every granted report including empty owners
  - R123 Publish binds its cover before routing to owners
- `edep-restore-head-stamp`
  - R123b a placed restore appends its admitted stamp once after the head
- `edep-xact-share`
  - R123 Home puts the committed share sections on the holder terminal
  - R123 the terminal and coordinator use logical Xact v to fold
  - R123 Held has no erasure dependency field
- `erase-follow-up-dues`
  - the shard runtime reads erasure routes and the ledger's independent owner databases from placement (SHARD-v2 R52, R53)
- `erase-home-failover-matrix`
  - E10 an unknown ticket is submitted as a fresh turn ask
  - T1 registration voids unreceived scoped grants after reading the coordinator
  - T1 the port rejects grant replies from a replaced Home
  - T1 local registration takes the owner append boundary before attaching its reader
  - T1 remote registration takes the owner append boundary before attaching its reader
- `erase-joined-writes`
  - R56 the ordered prefix reaches the scoped erase coordinator
  - E4 the coordinator settles the plain joined grant before deferring the erase
  - R56 joined frames and the erase decision reach one append
  - E4 settled neighbours are removed from the next attempt
- `erase-park-fifo`
  - E5 TC excludes every live drain and any earlier requested arm intersecting the reservation
  - E5 AC examines every earlier ticket including Granted
  - E5 eager growth includes the receiver of an arm touching the reserved cells
- `erase-run-joins`
  - E1 Home inserts at most one ticket for a coordinator and plan
  - E1 a matching retry joins the live coordinator run with the same authority and body
  - E1 an in-process retry that joined does not send a second writer job
  - E1 a seated retry that joined does not send a second writer job
- `erase-shards`
  - a shard stream's database is a member of its own, named by its stream's database and read through its listed root (SHARD-v2 R5c)
  - the owner inventory names every current owner database and every retired one not yet collected (SHARD-v2 R53)
- `erase-turn-calls`
  - T2 AskEraseTurn repeats its first answer under its own independent key
  - T4 AskEraseTurn is outside the grant chain
- `erase-writer-yield`
  - E5 a parked attempt returns ownership to the writer loop
  - E1 a non-equivalent request cannot start a second ticket while the first is parked
  - E5 the writer retries parked erases as an independent event
  - E9 the in-process writer wakes on cancellation and withdraws without waiting for a turn retry
  - E9 the in-process writer withdraws once the parked reply is closed
  - E9 the hosted writer wakes on cancellation and withdraws without waiting for a turn retry
  - E9 the hosted writer withdraws once the parked reply is closed
  - E1 cancellation registers wakeups from the original caller and every joiner before sealing the run
  - E1 a remaining joined caller keeps the run alive
  - E5 status takes no parked writer wait
  - E9 cancellation names the same ticket lifetime across resequencing
  - K12 resolutions run on the live Home lane
- `erased-units`
  - changing a carrier place's owners invalidates old premises
  - R97 resolves the anchor's cell at the decision cut
  - a replay of home's log folds each erase global into the shard's ledger at its version, as the live shard does
  - a shard applies an erase global to its ledger before any later version, in the durable head and every staged decision's metadata
  - a shard's ledger folds through the pipeline's control fold, which updates the durable head and the staged metadata
  - a unit closed keeps its first version, so a record folded twice changes nothing
  - the erased-unit ledger rests in the placement snapshot a root persists
  - a placement map holding an erased unit is not absent, so its root image carries it
  - a shard writer's pipeline decides under the family closure it is built over, at home and at every other shard (R5b)
  - a shard writer re-reads the family closure before a decision and sets its pipeline's lineage erasures to what it read (R5b)
  - a shard writer's batch holds the family closure afresh before any attempt, and a failed hold answers every request (R5b)
  - a cross-shard coordinator holds the family closure before it decides, so a family-closed unit is a Refuse everywhere (R5b)
  - the family closure re-reads every other chain ledger's masking mark afresh from the object store, never through home (R5b)
  - home's writer and every other shard's writer read the family closure over the database's erasure reader (R5b)
  - the shard factory hands every writer it builds the database's family closure (R5b)
  - home's own writer is built over the database's family closure (R5b)
- `erasure-removal`
  - a shard writer's admission never throttles an erase (K11)
  - a shard's family erase resolution is admitted as an erase (K11)
  - every shard writer of a sharded database stamps the configured legal erasure bound at home (K11)
  - every other shard writer stamps the configured legal erasure bound (K11)
  - a shard writer seated away from home stamps the configured legal erasure bound (K11)
- `escrow-bounds`
  - escrow lease time never decides an ordering, a grant or a serializability outcome: a transient over-admission is the only effect of a lease drift (SHARD-v2 R59)
- `escrow-fold-merge-after-adopted`
  - the merge cannot fold until durable adoption is composed (R87 §2.7.3)
  - a giver owning no places cannot borrow quota for another write (R87 §2.7.3)
- `escrow-merge-completion`
  - a successful merge reply requires durable stream retirement (R60 P1, R87 §2.7.3)
  - a pending merge reopens its giver's durable stream even if its old writer ran locally (R87 §2.7.3)
  - a replayed pending merge does not require the initial root listing again (R60 P1, R87 §2.7.3)
- `escrow-parent-placed`
  - a definition reads bound parents from the owners of the bound place (R87 §2.7.1)
- `exact-before-fence`
  - R127 keeps the latest Keeper lower bound and raises the upper bound over it
  - R127 floors every owner grant at the ask and all Home time bounds
  - R127 floors joined writes and the framed grant at the witnessed interval and census bound
  - R127 independent deadline refusal against the carried census timestamp
  - X.19 floors the marker at the predecessor: its time is Home's own timed grant of its version, taken under the same lock (R87 X.37.4 point 3)
  - X.19 Home resumes at or above the checked marker time
- `fail-over-writes-fence-intent-before-rest`
  - The local failover persists the old owner intent before resting
  - The independent local takeover follows its exact durable barrier
  - The independent remote takeover follows its exact durable barrier
  - Home refuses to place a fence without the current epoch's durable intent
  - Reopening an owner hosted on Home writes its barrier before the Place
  - An erasure witness does not bar any epoch
- `family-subjects`
  - MR selects owner pages from the captured unit registration
  - MR selects Home storage only for a composed owner before its merge Place
  - MR refuses a dormant binding Mark superseded by a batch or Place or independent owner
  - MR falls back to a dormant final Mark only for catalog publications above it
- `feed-stream-markers`
  - SF1 exposes the authenticated boundary kind
  - SF2 exposes the cut row only after authentication
- `fence-intent-before-keeper-seal`
  - Keeper takeover follows successful durable intent and the same placed database
  - A barred old epoch's segment request returns Fenced
  - A barred seat cannot take a later version
  - An Xact cannot take versions for a barred participant
- `fence-intent-replayed-before-registration`
  - A FenceIntent opens only from an untimed placed Control header
  - The current epoch stops registering once its intent folds
  - The segment fold does not index a barred epoch
  - Home projects the durable barrier into its checkpoint
  - Snapshot opening keeps the recovered active barriers
- `fence-place`
  - the fence places without waiting on home's open slot
  - a placement waits on home's open slot
  - only the fence places without waiting on home's slot: a place_record outside fn fence passes false
  - place_record's wait flag is the literal true or false
- `first-split`
  - the first Place of a database never appends before its registration scan completes (SHARD-v2 §5.1 X12, R56)
  - a first split to another node registers home's rows between its Prepare and its seating Place (SHARD-v2 §5.1 X12, R56)
  - home flushes every row below the Prepare into its files before the scan (SHARD-v2 §5.1 X12, R56)
  - the first split and every outstanding scan range come from home (R87 §8(b), R56 X12)
  - the scan reads one head, every file it lists in one total order, and resumes strictly after the last it read (SHARD-v2 §5.1 X12, R56)
  - a scan with no staging ground is refused where home holds staged parts (SHARD-v2 §5.1 X12, R56)
  - the scan covers every open staged part of home's staging root after its files (SHARD-v2 §5.1 X12, R56)
  - the scan registers only the pairs home has not marked, once per place (SHARD-v2 §5.1 K3, X12)
  - each batch the scan registers is one durable FirstSplitScan record, so its progress survives a crash (SHARD-v2 §5.1 X12, R56)
  - a file's rows are read as placed or unplaced by its table's placement at the scanned head (SHARD-v2 §5.1 X12)
  - the files are listed in one total order by table oid and data key, strictly after the last read (SHARD-v2 §5.1 X12)
  - the Home writer uses the issuers durable receipts (R87 C.3)
  - SJ4 a seated owner uses its issuers durable purge receipts
- `first-split-cell-coverage`
  - the split scans only the uncovered ranges it is about to move (R87 §8(b))
  - the background scan covers the remaining home ranges after the first Place (R87 §8(b))
  - held copy files are considered regardless of their iid bounds and their attachments are filtered by source cell (R87 §8(b))
  - an ordinary placed file is selected only when its iid bounds intersect the moving range (R87 §8(b))
  - registration batches use the anchor owner and settle before coverage is recorded (R87 §8(b))
  - a scoped erase sends home a copy until durable scan coverage is complete (R87 K5′)
  - scan coverage grows by union and survives placement snapshots (R87 §8(b))
  - coverage orders after outstanding home frames and transactions (R87 §8(b), V1)
  - scan coverage is mandatory in the sole Mark-fold envelope (R87 §8(b), §9)
- `first-split-live-scan`
  - home resumes its lanes after Prepare and holds the catalog before launching the scan (R87 §8(b))
  - the split caller waits outside the writer control handler while the scan runs (R87 §8(b))
  - the scan releases the catalog only after the snapshot work stops (R87 §8(b))
  - Prepare refuses absent capacity or a receiver outside capacity (SHARD decision 10)
  - the Prepare capacity survives a checkpoint and later Prepare cannot change it (SHARD decision 10)
  - retrying Split starts with the recorded Prepare capacity and refuses growth (SHARD decision 10)
- `floor-evidence`
  - collection demands an epoch for every known or listed owner (SHARD-v2 R1)
  - a shard shows collection only while every retired incarnation of it is gone (SHARD-v2 R1)
  - a shard whose database certified no position, or cannot be read, shows nothing (SHARD-v2 R1)
  - a log collected past its root's checkpoint maps to the root's frontier, never beyond it (SHARD-v2 R1)
  - a log collected short of its root's checkpoint claims no more than its Stream's version (SHARD-v2 R1)
  - an unrooted log maps its first uncollected frame, and an unreadable one shows nothing (SHARD-v2 R1)
  - each shard the placement names reports at its placement epoch, and one that shows nothing is left out (SHARD-v2 R1)
  - every storage incarnation a shard retired is read before the shard reports (SHARD-v2 R1)
  - a shard's evidence is read from the database that holds its stream now, with its newest root
  - a stream given back, or replaced, retires the database that held it and the placement keeps it (SHARD-v2 R1)
  - the placement snapshot carries the retired databases of each shard
  - a shard certifies owner collection with settled segments and retained archive positions
  - a shard database is gone only on RTDB's settled disposal records, never on a NotFound head (SHARD-v2 R1)
  - the shard reads only the permanent disposal marker and judges its lease deadline
  - a NotFound head is never Gone by itself (SHARD-v2 R1)
  - a disposal that is not settled in the records is never Gone (SHARD-v2 R1)
  - shard databases that certify no collection refuse, and the shard shows nothing (SHARD-v2 R1)
  - each shard's own database is collected before its evidence is read (SHARD-v2 R1)
- `floor-raise`
  - a shard folds a history floor raise at home's version, before any later version (SHARD-v2 A13)
  - a shard acknowledges the globals it folded to home through its next forwarded call (SHARD-v2 A13)
  - home's own writer appends a raise as a global ask, which gates
  - an exact read's fold of home's globals folds a history floor raise at home's version (SHARD-v2 A13)
  - home takes a shard's forwarded call as its acknowledgement of the globals through globals_after, never the reader's none (SHARD-v2 A13)
  - a raise's wait for the shards' acknowledgements is bounded by the detection interval and refused FLOOR_UNACKED (SHARD-v2 A13, §7)
  - a raise is answered only after every shard acknowledged folding it (SHARD-v2 A13, A21)
  - an idle shard folds the raise before it is acknowledged, and home waits for every placed shard's acknowledgement
  - a pinned cut below the history floor in force is refused CutRetired (SHARD-v2 A13)
  - the floor in force now across a shard runtime is the highest raise a shard folded: the follower seam (SHARD-v2 A13)
  - the plane's sharded raise goes through the global gating raise, never a bare append (SHARD-v2 A13, A21)
  - a database of shards raises by one global gating record, never a bare append (SHARD-v2 A13, A21)
  - a placed floor takes the time of its cut on the shared line (SHARD-v2 §6, R1)
  - a placed floor preserves the raised version when installing the annex (SHARD-v2 R1, A21)
  - each shard clamps the raise by its own pins and the reply names the shard (SHARD-v2 A21)
  - home's and each shard database's restorable floor are raised and their roots published after a raise (SHARD-v2 R1, A21)
  - no raise logs the global through a bare control append that waits for nobody (SHARD-v2 A13)
  - an owner floor passes both coordinates of the first frame kept (SHARD-v2 R1, A21)
  - the owner annex records a version and the keeper judges an LSN (SHARD-v2 R1, A21)
- `floor-raise-normalised-over-batch-times`
  - Cap the raise below the first unsettled Xact
  - Snap ties and project undone cuts until the position is fixed
  - Only an actual batch beyond the cut makes its time group incomplete
  - Snap below the first actual batch of an incomplete time group
  - A checked floor samples every installed owner
  - Retained merged givers supply their own batch views
  - The live selector caps using Home ledger debt
  - The ordinary raise appends the checked selection and its recorded time
- `floor-reads`
  - a read at a version below the history floor is refused CutRetired, and a read at the floor is answered (SHARD-v2 R1)
  - the reads of every shard and one shard's reader take their floor through the one rule (SHARD-v2 R1)
  - a fresh read of shards answers at a version at or above the floor in force (SHARD-v2 R1)
  - a coordinator refuses a decision whose v-1 lies below the floor it folded (SHARD-v2 R1, X2)
  - a cross-shard decision refuses a participant read at v-1 below the floor, before the wait and on the head it reads (SHARD-v2 R1, X2)
- `floor-receipt-names-xact-and-tie-clamps`
  - An open Xact cap succeeds and names its coordinator
  - A lower fixed point becomes the binding clamp and the selection succeeds
- `flush-mail`
  - a seat pulls the flush home owes it only under the epoch home's placement seats it at, and any other seat is refused stale (SHARD-v2 R60 S3, R4, V9)
  - an owner owes one flush, the highest posted: a lower due is implied by it (SHARD-v2 R60 S3)
  - a due is settled only by a listed root that covers it, and a due raised since stays owed (SHARD-v2 R60 S3)
  - a listed root covers a version it reaches, or one its owner's stream holds nothing above it through and can land nothing below (SHARD-v2 R60 S3, V5)
  - a posted flush wakes the seats that pull it and the flush pipeline of the writers home runs (SHARD-v2 R60 S3)
  - a wait for a covering root is refused Busy once its patience passes, never answered as covered (SHARD-v2 R60 S3, A2)
  - a root that does not cover the version yet is a Busy refusal (SHARD-v2 R60 S3)
  - a root of roots listed wakes the waits for a covering root (SHARD-v2 R60 S3)
  - a seat pulls the flush home owes it on start and at every wake (SHARD-v2 R60 S3)
  - a seat pulls the flush home owes it on start and at every wake (SHARD-v2 R60 S3) [wake]
  - a seat pulls the flush home owes it on start and at every wake (SHARD-v2 R60 S3) [delivery]
  - a seat folds what home appended before it flushes, and publishes a new root unless its listed root holds all it applied (SHARD-v2 R60 S3)
  - home's durable root of roots seeds what it lists at the runtime's start (SHARD-v2 R60 S3)
  - the flush pipeline flushes every writer it runs that home owes a flush and that applied what its root does not hold (SHARD-v2 R60 S3)
  - home's own root, durable once the pipeline published it, answers a flush home owes itself (SHARD-v2 R60 S3)
  - only a shard's own writer pulls its flush over the wire (SHARD-v2 R60 S3)
- `fork-settles-holders-before-rest`
  - Direct fork roots settle their cut while lanes run
  - A fork point has a fixed cut before the bounded wait and rest
  - A fork waits for the reserved Held slot, excluding equality and undone Xacts
  - A fork's settlement wait is bounded
- `frame-address`
  - the placed appender binds the same coordinates in its address and signed header
- `frame-commitment`
  - the placed restore commitment uses a verified untimed Home frame
  - the placed reader admits the opened body and rechecks the signed restore or control commitment
- `frame-extension`
  - a reopened prepared Home resumes shard-owned K3 and X12 registration at its recorded capacity
  - Home replay only resumes at the checked boundary of a catalog-selected prefix
  - the first Split carries its own capacity to the writer turn
- `frame-facts`
  - the placed interpreter delegates each base arm to AlignedFacts
  - owner streams participate in takeover time and only Control skips
  - the takeover fixture supplies Prepare followed by a timed Control Mark
- `framed-grant`
  - no batch grant is framed: an ask carries no framed flag, and only a cross-shard slot takes (v, v + 1)
- `freeze-clear-armed-at-seat-open`
  - E.9 F2 an open remote seat rearms after replay and catch-up
  - E.9 F2 a remote seat has its issuer due reporter before adoption
  - E.9 F2 an open local owner rearms after replay
  - E.9 F2 an open Home rearms from its folded head
  - E.9 F2 a failed-over local owner rearms before it runs
  - E.9 F2 both loss successor paths rearm when rebased
- `freeze-durable-before-v`
  - E2 the coordinator obtains a turn before it freezes
  - E2 the snapshot reads every anchor owner through the durable freeze
- `fresh-read`
  - a request is counted and unsettled before it leaves the writer
  - a request settles when its guard drops
  - a read waits for every request numbered below its count
  - a fresh read takes its round, then counts the requests and waits for them, then the writer's head through the round's
  - a read of one shard is fresh, and across shards waits until every touched shard is complete through v_r
  - a fresh read across shards answers at or below the version every touched shard was checked complete through
  - a writer's attempt takes its request guard before the grant
  - a control frame takes its request guard before the grant
  - only a current writer's round answers
- `global-gate`
  - a global record home begins arms the gate
  - settle_home disarms the versions home will not append
  - a recovered home global leaves the gate, and a landed one that ships joins the shipped list in version order
  - home recovers its lost globals, and leads its own SL′ settlement of an unknown on-behalf append (R87 X.37.3)
  - a possibly-landed home global keeps its version gating until recovery
  - a refused Home batch settles every named version before replying except a current reserved holder slot (R87 §2.4-X X.19, SL′)
  - only a slot owed by Home and reslotted under its holder's current epoch stays outstanding after refusal (R87 §2.4-X X.19, SL′)
  - an accepted batch of home's settles its released versions at once
  - each appended frame of home's settles its version and a committed global that ships joins the shipped list
  - home reads back each lost global of its own above its stream's head before the lost group, and recovers it
  - home reconciles every lost global using its saved pre-append frontier
  - home applies the reconciled global under the version it recovered
  - a shard writer folds the shipped global records before it decides at its grant
  - take_granted applies each shipped global record before any later frame and the rest after
  - every granted version of a decision that does not append is released
  - a batch whose decisions failed releases every granted version
  - home's writer asks a gated grant for a write that may write a global record
  - a Place gates only the shard it gives to and the owners of the ranges it moves, never home
  - a Stream and a Prepare gate only the shard they name
  - a shard's failover, the Place that bumps its epoch over the ranges it holds, gates nobody
  - a version lease, a retention-only record and every other shard record gate nobody, and only a visible-class record gates every shard
  - a global record home begins takes its reach from its class
  - a gate window opens once the gap passed or no other shard holds a grant
  - only a grant in flight to a shard other than home is held back by a window
  - a retention-only global never waits for a gate window
  - a visible-class global begun through sections waits until a window may open
  - home has no gating version
  - a visible-class record reaches every shard and a scoped one the shards it names
  - only the last visible-class global closes a gate window
  - a gate window is open while a visible-class global is uncommitted
  - the gap is over once gate_window_gap rounds passed since the last window closed
  - a window joins the open one, or opens after the gap, or when nobody is held
  - the default gate_window_gap is ten rounds
  - home's grants take the owner gate and another shard's wait while a global record is armed
  - a cross-shard grant takes the same gate
  - home's own write that may write a global record arms its versions
  - every committed global above the shard's mark ships and a global is kept until every placed shard applied it
  - a released version of home's leaves the gate
  - home's global asks wait for a gate window to open
  - every sequencer round shortens the gap
  - a home batch's asks are granted together, at consecutive versions
  - R87 X.19 Z11 a reserved take parks before any slot if an armed global gates its coordinator or any holder
- `global-stamp`
  - an exact image folds a global transaction's metadata at its version and the time it took
  - a live shard writer folds a global transaction's metadata at its version and the time it took
- `global-xact-atomic`
  - a mixed global uses the one Home entry point before taking a framed grant (R114 GX1)
  - a successful mixed global gives every held owner a share at its decision, including idle owners (R114 GX1)
  - a mixed publication settles only its own staging root in each share (R114 GX1 and R37)
  - a mixed global waits for lower Xacts and the held owners' durable prefix (R114 A20 and X2)
  - only a committed decision exposes its global, at the same version as its effects (R114 GX1)
  - a redelivered global copy already covered by the owner does not fold again (R114 GX1 and X4)
- `global-xact-gate`
  - the full gate requires every active owner regardless of footprint (R114 GX2-A)
  - a durable but unfolded copy stops grants to its owner (R114 GX2-A)
  - a later global waits to ship past a mixed global copy (R114 GX2-A)
  - the owner reports its copy only after applying the decision (R114 GX2-A)
  - plain and framed grants both check for an unfolded mixed global (R114 GX2-A)
- `group-commit`
  - a group holds at most today's group size
  - a group is a prefix of the queue in arrival order: the first batch always, then batches within GROUP_FRAMES
  - a group's frames are laid out by version
  - home drains its queue one group at a time, appending each before taking the next
  - no request kind runs alone in its batch, and no batch asks home for an append of its own (SHARD-v2 GroupCommitQueuedWrites)
  - every request that reaches one shard joins the batch in arrival order, an adapter submission included; a cross-shard request shares its append with the batch before it
  - a batch is one grant request, one ask for each request admitted
  - a request refused at admission is refused alone and its batch-mates go on
  - a batch is one append to the shard's own log, its terms asking nothing of home's group
  - a batch is never cut for an adapter submission
- `handed-trim`
  - a receiver's checkpoint covers its Adopted only with a listed root above the Place (SHARD-v2 R60 §1 F1, R63)
  - a seated trim asks Home only for the published receiver's handoff evidence (R87 X9 and R60 F1)
  - Home checks the published receiver's handoff evidence before trimming a colocated owner (R87 X9 and R60 F1)
  - no own log is trimmed while a placed receiver's durable checkpoint does not cover the Adopted of a Place it received (SHARD-v2 R60 §1 F1, R6)
- `hash-range-owner-split`
  - R112 expose only placement clipped from the authenticated tiling
- `held-across-owners`
  - an owner's part is written to its own database, framed as a part, before home's manifest names that database (SHARD-v2 R42, R66)
  - a set is redeemed as the one record its manifest's parts join into (SHARD-v2 R66)
  - a floor retires the holds of home and of every owner together, each below the one cut (SHARD-v2 R42)
  - home's shard is home's own database, whatever stream the placement names for it (SHARD-v2 R42)
  - a placed record redeemed at rest is judged under its own dependencies against every owner's head and the authoritative floor (SHARD-v2 R42, R52)
  - home adopts a retired owner's held parts before its disposal, and skips the disposal if it cannot (SHARD-v2 R42)
  - the raise's authoritative floor retires the holds of home and of every owner (SHARD-v2 R42)
  - an owner's part lies in the database of the stream its placement names (SHARD-v2 R42)
  - a floor raise retires the holds of every owner below it with home's (SHARD-v2 R42)
  - a shard database keeps its held answers in the node's store, under its own prefix (SHARD-v2 R42, R66)
  - a placed Publish opens the requested guard round through home's custody and the heads held at rest (SHARD-v2 R42, R52)
- `held-copy-subject-erase`
  - no subject erase masks, purges or refuses a held copy: a subject erase leaves each owner's copy readable and selected by no subject unit
  - no subject erase masks, purges or refuses a held copy: erasing the hold's own unit removes its copies at every owner
  - no subject erase masks, purges or refuses a held copy: lifting a hold removes exactly its copies
  - no subject erase masks, purges or refuses a held copy: an exact generation erase keeps its own capture under the hold unit
  - a held copy is registered, indexed and selected by its hold's unit at its source row's cell, and held state that predates it is refused, never backfilled: the first split locates a held file's copies by the placer of the head it scans (K3, R57 §6)
  - a held copy is registered, indexed and selected by its hold's unit at its source row's cell, and held state that predates it is refused, never backfilled: a held file with no evidence of its holds' units is refused before it is read (no backfill)
  - a held copy is registered, indexed and selected by its hold's unit at its source row's cell, and held state that predates it is refused, never backfilled: a hold survives its subject's erase across a split and the receiver holds its registrations
- `held-data-frame-reader`
  - X.11 reads Held at its placed ShardRecord tag
  - X1-S reads the terminal slot only after the decision slot
  - X.11 and XT-TIME open Held only on a timed placed data frame
  - X.11 records Home's Held at its sealed version without folding a transaction
  - the shard agreement applies the same positioned body check on both read paths
  - X.11 Held folds no placement change
  - retained operations use the same positioned check as protected openings
- `held-terminal-trim-same-commit`
  - R87 X.19 durable Held: every Xact take reserves each holder's slots and owes its Held, acknowledged only by it
  - R87 X.19 terminals: a reserved holder's terminal, an empty share's included, goes at its reserved slot
  - R87 X.19 terminals: decide keeps no read-only shortcut for a reserved holder
  - R87 X.19 trim protection: the coordinator keeps its decision until every holder's terminal is durable
- `hold-after-older-erase`
  - G9 the copies at x exclude versions closed by an issuer erase decided below x, read from the decided state at x-1, and by the fresh family closure (§2.10-H.19 G9)
  - G9 the decided erase state is read at every participant at v-1 and filters the inline copies (§2.10-H.19 G9)
  - G9 every pre-copy at its own version p excludes the versions closed by an erase ordered before p, read at every participant at p-1 (§2.10-H.19 G9)
- `hold-capture-awaits-descendant-terminals`
  - H.4 waits for the terminal selected from the fixed capture prefix
  - H.4 a terminal wait is bounded by X8 and one detection interval
- `hold-capture-givers`
  - U11 a placed descendant is captured over every owner of its retained window, HT checked for it first (§2.10-H.19 U11, H.2.4)
  - H.2.4 a giver that left the placement is read certified at the end of its tenure (§2.10-H.2.4, H.19 U11)
  - H.14 a giver no source read is captured through the receiver of its finished merge, else the capture cannot complete (§2.10-H.14, H.2.6)
  - H.14 the receiver holds a giver's rows below its Place only in a read at or above the merge's end, followed recursively (§2.10-H.14)
  - H.2.4 the issuer's givers are read certified at the end of each tenure or through their receiver, HT first (§2.10-H.2.4, H.14)
  - H.2.4 the grant reads every live owner of Fam over the retained window, HT first, live owners only at v-1 (§2.10-H.2.4)
  - H.2.4 a giver whose tenure ended after the capture's issuer cut refuses v, so the next turn captures it (§2.10-H.2.4, H.2.6)
- `hold-capture-large`
  - H.15.7 an inline delta over HOLD_INLINE_BYTES refuses v retryably, and the third round raises CaptureTooLarge (§2.10-H.15.7, H.2.6)
  - H.15.7 HOLD_INLINE_BYTES is half the segment log's record limit, within its append bound, read at the run's start (§2.10-H.15.7, H.15.11)
  - H.15.7 inline everything is TooLarge: the copies known before the allocation are pre-copied in batches within HOLD_INLINE_BYTES, and Xact(v) carries only the delta not present at v-1 (§2.10-H.15.7)
  - H.15.7 an oversized delta is pre-copied in the next turn, so each round only shrinks it (§2.10-H.15.7)
  - U10 a pre-copy an ancestor's Publishing instance gates (hold-gated) is retried within the turn (§2.10-H.19 U10, G2)
  - U10 a pre-copy carries the run's plan and freeze attempt, under its instance and batch (§2.10-H.19 U10, H.15.7)
  - G9 a pre-copy holds the owners whose decided erase state its filter reads: the run's Fam and anchor owners (§2.10-H.19 G9, X11)
  - H.15.7 every hold decision bounds its inline copies after the G9 filter (§2.10-H.15.7)
  - H.15.7 the pre-copies run inside the turn, before the allocation, under a new instance and under a followed one (§2.10-H.15.7, H.19 U10)
- `hold-capture-remote-seat`
  - H.15.9 a coordinator seated on another node captures through that node's family reader (§2.10-H.15.9)
  - H.15.9 the seat's family reader is built over its own reader core (§2.10-H.15.9)
  - H.2.1 the coordinator's capture port is injected at Lane::spawn beside its peer reads (§2.10-H.2.1)
- `hold-capture-settled-owner`
  - H.13.2 the capture cut is read after every owner stream of the member is settled, at or above every version a settled stream landed (§2.10-H.13.2)
  - H.13.2 the certified read waits for home's completeness at the cut, re-reading home, bounded by H.1.4, then H.2.6 (§2.10-H.13.2, H.2.6)
  - H.3 the certified owner read authenticates the cut before any owner root is opened (§2.10-H.3)
  - U9 a held-unit grant refused at the gate becomes a hole at once: its versions are released (§2.10-H.19 U9)
  - U9 Home's appender releases a gate-refused batch's versions at once, never leaving them pending (§2.10-H.19 U9)
  - U9 a gate-refused batch retries under a fresh grant, never at the same versions (§2.10-H.19 U9)
- `hold-close-due`
  - H.2.5 the due removes an instance below Granted only when its ticket holds no live turn at this Home (§2.10-H.2.5)
  - HC2 the due leaves Granted{v} standing while v is undecided (§2.10-H.2.5)
  - HC2 a Granted{v} is removed undecided never: only once the mark passed v, or v is decided (§2.10-H.2.5, H.2.3)
  - H.2.5 Home's seat open runs the due over the instances this issuer left (§2.10-H.2.5)
  - H.2.5 a ticket is live only in Turn or Granted at its own coordinator epoch (§2.10-H.2.5)
  - H.2.2 an instance's create arms its issuer's HoldFenceClose due, so a parked Home is woken for it (§2.10-H.2.2, H.2.5)
  - H.2.5 the due is a scope job of the issuer's Home, armed now (§2.10-H.2.5)
  - H.2.5 the due runs Home's own firing on the front (§2.10-H.2.5)
  - H.2.5 the writer front returns Home's standing-fence result
  - H.2.5 the serialized writer delegates hold closure to the custody owner
- `hold-copy-owner-in-p`
  - H.15.0 P adds the owners of the cells the held copies are written at, bound to the instance (§2.10-H.15.0, H.15.5)
  - H.15.0 a later turn's ask names the copy owners, so R_t orders them in the FIFO (§2.10-H.15.0)
  - H.15.0 a copy owner outside P is a Missed share: Replan extends P, never a refusal to the client (§2.10-H.15.0)
  - H.15.0 the copy owners are taken with the capture, under the instance, at the snapshot's map (§2.10-H.15.0)
- `hold-erases-fifo`
  - H.15.3 hold erases of a family hold a turn one at a time, the eldest first: the virtual party HOLD(lineage) (§2.10-H.15.3)
  - H.15.3 a hold erase's ask takes HOLD(lineage) (§2.10-H.15.3)
  - H.15.3 a ticket Home registers again at the grant keeps HOLD(lineage) (§2.10-H.15.3)
- `hold-fence-cas-binds-decision`
  - HC2 the instance is bound to v by one CAS of its own identity before any X2 read; a lost CAS refuses v (§2.10-H.2.3)
  - HC2 a hold is never decided without its instance's captures (§2.10-H.2.2, H.2.4)
- `hold-fence-n1-split`
  - H.15.8 the first split waits while an instance this database issued stands (§2.10-H.15.8, H.19.0)
- `hold-fence-ticket-follows`
  - H.15.4 the run's instance follows it onto a new turn, or is re-opened and captured again (§2.10-H.15.4)
  - H.15.4 the due judges an instance by the ticket it records, against this Home's table (§2.10-H.15.4, H.2.5)
- `hold-fence-turn-first`
  - HC1 a hold instance opens only inside its turn, once the attempt's freeze landed and the family was read under it (§2.10-H.2.2)
  - E5 every non-grant exit of a turn closes the instance below Granted (§2.10-H.2.2)
  - E5 a parked run holds no fence (§2.10-H.2.2)
  - H.15.5 a re-opened instance captures again; captures never outlive their instance (§2.10-H.15.5)
  - HC1 the front never opens a hold instance (§2.10-H.2.1, H.2.2)
- `hold-gate-exempt-frames`
  - HX hold-gated is definite and preserves the coordinator terminal
  - HX a definite Commit refusal submits Refuse in its original slot
- `hold-gate-per-unit`
  - U12 a committing Xact's mask read is the per-ancestor minimum over the coordinator's decision read and every share's prepare read (§2.10-H.19 U12)
- `hold-issuer-handoff`
  - H.17 the fence slot is keyed by the family lineage, never by the issuer database (§2.10-H.17, H.19.0)
- `hold-no-rest`
  - H.2.8 (b) a retried hold erase answers from its receipt on the coordinator's durable head before it asks a turn (§2.10-H.2.8)
  - H.2.8 (b) the receipt is read on the coordinator's own durable head (§2.10-H.2.8)
  - H.2.8 the front rests no lane and replays no receipt for a hold erase (§2.10-H.2.8)
- `hold-p-exact`
  - H.15.0 P gains no owner for being a hold: reaction folds and SPAN reads are classified separately (§2.10-H.15.0, X22)
  - H.15.0 no hold path adds the custody owners to P, nor reads them as a blanket at the grant (§2.10-H.15.0, H.2.4)
- `hold-publish-cu1`
  - H.2.9 a Publish keeps CU1 adopt's two lines verbatim, then is coordinated as any erase and acknowledged after its mark (§2.10-H.2.9)
- `hold-sibling-issuers`
  - G3 a Home's due acts only on instances its own database issued (§2.10-H.19 G3, HC7)
  - U6 a hold waiting behind another issuer wakes that issuer's due (§2.10-H.19 U6, U7)
- `hold-stream-takeover`
  - G6 a placed owner stream is taken over by its Home's owner failover (§2.10-H.19 G6)
- `hold-trail-floor`
  - HT trail trimming clamps to the raised history floor
  - H.10 restore uses every retained placement step and requires the placed section
  - HT an emitted checkpoint checks that the trail covers the history floor
  - H.10.1 checkpoints write the trail family only for a placed map with a nonempty trail
  - HT a restored checkpoint checks that the trail covers the history floor
  - H.10.1 the retired placement field number is reserved
  - H.10.1 trail field inside placement.proto
  - H.10.1 the placement trail retains its separate descriptor
  - H.10.1 the trail snapshot family is admitted lazily
  - both checkpoint sections count toward the placed byte budget (seam decision 17 G10)
  - head equality includes the canonical placement trail (seam decision 17 G12)
- `hold-undone-everywhere`
  - G10 the undone incarnation is certified at the cut below its restore, over home's frames below that restore (§2.10-H.19 G10)
  - G10 a rewind of a database of shards takes HOLD(lineage) for its whole run (§2.10-H.19 G10, U13)
  - G10 a declared owner loss's restoration takes HOLD(lineage) as a restore does (§2.10-H.19 G10)
  - G10 the issuer's due, on its front, removes the party of a restorer that died (§2.10-H.19 G10, G3)
  - G10 a hold behind its own issuer's stale instance or dead restore wakes its own due (§2.10-H.19 G10, H.15.3)
- `holder-lost-mid-hold`
  - A lost holder or coordinator bounds the cut at its unsettled Hold
  - A lost coordinator's unsettled decisions bound the cut even before a Hold lands
  - The cut after ties refuses below the committed floor
- `home-failover`
  - V9': a frame the old home granted is valid only at or below the lease's version and time, and below no uncommitted gating global (SHARD-v2 §7 conditions 1 and 4)
  - V9': a frame of an older home epoch is admitted only for a shard other than home, under its current shard epoch, above its stream's last version (SHARD-v2 §7 condition 2)
  - V9': a frame of a transaction the new home voided is void (SHARD-v2 §7 condition 5)
  - V9': home grants nothing while some shard has not registered
  - V9': a shard registers by being taken out of the awaiting set, and a grant waiting on the registry wakes
  - V9': a successor drops the beacon owed under its dead seat's epoch, is owed a fresh one, and registers after it
  - V9': a straggler is the shard still awaited after one detection interval, never decided by a clock otherwise
  - V9': a resumed home awaits every shard that writes its own log under an epoch and holds ranges, and decides the old home's frames against the lease it resumed above
  - V9': a grant waits while a shard has not registered (the grant of any shard, home's included)
  - V9': a new grant of an older home epoch stays refused: a grant is answered only under home's current epoch
  - V9': the gating globals the old home never committed arm the resumed gate and wait for a readback of home's stream, those below the installed end excepted (SHARD-v2 §7 condition 4, A21)
  - V9': a gating global the readback finds is committed and no longer voids the frames above it
  - V9': a resume's gating set is the assigned visible-class globals less those the installed end holds
  - V9': a shard registers with the home its port turns to
  - V9': a failed-over shard's successor registers once the fence is installed, before it accepts a grant
  - V9': a remote shard fences its old replies and reports its receipt bound to its new home
  - V9': a frame of an older home epoch lands before what the new home owes the shard, never after its beacon
  - V9': a woken shard registers its epoch once its database is taken over and its writer is open
  - V9': a shard refuses a new grant of an older home epoch than the one it registered
  - V9': the new home reads back the old home's possibly-landed gating globals before it beacons
  - V9': a reseated home resumes with the visible-class globals its predecessor never committed as its gating set
- `home-log-owner-fence-intent`
  - The home-log intent carries no independent target and checks the physical stream after durability
  - Control and snapshot opening both restrict an intent to one fenceable current owner
  - A merge retires the intent of a giver hosted on Home
- `home-mark`
  - V5': a shard is complete through v iff it reaches min(last_grant, v) in the earliest Mark's vector
  - V5': the Mark that decides v is the earliest with w at or above v
  - V5': the frontier is the highest min(w, lowest reach of a shard behind its last grant) over the Marks, never below the floor
  - a reader starting at a root needs no scan to genesis: Marks count from the first full one, and the root's vector ends the list
  - the follower's merge takes home's Marks from its log and the newest its placement map folded
  - a Mark is no frame of home's stream: it never stands in for home's own copy
  - the first Mark is full and so is every K-th
  - a delta lists only the shards whose last grant changed
  - a Mark lists no grant of home's own stream, which its log orders: home is listed only where it owes a copy
  - a shard the old home may have granted above what this one reads is listed at the old lease's bound
  - a Mark lists each predicted participant but the coordinator at v until its copy lands
  - a delta lists a transaction's participants once, a full Mark every open transaction's
  - a full Mark replaces the vector a root checkpoint carries, a delta sets the shards it lists
  - a Control Lease is durable before grant above its bound (R87 §2.10.7 V7)
  - on demand a reader's ask waits for a durable Mark at or above its version, clamped to what was granted
  - the serialized Control slot admits at most one Mark per group (R87 HC2)
  - the backstop runs only while a registration is live and ends with the last one
  - the grant backstop refreshes the vector when some grant is unaccounted for
  - a reseated home takes its open transactions from the Marks of its log, from the newest full one
  - a reseated home decides a transaction its log holds no Xact for by its coordinator's stream, never by voiding it
  - home's own stream decides home's completeness: the Mark after home's copy retracts home's owed entry
  - the backstop owes the Mark that retracts home's owed entry
  - a delta lists a shard no grant of which is left at version 0, so a stale entry never outlives its release
  - a Mark lists a shard's granted and unwritten versions (outstanding), which only a release or a fence drops
  - a released grant's frame can never land: a frame is admitted only at a version still outstanding to its shard
  - a Mark owes a predicted participant until its copy lands, the coordinator excepted
  - a renewal keeps a registration home holds, and only an unknown id takes a new one
  - every call that names a registration extends its lease by ATTACH_TTL and appends nothing
  - home registers a reader through the shard port with the lease of its marks ledger
  - a shard's own-log port registers a reader with home
  - the unpublished gate passes a registration through to its port
  - home answers a registration a finite lease of ATTACH_TTL, in process and over the wire (SHARD-v2 §3)
  - a remote Register is never answered an unbounded ttl: Duration::MAX is only the default port's, which writes no Mark (SHARD-v2 §3)
  - a registration renews through its port every third of the lease home answered
- `home-resume`
  - a home resumed below the home epoch its log names is refused
  - a resumed home's sequencer starts above the log's version and its predecessor at the log's time, both raised to the lease
  - raise_time only raises the predecessor
  - an ask or a batch is answered only under home's current epoch
  - of_frames seeds the home epoch from the opening fold's last tenure row before replay (R87 step 0a)
  - of_frames takes the highest version and time its log names
  - of_frames folds home's Place records in version order
  - a resumed home's time covers every adopted frame, a copied tail's included
  - home's log folds Home and Control and refuses another shard's frames (R87 HC2)
  - a reseated home runs above the old home's epoch and every epoch the log names
  - the runtime's home resumes above the newest stream head at its head's time, and not at one shard
  - a resumed home rebuilds its shipped globals only from its log's frames, never by a later restore
- `home-terminal-from-keeper-end`
  - The sealed read names the original coordinator, epoch, database and installed end
  - Home uses the ordinary decision reader before settling absence at its Keeper seal
- `home-unit-prefix`
  - a Place refuses to move Home to any other shard (HP-2)
  - a birth head inherits the Home anchors from its source image (HP-2)
- `index-prefetch`
  - one owner's evidence cannot activate a placed table's staged index
  - an exact read folds a transaction after prefetching its index reads at the head it applies to (SHARD-v2 ix-interface 2)
  - an exact read folds a cross-shard share after prefetching its index reads
  - no exact read applies a decided write without its index reads
  - no shard writer folds a decided write without its index reads
  - an adopted tail's frames each apply after prefetching their index reads at the head the frame applies to
- `issued-bounds`
  - a take stays within the durable issued bound of every shard writing its own log that its versions name (SHARD-v2 R60 §1 F1)
  - a take waiting on the lease asks its shards' issued bounds raised by the renewal it waits on (SHARD-v2 R60 §1 F1)
  - a cross-shard transaction's versions name every participant (SHARD-v2 R60 §1 F1)
  - a Place's version names its receiver (SHARD-v2 R60 §1 F1)
  - a shard's issued bound is raised to the lease's bound, once per lease (SHARD-v2 R60 §1 F1)
  - a raise rides the renewal Mark, to the bound of the lease it carries (SHARD-v2 R60 §1 F1)
  - a cut is chosen from the durable bound home's metadata folded, never from the vector of last grants (SHARD-v2 R60 §1 F1)
  - every renewal Lease carries the issued bounds asked (R87 §2.10.7, SHARD-v2 R60 §1 F1)
  - the placement map folds a Mark's issued bounds by maximum and never lowers one (SHARD-v2 R60 §1 F1)
  - a root checkpoint's placement snapshot carries every issued bound (SHARD-v2 R60 §1 F1)
  - a Mark names each shard's issued bound once, and none of home's (SHARD-v2 R60 §1 F1)
  - a full Mark names every durable issued bound (SHARD-v2 R60 §1 F1)
- `k12-refreeze-after-clear`
  - E.9 K12 re-freezes after the member's own decision refuses
- `kept-settlement`
  - the settle-once ledger of every place a handoff touches moves with it to the receiver (SHARD-v2 R44)
  - a participant settles the events of its Xact share as their owner
  - each owner's authored text-erase corrections ride in that owner's share (SHARD-v2 R51)
  - an owner's corrections are authored at that owner's own head over its state at the decision's predecessor
  - an inherited mask's rows settle each counted event through the one settle-once path, settle_inherited, once per (event, place) (SHARD-v2 R44)
  - an inherited mask's rows settle one counted event per kept-total projection counting the row (SHARD-v2 R44)
  - the owner of a masked row is read from the durable placement at the mask record's cut, by the row's own cell (SHARD-v2 R44)
  - a row the original mask found expired is the expiry fold's and is not counted by the mask (SHARD-v2 R44)
  - a row of another table generation than the head's is counted by no section (SHARD-v2 R44)
  - a record that carries no masked rows leaves the head as it was: inert at one shard (SHARD-v2 R44)
  - a shard folding a lineage mask record settles the rows it carries through the settle-once ledger (SHARD-v2 R44)
  - an exact replay of a lineage mask record settles the rows it carries as the live fold does (SHARD-v2 R44)
  - the evidence of the rows a mask ends is captured BEFORE the mask applies to a shard's census (SHARD-v2 R44)
  - the captured evidence rides in the lineage mask record (SHARD-v2 R44)
  - an inherited mask's rows settle only at the owner of their cell at the record's cut (SHARD-v2 R44, R57 §2)
  - an inherited mask's grouped row settles its payload-free group into the owner's erase residue only while unexpired, authenticated first (SHARD-v2 R44)
  - a grouped row the mask finds expired transfers its group to the expiry residue, only of an expiry-folding total (SHARD-v2 R44)
  - a counted row the mask finds expired transfers its count-only expiry fold once at its cell owner (SHARD-v2 R44)
  - a handoff carries the grouped residues of the places it moves, whole to a new owner and absorbed under (giver, Place version) beside an existing one (SHARD-v2 R44, R57 §3.1)
  - only the owners of the place at the pinned predecessor contribute a grouped partial, each one combined before overflow (SHARD-v2 R44)
  - an inherited settlement is admitted at the mask's applying global coordinate, never at an idle owner's data head (SHARD-v2 V11, R70)
- `keyed-certified-history`
  - the oldest keyed frontier bounds the R62 pin and the exact R79 basis
  - the historical run is consecutive under the certified Mark and tiles the requested cells
  - projection opens the signed original receipt and chooses one held custodian
  - the certified window refuses a placement without a durable receiver copy
- `keyed-changes`
  - a filtered placed fork checks selected layouts before registering child custody (R74)
  - a shared placed fork checks selected layouts before registering child custody (R74)
  - placed fork admission asks the shard runtime about the composed fork (R74)
  - a placed fork checks the selected deadline checkpoints of its holders and givers (R74)
- `lease-vs-trim-race`
  - the seated owner checks local retention before registering at Home (R107)
  - the seated owner registers at Home and advances local admission before trimming (R107)
  - the in-process owner checks local retention before registering at Home (R107)
  - the in-process owner registers at Home and advances local admission before trimming (R107)
  - Home orders lease admission and trim registration under its lock (R107)
  - Home reads the actual checkpoint for each selected own log before admitting a lease (R107)
  - Home accepts an intent only through a durably listed frontier (R107)
  - lease admission checks selected owner intents and actual checkpoints (R107)
  - a live lease blocks a greater trim before its intent is recorded (R107)
  - registered trim frontiers never decrease (R107)
  - a local pin checks the retained frontier under the trim lock (R107)
  - only the owner can register its trim (R107)
  - a follower cannot register an owner trim (R107)
- `ledger-partition-follows-place`
  - K7 the scoped publisher is the owner of the anchor at the grant predecessor
- `lifecycle-receipts`
  - the host refuses an unknown operator extension family with the shared refusal
- `loss-batch-control-wire`
  - The roster and outcomes open only as untimed placed Control
  - The loss outcome preserves the stale evidence cause on the wire
- `loss-batch-per-owner`
  - An owner refusal is collected and the remaining seals are attempted
  - A sealed owner is reported even if Home has to retry the declaration
  - The receipt carries the sealed owners even while restore is incomplete
  - Single-owner success requires the named owner's sealed successor
  - Home resumes loss declarations and checks barred heads before taking over owners
  - Home completes sealed losses before installing the client runtime
  - The owner opener does not take over a checked lost database
  - A retry examines sealed heads before attempting another seal
  - Only a checked End Lost provides the successor used to complete its declaration
  - Home cannot trim the source declarations of the pending restore
- `loss-batch-roster`
  - Live loss appends the roster before its gate bars any owner
  - Retry feeds the retained roster to the same loss gate
  - The seal uses the stored keepers and statement
  - Home records the result before completing a refuted fence
  - Retry uses recorded decisions and sends only undecided owners to Keeper
  - UnprovenLoss decides the owner as refuted with stale evidence
  - A refuted owner journals the replacement seat before Place
  - Replay refuses a declaration before all roster outcomes are recorded
- `loss-preflight-after-home-failover`
  - A checked floor admits loss using the original version bound and the joined time
  - The preflight checks both lost holders and every unsettled Xact of a lost coordinator
  - The preflight checks the earliest recoverable or unsettled cut
  - The fixed floor bounds both the candidate version and any joined restore time
  - The preflight needs no local or remote candidate time observation
- `loss-preflight-waits-survivor-registration`
  - Only owners of this loss with a durable current-epoch barrier are excused
  - The preflight admission round waits for surviving registration answers
  - Ordinary grants still wait for every registration answer
  - The ordinary grant path uses the full registration barrier
- `loss-quiesce-excludes-condemned`
  - The loss quiescence waits on pre-cut grants only, including at the boundary
  - An in-place restore still settles its whole granted range
  - Survivors run until the declared prefix settles and the cut releases later batches
- `loss-refutation-receipt`
  - Keeper NotLost yields a refuted per-owner receipt
- `loss-refuted-owner-held-evidence`
  - The bar admits Held evidence without registering an owner seat
  - A declaration waits for all Keeper outcomes and evidence
  - Only sealed owners enter the new loss set
  - Only a sealed owner contributes a c0
  - A missing report is recovered through the installed fenced end
  - Wake completes the roster through the live loss gate
- `loss-seal-requires-checked-head`
  - Resume reads the named successor only from the checked physical head
  - Only a checked End Lost can supply settled loss evidence
  - An ambiguous seal is resolved by reading the physical head again
  - A head-CAS race certifies only the same named successor
- `loss-settles-before-rest`
  - Loss pauses new grants and starts lanes before preflight
  - Loss bars each epoch before waiting for survivors and checking the retained floor
  - A failed preflight releases only its own pause
  - A sealed owner can no longer block a surviving lane's rest
  - Loss does not rest before the declarations
- `lost-copy`
  - a refused copy is owed again at once at most IMMEDIATE_RETRIES times in a row
  - an immediate retry budget of four
  - a participant takes no version until its copy landed
  - only a landed copy ends the transaction on its participant, clearing its refused mark
  - home never records a lost copy to read its holder's stream back (R87 X.37.3)
  - a copy owed again takes a fresh version under the participant's epoch then
  - the seat's own SL′ recovery answers the installed end from the lowest unknown position, and settles nothing while it does not (R87 X.37.3)
  - an unknown on-behalf frame landed exactly at or below the installed end; one above it is owed again as a refused one, at its reserved slot (R87 X.37.3)
  - an on-behalf frame whose append's outcome is unknown keeps its slot outstanding and is owed nothing again until the seat's own settlement (R87 X.37.3)
  - the appender settles an unknown on-behalf append by its own recovery before it appends again (R87 X.37.3)
  - home reads back only its own stream, never a holder's (R87 X.37.3)
- `lost-giver-fold-after-restored`
  - home adopts a succeeded merge giver with an ordinary copied tail (R87 §2.7.4)
  - the loss succession never folds escrow (R87 §2.7.4)
  - escrow folds only after the durable restore ends the pause (R87 §2.7.4)
  - home replay rejects a Lost tail (R87 §2.7.4, R60 L8)
- `lost-holder-unacked-coordinator-refuses`
  - A durable FenceIntent marks unacknowledged holds under the Home lock
  - The earlier acknowledgement wins the race against the dead mark
  - A dead holder cannot acknowledge afterward
  - A dead hold denies commit authority through readiness and admission
  - With a dead holder the undecided Xact waits on its coordinator
- `lost-own`
  - an unresolved lost append at or below a version blocks completeness through it
  - a lost append records its versions as lost and its owed batches with them
  - the read back starts below the lowest lost version
  - a lost frame the read holds is reported landed and an owed one it does not hold is owed again
  - a landed frame is forwarded at most once
  - completeness checks the lost appends
  - the port resolves a lost append only from a read after taking the database over
  - the writer's reopen resolves a lost append only from a read after taking the database over
  - a failover resolves a lost append only after the takeover and the epoch fence
  - a copied tail past U is refused
  - an adopted copied tail is bounded by U before the receiver applies it
  - a merged copied tail is bounded by U before home's writer applies it
- `lost-resolution`
  - a reopen refuses a writer whose epochs are not current, and fences a shard other than home before it reads the stream's end
  - a submission's stream position is read before it is submitted
  - a lost submission is reopened, what landed answered by its receipts and the rest by the submission's error
  - a request is answered by the receipt at its own version and key, else by the reason it has none
  - a reopen holds the fence's epoch and answers the receipts of exactly the frames that landed, then catches up
  - a lost control frame counts as landed only where the reopen found the stream at its grant, and a failed reopen leaves the writer uncertain
  - Home reopen emits no settle record (R87 SL′)
  - Home reopen awaits the settled end and reads it without a marker (R87 SL′)
  - a landed frame is returned by Home reopen (R87 SL′)
- `mark-admission`
  - home binds the epoch-free principal before asking for a Mark (R79 §3.6)
  - on-demand admission checks its target against the durable Mark under the append lock (R79 §3.6)
  - a remote Mark preserves its admitted principal digest (R79 §3.6)
- `mark-below-pending-terminal`
  - X.36 every holder whose terminal has not landed caps the certified cut one below its reserved terminal slot, including Home and fenced holders, and below v for a holder of unknown slots
  - X.36.1 a Mark composes its record and fold at the capped cut, never below the durable one
  - X.36 a caller that answers a certified cut waits until a Mark reaches it
  - X.36 an open Xact caps the Mark instead of holding it back, and the Mark keeps its Control position
  - X.36.1 replay folds a Control Mark at its position, certifying at or below it and never below an earlier Mark
  - X.36 the verifier asserts v ≤ fold.w
  - X.36 a fence the judge's fold reached above its certified cut proves nothing
  - X.36.1 the server finds the judge frame at or above the cut it certifies and uses a fence only through that cut
  - X.36.1 the first placement Mark is found at or above the cut it certifies
  - X.36.1 a judge authenticates at or above its certified cut
- `mark-compose-incremental-same-root`
  - R105 a changed owner leaf replaces its hash while historical openings retain theirs
  - R105 the judge uses the current incremental owner root
- `mark-fold`
  - a header carries at most one commitment, and a restore commitment only untimed (R79 §3.1)
- `mark-fold-header`
  - PLACED marks Home from first Place and every other stream (R79 §3.1 and §R6.2)
  - CONTROL appears only on Mark and Xact frames and commits to the record (R79 §3.1)
  - PLACED follows each Place in the group and the committed prefix (R79 §3.1 and §R6.2)
  - Home chooses each frame encoding against the first Place before any append or retry
  - positioned admission checks the record's Control commitment
  - a writer whose replay folded a Place seals every later home frame PLACED (R79 §3.1)
- `mark-fold-inputs`
  - home folds a lost transaction's table placement only after reading it back (R79 §3.1, CR6)
  - home folds the staged table placement with a durable transaction (R79 §3.1, CR6)
  - the Home table projection uses the logical Xact version or the ordinary frame version (R114 §4.2 GX1)
  - the first Place's trail leaf commits to the tables placed before it (R79 §3.1)
- `mark-fold-replay`
  - every replay of home's log recomputes a Mark's fold and refuses a digest it does not compute (R79 §3.1, CR6)
  - a merge fences the giver it empties at its final version (R79 §3.1)
  - roster-changing records are trail leaves (R79 §3.1)
  - a zombie home's Mark under an older home epoch is refused; a new epoch closes the open tenure at its lease (R79 §3.1, V9′, CR4)
  - the placement leaves tile every cell, home's explicit (R79 §3.3)
  - a Mark is composed only once every global of home's below it folded (R79 §3.1, CR6)
  - every Mark carries its home epoch and the fold home composed (R79 §3.1)
  - home's grants wait for the tenure's Mark (R79 §3.1)
  - home composes a Mark's fold over the same step a replay folds (R79 §3.1, CR6)
  - a Control Lease or Mark opens tenure before a placed grant (R87 §2.10.7 CR4)
- `mark-only-xact-discharged-never-held`
  - A fenced Mark provides no digest
  - A resumed Void carries exactly the reported slots and their agreed digest
  - Only absent decision and absent Helds discharge a fenced Mark as never held
- `mark-time-floor`
  - a Mark carries the timed grant at its own cut, and a Mark certifying below its position carries and reserves none (R87 §2.3 R96, X.36.1)
  - the optional time floor has an additive wire tag and round-trips (R87 §2.3 R96)
  - the checkpoint keeps the floor only for its own Mark (R87 §2.3 R96)
  - log and checkpoint readers use the floor of the vector's own Mark (R87 §2.3 R96)
  - the current Mark-fold envelope records the presence and signed value of the time floor (R87 §2.3 R96)
- `merge-drain-yields-to-fence`
  - FIFO admission has a deadline even without an expiring erase ticket
  - The versionless Place drain refuses with the blocking party before taking a version
  - A refused versionless request gives up its FIFO position and wakes the next request
  - admitted drains wake at the deadline without a Home event
  - Admission waits for the earliest intersecting erase ticket
- `merge-fenced-at-adopted`
  - build requires adoption before using a merge giver's fence (R79 CR2, certified fork design §5.N8-a)
- `merge-readmission`
  - replay composes only for a multiplexed log's Adopted naming a merged shard's root (SHARD-v2 R60 P1)
- `merge-readmit-order`
  - the own merge ends the giver only once home's catalog composed the merge (SHARD-v2 R60 P1)
  - the remote merge drops the giver's root and ends its stream only once home's catalog composed the merge (SHARD-v2 R60 P1)
- `merged-back-erase-scoped`
  - E.9 a placed erase stays scoped whether the owner has peers
- `model-laws`
  - V5' no owed copy or committed frame at or below a reported version lands after the report
  - V5' a frame at or below the reported version that landed later breaks the report
  - V7' every participant holds exactly one copy at v
  - V7' every copy is the coordinator's decision: Xact, Refuse, or Void when no Xact is durable
  - V7' the coordinator's Xact is the record at v + 1
  - V7' a participant writes no frame above v before its copy
  - V7' a grant above v follows the participant's hold acknowledgement
  - V6' a Place between a and b delays a grant to neither of the other shards
  - V6' no grant to a shard a gating global reaches is issued above it before it ended
  - V6' an erase is applied on a shard before any grant above it to that shard
  - V6' a global that ended committed is a record of home's stream at its version
  - V9' a home epoch grants only after every shard registered it or was failed over
  - V9' a shard that registered a newer home epoch accepts no grant of an older one
  - V9' no frame granted under an old epoch lands above the successor's first beacon
  - V9' strict serializability holds in real time across failover
  - V9 a frame under an older home epoch is valid only below the successor's first beacon
  - V10 a shard's log bytes beside other traffic are the bytes it holds alone
  - V7' a frame resolved over a Void copy is not kept
  - V9' a frame over a home Xact above home's installed end is voided (condition 5)
- `multiplexed-replay`
  - home seals each frame under its writer epoch at the coordinates it placed the frame at
  - a group takes consecutive log positions from one past the acknowledged head
  - an acknowledged group moves next past it, and another head or an error past the head the log holds
  - the group answers the keepers' committed seal over its last frame
- `named-floor`
  - no owner trims below an admitted named floor: a trim waits while its root's frontier lies above the lowest cursor a named hold the owner keeps (R76)
  - home's trim of the owners it runs takes each owner's own named floor (R76)
  - a seated owner's trim takes its own named floor, read from its own head, never from home's leases (R76)
  - a seat acknowledges the floor mail's stamp only after its own stream keeps the set (R76)
  - an owner's named floor is the lowest cursor of a named hold its own head keeps, a time pin keeping the whole log (R76)
  - an owner other than home folds its named floor on replay, as its writer folded it (R76)
  - an owner releases every named hold it keeps that the set does not name as it keeps it (R76)
  - an owner keeps the set in its own stream, folded at the version the control entry landed at (R76)
  - a hold is admitted only once every owner with a stream of its own acknowledged the set's stamp (R76)
  - the owners awaited are every shard with a stream of its own (R76)
  - a receiver keeps every named hold before its Adopted, so the floor follows the data (R76)
  - a named hold's bounds take no owner's reader: home certifies the cut and answers the line's time (R76)
  - an owner never takes a named hold below the history it retired (R76)
  - no compaction at an owner's catalog passes a pin the owner keeps (R76)
  - an owner's job is planned and published under its own floor's horizon (R76)
  - an owner's job is decided under its own floor's horizon (R76)
  - no owner's restorable floor rises past a frame a named hold it keeps reads (R76)
  - an owner's root records its head, the pins collection retires its roots against (R76)
  - a seat's scoped compaction rewrites only the anchors of purged units, never a held row's history (R76, SHARD-v2 §5.1 K11)
- `named-global-stream`
  - Home versions and folds are published together after apply (SHARD-v2 section 7, R94)
  - only a current local Home fold covering its certified stream is served (SHARD-v2 section 7, R94)
  - a fenced Home cannot serve through a cached epoch (SHARD-v2 section 7, R94)
- `no-place-owner`
  - the owner of a row is asked by its cell (SHARD-v2 R57 §2)
  - the owner of a row at a cut is asked by its cell
  - the owners of a place at a cut are each with the cells they hold
  - the sole owner of a place at a cut is none where it is split
  - no owner or owner_at is asked of a Place: there is no per-place owner
- `no-slotless-holder`
  - R87 X.37.3 the one terminal at a fresh version is X.4's, of a held holder whose slots a fence released; no terminal is owed before the round folds, and a slotless holder under its live epoch is LOG_CORRUPTED
  - R87 X.37.3 T1 after the round a holder that listed no Held and holds no slots is released and owes nothing, its undecided transaction's coordinator answered hold-dead
  - R87 X.37.3 only the coordinator holds from the opening: a home-log owner is a holder acknowledged by its Held alone
  - R87 X.37.3 no participant is acknowledged at the opening for its stream lying in home's log
- `own-wake`
  - the wake takes each shard database over, then reads its stream by version above the listed root's frontier, with home's global records over the same versions
  - the woken writer replays its stream with the global records, and home learns the replayed head
  - a woken root above Stream is the own log's and one at or below it is home's log's
  - the wake ends with home's beacon
  - the one trim floor (a pin, the Stream, once per root) is shared by home's trim and a seated node's (SHARD-v2 R1)
  - every shard trim, home's and a seated node's, keeps a segment holding an Xact its shard coordinates until every participant's copy is durable (SHARD-v2 §4 X9)
  - home's own log is not trimmed while home coordinates a transaction a participant has not copied (SHARD-v2 §4 X9)
  - an own log is trimmed only after the root of roots listing its root is published
  - an own log's trimmed-through advances only after its drop succeeded
  - an own-log gate counts only frames its own log holds: a root names the own log only above Stream, and only such a root is the own gate's
  - an own-log gate counts only frames its own log holds: the own log's root is one above the shard's Stream
  - an own-log gate counts only frames its own log holds: a shard over U asks its own flush
  - an own log is trimmed only through a listed root above Stream, once per root
  - an own tail reads the stream's frames above a version through another, by version
  - a replayed stream applies every global record below a frame before it, then the rest
  - a copied adopted tail folds only the giver frames at or below its Place
  - resumed_own raises the stream's head to the replayed head
  - a home over a lease resumes above its version and time
  - a version of the old lease above the stream's head is not complete
  - a root never moves back and covers only the frames at or below it
  - a listed root seeds a local LSN only above the current stream's registration (SHARD-v2 §2, R60 L4)
- `owned-mask`
  - home folds a Place that gives it another shard's cells as a pending merge of those cells (SHARD-v2 R60 P1 §3)
  - a merge's Adopted composes before its readers are released (SHARD-v2 R60 P1 §3, M4)
  - a read of the cells a merge gives home waits for the merge's composition (SHARD-v2 R60 P1 M4)
  - a merge composes from a listed root at or above the giver's last adopted Place, refused before its Place otherwise (SHARD-v2 R60 P1 M0)
- `owner-archive-passive`
  - OP2 an archive opens its owner from the retained log below the durable Home listing
- `owner-catalog-maintenance`
  - SHARD supplies its exact listing frontier, physical position and digest to maintenance
  - a shard's publication is decided above both its applied cut and its catalog's last fold (engine audit A39)
  - only an applied decision is folded into a shard's head (SHARD-v2 §2)
  - the erase ledgers are read last, and a ledger past the plan refuses the publication before anything is folded or rooted (SHARD-v2 §5.1 K11)
  - an applied shard publication is rooted at once, and home's root of roots lists the new root (SHARD-v2 §2)
  - a shard's writer admits its writes behind the removal standing of the database its stream lives in (SHARD-v2 §5.1 K11, X20)
- `owner-census-fence`
  - the owner reads the durable census fence in its append round, releasing rejected versions (R87 §2.1 M5a)
  - the owner refuses commit times strictly below the freshly read fence (R87 §2.1 M5a)
  - the owner uses the logical Home database's fence (R87 §2.1 M5a)
  - the log reads the configured fence at its durable logical address (R87 §2.1 M5a)
  - the remote owner receives the opener's durable census fence reader (R87 §2.1 M5a)
- `owner-copy-reseal`
  - a participant batch with a Copy or Held uses same-seat settlement (R87 SL prime, X1-D)
  - a participant batch with an unknown outcome is resolved from its first physical address (R87 SL prime, X4 prime)
  - the settled participant batch retries only its absent suffix at the original addresses (R87 SL prime, X1-D)
  - the owner drains a pending copy before admitting its later own batch (R87 X4 prime)
- `owner-edep`
  - R103 a placed read joins the selected registers with their admitted masks
- `owner-family-admission`
  - a fresh read admits every owner's state under the committed family mask it read once the owners were complete (SHARD-v2 R52)
  - the runtime's read admission is the family closure read afresh at its publication boundary (SHARD-v2 R52)
  - a pinned cut admits every part under one committed family mask read once every owner is complete (SHARD-v2 R52)
  - the committed family mask reads every ledger of the chain afresh through its masking mark (SHARD-v2 R52)
  - no read gate waits on a member's resolution of a family erase (SHARD-v2 R52)
- `owner-idle-time-floor`
  - R96 a quiet placed Home submits a time-floor Mark
  - R96 pace the clock sample independently of grant traffic
  - R96 sample the keeper lower bound before joining the control slot
  - R96 the slot refuses an idle refresh without placed state or an advanced keeper bound
  - R96 the newest matching Control seal supplies the time when folds repeat
  - R96 an idle owner can advance time at the same certified cut
- `owner-lease-install`
  - The retention epoch records both placement and the installed writer epoch
  - Each newer install starts grace while preserving physical retention
  - The retained frontier only increases
  - The seated writer seeds retention from the installed log
  - The retention gate installs under its lock with both epochs and the installation instant
- `owner-loss-evidence-admission`
  - The complete batch checks evidence before its first bar
  - Insufficient distinct keepers refuse with UnprovenLoss
  - A statement over 4096 bytes refuses with the typed size limit
- `owner-loss-l8`
  - a receiver whose giver was declared lost after the Place adopts with no tail, before it reads any giver log (SHARD-v2 R60 L8, S4)
  - a live giver's tail is read from the database that held its stream at the Place (SHARD-v2 R60 L8, P1 §4)
  - a giver is lost after its Place exactly when the database that held its stream there is neither its current one nor one a merge gave back (SHARD-v2 R60 L8)
  - a lost giver's adoption carries the Lost tail, never an empty copied one, and reads no giver log (SHARD-v2 R60 L8)
  - a live giver's adoption asks its completeness through the Place and copies its tail (SHARD-v2 §2, R60 L8)
  - the Lost tail is additive, at its own oneof tag, and encodes apart from an empty copied tail (SHARD-v2 R60 L8)
  - home never adopts a lost tail: a lost giver's merge completes through its successor (SHARD-v2 R60 L8, P1 §3 L-a)
  - a lost-tail adoption over the wire is keyed by the Place and takes the named history holds first (SHARD-v2 R60 L8, R76)
  - an owner no listed root holds is a split receiver whose f_s is the Place that gave it its places (SHARD-v2 R60 L8, §1)
  - an unrooted receiver's successor re-adopts the giver's retained tail over the base its Place gives, or the base alone where the giver is lost too (SHARD-v2 R60 L8)
  - an unrooted receiver's re-adoption is durable before the Restored: a root of the successor above the Place, listed, and home's Adoption (SHARD-v2 R60 L8, R63)
  - every lost owner's successor opens from its durable state: its listed root, or the base and retained tail of its Place (SHARD-v2 R60 L4, L8)
  - an owner seated on another node is succeeded through a transient seat here and handed back to its seat only once the Restored committed (SHARD-v2 R60 L4, S4)
  - a released successor leaves this process whole: writer, port, trim and gate, so its seat's start is the only writer of it (SHARD-v2 R60 L4, L5)
  - a successor's authority is (database, epoch): home answers a shard's ask only at the epoch placement holds for it, so a lost seat at e is never credited (SHARD-v2 R60 L5)
- `owner-mask-fence`
  - an owner's fence is the committed family mask read afresh through every ledger's masking mark, with the mark it was read at (SHARD-v2 R52, R53)
  - a flush fence joins the committed mask, taken whole, with the mask the flush held (SHARD-v2 R52, R53)
  - a flush fence holds its files unrooted at the earlier of the marks (SHARD-v2 R52, R53)
  - an owner's write fence reads the committed mask afresh before every batch and installs it under every decision (SHARD-v2 R52, R53)
  - an owner's flush freezes its rows under the committed family mask read afresh (SHARD-v2 R52, R53)
  - an owner's flush binds the family mask to its own head's history before the irreversible freeze (SHARD-v2 R70, V11)
  - the flush fence reads the family's committed mask for the head's own ancestors (SHARD-v2 R52, R53)
  - the flush fence is taken as the new reading, so the sketch drops of the same root read the same mask (SHARD-v2 R52, R53)
  - home's shard flush is fenced against the family it decides under (SHARD-v2 R52, R53)
  - a shard that runs here witnesses its mask fence under the database its stream lives in; a shard another node runs reports for itself (SHARD-v2 R52, R53)
  - a seated shard's flush is fenced against the family it decides under (SHARD-v2 R52, R53)
  - an owner witnesses its fence only once its writer applied the erase, and after it read the committed mask (SHARD-v2 R52, R53)
  - cell-owner evidence names the owner of the cell at the cut and the owner just below it, from the durable placement alone (SHARD-v2 R44, R52, R53)
  - a kept event is authenticated against its ending record and the owner of the row's cell there before anything settles (SHARD-v2 R44)
  - a kept event names the owner the evidence names (SHARD-v2 R44)
  - a row expired at the cut is the expiry fold's, never an inherited mask's (SHARD-v2 R44)
  - an event another shard owns settles nothing here, and one the ledger holds settles nothing again (SHARD-v2 R44, R53)
  - a certified follower's closure admits the committed mask its own read admission took, never none (SHARD-v2 R52, ix-placeset)
- `owner-page-ct`
  - OP3 an outstanding grant caps the archive at the sealed owner frame
- `owner-page-handoff`
  - OP6 proves the scope owner under the placement at the page end
  - OP5 an owner page cannot cross the handoff
  - OP6 the owner time frame is proven for the page owner
  - OP6 the boundary page proves the new leaf at its own version
  - OP6 a retired giver opens its historical row and respects its terminal fence
  - OP6 the archive reads an ended owner through its authenticated terminal
  - OP6 archive planning stops the giver before the boundary
  - OP6 an unavailable archive cut never regresses a cursor
  - OP1 archive admission checks the scope and hint before opening a boundary
  - OP1 archive admission refuses both a straddling scope and a stale hint
- `owner-page-mark`
  - HC3 prime raises the sequencer floor to the maximum of the line and witnessed lower bound
  - the park Mark lists the full grant vector
  - park checks both unsettled grants and owed copies
  - a successor uses the durable Mark floor as a grant predecessor
  - an in-flight park Mark closes grant admission
  - the control slot checks settlement before composing the park Mark
  - a durable park Mark is the last entry in the Control stream
  - park writes the covering Control Mark only after successful merge and only after Prepare
- `owner-page-routing`
  - OP5 an owner boundary opens exactly its next authenticated leaf
- `owner-page-sealed-judge-time`
  - R96-E opens judge time from the authenticated Mark header
  - R96-E refuses a judge time below any sealed owner time before updating client state
  - R96-E accepts committed time on a placed Control Mark
- `owner-page-time-three-valued`
  - OP4 absent evidence supplies no time
  - OP4 Mark time requires the Mark cut and an idle sealed owner
  - OP4 frame time opens its own timed seal at or below the cut
  - OP4 the owner's sealed version is admitted under its Exact seal before the idle decision
  - OP4 passive archive time comes from the idle sealed Mark or a retained timed frame at the cut
  - R79 Home collection bounds versions and owner collection bounds physical positions
  - R79 the newest evidence honors the archive floor in both coordinates
  - R79 the first evidence searches physical positions within the requested version bounds
- `owner-pool-resolution`
  - a shard database's log is where the hosted resolver says it lies under the logical database, never a sibling assumed in home's pool (rt-movedues 6993ff71c6)
  - a takeover addresses the database through the resolver as every other operation does (rt-movedues 6993ff71c6)
  - a collection pass runs over the log the resolver names (rt-movedues 6993ff71c6)
  - a retired database's disposal is driven in the pool it lies in, whichever move left it there (rt-movedues 6993ff71c6, SHARD-v2 R1)
  - a seated writer's databases resolve owners through the hosted resolver, home's pool only where it has none (rt-movedues 961b5b23b8)
  - the owner birth binds its initial pool before creating the first head (SHARD-v2 §2, R88)
  - owner resolution reads the immutable domain and the single head supplies the current pool (SHARD-v2 §2, C-REGISTER)
  - a receiving shard pool pulls the observed hot head and installs its own writer (SHARD-v2 §2, C-MOVE)
  - no shard database is addressed as an assumed sibling of home's log outside the resolver (rt-movedues 6993ff71c6)
  - a remote node's shard databases resolve owners through the opener's hosted resolver, home's pool only where it has none (rt-movedues 961b5b23b8)
  - home's collection resolves each own database's pool before it collects it (rt-movedues 6993ff71c6)
- `owner-read-lease-pins`
  - The owner trim check refuses to advance past any local pin
  - Local pin admission holds its version and conservative system time under the trim lock
  - Home purges expired leases before honoring a renewal under the original maximum
  - Expiry drops the lease at the answered deadline
- `owner-root-floor`
  - a history floor raise at N > 1 is clamped to the lowest durable root among the owners whose root does not cover it (SHARD-v2 R60 RC5)
  - only an owner whose listed root does not cover the raise holds it back (SHARD-v2 R60 RC5)
  - an owner holding a raise back holds it at its listed root, at version 0 where none is listed (SHARD-v2 R60 RC5)
  - an owner holding a raise back is posted the flush that lifts the hold (SHARD-v2 R60 RC5, S3)
  - the owners this process runs are flushed before the raise is clamped, so only a seated owner holds it back (SHARD-v2 R60 RC5)
- `owner-scoped-reads`
  - a feed or read over places waits on the owners of those places over its window, and over no places on every shard (SHARD-v2 R58)
  - the owners of a place over a window are its owners at the window's start and at every Place inside it (SHARD-v2 R58)
- `owner-seal-archive`
  - an owner writer keeps the packs its append made due in its own archive before the append answers (R79 §3.2)
  - every owner writer's seat feeds its own database's seal archive (R79 §3.2)
- `owner-segments`
  - a registration names the segment, its genesis digest and its base (R79 §3.2, S1)
  - the owner and epoch distinguish registrar bindings (R79 §3.2, S2)
  - the owner's Logkeeper seat receives the bound registrar (R79 §3.2, CR9)
  - every owner seat home can register with is an owner's seat (R79 §3.2, CR9)
  - a port registers its segment under the batch's epoch before it appends the batch (R79 §3.2, CR9)
  - home accepts a segment only from a placed shard other than home, under its current epoch and recorded seat (R79 §3.2, S2)
  - an owner segment indexes only under its shard's current epoch (R79 §3.2, S2)
  - a registration supersedes every entry of its shard and epoch at or above its base (R79 §3.2, S2)
  - a frame lies in the entry at or below its position, bounded by the next (R79 §3.2, S1)
  - home refuses a stale epoch, a zombie seat and position 0, and appends the OwnerSegment as its own control record, outside the registration wait (R79 §3.2, S2, S3)
  - home answers a registration only once its fold indexed it (R79 §3.2, S2)
  - a memory owner seat gates each frame on durable registration of its shard and epoch (R79 §3.2, CR9)
  - a memory seat records the registration after home accepts it (R79 §3.2, CR9)
- `park-settles-home-holds`
  - Park lets Home settle its work before resting the lane and publishing the park Mark
  - Park waits on the Mark's own settlement predicate within its bound
- `partials-sum`
  - no consumer reads one owner's own or absorbed text partial on its own: a share is read only through the sum over own and absorbed partials (SHARD-v2 R57 §3.1) (cut sum)
  - no consumer reads a text statistic from one partial by label (SHARD-v2 R57 §3.1) (cut sum)
  - no consumer holds an OwnerPartial: partials are consumed only as a sum (SHARD-v2 R57 §3.1) (cut sum)
  - a placed total's kept counts sum the merged timeline of every owner of the place at the cut (SHARD-v2 R57 §3.1)
- `pending-dues-scope`
  - the owner's expiry sweep follows the declared row cell (M13)
  - live deadline holders route the same declared cell as pending deadlines (M13)
- `pin-floor`
  - a pinned shard's index sections come from the one read path, repaired_sections_at, over its head's snapshot at the cut
  - a pinned cut repairs sections with the definitions at the cut, not the head's (SHARD-v2 ix-cut)
  - the definitions at the cut are the typed registry read at the cut's own position and system time
  - no pinned cut derives with the head's definitions
  - the shard plane's pinned floor is home's pins
- `place-census`
  - a placed census pins every owner of the database and certifies their cells at the cut (R77, SHARD-v2 R57 §4)
  - the owners of a census tile every cell of the database, each named by its own pinned map (R77, SHARD-v2 R57 §4)
  - a posting counts only at the owner of its row's cell at the cut (R77, SHARD-v2 R57 §1)
  - the custody of an occupancy posting is its row's cell (R77, SHARD-v2 R57 §1)
  - the ordered census guard is judged under the census's erasure state (R77)
  - the ordered census guard certifies every owner at the predecessor (R77, SHARD-v2 R43)
  - the ordered census guard merges every owner's custody and conflicts on a place first put above the census (R77, SHARD-v2 R43)
  - a placed census witness is judged over every owner at the ordered predecessor, never owner by owner (R77, SHARD-v2 R43)
  - every owner of a held census page keeps the named hold as home recorded it in its own head (R81, SHARD-v2 R76)
  - an owner that keeps no hold, or another enrollment of its name, refuses a held page, retryably (R81, SHARD-v2 R76)
  - an owner's hold whose history its floor outran is retired, not kept (R81, SHARD-v2 R76)
  - a held page offers each owner's admitted runs to the one frontier, one run at a time (R81)
  - a run offered to the frontier holds only the postings of the cells its owner holds at the cut (R81, SHARD-v2 R57 §1)
  - the custody of an offered posting is read at the page's cut (R81, SHARD-v2 R57 §1)
  - the ordered range guard holds every owner to the hold the page was issued under (R81, SHARD-v2 R76)
  - a hold the owners do not all keep alike is no live hold (R81, SHARD-v2 R76)
  - the ordered range guard certifies every owner's cells at the predecessor (R81, SHARD-v2 R43)
  - the ordered range guard merges every owner's postings of the passed range and judges them once (R81, SHARD-v2 R43)
  - a placed census range witness is judged over every owner at the ordered predecessor, never owner by owner (R81, SHARD-v2 R43)
- `lineage-register`
  - Prepare waits for durable placement on its own family before the append
- `placed-evidence-carrier`
  - a malformed parent certificate is refused at admission (SHARD decision 1)
  - the shard runtime opens a carried certificate for base through the placed verifier, refusing it typed (SHARD decisions 1, 3)
- `placed-family-member-point`
  - CU1 POINT proves every requested singleton at the member ceiling before dispatch
  - CU1 POINT reads each key only through its owner admission
  - AD2 archive replay bounds the anchor fold by the certified ceiling
  - AD2 a trimmed gap above the point root refuses the read
- `placed-family-member-read`
  - CU0-S selects the current tile at the fixed ceiling and reports every remaining certified tile
  - CU0-S certifies the clipped owner at the fixed ceiling
  - CU0-S dispatches each placed tile under its own delegation and propagates refusal
  - CU0-S checks the delegation before projecting any owner rows
- `placed-hold-spec`
  - The Xact share and the owner Held both round-trip the exact spec
  - A present spec requires its name, exact cut and selection
  - Recovery retains the spec of the outstanding Held on its own stream
- `placed-membership-narrowing`
  - only a selector with neither places nor a membership group reads the whole data table; an indexed selector opens its group's owners and its admitted members' (ix-placeset a88ca2c04f, SHARD-v2 R41/R43)
  - the members a group admits at the cut name the data owners the cut holds, beside the group's own
  - the discovery cut and the data cut take one line time, checked equal
- `placed-publication-edep`
  - R103 the placed plane passes the stamp to the request builder
  - R103 the ordered placed publication carries the stamp before owner shaping
- `placed-reaction-lane`
  - sampled deadline roots bracket one verified cut and use its adopted owner databases
  - an unchanged keeper head proves the same root after the certificate and the history pin
  - the oldest constituent is retained through the verified placement trail
  - the UUID must occupy exactly one certified custodian's pending slot
  - every certified custodian agrees on the full-domain current lane
  - partial handoff carries the logical lane with the deadline roots before publication
- `placed-registered-roots`
  - Home registers its root before publication and promotes it after append
  - D′ obtains its alternate owner source from Home registration and checks floor coverage
  - transient replay opens its checked base and passes forward the rebuilt state
  - select a root from a storage listing
  - installable owner listings come from the digest-bound Home catalog for their database
  - a kept or explicit fork pin must name a registered predecessor before opening its edge
  - a placed restore carries its checked predecessor to the ordered append
  - owner trim opens the registered Home listing and registers its checkpoint before dropping
  - owner checkpoint and floor selection cannot use object listings
- `placed-row-keys`
  - a DeletePlaced is routed to the cell of its row's iid at its locality value
  - a placed delete is row work, not home's alone
  - a placed delete never gates a grant
  - a write deciding alone is refused for a row at a cell another shard owns
  - R87 X22 a cross-shard plan names the coordinator and every possible writer, with read-only owners classified as guards
  - each shard's share is the decision retained to its cells, and no share is written while a writing shard is no participant
  - home grants a participant no version while it holds an open cross-shard transaction, so a one-shard write at a moved row's old place decides before the move or after its ending
  - home grants a coordinator no slot while it holds an open cross-shard transaction
- `placed-stage-binding`
  - Placed Stage carries only its sealed proposals through both ordered attempts
  - Stage waits for the custodian copy before replying
  - The install checks the custodian at the predecessor and emits only its root edit
  - X8 bounds Stage anchor reads and K9 rejudges a newly masked exact proposal
- `placement-drain`
  - A20-P a Place or Stream arm includes the receiver, every giver and Home
  - A20-P Home waits before taking a version in the same lock as drain admission
  - A20-P Stream uses the same placement arm as Place
  - A20-P ticketless Xacts are refused when a copy party meets a live drain
  - SPAN checks active topology drains including unversioned ones
  - A20-P waits for intersecting decisions and for Home copies
  - R60 M2 withdraws a versionless drain that waits on an unreachable owner
  - A20-P keeps topology armed until the version settles
- `pool-due-move`
  - a park leaves no independent stream for a move to carry
  - home history for a park excludes independent streams and non-home ranges
  - a park merges remote owners and checks the local merge before dropping the shard runtime
  - a sharded database parks only through merge_for_park, which checks it parks as one
- `pool-feed`
  - only committed data frames contribute a placed batch time
- `primary-row-page`
  - a merged owner key page never outruns an owner that stopped early and holds at most one window (SHARD-v2 R57 §3, ix-paging)
- `purge-frontier`
  - the purge families are admitted only where a placed owner writes them, never by an open (R60 RE5(a), §8)
  - a purge log is a control frame of the owner's own stream, folded at the version it lands at, which every mark names (R60 RE5(a))
  - a database of shards roots the purge logs its owners wrote (R60 RE5(a))
  - a seat writes its root once it logged a purge its root does not cover (R60 RE5(a))
  - a purge log of the owner's own stream is folded again by a catch-up and a reopen (R60 RE5(a))
- `quota-backstop`
  - a shard database takes its seat only where its cell quota backstops the database's U (SHARD-v2 R59, the Logkeeper backstop)
- `r60-birth`
  - the shard runtime names the parked parent's current and retired owner databases (SHARD-v2 R60 P1 §6, §8)
  - a fork needs each owner's root at the fork's version or the owner's last adopted Place, whichever is later (SHARD-v2 R60 P1 §4)
  - a fork flushes every owner whose listed root is below that frontier, and refuses a flush that falls short of it (SHARD-v2 R60 P1 §4)
  - a birth's composed files all lie under the root it is born on, or the fork is refused (SHARD-v2 R60 P1 §4)
  - a birth reads every composed file under its cut's cap at the root's position (SHARD-v2 R60 P1 §4)
  - a listing's kept counts and grouped residues of a place are taken only where it held a cell of the place at u (SHARD-v2 R60 P1 §4, K-b)
  - a birth's kept counts are every listing's as of u through the cut, its grouped residues start from none and fold every listing's (SHARD-v2 R60 P1 §4, K2)
  - a birth's purge frontiers are the lowest of every listing's (SHARD-v2 R60 P1 §4, RE5(b))
  - a birth references every owner database of the parent, current and retired (SHARD-v2 R60 P1 §6)
  - a composed child references every owner database before its catalog is durable (SHARD-v2 R60 P1 §6)
  - a composed child is born on its own root at the cut, never on home's root of roots (SHARD-v2 R60 P1 §4)
  - a fork child of a database of shards caps at its root of roots' version frontier, never home's log position (SHARD-v2 R60 P1 §4)
  - a fork child of a database of shards caps at its root of roots' version frontier, never home's log position (SHARD-v2 R60 P1 §4) at the awake runtime
  - a filtered composed child, whose rows are written anew, keeps no cap of the composed birth (SHARD-v2 R60 P1 §4)
- `r60-dprime`
  - the retired-database pass disposes of a merged giver only once P2′ holds over it, on v_m⁺ home's line answers (SHARD-v2 R60 P1 §4)
  - P2′ reads every current owner's newest durable root (SHARD-v2 R60 P1 §4)
  - home logs CarriesFolded only once home's checkpoint and every owner's durable root settle it (SHARD-v2 R60 P1 K-a)
  - the retired-database pass judges P2′ against home's newest checkpoint, and an unread checkpoint keeps every giver (SHARD-v2 R60 P1 §4)
  - P2′: the merge finished, home's checkpoint covers the Stream that ended it, and home and every owner are rooted at or above v_m⁺ (SHARD-v2 R60 P1 §4)
  - the carries fold through the newest Place whose v⁺ every durable frontier reached (SHARD-v2 R60 P1 K-a, P2′)
  - v⁺ is the first timed grant above v whose time exceeds the line's at v, bounded from above where the ledger holds nothing at v (SHARD-v2 R60 P1 §4)
  - a remote merge ends the giver's stream and disposes of no database: P2′ keeps the giver (SHARD-v2 R60 P1 §4)
  - a Place that gives home a shard's last cells records the shard's database as a merged giver at that Place (SHARD-v2 R60 P1 §4)
  - the merged giver's Stream{-> nil} ends its merge (SHARD-v2 R60 P1 §4)
  - a giver lost mid-merge hands its merge to its successor, whose database the merge retires (SHARD-v2 R60 P1 §3 L-a)
  - a merge is finished once the Stream that retired its giver folded, never at its Adopted (SHARD-v2 R60 P1 §3)
  - a giver lost mid-merge has its merge completed by its successor before the Restored, rolling forward only (SHARD-v2 R60 P1 §3 L-a)
  - the successor's Adopted names the root home's root of roots lists under the merge's shard entry, at or above the giver's last Place (SHARD-v2 R60 P1 §3 L-a, M0)
  - home's CarriesFolded ships to every owner (SHARD-v2 R60 P1 K-a)
  - a live owner folds home's CarriesFolded at its version (SHARD-v2 R60 P1 K-a)
  - an owner's replay folds home's CarriesFolded at its version, as the live owner does (SHARD-v2 R60 P1 K-a)
  - a giver merged above C is a survivor on its retired database, given an H2 transient seat (SHARD-v2 R60 P1 §4, §7.1 H2)
  - D′ lists each owner at C from the root of the database that held its stream at C, at or above C (SHARD-v2 R60 P1 §4)
  - D′ refuses a cut below a pre-K2 replace carry before it composes anything, then composes at u = C (SHARD-v2 R60 P1 K-c, §4)
  - every listing, home's included, is checked against every Place that handed it cells (SHARD-v2 R60 P1 K-c)
  - D′ projects the physical checkpoint into the child's first version only (SHARD-v2 R60 RV2)
  - a birth's head reads its kept counts as of its own u, the fork's w or D′'s C (SHARD-v2 R60 P1 §4)
  - every survivor's database is taken over, fencing its orphaned writer, before any frame of it is read (SHARD-v2 R60 §2 H2)
  - a survivor's transient seat flushes to a root at or above C, replaying only its frames through C by fold version (SHARD-v2 R60 H2, R87 X0)
  - a transient seat settles only committed decisions naming it with an unrooted and uncopied share at or below C (SHARD-v2 R60 H2, X6, R87 X0)
  - F′ lies above the lost head's version ceiling and every version a surviving stream holds (SHARD-v2 R60 RV2)
  - D′ references every owner database and retires every prepared one before its catalog is durable (SHARD-v2 R60 §6, H5)
  - D′'s inherited files are re-purged against every listing's predecessor before it serves (SHARD-v2 R60 RE5(b))
  - D′'s deadline state is composed at u = C from every owner's root its composition flushed, never from home's checkpoint alone nor at fork.at (SHARD-v2 R60 P1 §4, seam D)
  - a birth's cap judges its inherited files on the version line, never at home's log position (SHARD-v2 R60 P1 §4, RV2)
  - D′ caps every inherited file through f_H and every surviving stream, below F′ (SHARD-v2 R60 RV2)
  - X6 reads home's stream and every survivor's from the first retained position, below the checkpoint and the root as above (SHARD-v2 R60 §2 H2, X6, X9)
  - a survivor's root frontier covers copies and its retained stream supplies evidence for the rest (SHARD-v2 R60 H2, X5, X6, R87 X0)
  - a survivor's transient replay folds home's retained global records through C, never a shard record the checkpoint's map holds (SHARD-v2 R60 §2 H2)
  - a survivor's replay folds those records above its base root, through C (SHARD-v2 R60 §2 H2)
  - a retired owner is recorded under the owner and under the successor that drives it, before the catalog is durable (SHARD-v2 R60 §2 H5)
  - each retired owner has a matching durable entry in both lineage indexes
- `r60-fork-paths`
  - a root places owners when it places a cell outside home or lists another owner's root (SHARD-v2 R60 P1 §8)
  - a catalog-admitted pre-Place fork finds the signed Home anchor at its cut
  - a fork root of a database of shards opens the child's edge on home's root of roots and names an exact cut on the line (SHARD-v2 R60 S1)
  - a pinned point is capped only below the line's time at home's root of roots (SHARD-v2 R60 S1)
  - a birth of a parent whose root places owners composes them, awake through the shard runtime and loaded from the roots its root lists (SHARD-v2 R60 P1 §4, §8)
  - a filtered birth of a database of shards selects over the composed head at the cut (SHARD-v2 R60 P1 §4)
  - a fork point flushes every owner, resolves the cut on the line and publishes home's root of roots with every P* owner at its fork frontier (SHARD-v2 R60 S1, P1 §4)
  - a fork's birth composes at the fork point it chose (SHARD-v2 R60 P1 §4)
  - a fork point's root of roots is written on its checkpoint before a child's basis names it (SHARD-v2 R60 S1)
  - a fork at the head cuts at the line's head, the greatest version and time any owner's head holds (SHARD-v2 R60 §1)
  - a fork's position or time is resolved on the version line over every owner, and one with no time is refused (SHARD-v2 R60 §1)
  - a cold fork of a root of roots composes home's image with every owner root it lists at the root's placement, each reaching its fork frontier (SHARD-v2 R60 P1 §8)
  - a cold composition resolves the cut over home's head and every owner root the root of roots lists (SHARD-v2 R60 P1 §8)
  - a cold composition references every owner database the root's trail names (SHARD-v2 R60 P1 §6)
  - a pin of a database of shards is protected before any record naming it: the child's edge on the root of roots and home's reference to every owner database (SHARD-v2 R60 S1, P1 §6)
  - a pin of a database of shards is protected, then appended by home's writer (SHARD-v2 R60 S1)
  - a restore of shards keeping its undone head pins A2's root of roots for the kept fork, protected before the Restored record names it (SHARD-v2 R60 §4)
  - the Restored record and its fold name the kept fork (SHARD-v2 R60 §4)
  - home's own lineage record is folded into home's head at the version it landed at (SHARD-v2 R60 S1)
- `r79-applied`
  - the placed coordinator records its ordered participants in each retained copy (R79 §3.5)
  - an Exact placed receipt opens its owner's original archive or log (R79 §3.5)
  - the Xact opens at v plus one under the coordinator's control commitment (R79 §3.5)
  - the placed watermark rises only after the actual acknowledgement frame verifies (R79 §3.5)
  - the evidenced zero-query head opens the same Mark's roster (R79 §3.5)
- `r79-certified-fork`
  - a catalog-admitted pre-Place fork finds the signed Home anchor at its cut
  - the retained fork opens sealed evidence with the retained catalog's roster
  - the live fork returns no certificate before Place and checks the owner roster again after Mark
  - the live fork uses the seated Home and the owner logs directly
  - the retained fork refuses a log outside the runtime's authenticated database
  - the selected lifecycle captures its seat and rejects a withdrawn binding after certification
  - the certified fork authenticates the current incarnation before staging
  - a retained fork checks the cut time on the listed owner history
- `r79-lineage-head`
  - the fold retains its first Mark after Place independently of the newest judge (R79 §3.5)
  - the ordered Mark append retains the first placed opening after durability (R79 §3.5)
  - first placement evidence searches Home and Control by their separate version orders, from the cut the Mark certifies (R87 V1-H, X.36.1)
  - the first placement Mark is admitted by the placed verifier before it is retained and after it is read (SHARD-v2 seam F1)
  - the R79 evidence search keeps one stream, authenticated version bounds and the Mark digest (R87 X.36.1)
  - a fork's anti-downgrade reads the first placed version only through the re-admitted Mark (SHARD-v2 seam F1)
  - home loss certifies the composed cut against the lost home, after survivor replay (R79 §6)
  - a first placement Mark is admitted only authenticated for its own database, naming a placement it covers (R79 §3.5, SHARD-v2 seam F1)
- `r79-restore-certificate`
  - a placed restore or owner loss opens all owners in a Mark through its marker (R79 §3.5, §6)
  - a lifecycle cut before the first Place is certified with Home's own frame at it, never R79 (SHARD decision 11.1)
  - the restore's Mark binds the cap version and the marker's home log position before changing incarnation (R79 §6)
  - the Cap and Mark delimit the version interval authenticated by the fold (R79 §6)
- `r88-split-seat`
  - a split receiver pool shares the source storage domain and class and is Open
  - home records the destination and mirrors it inside the domain before placement
  - an interrupted split recovers its recorded receiver before it chooses one
  - the split ranks eligible nodes before recording the receiver pool
  - an admitted shard peer certifies the installed writer's physical pool
  - the receiver seals the existing hot slot at its exact observed version
- `r97-shard-anchor`
  - R97 scoped erases take bound anchor keys from typed admission
  - R97 frozen family reads go to the anchor owner at the freeze cut (K4, K5)
  - R97 the durable scoped grant and outcome encode cells parallel to the closure digests (K5)
  - R97 grant replay pairs each closure digest with its cell and rejects missing cells (K5)
  - R97 a checkpoint preserves the cells of owed grants (K5, K8)
  - R97 anchor owners read UnitAnchorKey::cell, Home prefix included (HP-1, HP-3)
  - R97 remote scoped asks rebuild each key from its wire digest and cell (K5)
  - R97 first-split registration preserves the retained anchor key beside the writing cell (K3, X12)
  - R97 a derived erase freezes the issuer ledger bindings (K12)
  - the placement snapshot family is admitted lazily
  - home admits the lazy shard families before the first Prepare enables registration (X12)
  - placement snapshots always use the current descriptor when written
- `reaction-custody`
  - a reaction custody slot moves only with the giver's last cell of its member place (SHARD-v2 R73, R57 §3.1)
  - a receiver reconciles a handed reaction custody slot with its own, and keeps its own slots of cursors the giver hands none of (SHARD-v2 R73)
  - a shard append projects reactions where its custody root holds an enrollment or a frame edits one, and reads the enrollments again after an edit (SHARD-v2 R73)
  - the in-memory owner append settles the frames' reactions before it commits any frame (SHARD-v2 R73)
  - a handoff joins the giver's enrollments into the receiver's custody root, and decides custody under its Place, before carrying slots (SHARD-v2 R73)
  - captured reaction custody is judged from the owner's listing in the captured Home head (SHARD-v2 R73)
  - a reaction edit reaches every custody owner, each holding a share whatever it writes (SHARD-v2 R73)
  - a reaction edit is an ordering barrier, decided and appended alone (SHARD-v2 R73)
  - the shard plane orders a reaction edit under the single-shard writer's admission (SHARD-v2 R73)
  - every custody owner of a reaction edit is home and every shard the map gives a range (SHARD-v2 R73, R57 §1)
  - a Publish whose parts or terminal carry reaction edits involves every custody owner and settles in the one reaction Xact (SHARD-v2 R73, R37, R57 §7)
  - a scoped erase carrying reaction edits reaches every custody owner (SHARD-v2 R73, §5.1 K5)
  - a synthetic reaction address resolves by its member place's custody, never as an ordinary row, and a split member place names each of its owners as a custodian, each judged on a cell it owns (SHARD-v2 R73, R57 §1)
  - a coordinator keeps the guard where its own slot holds the firing or it reads no custody, and names a participant only whose held slot holds that exact firing (SHARD-v2 R73)
  - a custody read answers the custodian database's own index at its head, home's where it names none (SHARD-v2 R73)
  - a restore of shards judges every custody root's exact reaction checkpoint at the cut before its record is begun (SHARD-v2 R73, R60 §4)
  - a custody root holding an enrollment at the cut that no checkpoint there records refuses the restore, and every Place above a receiver's checkpoint is answered to be carried again (SHARD-v2 R73, R60 §4)
  - an owner whose custody lies in its own database and runs no writer here refuses the restore (SHARD-v2 R73, R60 §4)
  - home's own custody root adopts its checkpoint at the cut under the record's marker once the record commits (SHARD-v2 R73, R60 §4)
  - a shard applying a Restored adopts its own custody root's checkpoint at the cut, under the record's version, before it rebases (SHARD-v2 R73, R60 §4, R63)
  - an owner reads the rows a scoped erase's closure ends off its head before the closure folds (SHARD-v2 R73, §5.1 K6)
  - an owner publishes the rows its folded erases ended to its reaction custody before it decides above them (SHARD-v2 R73)
  - each owner notes the rows an inherited family mask ends, read before the mask applies, at the mask's version (SHARD-v2 R73, R52)
  - a restore carries again, over the restored roots, the custody each handoff above a receiver's checkpoint moved, before any later fold (SHARD-v2 R73, R60 §4)
  - each handoff carried again joins its giver's enrollments into the receiver, then reconciles the giver's restored slots of the moved places (SHARD-v2 R73, R60 §4)
  - a port that reaches home over the network reads a reaction cursor's custody through home's seat of the pool (SHARD-v2 R73)
  - home's shard service answers a custody firing read (SHARD-v2 R73)
  - the coordinator places each advance's guard at the custody slot holding its firing, read once every participant answered its hold, and appends it beside its Xact (SHARD-v2 R73)
- `read-lease`
  - a selected owner below the retained floor is refused before a lease is installed (SHARD-v2 R1, A13)
  - a lease is taken for its ttl and never past its maximum (SHARD-v2 ix-interface 2)
  - a renewal extends a lease to its ttl and never past its maximum
  - a lease home does not hold, or that lapsed, is refused on renewal, never taken again
  - a lapsed lease holds no floor: the seated trim proceeds
  - a lapsed lease is refused CutRetired, so its reader may not read the cut
  - home checks the committed floor and installs the lease under one lock (SHARD-v2 R1, A13)
  - home folds the committed history floor into lease admission metadata (SHARD-v2 R1, A13)
  - home answers a shard's read floor from the live read leases (and, lower, from the cursor holds of SHARD-v2 R62)
  - a renewal is home's, and refused when lapsed
  - home replay folds the history floor before serving leases (SHARD-v2 R1, A13)
  - a history floor raise is clamped to every live read lease, home's shard included (A21)
  - a cut holds the owners its reader cannot pin in memory by one read lease at home
  - the lease is taken before the cut waits for completeness
  - a cut whose lease lapsed while it waited is refused
  - a part is read only while its lease is held
  - a reader that cannot show its lease held refuses CutRetired: expiry is a liveness trigger, never a licence to read
  - a renewal home refused ends the cut's right to read
  - the instant a lease is held until counts from the call's send
  - a dropped lease stops renewing and is released
  - a ranked read opens only on a cut whose lease is held
  - a witness is judged only on a cut whose lease is held
  - a follower or a feed may take, renew and release a read lease
  - a follower may not ask a seat's read floor (SHARD-v2 ix-interface 2)
  - only a shard's own writer asks its read floor
  - a reader's retention hold owns the same lease it takes through its home port
- `read-only-participant`
  - a cross-shard transaction names as participants only the shards owning a cell it writes, never one it only reads
  - a participant of a committed transaction whose share is empty only read: it owes no copy and its hold lifts with the decision, and only a commit releases it; a reserved holder always writes its terminal (R87 X.19)
- `reader-epoch`
  - a shard reader holds no epoch of its own, only its writer's progress
  - the progress's epoch is the one the writer last held
  - a fresh read's round names the epoch the writer holds now
  - a reader's round naming an epoch other than its writer's progress's
  - the writer takes an epoch and publishes it to its progress in one step
  - a writer's reader shares its progress
  - a self-recovery holds the epoch home's fence returned, once the fence committed
  - a writer epoch taken outside hold_epoch
  - home answers a round only under the shard's current epoch and home's
  - current is home's epoch and the placement map's epoch of the shard
  - a reopen returns the epoch of the fence it committed
- `reader-refuses-below-cutover-floor`
  - A reader during recovery serves from the greater of the durable and cutover floors
  - A cut below the effective cutover floor refuses cut retired
  - A read-only open computes the fixed point using the listed owners
  - A root and suffix must cover the selected owner before its batch times are used
- `receipt-extension`
  - the placed runtime validates the opening and derives the anchor owner even without a coordinator
  - the runtime installs the retained opening against the actual receipt basis
- `receipt-handoff`
  - a replay of an Adopted tail restricts each transaction to the cells home owns by the placement at the fold
  - a live receiver restricts each adopted transaction to the cells it owns by the placement at the fold
- `receiver-placed`
  - a receiver's deadline slots are carried only once the Place that names its shard is durable and folded (SHARD-v2 §2)
  - a receiver's Adopted is appended only once the Place that names its shard is durable and folded (SHARD-v2 §2)
  - the guard names a shard a Place gave places under its own epoch, home excepted (SHARD-v2 §2)
  - a merge composes only a composition owed by its durable Adopted (SHARD-v2 §2, R60 P1)
  - a split's receiver is built and adopts only after the Place is appended (SHARD-v2 §2)
  - a split that crashed after its Stream and before its Place gives the empty receiver's stream back before starting over (SHARD-v2 §2)
  - a database home prepared for a shard no Place names is driven to its disposal receipt by home's collection, from the Prepare record (SHARD-v2 §2)
  - a split's receiver database is created empty after its Prepare and holds nothing till its Place (SHARD-v2 §2)
  - a Prepare that orphans an earlier prepared database retires it, so its disposal is driven and never forgotten (SHARD-v2 §2)
  - a receiver incarnation's database id derives from home's database, the shard and the version of its Prepare, which is unique per Prepare (SHARD-v2 §2)
  - a split's Prepare is taken by begin_prepare, so the id is derived from the Prepare's own version and never handed in (SHARD-v2 §2)
  - a repeat reuses the prepared database only while it still opens for reading; a disposed one takes a new Prepare (SHARD-v2 §2)
  - a database id whose head shows a tombstone, or that home retired, is refused with a declared code (SHARD-v2 §2)
  - home names a new receiver database by the version its Prepare takes (SHARD-v2 §2)
- `record-extension`
  - the leaf checks full canonicality before returning a placed operation
  - the agreement gives the base the original extension after positioned admission
  - the placed host extension supplies the leaf record facts
  - positioned admission checks that the database has installed critical record facts
  - only the placed agreement interprets the opaque retained frame header
- `recovered-xact-hold`
  - Recovery retains the original durable hold with its authenticated slot
  - One owner stream holds at most one unresolved Held
  - Only a terminal of the same transaction at or above its slot clears the hold
  - Recovery consults durable undo by transaction version
- `refreeze-after-clear`
  - E.9 a client decision losing its freeze takes a new attempt
  - E.9 the coordinator starts the attempt at its durable head
- `refused-holes`
  - a landed frame passes every outstanding version of its stream at or below it and becomes the stream's last
  - a release takes its versions out of the outstanding set
  - the Home appender advances the landed frame's stream and passes its outstanding versions
  - a refused batch takes every version it names out of its shard's outstanding set at once, except a reserved Held or terminal slot home owes under its holder's current epoch (R87 X.19 SL′)
  - anything but a definite refusal leaves the writer uncertain
  - an attempt settles an unknown outcome before it decides
  - a catch-up folds every frame home appended of the stream above what the writer applied
  - a lost submission releases nothing: it is resolved by a reopen or left outstanding
  - only a stale, late, hold-gated, erasure-fenced or home-only-anchor refusal is definite (§2.10-H.1.1)
  - an unknown outcome is settled by catching up on what home holds of the stream, and no frame is appended for it (SHARD-v2 §3)
- `registry-discovery-edep`
  - R103 discovery records the pinned owner and admitted mask before the posting section can refuse
- `remote-port`
  - a grant is answered from home's memo under its call key
  - a cross-shard grant is answered from home's memo under its call key
  - home forgets a memoed grant only below the oldest call in flight
  - home hands again every batch no report settled
  - a report settles only the batches still pending
  - a landed copy settles the mail it names
  - a lost grant is repeated with the same key
  - a lost cross-shard grant is repeated with the same key
  - a batch grant answers the grant already made under its key before anything else
  - a batch grant makes its grant under its key
  - a lost batch grant is repeated with the same key
  - a lost submit is repeated
  - only a lost call is repeated
  - a submit applies reports, settles owed work and admits under the current epoch (R87 §2.1, census moved to owner)
  - a port keys each batch grant under its own call number
  - a port keys each cross-shard grant under its own call number
  - a keyed call names the oldest call still in flight
  - a port submits through the one call and asks again after what home owes first
  - what home was not told goes first at the port's next call
  - Prepare is appended only while the shard is not already prepared
  - a database that opens for reading is not created again
  - a stream already named in the database is a prepare done
  - an adopt over the wire is keyed by the Place
  - a failover is keyed by the failed epoch
  - a failover fences only the epoch it was asked to fail
  - a registration round fails over only the shards that did not register
  - a split asked again answers the Place already appended
  - a repeat is found in home's own stream, not only in the placement trail
  - a receiver the map holds with no record naming its Place is never split again
  - a shard is given back once: the Place is made only while it owns places
  - a merge adopts once, keyed by the Place
  - a merge waits for the giver to be complete through the Place
  - a merge fences the giver's seat before it reads its tail
  - a tail over U is refused before anything is adopted
  - a merge ends the stream once, only while the map still names it
  - remote topology decides on no clock
  - a remote participant is read at its durable end, above its root's frontier
  - the X2 answer for a remote participant is home's, after home's Mark
  - a remote participant is read through its own database's read seat, not through a call to it
  - a coordinator's reads of a remote participant grant and submit nothing
  - remote participant reads decide on no clock
  - home's endpoint is built once, when the writer opens the front for a shard seated elsewhere
  - home's runtime hands out no endpoint on request
  - a node whose shards run in process builds no shard peer front
  - a node serving home to remote shards builds the one shard peer front
  - the host builds no endpoint of its own
  - a follower certificate is a follower and may not name a shard
  - a member is a shard's writer only where the placement seats this node
  - a member's claim is checked against home's placement
  - a node admits a shard peer only to a home its writer opened, waking a parked one first
  - an unseated member is a follower and never reaches a call that writes, adopts, publishes or grants (SHARD-v2 ix-interface 2)
  - the shard peer front binds no listener of its own
  - the front opens no endpoint on a request: only the writer's wake does
  - the client sends a batch grant with its call key
  - the service hands a batch grant its call key
  - a batch's reports must name the caller's own shard
  - a database of one shard builds no shard runtime, so no endpoint and no listener
  - the shard runtime builds no peer endpoint
  - a cross-shard decision asks X2 through home's Mark and completeness, as for a participant on another machine
  - the installed runtime registers the shard peer protocols on the common listener
- `replica-restore`
  - the live writer restores at the global record's version
  - the live writer folds a global definition at home's version and the transaction's time
  - the live writer's restore record is the section's at the global record's version, applied by restored_shard
  - the live writer restores its durable head through restored_shard
- `reseat-lease-wait`
  - The predecessor TTL is thirty seconds
  - A successor gives predecessor leases the full TTL and skew
  - Retention admission refuses before the end of the wait
  - The reseat wait includes the full TTL, maximum clock-rate drift and scheduling margin
  - The owner trim check consults the reseat wait
  - Retention samples monotonic time through its passive gate
  - A new lease is valid from request send
  - A renewed lease is valid from request send
  - The received grant extends the deadline by its duration from send
  - Home's installed owner waits before dropping covered segments
  - A seated owner enters the retention gate before dropping its log
  - An in-process owner enters the retention gate before dropping its log
  - An owner's scoped compaction waits for predecessor leases
- `reservation-order`
  - home's turn authority redeems a deciding conflict at home's durable journal (SHARD-v2 R40)
  - a remote redemption carries the deciding identity to home, additive on the reserve verb (SHARD-v2 R40)
  - home redeems the identity a remote reserve names, and refuses half of it (SHARD-v2 R40)
  - the assembled publication decision carries its turn to whichever owner or coordinator decides it (SHARD-v2 R40)
  - a resumed home rebuilds its book from the turns its log holds live and issues no sequence at or below the newest durable bound (SHARD-v2 R40, V9′)
  - a resumed home's book is the one its state holds
  - an owner's deferred or lapsed attempt is withdrawn before anything of it is submitted (SHARD-v2 R40)
  - a coordinator orders a turn before any participant's share exists (SHARD-v2 R40)
  - a turn on an owner seated on another node is ordered by what home's book answers, judged by its owner, never refused unsupported (SHARD-v2 R40)
  - a reservation is made once: a repeat after a lost reply would issue a second turn (SHARD-v2 R40)
  - a reservation is never resent: each answered ask issues a turn (SHARD-v2 R40)
  - the tonic service serves home's durable book: reserve, check and end (SHARD-v2 R40)
  - the remote port reserves, checks and ends a turn over the wire (SHARD-v2 R40)
  - a turn check names the attempt and the validated standing it carries, never the decision's rows (SHARD-v2 R40)
  - a follower never reserves, checks or ends a turn: the reservation calls are a shard writer's (SHARD-v2 R40)
  - home's authority reserves on its own clock, floored by home at the keepers' witness, and the requester's deadline only shortens its turn (SHARD-v2 R40)
  - home's authority checks a turn on its own clock (SHARD-v2 R40)
  - home's authority ends a settled attempt's turn in home's durable book (SHARD-v2 R40)
  - the runtime's authority reads no clock: the keepers' witness alone judges a lapse (SHARD-v2 R40)
  - home's authority reads no wall clock (SHARD-v2 R40)
  - the plane supplies the running Home's durable reservation book (SHARD-v2 R40)
  - home receives the exact dedicated ticket, database and principal that its peer encodes
  - a shard runtime's home charges its grants by the database's live policy (SHARD-v2 R40)
  - a shard writer's unrecorded conflict answers its deciding guard to the adapter, which Publish's reserve_on_conflict seals (SHARD-v2 R40)
  - an Xact coordinator's unrecorded conflict answers the decision's own receipt, deciding guard included (SHARD-v2 R40)
  - every replay of a restore, in place or of a shard's global replica, fences the reservation journal (SHARD-v2 R60 §3)
  - an owner's live restore installs the same reservation fence before rebasing (SHARD-v2 R60 §3)
  - home's live Restored fences its book at its own record (SHARD-v2 R60 §3)
  - home's replayed Restored fences its book at its own record (SHARD-v2 R60 §3)
  - a conflict of an incarnation a restore ended is refused reservation-restored at home, judged on the book's fence (SHARD-v2 R60 §3)
  - home's settlement seam refuses a pre-restore or predecessor ticket without admitting it (SHARD-v2 R60 §3)
  - a home that takes over installs the base register's restore fence (SHARD-v2 R60 §3)
  - an uncleared constraint domain is refused before the Xact's grant holds any participant (SHARD-v2 R45)
  - a placed restore passes the durable lease bound to the reservation fence and folds the same marker (SHARD-v2 R60 §3)
- `reserved-holder-protocol`
  - R87 X.19 X1-D a reserved holder acknowledges only by its durable Held, and a barred holder's late Held acknowledges nothing
  - R87 X.19 a reserved holder's terminal waits for its durable Held
  - R87 X.19 X1-S a reserved holder settles unwritten only for a refused or voided transaction it never held
  - R87 X.19 a reserved slot is written only under the seat epoch the take reserved it under
  - R87 X.19 SL′ a refused reserved Held under its holder's epoch is owed again at its own slot, and never once durable
  - R87 X.19 V1-H a Held goes at its hold slot, sealed at its time, only once every lower version of its holder landed
  - R87 X.19 X4″ XT-TIME a terminal goes at its reserved slot, sealed at its time, only once decided and every lower version landed
  - R87 X.19 SL′ a refused reserved Held or terminal under its holder's current epoch keeps its slot outstanding
  - R87 X.19 X1-S a reserved take makes every holder slot outstanding to its holder and timed on the version line
  - R87 X.19 SL′ home's own refused owed batch keeps a reserved slot through refuse_owed
  - R87 X.19 SL′ a holder port's refused or unlanded owed batch keeps a reserved slot through refuse_owed
- `rest-quiesce-bounded`
  - The coordinator bounds the existing Xact wait at X8
- `rest-quiesce-completes-acked-xact`
  - Halt closes client intake while obligation delivery remains enabled
  - Taking back an individual writer still waits for the intake boundary
  - All lanes acknowledge closed intake before any writer is taken back
  - Home tracks phase Q before shutting local client intake
  - The returned writer is marked resting and its new lane resets detection
  - A stalled Xact names an owner that was available for an entire detection interval
  - An idle seated owner retries an interrupted obligation without waiting for a client
- `restorable-floor`
  - an Xact retry opens the original decision frame on the coordinator (SHARD-v2 §4 X3)
  - home's published root records the restorable floor in force on home's own database (SHARD-v2 R1)
  - no shard root records a literal 0 as its history floor
  - a shard database's trim root records the restorable floor in force on that shard's own database (SHARD-v2 R1)
  - no shard database root records a literal 0 as its history floor
- `restore-fork-cut-t-regression`
  - CUT-T fork requires a root covering at least the requested cut
- `restore-scales`
  - a sharded Restored names the predecessor its restore authenticated, as a version of home's line (SHARD-v2 R60 §4, L6)
  - a predecessor other than the authenticated one is refused before the record (SHARD-v2 R60 §4, L6)
  - the restore context carries the authenticated predecessor (SHARD-v2 R60 §4, L6)
  - a sharded restore's predecessor resolves through the restore index to its signed opening, or is the successor's birth mark (SHARD-v2 R60 §4, L6, engine audit A9)
  - a loss successor's signed birth places its first version F′ above its log position, and only its (SHARD-v2 R60 RV2)
  - a rewind of shards cuts at the exact version asked, refusing one without a time or whose time a later batch shares (SHARD-v2 R60 §4, RC6)
  - a repeat of a landed rewind, nothing written above its record, answers the restore it made (SHARD-v2 R60 §4)
  - the critical successor carries only the canonical unfiltered loss birth and inherits below F′
- `restore-settles-holders-before-rest`
  - Keyed settlement includes Home and every independent owner
  - Pausing the grant line leaves lanes running for the keyed round
  - Only keyed settlement allows the restore to halt the lanes
  - Neither restore entry point rests before starting its pause
  - A pause wakes grants waiting on a different condition
- `resumed-home-relearns-slots`
  - R87 X.37.2 a resumed home grants nothing until every owner answered and the round's answers are folded
  - R87 X.37.2 the holder's V9′ answer is its own durable Held, read after its in-flight settlement with the epoch and time its header carries, and the round folds once the last owner answered
  - R87 X.37.2 X.37.5 home's own answer: the Helds of home and of every owner whose stream lies in home's log are relearned from home's data stream at their header time and seat epoch, and the round folds only after it
  - R87 X.37.2 a resumed home gives its own answer as it beacons, before it decides what its log leaves open
  - R87 X.37.2 a Mark acknowledges no holder: a transaction no record decides is acknowledged by its coordinator alone
  - R87 X.37.2 a holder's slots come from its own durable Held, outstanding only under the epoch the Held was written under
  - R87 X.37.2 a holder's Held and its coordinator must agree on its slots
  - R87 X.37.2 a listed holder that listed no Held is released: its slots are holes, it owes nothing, and its coordinator is answered hold-dead
  - R87 X.37.2 XD a Mark-only transaction its answering coordinator does not list and no holder held is discharged never-held
  - R87 X.37.5 a coordinator answers its undecided grants after its in-flight settlement and before it registers
  - R87 X.37.5 an undecided grant is one whose Xact the settled stream does not hold
- `retain-giver-batch-times-before-floor`
  - A post-cutover giver retains its batch times while the checked floor precedes its Place
  - Either retained batch times or P2 block disposal
- `retired-grant-ask-field`
  - GrantAsk reserves both the old name and tag 13
  - GrantAsk tag 13 yields a typed anomaly before Prost decodes the grant
  - the retired grant field has its own diagnostic code and an incorrect-invalid kind
  - both grant RPCs select the checked decoder on the shared unary path
  - a decoded refusal bypasses the handler and uses the reply error field
- `retired-history`
  - a giver is carried only when it owns nothing, a merge retired its database and every Place that took cells from it reached an adopting receiver (fd-cursor 9de1b204a9, SHARD-v2 R61)
  - a shard no reader runs for is left out of a read only when its history is carried
  - a cursor pin refuses where a giver of a later Place has neither a reader nor carried history
  - a fresh read asks a head of each owner that is not a carried giver
  - a pinned cut holds each owner that is not a carried giver
  - a cursor pin is covered through its receivers before the cut is pinned
- `root-chain`
  - only a group closing with a RootPublish after other records is rooted
  - sealing writes the chain into the RootPublish
  - a group whose build fails appends nothing and releases every version, and an appended group's versions leave the outstanding set
  - home's log links the evidence of every frame from the anchor through the covered record, in log order
  - home's root group ends with a Beacon and a RootPublish through the beacon's position, appended under the anchor
  - the anchor moves to the sealed chain at the RootPublish's position
  - home's flush seals its root group under the anchor
  - the shard runtime takes home's anchor from today's flush
  - home appends the group's records, reads the chain through the record before its RootPublish, seals it and appends the RootPublish alone
- `root-of-roots-retirement`
  - a root of roots records what it retires before its RootPublish is appended (SHARD-v2 §2, K11)
  - a root of roots retires against the image and root it superseded (SHARD-v2 §2, K11)
  - a flush remembers the root whose image it keeps, so the next root retires it (SHARD-v2 §2, K11)
- `root-publication-exclusive`
  - H.19 G4 a hold's mask publishes only through the publication its granted instance becomes (§2.10-H.19 G4)
  - H.19 G4 the due replaces a committed Granted{v} before it drives the publication (§2.10-H.19 G4)
- `root-sketches`
  - a shard's flush folds its publications into the head it planned them at
  - a shard's root drops the sketches its catalog with the publications folded needs, before the root is written
  - home's drops are read off its head with the publications folded
  - home's group, appended alone, folds the drop after its publications and before the beacon, and its root names the catalog with the drop folded
  - home's group appends its publications, its SketchesDropped, the Beacon and the RootPublish, in that order
  - a catalog is overtaken when it must drop sketches under the erasures last read
  - home and every placed shard are looked at, as flush_all flushes them
  - a flush reads the ledgers before it flushes and cuts its roots again once overtaken
  - after the roots are written the ledgers are read again, and an overtaken root is cut again, up to DROP_ATTEMPTS times, else root-overtaken
  - flush_all flushes every placed non-Home writer and publishes Home
- `row-settle`
  - a shard's append settles the deadline edits of its frames through the shared deadline writer, which reserves each keeper append's roots over the earlier ones' and settles them in order once acknowledged (SHARD-v2 R12, R16)
  - every frame joins the one ordered append in arrival order, whatever it edits: a frame that edits row deadlines is no group of its own (SHARD-v2 R16)
  - a reservation an earlier seat left on the head is decided before a new one is made (SHARD-v2 R12)
  - a memory log settles the deadline edits of the frames it appends in the same append, in frame order (SHARD-v2 R12)
  - the folded deadline table is read on every shard, since each shard folds the markers of the rows it owns (SHARD-v2 R12)
  - a shard database settles into the deadline sink its owner gave it (SHARD-v2 R12)
  - home's own log settles the deadlines its frames edit (SHARD-v2 R12)
  - the placed append obtains its deadline projection from its installed record facts
- `scan-page-window-proof`
  - R105 the prover opens only the leaves between the completed window boundaries
- `scope-compaction-erase`
  - SJ1 selects the named erase from the owner's uncompacted anchors
  - SJ1 commits the erase that the due and purge receipt named
- `scope-due-reseat`
  - SJ2 the receiver arms its folded scope jobs before Adopted
  - SJ2 scope arming includes owed compactions only at the current owner
  - SJ2 seat recovery advances the due of each closed erase before serving
  - SJ2 the participant arms only after folding its durable share
  - SJ2 the closed row and its ownership are checked in the newly folded head
- `scope-mail-deleted`
  - D4 both retired RPC names remain reserved
  - D4 the five retained protobuf messages contain only reserved numbers and names
  - D4 retired scope mail has no RPC declaration
- `scope-rearm-on-settlement-input`
  - SJ5 a durable receipt read precedes advancing existing due keys
  - SJ5 only a settled receipt reaches current-owner compaction arming
  - SJ5 current owners come from a fresh durable placement after the receipt
- `scope-remote`
  - SJ4 the seated owner folds its durable prefix before running a job
  - SJ4 a seated owner runs the exact job ordered by the due queue
  - SJ4 a seated owner has no scope job poll
  - SJ4 a clear waits on a fresh keeper witness
  - SJ4 a seated owner uses its issuers durable purge receipts
- `scope-root-settlement`
  - SJ6 the clean decision checks the home listed catalog after the owner head
  - SJ6 a current owner head with a closed live anchor is owed
  - SJ6 the owner reroots only while Home lists an older row
- `scoped-cursor-floor`
  - Owner floors include each live cursor copy judged at the owner's keeper bound
  - A seated writer uses its own log witness with its own folded pins
  - A locally running owner uses the witness from its own port
- `scoped-erase`
  - an anchor read goes to the owner of the anchor cell and a marker read to the owner of the writing cell (SHARD-v2 §5.1 K2, K3)
  - a single shard's decision that attaches at another shard's anchor is withdrawn and runs again as an Xact with it (SHARD-v2 §5.1 K3)
  - an erase by unit in a database that scopes its erases is one scoped Xact, never a gating global (SHARD-v2 §5.1 K1)
  - a Place carries the giver's unit scopes with its kept totals before the Adopted (SHARD-v2 §5.1 K13)
  - a Place carries every closure the giver folded with the anchors and markers it moves (SHARD-v2 §5.1 K13)
  - a scoped erase freezes its units' anchors under its plan before it reads its family or asks its grant (SHARD-v2 §5.1 K4)
  - a ScopedGrant is durable before any hold is sent or the grant answered, and a grant it cannot make durable is voided (SHARD-v2 §5.1 K5)
  - a scoped grant holds every owner of the family's places and anchors and checks live placement drains (K5, R87 A20-P)
  - a scoped erase's committed Xact carries exactly its grant's scope (SHARD-v2 §5.1 K5)
  - the acknowledgement waits until every scoped grant through the erase is decided and the mark passed every committed one (SHARD-v2 §5.1 K8, X18)
  - an erase is answered only once the masking mark is at or above its committed predecessors and itself (SHARD-v2 §5.1 K8)
  - a member that scopes its erases resolves a family erase by its derived erase, a write-free scoped Xact (SHARD-v2 §5.1 K12)
  - a new derived erase run checks Home and scoped placement, then uses the write-free scoped work (R87 §2.10-E E5/E9, SHARD-v2 §5.1 K12)
  - a scoped grant's participants are every owner of each family place and each anchor (SHARD-v2 §5.1 K5, X11)
  - a batch's decisions are checked at their append against the fold set there, and a refusal cascades (SHARD-v2 §5.1 K9, K10, X19)
  - the fold set at the append is read again where the grant's mark names a newer own entry, home does not know it, or the chain is forked (SHARD-v2 §5.1 K9)
  - the fold set at the append closes a unit by the committed family mask or by a copy the shard folded (SHARD-v2 §5.1 K9)
  - a refusal at the append withdraws every decision from its version on, moving the speculative generation, and decides the suffix again (SHARD-v2 §5.1 K10)
  - a request decided over a refused one is withdrawn and decided again (SHARD-v2 §5.1 K10)
  - every grant carries home's mark, and the ledger writer's publication raises it (SHARD-v2 §5.1 K9)
  - a freeze is cleared only by its anchor's current owner, only while the unit is open, and only once it stands since before X8 (SHARD-v2 §5.1 K4)
  - a freeze stands for X8, the bound a coordinator waits its participants by, before it is cleared (SHARD-v2 §5.1 K4, X8)
  - a clear names the plan it clears and the bound it is cleared before (SHARD-v2 §5.1 K4)
  - a unit's anchor compacts only once its purge receipt landed (SHARD-v2 §5.1 §2)
  - a job with work left asks again at the instant it comes due on the keeper-witnessed clock (SHARD-v2 §5.1 K4, R56)
  - the first freeze this owner holds passes the bound at its freeze instant plus X8, counting only open anchors it owns (SHARD-v2 §5.1 K4, R56)
  - the lane has no standalone clock driving scoped erase jobs (SHARD-v2 §5.1 R56, R87 X.28 Z2)
  - a scoped erase's acknowledgement waits for K6: the units of each committed erase are discarded from every owner's staged parts (SHARD-v2 §5.1 K6, R56)
  - the K6 discard of a plain scoped erase edits each owner's own staging root, orders it on the owner's stream and then retires the keys no owner's root names (SHARD-v2 §5.1 K6, R37, R56)
  - the K6 removal of a plain scoped erase is prepared per owner over the root it holds and names the closed units, nothing else (SHARD-v2 §5.1 K6, R56)
  - a scoped erase names guard-only owners separately from owners that write or fold (X22, SHARD-v2 §5.1 K5, R71)
  - a scoped erase's read owners are its typed guards' and conditions' places and its claims' footprints (SHARD-v2 §5.1 K5, R71)
  - a claim reaches the owner of each row it names, and every owner where it names a placed table, an index range of one, or no region (SHARD-v2 §5.1 K5, R71)
  - every participant's share of a scoped erase carries the units' closure (SHARD-v2 §5.1 K6, X11)
  - a cross-shard transaction's writes and staged parts are checked at its append, and one decided over a withdrawn write refuses and runs again (SHARD-v2 §5.1 K9, K10)
  - the cross-shard fold set is read after every participant answered, right before the Xact (SHARD-v2 §5.1 K9)
- `scoped-erase-publication`
  - recovery starts with the live mark and the installed grants
  - the lowest grant needs a definite outcome and a committed grant needs every granted report
  - only the reports of granted participants supply exact evidence
  - home writes the granted cut and whole shard inventory before arming purge and observing publication
  - a participant confirms carries only for its database at the granted cut
  - a commit or a report agrees with the full durable scope and its origin
  - the ledger carries the scoped erase's recorded closure and inherited origin
  - scoped publication never arms a family resolution wake (R52, R56 K12)
  - the durable grant supplies units, plan and inherited origin
- `scoped-grant-control-slot`
  - E6 unacknowledged holds exclude unrecorded scoped grants
- `scoped-grant-narrow`
  - E4 Home parks or refreezes a ticket before it takes its framed grant
  - E4 allocation checks the freeze age with the keeper margin
  - E4 deferred outcomes take only the joined plain requests
- `scoped-history-hold-pin`
  - One matching terminal at or above the reserved slot must fold before the pin releases
  - Commit replaces the memory pin only after the requested durable pin exists
  - A provisional cursor hold pins the cut its terminal will retain
  - Only a covered holder can prepare a pin
  - Both preparation and recovery check retained version and time before pinning
- `sealed-changes`
  - the shard runtime certifies Home history only when the placement is held and the root lists no other owner
  - home holds a database's history only when no shard owns a range and no shard's stream lies in its own database
- `seat-candidates`
  - seat candidates come from the node's followed pool membership through the writer's port (SHARD-v2 §7)
  - the node's opener hands its writers the pool's seat candidates (SHARD-v2 §7)
  - a failover round chooses from the port's live nodes and, with none, fails nothing over (SHARD-v2 §7)
  - the successor is the rendezvous first of the candidates for database, shard and new seat epoch, other than the failed node (SHARD-v2 §7)
  - a failover with no live candidate but the failed node refuses before its intent, takeover and fence (SHARD-v2 §7)
- `seated-adopt`
  - a seated start adopts the Place its shard was seated by before it replays the rest and before it hands the writer to its task, so no moved place is served before its Adopted (SHARD-v2 §2, R4)
  - adopt_over has a production caller: the receiving node runs it over the giver's database and head with the node's flush (SHARD-v2 §2, R4)
  - an adoption done is recognised from the shard's own stream, never from what one process folded, so a restart adopts once (SHARD-v2 §2)
  - the giver's head is read as remote peer reads do, through DatabaseHeads over home's followed head (SHARD-v2 §4 X2, R4)
  - a seated writer is handed to its task only after its adoption: no spawn precedes adopt_received in start_seated (SHARD-v2 §2, R4)
  - no adoption path is unpublishable: a node holds a real flush, so no NoFlush stand-in and no adoption-unpublishable code remain (SHARD-v2 R4, ix-guard R28)
  - the Place a shard was seated by is read from durable records, the shard's first epoch, never from a process's fold alone (SHARD-v2 §2, R4)
- `seated-root`
  - home accepts a published shard root only from the seated writer at the current seat epoch, and refuses any other stale (SHARD-v2 R4, V9)
  - a published root is keyed and monotone: only a root newer than the one held is recorded, so a repeat after a lost reply changes nothing (SHARD-v2 R4)
  - a published root is listed only once home's root of roots, durable, lists a root at least as new (SHARD-v2 R4)
  - only the writer of a shard publishes its root over the shard port (SHARD-v2 R4)
  - a follower may not publish a shard root (SHARD-v2 R4)
  - a seated node's flush publishes the flushed root to home through PublishShardRoot at the shard's seat epoch and returns only once home lists it, so the receiver's files are reachable through its own listed root and it is a member of the erase plan (SHARD-v2 R4, R5c; reachability: ObjectRef life edges 252085a0ab; erasure: 0896b8cc5f)
  - a seated start builds its base from its giver's flushed image by reference when no root of its own is listed, from the same durable inputs at every start (SHARD-v1 §9 step 6, SHARD-v2 §2)
  - the seated receiver is built over the base: its durable state is the giver's image under its own catalog id, never a blank catalog while a base exists (SHARD-v2 §2)
  - the base is the giver's listed root, or home's flushed image where home gives, taken over through the one split-receiver base the in-process split builds (SHARD-v1 §9 step 6)
  - a receiver that took a base lists a root of its own before its Adopted, and a start that found the Adopted publishes it at once (SHARD-v2 R4, ix-guard R28)
  - a seated adoption takes its base by reference: no file of the giver is copied (SHARD-v1 §9 step 6)
  - the root published before the Adopted is due for a carry and for an unlisted base (SHARD-v2 R4, ix-guard R28)
  - the receiver's base takes over the giver's files by reference under the receiver's catalog id, with no copy and no listed shard roots (SHARD-v1 §9 step 6; reachability through the receiver's own root, SHARD-v2 R4)
  - the in-process split builds its receiver's base through the same function the seated adoption does (SHARD-v1 §9 step 6)
  - the roots home lists include those published by shards seated elsewhere (SHARD-v2 R4)
  - home's root of roots lists every root a shard seated elsewhere published, and records them listed once it is durable (SHARD-v2 R4)
  - a flush is due while a published root is not listed yet (SHARD-v2 R4)
- `seated-trim`
  - a seated node trims its shard's own log only below a root home's root of roots lists, held with the seat epoch it was published at, and only as that seat (SHARD-v2 R1, R4)
  - the listed root is recorded only by the flush that saw home list it, and is read back only for the seat's own epoch (SHARD-v2 R1, R4)
  - a seated trim takes home's trim floors: a pinned reader, the Stream and the last trim, through the one shared function (SHARD-v2 R1, ix-interface 2)
  - a seated trim drops through the database's trim, which drops every segment through the drop-intent journal (SHARD-v2 R1)
  - a seated trim computes X9 and preserves its log when durable evidence cannot be read (R87 X9)
  - a shard database's trim drops each covered segment through drop_journalled_segment, so the settled extents tile the log and the collection evidence advances (SHARD-v2 R1)
- `section-coverage`
  - a placed table's section coverage is asked of every owner at the pinned basis (SHARD-v2 ix-guard)
  - a home table's section coverage is asked of home
  - a placed table's owners are asked of the one placement function, never spelled inline
  - the owners a coverage read is sent to are counted before it is read
  - an owner that did not answer is never omitted: the read refuses incomplete
  - every owner is counted before the round is used by a decision
  - the owners of a placed table are never computed inline, beside the placement function
  - the SQL declarations at a cut resolve through the one path the typed definitions do (SHARD-v2 ix-cut)
  - no second resolution of the SQL declarations, and none from the head
  - the owners of a placed table are every shard owning a range, home and the deciding shard
- `shard-areas`
  - The SHARD-v2 §9 area split allows multi to use owner and placement, and owner to use placement. The composition root and shared test harness are exempt.
- `shard-arm-observations`
  - owner witness collection uses only the requested guard round (SHARD-v2 R38, R43)
  - the first owner round collects only selection evidence before the judge runs (SHARD-v2 X2, R43)
  - the selected arm opens at the same predecessor before its reads join the decision (SHARD-v2 X2, R43)
- `shard-calibration`
  - a calibration is ordered by the place's owner only, as every router change but a retirement is (SHARD-v2 ix-routers)
  - a calibration is ordered through the router port, under the owner's epoch, seat and planned ledgers
  - an owner calibrates only the places it owns at its epoch
  - an owner plans its calibration over its own head, for its own places only
  - the measurement pins the activation cut it reads
  - the measured calibration is published through the owner's own router port
  - an activation the owner ordered makes its calibration pass due
  - a pass that finds nothing to calibrate clears the flag, and nothing else does
  - an owner never plans over places it does not own
  - an adopted place makes the receiver's calibration pass due: its generations moved with it
  - every shard writer that runs here, home's included, runs its own calibration pass
  - a seated owner calibrates on its own node after each command and each fold of what home forwards
  - a shard owner measures a placed router's calibration on the rows of its own cells (SHARD-v2 R57 §3)
- `shard-capacity`
  - a shard's own-log seat feeds the node's capacity estimator, so the node's published capacity covers the shards it seats (SHARD-v2 R16)
  - a shard's own-log seat counts its physical appends as demand on the logical database placement ranks, never on its own physical database (SHARD-v2 R46)
- `shard-catalogs`
  - a shard's root is written under its own catalog id
  - a shard's root records its last frame's version, or the applied one if newer, and that frame's position
  - a shard's root carries its frontier and through
  - home's group is its records, an optional sketch drop, a beacon and the root, appended with the log to itself
  - home's group is appended exclusively, its root chained
  - home folds its Publish records at the group's versions, as a replay does
  - the root covers the beacon's slot
  - the RootPublish clamps the beacon's version and keeps its physical position (X.33)
  - home's returned entry names the beacon right before its root
  - only home's catalog takes the root of roots
  - a group asks one-slot grants for each record
  - a group's slots are its versions at consecutive positions from the log's next
  - slots pair each version with the next consecutive position
  - a failed build appends nothing and releases its versions
  - append_rooted refuses a RootPublish that does not cover the record right before it
  - a group takes the log only with no group holding it and no begun record in flight
  - the root-of-roots read installs the published page's shard roots and nothing else
  - a publication partition is the common prefix of the captured catalog ranges
  - an owner catalog or a root listing cannot prune history locally
- `shard-completeness`
  - completeness answers from the stream head, or from the sequencer's last and no unwritten grant at or below
  - complete_through waits on every outstanding version at or below
  - a grant's versions are taken and outstanding for their shard
  - a stream's frame passes every lower outstanding version
  - a release removes its versions from the outstanding set
  - a fence drops the old epoch's outstanding versions at or below it
  - home appends only a version outstanding for its shard
  - a reader uses its writer's own head, then the proof-only completeness port (R87 T5)
- `shard-disposal`
  - every segment a shard's trim drops is journalled through the drop-intent path, after a pending drop resumes (SHARD-v2 R1)
  - a retired shard database is ended, then disposed of through the one path every ended database takes, and settled only on its Gone (SHARD-v2 R1)
  - a shard's trim never drops a segment without its journal entry (SHARD-v2 R1)
  - every database a merge retired is driven to its disposal receipt by home's collection, resuming after a crash (SHARD-v2 R1)
- `shard-due-route`
  - a shard's frame settles through a writer that reports under home's database, never under its own (SHARD-v2 R4, R12)
  - a shard's frame names its shard as the hint of the deadlines it arms (SHARD-v2 R4)
  - home's deadline sink names home's database, whose id the pool knows (SHARD-v2 R4)
  - home's writer resolves the owner of the row's cell from its placement at its head, through owner_at (SHARD-v2 R4)
- `shard-dynamic-family-witness`
  - a witness naming a dynamic place family pins every owner of its window (R86)
  - the window's owners are the current owners and every giver and receiver of a Place in it (R86)
  - every membership group joins the family owners before the one witness pin (R86)
  - a live witness judges expiry at the later of the cut's time and the admitted clock (R86)
  - tiling is checked for every membership group in the witness (R86)
- `shard-expiry`
  - a cross-shard decision that answers or errors, a refusal Expired among them, writes no share, so its Xact is a Refuse every participant copies (SHARD-v2 X3)
- `shard-fence`
  - a batch or grant is current only under the placement map's epoch and home's epoch, home's own under the writer epoch
  - a grant whose epochs are not current is refused stale
  - a cross-shard grant whose epochs are not current is refused stale
  - the fence places the shard's ranges under epoch + 1 and drops its outstanding versions at or below the fence
  - admit_batch refuses a batch whose epochs are not current, stale
  - a refused batch answers its refusal and appends nothing of itself
  - a group checks each batch under the placement map its own accepted Place records leave
  - a Place below the shard's current epoch is refused and any other sets it
  - a shard writer is fenced when the map names another epoch for its shard
  - a shard writer re-admits a stale or gate-refused batch only once caught up and not fenced, else fails it for good (REDESIGNED §2.10-H.19 U9: a gate-refused batch, its grant voided, runs again under a fresh grant)
  - a stale refusal is definite
  - at one shard no request passes through the shard runtime
  - a Place that bumps a shard's epoch records the fence at its own version, the version a reader proves the shard complete through (V5')
  - a refusal the log service sends is decided on its kind, never on its code (SHARD-v2 R4; rtdb.error.v1 field 2 is reserved)
- `shard-flush-erasure`
  - the erasures a ledger read hands are held whole with the mark they stand at, and take_unrooted takes the flush's mark
  - a shard's files are frozen masked under the erasures last handed, and their mark is merged into the unrooted mark by its earliest
  - a park resolves its family erases while the shard runtime runs, before it merges the shards
  - a shard flush reads the ledgers afresh before it flushes, and runs what a root runs once the roots are cut
  - after home's root of roots the shards' unrooted mark is merged before cover_unrooted runs, and the punctures follow
  - each puncture is appended on home's stream before it is recorded as logged
  - a shard's rows are frozen over writers at rest, so no resolution lands between its freeze and its fold
  - the shard plane hands the runtime's flushes the erasures and mark, and only where the runtime runs
  - the ordered flush hands its fresh mask to the owners before publishing it to readers
- `shard-fork-child`
  - a catalog-admitted pre-Place fork finds the signed Home anchor at its cut
  - R60 P1 §4: an awake fork composes home's head with every P* owner's listed root at one u = w
- `shard-generation-floor`
  - a scoped erase's participant report carries the exact generations its authenticated copy purged (R80)
  - every committed scoped erase copy reports its evidence to the ledger (R80)
  - a composed birth's generation floors are the maximum of every listing's register (R80)
  - a handoff receiver joins the giver's generation floors before its Adopted (R80)
  - the handoff floor carry is a maximum join of the giver's whole register, keyed by the Place (R80)
  - a merge composition joins the giver's generation floors (R80)
- `shard-holder-reads`
  - a scoped erase's participant with no share of its own keeps a held copy and its entries at their source row's cell (SHARD-v2 R33, R56 K6, R75)
- `shard-home-loss`
  - R60 §1: a home loss cuts at C = min(f_H, f_s of each other lost owner and of each shard lost with home)
  - R60 RC6: the snap never raises the cut
  - R60 H2: every owner with a database of its own that is not lost gets a transient seat
  - R60 P1: P* is the placement at the cut, never the map's own
  - R60 RV2: F′ lies above the ceiling, every surviving stream and the cut, and never wraps
  - R60 H5: every database a Prepare created ends as a retired owner
  - R60 §3: a carried cursor hold in (C, F′) meets the restore marker
- `shard-image`
  - a shard's root records the frontier and position its entry carries
  - a shard's flush publishes its root only when its image is complete, as home's flush does
  - a shard's image is judged against its root's frontier, Busy when incomplete, before its root is written and its writer rebased
  - home's flush judges its image against its clamped frontier, Busy when incomplete, before its root is written (X.33)
- `shard-kept-totals`
  - a shard confirms an erase's totals only once it applied the erase (SHARD-v2 ix-guard, R28)
  - a shard names its own stream database in each confirmation
  - a shard another node runs confirms for itself, and a local owner reports through Sharded (SHARD-v2 ix-guard, R28)
  - every local owner shard's confirmation is collected
  - a handoff reads the giver's carries of the moved places from its head, root and tail alike, never the replayed tail alone (SHARD-v2 ix-guard, R28, V8)
  - the receiver's carries of the moved places become exactly the giver's, so none of its stale copy survives (SHARD-v2 ix-guard, R28, V8)
  - a carry handoff is keyed by the Place and writes nothing before the receiver's Place is durable (SHARD-v2 ix-guard, R28, V8)
  - a repeated carry handoff finds the same counts and changes none (SHARD-v2 ix-guard, R28, V8)
  - carries are made durable by flushing the writer, only when the handoff carried some (SHARD-v2 ix-guard, R28, V8)
  - a split's receiver carries the moved places' kept totals from the giver's head before its Adopted (SHARD-v2 ix-guard, R28, V8)
  - a merge into home publishes the carries it folded before it appends its Adopted (SHARD-v2 ix-guard, R28, V8)
  - a merge driven from home publishes the carries it folded from the followed head before it appends its Adopted (SHARD-v2 ix-guard, R28, V8)
  - a receiver on another node carries from the giver's head it is handed (SHARD-v2 ix-guard, R28, V8)
  - a split's giver hands its head, not its log tail, to the receiver's adoption (SHARD-v2 ix-guard, R28, V8)
  - a split's receiver root, listed in the root of roots, holds the carries before its Adopted is appended (SHARD-v2 ix-guard, R28, V8)
  - a merge into home flushes through the catalog flush before it appends its Adopted (SHARD-v2 ix-guard, R28, V8)
  - a merge driven from home flushes through the catalog flush before it appends its Adopted (SHARD-v2 ix-guard, R28, V8)
  - a split appends Adopted only through the staged path that publishes the carries first, never adopt_own (SHARD-v2 ix-guard, R28, V8)
  - a handoff reads the giver's text partials of the places whose last cell it gives from its head, whole (SHARD-v2 ix-stats, R27, R57 §3.1)
  - a receiver that held no cell of the place takes the giver's text partial, one that did absorbs it under (giver shard, Place version) (SHARD-v2 R27, R57 §3.1)
  - an epoch handoff is keyed by the Place and writes nothing before the receiver's Place is durable (SHARD-v2 ix-stats, R27)
  - a shared place's published history moves with its anchor cell and is set, never added, at the receiver that owns it (SHARD-v2 R57 §3.1)
  - a place moves as one set only where no shard shares it after the handoff; a shared place moves by partials (SHARD-v2 R57 §3.1)
  - a place is shared at a handoff where several shards own it after it, or either side keeps it as partials (SHARD-v2 R57 §3.1)
  - a handoff counts as carrying when it moved a kept count or an epoch set, so the same flush covers both (SHARD-v2 ix-stats, R27)
  - a handoff of some cells of a place never drops the receiver's own text partial of it (SHARD-v2 R57 §3.1)
  - an adoption publishes the receiver's carries and epoch sets before it appends its Adopted, whoever calls it (SHARD-v2 ix-stats, R27)
- `shard-lanes`
  - a lane checks its stop first, at the top of each iteration, between two batches
  - a lane rests by asking its task to stop and awaiting it, which hands back the writer and the queue
  - dispatch never waits: an unbounded send, a request no queue takes answered Moved
  - an unrouted write leaves prior use unknown (F1)
  - each shard's queue is unbounded
  - every request of a batch gets its writer's answer or is routed again
  - rest takes back each lane's writer and queue
  - resume gives each writer's queue to its next lane
  - resume routes again the requests of a shard that runs no writer
  - a reply dropped unanswered is a fault, not a silent success
  - the shard plane's tick resumes the runtime's lanes and answers its flush signal
- `shard-lifecycle-guard`
  - an owner's declared loss is lifted from the guard: it takes the shard runtime's in-place procedure, never the one-log loss successor (SHARD-v2 R60 S4)
  - a composed loss admits placed families in the child catalog (SHARD decision 7, R60 P1 §4)
  - a composed fork records placed families only when it has placed state or inherited admissions (SHARD decisions 5 and 7)
  - a composed birth records the placed inventory in its own schema admissions (SHARD decision 7)
  - the composed loss birth binds the projected head and its admissions in the fork digest (SHARD decision 7)
- `shard-loss`
  - a gating global waits on A20 unless it is a loss record, which decides what A20 waits for (SHARD-v2 R60 R1)
  - a declared loss and its succession gate every shard's grants (SHARD-v2 R60 L1, L2)
  - a declared loss pauses writes at the lowest bound declared (SHARD-v2 R60 L1, L7)
  - a succession undoes by cut and discharges every grant to the lost shard's old epoch (SHARD-v2 R60 L2, V5')
  - a committed Xact naming a declared owner is refused (SHARD-v2 R60 L1)
  - a succession continues only in the declared successor at a cut at or below the bound (SHARD-v2 R60 L2)
  - A20 still applies to gating globals outside loss and the predrained Place and Stream (R87 A20-P, R60 R1)
  - an owner's batch is checked against the declared owners before its append (SHARD-v2 R60 L1)
  - undone by cut takes every undecided transaction above the cut that names the lost shard out of the open set, owing no copy (SHARD-v2 R60 L3)
  - a succession raises the lost shard's epoch, fences it and moves its stream to the successor (SHARD-v2 R60 L2)
- `shard-owner-loss`
  - c_s is the line's head where the issued bound is at or below the durable frontier, else that frontier (SHARD-v2 R60 §1, F1)
  - every lost head is sealed and every successor born before home declares the loss (SHARD-v2 R60 L1)
  - c0 is the lowest bound, snapped below the ties home's ledger holds (SHARD-v2 R60 L1, RC6)
  - The loss checks the snapped bound and joined time before the irreversible Keeper seal
  - every survivor gives its keyed answer before the survivors flush and the cut is chosen (SHARD-v2 R60 L1, M1)
  - the cut is the lowest bound declared, joined by a restore's time, snapped below the ties and the earlier undone intervals, at or above the floor, and fixed before any succession (SHARD-v2 R60 L2, L7, RC5, RC6)
  - a lost owner's writer here is dropped: nothing above its durable root survives (SHARD-v2 R60 L3, L4)
  - a successor's inherited root is re-purged before it is taken over and serves (SHARD-v2 R60 L4, RE5(b))
  - the restore names every lost owner and ends the losses only once it committed (SHARD-v2 R60 L6, S7)
  - home's own loss is the database's, routed to DeclareLost as a misuse, never an owner loss nor an unsupported refusal (SHARD-v2 R60 §2 H1)
  - a held acknowledgement is answered once the cut is fixed: not applied, naming the cut, above it (SHARD-v2 R60 L1)
  - a held version is the owner's keyed answer to the pause (SHARD-v2 R60 M1)
  - every restore of shards writes its causes and the owners it undid beside its Restored (SHARD-v2 R60 S7)
  - an ordered restore publishes the marker only after the restore
  - a restore of shards and an owner's loss publish the restore marker of home's Restored, as one log's restore does (round 54)
  - a lost owner's successor is born before its database's head is sealed lost to it (SHARD-v2 R60 L1)
- `shard-placement`
  - place refuses a version at or below the map's and a lower epoch before it changes anything
  - each range of a Place is skipped for home, refused as Home for another shard or empty, carved out and given to the shard
  - carve keeps the parts of each overlapped range outside the carved one
  - owner reads the range with the greatest start at or below the cell and answers home outside it
  - a map that folded no Place is absent
  - a Place record folds through place, and scopes the database from the first one on (SHARD-v2 §5.1 K1)
  - an image records no placement snapshot of an absent placement map and restores a missing one absent
  - replay folds a Place at its frame's version
  - a database head folds a SHARD-v1 record into its placement register only, leaving its cut
  - a host head omits an absent placement and refuses an explicitly absent snapshot
- `shard-ranked-merge`
  - the shard layer never orders or merges ranked results itself; it hands out sources and the typed engine is the only comparator (SHARD-v2 ix-stats, R34)
  - the shard layer holds no second Total path: a total is the typed engine's partial/combine/finish over SectionSource::owner_sections (SHARD-v2 R35)
- `shard-records`
  - replay folds the stage-2 records Prepare, Stream and Mark into the placement map and no other shard kind
  - the placement register folds legacy placement records and a Lease on Control (R87 §2.10.7)
- `shard-remote-run`
  - a wake with a shard seated on another node opens the front before the runtime serves
  - a split that seats a shard on another node opens the front
  - the front opens only while placement seats a shard on another node, and once
  - the runtime takes the node's front and seat journal from the plane its writer started it with
  - the writer's runtime closes the front it opened when it parks or drops
  - a front is never opened lazily or without a writer: the lease is the one opener
  - ShardFront::open has a caller: the writer's ShardServing hook
  - a parked home is woken through the node's wake path on the first dial
  - the opener's writers open and close the node's shard front
  - the front's wake path is the node's agent
  - only failed placement reconciliations retry on a timer
  - a seated node starts its shard's writer through the one start
  - one pass reads placement and then reconciles what runs to it
  - a nudge is only a hint: it enters the roll and wakes the loop
  - a journal hint discovers a database only after placement corroborates it
  - the placement wake is armed before the observed head is read
  - the reconciler wakes on changes in hints and placement
  - the cell starts no shard writer of its own: only the writer's start_seated does
  - the desk placement port commits only after its exact seat hint is durable
  - the receiving seat checks the anchor owner node and epoch before admitting
  - the edge redirects from an explicit Moved using its placement
  - a node that serves remote shards runs the one reconciler of its seated shards
  - a node whose shards run in process follows and reconciles none
  - a shard writer re-resolves the node that writes its database at every dial and wakes none
  - a remote split records the seat intent before its Place and stops if the append fails
  - a remote failover records the successor's seat intent under the next epoch before the takeover and fence
  - a split to another node goes through the seat journal when the node has one
  - the node's writers record remote seat intents in the pool's private journal
  - a node forwarded a request by hint answers Moved with placement unless placement and its running writer both hold the hinted seat
  - the seat journal records the exact intent through the pool's route journal
  - the forwarded operation must pass seated admission before obtaining its writer
  - a stale forwarded write seat leaves prior use unknown (F1)
  - request-aware ingress uses the seat router and the authenticated dial
  - a final moved reply leaves prior use unknown for seated writes (F1)
- `shard-restore-in-place`
  - while home is Restoring no grant is given, home's own included (SHARD-v2 R60 A1, L1)
  - while home is Restoring no cross-shard transaction is granted (SHARD-v2 R60 A1, L1)
  - an owner's batch is checked against the acknowledgement hold before its append (SHARD-v2 R60 L1, A1)
  - only a client's frame above the held cut is held: a copy owed on the owner's behalf and a shard record are decided by the cut (SHARD-v2 R60 L1)
  - a further pause only lowers the held cut (SHARD-v2 R60 L7)
  - an owner is settled once it holds no version granted and unsettled, and one unsettled past its patience is named unreachable (SHARD-v2 R60 M1, M2)
  - a restore of shards pauses, and leaves the pause whatever it answered (SHARD-v2 R60 A1)
  - every owner settles, every owner's rows go into files and the root of roots is published before the cut is chosen and the record begun (SHARD-v2 R60 M1, A2)
  - the cut of a restore to a time is the lowest, over the owners whose head is later than the time, of their last version at it (SHARD-v2 R60 §1, RC6)
  - every owner's held answers before the record retire (SHARD-v2 R60 §3, R42)
  - the restore admits only a placement whose destinations adopted their slots (SHARD-v2 R60 §3, P1 §4)
  - home answers only after all owners applied the ROW restore (SHARD-v2 R60 §3, S2)
  - a writer that wrote above the cut with a live row is refused before the restore's record is begun (SHARD-v2 R60 A2)
  - a shard applies a restore only with no live row above the cut (SHARD-v2 R60 A2)
  - each owner reconciles ordinary ROW deadlines before its restored head is applied (SHARD-v2 R60 §3, S2)
  - the preserved placement decides each restored slot's custody (SHARD-v2 R60 §3, P1 §4)
  - an owner folds the ordinary ROW state at the cut for its own cells (SHARD-v2 R60 §3, S2)
  - a ROW slot absent at C is removed and both indexes publish with the marker (SHARD-v2 R60 §3, S2)
  - replaying a ROW restore leaves the marked roots in place and can still arm their timers (SHARD-v2 R60 §3, S2)
  - home resumes an interrupted ROW rewind before it starts the owners (SHARD-v2 R60 §3, A1)
  - reaction recarry leaves reconciled ordinary ROW slots alone (SHARD-v2 R60 §3, R73)
- `shard-routers`
  - only an owner of a cell of the place, at its own epoch, orders its router change (SHARD-v2 ix-routers I3, R57 §3)
  - a retirement of a held copy is the one router change a shard that is not the owner orders (SHARD-v2 ix-routers I3)
  - the owner is judged before the grant is asked (SHARD-v2 ix-routers I3)
  - a change planned before a newer erase ledger entry is refused and planned again (SHARD-v2 ix-routers I3)
  - a change is decided under the grant of this shard's epoch and seat (SHARD-v2 ix-routers I3)
  - a shard retires the copy it holds in its own stream, planned against the ledgers it read (SHARD-v2 ix-routers I3)
  - a shard that holds no copy reports only after it applied the erase (SHARD-v2 ix-routers I3)
  - a shard reports its own witness under the database its stream lives in (SHARD-v2 ix-routers I3)
  - a tail a receiver adopts keeps a router generation where its logical place lies (SHARD-v2 ix-routers I3)
  - a copied tail folds a router generation by its logical place (SHARD-v2 ix-routers I3)
  - a router change goes to every shard that owns a cell of its place at home's placement map (SHARD-v2 ix-routers I3, R57 §3)
  - a router change locates its place as the shard writers locate typed places (SHARD-v2 ix-routers I3)
  - every shard that owns a range, and home, retires the copy it holds (SHARD-v2 ix-routers I3)
  - each shard retires in its own stream (SHARD-v2 ix-routers I3)
  - a database's witness is the version its last shard retired the model at (SHARD-v2 ix-routers I3)
  - a member no shard runs on any more is witnessed at home's version (SHARD-v2 ix-routers I3)
  - a shard another node runs is neither retired from here nor witnessed for (SHARD-v2 ix-routers I3)
  - a change of a place several shards own, but a retirement, is not ordered owner by owner (SHARD-v2 R57 §3)
  - only the coordinator's lane rests, so the other owners acknowledge the Xact's hold (SHARD-v2 R57 §3, §4 X1)
  - the current remote seat runs the exact claimed after-erase job (SHARD-v2 ix-routers I3)
  - a ranked read routes each place to every shard that owned a cell of it at the read's cut (SHARD-v2 ix-routers I4, R57 §3)
  - a ranked read pins every owning shard under one cut (SHARD-v2 ix-routers I4)
  - the ranked read holds its cut until it is dropped (SHARD-v2 ix-routers I4)
  - both phases count the row versions the reader admitted (SHARD-v2 ix-routers I4)
  - the shard plane orders a router change through the shard that owns the place (SHARD-v2 ix-routers I3)
  - a router change of a place several shards own is one Xact over every owner of the place (SHARD-v2 R57 §3)
  - the owners of a router Xact are every shard owning a cell of the place, the coordinator included, and a retirement or a calibration is the owner's own (SHARD-v2 R57 §3)
  - a router Xact is admitted through the router port's own fences (SHARD-v2 ix-routers I3)
  - a router Xact's decision reads this shard's own copy of the router tables
  - an owner that folds a router change as an Xact's copy makes its calibration pass due (SHARD-v2 R57 §3)
  - a router Xact is admitted by the router port and decided as a router change, split into every owner's copy (SHARD-v2 R57 §3)
  - a router Xact's decision is split into a share per owner of the place
- `shard-runtime`
  - a request answered Moved is routed again at most REROUTES times
  - only a Moved answer under the bound is routed again; every other answer is the reply
  - a moved request is routed again only once the writer caught up on the placement map
  - routing sends a home-only operation to home and every other to its anchor's owner by home's committed map
  - dispatch routes by that owner
  - a writer answers Moved before applying a request its own map gives another shard by its anchor's first cell, or a home-only one off home
  - a split's receiver opens from the giver's root at its frontier
  - the receiver's base is the giver's head taken before the Place
  - the receiver is under its own catalog id and the moved places
  - the receiver adopts the giver's tail from the frontier
  - the receiver flushes, the giver flushes again, and home publishes the root of roots
  - a park merges each shard that writes its own database, and checks the database parks as one shard
  - a park's givers are every shard that writes its own database
  - a database of one shard builds no runtime
- `shard-seat`
  - a Place's seat is recorded by the fold of the Place, in the same record as its ranges and epoch
  - a seat names a node and a placed shard other than home
  - only a non-Home receiver below the recorded width can set the Prepare capacity
  - a split seats the receiver's writer in the Place that gives it its ranges
  - a failover seats the successor's node in the Place that bumps the epoch
  - a seated Place is the one record that carries the seat
  - seating an unseated shard moves nothing: its own places and epoch with the seat, once
  - the seating Place carries the node
  - a split that runs here seats its receiver on this node in its Place
  - a split to another node is home's side of the receiver's birth, then the seating Place
  - a node starts exactly the shards placement seats on it: a wake skips the ones seated elsewhere
  - an unseated shard starts on no production node, only in process where no node is named
  - a wake seats every unseated shard on its own node before it starts any
  - a merge of a shard seated on another node is driven from home, not folded in process
  - a merge driven from home runs the one remote merge over home's log and writer
  - start_shards_with sets the count and calls the one start_shards
- `shard-slots-move`
  - a split's receiver carries the moved places' deadline slots into its own database before its Adopted (SHARD-v2 R12, SHARD-v1 V8)
  - a merge into home carries the giver's deadline slots before home's Adopted (SHARD-v2 R12, V8)
  - a receiver's port holds the moved slots in the database it appends to (SHARD-v2 R12, V8)
  - a merge driven from home carries the giver's slots, read from its taken-over database, before home's Adopted (SHARD-v2 R12, V8)
  - home's port holds the slots of a merge in home's own database (SHARD-v2 R12, V8)
  - a handoff reads the giver's slots of the moved places and gives them to the receiver's port (SHARD-v2 R12, V8)
  - a receiver publishes the carried slots by one head CAS over the roots it holds, once per Place (SHARD-v2 R12, V8)
- `shard-sweep`
  - an owner nominates only rows whose cell it owns at its cut (SHARD-v2 R11, R57, R69)
  - an owner judges a nominated row by the owner of its row's cell at its placement (SHARD-v2 R57 §1, R69)
  - an owner nominates one time page of its own index through the keepers' witnessed lower bound (SHARD-v2 R69, §6)
  - a page is decided as an ordinary write at the grant the shard takes, never at a clock (SHARD-v2 R11, §6)
  - a page is anchored at the place of its entries, so the shard that owns it runs it (SHARD-v2 R11)
  - a page that only validates retires exactly its nominations (SHARD-v2 R69)
  - an owner arms its timer at its own index's minimum after each page (SHARD-v2 R69)
  - an owner's timer only lowers when an append or a publication arms an earlier deadline (SHARD-v2 R69)
  - an owner's decision carries the delta its staging derived at the decision's own version (SHARD-v2 R69)
  - what an owner folds is published by one head CAS, and a failed publication is kept ahead of later edits (SHARD-v2 R69)
  - an adapter submission is home's alone unless it is an expiry sweep or a typed submission anchored at its owner's place (SHARD-v2 R11)
  - a decided frame carries its owner's staged automatic-expiry delta to the owner's own append (SHARD-v2 R69)
  - an owner publishes what it folded before it decides above it (SHARD-v2 R69)
  - a copy an owner folds from a grant notes its staged delta and publishes it before the grant's decisions (SHARD-v2 R69)
  - a global record's drop ends the dropped tables' automatic expiries on every owner other than home (SHARD-v2 R69)
  - an owner's timer arms at the earliest deadline its durable append armed (SHARD-v2 R69)
  - a coordinator's own Xact share, folded after its append, publishes its delta as a copy does (SHARD-v2 R69)
  - an owner's append stages its frame's automatic-expiry delta under that append's reservation (SHARD-v2 R69)
  - an own-log append carries each frame's automatic-expiry delta to its log (SHARD-v2 R69)
  - a handoff carries the moved cells' automatic expiries in its slot snapshot, and the giver releases them once the receiver holds them (SHARD-v2 R69, R57 §1)
  - each owner's lane runs its own sweep when its own next expiry is due (SHARD-v2 R11, R69)
- `shard-tenure-fences`
  - tenure fence mutations cannot be decided in an Xact (R84 Section 3.1)
  - live owner folds the global fence edits at home's version (R84 F3)
  - the live writer consumes shipped globals before deciding at a grant (SHARD-v2 Section 5, R84 F3)
  - tenure fence mutations route only to home (R84 Section 3.1)
  - live owner folds the enrollment control at home's version (R84 Appendix F G1)
  - the lineage approval travels on the frame to home (R84 Appendix F S1)
  - owner replay folds the global fence edits at home's version (R84 F3)
  - replay folds enrollment even when row effects at the version are undone (R84 RC7 and Appendix F)
  - a rooted or re-adopted succession takes the head join after replay (R84 RC7)
  - succession joins both fence heads and clears confirmations (R84 RC7, F2)
  - a composed birth joins its listings' fence heads (R84 RC7)
  - D′ collects surviving head registers outside the row cut (R84 RC7)
  - D′ joins the surviving head registers independently of the row cut (R84 RC7)
  - home runs the fence read check in the append's ordered admission (R84 Appendix F S1)
  - draining home invalidates old reads and clears enrollment on its grants (R84 Appendix F S1, G1)
  - home admits the queued fence enrollment under the drain and incarnation then in force (R84 Appendix F S1)
  - home enables enrollment only after the ordered global lands and the token still matches (R84 Appendix F L2, G1)
  - the home opener does no cell I/O for an untagged database (R84 L2b)
  - same-store tags need no directory put and stale-lineage tags are omitted (R84 Appendix F L2b, T1)
  - a namespace drain invalidates enrollment before waiting for the issued append group (R84 Appendix F G1, S1)
  - home refuses a lineage mutation with a stale read counter at append (R84 Appendix F S1)
  - the grant envelope checks enrollment below the decision against the owner fold (R84 Appendix F G1)
  - the owner binds the ordered fence judge to the grant and owner fold (R84 Appendix F G1)
  - the owner carries unavailable enrollment to the receipt-first judge (R84 Appendix F L2)
  - the owner peer wire round-trips the enrollment version (R84 Appendix F G1)
  - home carries enrollment on both kinds of grant (R84 Appendix F G1)
- `shard-text-epochs`
  - a place's statistics are read from the owner the cut routed it to, at the cut's version (SHARD-v2 ix-stats, R36)
  - an owner's partitions are admitted and summed by the one function a single database's read uses (SHARD-v2 ix-stats, R36)
  - one partition budget spans every owner of the read (SHARD-v2 ix-stats, R36)
  - each place charges the epochs it admitted to the read's budget (SHARD-v2 ix-stats, R36)
  - a pinned read judges expiry and visibility at the cut's system time, never an owner head's (SHARD-v2 ix-stats, R36)
  - a sealed witness records each owner part's label-epoch observation (SHARD-v2 ix-guard, R26; R36)
  - no owner head's own time reaches a pinned read's statistics (SHARD-v2 ix-stats, R36)
  - the shard layer never reads a label or sums epochs itself (SHARD-v2 ix-stats, R36)
- `shard-turn-occupancy`
  - an owner judges home's book with the certified predecessor occupancy of its census probes (R81)
  - a port that reaches no book this way orders without occupancy evidence (R81)
  - occupancy is read at the ordered predecessor of the decision (R81)
  - occupancy is read at every owner of a placed table, each under the committed family mask (R81)
  - a probe is occupied only by a retained posting at its generation, merged across owners by cell custody (R81)
- `shard-unreachable`
  - no gating global begins while an undecided Xact names an owner past X8 (SHARD-v2 R60 M2)
  - an armed gating global waiting on an owner past X8 is withdrawn (SHARD-v2 R60 M2)
  - a withdrawn global still holds its record, so its drop releases its version as a hole and disarms it (SHARD-v2 R60 M2)
  - only a loss record is exempt from the unreachable-owner refusal, which reads every undecided Xact (SHARD-v2 R60 M2)
  - an undecided Xact names an owner as its coordinator or a participant (SHARD-v2 R60 M2)
  - an owner waited on past X8 is marked unreachable (SHARD-v2 R60 M2)
- `sharded-serving`
  - a read or feed covers every owner shard of the ranges it touches
- `share-kind-strict`
  - R87 X.37.1 the encoder writes exactly one kind on every share, and checks the role table as every decoder does
  - R87 X.37.1 every decoder outside the cutover scan refuses an absent kind as format-unsupported (xact-share-kind-absent)
  - R87 X.37.1 a kind with no known role is format-unsupported (xact-share-kind-unknown), never read as a guard
  - R87 X.37.1 a share that breaks its role is LOG_CORRUPTED
  - R87 X.37.1 a record without exactly one Coordinator share naming its coordinator, or naming a participant twice, is LOG_CORRUPTED
  - R87 X.37.1 only the cutover scan reads an absent kind, as KindAbsent
  - R87 X.37.1 ADM m2 Home admits a share only under its role in the take, a holder's at exactly its reserved slots
  - R87 X.37.1 a holder's share of any content class, metadata-only or empty included, still owes its terminal
  - R87 X.37.1 the coordinator writes each participant's share under its role, a holder's at the slots the grant reply carries
- `slice-handoff`
  - a handoff moves a row, its deadline slot and its index entries by the cell of the base row, never by file prefix (SHARD-v2 R57 §7, §1)
  - a place-scoped aggregate moves only with the whole place, never with a slice of it (the giver keeps its partial, R57 §3)
  - the whole-place refusal is gone: a range inside a place is a handoff (SHARD-v2 R57 §7)
  - no adopt or split refuses a range because it begins or ends inside a place (SHARD-v2 R57 §7)
  - the adopted tail is kept per row by its cell, the cells moved to the receiver and those it owned already (SHARD-v2 R57 §7 step 3)
  - every transaction of the tail folds restricted by that rule
  - a claim over a placed table reads every owner of a split place: its owners are the claim's participants (SHARD-v2 R57 §5)
  - the write commits as an Xact over the owners the claims reach, so two guarded writes in different slices are ordered by their holds
  - the writer asks its claims' owners before it routes
- `snapshot-under-attempt`
  - E3 the grant carries the attempt of the freeze used to read the family
  - E6 a stale allocation can reuse the standing attempt under a current turn
  - E4 Refreeze invalidates the previously retained snapshot
  - E5 a parked turn invalidates the previously retained snapshot
- `span-admission`
  - a background turn takes a home reservation before the owner queue (R79 S4)
  - every cross attempt, including a scoped erase, extends SPAN participants before asking for a grant (R79 S4, SHARD-v2 §5.1 K5)
  - scoped SPAN includes every custody owner before both the erase turn and the framed grant (R79 S4, SHARD-v2 §5.1 K5)
  - both framed grant paths carry the admitted SPAN turn (R79 S4)
  - Home admits at most one outstanding turn for each principal (R87 X.13)
  - the durable decision releases its turn (R79 S4)
  - home checks the reserved turn and all active owners before assigning a span version (R79 S4)
- `span-guard-no-global-cap`
  - Distinct principals share no semaphore or global availability check
  - A second request from the same principal is refused before a ticket is assigned
  - Whole-table coverage includes current holders and guards after registration
- `split-arms-before-rest`
  - E14 a local split asks and waits for its Place arm before resting
  - E14 a split to another node asks and waits for its Place arm before resting
  - E14 a local merge asks and waits for its Place arm before resting
  - E14 the writer returns the FIFO request to the caller before it waits
  - E14 a split continuation carries the granted Place arm back to the writer
  - E14 a local merge continuation carries the granted Place arm back to the writer
  - E14 Home admits the FIFO head only after checking earlier erase tickets
- `split-handoff`
  - a shard routes only the work whose anchor's first cell the placement map gives it
  - a split's giver applies the Place before it decides again
  - a shard ends only once it owns no place
  - a tail holding a transaction at or below the head is refused before anything is applied
  - each adopted transaction is restricted to the moved cells and those the receiver owned
  - Adopted is appended once per Place
  - an adopted row is kept at a cell inside a moved range or one the receiver owns
  - Adopted has no row share and is structural
  - a receiver adopts once, and only once the giver is complete through the Place
  - a receiver adopts only a giver complete through the Place, in process or over the wire
  - the receiver takes the giver's frames in (frontier, Place] with home's global records and copies them
  - a merge takes the tail only once the giver is complete through the Place
- `sql-pinned-capture`
  - a follower dials home as a follower, naming no shard, through the peer front (SHARD-v2 ix-interface 2)
  - a seated follower's handle attaches its port to home once placement places a shard, without reopening it (SHARD-v2 ix-interface 2)
  - a node's pool reads are given their route to home (SHARD-v2 ix-interface 2)
  - a node's seated followers are given their route to home (SHARD-v2 ix-interface 2)
  - a captured cell range comes from the same historical map as point ownership
- `sql-stage-shares`
  - refused cross transactions without a terminal typed receipt return without appending
  - index stage metadata goes to every owner
- `stage-leases`
  - a lease-bearing part lands, or its lease renews, only at an append granted before the cutoff computed over its custodian's own root, before the part is consumed (SHARD-v2 R37, R71)
  - the cutoff reaches the owner's append whether its writer runs here or on its seat, and the seat is posted it with the edit (SHARD-v2 R37, R71)
  - a leased Stage first discards the parts whose lease lapsed, so a lease never holds stock past its deadline (SHARD-v2 R71)
  - a lease lapses on the keepers' witnessed lower bound read through home's log, never on a wall clock (SHARD-v2 R71)
  - a lapsed part is discarded by an edit of its owner's own root, ordered on its stream, and the keys no owner's root names then retire (SHARD-v2 R37, R71)
  - each owner discards the parts its root holds whose lease the keepers' witness has reached (SHARD-v2 R71)
  - an owner's append of a lease-bearing edit asks home for a grant strictly before its cutoff, so the keepers' witnessed time at the grant judges the lease (SHARD-v2 R37, R71)
  - a grant that sat at or past the cutoff appends an empty frame: its version is filled and nothing the edit carries lands (SHARD-v2 R71)
  - an edit whose append sat past its cutoff is refused STAGE_LEASE_LAPSED and folded nowhere (SHARD-v2 R71)
  - a staging edit's cutoff reaches its owner's grant (SHARD-v2 R37, R71)
  - the cutoff names the delivery and travels with it to the seat (SHARD-v2 R37, R71)
  - a staging edit's cutoff crosses the wire to the seat (SHARD-v2 R71, additive rtdb.shard.v1.StagingEdit.lease_cutoff_micros)
  - a staging edit's cutoff is read back from the wire as the seat's bound (SHARD-v2 R71)
- `staged-handoff`
  - the staged-part carry is keyed by the Place: once adopted it does nothing (SHARD-v2 R57 §7)
  - every adoption carries the moved staged parts before the receiver's Adopted (SHARD-v2 R37, R57 §7 step 3)
  - a split receiver starts with none of its giver's staged parts: they reach it by the handoff of their cells (SHARD-v2 R37, R57 §7)
  - the giver retires the moved staged parts after the receiver's Adopted is durable and before its own flush (SHARD-v2 R57 §7 step 7)
- `staged-remote`
  - a seat pulls and acknowledges staging edits only under the epoch home's placement seats it at, and any other seat is refused stale (SHARD-v2 R37, V9)
  - an edit posted twice is pending once: its delivery is named by the digest of its entry (SHARD-v2 R37)
  - a seat's acknowledgement settles only the edits it names, and an id already settled is settled again (SHARD-v2 R37)
  - a verb that waits for its seat is released only when no pending edit carries its id, and refuses busy after the wait (SHARD-v2 R37)
  - a posted edit wakes the seats that pull it (SHARD-v2 R4, R37)
  - a seat acknowledges a staging edit only after it appended it to its own stream, and an edit that no longer applies is settled without an append (SHARD-v2 R37)
  - a seat acknowledges what it settled before it reports a failure, so a delivery that landed is never owed twice (SHARD-v2 R37)
  - a seat pulls what home owes it on start and at every wake, and asks again after a failed delivery (SHARD-v2 R37)
  - an edit for an owner seated on another node is posted to its seat, never appended from here, and the verb waits for the seat (SHARD-v2 R37, R4)
  - a verb answers only once the owner's durable head holds the edit's result: a seat settles an edit that no longer applied too (SHARD-v2 R37)
  - an edit is built over an owner's head only once its seat appended every edit home posted it (SHARD-v2 R37)
  - an Abandon's pages are published before any owner's release is ordered or posted (SHARD-v2 R37)
  - an owner that runs neither here nor on its seat is refused retryably, never skipped (SHARD-v2 R37)
  - a staging reply follows the owner's StagingDone: a Stage answers its manifest only after its edit is appended and acknowledged by its owner (SHARD-v2 R37)
  - a staging reply follows the owner's StagingDone: an Abandon answers its release only after every edit is appended and acknowledged by its owner (SHARD-v2 R37)
  - only the writer of a shard pulls the staging edits home owes it (SHARD-v2 R37, R4)
  - only the writer of a shard acknowledges the staging edits home owes it (SHARD-v2 R37, R4)
  - a follower may neither pull nor acknowledge staging edits (SHARD-v2 R37, R4)
- `staged-sharded`
  - a publication across owners holds every owner that settles a part as a participant (SHARD-v2 R37, R57 §7)
  - every owner's settlement is judged at its own v - 1 before any share exists, and a refusal refuses the whole decision (SHARD-v2 R37, R56 K9)
  - each owner's share installs that owner's own settlement and no other's (SHARD-v2 R37)
  - an owner that settles has a share though it writes no row (SHARD-v2 R37)
  - a settlement installs only over the staging root it was prepared over (SHARD-v2 R37)
  - an install refuses a part whose unit an erase closed since it was staged (SHARD-v2 R56 K9, K10)
  - an install compares a part's closing copies with its persisted decision fold set (SHARD-v2 R56 K9, K10)
  - a Publish's scoped erase names the units of both arms (SHARD-v2 R56 §5.1)
  - a part is staged at the owner of its span's first cell (SHARD-v2 R37, R57 §7)
  - a Stage of an abandoned publication is refused at every owner while one retains its receipt (SHARD-v2 R37)
  - a part a split left whole at two owners is fixed until it settles (SHARD-v2 R37, R57 §7)
  - a staged edit's pages are published before the edit is ordered (SHARD-v2 R37)
  - a Publish that erases by unit is refused before any owner is held until its database scopes its erases (SHARD-v2 R56 §5.1, §6)
  - a Publish that erases by unit is always the coordinator's scoped Xact, never settled at home's view alone (SHARD-v2 R56 K1, K5, K6)
  - a protected part's units attach at their anchors before it lands, and its fold set is captured at its custodian after (SHARD-v2 R56 K3, K9, X12)
  - a protected part is refused where its custodian holds a closure of one of its units (SHARD-v2 R56 K2, K9)
  - a protected part registers every cell its rows write and the cell it is staged at (SHARD-v2 R56 K3, X12)
  - staged payload keys retire against every owner's staging root (R37, SHARD-v2 R37, R57 §7)
  - a replacement, an abandonment and a Publish across owners retire the keys no owner's root names (R37, SHARD-v2 R37)
  - a Stage's attach holds the owner of every cell it marks (SHARD-v2 R56 K3, R37)
  - a scoped Publish holds every owner that settles a part or a discard (SHARD-v2 R56 K5, K6, R37)
  - a scoped erase's participant with no share of its own settles no staged part (SHARD-v2 R56 K6, R37)
  - a Stage's attach runs at its custodian's lane while every lane runs (SHARD-v2 R56 K3, R37)
  - a shard's staging edit installs only over the root it was built over (SHARD-v2 R37)
  - a replay folds the staging edits of the shard's own stream (SHARD-v2 R37)
- `stream-merge`
  - a stream is complete through its last frame or its newest fence
  - the frontier is the least completeness of the streams, never below after
  - a stream out of version order is refused
  - only frames above after and at or below the frontier are delivered, sorted by version
  - two streams at one version are refused
  - only a Place that raises a shard's held epoch fences it
  - the follower reads every Place of home's stream for the fences and gives each stream its own
  - a feed takes each committed transaction's writes once, every participant's from the coordinator's Xact and never from a copy
  - a merge over some streams delivers only the frames of the streams it selects (SHARD-v2 R58)
  - a feed over the places of some owners reads only those owners' own logs, home's always (SHARD-v2 R58)
- `stream-order`
  - each appended frame becomes its stream's last version
  - a group lands in version order
  - V1-H defers a Home frame above any lower outstanding version outside its group
  - a sign with no offset and a zero magnitude are refused
  - a nonzero offset sets OFFSET, a negative one NEGATIVE, over its unsigned magnitude
  - a magnitude no i64 of its sign holds is refused
  - a frame is admitted only above the last version appended for its own stream
- `strict-scan-producer`
  - R105 the shard runtime certifies a strict scan page over exactly its completed window
- `successor-repins-hold`
  - The successor re-pins the time and cut from its own installed Held before returning the token
  - The recovered pin needs exactly one matching HistoryPin on a committed terminal
  - The installed Held contributes its own specification
- `suspension`
  - a granted shard erasure passes a suspended scope only under erase rights
- `terminal-at-slot-after-same-epoch-takeover`
  - The placed Held requires the encoded terminal time even when zero
  - A reopened same-epoch holder uses the recovered terminal before asking for a successor slot
  - The original terminal matches the durable slot and time
- `text-partials`
  - only the owner of the place's anchor cell at the cut advances its published history (SHARD-v2 R57 §3.1)
  - a publication is sampled at the one pinned cut it summed (SHARD-v2 R57 §3.1)
  - the history advances only from the complete owner sum (SHARD-v2 R57 §3.1)
  - every owner at the cut must be pinned there, or the sum is refused retryably (SHARD-v2 R57 §3.1, V5')
  - the owners' answers tile the place before they are summed (SHARD-v2 R57 §4)
  - no per-owner recount at the sample: each owner's partial is the one its pinned head holds (SHARD-v2 R57 §3.1)
  - the anchor appends its sample to its own stream and folds it at the version it landed at (SHARD-v2 R57 §3.1)
  - the owners' signed corrections reach the anchor with the sum, read from every owner's pinned head (SHARD-v2 R57 §3.1, R51)
  - an owner's owed corrections are read from its pinned head, one per (decision, owner) (SHARD-v2 R57 §3.1, R51)
  - a sample is due only where it applies an owed correction or its sum drifted from the history's live counts (SHARD-v2 R57 §3.1)
  - no per-owner recount of owed corrections at the sample: they are the owners' own records (SHARD-v2 R57 §3.1, R51)
  - the corrections owed and settled at the places a handoff touches move with it, joined to the receiver's (SHARD-v2 R57 §3.1, R51)
  - a giver releases its history copy only for the anchor cells the adopted handoff moved from it (SHARD-v2 R57 §3.1, R51)
  - a giver releases its history copy when the receiver's adoption of its anchor cell folds (SHARD-v2 R57 §3.1, R51)
  - the anchor's tick walks only the places whose anchor cell this shard owns and holds a history of (SHARD-v2 R57 §3.1)
  - the anchors sample on the tick after every serial commit, over writers at rest, as an unsplit place advances at its own commit (SHARD-v2 R57 §3.1)
  - a tick samples a place only over the pinned complete cut of its owners, and leaves it to the next tick where they are not complete (SHARD-v2 R57 §3.1, V5')
  - a tick appends a sample only where it is due, so an idle place appends nothing (SHARD-v2 R57 §3.1)
  - a tick never samples at or below the version the history stands at (SHARD-v2 R57 §3.1)
  - a place born split has no history: its first sample is due once the owners' partials sum to anything (SHARD-v2 R57 §3.1)
  - an owner folds an inherited mask through the text sources it holds, then its census, once (SHARD-v2 R57 §3.1, R51)
  - the sharded mask's record holds the subjects the owners retire (SHARD-v2 R57 §3.1, R51)
  - a place born split is found by its owners' partials and started by the shard that owns its anchor cell (SHARD-v2 R57 §3.1)
  - a database none of whose places is shared holds no partial and no history, and its tick appends nothing (SHARD-v2 R57 §3.1)
  - a shared place's anchor is the owner of its anchor cell at the placement (SHARD-v2 R57 §3.1)
  - a shard folds an inherited mask's text subjects live through the one owner path (SHARD-v2 R57 §3.1, R51)
  - an exact replay folds an inherited mask's text subjects as the live fold does (SHARD-v2 R57 §3.1, R51)
- `ticket-lapse`
  - E9 and E11 a turn lapses on silence and has a cap under renewal
  - E11 parked and granted tickets have no time expiry
- `time-window`
  - an ask carries the window of its own submission to home
  - home hands a batch ask's window to its sequencer
  - home hands a transaction ask's window to its sequencer
  - home returns the sequencer's verdict on every batch grant
  - home returns the sequencer's verdict on a transaction's grant
  - a window and its verdict cross the wire as optional bounds and a fit, absent when open
  - a plain write whose window the line has passed is refused by kind without reading a peer, and its Xact is a Refuse
  - only a plain write is refused by kind when the line has passed its window; a typed submission and a router change are decided
  - a predecessor time derived from the grant (SHARD-v2 V11, R70)
  - a peer read below an owner's head takes the version line's time at its predecessor by version, never the grant's time less one microsecond (SHARD-v2 V11, R70)
- `timed-global`
  - a live shard applies a shipped transaction's metadata that names no row and its declared placements
  - home's write that is not only puts and deletes may write a global record
  - home's own global ask is outstanding and armed at its version
  - a transaction frame ships exactly when it gates shard grants or a shard's replay folds it
  - a resumed home ships home's frames that ship, in version order
  - a replay folds a global transaction's metadata that names no row and its declared placements
  - a frame of home's passes its outstanding holes out of the gate before settling its own
  - the Home appender passes older holes before settling the landed Home version
- `timed-holder-data-frames`
  - The terminal frame is above the transaction decision
  - Replay authenticates timed terminals and keeps the untimed legacy layout readable
  - Only a placed data Held or terminal uses its granted time
- `trim-waits-home-settled`
  - An older Home report or open debt cannot certify settlement
  - A decision requires both durable Home settlement and every holder terminal
- `turn-budget-survives-park`
  - E13 only a requeue resets the number of turns consumed
  - E13 both a refusal and a void end the current turn
- `typed-place`
  - a typed submission uses its anchor owner after scope-first and R114 reach classification (SHARD-v2 §4, §5.1 and R114 §4.2)
  - a shard writer with no peers refuses a typed submission that reaches another shard (SHARD-v2 §4)
  - a typed submission's rows lie at the cells it reaches (SHARD-v2 typed place_by)
  - admission uses the Home anchor for a mixed R114 global and the reach anchor for other typed submissions (R114 §4.2)
  - an expiry sweep alone is its owner's, and every other typed submission is row work at the places it names (SHARD-v2 §4)
  - cross-owner admission preserves the scope-first refusal outside mixed-global reach (SHARD-v2 §5.1 and R114 §4.2)
  - a participant of a cross-shard share arms only the deadlines of the rows it owns (SHARD-v2 R12, §4)
  - a row's deadline is foreign to the shard the placement map of its table gives the row's cell to another (SHARD-v2 R12, §4)
  - no typed write is refused SHARD_CROSS_SHARD: a submission across owners is a cross-shard transaction (SHARD-v2 §4)
  - no typed submission is refused for spanning owners: the refusal of a global mixed with placed writes is the only one (SHARD-v2 §4, §5)
- `unit-binding-retirement`
  - AD1 a shard grant's frame carries the keeper-witnessed lower bound
  - AD1 placed Publish admits the adopted request before dispatch
- `unscoped-erase-mixed-unreachable`
  - scope-first dispatch handles placed erases before classifying a cross-owner write (R114 §4.2 and SHARD-v2 §5.1)
- `version-ceiling`
  - home raises the ceiling to the stride over the lease and refuses a ceiling below it
  - check_lease grants nothing above the ceiling home raised
  - a Control Lease is written only once the ceiling covers it (R87 §2.10.7, RV2)
  - home's Logkeeper log raises the ceiling on its database head
- `version-lease`
  - check_lease admits a grant only within the lease home holds, and refuses it before the first
  - home holds the larger of each bound of the leases committed
  - the beacon takes a fresh version under a lease of this home's and is owed to every own-log shard
  - an owed beacon takes a fresh version and is mailed under the shard's current epoch and this home's
  - a landed frame above the old lease clears the unknown floor
  - frames given back are owed again ahead of anything owed since
  - a grant to a shard writing its own log is checked against the lease before it is taken
  - a home over a lease takes every own-log shard as unknown through it
  - a batch is admitted only above the last version of its stream
  - home's log admits no frame of a shard other than home
  - home takes a lease only once its record committed in home's log
- `version-time`
  - the model's V11 refuses a time that falls with its version and no other
  - the model's time lookup answers the last version at or below the time
- `void-never-from-trimmed-read`
  - A trimmed decision slot fails closed without an explicit successor Void
  - A read error propagates and a succession never supplies settled absence
  - Merged evidence never uses a settled empty slot
  - Control cannot be evidence of a coordinator data frame
  - A receipt-only commit retains its empty terminal share
  - Only a later coordinator data frame of the decision epoch or an ended own-log run settles an empty slot
- `void-run-across-successor-chain`
  - The successor run crosses later epochs and ignores Control
  - The first other data frame ends the run
  - An exhausted run waits for later evidence
  - A successor decision binds to the durable Held digest
- `window-pending`
  - a shard writer judges a write's not_before on its grant's keeper-witnessed lower bound
  - a shard writer's window-pending answer releases its versions and writes no frame
  - a cross-shard coordinator judges a write's not_before on its grant's keeper-witnessed lower bound and answers window-pending without a frame
  - home's grant carries its fresh keeper round's lower bound as witnessed_lo and the round's commit time as commit_ts
  - home's cross-shard grant carries its fresh keeper round's lower bound as witnessed_lo and the round's commit time as commit_ts
  - a log without a keeper round gives its newest witnessed lower bound, never above the commit time
  - home's seated log takes the bound from a fresh keeper round, never below an earlier append's witness, and its commit time from the same round
- `witness-owners`
  - the membership group's owners are pinned first and held while the data owners are discovered (SHARD-v2 R43)
  - the data owners are discovered from the members the group names at the cut, through the pinned membership iterator over its admitted sections and the cut's line time (SHARD-v2 R43)
  - the request-time route and the witness's route are one function, differing only in where a place's owners are taken from
  - a place's owners are every shard that owned it from the witness's cut to the pinned one, movement and failover alike
  - the membership owner is in the one cut even where no data owner is
  - both phases take one line time, checked and never assumed
  - the witness's own cut is checked against the retention floor and the line's time
  - only the registry rows the reader is admitted to nominate a member during discovery, so a hidden grant opens no owner (ix-placeset, R18 under R52)
  - every owner's live part is collected with the table-aware predicate (SHARD-v2 R41)
  - the owners the cut holds tile every place the witness names
  - an ordered guard's part is collected in the unchanged mode with the same predicate
  - a place is routed under the table it is named in
  - the single-table collection entry point is gone from the shard caller (SHARD-v2 R41)
  - every owner of the database, home and a read-only membership owner included, supplies a part
  - an owner that cannot be read refuses, never reads as no change
  - the parts of one witness are judged once, through the ordered predecessor
  - every owner's part is read at the predecessor in the unchanged mode
  - a cross-shard decision uses the ordered owner witness rounds (SHARD-v2 R43)
  - a granted single-shard decision uses the ordered owner witness rounds (SHARD-v2 R43)
- `write-kinds`
  - a write is decided at its grant, its window judged on the witnessed lower bound where it names a not_before and its floor raised to it otherwise
  - an appended decision lies at exactly its granted version
  - a write not yet in its window releases its version and writes no frame
  - R126 the receiving writer refuses a settlement for a different serving owner
  - a shard admits a request only at its anchor's owner, and one doing anything but row work only on home
  - a home-only write whose anchor's first cell another shard owns is refused definitely at home, without a reroute
  - a cross-shard write is decided after the batch before it, which shares its append
  - a granted serving write's grant must outlive its admission
  - one doing anything but row work is refused across shards
  - a cross-shard decision judges its window as a shard's does
  - each participant's share holds the decision's effects at the cells it owns
  - a timed write is refused across shards
  - a cross-shard decision reads every other shard at the version below its own
  - every write asks the observed time and no terminal
  - home grants an ordinary batch one version per write, no terminal
  - R126 settlements route to the named serving owner; other requests keep the home-only and anchor-owner routes
  - a grant that expires before owner lookup leaves prior use unknown (F1)
  - a moved owner leaves prior use unknown (F1)
  - owner requests preserve admitted visibility and bind the native namespace even under all-label authority (SHARD-v2 §4)
  - a request ready to decide carries its restricted visibility
  - a shard writer's batch decision reads under the caller's visibility (SHARD-v2 §4)
  - a cross-shard coordinator's decision, which reads every other shard at v - 1, reads under the caller's visibility (SHARD-v2 §4)
  - the shard port carries no visibility: a caller's visibility never crosses a machine on a shard call, so a remote shard cannot widen it (SHARD-v2 §4)
  - at N > 1 a scoped write is refused and every other write reaches its shard writer carrying the admitted caller's visibility (SHARD-v2 §4)
  - an Exact typed submit's task follows its answer and hands the receipt to the actor to seal
  - the actor never awaits a typed submit's answer or its seal inside shard_write (SHARD-v2 GroupCommitQueuedWrites)
  - an ungranted adapter submission must name home's writer epoch
- `x6-coordinator-read`
  - X6 selects the coordinator reader and requires a successful read before applying the installed end
- `x9-live`
  - a seated shard's start replays its stream and catches up on what home owes it before its writer is handed to the task that serves (SHARD-v2 §4 X6, X9)
  - a successor's registration owes again, under its own epoch, the copies its dead seat was owed, so the X9 floor advances within the failover (SHARD-v2 §4 X6, X9)
  - the stall detector answers only the shards an open transaction waited on throughout a whole detection interval (SHARD-v2 §4 X9, §7)
  - a stalled shard is failed over from its seat, through the one failover keyed by epoch (SHARD-v2 §4 X9, §7)
  - X9 waits on missing live acknowledgements, then on the coordinator, and on missing copies once decided (R87 §2.4-X X.28 Z5)
  - home's shard runtime tick fails over the shards silent past slot_window_max plus a detection interval, and the shards unregistered after a home failover, through fail_over_stalled and complete_registration (SHARD-v2 §4 X9, §7)
  - the shard runtime starts the failover timer once, above one shard, where a node is named and the pool seat candidates are known (SHARD-v2 §4 X9, §7)
- `xact-authenticated-decision-slot`
  - The decision's authenticated epoch follows its data stream
  - The retained read preserves truncation even at equality
  - Only the coordinator's Xact at v plus one can open the slot
- `xact-coordinator-lineage`
  - Home uses its own data stream without consulting a shard roster
  - The decision slot chooses the roster and requires the original coordinator epoch
  - The first physical change decides even if a loss successor later merges
  - A completed merge names the original giver's retained database
  - An incomplete trail cannot prove the coordinator stayed in its own log
- `xact-grouped`
  - a write that may gate, an unsettled writer or an inadmissible transaction shares nothing: the writes run as the batch they were
  - a transaction's ask carries the asks of the writes ahead of it
  - the asks of the writes ahead cross the wire with the transaction's
  - the writes queued ahead of a transaction ask their grants with it, in order, so their versions are contiguous with v
  - the transaction's grant is the last of the grant, and a failure after it releases the versions of the writes ahead
  - the writes ahead decide at their own versions below v before the transaction decides, and a failure of theirs ends the transaction with a Refuse
  - the transaction's own decision is withdrawn and the writes below v stay staged
  - the writes ahead and the Xact are one append: no frame of the stream lies above v before the Xact
  - the writes that landed with the Xact are acknowledged before its own share folds above them
  - a refusal of the append releases the versions of the writes ahead, which run again as a batch
  - an abandoned transaction releases the versions of the writes that were to share its append
  - home grants the writes ahead of a transaction first and its framed grant after, in one grant
  - the transaction opens at the last grant, and every grant is returned in order
- `xact-guard-parties`
  - The coordinator cannot also be a holder or guard
  - Writing or folding takes precedence over guarding
  - Every named owner stays in grant coverage
  - A parked scoped take does not make the append uncertain
  - SPAN extends the guards independently of reaction custody
  - Grant term validation rejects a guard with a fold obligation
  - Only participants enter the grant and the Xact ledger
  - Only participants receive bounds at the Xact version
  - Xact shares contain the coordinator and holders only
- `xact-guard-point-predecessor`
  - A read-only owner revalidates point keys before prefetch
  - A moved point returns the durable owner at the predecessor
  - An older placement cannot answer for a new owner
- `xact-hold`
  - a shard is held while an open transaction names it and it has not copied it
  - a cross-shard write's participants are the owners of every row cell it writes and the decider
  - a grant carries the copies home appended on the shard's behalf above its applied version
  - a restore record never lands inside a transaction that holds home: a Restored section is refused while home is held
  - a public placement change waits behind a slot, and only a fence, which voids the slot, does not
  - a placement change begins its Place through the wait
  - a gating global's append waits until every Xact below its version is decided
  - a global record waits on the ledger until no Xact below its version is undecided
  - a restore waits for its slot or lease through the same admission on retry
  - a restore of shards begins its Restored behind an open slot that holds home
  - a held shard is granted nothing
- `xact-holder-append-plan`
  - The offer first checks the Home epoch and excludes the coordinator
  - Only a matching durable Held may be acknowledged and it may cross the holder epoch
  - An append in flight is settled before a decided offer can release its slots
  - The Held and original terminal plans keep their reserved versions and times
  - A terminal plan also requires its exact durable Held and original holder epoch
- `xact-holder-settlement`
  - The durable holder frontier covers the terminal slot
  - A confirmed trim covers Held, and a merge is later than the terminal
  - Negative Held evidence opens after proven completeness through the terminal
  - An unresolved Held survives trimming at its slot
- `xact-ledger`
  - opening a transaction holds every participant and owes nothing before the decision
  - a participant's copy may land only once its transaction is decided and every lower open transaction it holds has been copied on it
  - a copy is the participant's share of a commit, a Refuse copy of a refusal and a Void copy of a voided transaction
  - a writer appends no copy, and an Xact only for its undecided open transaction, as its coordinator under the epoch it opened under, at the version after it
  - an Xact names every participant exactly once, and a committed one is admitted only once every participant acknowledged its hold
  - a refused Xact carries no writes
  - a landed Xact is its coordinator's own copy and decides its transaction by its outcome
  - a transaction is decided once, and its decision owes every participant that has not copied it its copy
  - the installed end voids every undecided transaction of the coordinator's fenced epochs
  - a reseated home decides each transaction by the Xact its log holds, voids every other and owes every uncopied participant its copy
  - a participant is open through a version while a transaction at or below it holds it uncopied
  - a hold is acknowledged by its participant alone, and a transaction is ready only once every participant acknowledged
  - a gating global waits until every Xact below its version is decided
  - a participant's copy is due only once nothing is outstanding to its stream and may_end holds, at a fresh version
  - a fence installs the fenced coordinator's end under the new epoch once its Place committed
  - the installed end folds the Xacts read back from the coordinator's stream before it voids the rest
  - a participant is complete through a version only once no transaction at or below it holds it uncopied
  - a writer's own frames pass the ledger's admission; only home's frames on a participant's behalf skip it
  - home admits a frame only above its stream's last frame and at a version outstanding to the stream
  - a resumed home rebuilds its ledger from the log's cross-shard records in version order
  - an idle participant folds what home appended on its behalf
  - a held shard is granted no batch
  - a held coordinator is granted no transaction
- `xact-refuse`
  - every exit after a cross-shard grant appends its Xact, a Refuse where it does not commit
  - an abandoned transaction's Refuse that does not land is warned of, and leaves the writer uncertain unless home refused it definitely
- `xact-take-layout`
  - X.17 the coordinator takes no holder slots
  - X1-S the join and framed decision lie between holder slots
  - X1-S both holder banks follow ascending shard order without gaps
  - XT-TIME every holder carries both original slot times and its own seat epoch
- `xact-take-parks-during-rest`
  - A held writer gets the blocking Xact version before any new grant
  - A quiescing resting or gated holder parks before the take
  - A named guard in quiescence or at rest defers the take without a hold
  - A versionless deferral parks the request without ending its turn
  - The lane retries a parked take through dispatch
  - Home's wake prompts a seated retry
- `xact-take-respects-global-gate`
  - A gated coordinator or holder parks the entire take before it reserves any slot
- `xact-take-terminal-bounds`
  - Every slot including the last holder terminal must fit the lease and time ceiling
  - The take also fits the durable issued bound of each independent owner
  - Home checks holder intake and the epoch before preparing any slots
- `xact-void-reader`
  - Void has its own placed Xact outcome code
  - A Void can carry neither a share nor an erase scope
  - The protected and plain decoders both validate the Void header at the recorded position
  - A Void opens on the coordinator data stream above the decision slot
  - Only a committed coordinator decision folds a share
  - The existing live decision path cannot admit a Void
  - Home recovers the durable Void as a distinct outcome

- `control-stream-sites`
  - Control addresses increase independently and only Control folds case by case
  - the replay log top covers both streams

- `sealed-changes`
  - Composed owner history before an indexed sealed change

### Shared descriptors

The frozen descriptor bindings use the source tokens from the immediate pre-S3E shard build.
The current base descriptor checks include the already-landed keyed fan-out and operator-fence changes.
No shared descriptor source changed in S3E.

### MOVED base bindings

- `owner-archive-passive` · S3-R9 a single-log archive certifies through the base Home stream · `rust/crates/cell/src/head_access/owner_archive.rs`
- `owner-archive-passive` · SHARD-v2 §9 a single-log page cursor reads the recorded Home time · `rust/crates/cell/src/head_access/owner_archive.rs`
- `birth-deadlines` · a birth reads the parent's slots at the inherited cut and the armings of its own registered image · `rust/crates/cell/src/lifecycle/seats/fork.rs`
- `pending-dues-scope` · a pending continuation binds the roots of the owners in its scope alone (R78) · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `pending-dues-scope` · a pending due shares its declared cell with deadline owner routing (M13) · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `pending-dues-scope` · a pending read reads only the owner its scope names, so one owner's pass neither waits for nor expires on another's (R78) · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `pending-dues-scope` · never-placed deadline reads open no shard roots · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `reaction-debt` · hosted checks live custody and returns the same slot root and cut that supplied both states · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `cutover-before-open-replay` · The base first open checks tail schema admission before interpreting or folding the frame (S3-R9 R18) · `rust/crates/tx/src/replay.rs`

### GONE-WITH-MECHANISM · surviving bindings to deleted paths

- `anchor-attempt-qualifiers`
  - PO-2 replay requires the ordinal row once the family is admitted
  - PO-2 the transaction fold enforces qualification
- `birth-deadlines`
  - a fork reads the placement version from the digest-pinned root of roots (SHARD-v2 R60 P1 §4 D-a) (runtime)
- `captured-erasure`
  - the placed page rechecks its admitted family mask after merging the selected owners
- `cell-partials`
  - an absorbed partial is keyed by (origin shard, Place version), never by the origin alone (SHARD-v2 R57 §3.1)
  - an absorption sets the entries of its own (origin, version) and no other, so a replay changes nothing
  - a place's kept count at an owner is its own partial and its absorbed ones, merged by admission time
  - an absorbed partial is durable with its origin shard and its Place version
  - a placed read's kept total sums the partials of every owner of the place at the cut, never one owner's alone (SHARD-v2 R57 §3.1)
  - a read of a place takes its published text statistics from its anchor cell's owner at the cut, never one owner's partial (SHARD-v2 R57 §3.1)
  - an aggregate delta lies in the partial of the owner of its row's cell by default (SHARD-v2 R57 §3.1)
  - each folded expired event travels with the partial of the owner of its cell
- `certificate-reuse-across-leaf`
  - R105 stream delivery resets certificate evidence when a placement boundary lands
- `cursor-hold`
  - the ordered cursor pin is installed on every owner when the shard runtime runs (SHARD-v2 R62)
- `cut-certificate`
  - a placed feed caps each page before the next trail leaf or serves that leaf on a single-version boundary page (R79 §3.3)
  - R112 SF1 stops at the next retained placement boundary
- `cut-verifier`
  - a certified version cut, a delivered feed certificate and a placed owner page witness are decoded only by the installed verifier (SHARD-v2 seam F1)
  - a placed roster, restore, Exact owner and carried certificate are verified only by the installed verifier (SHARD-v2 seam F1)
- `first-placement-junction`
  - MB2 every opened single-log cut is below the known first Place
  - MB3 a new certificate cannot put the first Place at or below admitted single-log evidence
  - MB2 history below a known first Place remains admissible
  - MB5 Home authenticates any one nonempty single-log owner window
  - MB6 pre-placement trail entries stay on the Home single-log line
  - MB6 a placed database caps a single-log owner page at the predecessor
  - MB4 the predecessor placement comes from the authenticated boundary and the Home opening
  - MB1 a single-log predecessor is admitted only at the adjacent first placement
  - MB1 the first placement predecessor must survive the boundary’s undo set
- `held-across-owners`
  - a held set names each part at its own cut and holds at least one (SHARD-v2 R42, R66)
  - a manifest decodes only under the address its body hashes to (SHARD-v2 R66)
  - the purge judges a placed record whole through its manifest, never a part alone (SHARD-v2 R53)
  - a reached manifest is retired first, then every part it names (SHARD-v2 R53)
  - a set is joined whole: every part is read where the manifest names it or where home adopted it, and a missing one refuses it (SHARD-v2 R42, R66)
  - a retired owner's database adopts only its parts into home's, under the same address (SHARD-v2 R42)
  - a whole held record is returned directly and other bodies require placed custody
  - placed custody without a writer refuses as InvalidReadWitness before runtime capture
  - the database binds placed custody only for a seated handle
- `kept-versioned`
  - a D′ below a replace carry made before the first versioned carry is refused carry-unversioned, naming the Place (SHARD-v2 R60 P1 K-c)
- `model-laws`
  - the model's participant fails the coordinator over before it voids a copy (X7)
  - the model's participant appends no frame above v before its copy (X4)
  - the model's Mark lists the versions at which a participant owes its copy (V5')
  - the model's reader takes the earliest Mark with w at or above v (V5')
  - the model's reader counts a shard complete at a frame at or above min(last_grant, v) (V5')
  - the model's reader needs the shard's own frame at or above the need (V5')
  - the model's shard fences its own database before it releases a grant (V5')
  - the model's coordinator appends its Xact only after the participants' earlier copies (X4)
  - the model's participant answers Ready only once every grant below v is durable (X2)
  - the model's replaced coordinator process cannot append its Xact (X7)
  - the model's sequencer grants nothing while a new home's registration round is open (V9')
  - the model's shard refuses a grant of an older home epoch than it registered (V9')
  - the model's deposed home grants only within its lease (V9')
  - the model's sequencer withholds grants from a shard whose hold is unacknowledged (X1)
  - the model's resumed home reads the armed global back from home's installed end (§7 condition 4)
  - the model's resumed home ends a read-back global committed or abandoned by whether it landed (§7 condition 4)
  - the model's resumed home keeps the gate of a global it did not forget (§7 condition 4)
  - the model's erase gates a shard until the shard applied it (V6')
  - the model's global is appended only after every Xact below it is decided (A20)
  - the model's Place gates its two shards and no other (V6')
  - the model's frame resolved over a voided Xact is dropped unless the defect keeps it (X7)
  - the model's successor home decides a held Xact from its installed end (§7 condition 5)
  - the model's database refuses an append sent under an epoch it was fenced past (V9)
  - the model's Place handoff cuts a span strictly inside so the giver keeps its anchor (V3)
- `multiplexed-replay`
  - replay indexes Home, folds Control separately and refuses another shard's frames (R87 HC2)
- `owner-idle-time-floor`
  - R96 a live placed owner feed keeps a Home registration
- `owner-mask-fence`
  - a claimed remote follow-up writes the named shard's fence (SHARD-v2 R52, R53)
- `owner-scoped-reads`
  - a typed feed over explicit places is bounded by those places' owners, and waits on no other shard (SHARD-v2 R58)
- `placed-family-member-point`
  - AD2 placed points take the certified dispatch at the fixed ceiling
  - AD2 POINT retains the member and every admitted owner through batch materialization
  - AD2 the lineage marks come from the admitted family mask with the member mark bounded by its cut
  - AD2 a placed point re-admits its exact delegation before opening the owner
  - AD2 a placed verdict comes only from the admitted owner exact read
  - AD2 the point owner verifies the signed Write delegation and member audience and label
  - AD2 the owner reads the exact binding key and anchor on one bounded fold
  - AD2 positive evidence requires an admitted retained anchor and an issuance at or below the cut
  - AD2 the common exact probe preserves Freezing and requires post-birth issuance
- `placed-family-member-read`
  - CU0-S continues within the same tile until its keyset ends, then advances exactly one tile
- `placed-feed-edep`
  - R103 a merged Changes page folds every admitted owner contribution
  - R103 a moved range qualifies only the named places it overlaps
  - R103 carried history keeps the earlier owner tenure
  - R103 an invalidation joins the judging pin and its family mask
  - R103 the feed emits the stamp supplied by the invalidation judgment
- `placed-publication-edep`
  - R103 the writer sends the checked stamp with its placed publication
- `purge-frontier`
  - re-purge carries the inherited catalog's explicit physical position
  - an owner's logged K11 completion sets the head's purge frontier at the version it lands at (R60 RE5(a))
  - a head that logged no K11 completion writes no purge frontier snapshot, so N = 1 bytes are unchanged (R60 RE5(a), §8)
  - a purge frontier is raised to the logged version and never lowered (R60 RE5(a))
  - a claim awaits a checkpoint of each placed owner it names holding, for an erase by unit only (R60 RE5(a))
  - the job witnesses an owner's checkpoint only from a root whose purge frontier covers the logged completion for every unit (R60 RE5(a))
  - the erase job stays armed while a placed owner's rewrite is unrooted (R60 RE5(a))
  - a completed rewrite the owner has not logged is newer than every root (R60 RE5(b))
  - only a rewrite whose work record landed is a completion (R60 RE5(b))
  - an inherited root is re-purged of each unit whose purge frontier is absent or below its newest completion (R60 RE5(b))
  - the re-purge selection never reads an erase's ledger or masking position (R60 RE5(b), review rev 2 R5)
  - the re-purge selects by the inherited root's purge frontier against each erase's newest completion at the predecessor (R60 RE5(b))
  - the re-purge rewrites the successor's inherited files alone, every other member counted covered (R60 RE5(b))
  - a re-purge that leaves an erased unit reachable fails, so the successor serves nothing (R60 RE5(b))
  - an owner owes a log of each completed rewrite of it that awaits a checkpoint and that it has not logged (R60 RE5(a))
  - an owner's purge follow-up stays owed until a clear verdict, a rooted rewrite, a retirement or a disposal discharges it (R60 RE5(a))
  - a purge log is owed by home's database and every shard database of an erase by unit, none at N = 1 (R60 RE5(a), §8)
  - a purge-log due is owed while its owner is not discharged (R60 RE5(a))
  - a purge-log due ends once the erase's purge receipt landed (R60 RE5(a))
  - a fired purge-log due logs the owner's owed passes on the writer this node holds and records each mark (R60 RE5(a))
  - a seated shard logs its own owed purge passes and records each mark (R60 RE5(a))
  - a claimed follow-up routes to the exact remote seat (R60 RE5(a))
- `r60-dprime`
  - a retired owner is due only once the successor materialized and every carried hold passed its cut (SHARD-v2 R60 §2 H5)
- `r60-fork-paths`
  - a retained root, a fork point and a fork root of a database of shards are home's root of roots with every owner flushed to it, chosen through the shard runtime (SHARD-v2 R60 S1)
  - a parked root home holds whole restores cold as one shard's, and one still placing owners restores awake through its shard runtime (SHARD-v2 R60 P1 §8)
- `r79-lineage-head`
  - head observation authenticates the Mark's own placement boundary before storing it (R79 §3.5)
- `read-reply-edep`
  - R103 placed census observes its pin before reading occupancy
- `reservation-order`
  - a sharded Publish hands the shard runtime its turn (SHARD-v2 R40)
- `scope-remote`
  - SJ3 a fire waits for a live remote owner
  - SJ3 a fire rechecks the passive freeze state before settlement
  - SJ3 a scheduled compaction requires its own landed receipt
  - SJ4 the remote owner executes the pool's exact live claim
- `scoped-erase`
  - SJ2 folding an Erasing arms its current owners clear
- `shard-calibration`
  - a generation is calibrated only where the planner's owner test says its place is owned
  - a trained SQL router uses the numeric section entry's place as its scope
  - the activation sample reads the same place as its committed router
  - a database of shards schedules its owners' calibration passes, not the unsharded planner
  - a calibration another owner measured is a seed: the owner measures its own (SHARD-v2 R57 §3)
  - an owner samples only its own rows when it calibrates (SHARD-v2 R57 §3)
  - a calibration is the owner's own only where it names the owner's database, or names none (SHARD-v2 R57 §3)
  - a calibrated model row names the database whose owner measured it (SHARD-v2 R57 §3)
  - an owner replaces a seeded calibration with its own and refuses a second of its own (SHARD-v2 R57 §3)
- `shard-catalogs`
  - home's catalog id is the database id, every other shard's a domain-separated hash of the database and the shard
  - a grant's first version lies above every version taken
  - one grant's versions are consecutive by the slots each takes
  - a flush passes the catalog partition only to partitioned tables
  - the catalog delegates publication projection to its installed codec
  - the catalog delegates local pruning to its installed codec
  - only a placed replay with an unapplied root publication installs its owner listing
  - maintenance uses the checked local pruning projection before applying the horizon
- `shard-due-route`
  - the node resolves a shard's deadline through the writer that holds home, and wakes it where none is held (SHARD-v2 R4)
- `shard-fork-child`
  - R60 P1 §4: the child's catalog composes home's image with every P* owner's root at its share, by owned-cells masks
  - R60 P1 §4: an owner's share is the cells it owns at u = w, the current placement's version
  - R60 P1 §4: P* names every owner other than home that holds a cell at u
  - R60 P1 §4: every P* owner lists a root at or above its fork frontier, or the fork is refused
  - R60 §8 and HP-5: a never-placed root with no anchors forks byte for byte
- `shard-image`
  - a shard root serves an exact read at v only if it covers no version above v
  - exact_read_root picks the newest candidate by frontier and position among those serving v
  - an image records its frontier only where it differs from its position, and reads the position otherwise
  - a catalog's frontier is its image's at the root's own position
  - a catalog records its frontier in its image
  - a root publish section writes a frontier only where it differs from its position and refuses one equal to it
  - frames_in holds the frames above after and at or below through
  - image_complete compares versions against the root's frontier
- `shard-lifecycle-guard`
  - an awake restore of a running database of shards goes through the shard runtime's restore before it reads the head (SHARD-v2 R60 §4)
  - a declared-loss successor of a database whose shard runtime runs here is refused RESTORE_AWAKE before any read: a home declared lost runs nowhere (SHARD-v2 R60 §2 H1)
  - a loss successor's placement decides its path: the shard runtime composes D′ where the lost root or its log places a cell, and a refusal leaves the shared edge to the attempt that opened it (SHARD-v2 R60 §2 H3, S5)
- `shard-remote-run`
  - a writer opened by the node carries the node's front
  - a seated node starts exactly the shards placement seats on it by the one start rule
  - N = 1 starts nothing remote: home and a shard with no places are never assigned
  - the reconciler starts a shard only through the host's one start
  - a node that is not the shard's seat stops it by dropping it, relying on the new seat's fence and no message
  - a seated writer takes its database over, which fences the writer that ran before, before it replays
  - a seated writer registers with home before it asks a grant
  - a seated writer starts only under the epoch placement holds
  - the seated side starts no home runtime and has no second start path
  - the seated side decides on no clock
  - a writer opened by the node carries the node's seat journal
- `shard-restore-receipt`
  - restore source admission propagates the interpreter refusal before matching the cut
  - a restore's cause section is admitted only beside its Restored (SHARD-v2 R60 S7)
  - the receipt fields of a restore of shards are skipped when absent, so a receipt of one log keeps its bytes (SHARD-v2 R60 S7, section 8)
  - a restore reply carries the receipt's cut, undone interval and causes (SHARD-v2 R60 S7)
  - the restore cause is a family of its own file, so the Restored family keeps its schema id (SHARD-v2 R60 S7)
- `shard-routers`
  - a node that runs a shard retires its models in the shard's own stream (SHARD-v2 ix-routers I3)
- `shard-slots-move`
  - a parked move independently authenticates an Anchor at its floor
  - the receiver's slots of the moved places become exactly the giver's, so none of its stale copy survives (SHARD-v2 R12, V8)
  - a handoff carries only the slots of the rows the moved places hold (SHARD-v2 R12, V8)
  - a memory log makes the slots of the moved places exactly the giver's (SHARD-v2 R12, V8)
  - a fire whose slot moved with its place and is missing is a fault, never a quiet end (SHARD-v2 R12)
  - a missing slot raises a declared fault code (SHARD-v2 R12)
  - a due is known moved when its owner now is not the shard that armed it (SHARD-v2 R12)
  - the missing slot's code is a Fault, an incident (SHARD-v2 R12)
  - a pending-dues page reads home's database and every owning shard database (SHARD-v2 R12)
  - a fired slot is listed only from the database of the shard that owns its row's place now, never from a giver's stale copy (SHARD-v2 R12)
  - a pending-dues cursor binds every owning database's roots (SHARD-v2 R12)
  - a row's pending slot is read at the database of the shard that owns its place now (SHARD-v2 R12)
  - a selected-row snapshot checks the routed holder's fired root even if home has no fires (R63)
  - every shard that owns a place, and no merged one, has its database read (SHARD-v2 R12)
  - the pool's fired-index check resolves the row's slot through the placement owner, and reads that owner's database (SHARD-v2 R12)
  - a slot whose owner cannot be resolved here is never judged spurious (SHARD-v2 R12)
  - the fired-index check reads the slots of the database it resolved, not the due's (SHARD-v2 R12)
  - the pool's owner resolver is the one a fire reads: home's writer names the owner of the row's place (SHARD-v2 R4, R12)
  - the node installs its placement-owner resolver into the pool's head access (SHARD-v2 R12)
- `sharded-serving`
  - the captured head routes read places through the shard runtime
  - the merged feed's progress is bounded by every placed owner's provable version
- `sql-pinned-capture`
  - a follower of a database with placed shards holds the port to home of its database (SHARD-v2 ix-interface 2)
- `staged-sharded`
  - a Stage's attach refuses a unit closed on its anchor path and registers no place under a freeze (SHARD-v2 R56 K2, K3)
  - only a share of a publication across owners may settle no staging root (SHARD-v2 R37)
  - an address two owners hold must be the same leaf on both (SHARD-v2 R37, R57 §7)
  - a Publish across owners binds the whole manifest of every holding (SHARD-v2 R37)
  - a Publish that erases by unit discards, in each owner's settlement, every other staged part carrying a unit it closes (SHARD-v2 R56 K6)
  - a database of shards stages through its running runtime; one whose runtime has not started refuses (SHARD-v2 R37)
  - a sharded Publish that erased by unit, and its retry, answer only once the masking mark passed its erase (SHARD-v2 R56 K7, K8)
- `text-partials`
  - only a shared place's published history advances from a sum, and only at a later cut (SHARD-v2 R57 §3.1)
  - a publication sets every label to its sum, an absent label to zero, through the owner's own signed fold and its band (SHARD-v2 R57 §3.1)
  - the owner sum is combined over i256 WideSummary and finished once under the overflow policy (SHARD-v2 R35, R57 §3.1)
  - a negative sum is refused as a place, never a partial as an owner's share (SHARD-v2 R57 §3.1)
  - a partial folds signed per-row records, never banded (SHARD-v2 R57 §3.1)
  - no per-owner recount: a partial is never seeded from rows, a rebuilt corpus or a catalog scan (SHARD-v2 R57 §3.1)
  - a partial is never banded or published itself; only the anchor's history from the sum is (SHARD-v2 R57 §3.1)
  - an owner of a shared place folds its rows' signed deltas into its own partial, never a set, and its whole set stays only as the published history (SHARD-v2 R57 §3.1)
  - an owner's partial is its register's, else the exact counts of the whole set it held, never a history (SHARD-v2 R57 §3.1)
  - the owner partials persist in their own snapshot field, apart from the sets and histories (SHARD-v2 R57 §3.1)
  - a shared SQL text place takes this owner's deltas into its own partial before any set, seed or recount (SHARD-v2 R57 §3.1)
  - a place is kept as partials where it is split at the head's placement, or this owner holds a partial or history of it (SHARD-v2 R57 §3.1)
  - a shared typed text place takes this owner's deltas into its own partial before any seed from its rows (SHARD-v2 R57 §3.1)
  - an erase never clears or recounts a shared typed place (SHARD-v2 R57 §3.1, R51)
  - a shared place's text write evidence keeps only the records of the owner's rows (SHARD-v2 R57 §3.1)
  - a shared place's erase evidence keeps the owner's rows' source transitions and no label partition of the place (SHARD-v2 R57 §3.1)
  - a sample record's fold must reproduce the history the anchor published (SHARD-v2 R57 §3.1)
  - the anchor's sample is a control entry every replay folds into the place's history (SHARD-v2 R57 §3.1)
  - a sample advances the place's held history through the record, and a whole set held stays the owner's partial (SHARD-v2 R57 §3.1)
  - a shared place's erase correction folds into the owner's own partial, carrying no label partition of the place (SHARD-v2 R57 §3.1, R51)
  - a shared place's correction is authored from the owner's partial and names no label partition (SHARD-v2 R57 §3.1, R51)
  - a shared place's correction is charged to the owner of each erased row's cell at the granted cut (SHARD-v2 R57 §3.1, R51)
  - a shared place's erase retires the records the owner's partial holds (SHARD-v2 R57 §3.1, R51)
  - a sample applies the owners' corrections of the published samples before it sets the sum (SHARD-v2 R57 §3.1, R51)
  - a sample's corrections are ordered and distinct by (decision, owner), so a replay settles the same pairs (SHARD-v2 R57 §3.1, R51)
  - a text sample with no corrections omits the field and restores an empty list (SHARD-v2 R57 §3.1, R51)
  - an owner's erase owes the anchor its signed correction, authored under its own shard (SHARD-v2 R57 §3.1, R51)
  - a correction is applied once per (decision, owner): a record naming a settled one is refused and each it applies is settled (SHARD-v2 R57 §3.1, R51)
  - the anchor takes only the owed corrections above its floor, visible at the cut and not yet settled (SHARD-v2 R57 §3.1, R51)
  - the owed corrections and the settle-once ledger persist in their own snapshot field (SHARD-v2 R57 §3.1, R51)
  - a restore cap rewinds the owed corrections authored above it and the ledger entries its samples settled (SHARD-v2 R57 §3.1, R51)
  - an inherited mask at a split place subtracts from the owner's own partial with no label partition, owed to the anchor (SHARD-v2 R57 §3.1, R51)
  - an inherited erase of a row at a split place retires what the owner's own partial holds of it, by the same marks (SHARD-v2 R57 §3.1, R51)
  - an owner's inherited-mask corrections settle once per (decision, owner) (SHARD-v2 R57 §3.1, R51)
  - a giver keeps only its share where it no longer owns the anchor cell: its history copy goes, a whole set becomes its own partial first (SHARD-v2 R57 §3.1, R51)
  - the corrections of a handoff's places join the receiver's, never replace them (SHARD-v2 R57 §3.1, R51)
  - a sharded mask record carries the rows its erases name, which every owner retires from its text sources (SHARD-v2 R57 §3.1, R51)
  - an inherited mask of a placed database retires the rows it names from the text sources this owner holds, and keeps the other places' statistics (SHARD-v2 R57 §3.1, R51)
  - an owner's mask evidence is derived from what it holds and settles once per (decision, owner) (SHARD-v2 R57 §3.1, R51)
  - an owner's mask evidence is derived from what it holds and folds through the owner's corrected path (SHARD-v2 R57 §3.1, R51)
  - the first sample of a place born split starts from the empty history, in the fold and at the anchor (SHARD-v2 R57 §3.1)
  - the anchor builds the first sample of a place born split from the empty history (SHARD-v2 R57 §3.1)
  - a born history starts empty at the cut below the first sample, which advances it as any later one (SHARD-v2 R57 §3.1)
  - a born history holds no source records: the owners' partials are the rows' records (SHARD-v2 R57 §3.1)
  - the mask record encodes and decodes the subjects the owners retire, each row once (SHARD-v2 R57 §3.1, R51)
- `write-kinds`
  - at N > 1 the actor routes every write to the plane's shard writers, which refuse a scoped one (SHARD-v2 §4)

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
- `due-coordinates` · pending dues retain the Home ordinal and the captured lineage · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `due-coordinates` · the shared due event encoder emits the owner and lineage · `rust/crates/adapter-server/src/cell/heads/route/row_deadlines.rs`
- `cut-verifier` · A retired critical placed opening refuses before protobuf decoding · `rust/crates/adapter-api/src/evidence/retired_wire.rs`
- `cutover-before-open-replay` · The base first open checks tail schema admission before interpreting or folding the frame (S3-R9 R18) · `rust/crates/tx/src/replay.rs`

### GONE-WITH-MECHANISM · ordered, peer and read mechanisms

- `aligned-switch`
  - an opened replay retaining a multiplexing frame turns multiplexed
  - the switch records every retained applied frame on home's stream at its aligned version, then reads multiplexed
- `anchored-receipts`
  - placed recovery uses the same original owner-frame opener as an Exact Submit
- `answer-guard`
  - placed issuance holds the captured owner set and checks its own dependencies before returning the address
  - placed redemption uses the authoritative floor and the dependency-scoped certificate of every current owner (SHARD-v2 R52)
- `birth-compose`
  - a birth inherits each unit's lowest purge frontier over its listings, none where one lacks it (SHARD-v2 R60 P1 §4, RE5(b))
- `birth-deadlines`
  - a row's folded deadlines at the cut are read from the catalog listing whose share holds its cell (SHARD-v2 R60 P1 §4) (runtime)
  - each holder listing gives the slots of the cells it held at u, rewound to exactly the cut (SHARD-v2 R60 P1 §4) (runtime)
  - each holder listing gives the custody slots of the member places it held a cell of at u, one reaction cut at the end (SHARD-v2 R60 P1 §4) (runtime)
  - a holder's custody carried by a Place above its newest reaction checkpoint is read again from each giver's checkpoint at the Place, before the holder's own (SHARD-v2 R60 P1 §4, R73) (runtime)
  - the parent's selected lifecycle composes birth deadlines before the aligned log fallback (SHARD-v2 R60 P1 §4, seam D)
- `carried-delete-before-image`
  - R113 masks the carried predecessor and admits it at its own version for the original delete receipt
- `cut-verifier`
  - a carried placed certificate, roster and owner page witness reach the wire only through the installed verifier (SHARD-v2 seam F1)
  - the Exact and critical placed openings are exclusive and the retired R79 fields are reserved
  - a signed read selection reads a placed opening's table classes only through the installed verifier (SHARD-v2 seam F1)
- `cutover-before-open-replay`
  - Latest and recorded reads replay the scanned prefix
  - A sealed root passes the same check before publishing the root
  - An ended suffix passes the scan before replay
  - The writable seat checks the same Home prefix before installing or replaying it
  - A checkpoint or handoff scans only once the prefix has admitted placement (S3-R9 R18)
  - A tail admission checks the same selected prefix before extension replay (R87 X.24)
- `cutover-scan-gates-every-unmarked-open`
  - Only never-placed or already marked opens bypass the scan
  - The retained scan must pass before any unmarked placed open is admitted
  - A clean reader proceeds without a marker and only a writable open proposes it
- `database-runtime`
  - a replay handoff requires the catalog admission in its last verified prefix
  - writer and follower give extension replay to the same runtime registry
  - the receipt interpreter changes only after the catalog admission folds
  - family hold recovery uses the same replay handoff
  - the feed judges placement through the read pipeline selected for its attachment
  - an interrupted operation returns its ordering state to the seat
  - the queued write orders through the installed state
- `derived-read-footprint`
  - a placed membership witness uses the certified line and the shared pin before judging its owners (R43)
  - a placed union holds every registry and selector discovery through the combined pin
- `exact-read-cell-footprint`
  - RF4 exact row bindings use the shared keys and one window per distinct cell
  - RF4 only row-version shapes qualify for exact cell bindings
  - RF1 point reads pin the owners of the row cells
  - RF3 a named point cut uses Pinned without searching for an Exact frame
  - RF4 the verifier requires exactly the signed row cells as windows
  - RF4 the verifier checks every logical key in its canonical position
  - RF3 the verifier refuses an anchor on a cell-bound reply
  - RF5 every recovered row cell maps to the fired owner
- `family-subjects`
  - MR sends placed registrations through the fixed certified owner tiling
- `first-split`
  - the first Prepare turns registration on and the first Place scopes the database (SHARD-v2 §5.1 K1, K3, R56)
- `floor-reads`
  - an exact, as-of or head read across shards is refused CutRetired below the floor in force before it opens its cuts (SHARD-v2 R1)
  - a follower's read across shards is refused CutRetired below the floor in force now, taken from the one replica-read admission and not from what the follower folded (SHARD-v2 R1)
- `floor-receipt-names-xact-and-tie-clamps`
  - The two floor reasons are additive enum assignments
  - Both binding reasons map to their distinct wire values
- `frame-extension`
  - the unsized Home uses the base dispatcher even when its catalog selects the placed codec
- `frame-facts`
  - a fresh node with the placed interpreter recovers the data batch time before Place
- `global-expectation`
  - placed projection takes the certified cut from a held Home fold (R94)
- `group-commit`
  - on a multiplexed log the cut's position is its frame's, never through home's aligned offset
- `home-mark`
  - a follower's read across shards is complete through the frontier home's Mark proves, never through the lowest stream
- `kept-versioned`
  - a replace carry is versioned: the giver's partial is absorbed under the Place that moved it and the first carry under K2 is recorded, nothing deleted (SHARD-v2 R60 P1 K2, K-c)
  - the partial as of u counts an own entry unless a replace carry at or below u superseded it (SHARD-v2 R60 P1 K2)
  - the partial as of u counts an absorbed entry only under a Place at or below u that no later replace at or below u superseded (SHARD-v2 R60 P1 K2)
  - the as-of partial counts a listing's own and absorbed entries of a place only where the caller's holder filter holds it at u, at or below the cut (SHARD-v2 R60 P1 K-b)
  - a fold at P2′ folds every absorbed entry at or below its version into the own entry at its coordinate, never pruning one (SHARD-v2 R60 P1 K-a)
- `multiplexed-replay`
  - a multiplexed frame's version is its header's, an aligned one's the stream's
- `named-floor`
  - a named hold is bounded by the certified cut with no read cover, and answers only once every owner took it as its floor (R76)
- `named-global-stream`
  - the placed subscription watches and pages the same Home reader (SHARD-v2 A13, R94)
- `owned-mask`
  - the encoder writes format 29 only with placed admission and refuses placed references without it
- `owner-archive-passive`
  - S3-R9 only placed archives open the owner database inventory after capturing Home
- `owner-family-admission`
  - a follower's read across shards admits every owner part under the replica-read admission's committed mask (SHARD-v2 R52)
  - every owner of a placed typed feed, home included, reads under the admission's committed mask (SHARD-v2 R52)
  - every owner of a pinned typed read reads under the admission's committed mask (SHARD-v2 R52)
  - every owner of a ranked typed read reads under the admission's committed mask (SHARD-v2 R52)
- `owner-idle-time-floor`
  - R96 the live page uses the selected read for registration and revalidates it before return
  - R96 the selected read sends the admitted principal with a Mark
  - R96 the live route is scoped to the freshly checked archive and actual Place
- `owner-mask-fence`
  - a held count's redemption judges its occurrences against the committed masks of every owner it pinned, not home's head alone (SHARD-v2 R52, ix-placeset)
  - a placed typed read at a certified follower takes its shard reads from the follower's folded heads, not from a writer alone (ix-placeset)
- `owner-scoped-reads`
  - the places a feed selects are the places its key ranges name whole, and any other range follows every shard (SHARD-v2 R58)
  - a placed typed read pins its places and R57 cells unless a query names an unbounded place set (SHARD-v2 R58, recovery boundary RF1)
  - a query of a placed table that follows every place or a family makes the read wait on every shard (SHARD-v2 R58)
  - a range selects a place only where it is exactly that place's key range (SHARD-v2 R58)
- `partials-sum`
  - a head's kept count at a time is its own partial and every absorbed one, summed (SHARD-v2 R57 §3.1)
- `pin-floor`
  - pin_cut exists for every N: across shards it delegates to ShardReads::pin_cut_for
- `place-census`
  - a placed census reads every owner on a certified cut and merges their postings by cell custody (R77)
  - a placed census continuation binds the owners' cell inventory and the erasure state (R77)
  - a held page of a placed census pins a fresh cut at which every owner keeps the hold (R81)
  - a held page of a placed census fills the one frontier from every owner's runs at the pinned cut and binds no file inventory (R81)
- `placed-evidence-carrier`
  - the installed evidence interpreter refuses an uninstalled placed certificate
- `placed-typed-reads`
  - a placed read judges expiry and visibility at the pinned cut's own time, the same for every owner (SHARD-v2 typed reads, R36)
  - a placed read's cursor binds the state of every owner it read (SHARD-v2 typed reads)
  - the kept residue of a placed place is the sum of the partials in the heads of its owners at the cut (SHARD-v2 R57 §3.1)
  - a placed membership request resolves the typed selector at the frame line time and pins both tables under their routes (R43)
  - discovery admits registry rows under the reader's scope at each owner's admitted head (ix-placeset, R18 under R52)
  - the typed feed of a placed table merges its owners' touches by version, each in its own position (SHARD-v2 typed reads)
  - the placement changes of the window come with the page (SHARD-v2 typed reads)
  - the feed passes no version above the one every shard is complete through, home's Mark (V5', SHARD-v2 typed reads)
- `pool-due-move`
  - an owner retains its first physical pool across moves
  - owner pools retire only after the permanent disposal receipt and elapsed key leases
  - preparing the move checks every independent stream and ended owner at its recorded pool
  - a Cold park merges and certifies home history before cutting or fencing
  - park preparation merges a running plane and refuses a head home does not hold
  - a park returns aligned authority only after every owner has merged
  - a pool move seals only a parked head with no independent streams
  - a pool move seals only a parked head with no independent streams: the fence reads the parked version it seals
- `primary-row-page`
  - placed primary Rows merge every owner's bounded window of a range at the pinned cut (SHARD-v2 R57 §3, ix-paging)
- `r60-birth`
  - a fork of a parked database references every owner database its trail names before its child's catalog is durable (SHARD-v2 R60 P1 §6, §8)
- `r60-dprime`
  - a root's image prunes a composed merge exactly when its head shows the merge finished, so the writer and every replay prune alike (SHARD-v2 R60 P1 §3)
  - every owner folds home's CarriesFolded as a control section, on the live head and on replay alike (SHARD-v2 R60 P1 K-a)
  - an absorbed entry at or below the settled Place is folded into the own entry at its coordinate, never pruned (SHARD-v2 R60 P1 K-a)
  - D′'s replay fixes its stream at F′ from its birth succession before any frame folds (SHARD-v2 R60 RV2, A6)
  - D′'s birth starts a new restore chain whose first mark is (C, F′), with F′ above C (SHARD-v2 R60 RV2, §3)
  - F′ is read only off a declared-loss birth recording exactly its succession mark (SHARD-v2 R60 RV2)
  - D′ carries every live cursor hold of the lost database at or below C, and none above it (SHARD-v2 R60 §3, R62)
  - a collection pass drives the retired owners of a lost home this database succeeds to disposal before it certifies the history floor (SHARD-v2 R60 §2 H5, R1)
  - only a successor of a lost home drives disposals, and N = 1 reads nothing (SHARD-v2 R60 §2 H5)
  - every due owner is driven through the one disposal path every ended database takes (SHARD-v2 R60 §2 H5, R1)
  - the successor's history floor receipt waits on every retired owner's published disposal receipt, its leases past (SHARD-v2 R60 §2 H5, R1)
  - the selected lineage checks every retired member against the folded predecessor before disposal certification
- `r79-applied`
  - placed Exact Applied opens through the installed verifier
- `r79-certified-fork`
  - the fork wire admits exactly one parent proof and opens a certificate at its version
  - the adoption certificate agrees with the request's incarnation and version
  - the placed fork shares the writer's staging path and composes at the certified cut
  - the fork reply binds the signed parent version and incarnation
- `r79-lineage-head`
  - the child's birth CAS retains the predecessor certificate alongside the original birth (R79 §3.5)
  - the log retains the first placement Mark once and compares its bytes only (SHARD-v2 seam F1)
  - the birth certificate is verified at the signed parent's exact cut (R79 §6)
- `reaction-custody`
  - an owner's append projects each frame's own share against the enrollments its custody root holds at that frame's record offset (SHARD-v2 R73)
  - a covered sibling custody slot ends its armed wake at the pool or re-arms its uncovered work in the same append (SHARD-v2 R73)
  - the in-memory owner append stages every frame's reactions on a copy and refuses a stale cursor before any of it commits (SHARD-v2 R73)
  - a participant's copy covers its custody slots without the guard, and the owner's own decision guards its cursor unless a held participant's slot holds the firing (SHARD-v2 R73, §4 X4)
  - the shard owner projects its resolved row effects without a sole-owner check (SHARD-v2 R73)
  - no sole-owner refusal of a split member place survives in the matcher (SHARD-v2 R73, R57 §1)
  - a sibling custody slot is covered through the cursor, and a handed slot reconciles to the firing generation and the maximum observed position (SHARD-v2 R73)
  - the hot-home replay resolves a synthetic reaction address by its member place's custody (SHARD-v2 R73)
  - custody is cell-scoped: an owner observes the changes of its own cells, a split place included, and an enrollment only the changes ordered after it (SHARD-v2 R73, R57 §1)
  - a covered sibling applies the existing R63 slot transition (SHARD-v2 R73)
  - a database of shards stages a part carrying reaction edits only over a durable deadline index (SHARD-v2 R73, R37)
  - a database of shards publishes a terminal carrying reaction edits only over a durable deadline index (SHARD-v2 R73, R37)
  - reaction edits require a durable deadline index (SHARD-v2 R73)
  - a publication across owners carrying reaction edits requires the publisher's unrestricted read authority, as inline Submit (SHARD-v2 R73, R37)
  - no sharded Stage or Publish refuses reaction edits for want of custody owners (SHARD-v2 R73, R37, R57 §7)
  - a split reaction place's due is verified at the custodian whose slot holds its event, listed from it alone, and spurious only where no custodian holds it (SHARD-v2 R73)
  - a split reaction place's due fires at the custodian whose slot holds its event, armed or fired, and where none does its firing ended quietly (SHARD-v2 R73)
  - a custodian holds a due's event only where its slot holds that event armed or fired and pending (SHARD-v2 R73)
  - a custody slot answers a pending firing only while it holds the cursor's firing fired and unconsumed (SHARD-v2 R73)
  - the in-memory custody records a checkpoint at each decision that changes it, and restores the checkpoint at the cut once per marker (SHARD-v2 R73, R60 §4)
  - an enrollment applied at or below the cut that the checkpoint there does not record marks the restore basis unrecorded (SHARD-v2 R73, R60 §4)
  - an erase that names no row wakes each interest whose selection holds a row it ends, at the erase's version, in the owner's custody (SHARD-v2 R73, §5.1 K6, R52)
- `receipt-extension`
  - Applied carries the critical receipt extension as bytes at tag 14
- `remote-port`
  - a follower opens only a read-only shard connection in its own pool
  - a shard writer certificate names a current pool member before the front checks its seat
  - the shard ALPN passes only an admitted certificate to the shard handler
  - the host forwards the installed shard peers to the common listener
- `scope-due-pending-purge`
  - a missing or unreadable purge receipt waits before Home wakes
  - advance replaces an unclaimed occurrence only with an earlier one
  - an advance while claimed sets the rearmed bit before the claim can retire
  - a rearmed scope claim retimes to now
  - waiting does not add a failure
  - pending purge and deferral end the claim without failing or dropping a concurrent advance
  - a Later outcome also honors an advance while claiming
  - scope arming uses advance
- `scope-rearm-on-settlement-input`
  - SJ5 every published shard input rechecks the receipt
  - SJ5 checkpoint discharge and key settlement both recheck after keys publish
  - SJ5 retirement carries the closed anchors from before its published frontier
- `scope-root-settlement`
  - SJ6 a compaction completes after checking Home's listed root again
- `shard-dynamic-family-witness`
  - a dynamic family witness is judged over its owners, never at home's head alone (R86)
  - clock-only expiry across owners is judged at the caller's admitted instant (R86)
  - the family window route also handles witnesses with multiple membership groups (R86)
  - a placed summary over dynamic families is eligible beside a membership group (R86)
- `shard-kept-totals`
  - a shard database confirms each kept total under its own database name (SHARD-v2 ix-guard, R28)
  - the carry settles only once every shard database confirmed every kept total (SHARD-v2 ix-guard, R28)
  - a purge is pending until every shard database confirmed the totals the erase kept (SHARD-v2 ix-guard, R28)
  - the carry check asks every shard database the entry names
  - a kept-total follow-up confirms the totals of the shards whose writers run with the issuer's (SHARD-v2 ix-guard, R28, R53)
  - a shard that confirms records its totals among the erase's progress records
  - a claimed follow-up confirms owed carries on the named remote shard (SHARD-v2 ix-guard, R28)
  - a head's carries of some places are its kept counts at those places (SHARD-v2 ix-guard, R28, V8)
  - a handed carry replaces the receiver's stale counts at the moved places and only those (SHARD-v2 ix-guard, R28, V8)
  - a head's epoch sets of some places are those it holds at them, each whole (SHARD-v2 ix-stats, R27)
  - a handed epoch set replaces the receiver's stale sets at the moved places and only those (SHARD-v2 ix-stats, R27)
  - a handed epoch set is installed only at a moved place (SHARD-v2 ix-stats, R27)
  - an absorbed text partial is set under its origin, so a replayed handoff never adds it twice (SHARD-v2 R57 §3.1)
- `shard-lanes`
  - each turn of run resumes the lanes while a runtime runs
- `shard-seat`
  - split and merge are operator-only: the client-facing cell.v1 carries neither
  - production starts the shards through the one constructor, from the count placement names
  - the seated writer starts no shard runtime but through start_shards_with
  - N = 1 starts nothing: no count above one, no runtime
  - start_shards_with asks the writer's plane to start
- `sharded-serving`
  - at one shard a query is admitted on today's path, across shards only through admit_sharded
  - a read across shards routes its statements, every shard for a read held for any statement, and is admitted at the selected cuts
  - a writer's read across shards answers at the version fresh answered, every part at its own cut at or below it
  - each part reads at its own last batch at or below the read's version
  - the read's cut is its version at the latest part time, taken at the provable version where the version is above it
  - every part is admitted at its own cut
  - a statement that is not a query routes to every shard, a query to its scans' places, and no shard to home
  - a stream contributes only versions above its birth
  - the feed's progress is the least completeness of its streams and bounds every page
  - a page holds at most limit versions, its cursor the last version it emitted where more remain
  - a part emits every write of a key no earlier part of the version emitted, and only then marks its keys
  - at one shard the feed is today's change page, across shards the merged feed
  - the merged feed reads every shard at one fresh version, each stream above its birth and complete through it
- `sql-pinned-capture`
  - a read across shards pins every owner it touches at the version it answers at (SHARD-v2 ix-cut)
  - a session write's read across shards carries the pins its basis took (SHARD-v2 ix-cut)
  - a follower's cut is held by a read lease at the cut's version over every owner it reads (SHARD-v2 ix-cut)
  - a follower owner's pin is held while its read lease is (SHARD-v2 ix-cut)
  - a follower's read across shards takes its lease at home before it is admitted (SHARD-v2 ix-cut)
  - a followed pool handle takes its port to home when it is opened (SHARD-v2 ix-interface 2)
  - a read follower process hands its pool reads the port to home (SHARD-v2 ix-interface 2)
  - a follower's port to home is set at most once, so an attach that races another is a no-op (SHARD-v2 ix-interface 2)
  - a handle that holds its port to home asks for no second (SHARD-v2 ix-interface 2)
  - a read of a followed handle attaches its port to home once placement places a shard, without reopening it (SHARD-v2 ix-interface 2)
- `staged-publication`
  - a protected sharded Stage hands the shard runtime its registrations and the marks its units were checked open under (SHARD-v2 R37, R56 K3, K9)
- `strict-scan-producer`
  - R105 a placed strict scan certifies its completed physical window
- `sub-reader-common-to`
  - SR1 a pinned historical cut after a merge has the giver and exact requested certificate
- `typed-place`
  - a point read or scan of a placed table reads each owner at one pinned cut and keeps the places that owner owned at it (SHARD-v2 typed place_by)
  - a read of a placed table's index sections that is not ranked reads each owner's, never home's head alone (SHARD-v2 typed place_by, R30)
- `write-kinds`
  - the shard plane seals a durable receipt through shard_seal

### MOVED base lifecycle, wire, and custody

- `answer-guard` · the database publishes the held ranges and seals only their authenticated address · `rust/crates/database/src/read_tokens.rs`
- `witnessed-assignment` · a witnessed time steps past the pipeline's predecessor · `rust/crates/writer/src/speculation.rs`
- `suspension` · the cold restore checks suspension against the head it will replace · `rust/crates/cell/src/lifecycle/acts/verbs.rs`
- `terminal-successor` · Heads delivers the cut time from the same head observation · `rust/crates/cell/src/head_evidence.rs`
- `terminal-successor` · pool adoption reads the logical birth version from the checked source fold · `rust/crates/cell/src/lifecycle/seats.rs`
- `edep-wire-cutover` · D5 oneof preserves scalar presence · `rust/proto/rtdb.data.v1.proto`
- `typed-place-hint` · Home and cell zero are distinct in the Place response (R87 R91) · `rust/proto/rtdb.data.v1.proto`
- `typed-place-hint` · the Place call checks the database binding before returning a hint (R87 R91) · `rust/crates/adapter-server/src/data/service.rs`
- `typed-place-hint` · the place hint rechecks the caller around the catalog capture (R87 R91) · `rust/crates/adapter-server/src/data/adapter.rs`
- `typed-place-hint` · the hint derives the base row cell from one catalog (R87 R91) · `rust/crates/tx/src/typed/placer.rs`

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

### GONE-WITH-MECHANISM additional placed bindings

- `cursor-hold`
  - a version only a remote owner holds is bounded by the retained certified cut, not by this head
  - every owner is covered before the pin is ordered (SHARD-v2 R62)
  - its time is the version line's time across the owners where the runtime resolved one
  - the cover is held until the ordered pin is installed on every owner
  - the cursor cover owns its retention until the ordered hold is installed
- `cut-verifier`
  - a fork birth's placed parent certificate is judged only by the installed cut verifier and refused typed without one
  - an in-place restore receipt is checked with the installed cut verifier, never a named implementation
- `database-runtime`
  - a selected one-stream database uses the base writer and preserves the base lifecycle effects
  - followed serving uses one selected runtime capture for its owner heads and certificate frames
- `erase-follow-up-dues`
  - a follow-up's owners are read from home's placement, the one the entry's shard databases were read from (SHARD-v2 R52, R53)
  - a kept-total confirmation is owed for each shard database the entry names, none at N = 1 (SHARD-v2 ix-guard, R28, R53)
  - a mask fence is owed for each shard database an erase by unit names, none at N = 1 (SHARD-v2 R52, R53)
  - the writer that writes an erase's ledger entry arms each follow-up it owes as a due of the issuer targeted at its owner (SHARD-v2 R52, R53)
- `first-split`
  - the node runs scope work through a current writer (R87 C.3)
- `floor-evidence`
  - collection certifies only with current epoch evidence for every required owner (SHARD-v2 R1)
  - collection passes the shards' evidence to the confirmed pass (SHARD-v2 R1)
  - the cell hands each shard's evidence, epoch and position as they are, to collection (SHARD-v2 R1)
- `floor-raise`
  - a database of shards raises through the sharded path and the global gating raise, never a bare append (SHARD-v2 A13, A21)
- `fold-meta`
  - the control families include the staging root edit alongside the existing fork and retention controls
- `held-copy-subject-erase`
  - no subject erase masks, purges or refuses a held copy: the first split names each file's table to the selector (R75, SHARD-v2 §5.1 K3, X12)
- `hold-issuer-handoff`
  - U6 a coordinated hold passes the injected civil clock to the fence (§2.10-H.19 U6)
- `hold-undone-everywhere`
  - G10 an undone placed incarnation's owners are read by the certified owner reader, never from the roots its root lists (§2.10-H.19 G10, H.3)
- `kept-settlement`
  - an owner's share carries its corrections in the encoded record and restores them on decode (SHARD-v2 R51)
- `kept-versioned`
  - a fork child's kept counts are the parent's partial as of the cut, superseded entries excluded (SHARD-v2 R60 P1 K2)
- `mark-fold-inputs`
  - a database never placed folds no placed tables (R79 CR8)
- `multi-replay`
  - the continued replay checks the overlap and handles trim before applying a suffix
- `multiplexed-replay`
  - a stream's index reads the frame's version from its own header and pushes it on its own stream
- `named-floor`
  - a new hold an owner refuses as retired is released, so no record outlives a refused admission (R76)
  - a release frees every owner before it answers (R76)
- `owned-mask`
  - the critical-format predicate uses the same admitted schema decision as encoding
- `owner-catalog-maintenance`
  - a job planned at a shard's root is published into that shard's catalog by its writer, never home's (SHARD-v2 §2, §5.1 K11)
- `owner-mask-fence`
  - a certified follower's shard reads reach home through its port and admit every folded owner under its read admission's committed mask (SHARD-v2 R52, ix-placeset)
  - a fired mask-fence due fences the owners on the writer this node holds and records each witness (SHARD-v2 R52, R53)
  - a mask-fence due is owed until its owner's own database recorded the witness (SHARD-v2 R52, R53)
- `pin-floor`
  - pin_cut at one shard is home's single part over the writer's pinned state
- `placed-typed-reads`
  - a stream's touch is kept only through the cell's history owner (SHARD-v2 typed reads)
  - a touch belongs to its cell's original owner or the current owner of proven carried history (SHARD-v2 R61)
  - adopted addresses can supply commits before the adoption without extending the event window (SHARD-v2 R61)
  - an owner's section entry names its place and is kept only where that owner owned it at the cut (SHARD-v2 typed reads, R30)
  - an owner's sections are kept to the places it owned at the cut before any merge (SHARD-v2 typed reads, R30)
  - the window's ends and every touch's time are the version line's, not a stream's (SHARD-v2 typed reads, R36)
- `pool-due-move`
  - a move carries every undisposed owner's pool
  - the sealed cut supplies the physical shard database subjects
- `r60-birth`
  - a birth's kept counts sum each listing's partial as of u, never its head view (SHARD-v2 R60 P1 §4, K2)
- `r60-fork-paths`
  - a cold fork of a root placing owners resolves its cut exact on the version line over every root it lists (SHARD-v2 R60 P1 §8)
  - a filtered fork of a database of shards composes first and selects over the composed head (SHARD-v2 R60 P1 §4)
  - a fork pin of a database of shards is appended by home's writer through the shard runtime, after the checks a pin at N = 1 makes (SHARD-v2 R60 S1)
  - a fork point of a database of shards below home's history floor is refused before any flush (SHARD-v2 R60 S1)
- `r79-applied`
  - base serving forwards the evidenced zero-query head's roster beneath its own carried certificate (R79 §3.5)
- `r79-restore-certificate`
  - a single-log restore opening is accepted only below the authenticated first Place (SHARD decision 11.1)
- `reservation-order`
  - a deciding conflict is consumed under home's lock before anything is recorded, so a ticket redeems once across concurrent requests and failover (SHARD-v2 R40, V9′)
  - a lapsed turn ends, wakes its waiters and is recorded before any ticket is admitted (SHARD-v2 R40)
  - a live turn holds the lease it was charged at its grant, never only what remains of it (SHARD-v2 R40)
  - a redemption of another incarnation's retained conflict is refused (SHARD-v2 R40)
  - a redemption refused before its turn was granted consumes nothing (SHARD-v2 R40)
  - a redemption's replay is answered before the live policy is read, and spends nothing (SHARD-v2 R40)
  - a reservation is issued and lapsed on the judged instant of the call (SHARD-v2 R40)
  - a reservation sequence is issued only below the durable lease bound (SHARD-v2 R40, V9′)
  - a resumed home charges each restored turn the lease its grant was charged, which a Redeemed record carries (SHARD-v2 R40)
  - a settled attempt's turn is recorded ended (SHARD-v2 R40)
  - an ordered decision is admitted and its lapsed turns ended on the judged instant of the call (SHARD-v2 R40)
  - at N > 1 fresh admission refuses a ticket at or below the journal's restore fence as reservation-restored (SHARD-v2 R60 §3)
  - every owner's decision that carries a turn is ordered by home's one reservation sequence (SHARD-v2 R40)
  - home charges every fresh grant against both stocks of the live policy, judged under its lock against every live turn, records in flight included (SHARD-v2 R40)
  - the book is replayed from the turns the log's records hold live, never dropped (SHARD-v2 R40, V9′)
  - the book resumes above the newest durable lease bound (SHARD-v2 R40, V9′)
- `restore-scales`
  - a database of shards served here rewinds in place to the version asked, before the one-log head check (SHARD-v2 R60 §4)
  - a restore in place of shards keeps the writer's epoch and names the marker's home LSN on its receipt (SHARD-v2 R60 S7)
  - an in-place restore uses the observed writer epoch to assemble the receipt (SHARD-v2 R60 S7)
- `scoped-erase`
  - SJ2 a folded clear advances the earlier appointment for this owner
  - SJ2 a never-placed owner arms no compaction
  - SJ2 the compaction names the durable closure of an owned unit
  - a compaction waits for its erase's purge receipt before anything is woken for it (SHARD-v2 §2, R1, R56)
  - a job with work left asks again at the instant it comes due, or at the escalation ceiling, and never reports done (SHARD-v2 §5.1 R56)
- `shard-flush-erasure`
  - a database of shards finishes its owed erase entry before a flush and waits on no member's resolution (SHARD-v2 R52, §5.1 K12)
  - a ledger read hands its erasures and mark to the shards' flushes, and only where the database is sharded
- `shard-lifecycle-guard`
  - a never-flushed loss whose log places a cell past its birth is refused successor-unrooted, retryably, before its successor root is written; a reservation event places nothing (SHARD-v2 R60 H3, G2)
  - a suffix Prepare or other placed record selects composed loss before the suffix admission can be discarded (SHARD decision 6, R60 H3, G2)
  - a suffix-only placed admission without Prepare follows the original checkpoint (SHARD decision 6, R60 H3, G2)
  - only admitted placed lazy families select shard (seam decisions 5, 16 Q2 and 17 Q3)
  - the lost head's placement is the checkpoint's plus the placement records its log holds past it, and a database never placed has the N = 1 successor (SHARD-v2 R60 H3, G2)
- `shard-routers`
  - a database of shards retires its routers through its shards (SHARD-v2 ix-routers I3)
  - a node that runs a shard records its witness among the erase's progress records, which its owner's follow-up due reads (SHARD-v2 ix-routers I3)
  - a node that runs a shard reports every witness it still owes, read from the ledger and the progress records, so a restart loses none (SHARD-v2 ix-routers I3)
  - a shard database retires its models only once its punctures are logged (SHARD-v2 ix-routers I3)
- `shard-runtime`
  - run routes to the shard writers only while a runtime runs
- `sharded-serving`
  - each stream is read in its owned window and the streams are merged by version
- `share-row-addresses`
  - an encoded share carries its row addresses and a decoded one restores them (fd-cursor 394d9647cf, SHARD-v2 R61)
- `shared-reach`
  - a database of shards is judged by the authenticated admission of its newest root (SHARD-v2 §2, K11)
  - a placed database cannot wake a cold aligned history writer
  - the placed collection floor awaits the matching signed time
- `sql-pinned-capture`
  - a database whose placement places no shard gets no port to home (SHARD-v2 ix-interface 2)
  - an owner's pin is held only while the cut's lease and the part's both are (SHARD-v2 ix-cut)
- `strict-scan-producer`
  - R105 reuse requires the predecessor's unchanged Mark and trail opening
- `timed-global`
  - a transaction's entry is its metadata and placed qualifier sections, then its TxBatch, and nothing else

### GONE-WITH-MECHANISM additional placed bindings

- `birth-deadlines`
  - a child born where owners other than home held cells at u composes its deadline state from every listing; N = 1 takes the parent's log alone (SHARD-v2 R60 P1 §4, seam D)
- `bound-judge`
  - a live shard deletes its bound rows as it folds the definition at its version (R59 and R87 §2.7.1)
  - a replayed shard deletes its bound rows as it folds the definition at its version (R59 and R87 §2.7.1)
- `database-runtime`
  - replay resolves the interpreter through the catalog selector
  - the followed bundle captures the checked prefix on the original replica task
  - the replica reader revalidates the catalog generation around the prefix capture
- `family-subjects`
  - MR admits each certified owner page with the current grant and family mask
  - MR checks the physical pool and live history floor of every certified owner
  - MR checks the selected physical database's floor before opening a certified page
- `first-split-live-scan`
  - writable reopen uses recorded Prepare capacity (SHARD decision 10)
- `multi-replay`
  - an unadmitted image cannot publish placed references
- `placed-evidence-carrier`
  - a loss successor's surviving version is read where its parent certificate is admitted (SHARD decision 1)
  - fork admission opens the carried parent certificate before any decision on it (SHARD decision 1)
- `r79-certified-fork`
  - fork evidence is issued through the parent's selected lifecycle
- `r79-restore-certificate`
  - in-place rewind admission uses the full certificate rather than a standalone seal
  - the durable restore receipt carries the runtime's certificate (R79 §3.5)
- `read-reply-edep`
  - R103 the selected owner cut is recorded before checking for erased inputs
- `shard-due-route`
  - a captured deadline lookup passes the captured Home head to the holder judgment
- `shard-routers`
  - a router change on a database of shards is ordered by the shard that owns the place (SHARD-v2 ix-routers I3)
  - a router follow-up asks the writer to retire for every member (SHARD-v2 ix-routers I3)
  - an erase's router follow-up retires for the issuer and every shard database the ledger entry names (SHARD-v2 ix-routers I3, R52)
- `stream-order`
  - a stream's index refuses a frame not above its last in both coordinates
- `unit-lineage-attach`
  - LW the selected owner reads at the supplied candidate position inside its window

### MOVED base bindings

- `change-feed` · a family advance invalidates live change delivery and the idle wait under the original baseline · `rust/crates/adapter-server/src/data/adapter/change_feed.rs`
- `change-feed` · a local slot requires its original table visibility and an absent image · `rust/crates/database/src/feeds/adapter_changes.rs`
- `change-feed` · a routed marker requires a whole table read and scope and has no competing row image · `rust/crates/database/src/feeds/adapter_changes.rs`
- `change-feed` · an owner page that stops early bounds the positioned feed before image materialization · `rust/crates/database/src/feeds/adapter_changes.rs`
- `change-feed` · the positioned feed scans signed Home addresses from its inclusive receipt with bounded work · `rust/crates/database/src/feeds/adapter_changes.rs`
- `change-feed` · the signed address supplies a missing event only for its owner table and admitted reader · `rust/crates/database/src/feeds/adapter_changes.rs`
- `change-feed` · the single-owner writer admits cursor pins at a retained cut against fresh keeper time · `rust/crates/writer/src/pipeline/backup.rs`
- `change-feed` · the writer orders cursor enrollment on its own task · `rust/crates/writer/src/pipeline/writer/ports.rs`
- `database-runtime` · only the authenticated opening selects the factory · `rust/crates/writer/src/runtime.rs`
- `drop-deadline` · the control process's desk takes the deployment's stated legal erasure bound (K11) · `rust/crates/host/src/control.rs`
- `erase-retirement` · the collector reads an archived receipt and publishes the retirement before deleting its entry · `rust/crates/erasure/src/passes/collection/erase_retirement.rs`
- `fork-filter-opening` · custody verifies the singleton birth at the genesis position · `rust/crates/adapter-server/src/protocol/seal_evidence.rs`
- `fork-filter-opening` · public birth evidence only copies the checked opening and seal · `rust/crates/adapter-server/src/protocol/seal_evidence.rs`
- `hold-private-rewind` · G10 G11 a settled member's capture, a rewinding one's base included, covers its undone intervals (§2.10-H.19 G11 step 3) · `rust/crates/writer/src/pipeline/erasure/hold.rs`
- `hold-undone-everywhere` · G10 every settled descendant member's undone intervals are captured over its retained history at its settled cut (§2.10-H.19 G10) · `rust/crates/writer/src/pipeline/erasure/hold.rs`
- `hold-undone-everywhere` · G10 the issuer's undone intervals are captured as before (§2.10-H.19 G10) · `rust/crates/writer/src/pipeline/erasure/hold.rs`
- `page-successors` · the final owed set retains failed, unfinished, recovery, retirement and staging work · `rust/crates/erasure/src/passes/erasure.rs`
- `shard-routers` · a router follow-up stays owed until the Home retirement witness is recorded · `rust/crates/cell/src/node_dues.rs`

### MOVED base bindings

- `certified-read-index` · a certified replica read admits the live floor and family closure and must apply and select its exact cut · `rust/crates/database/src/serving.rs`
- `cut-coordinate-ports` · receipt and restore project a version through the writer's stream map · `rust/crates/writer/src/pipeline/cut_evidence.rs`
- `due-coordinates` · fired discovery returns the owner of the verified slot (R82) · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `edep-wire-cutover` · D5 admits only matching cut and dependency openings · `rust/crates/adapter-api/src/evidence/edep.rs`
- `erased-units` · local member resolution uses ordered apply or a scoped derived erase and marks the result (R56 K12) moves to local member resolution uses ordered apply and marks the result (R56 K12) · `rust/crates/writer/src/pipeline/erasure.rs`
  The scoped derived-erase branch is GONE-WITH-MECHANISM.
  The local pending-erase loop, ordered apply, stage discard and ledger mark stay bound.
- The placed `OwnerReader` branch and continuation to another owner part are GONE-WITH-MECHANISM.
  The hosted family page still binds the table scan, admitted cut and exclusive keyset through the single-log reader and returned cursor.
- The scoped head's R79 placed opening and nonempty placement evidence are GONE-WITH-MECHANISM.
  The v15 predecessor opening keeps the two empty slots, and both base evidence slots are encoded and decoded in order.
- The placed fork image arm and collection wrapper are GONE-WITH-MECHANISM.
  Terminal fork bounds and reconciliation before loss release stay bound.
- `erased-units` · opening the minting cell reads only the captured catalog · `rust/crates/adapter-server/src/data/adapter.rs`
- `fired-row-dues` · pending due disclosure uses the selected owner image and its captured reader scope · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `fired-row-dues` · unrestricted pending dues check the captured Home row without requiring a declaration · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `fork-filter-opening` · fork request reserves the retired filter fields and carries typed filter entries · `rust/proto/rtdb.cell.v1.proto`
- `hold-fork-issuer-commits` · G2 a fork issues a hold as the founder does, at N = 1 (§2.10-H.19 G2) · `rust/crates/writer/src/pipeline/erasure/hold.rs`
- `home-unit-prefix` · Place computes the advertised prefix before encoding the optional row cell (HP-4) · `rust/crates/adapter-server/src/data/service.rs`
- `page-successors` · a failing pass retains previous unresolved erases and every unprocessed position · `rust/crates/erasure/src/passes/erasure.rs`
- `pending-dues-scope` · a due fired by a suspended write's armed deadline obeys the same coordinate window (R78) · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `pending-dues-scope` · a due outside the scope's coordinate window is skipped before it is judged (R78) · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `pending-dues-scope` · a pending selection binds its owner, and a watermark with it (R78) · `rust/crates/adapter-server/src/cell/heads/route/row_deadlines.rs`
- `pending-dues-scope` · a snapshot checks the visibility of each pending home slot before keeping it · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `pending-dues-scope` · pending dues authorize the captured row before collecting a page · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `pending-dues-scope` · suspended pending dues authorize the captured row before collecting a page · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `read-consistency` · a head read is captured only after the writer confirms it; a replica read only once its cut is applied · `rust/crates/database/src/serving.rs`
- `read-consistency` · a speculative read admits its position and family closure and passes the generation to delivery · `rust/crates/database/src/serving.rs`
- `shard-due-route` · the captured never-placed head resolves ordinary and reaction deadlines to home · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `shard-routers` · a model is retired only once the erase purged its stored copy (SHARD-v2 ix-routers I3) · `rust/crates/writer/src/pipeline/writer.rs`
- `tenure-fences` · the fence page captures one committed home head (R84 Section 3.1) · `rust/crates/database/src/serving.rs`

### GONE-WITH-MECHANISM additional placed bindings

- `erase-follow-up-dues`
  - a follow-up is owed by the shard whose stream lives in the database, else home, and is unsharded at N = 1 (SHARD-v2 R52, R53)
- `hold-capture-large`
  - H.15.7 a live issuer version is never captured before the allocation: it is read at the grant (§2.10-H.15.7, H.2.4)
- `keyed-changes`
  - the Cell publishes the certified fork birth after the selected runtime admits the image (R74)
- `multi-replay`
  - a home replay hands back the aligned map at the highest version any stream holds, saturated at the frame's position
  - the hand-back is installed after the frame is pushed on its stream, and a one-stream replay keeps its fixed map
- `named-global-stream`
  - an empty page waits for Home to apply even without outer writer progress (SHARD-v2 A21, R94)
- `owned-mask`
  - the critical catalog section is length framed inside the top digest
- `owner-mask-fence`
  - the pass claims its whole family window, holding, clear and retired, durably before its first rewrite, and records its work under the same pass (SHARD-v2 R53)
- `placed-typed-reads`
  - the registry and data owner cut stays held through answer projection (R43)
- `reader-refuses-below-cutover-floor`
  - A read-only or sealed opener computes the checked floor before answering
  - Read admission keeps the greater of the durable and checked floors
- `hold-capture-givers`
  - H.2.4 a placed issuer's givers are captured with the descendants, before the allocation (§2.10-H.2.4, H.14, H.15.0)
- `kept-versioned`
  - a head that never carried writes no versioned-carries snapshot, so N = 1 bytes are unchanged (SHARD-v2 R60 P1 K2, §8)
- `r60-fork-paths`
  - a shared and a filtered birth compose before they read home's root (SHARD-v2 R60 P1 §4)

### MOVED base bindings

- `cut-certificate` · a critical frame cannot be returned as aligned Exact evidence · `rust/crates/database/src/serving.rs`
- `database-runtime` · a parked move resolves the floor through the reader selected at the checked source opening · `rust/crates/cell/src/lifecycle/seats.rs`
- `erase-follow-up-dues` · the issuer arms Home router retirement for a ledger entry naming a router model · `rust/crates/writer/src/pipeline/erasure.rs`
- `expiry-folded-total` · compaction combines an exact count per place strictly below the floor · `rust/crates/fold-persisted/src/history/erasure.rs`
- `fold-subfolds` · fork carries shared state at its selected cut and starts local state fresh · `rust/crates/fold-persisted/src/history/fork_child.rs`
- `fork-filter-opening` · fork admission constructs the filter before returning the decoded order · `rust/crates/adapter-server/src/protocol/decode/cell.rs`
- `hold-close-due` · A hold-close visit reparks a transient seat and retries only an unreachable Home · `rust/crates/cell/src/node_dues.rs`
- `hold-close-due` · a one-log hold close leaves no placed fence work · `rust/crates/cell/src/node_dues.rs`
- `home-unit-prefix` · Place publishes the prefix from the same authorized cell capture (HP-4) · `rust/crates/adapter-server/src/data/service.rs`
- `inherited-restore` · a scoped head encodes birth and restore evidence slots · `rust/crates/log/src/scoped_head.rs`
- `inherited-restore` · the scoped codec writes evidence in the same birth then restores order · `rust/crates/log/src/scoped_head.rs`
- `lifecycle-receipts` · the due runner uses the named Cell code when its extension is missing · `rust/crates/cell-due/src/due_runner/firing.rs`
- `lost-roots` · a fresh lost head waits on the release marker · `rust/crates/erasure/src/passes/collection.rs`
- `owner-mask-fence` · the pass publishes landed work before the separate settlement and audit (SHARD-v2 R53) · `rust/crates/erasure/src/passes/erasure.rs`
- `pin-floor` · the history floor keeps the oldest live pin and the reaction lane hold · `rust/crates/writer/src/pipeline/fork.rs`
- `pool-due-move` · a move stages source timers and row deadlines before adopting · `rust/crates/cell/src/lifecycle/seats.rs`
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
- `restorable-floor` · the readback takes the head and annex from the requested database key · `rust/crates/log/src/scoped_head.rs`
- `restore-receipt-coordinates` · the ordinary cold receipt requires successor epoch, exact source and signed marker · `rust/crates/adapter-server/src/verbs/lifecycle.rs`
- `shard-due-route` · a held or registered Home owns its row deadline slots · `rust/crates/cell/src/node_dues.rs`
- `shard-lifecycle-guard` · a loss successor of a Fork or Empty durable point passes the lost log through the unplaced proof before its successor root is written (SHARD-v2 R60 H3) · `rust/crates/cell/src/lifecycle/seats.rs`
- `shard-records` · replay refuses a shard record one stream never appends before its witness folds · `rust/crates/tx/src/replay.rs`
- `sub-reader-common-to` · SR1 cap the read at through · `rust/crates/adapter-server/src/data/adapter.rs`
- `tenure-fences` · a fence birth enrolls before the cold head is published (R84 F5) · `rust/crates/cell/src/lifecycle/seats.rs`
- `terminal-disposal` · erasure rewrites and judges punctures against the ledger deadline even on held roots · `rust/crates/erasure/src/passes/erasure.rs`
- `write-kinds` · the actor seals a durable receipt between submissions · `rust/crates/writer/src/pipeline/writer.rs`

### GONE-WITH-MECHANISM additional placed bindings

- `inherited-fold`
  - an unplaced writer folds the blocks its fork inherited right after it installs its writer, before its open returns and so before any write is admitted (SHARD-v2 R59)
- `mark-admission`
  - a certified replica reads home’s head basis under a head certificate (R79 §3.5)

### MOVED base bindings

- `database-runtime` · seated and cold ordinary forks use the checked lifecycle · `rust/crates/cell/src/lifecycle/seats/fork.rs`
- `family-subjects` · the family page admits the explicit ceiling before reading its history · `rust/crates/database/src/serving/family_member.rs`
- `floor-evidence` · one-log collection uses the checked head without owner evidence · `rust/crates/writer/src/pipeline/flush.rs`
- `restorable-floor` · awake collection waits for the raise and passes its returned head · `rust/crates/writer/src/pipeline/flush.rs`
- `frame-address` · a genesis frame is sealed under home's aligned coordinates · `rust/crates/tx/src/log_entry.rs`
- `hold-private-rewind` · G11 a pending private rewind is captured from its base's registered retained root, never waiting on exposure or the restorer (§2.10-H.19 G11 step 3) · `rust/crates/writer/src/pipeline/erasure/hold.rs`
- `inherited-restore` · every successful head reports its floor · `rust/crates/adapter-server/src/cell/heads.rs`
- `multi-replay` · writer activation follows replay and an epoch check · `rust/crates/writer/src/pipeline/seat.rs`
- `owner-edep` · R103 a read joins the owner value at its cut with the admitted mask · `rust/crates/database/src/read_capture.rs`
- `owner-page-mark` · the aligned writer resumes at or above the durable Mark floor · `rust/crates/writer/src/pipeline/seat.rs`
- `read-reply-edep` · R103 a refused point read has already observed its cut and mask · `rust/crates/database/src/feeds/adapter_read.rs`
- `read-reply-edep` · R103 census status and page carry the admitted maximum · `rust/crates/adapter-server/src/data/service.rs`
- `read-reply-edep` · R103 embedded census pages and refusals use the same report · `rust/crates/typed-memory/src/memory/place_census.rs`
- `receipt-handoff` · the receipt flag is not encoded, so every record a log holds decodes it clear · `rust/crates/tx/src/transact/outcome.rs`
- `restore-scales` · floor projection compares the requested version against the applied version frontier · `rust/crates/writer/src/pipeline/fork.rs`
- `restore-scales` · the writer signs the inherited version of its authenticated cold birth · `rust/crates/writer/src/pipeline/seat.rs`
- `shard-routers` · a router follow-up is owed only once the erase reached what it waits on (SHARD-v2 ix-routers I3) · `rust/crates/cell/src/node_dues.rs`
- `shard-runtime` · the writer resumes after the aligned replay version · `rust/crates/writer/src/pipeline.rs`
- `unit-lineage-attach` · LW hosted family pages scan bindings and lineage attachments under the same exclusive keyset · `rust/crates/database/src/serving/family_member.rs`

### GONE-WITH-MECHANISM inherited escrow folding

- `inherited-fold` · the inherited fold moves every owner but home's into home's by a system Xact through the writer's own serial order (SHARD-v2 R59)
- `inherited-fold` · the owners the inherited fold names are every listed owner but home (SHARD-v2 R59)
- `inherited-fold` · an owner is absent when the opening does not name it, whether it holds a block or was asked for its headroom (SHARD-v2 R59)
- `inherited-fold` · INHERITED_FOLD_ANSWER is declared rtdb.writer/inherited-fold-answer with kind Kind::Fault(FaultKind::Internal)

### C1 GONE-WITH-MECHANISM distributed transaction captures

- `funded-clock-range` · the captured write routes its first place through the shard runtime
- `funded-clock-range` · an across batch's base is home's part re-cut at the read's version
- `placed-row-keys` · an update names the places it reads and the place of the locality value it assigns
- `sql-pinned-capture` · a read across shards hands its pins to a session write's base (SHARD-v2 ix-cut)
- `sql-pinned-capture` · a read across shards opens its capture under the pins it holds (SHARD-v2 ix-cut)
- `sql-pinned-capture` · a transaction's reads across shards open every partition under the pins of its base (SHARD-v2 ix-cut)

### C1 MOVED aligned transaction captures

- `funded-clock-range` · the attachment seals its recorded reads at the original linearizable cut · `rust/crates/session/src/connection/placed_write.rs`
- `funded-clock-range` · the claim is sealed from the recorded evidence · `rust/crates/session/src/connection/placed_write.rs`
- `funded-clock-range` · the resolver uses the supplied read and the attachment resources · `rust/crates/session/src/node_runtime/database.rs`
- `funded-clock-range` · materialization looks an entity and its locality up in the same base capture · `rust/crates/resolve/src/resolver/writer_batch.rs`

### C1 GONE-WITH-MECHANISM anchor changes and placed pre-copy

- `adopted-replay` · a shard root's head opens its cut at the root's frontier
- `decision-checks-attempt` · E.9 the predecessor read checks the decision's exact freeze
- `decision-checks-attempt` · E.9 an old clear cannot clear a newer attempt
- `first-split-live-scan` · a scan registration skips units closed at the decision cut (R87 §8(b))
- `held-copy-subject-erase` · a held copy is registered, indexed and selected by its hold's unit at its source row's cell, and held state that predates it is refused, never backfilled: a held copy's units register at its source row's cell, every other put at its own row's cell (K3, R57 §6)
- `hold-capture-large` · U10 the run's own freeze admits its pre-copy as the run's own write (§2.10-H.19 U10)
- `hold-capture-large` · U10 only the run's own plan and freeze attempt admit an attach under a freeze (§2.10-H.19 U10, SHARD-v2 §5.1 K2)
- `hold-capture-large` · H.15.7 a pre-copy writes the decision's own copy under its deterministic key, one copy per version (§2.10-H.15.7)
- `home-unit-prefix` · registration emits no effects before the first Prepare (HP-5)
- `placed-stage-binding` · An ordered Stage checks proposal anchors even when it can answer an earlier attach receipt
- `placed-stage-binding` · Only a settled proposal closure reaches BindingClosed and a freeze parks
- `refreeze-after-clear` · E.9 each freeze retry key covers its attempt
- `same-plan-other-coordinator-refused` · E.9 F1 an identical attempt is idempotent
- `scope-compaction-erase` · SJ1 separates the retry receipts of compactions of different erases
- `scoped-erase` · every put registers each unit it lands at the owner of its cell (SHARD-v2 §5.1 K3)
- `scoped-erase` · a unit the writing owner holds no marker of at the place attaches: its anchor registers the place and the owner takes the marker, in one record (SHARD-v2 §5.1 K3)
- `scoped-erase` · an attach reads its anchor path and is refused Erased under a closure and retryably under a freeze, the run's own freeze admitting only its own pre-copy (SHARD-v2 §5.1 K2; REDESIGNED §2.10-H.19 U10: a hold's pre-copy is the run's own write)
- `scoped-erase` · a scoped erase decides only over its units' freeze standing at v − 1 and closes each anchor (SHARD-v2 §5.1 K5 X2, K6)
- `scoped-erase` · a clear clears only the named plan's freeze, standing since before its bound, of an open unit (SHARD-v2 §5.1 K4)
- `scoped-erase` · a compaction compacts only a closed unit's anchor not compacted yet (SHARD-v2 §5.1 §2)
- `scoped-erase` · a registration skips a unit whose anchor path is closed and refuses, retryably, one an erase froze (SHARD-v2 §5.1 K2, §6)
- `scoped-erase` · a registration writes the marker with it, in one record (SHARD-v2 §5.1 K3, §6)
- `scoped-erase` · an anchor change's record carries anchor changes and, for a registration, markers only (SHARD-v2 §5.1 K3, K4)

### C1 MOVED base erase and unit checks

- `erased-units` · an erase by unit closes each of its units in its own decision · `rust/crates/tx/src/transact/candidate.rs`
- `expiry-folded-total` · the family resolution applies the carry at the assigned erase cut · `rust/crates/tx/src/transact/decide/resolve.rs`
- `held-copy-subject-erase` · an ordinary write checks every unit it lands, including the units of a held row · `rust/crates/tx/src/transact/candidate.rs`

### C1 GONE-WITH-MECHANISM listed catalog roots

- `birth-compose` · a birth's child lists no shard root and owns every place (SHARD-v2 R60 P1 §4)
- `erase-shards` · retained shard roots are deduplicated by physical reference and opened through their home
- `root-of-roots-retirement` · a shard whose listed root changed retires the pages and files its older root reached (SHARD-v2 §2, K11)
- `root-of-roots-retirement` · a shard whose listed root changed retires its superseded top page (SHARD-v2 §2, K11)
- `root-of-roots-retirement` · a shard whose listed root is unchanged retires nothing (SHARD-v2 §2, K11)
- `root-of-roots-retirement` · retirement pairs the two exact published roots of each listing slot
- `shared-reach` · the one file reach of a root follows every shard root a root of roots lists (SHARD-v2 §2, K11)
- `shared-reach` · the staging a root protects follows every shard root a root of roots lists (SHARD-v2 §2, K11)
- `shared-reach` · a root of roots retires nothing any of its images reaches (SHARD-v2 §2, K11)
- `shared-reach` · the reach of a root of roots covers home's image and every listed shard image (SHARD-v2 §2, K11)

### C1 MOVED retained catalog bindings

- `anchor-table-compaction` · the top's authenticated anchor reference is a page-walk dependency · `rust/crates/fold-persisted/src/catalog/pages/codec.rs`
- `erase-shards` · the purge plans objects through each retained root of the member · `rust/crates/erasure/src/passes/erasure/plan.rs`
- `sealed-changes` · an aligned head holds the full history without a retired admission · `rust/crates/fold-persisted/src/head.rs`

### C1 GONE-WITH-MECHANISM catalog placement admission

- `home-unit-prefix` · a non-home root refuses an anchor page containing Home (HP-2)
- `multi-replay` · the required section and admission must agree before the placed codec opens it

### C1 MOVED aligned catalog checks

- `expiry-folded-total` · checkpoint compaction uses the catalog's surviving read floor · `rust/crates/fold-persisted/src/catalog/pages/root.rs`
- `multi-replay` · catalog opening refuses retired schema admission before walking references · `rust/crates/fold-persisted/src/catalog/pages/root.rs`
- `owned-mask` · the aligned baseline rejects composed merges and reads of masked files · `rust/crates/writer/src/pipeline/tests/differential.rs`

### C1 GONE-WITH-MECHANISM placed cut interpreter and carriers

- `cut-certificate` / a placed read reply that asked for evidence encodes its authenticated certificate (R79 §3.5)
- `placed-evidence-carrier` / the carrier's one byte constructor frames the bytes without reading them (seam revision R, SHARD decision 1)
- `placed-evidence-carrier` / the carrier's digest binds its tag and its bytes (N1)
- `placed-evidence-carrier` / the sealed birth keeps only the length framing of the parent certificate (SHARD decision 1)
- `placed-evidence-carrier` / base carriers hold a cut certificate or roster only as the opaque PlacedEvidence (seam revision R)

### C1 MOVED aligned cut evidence

- `cut-verifier` / a head observation is checked with the installed cut verifier, never a named implementation moves to A head observation uses the Home verifier.
- `cut-verifier` / the heads, restore chain and lifecycle replies take the verifier the composition installed moves to Head, restore-chain, fork, attach and restore replies check aligned evidence.
- The framed parent opening is now a typed refusal at `SealedBirth::decode`.

### S3E GONE-WITH-MECHANISM staged owner handoff and distributed escrow

- `stage-leases` / a Publish across owners takes the earliest deadline over every owner's part (SHARD-v2 R37, R71)
- `stage-leases` / the earliest deadline of every owner's part is carried into the one decision (SHARD-v2 R37, R71)
- `stage-leases` / a handoff carries a part's lease with its leaf, by the leaf's own encoding (SHARD-v2 R37, R71)
- `stage-leases` / a handoff charges the receiver the lease's stock with its leaf (SHARD-v2 R37, R71)
- `staged-handoff` / a handed part is authenticated against the giver's sealed leaf before it is charged or installed (SHARD-v2 R37, R57 §7)
- `staged-handoff` / a leaf of the same address under another digest at the receiver is refused, never overwritten (SHARD-v2 R37)
- `staged-handoff` / a part moves whole when any of its cells moves, and is never split (SHARD-v2 R37, R57 §7)
- `staged-handoff` / the giver retires only the parts wholly inside the moved cells, and keeps one that straddles the boundary (SHARD-v2 R37, R57 §7 step 7)
- `staged-handoff` / a receiver without the stock for the parts refuses the handoff before its Adopted (SHARD-v2 R37)
- `staged-handoff` / a handed part's rows lie in its cell span under the receiver's catalog (SHARD-v2 R37, R57 §1)
- `staged-handoff` / a handed part's body equals its unit custody (SHARD-v2 R37)
- `staged-publication` / placed Publish keeps the unit and fold-set association of each part
- `escrow-fold-merge-after-adopted` / merge composition admits every giver block file alongside the existing block files (R87 §2.7.3)
- `escrow-fold-merge-after-adopted` / a borrow reaching a bound still listing a merging giver is refused Busy from durable state (R87 §2.7.3–§2.7.4)

### C1 GONE-WITH-MECHANISM per-owner fold, binding and pinned capture

- `owner-idle-time-floor` · R96 the live feed emits only a higher time at the same cut.
  The retired predicate required a placed opening with a judge witness.
- `home-mark` · no shard lane or unsharded writer runs an idle timer.
  The placed lanes are gone. The base timer prohibition remains bound by `n1-idle-floor`.
- `placed-row-keys` · a move across shards is neither refused nor special-cased.
- `database-runtime` · followed serving does not choose owner history through the legacy writer facade.
  The routed follower and its writer facade are both gone.
- `stage-leases` · a database of shards refuses no lease at the writer: its owner enforces the cutoff at its own append.
  The Home lease admission, lapse, renewal and publication predicates are covered in `stage-leases`.

- `adopted-replay` / retaining_places keeps the transaction's metadata and every placement class
- `adopted-replay` / retaining_places keeps a group-count effect iff Home is owned
- `adopted-replay` / retaining_places keeps a put iff its row's cell is owned
- `adopted-replay` / retaining_places keeps a delete or erase iff its row's cell is owned
- `adopted-replay` / a Place effect declares its table's class for the effects after it
- `adopted-replay` / a table's class is the one declared earlier in the transaction, else the head's
- `adopted-replay` / a retained typed text transition counts into the partial of the shard that applies it and follows the transaction placement
- `adopted-replay` / a retained SQL text transition follows the SQL locality and the owner's share of the place (SHARD-v2 R57 §3.1)
- `adopted-replay` / a place's text evidence is the owner's whole where one shard owns the place and split by cell where several do (SHARD-v2 R57 §3.1)
- `adopted-replay` / a shared place's evidence keeps the records of the rows at this owner's cells (SHARD-v2 R57 §3.1)
- `binding-cross-owner` / UB2 the candidate receives the selected binding verdicts before executing
- `binding-cross-owner` / UB2 a judged binding replaces the Home marker read after checking closure
- `bound-judge` / a unique condition reaches the owners of the whole place even if its writes reach one cell
- `bound-judge` / a selectable unique condition reaches the whole place before the arm is chosen
- `bound-judge` / a shard keeps an escrowed bound's block only where its key names that shard, never by placement (SHARD-v2 R59)
- `bound-judge` / a shard folding a definition deletes exactly the parents and blocks it holds (R59 and R87 §2.7.1)
- `edep-publish-scoped-cover` / R123 a holder that closes the unit takes the admitted cover even when its row effects are empty
- `erased-units` / steady binding reads the carrier's fold before the binding-owner path
- `erased-units` / anchor closure gives vacancy and an undecided freeze parks
- `erased-units` / an ordered anchor closure records a closed binding
- `erased-units` / a shard other than home holds no marker row: it closes a unit from the ledger its erase global stamped on it (SHARD-v2 A13)
- `erased-units` / a typed submit's judge reads a unit closed by the shard's ledger as closed (SHARD-v2 A13)
- `erased-units` / a shard folds the units an erase global closes into its head's ledger at the record's version
- `erased-units` / a carrier-local binding consults an anchor only when its decoded owner is local
- `erased-units` / a binding at the numeric Home prefix needs Home anchor evidence for first attachment
- `erased-units` / a closure deletes the positive binding premise in the same fold
  Only the retired placed fold deleted a positive binding premise through `ShardPlacement::close_units`.
  The aligned fold did not maintain that premise in state.
- `escrow-parent-placed` / a parent's owner is the owner of its key cell (R87 §2.7.1)
- `funded-clock-range` / a write is anchored at its first place, at home when home owns it
- `head-decisions` / the deciding head asks its installed codec for ownership facts
- `hold-copy-owner-in-p` / H.15.0 a copy's owner is its source row's cell's owner, never C (§2.10-H.15.0, R33)
- `lazy-mask-per-unit` / LF1 the committed prefix must cover the anchor closing position
- `lazy-mask-per-unit` / LF1 the point proof uses a publisher mark covering the closing position
- `lazy-mask-per-unit` / LF1 the anchor lookup is routed at the issuer read mark
- `mark-fold-inputs` / a placed database folds its placed tables after every applied and every adopted record (R79 §3.1)
- `owner-catalog-maintenance` / a shard's removal standing is the database its stream lives in, so only that shard is throttled (SHARD-v2 §5.1 K11, X20)
- `placed-row-keys` / a share keeps a placed delete where its iid's cell lies, a home table's at Home
- `r97-shard-anchor` / R97 anchor replay requires the cell beside its digest, including a zero cell (K2, K4)
- `read-only-participant` / a typed submission's owners are those of the cells it writes and its anchor's, never of the places its guards read
- `reader-refuses-below-cutover-floor` / Exact retained cuts honor the checked marker while its floor is being published
- `receipt-handoff` / retaining_places marks the receipt elsewhere iff the applying shard does not own the anchor's first cell, keeping an earlier mark
- `row-addresses` / an address names the owner of its cell by the placement at the cut
- `row-addresses` / an exact erase receipt routes by its kept event cell and its original writer receipt
- `scoped-erase` / the captured owner's scope projection answers anchors, writing-cell markers and exact carrier bindings (SHARD-v2 §5.1 K2, K3)
- `scoped-erase` / an anchor change is kept at the owner of the anchor cell and a marker at the owner of the writing cell (SHARD-v2 §5.1 K2, K3)
- `scoped-erase` / a participant folds a scoped erase's closure at the Xact's version, with its writes (SHARD-v2 §5.1 K6, X11)
- `scoped-erase` / a scoped erase's share owes no entry of its own: home writes the one entry (SHARD-v2 §5.1 K7, X18)
- `scoped-erase` / a guard's read owners are every owner of each place it names, and every owner holding a range where it reads places it cannot name (SHARD-v2 §5.1 K5, R71)
- `shard-holder-reads` / a held copy and every index entry of it, its unit postings included, are kept together where the shard owns the cell of the copy's source row, never at their own keys' cells (SHARD-v2 R33, R57 §1, §6, R75)
- `shard-holder-reads` / a record's held copies are keyed by their storage key and located by their own source columns (SHARD-v2 R33, R75)
- `shard-holder-reads` / the owners of a record's holds are located through its copies, so a copy and its entries are ordered by one owner (SHARD-v2 R33, R75)
- `shard-holder-reads` / a hold whose source place another shard than the deciding one owns at the grant is refused as a global mixed with placed writes (SHARD-v2 R33, §5)
- `shard-holder-reads` / the owners of the held copies are the owners of their source rows' cells at the grant (SHARD-v2 R33, R57 §6)
- `shard-holder-reads` / a hold is ordered by the decision of the owner of its source place, which for an erase, a global record, is home (SHARD-v2 R33)
- `shard-holder-reads` / the event address of a held copy and of each of its entries names the cell of the copy's source row, where it lies (SHARD-v2 R61, R75)
- `shard-holder-reads` / an event address takes the held source cell before its own row's cell (SHARD-v2 R61, R75)
- `shard-holder-reads` / every routed address is given its held source cell (SHARD-v2 R61, R75)
- `shard-placement` / the placed register replacement preserves the existing cut
- `shard-routers` / a router lifecycle row is kept by every owner of a cell of its scope's place, never at home (SHARD-v2 ix-routers I3, R57 §3)
- `shard-routers` / the router rows the home-class retention kept are replaced by those the logical place retains (SHARD-v2 ix-routers I3)
- `shard-shares` / the other shards' ranges are every cell range of a shard other than home
- `shard-shares` / a shard other than home is read as one share per cell range it owns
- `shard-shares` / home's placed shares are the gaps the other shards' sorted ranges leave, then the Home share
- `shard-shares` / a sharded capture reads each shard as one partition per share, each a clone of the shard's read
- `shard-shares` / an unloaded read across shards reads each part through the masking read
- `shard-shares` / an opened read across shards opens each part through the masking open
- `sharded-serving` / every part of a read across shards opens the tables its catalog holds through the read law at its own cut
- `sharded-serving` / an unbounded read touches home and every shard holding a range, a bounded read every owner of each place
- `share-row-addresses` / a share and an adopted copy keep the addresses of the cells they own, each with the writer receipt the coordinator signed (fd-cursor 394d9647cf, SHARD-v2 R61)
- `slice-handoff` / a hold is decided by the owner of its source row's cell at the grant (SHARD-v2 R33, R57 §6)
- `slice-handoff` / a held copy is kept where the shard owns the cell of its source row, not the place or its own key's cell (SHARD-v2 R33, R57 §6)
- `sql-pinned-capture` / every partition of a read across shards holds its owner's pin at the one cut, or is marked missing (SHARD-v2 ix-cut)
- `sql-pinned-capture` / a capture of a read across shards carries the pins it was admitted with (SHARD-v2 ix-cut)
- `sql-pinned-capture` / every partition uses its owner's prefix shares at the pinned version
- `staged-handoff` / a handed staging root installs only over the exact predecessor the handoff read (SHARD-v2 R37)
- `staged-publication` / local Stage reads the proposed binding anchors at its checked predecessor
- `staged-publication` / an undecided staged binding freeze parks before any settled closure is returned
- `text-statistics-epoch` / a routed share stages correction authoring at its own predecessor
- `text-statistics-epoch` / explicit owner authoring validates its planned places and joins same-cut writes
- `text-statistics-epoch` / authoring refuses a place held partly or wholly by another owner
- `text-statistics-epoch` / a share accepts one source correction at its own receipt cut
- `typed-place` / an erase by unit gates only where the database does not scope its erases: in one that does it is a scoped Xact that writes beside it on any owner (SHARD-v2 §5.1 K1, R71)
- `typed-place` / a global outside R114 still refuses when its place reaches another owner (SHARD-v2 §5, §5.1 K1 and R114 §4.2)
- `typed-place` / a submission is anchored at the least place it writes that is not Home, so its owner coordinates it (SHARD-v2 §4)
- `typed-place` / a definition, an index preparation and a drop are always the global records (V6') of a typed submission, and an erase by unit is tracked apart (SHARD-v2 §5, §5.1 K1, R71)
- `typed-place` / a submission reaches beyond a shard by any read of an owner it does not name while another shard holds a range (SHARD-v2 §4)
- `unscoped-erase-mixed-unreachable` / unscoped hold copies fail closed if a source belongs to a different owner (R114 §4.2 and R33)

### C1 MOVED aligned fold, binding and captures

- `answer-guard` / hosted erasure checks the held subjects against both current unit closures and version masks moves to A held answer checks the live unit closures and version masks.
- `binding-copy-vacancy` / UB5 the owner faults before applying a create with an occupied predecessor moves to Replay checks the local binding point for an unclosed incumbent.
- `binding-cross-owner` / UB2 a never-placed candidate keeps its Home marker check moves to The Home marker remains part of the ordered erasure check.
- `erased-units` / the carrier share folds the verdict at its named binding point moves to An inherited binding premise requires its source descendant.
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
- `shard-holder-reads` / only a held copy or one of its index entries names a hold place: a copy and a posting by their own columns, any other entry through the copy its record writes beside it (SHARD-v2 R33, R57 §1, R75) moves to A held copy derives its logical cell from the source row.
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
| A placed lapse discard releases only leased parts at the witnessed deadline | GONE BY DESIGN with placed lapse discard. The Home lease shell requires the append cutoff to include both deadlines, rejects equality at append and at Publish, and keeps the bound on new leases. The Home regression holds stock through lapse and releases it through Abandon. |
| Shared reaction admission checks every decoded edit | MOVED to the Home request and Stage paths, preserving validation of both arms and rejecting inline Repartition. The deleted placed publication admission predicate does not apply to a catalog the selector already refuses. |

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

- `anchor-table-compaction` · the top's authenticated anchor reference is a page-walk dependency (SHARD-v2 §5.1 §2) moves to the top's authenticated anchor reference is a page-walk dependency · `rust/crates/fold-persisted/src/catalog/pages/codec.rs`
- `anchored-receipts` · recovery propagates the fingerprint to the owner or durable Home lookup moves to An anchor-addressed recovery checks its receipt and fingerprint in the durable lookup · `rust/crates/writer/src/pipeline/writer.rs`
- `answer-guard` · placed and local answers both seal the combined observation at the captured cut moves to A local answer seals the combined observation at the captured cut · `rust/crates/adapter-server/src/data/adapter.rs`
- `change-feed` · positioned feed scans signed historical owners at its inclusive receipt with bounded work moves to the positioned feed scans signed Home addresses from its inclusive receipt with bounded work · `rust/crates/database/src/feeds/adapter_changes.rs`
- `change-feed` · the writer orders cursor enrollment and first activation on its own task moves to the writer orders cursor enrollment on its own task · `rust/crates/writer/src/pipeline/writer/ports.rs`
- `database-runtime` · a seated or certified fork image goes through the selected lifecycle moves to seated and cold ordinary forks use the checked lifecycle · `rust/crates/cell/src/lifecycle/seats/fork.rs`
- `due-coordinates` · pending dues retain the source index owner and the captured home lineage (R82) moves to pending dues retain the Home ordinal and the captured lineage · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `due-coordinates` · the shared due event encoder emits the owner and lineage (R82) moves to the shared due event encoder emits the owner and lineage · `rust/crates/adapter-server/src/cell/heads/route/row_deadlines.rs`
- `family-subjects` · MR fixes explicit subject ceilings before reading the selected owner's history moves to the family page admits the explicit ceiling before reading its history · `rust/crates/database/src/serving/family_member.rs`
- `fired-row-dues` · unrestricted pending dues check masked liveness at HOME without a declaration moves to unrestricted pending dues check the captured Home row without requiring a declaration · `rust/crates/cell/src/head_access/row_deadlines.rs`
- `fold-subfolds` · fork carries shared state and Home anchors and starts database local subfolds fresh (HP-2) moves to fork carries shared state at its selected cut and starts local state fresh · `rust/crates/fold-persisted/src/history/fork_child.rs`
- `funded-clock-range` · a session write resolves at a linearizable read with every table resident, across shards every part at one version moves to a session write resolves at a linearizable read with every table resident · `rust/crates/session/src/serving/multi.rs`
- `funded-clock-range` · materialization looks an entity up in the base and every other part holding its table, keeping the first found moves to materialization looks an entity and its locality up in the same base capture · `rust/crates/resolve/src/resolver/writer_batch.rs`
- `funded-clock-range` · the anchor chooses only the request's place and the claim is sealed from the evidence alone moves to the attachment seals its recorded reads at the original linearizable cut · `rust/crates/session/src/connection/placed_write.rs`
- `held-copy-subject-erase` · no subject erase masks, purges or refuses a held copy: a decision checks and registers every unit a held copy lands, none exempted by the erase that writes it (R75, SHARD-v2 §5.1 K3) moves to an ordinary write checks every unit it lands, including the units of a held row · `rust/crates/tx/src/transact/candidate.rs`
- `hold-close-due` · Standing-fence wait outcomes are gone with the placed visit.
  A hold-close visit reparks a transient seat and retries only an unreachable Home.
  The peer decoder admits the existing `Nothing` and `Elsewhere` results and refuses retired replies.
- `hold-close-due` · a one-log hold close leaves nothing without a running hold-closing runtime moves to H.2.5 local hold-close dispatch settles at the held Home · `rust/crates/cell/src/node_dues.rs`
- `multi-replay` · the authenticated admission selects the catalog reference interpreter moves to catalog opening refuses retired schema admission before walking references · `rust/crates/fold-persisted/src/catalog/pages/root.rs`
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
- `pin-floor` · a database's pinned floor is the lowest of its own pins and home's moves to the history floor keeps the oldest live pin and the reaction lane hold · `rust/crates/writer/src/pipeline/fork.rs`
- `pool-due-move` · a move adopts only after staging every source database's dues moves to a move stages source timers and row deadlines before adopting · `rust/crates/cell/src/lifecycle/seats.rs`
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
- `typed-place-hint` · the hint derives the base row cell and its owner from one catalog (R87 R91) moves to the hint derives the base row cell from one catalog (R87 R91) · `rust/crates/tx/src/typed/placer.rs`
- `view-cache` · the Multi query role takes the admitted read path moves to The query role admits the selected cut · `rust/crates/session/src/serving/multi.rs`
- `view-cache` · the Multi statement query role routes its statements on the admitted read path moves to SQL statements use the admitted cut · `rust/crates/session/src/serving/multi.rs`
- `writer-base-homes` · A never-placed census folds only its home head (S3-R9 R7) moves to The census folds the local head under the current erase mask · `rust/crates/writer/src/pipeline.rs`
- `writer-base-homes` · Maintenance uses the local retirement owner before the shard runtime runs (S3-R9 R6) moves to Maintenance uses its local retirement owner · `rust/crates/writer/src/pipeline/writer/ports.rs`
- `writer-base-homes` · The local pin register already holds the named floors (SHARD-v2 R76) moves to A named pin checks its local floor before appending the hold · `rust/crates/writer/src/pipeline/backup.rs`

- `kept-settlement` · a kept event names the shard owning its row's cell at the cut moves to a kept event names the owner authenticated for the ending record · `rust/crates/tx/src/transact/db_writer.rs`
- `owner-catalog-maintenance` · a shard's root names its shard as the owner, home's names none (SHARD-v2 §2) moves to a retained job root names a non-Home owner and omits the Home ordinal · `rust/crates/maintenance/src/jobs.rs`
- `shard-due-route` · a due's target is typed: unsharded, or a shard of a database of shards, never a shard number (SHARD-v2 R4) moves to a retained due target keeps the Home default and the retired owner payload · `rust/crates/row-deadlines/src/lib.rs`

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
- `shard-due-route` / the seated one-log writer resolves every deadline to home before any placed read
  The preflight between local and placed resolution is retired.
  A seated database owns its own row deadline slots.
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
- `row-settle` / the relocated shard runtime can settle deadline edits through the writer port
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
| `answer-guard` · a held answer enters the same positioned Changes witness index under its own authority | MOVED | `adapter-server/src/verbs.rs::register` resolves the registration handle, passes its admission and reservation to the held witness opener, and installs the charged target under that handle. The mutant selects the ordinary witness opener. |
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
| `change-feed` · hosted redacted events keep the receipt of the writer event without reading its images | MOVED CONTROL | `database/src/feeds/adapter_changes.rs` checks the resume and scan limits before disclosing a redacted image. The original mutants now change each limit around the live redaction-disclosure step. |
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
| `place-census` · Data checks footprint authority before routing a place census | **ADDED** | Ingress checks ReadFootprint before opening the writer route. Omitting the check fails the law. |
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
| `restore-scales` · unchanged restore and optional kept fork use the recorded frontier | MOVED CONTROL | `cell/src/lifecycle/acts/verbs.rs` checks the same frontier alongside the custody EDep condition and passes that frontier through the fork port. Both version substitutions remain covered. |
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
| `decisions-refuse` · a typed submit places the admitted principal scope on the writer decision | MOVED CONTROL | `adapter-server/src/data/adapter.rs` sends the previously checked decision visibility directly. The mutant still substitutes unrestricted visibility. |
| `read-reply-edep` · R103 both live refusal exits and the sealed refusal carry the examined evidence | MOVED CONTROL | `adapter-server/src/verbs.rs` shares a verifier-free response encoder. Mutants now bypass each live exit independently and omit the evidence from the shared encoder. |
| `edep-merge-final-register` and `edep-xact-share` · PO-1 empty cover registers are omitted | MOVED CONTROL | `fold-persisted/src/history.rs` now checks a nonempty register at encoding and at validation. The mutant targets the encoding branch and makes it write an empty register. Both shells now require the guard on encoding itself. |
| `shard-tenure-fences` · an unavailable register refuses a fresh claim with indeterminate prior use | MOVED CONTROL | `tx/src/transact/fences.rs` contains the production error and now also an assertion using its constant. The mutant substitutes the production code only. |
| `home-unit-prefix` · Place publishes the prefix from the same authorized cell capture | MOVED CONTROL | `adapter-server/src/data/service.rs` passes the authorized cell into the owner-hint-free reply. The mutant substitutes Home for the captured cell. |

## Gate debt · serving, runtime opening and due routing

| Shell and law | Classification | Live binding or retirement reason |
| --- | --- | --- |
| `sharded-serving` · serving across shards at selected cuts, merging feeds over per-owner births, and suppressing cross-stream duplicates | GONE WITH MECHANISM | S3E/P7 removed multi-shard serving and feeds. The controls for erasure pending checks and statement place derivation still bind live code and were retained. |
| `typed-place` · typed submissions reach a set of cells and placed point, scan and index reads open per-owner cuts | GONE WITH MECHANISM | S3E/P7 removed owner-set routing and separately captured read paths. Typed placement declarations and row locality still have controls. |
| `typed-place` and `no-place-owner` · declaration, locator and owner-call forbids | MOVED CONTROL | The forbidden constructs are now injected at the typed table definition and its surviving table-scoped place and cell locators. |
| `placed-typed-reads` · section collection does no ordering | MOVED CONTROL | `database/src/feeds/adapter_read.rs::owner_sections` delegates to the single Home source. The mutants still introduce sorting or a heap in section collection. |
| `record-extension` · the shared record family cannot select the placed runtime | MOVED CONTROL | `fold-persisted/src/catalog/placed.rs` lists retired identifiers by their stored names. The mutant puts the surviving operation family on that list. |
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
| `staged-publication` · paged Publish locates the serving writer and leaves its key unsettled on early failures | MOVED CONTROL | `adapter-server/src/data/service/publication.rs` maps every failure before the receipt lookup through `status_before_handoff`. Mutants bind the historical epoch or omit the mapping. |
| `staged-publication` · every hosted Publish check before the receipt lookup leaves the key unsettled | REPLACES | The former laws that static Publish input and an unknown target are definite no longer hold, because another build, pool or credential may have applied the key. The control returns the early refusal unmapped. |
| `staged-publication` · the named Stage and Abandon scope surrounds the writer lookup | MOVED CONTROL | `adapter-server/src/data/adapter.rs::bind_writer` has identical calls on both sides. Mutants remove each one independently. |
| `staged-publication` · queued publication checks grant expiry and bound epoch, and Stage checks closures before allocation and installation | MOVED CONTROL | The new retry branch duplicates checks in the writer. Controls target the queued order's expiry check and the initial closure check by their following statements. The Stage binding now requires the early check before deriving the unchanged prefix. The existing bound-epoch and installation closure mutants remain. |

## Gate debt · text statistics and kept counts

| Shell and law | Classification | Live binding or retirement reason |
| --- | --- | --- |
| `shard-text-epochs` · routed owner pins, cross-owner budget and charges, owner evidence and clock, and raw reads in the shard layer | GONE WITH MECHANISM | S3E/P7 removed the placed pinned-reader implementation. The Home read passes the selected cut's version, system time, admitted scope and remaining budget into the shared function. Controls still substitute the owner head time, exceed the budget or widen visibility. |
| `shard-text-epochs` · publication and prefetch may not be gated on placement | MOVED CONTROL | The forbidden mutants introduce the old placement gate on the surviving erase publication and prefetch paths. These match the prohibited predicate form that each binding already recognizes. |
| `partials-sum` · consumers cannot access raw shares, read a partial's label or take a partial type | MOVED CONTROL | `database/src/feeds/adapter_read.rs` delegates to the shared text statistics path. The negative controls inject the same raw operations at this consumer. The removed giver and cut-sum controls injected into the retired handoff. |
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
| `pool-due-move`, `row-deadline-move`, `terminal-successor` · destination adopts the exact checked source head | STRENGTHENED | Require the destination log as the receiver of the adoption call. The control changes it to the source log, which previously matched the destination identifier as a suffix. |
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
| `row-deadline-head` · deadline selection projects the resolved application | MOVED | The resolved application comes from the same owner batch read. The decision, append binding and registry observations retain their existing checks. |
| `row-settle` · frame transaction projection preserves the meaning of its owned record | MOVED | Use the typed application arm at the same projection point. The other existing record projections retain their guards. |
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

## Erase B E1 · installation Create authority

| Binding | Disposition | Check |
| --- | --- | --- |
| `founder-installation-create` · installation Create crosses Control | ADDED BINDING | The admitted Admin request goes through the Control peer into the same lifecycle dispatcher as genesis and granted Create. The authenticated live member determines the installation's pool. |
| `founder-installation-create` · pool peers cannot dispatch Create | ADDED BINDING | The pool desk refuses local dispatch and the peer gate excludes Create from writer forwarding. |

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
| `frame-commitment`, `frame-extension`, `fork-filter-opening`, `record-extension` · verified frame opening and refusal | MOVED | The log still verifies signed custody before releasing bytes to its caller. The ordered replay opening defers only the trust body to its predecessor-bound owner. Ordinary reads, fork opening and puncture retain full agreement and typed refusal. |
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
| `unit-binding-retirement` · ordered binding disclosure requires every selected write label | STRENGTHENED | The shared judge checks every binding label in the selected effect before entering carrier judgment. The existing proposal horizon and point admission remain bound. The source control bypasses the selected write grants. |
| `erased-units` · binding write authority is checked before observing the point | STRENGTHENED | The selected arm's label check precedes the call that can observe a binding point. The source control skips the label check while keeping the point read. |

## Erase B E4 · family erase seal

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
| A Cold loss birth passes its authenticated predecessor into seat acquisition. | Preserved by the ordinary seat branch. | `inherited-restore.json` and its written mutants follow the same loss predecessor into `Seat::seal_hot`. |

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
| `erase-retirement-refused-until-safe`: enabled retirement refuses until the readiness check passes, and startup, domain assembly and database open each call it. | GONE BY DESIGN. The readiness check was a constant `true` and was removed with its three callers. | `EnabledRetirement::authorize` is the sole authority gate. Mutants drop either declared producer or disable the refusal. |
| `retirement-gate` and `family-subjects`: authorize checks readiness before both producers. | MOVED to the two-producer refusal alone. | Mutants drop either producer or disable the refusal. The `retire_through` signature mutant is anchored on its archive parameter so it cannot match `retire_bulk_through`. |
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

The selftest controls follow `88f89b8483` (stage and project typed rows directly through Arrow), which added a second put path to `tx/src/transact/candidate.rs`. Its `typed_puts` field of the record body is gone: the author and a replay encode a put with one function, `document` in `tx/src/typed/cells.rs`, from the cells of the record.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `erased-units`: every row a decision puts is checked against the units closed at its head before it is written. | Strengthened. The law bound only the judged put path; it now also binds the staged Arrow put path. | Mutants drop or discard the check on either path. |
| `held-copy-subject-erase`: an ordinary write checks every unit it lands, including the units of a held row. | Strengthened to require the check on both put paths. | Mutants filter or empty the units on the judged path and empty them on the staged path. The no-exemption forbid is planted on the judged path. |
| `authz-ordered-admission`: the ordered stage and replay stage each use the record admission. | MOVED to the record body that both stages build. | One mutant per stage drops the admission. |

## Gate debt 2: index, due runner and retired page controls

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `derived-read-footprint`: count contributors bind their places and immutable originating versions with both signs. | MOVED to the single canonical `entry.version.to_bytes()` digest input. | Mutants hash a default version or drop it. |
| `derived-read-footprint`: membership nets signed coverage inside its fixed valid window. | MOVED to the signed summary's native width product. | The mutant nets the unsigned summary. |
| `shard-due-route`: the runner fires against the database's own slots. | MOVED to `fire_due`'s memory-budget argument. | The mutant fires another database's due. |
| `s3e-typed-refusals`: a top page refuses the retired anchor-table reference. | MOVED to `super::extension::retired_layout`. | The mutant decodes the reference without refusing. |

## Gate debt 2: log head writes

The selftest controls follow `9e723ac61e` (gate conditional head writes on the bytes they swap) and `8ad3020982` (route annex changes through one update and refuse unencodable heads).

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `row-deadline-head` R73: a birth installs its prospective slots against the exact child root. | MOVED to `fork_birth_roots`. | Mutants pass a zero root or no roots. |
| `restorable-floor`, `inherited-restore`, `terminal-successor`: annex-only and moved-head encodings keep the cut epoch, birth slot, cut and last seal. | MOVED to the fallible `encode_with_birth(…)?`. | Existing mutants re-pointed. |
| `tenure-fences` R84 G3: marking a ledger stamp compares the observed head version. | MOVED to `update_annex(&observed.head, annex)`. | The mutant updates against another head. |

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

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| The awake timer redirects to a live writer and answers Done without a fence (marked GONE BY DESIGN under `985019ab05`). | RESTORED, reversing that entry. The awake due first takes the exact standing read; a writer whose own advertisement lease was live at read start is reevaluated, its wake redirects and the due answers Done with no quorum-fence round. | `tenure-fences.json` "the awake timer redirects to a writer live at read start and answers Done before any quorum-fence round (PC-D37 live redirect)" binds `awake_standing`'s Live arm, `woken`'s Redirect → Done arm and `awake_basis` acting on the settled standing before any round. Mutants: Live proving a fence, a redirect answering NotYet, and a settled standing dropped. |
| The awake timer recovers a live member's writer only over a certified quorum fence of its own segment and retries an unknown round. | Rebound, not weakened: the quorum-fence round is now reached only from a standing neither live nor settled absent (`AwakeStanding::ProveFence`), with the same certificate, segment and exact-revision checks. Renamed "recovers a writer neither live nor settled absent". | `tenure-fences.json`; the four existing mutants are unchanged. |
| The awake timer fences another node's writer only on its settled exact absence and retries an unresolved one. | Preserved, rebound to `AwakeStanding::Act` and `woken`. | The Unknown mutant now reevaluates instead of proving a fence. |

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
| `terminal-retention` · a sweep on a terminal decision still runs collection for custody destroys | RESTATED. | `terminal-disposal.json`: "a collect timer runs the collection pass regardless of lifecycle", `cell/src/node_dues.rs`. The sweep timer that the old law read was never armed and is gone. |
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
| `sql-stage-shares` · the shared activation rule checks coverage and the dialect's preparation requirement | MOVED. | `section-coverage.json`, same law name, `index/src/lifecycle.rs`. |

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

The fence-purpose digest moves into the free function `rtdb_auth::fence_actor_digest`, which `Principal::fence_actor` calls with its own stable actor, so a later operator read can share it.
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
| `submit-reader-scope` · typed Submit consumes the exact capability projection for the effects that can be selected | **REBOUND** | A configured grant now records its provenance; the capability projection, tag refusal without provenance and exact rights remain bound. The existing mutations remain applicable. |

## Terminal revocations in the grant-root snapshot (authz root item 6)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-authority-cut` · the grant-root set carries accepted terminal revocations without removing or replacing a row | **ADDED** | The successor folds the carried rows before the accepted snapshot. Dropping the carried rows fails. |
| `authz-authority-cut` · a data host reads terminal revocations from its grant-root observation | **ADDED** | Reading none of the carried rows fails. |
| `authz-authority-cut` · Control carries each recorded terminal revocation into the grant-root stream | **ADDED** | Removing the carry after the create-only row fails. |
| `authz-authority-cut` · Control start carries its accepted terminal revocations | **ADDED** | Removing the start-time catch-up fails. |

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

The selftest controls follow `4534a75bb7` (records, membership and due move into `rtdb-cell-records`, `rtdb-cell-membership` and `rtdb-cell-due`), `065c92ab38` (register and timer orchestration split), `e407df6769` (typed row seeks from event pages) and `f9cece9350` (conflicting progress writes propagate).
Every failure was a stale control; no law was loosened and none was a code regression.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| Cell refusal codes, record constants, `RestoredCut`, `DropOrigin`, `seal_history` and `pool_name::data_pool` named through `crate::` (`pool-due-move`, `route-journal`, `restore-receipt-coordinates`, `lifecycle-receipts`, `tenure-fences`, `drop-deadline`, `restore-scales`, `disposal-tombstone`, `inherited-restore`, `terminal-split`, `terminal-successor`, `s3e-typed-refusals`, `suspension`, `authz-receipt-birth`). | MOVED to `rtdb_cell_records::`. | Existing mutants re-pointed. |
| `crate::wall_millis` in due ranking, member admission, named-writer settlement, idle-owner opening and founder installation. | MOVED to `rtdb_cell_records::timing::wall_millis`. | Existing mutants re-pointed. |
| `terminal-principal-revocations`: one deadline covers both scans. | MOVED to `crate::timing::ACT_TIMEOUT` inside `rtdb-cell-records`. | Existing mutant re-pointed. |
| `hold-close-due`, `fired-row-dues`, `s3e-typed-refusals`: pacing, the fired index page and the home-target refusal. | MOVED to `rtdb_cell_due::`; the forwarded hold-close outcome to `crate::peer::HoldCloseOutcome`. | Existing mutants re-pointed. |
| `n1-idle-floor`: the shared listener writes the typed opening result. | MOVED to `rtdb_cell_membership::peer_protocol::write_frame`. | Existing mutant re-pointed. |
| `route-journal`: the pool rendezvous winner fences the previous appender. | MOVED to `self.authority.owns(pool)` in `cell-records/src/records/routes/appender.rs`. | The mutant skips the ownership check. |
| `drop-deadline`: control checks the retained drop record before cleanup. | MOVED to the `self.0.control_records()` receiver. | Existing mutant re-pointed. |
| `pending-dues-scope`, `authz-deny-by-default`: deadline reads and the node and follower cell heads take the registers. | MOVED to `registers.directory().shared()` and `DueStore::new(store.clone())`. | Existing mutants re-pointed. |
| `shard-due-route`: the shard-home register and the owning resolver are gone. | STRENGTHENED. The forbid now also covers `cell-due/src/lib.rs` and `cell-due/src/due_store.rs`, where the due modules and the timer-notice accessor moved. | The planted `shard_homes` module and accessor land in the new files. |
| `row-expiry`: an unchanged guard's expiring inputs are live at its basis. | MOVED to the event-page filter `.filter(\|event\| !event_after(event, basis))`. | The mutant filters by `live_at` instead. |
| `placed-erase-receipt`: an erase-job progress fact is create only under its value digest and preserves a racing winner. | REBOUND by `f9cece9350`, which propagates `ConflictingObject` instead of swallowing it. An identical racing winner still succeeds, because the unit store compares the opened plaintext of an occupied unit; only divergent content at a digest-named key now refuses. | Mutants discard the write's result, restore the swallowing `match`, or write under another digest. |

## One stable-actor derivation at the adapter (`refactor(adapter)`, lane gate-debt3)

Installation administration and pool lifecycle binding now call `rtdb_auth::Principal::stable_actor(realm)` (`7dc55e9ad1`) instead of deriving the selector inline from `tenant_member()`.
The behaviour is unchanged: `stable_actor` is exactly `TenantSelector::from_member(realm, self.tenant_member()?)`, and both call sites keep their refusal.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `authz-admin-work-classes` · Admin checks the exact proved actor and erasure before dispatch | REBOUND, STRENGTHENED. | Binds `principal.stable_actor(&realm).ok_or_else(deny)?` immediately followed by `authority.authorize(&actor, …)`. Mutants restore the inline derivation or name another realm. |
| `authz-deny-by-default` · installation creation carries the receipt owner and the authenticated tenant member | REBOUND. | Binds the same call. Mutants restore the inline derivation or name another realm. |
| `authz-deny-by-default` · Cell lifecycle derives the creator from the same proved tenant member used by reads | REBOUND. | Binds `principal.stable_actor(capability.cell())?`. Mutants derive from a local user, restore the inline derivation, or name another cell. |

## Explicit Erase/Export ceilings (authz root item 5)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-erasure` · the assignment root admits only Erase and Export beyond its ceiling, as birth-gated rights | **ADDED** | Widening the birth-gated set, or extending any root's ceiling, fails. |
| `authz-erasure` · a birth-gated right applies only where the exact birth names the chain's stable key | **ADDED** | Releasing a gated Erase regardless of the birth's extension fails. |
| `authz-erasure` · rights named without a birth never include a birth-gated right | **ADDED** | Substituting the held rights fails. |
| `authz-erasure` · database authorization takes the exact birth's explicit ceilings | **ADDED** | Authorizing on the held rights fails. |
| `authz-erasure` · an inherited Attach never widens its source's explicit ceilings | **ADDED** | Dropping the coverage check fails. |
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
| (new) `policy-codes` · the decoder restores each refusal leaf from its error kind | **ADDED** | Decoding 188 as `PermissionDenied` is killed. |
| (new) `policy-codes` · each refusal leaf maps to its own Data refusal arm | **ADDED** | Mapping no-stable-actor to `Unauthorized` is killed. |
| (new) `policy-codes` · Control records the cell's one configured access policy | **ADDED** | Rendering the raw nullable variable is killed. |
| (new) `policy-codes` · the pool contract carries the same configured access policy | **ADDED** | A constant contract policy is killed. |
| (new) `policy-codes` · every pool node takes its authn from the pool contract's configured access policy | **ADDED** | A constant node `authn` is killed. |
| (new) `policy-codes` · no pool renders its own node authn | **ADDED** | Forbids an `authn:` line in `rtdb-pool/main.tf`; the previous hard-coded `!UserList` section is the excluded shape. |
| (new) `policy-codes` · the launcher appends the node's authn after any engine settings | **ADDED** | Dropping the `RTDB_AUTHN` append is killed. |

## Firing gate, slices 0 and 1a: one-observation source decision (authz root item 4)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-reaction-authority` · reaction authority is bound to the exact authenticated event and birth | **REBOUND** | The realm check now feeds the decision as `realm_matches` (an anomaly) instead of returning early; forcing it true and dropping the birth-key comparison fail. |
| `authz-reaction-authority` · the recorded actor and grant both reach the compiled reaction decision | **GONE BY DESIGN** | Replaced by the law below: the decision also takes the recorded withdrawal and answers classes instead of a typed revocation error. |
| `authz-reaction-authority` · the recorded actor, grant and withdrawal all reach the compiled reaction decision | **ADDED** | Dropping the grant tombstone or the withdrawal fails. |
| `authz-reaction-authority` · only the recorded policy preimage withdraws a configured or development grant | **ADDED** | Treating a missing preimage as covered, or letting a policy withdraw a capability grant, fails. |
| `authz-reaction-authority` · each decision class keeps its answer: revoked and lagging are classes, anomalous is an error | **ADDED** | Answering Lagging as Revoked, or an anomaly as Lagging, fails. |
| `authz-reaction-authority` · only the recorded policy preimage decides configured write coverage | **ADDED** | Skipping the recorded-digest comparison fails. |
| `authz-reaction-authority` · configured write coverage needs Write and every written label | **ADDED** | Dropping the Write right or the per-label check fails. |
| Verus `capability_admission` · `reaction_decision` | **REBOUND** | The pure decision splits `Unverified` into `Anomalous` (other event, realm, or authority) and `Lagging` (an observation below the admitted position), and adds `grant_withdrawn`. Controls: `fire_other_event`, `fire_other_realm`, `fire_other_authority`, `wait_for_other_authority`, `fire_after_rollback`, `revoke_on_lagging_observation`, `fire_after_actor_revoke`, `fire_after_grant_revoke`, `fire_after_grant_withdrawn`, `attribute_revocation_to_unverified_authority`. |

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

No shell law is rebound or retired. The lane retirement domain (`rtdb-typed` lanes: guard bump, owed-only sources, prune at the containing window's frontier, member progress) and the `rtdb.fold.ReactionRetirements` lazy owner section (frameless `ReactionSourcesRetired` refusal only, folded by the writer's row-deadline edits with a reaction cut) carry written Rust regressions; their shell laws land with the writer gate slice that first reaches them.

## Gate debt 4: the replication policy reaches the log evidence checks

`66a861e2e6` (single-keeper local replication) threads `logkeeper_contract::Replication` through every RTDB check of segment, seal and opening evidence, and renames `KeeperBoundary::new` to `KeeperBoundary::standard`.
All 33 failing laws in the full gate came from that commit; the code still holds each property, now under the replication policy of the log's own verifier.
Every policy is read from `verifier.replication()`, from a `ScopedHeadRegisters` set by `LogTier::new` from its `KeeperBoundary`, or is pinned to `Replication::Standard`; none is read from evidence bytes.
No law was loosened, nothing went GONE BY DESIGN, and none was a code regression.

| Prior law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `append-witness` · the placed append updates the witness at the acknowledged end and checks that end | REBOUND, STRENGTHENED. | Binds `let quorum = seat.log.verifier.replication().quorum();`, both `landed.group(&witnessed, quorum, …)` calls and the `appended.stamps.keepers() < quorum` refusal in `Landed::group`. Mutants set the quorum to 1 or to the local policy's quorum, or drop the keeper-count refusal. |
| `fork-filter-opening`, `inherited-restore` · the scoped `decode_birth` | REBOUND. | Binds `decode_birth(db, bytes, replication: Replication)` and `SealedBirth::decode_with_replication(bytes, replication)`. Mutants restore the Standard-only decoder or pin the local policy. |
| `fork-filter-opening`, `inherited-restore` · the singleton birth frame | REBOUND. | Binds `!genesis.well_formed_with_replication(self.frame.replication)`. Mutants restore `well_formed()` or pin the local policy. |
| `inherited-restore` · the carried fork birth decodes and verifies the original signed opening | REBOUND. | The decoded `FrameProof` carries the caller's `replication`. The mutant pins the local policy. |
| `inherited-restore` · a parked restore exposes its authenticated marker; disposal never drops a forked genesis without a durable birth copy | REBOUND. | Binds `SealedRestore::decode_with_replication(…, log.facts(), log.verifier.replication())` and `Archive::new(…, log.verifier.replication())`. |
| `frame-commitment` · certificate openings name their segment; the public opening verifies under the signed root; readback checks the signed opening | REBOUND. | Binds `well_formed_with_replication(replication)` with `verifies_plain_commitment_with_replication(…, replication)`, `VerifiedOpening::verify(…, replication)` and `verify_stored_frame(…, self.replication())`. Mutants pin the local policy at each site. |
| `frame-extension` · opaque-frame refusal (two laws) and typed restore-evidence refusals | REBOUND. | Binds `verify_stored_frame(…, self.replication())` and `decode_restores(…, facts, replication)`. The mutant pins the local policy. |
| `frame-facts` · a verified opening is built after seal authentication; the takeover CAS classifies both frames | REBOUND. | Binds `authenticate_frame(…, at, replication)` and both `verify_opening(…, replication)` calls. Mutants drop the authentication or pin the local policy. |
| `seal-evidence` · Exact frame opening, writer receipts and Exact certificates | REBOUND. | Binds `matches_seal(…, replication)`. The certificate derives its replication from its genesis. The writer opens canonical receipt headers under the verified batch and its segment's policy. Both use the same signed position and version projection. |
| `seal-evidence`, `reverse-birth` · the pack lands before the key is released; the birth batch is archived | REBOUND. | Binds `seal_pack::encode(…, log.verifier.replication())`. The mutant pins the local policy. |
| `row-deadline-head` · settling a row append; the frozen row deadline root | REBOUND. | Binds `verifies_plain_commitment_with_replication(…, replication)` and `decided_row_deadline_roots(…, self.verifier.replication())`. The mutant pins the local policy. |
| `restorable-floor` · terminal predecessors, root retirement, prior-root replacement | REBOUND. | Binds `well_formed_with_replication(self.verifier.replication())` and the `replication` passed to `collect_orphans`, `retire_root_objects` and `Archive::new`. The mutant pins the local policy. |
| `lost-roots` · a fresh lost head waits on the release marker | REBOUND. | Binds the policy taken from the log, or Standard when there is none, passed to `collect_retired`. |
| `reclaim-wiring` · coverage projects stored roots and sealed packs | REBOUND. | Binds `Archive::new(…, logkeeper_contract::Replication::Standard)`, since `certified_ranges` reads only the manifest. |
| `pool-feed` · the watch asks for batch time on every authenticated frame | REBOUND. | Binds `verify_opening(…, log.verifier.replication())`. The mutant pins the local policy. |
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
| `authz-ordered-admission` · fresh resolution verifies recorded tag custody; only an authenticated entry or owner share opens recorded admission; admission is authenticated by the application entry | **REBOUND** | The record check is now `check_owner_sections` (write admission, then reaction retirements) and the batch strips the retirement beside the admission; existing mutations remain applicable. |
| `authz-ordered-admission` · application event selection | **REBOUND** | Recording and reopening use `carries_application_events`. Controls remove instant edits, admit refusals or bypass either caller. |
| `authz-ordered-admission` · every owner-section check includes the write admission check | **ADDED** | Dropping the admission check from the owner-section check fails. |
| `authz-ordered-admission` · a reaction retirement rides only the frameless sources-retired refusal | **ADDED** | Admitting a retirement beside effects or metadata fails. |

## Firing gate, slice 4: the sources-retired receipt path (authz root item 4)

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| `authz-firing-gate` · a retained frameless sources-retired receipt replays as its recorded re-evaluate refusal | **ADDED** | Dropping the projection from `retained` (so an exact retry answers a key conflict) fails. |
| `authz-firing-gate` · the projection is decided from the receipt alone | **ADDED** | The kind check selects only the retirement conflict. |
| `authz-firing-gate` · only a frameless refusal can invoke the answer projection | **ADDED** | An existing adapter result precludes the projection. |
| `authz-firing-gate` · every TxStatus answer projects a sources-retired refusal | **ADDED** | All local and routed status methods project the original answer. |
| `authz-firing-gate` · all writer routes project the same decision at the answer boundary | **ADDED** | Routed and ordinary submissions use one projection. |
| `authz-firing-gate` · the original birth directory projects the same held answer | **ADDED** | A directory hit returns that receipt after projection. |
| `authz-firing-gate` · the fresh answer and an exact retry project a sources-retired refusal | **ADDED** | Both callers use the same adapter reply and keep the reservation guard. |

## Verus and Rust-type supersession audit

Every shell law was checked against the Verus areas whose `required_functions` bind the same production file, and every construction-only forbid against the Rust visibility of the item it guards.
A law counts as superseded only when its owner already rejects every mutant the law rejects, on `main`, without the shell.

| Retired shell · law | Disposition | Binding and mutation controls |
| --- | --- | --- |
| `disposal-tombstone` · CondemnedSeries is constructed only by disposal_verdict | RETIRED. Rust visibility enforces it. | The law forbade `CondemnedSeries::from_gone` in the seven other `reclaim/src` modules. Each is a sibling of `disposal` under the crate root, so a call to the module-private `from_gone`, or a `CondemnedSeries(..)` over its private field, fails to compile there. The surviving `disposal.rs` laws "CondemnedSeries has a private field and only a module-private from_gone constructor", "CondemnedSeries cannot expose a public field" and "CondemnedSeries cannot expose a public constructor" keep both items private. |
| `scalar-trace` · signed comparison clears invalid payloads before publication | RETIRED. Verus `truth_rows` proves it for every kernel. | A comparison over words answers through `TruthRows::compared`, whose private words make a row unknown wherever a null stands, whatever its cell holds. The control `a_null_row_answers_its_cell` replaces the mutant. |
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
| `custody-destroy` · the founder can destroy the lineage key only after its last child and edge are gone | **REBOUND** | A parentless tombstone's family root (`lineage_secrets::family_root`: its own family, or an inherited family whose founder has no birth here) replaces `is_founder`; only that root destroys the family key, named by its founder, after `lineage::remove`. Mutants that compute a root for a child or destroy under the member's own id fail. |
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
| The critical composed loss arm supplies F′ strictly above the physical position. | **GONE BY DESIGN** | `SuccessorGenesis`, `HeaderInput::SuccessorGenesis`, `RecordProtection::{successor_genesis, encode_successor_genesis}`, `ForkGenesis.composed_root` and replay's `expected_composed_birth` are deleted. The `restore-scales` rules and their `log.py` mutants go with them. |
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
* Row deadline settlement passes active key custody into the scoped read. A loss remains a refusal. Only the authenticated end and commitment select the next roots.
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
| `logkeeper-frame-commitment` | `Checkpoint::request` authenticates a named cut before lookup. `RootRequest::finish` checks the entire reference and stored basis, including loss quorum. `Checkpoint::verify` keeps a completed miss distinct from unavailability. | A fetched root still needs publication, application decoding and custody. |
| `floor-raise` | A retained checkpoint selector survives through `object_at` and the registered catalog identity check. | An unrelated publisher at the same physical position cannot supply that reference. |
| `logkeeper-restorable-floor` | A guarded replacement carries one generation, preserves the floor and compares the original primary tag. Closure consumes the current revision and follows the selected result. | A closed generation may have landed earlier. Ambiguous results require reconciliation. |
| `keyring-lease` | Prepared, range and comparison reads acquire their lease after ciphertext I/O. Cache hits preserve the original deadline and require the active ring. Chunk derivation and return check the lease. Retirement uses the effective rate, post-settlement upper bound and later lower bound. | Reader clock coverage, synchronous process custody and witnessed time remain X-5, X-6 and X-7. |

## Erase stamp at the witness ceiling (Phase 20 lane 01)

| Binding | Evidence carried | Limit |
| --- | --- | --- |
| `witnessed-assignment` · an erase is stamped only at its keeper-witnessed ceiling, by Logkeeper's origin | `rtdb_tx::time_window::erase_stamp` takes `rtdb_value::lapse::stamp` (`logkeeper_law::stamp`, Lean `Logkeeper.WitnessedTime.Stamp.assign`) and admits only a time equal to the ceiling. A time above it refuses `erase-stamp-pending`; one below it, or no ceiling, refuses `erase-unwitnessed`. Replaces the deleted `tx/src/time.rs` `assign` binding. | The writer must set `Frame::witnessed_upper` from the grant's witness. Paths without it refuse erases, which affects liveness only. |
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
| `kept-settlement` / An inherited expiry carry uses its original erase time and settles once on Home | The laws `the rows of an inherited mask settle once each at the unchanged row cut` and `a masked row counts where it did at its erase: alive then in the totals that keep erased rows, expired then in those that fold` of `kept-settlement`. |
| `restore-chain` / A definition is set by a cap iff it has no time or one at or below the cap | `Line::set_by`, `Line::reached_by` and `newest` in the Verus area `definition_line`. The shell keeps the place of each definition on its line. |
| `fold-subfolds` / materialization retires only caps covered through its position | The contract of `Caps::clear` in the Verus area `settled_values`. |
| `cell-aligned` / a Place range boundary is a whole 64-bit cell, and a Prefixes range is the cells its prefixes name | The contracts of `PlacedRange::bounds` and `PlacedRange::holds` in the Verus area `settled_values`. |

## The in-memory row deadlines of the writer

`MemoryDeadlines` was a second implementation of the row deadlines that only its own tests called. The writer stages every edit through `RowDeadlineIndex`.

| Prior law | What enforces it now |
| --- | --- |
| `row-settle`: an in-memory ledger ends the slots a removal names, then applies the frame's own edits. | Retired. The law over `DeadlineEdits::stage` beside it stays. |
| `row-settle`: Home deadline settlement uses the transaction from its own frame. | Retired. `DeadlineEdits::of_frame` had no caller but a test. The writer reads the staged transaction of the append. |
| `shard-sweep`: a receiver's adoption of moved expiries only adds. | Retired. No owner hands its expiries to another one. |
| `scan` / a captured database is masked by the erasures its admission admits | The law `a read keeps the masks that its head was admitted under` of `captured-erasure`, over the same function. |
| `bound-judge`: recovery materializes only the live signed slices of the admitted cut. | Retired. `materialize_total_clearance` is deleted: no head keeps a clearance image. |
| `bound-judge`: hosted clearance never walks signed postings. | Retired. No read key asks for a clearance. |
| `bound-judge`: the owner image is masked before judgement. | Retired with the image. Who may learn of a full bound is decided from the request (`spec/trust.allium` `DecisionClearance`). |

## The slot of the flush cut

| Prior law of `group-commit` | What enforces it now |
| --- | --- |
| `only the actor takes the next barrier and a blocking cut stops fresh intake`, its three arms of the bar | The contract of `CutBar::of` in the Verus area `writer_turns`. The law keeps the call and what it is given. |
| `the last retention search and completed cut phases stop fresh intake`, its two arms of `blocks_intake` | The contract of `CutTask::blocks_intake` in the Verus area `cut_attempt`. The law keeps that each step asks its own task whether it has finished. |
