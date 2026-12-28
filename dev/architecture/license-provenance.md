# Where code under the Functional Source License came from

RTDB is licensed under MPL-2.0.
Four Foundation crates also declared `LicenseRef-FSL-1.1-Apache-2.0`.
This record says why, what was changed on 2026-12-27, and what the owner or counsel must decide.
It records facts from the source and its history, and is not legal advice.

## Origin of the tag

RTDB once vendored Bijection source in the former Rust vendor tree.
Its `LICENSE.md` was the Functional Source License 1.1 with the Apache 2.0 future license, and its notice read "Copyright 2026 Convex, Inc.".
Commit `d80a056e88` moved the ranking module of the `affinity` crate into `rtdb-types` as `affinity.rs`, kept its SPDX line, and added the FSL term to the manifest of `rtdb-types`.
Commits `fbb48fe10f` and `6ba6ba73f2` split `rtdb-types` into `rtdb-value` and `rtdb-budget`, and each took the whole license expression.
Commit `442eb2517c` created `rtdb-effects` with the same expression.
Commit `b2fadcb2b8` rewrote `affinity.rs` as `rendezvous.rs`, and `e7fca5ff32` moved that file to `rtdb-domain`.
Commits `b595329549` and `cfe4648e61` removed the vendored trees, and their license text with them.

## The four crates

The sources were compared line by line with the vendored trees and with local Bijection checkouts.
Common lines such as trait signatures do not count as copies.
The comparison finds copied text, and cannot find a rewrite.

| Crate | Finding | Manifest |
| --- | --- | --- |
| `rtdb-budget` | No file carried the tag, and only common lines match. | Now `license.workspace = true` |
| `rtdb-effects` | No file carried the tag. The lines that `guidance.rs` shares with Bijection's `dst_scope` were committed in RTDB first. | Now `license.workspace = true` |
| `rtdb-domain` | `rendezvous.rs` descends from `affinity.rs`, which Bijection wrote and Convex did not. | Now `license.workspace = true` |
| `rtdb-value` | The tagged file has left. `codec.rs` matches source that Bijection wrote and Convex did not. | Now `license.workspace = true` |

The FSL term on `rtdb-domain` and `rtdb-value` came with Bijection's repository license, which covers both Convex's code and Bijection's own.
The change of 2026-12-27 was requested on the rule that code which Bijection alone wrote is MPL-2.0 in RTDB.
The history of Bijection includes the history of Convex, and no Convex code was found in either crate.

`rust/crates/domain/src/rendezvous.rs` now names MPL-2.0 in its SPDX line.
Its `score` and `rank` functions and one test follow `affinity.rs`.
In Bijection, `992fae210cf` (2026-10-18, Sacha Ichbiah) first wrote the score, its order and that test, in the Bijection funrun crate’s `src/pool.rs`.
The same author had created that file in `393d909a6fa` (2026-10-15), and `10d040f2354` moved the ranking to the `affinity` crate.
Convex's tree at `30fb40c2820` (2026-11-13), an upstream commit later than the first two, has no rendezvous hashing.
`rendezvous/prefix.rs` and `rendezvous_step.rs` were taken out of it later, in RTDB.

`rust/crates/value/src/codec.rs` shares 116 of its 282 compared lines, mostly specifications, with the value crate’s `src/digest/image.rs` and `restore.rs` in Bijection.
Bijection had them on 2026-12-22 (`c5bea7d1e9a`), and RTDB on 2026-12-23 (`d6c76aa80b`).
Both commits have the same author, and the names of the shared traits and types do not occur in Convex's tree at `30fb40c2820`.
`format_tag.rs` also matches Bijection, but RTDB committed it first.

Every Rust file of both crates was compared with the Rust files under `crates/` in that tree, on lines of 25 characters or more.
Only derives, attributes, imports, common signatures and similar single lines match, and at most six in one file.

`rust/crates/storage-encoding/data/tzdb` holds OpenJDK data with its own `LICENSE`, `ADDITIONAL_LICENSE_INFO` and `ASSEMBLY_EXCEPTION`.
The license expression of `rtdb-value` has never named it.

## Outside the four crates

`rtdb-geometry` was adopted from the vendored Bijection geometry crate in `b595329549`.
About 4,400 of its distinct lines still match that tree.
It declares `license.workspace = true` and carries no FSL or Convex notice.

`rtdb-text` shares about 240 distinct lines with the vendored `kernel_text`, most of them in `stop_words.rs`.
Which of the two came first was not established.

## What needs a decision

1. Confirmation, from whoever holds Bijection's copyright, of the rule applied to `rendezvous.rs` and `codec.rs`.
2. Whether the expression of `rtdb-value` must name the license of the timezone data.
3. Which license and notices `rtdb-geometry` must carry. Its adoption removed the license text and the copyright notice.
4. Where `rtdb-text`'s shared lines came from.
5. Whether the FSL text must return to this repository for `rtdb-geometry`. No manifest or source file names that license now.
