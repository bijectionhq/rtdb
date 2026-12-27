# Where code under the Functional Source License came from

RTDB is licensed under MPL-2.0.
Four Foundation crates also declared `LicenseRef-FSL-1.1-Apache-2.0`.
This record says why, what was changed on 2026-12-27, and what the owner or counsel must decide.
It records facts from the source and its history, and is not legal advice.

## Origin of the tag

RTDB once vendored Bijection source under `rust/vendor/bijection*`.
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
| `rtdb-domain` | `rendezvous.rs` carries the FSL SPDX line and descends from `affinity.rs`. | Unchanged |
| `rtdb-value` | The tagged file has left, but `codec.rs` matches FSL source in Bijection. | Unchanged |

`rust/crates/domain/src/rendezvous.rs` keeps its SPDX line.
Its `score` and `rank` functions and one test follow `affinity.rs`.
`rendezvous/prefix.rs` and `rendezvous_step.rs` were taken out of it later and carry no line of their own.

`rust/crates/value/src/codec.rs` shares 116 of its 282 compared lines, mostly specifications, with `crates/value/src/digest/image.rs` and `restore.rs` in Bijection.
Bijection had them on 2026-12-22 (`c5bea7d1e9a`), and RTDB on 2026-12-23 (`d6c76aa80b`).
Both commits have the same author, and nothing found ties these lines to Convex source.
`format_tag.rs` also matches Bijection, but RTDB committed it first.

`rust/crates/value/data/tzdb` holds OpenJDK data with its own `LICENSE`, `ADDITIONAL_LICENSE_INFO` and `ASSEMBLY_EXCEPTION`.
The license expression of `rtdb-value` has never named it.

## Outside the four crates

`rtdb-geometry` was adopted from `rust/vendor/bijection-geometry` in `b595329549`.
About 4,400 of its distinct lines still match that tree.
It declares `license.workspace = true` and carries no FSL or Convex notice.

`rtdb-text` shares about 240 distinct lines with the vendored `kernel_text`, most of them in `stop_words.rs`.
Which of the two came first was not established.

## What needs a decision

1. Whether `rendezvous.rs` and the two files taken out of it may be MPL-2.0, or should be replaced by an independent implementation.
2. Whether the owner of Bijection licenses the shared part of `codec.rs` under MPL-2.0. If so, `rtdb-value` can use the workspace license, subject to the next question.
3. Whether the expression of `rtdb-value` must name the license of the timezone data.
4. Which license and notices `rtdb-geometry` must carry. Its adoption removed the license text and the copyright notice.
5. Where `rtdb-text`'s shared lines came from.
6. Whether the FSL text must return to this repository, which still names that license but no longer holds it.
