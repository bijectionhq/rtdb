# What `verus_keep_ghost` may change

Verus compiles shipped Rust with `verus_keep_ghost` set, and rustc does not.
Under that option a file may add contracts, proofs, ghost state and imports. If
it changes an executable statement, Verus proves a program that nobody runs.
`ghost_cfg.py` compares the executable text of each build and refuses that.
RTDB and Logkeeper carry the same `ghost_cfg.py` and
`ghost_cfg_selftest.py`. Keep the copies identical. Each has its own
`ghost_cfg.tsv`.

## Write it so that both builds agree

| Under `#[cfg(verus_keep_ghost)]` | Instead of | Write |
| --- | --- | --- |
| A snapshot for an invariant | `let before = out;` | `proof_decl! { let ghost before = out; }` |
| A parameter that a contract needs | `cut: u64` | `cut: Ghost<u64>`, and `cut@` in the contract |
| Its argument | `cut,` | `verus_exec_expr!(Ghost(cut)),` |
| A step of the proof | `if let Some(x) = y { .. }` | the same step inside `proof! { .. }` |

If Verus cannot read a body, give it one contract with
`#[verifier::external_body]` and state what is trusted. A second body that Verus
can read proves nothing about the first.

A crate with its own Verus build has two verifier builds: the unit that mounts
one file, and the build in place with the crate's `verus` feature. A stand-in
for a missing dependency belongs under
`all(verus_keep_ghost, not(feature = "verus"))`, so that the build in place
still checks the shipped text.

## Review a difference

Add a row to `ghost_cfg.tsv` with the file, the item, the rule, the digest
`unpinned` and the reason. The reason says why the proof still speaks about the
shipped code, or what stays unproved. Then run `python3 ghost_cfg.py --pin`. It
writes the digest, and the row holds until either text changes. After a change,
read both texts again, set the digest back to `unpinned` and pin it once more.

A function that Verus checks and production lacks is a reference decision, a
proof driver or dead. Delete a dead one.

## Erased trait bounds

The executable comparison does not compare the supertraits of a marker with those of its Verus declaration.
For example, dropping `Sized` from `Stored<S>` would let production form `&dyn Stored<S>` even though the proof takes names by value.
The [keyed adapter check](rtdb/shells/keyed-adapters.json) pins both declarations and the three erased key forms.
Borrowed names need `Clone` on the borrowed component for `Lent`, while `Stored` alone requires no clone.
The erased `Lent` marker requires the private `LentForm` so a downstream crate cannot implement it for a reference to its own non-cloneable key.
The same check pins the three Verus lending relations, including preservation of the prefix for a borrowed pair.

The comparison also does not check which types implement an empty marker.
In `blob/src/io_region/shared.rs`, the erased and in-place implementations of `Known` cover `Arc<T>` for `T: ?Sized`, including the trait objects that hold root read authority.
The mounted proof is generic over handles and assumes that comparison tests identity and cloning preserves it.
The external implementation supplies no proof of those premises for `Arc`.
The erasure test makes type inference ambiguous if a plain integer or a boxed integer acquires the marker.

## Generated codecs

The checker reads the writer and reader templates in `codec-derive` but does not expand `image_proof!`.
That macro emits the two Verus impls shared by tagged and untagged codecs.
It also emits an empty `Image` impl for the same record in ordinary builds.
The built-in codecs and idle frame codecs keep their explicit `Image` bounds when the proofs are erased.
The derive test `only_image_specs_and_proofs_depend_on_the_ghost_build` parses generated methods for plain and tagged records, single and multiple variants, and an enum that uses all 256 tags.
It checks the entire ordinary `Image` impl against the declaration and requires the two ghost impls to come from `::vstd::prelude::verus!`.
The inherent proofs, `Image` implementation, writers and readers must all target the record being derived.
The check rejects type and const parameters that could shadow names in either build, and where clauses that could restrict which records an implementation covers.
Borrowed packs may introduce a lifetime, whose attributes are checked like those on other parameters.
It checks each trait's full path and keeps the variant helpers, `Committed::commit` and `CanonicalCodec::restore` in their respective impls.
It checks each conditional method by name and mode, including the pack, owned value and proof for each variant, and requires every expected executable method to be unconditional.
It accepts only `#[verifier::opaque]` on ghost methods and rejects attributes and macros inside their signatures before looking for their bodies.
A declaration ending in `;` must fail there so the parser cannot take the next executable method's body for the ghost one.
Each executable impl must carry exactly one `verus_verify` attribute under `cfg_attr(verus_keep_ghost, …)`.
Each method must carry exactly one `verus_spec` under the same condition.
Trait methods inherit their contracts with a bare `verus_spec`, while variant helpers supply a nonempty contract.
After accounting for these attributes, the check walks the entire impl, including signatures and nested statements, allowing only ghost-only `::vstd::prelude::proof!` statements under `cfg`.
Other macros and attributes in those impls fail the check because they could hide a build choice or rewrite a method.
The visitor also rejects syntax that `syn` preserves as verbatim tokens in executable impls and ghost signatures.
Its default traversal skips the contents of those tokens, including any nested build choices.
The check also descends into the Verus tokens in helper contracts, proof statements, and the clauses and bodies of Image and inherent ghost methods.
Both the Rust visitor and the Verus token check reject nested items, including imports that could rebind names and module declarations that could load uninspected source.
The token check distinguishes a union declaration from a field named `union`.
It rejects macro calls and allows only `#[trigger]` as an expression attribute, distinguishing `!=` from a macro invocation.

The test `image_writer_and_reader_use_the_declared_tag_of_each_variant` checks the generated match arms and helpers for a public enum with explicit tags 255 and 4.
It checks each variant's ghost tag and image prefix against the declared byte, follows the writer to `tag_commit`, and checks that the reader dispatches that byte to the constructor of the same variant.
