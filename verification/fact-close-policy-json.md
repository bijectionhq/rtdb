# Canonical Fact close policy across releases

This check compares the native policy in RTDB `4c8543494880dc03d842b091f0bec41f84396832` with the Store policy in Bijection `1f02d45adbc64091d437fb946c908f428d526a3b`. The source owners are `rust/crates/tx/src/transact/address_close.rs::FactClosePolicy` and `crates/store/src/address_epochs/fact_policy.rs::FactClosePolicy`. The native and Store implementations both derive `Serialize` and call `serde_json::to_vec(self)`. RTDB's Rust package also pins the Bijection Store dependency at `c7aecef5b4a983228893ff908c13f3e91cb97bd1`. The policy declaration compared here belongs to the newer independently released Bijection Store. It is absent from that RTDB dependency revision.

The two declarations order the same three fields, `hold_window_micros: i64`, `canonical_label: String`, and `covering_member_tags: Vec<String>`. The policy has no enum discriminant. Both shape checks require a positive signed window, a nonempty label, and strictly increasing nonempty member tags. Derived struct serialization visits the fields in declaration order. `Vec<String>` serializes in iterator order, including empty lists. The shared `serde_derive` and `serde_core` lock entries are both `1.0.229` and their release archives match the checksums in both lockfiles.

RTDB resolves registry `serde_json 1.0.154`. Bijection resolves its Git-owned `vendor/serde_json 1.0.151` patch. The selected compact formatter source agrees for the policy's supported types, including quotes, punctuation, escaped ASCII, and unescaped UTF-8 bytes. The vendored serializer can route through its optional allocation writer. On successful writes that path appends the same byte chunks in order and returns their vector. The proof models successful output. It does not derive successful allocation or failure parity.

Both serializers delegate the signed window to `itoa`. The compared `1.0.19` and `1.0.18` release sources share the operations selecting the positive `i64` digit chunks and their final suffix. The changed destination writes use unchecked indexing in `1.0.19`. The Lean bounds show that `i64::MAX` requires at most four four-byte steps, that all changed writes fit its twenty-byte buffer, and that the subtraction before each write stays in range. The ordered-write theorem composes equal digits and an equal final suffix across the checked and in-bounds write models. Together with the source comparison, the JSON theorem establishes the same modeled canonical bytes for the same typed policy. Positive `i64`, valid Rust `String` bytes, and exact ordered tags suffice. The model accepts additional list values internally because the serialization equality does not depend on checking policy shape itself.

The Bijection Store sends the same modeled bytes to its commitment after the exact `bijection.owned.fact-close-policy.v1\0` domain. Digest equality is conditional on a common hash over those bytes. The checksum-matched `sha2 0.10.8` and `0.10.9` sources share the visible SHA-256 core and software compression implementation, and differ in backend dispatch. The check does not establish backend equivalence, selected compilation features, compiled Rust and standard-library correspondence, or digest custody. RTDB's canonical re-encode comparison is source-linked. The check does not prove its permissive parse semantics, transport, admitted declaration provenance, durable storage, or installer correspondence. The outer mixed journal's item discriminants and occurrence order belong to the separate canonical v14 journal proof.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 \
  python3 verification/lean/fact_close_policy_json.py \
    --lean /path/to/lean \
    --crate-cache /path/to/locked-cargo-archives \
    --bijection /path/to/exact-bijection-source-capture \
    --output target/fact-close-policy-json
```

The checker compares the pinned archive bytes to `Cargo.lock`, compares selected Rust source, lowers the two source profiles, and checks nine universal laws and two synthetic witnesses. The four source controls swap field order, change a control character escape, change the array separator, and discard successful writer output. Each reaches Lean and fails the same exact compact JSON witness. The archived proof includes the checked profiles, axiom audit, exact source locators, and all four diagnostics.
