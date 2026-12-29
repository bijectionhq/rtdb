import Std

set_option autoImplicit false

/-!
# Canonical catalog page decoding

Every catalog page decoder in `fold-persisted/src/catalog_image/pages/codec.rs` (`decode`, `decode_top`,
`decode_table`, `decode_schema`) decodes the stored bytes with bincode and then accepts the page
only when the verified decision `canonical::is_encoding(stored, encode(page))` holds
(Verus area `codec`, function `is_encoding`: `out == (stored@ == encoded@)`).

This module is that decoder over an abstract codec, and its laws:

* `checked_enc`: the decoder returns every page its encoder wrote;
* `checked_some`: whatever the decoder accepts is exactly the encoding of the page it returns,
  with no premise at all;
* `checked_iff`: accepted bytes and encodings are the same thing;
* `checked_unique`: two accepted byte strings returning one page are equal.

The only trusted premise is `RoundTrips`: bincode decodes what it encoded for the serde-derived page
types. Nothing is assumed about what bincode does with any other input. In particular, it may read a
page from a prefix of its input, take map keys in any order, or keep the last of two equal keys.
`lax_not_canonical` is the fault control: without the re-encoding check, a decoder that reads a prefix
accepts bytes that are not an encoding.

The same decision ends the decoders of `catalog`'s cold manifests, unit sets, unit segment indexes
and publication file descriptors, and of `fold-persisted`'s root objects (`rtdb_value::canonical`).
`checked_parser_irrelevant` is why those decoders keep no bespoke canonicity check of their own
(trailing bytes, entry order): any parser that reads back what the encoder wrote gives the same
checked decoder.

These laws discharge the codec premise `NativeOpening.Decoded.decoded` (`store.validPages`) once the
store's pages are read through this decoder: `validPages` is "every page is `checked` from the
bytes the store returned".
-/

namespace RTDB.Recovery.CanonicalPages

/-- A page codec: the writer's encoder and the library decoder (bincode). -/
structure Codec (V : Type) where
  enc : V → List UInt8
  dec : List UInt8 → Option V

variable {V : Type}

/-- The trusted library premise: decoding an encoding returns the encoded page. -/
def RoundTrips (c : Codec V) : Prop := ∀ v, c.dec (c.enc v) = some v

/-- The production decoder: the library decode, kept only when the stored bytes are the
encoding of the page they decoded to (`is_encoding`). -/
def checked (c : Codec V) (b : List UInt8) : Option V :=
  match c.dec b with
  | some v => if c.enc v = b then some v else none
  | none => none

/-- The decoder returns every page its encoder wrote. -/
theorem checked_enc (c : Codec V) (h : RoundTrips c) (v : V) : checked c (c.enc v) = some v := by
  simp [checked, h v]

/-- Whatever the decoder accepts is exactly the encoding of the page it returns. -/
theorem checked_some {c : Codec V} {b : List UInt8} {v : V} (h : checked c b = some v) :
    c.enc v = b := by
  unfold checked at h
  cases hd : c.dec b with
  | none => simp [hd] at h
  | some w =>
    simp only [hd] at h
    split at h
    · next same =>
      cases h
      exact same
    · cases h

/-- Accepted bytes are exactly the encodings. -/
theorem checked_iff (c : Codec V) (h : RoundTrips c) (b : List UInt8) (v : V) :
    checked c b = some v ↔ b = c.enc v := by
  constructor
  · intro accepted
    exact (checked_some accepted).symm
  · intro encoded
    rw [encoded]
    exact checked_enc c h v

/-- Two accepted byte strings returning one page are the same bytes. -/
theorem checked_unique {c : Codec V} {a b : List UInt8} {v : V}
    (ha : checked c a = some v) (hb : checked c b = some v) : a = b := by
  rw [← checked_some ha, ← checked_some hb]

/-- The decoder refuses every byte string that is not an encoding. -/
theorem checked_refuses {c : Codec V} {b : List UInt8} (other : ∀ v, c.enc v ≠ b) :
    checked c b = none := by
  cases hc : checked c b with
  | none => rfl
  | some v => exact absurd (checked_some hc) (other v)

/-! ## The parser before the check does not matter -/

/-- Two parsers for one encoder that both read back what it encodes give the same checked decoder:
whatever a parser checks beyond reading an encoding (no trailing byte, ordered entries, minimal
numbers) changes nothing once the decoder ends with the re-encoding check. -/
theorem checked_parser_irrelevant (enc : V → List UInt8) (d₁ d₂ : List UInt8 → Option V)
    (h₁ : RoundTrips ⟨enc, d₁⟩) (h₂ : RoundTrips ⟨enc, d₂⟩) :
    checked ⟨enc, d₁⟩ = checked ⟨enc, d₂⟩ := by
  funext b
  cases hc : checked ⟨enc, d₁⟩ b with
  | some v =>
    have hb : b = enc v := (checked_iff ⟨enc, d₁⟩ h₁ b v).mp hc
    exact ((checked_iff ⟨enc, d₂⟩ h₂ b v).mpr hb).symm
  | none =>
    cases hc₂ : checked ⟨enc, d₂⟩ b with
    | none => rfl
    | some w =>
      have hb : b = enc w := (checked_iff ⟨enc, d₂⟩ h₂ b w).mp hc₂
      have back := (checked_iff ⟨enc, d₁⟩ h₁ b w).mpr hb
      rw [hc] at back
      cases back

/-! ## Fault control -/

/-- A one-byte page codec whose decoder reads a prefix, as bincode's default options do. -/
def lax : Codec UInt8 where
  enc v := [v]
  dec b := b.head?

theorem lax_round_trips : RoundTrips lax := fun _ => rfl

/-- Without the re-encoding check, the library decode accepts bytes that are not an encoding:
`[1, 2]` decodes to the page whose encoding is `[1]`. -/
theorem lax_not_canonical : ¬ ∀ b v, lax.dec b = some v → lax.enc v = b := by
  intro canonical
  have h := canonical [1, 2] 1 rfl
  exact absurd h (by decide)

/-- With it, those bytes are refused. -/
theorem lax_checked_refuses : checked lax [1, 2] = none := by
  decide

/-- The round-trip premise of `checked_parser_irrelevant` is needed: a parser that refuses an
encoding changes the checked decoder. -/
theorem parser_matters_without_round_trip :
    checked lax [1] ≠ checked ⟨lax.enc, fun _ => none⟩ [1] := by
  decide

/-! ### Which decoder reads a data file

Before any page is decoded, a reader of a persisted data file picks its decoder from the file's leading bytes
(`rust/crates/format/src/magic.rs` `detect_format`, Verus area `data_format`: `out == format_of(lead@)`).
`PAR1` names Parquet, `ARROW1` names Arrow IPC, and anything else names no format and is refused.

* `formatOf_short`: a file shorter than four bytes is refused, never read as Arrow;
* `formatOf_none_iff`: a file is refused exactly when it starts with neither magic;
* `magics_disjoint`: no file starts with both, so no file is read by both decoders;
* `lenient_reads_garbage` is the fault control: the reading that defaulted to Arrow read an empty file as Arrow. -/

inductive DataFormat
  | arrowIpc
  | parquet
  deriving DecidableEq, Repr

/-- `PAR1`. -/
def parquetMagic : List UInt8 := [0x50, 0x41, 0x52, 0x31]

/-- `ARROW1`. -/
def arrowMagic : List UInt8 := [0x41, 0x52, 0x52, 0x4F, 0x57, 0x31]

def formatOf (lead : List UInt8) : Option DataFormat :=
  if lead.take 4 = parquetMagic then some .parquet
  else if lead.take 6 = arrowMagic then some .arrowIpc
  else none

theorem formatOf_short (lead : List UInt8) (short : lead.length < 4) : formatOf lead = none := by
  have noParquet : lead.take 4 ≠ parquetMagic := by
    intro same
    have sized := congrArg List.length same
    simp [parquetMagic] at sized
    omega
  have noArrow : lead.take 6 ≠ arrowMagic := by
    intro same
    have sized := congrArg List.length same
    simp [arrowMagic] at sized
    omega
  simp [formatOf, noParquet, noArrow]

theorem formatOf_none_iff (lead : List UInt8) :
    formatOf lead = none ↔ lead.take 4 ≠ parquetMagic ∧ lead.take 6 ≠ arrowMagic := by
  unfold formatOf
  by_cases parquet : lead.take 4 = parquetMagic <;> by_cases arrow : lead.take 6 = arrowMagic <;>
    simp [parquet, arrow]

theorem magics_disjoint (lead : List UInt8) : ¬ (lead.take 4 = parquetMagic ∧ lead.take 6 = arrowMagic) := by
  rintro ⟨parquet, arrow⟩
  have first : (lead.take 4).take 1 = (lead.take 6).take 1 := by simp [List.take_take]
  rw [parquet, arrow] at first
  exact absurd first (by decide)

/-- A file read as Parquet is not an Arrow file, and the other way round. -/
theorem formatOf_parquet_not_arrow (lead : List UInt8) (read : formatOf lead = some .parquet) :
    lead.take 6 ≠ arrowMagic := by
  intro arrow
  unfold formatOf at read
  by_cases parquet : lead.take 4 = parquetMagic
  · exact magics_disjoint lead ⟨parquet, arrow⟩
  · simp [parquet, arrow] at read

/-- Control: reading a file that names no format as Arrow reads an empty file as Arrow. -/
def lenientFormat (lead : List UInt8) : DataFormat := (formatOf lead).getD .arrowIpc

theorem lenient_reads_garbage : formatOf [] = none ∧ lenientFormat [] = .arrowIpc := by
  decide

/-! ### Canonical base-128 numbers

Every count and length a catalog or format codec stores (cold manifests, unit sets, unit segment indexes, segment
bitmaps, time series blocks) is written by `rtdb_scalar::varint::append` and read by `varint::read`, which is the
verified `varint::consume` (Verus area `varint`: `bytes`, `parse`, `prepend`, `canonical`) with its refusal reason. A
number is seven bits per byte, low bits first, with the high bit set on every byte but the last; a padded form is
refused. The rule is over `Nat`, so it is width-free: the time series delta words are 128 bits and are written and
read by `varint::append_u128` / `read_u128` (Verus `bytes_u128`, `parse_u128`, `prepend_u128`, `canonical_u128`, and
`widened`, which shows a 64-bit number has the same bytes at either width).

* `readVarint_prefix`: the encoding followed by any bytes reads back as the number and exactly those bytes, so
  consecutive fields decode independently and a reader never consumes its neighbour's bytes;
* `readVarint_padded` is the control: the padded form `[128, 0]` of zero, which the time series reader accepted
  before it used the shared reader, is refused. -/

def varintBytes (n : Nat) : List Nat :=
  if small : n < 128 then [n] else (128 + n % 128) :: varintBytes (n / 128)
termination_by n
decreasing_by omega

def readVarint : List Nat → Option (Nat × List Nat)
  | [] => none
  | b :: rest =>
    if b < 128 then some (b, rest)
    else if 256 ≤ b then none
    else match readVarint rest with
      | none => none
      | some (high, tail) => if high = 0 then none else some (128 * high + (b - 128), tail)

theorem readVarint_prefix (n : Nat) (tail : List Nat) :
    readVarint (varintBytes n ++ tail) = some (n, tail) := by
  rw [varintBytes]
  by_cases small : n < 128
  · simp [small, readVarint]
  · have rest := readVarint_prefix (n / 128) tail
    have notByte : ¬ 128 + n % 128 < 128 := by omega
    have fits : ¬ 256 ≤ 128 + n % 128 := by omega
    have high : n / 128 ≠ 0 := by omega
    simp [small, readVarint, notByte, fits, rest, high] <;> omega
termination_by n
decreasing_by omega

theorem readVarint_padded : readVarint [128, 0] = none := by
  decide

end RTDB.Recovery.CanonicalPages
