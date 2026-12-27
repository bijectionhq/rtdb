import RTDB.Writer.RecordCharge

/-!
# The length of an application record body

`RTDB.Writer.RecordCharge` charges an uncompressed frame `243 + … + r` for a record body of `r` bytes and leaves `r`
an input. This module computes `r` for an application batch from the lengths of its protobuf leaves, transcribing:

* `varint::encoded_len` (`width`) and `submessage::bytes` (`field`, one key byte, the length, the value),
  rust/crates/{scalar/src/varint,value/src/submessage}.rs. Every field number used here is below 16, so its key is one byte;
* `Origin::len` and `Writer::receipt_len` (`receipt`), rust/crates/tx/src/transact/{recorded,answer_writer}.rs;
* `encode_record` over the message `encode_tx` builds with its metadata left out (`record`),
  rust/crates/tx/src/transact/{recorded,outcome}.rs;
* `TxBatch::encode` with no objects (`batch`), rust/crates/fold-persisted/src/sections/rows.rs, as
  `encode_tx_entry` builds it, rust/crates/tx/src/transact/entry.rs;
* `wire::encode` of the owner sections followed by the batch section (`body`), rust/crates/history/src/entry/wire.rs.

The link area `batch_length` proves `reach`, `width`, `field` and `receipt` equal to the lengths Verus holds the first two
encoders to. `record`, `batch`, `part` and `body` are transcriptions.

The leaves stay inputs: the key, the canonical request, the submit frame, the generated effect and unit messages and
the owner sections, by length, and the position and times by their encoded `u64`.

`body_floor` and `body_ceiling` bound the body by its leaves, and `body` itself is exact. One more leaf byte can cost
more than one body byte, because a length prefix can widen (`widens`).
-/

namespace RTDB.Writer.BatchLength

open RTDB.Writer.RecordCharge (total bit appendHalf Frame)

/-! ## Protobuf lengths -/

def reach (t n : Nat) : Nat := if t ≤ n then 1 else 0

/-- `varint::encoded_len`: one byte, and one more for each power `2 ^ 7k` the value reaches. -/
def width (n : Nat) : Nat :=
  1 + reach 128 n + reach 16384 n + reach 2097152 n + reach 268435456 n + reach 34359738368 n +
    reach 4398046511104 n + reach 562949953421312 n + reach 72057594037927936 n + reach 9223372036854775808 n

theorem reach_le (t n : Nat) : reach t n ≤ 1 := by
  unfold reach
  split <;> omega

theorem reach_mono (t : Nat) {a b : Nat} (h : a ≤ b) : reach t a ≤ reach t b := by
  unfold reach
  split <;> split <;> omega

theorem width_bounds (n : Nat) : 1 ≤ width n ∧ width n ≤ 10 := by
  have h1 := reach_le 128 n
  have h2 := reach_le 16384 n
  have h3 := reach_le 2097152 n
  have h4 := reach_le 268435456 n
  have h5 := reach_le 34359738368 n
  have h6 := reach_le 4398046511104 n
  have h7 := reach_le 562949953421312 n
  have h8 := reach_le 72057594037927936 n
  have h9 := reach_le 9223372036854775808 n
  unfold width
  omega

theorem width_mono {a b : Nat} (h : a ≤ b) : width a ≤ width b := by
  have h1 := reach_mono 128 h
  have h2 := reach_mono 16384 h
  have h3 := reach_mono 2097152 h
  have h4 := reach_mono 268435456 h
  have h5 := reach_mono 34359738368 h
  have h6 := reach_mono 4398046511104 h
  have h7 := reach_mono 562949953421312 h
  have h8 := reach_mono 72057594037927936 h
  have h9 := reach_mono 9223372036854775808 h
  unfold width
  omega

/-- A length-delimited field of `n` bytes. -/
def field (n : Nat) : Nat := 1 + width n + n

/-- A varint field of encoded value `v`. -/
def number (v : Nat) : Nat := 1 + width v

/-- The inner refusal carries a numeric code and a delimited details field. -/
def refusal (code details : Nat) : Nat := number code + field details

theorem refusal_bounds (code details : Nat) :
    details + 4 ≤ refusal code details ∧ refusal code details ≤ details + 22 := by
  have hc := width_bounds code
  have hd := width_bounds details
  unfold refusal number field
  omega

theorem field_bounds (n : Nat) : n + 2 ≤ field n ∧ field n ≤ n + 11 := by
  have h := width_bounds n
  unfold field
  omega

theorem field_mono {a b : Nat} (h : a ≤ b) : field a ≤ field b := by
  have w := width_mono h
  unfold field
  omega

theorem number_bounds (v : Nat) : 2 ≤ number v ∧ number v ≤ 11 := by
  have h := width_bounds v
  unfold number
  omega

/-- A repeated length-delimited field. -/
def rows : List Nat → Nat
  | [] => 0
  | n :: ns => field n + rows ns

theorem rows_ceiling : ∀ ns : List Nat, rows ns ≤ total ns + 11 * ns.length
  | [] => Nat.zero_le _
  | n :: ns => by
      have ih := rows_ceiling ns
      have h := (field_bounds n).2
      simp only [rows, total, List.length_cons]
      omega

def maybe : Option Nat → Nat
  | none => 0
  | some n => field n

def given : Option Nat → Nat
  | none => 0
  | some n => n

theorem maybe_ceiling (o : Option Nat) : maybe o ≤ given o + 11 := by
  cases o with
  | none => exact Nat.zero_le _
  | some n => exact (field_bounds n).2

/-! ## An application batch -/

/-- The leaves of one application record. Lists and options hold lengths. `position`, `time`, `admitted` and `census`
are the encoded values of their varints (the times after zigzag). `answer` is the receipt after its origin: outcome,
erasure time and cancelled deadlines. `sections` are the owner sections before the batch, name and payload. -/
structure Batch where
  key : Nat
  position : Nat
  time : Nat
  answer : Nat
  effects : List Nat
  space : Option Nat
  admitted : Nat
  census : Nat
  request : Nat
  frame : Option Nat
  dated : List Nat
  units : List Nat
  sections : List (Nat × Nat)

/-- The shortest answer is the applied outcome, `34 2 10 0`. -/
def Batch.Lawful (b : Batch) : Prop := 4 ≤ b.answer

/-- `Origin::len`. -/
def receipt (b : Batch) : Nat := b.key + (23 + width b.key + width b.position + width b.time) + b.answer

/-- `encode_record`: the 32-byte fingerprint, the receipt and the remaining fields. -/
def record (b : Batch) : Nat :=
  field 32 + field (receipt b) + rows b.effects + maybe b.space + number b.admitted + number b.census +
    field b.request + maybe b.frame + rows b.dated + rows b.units

/-- `TxBatch` with no referenced objects. -/
def batch (b : Batch) : Nat := field (record b)

/-- One entry section: its family name, its 32-byte schema identity and its payload. -/
def part (name payload : Nat) : Nat := field name + field 32 + field payload

/-- The length of `rtdb.fold.TxBatch`. -/
def batchName : Nat := 17

def owned : List (Nat × Nat) → Nat
  | [] => 0
  | (name, payload) :: rest => field (part name payload) + owned rest

/-- The encoded continuing body, the `r` of `RecordCharge.Body.record`. -/
def body (b : Batch) : Nat := owned b.sections + field (part batchName (batch b))

theorem fixed : field 32 = 34 ∧ field batchName = 19 := by decide

/-- Every application body holds its key, its request and 131 more bytes. -/
theorem body_floor (b : Batch) (lawful : b.Lawful) : b.key + b.request + 131 ≤ body b := by
  obtain ⟨f32, fname⟩ := fixed
  have answer : 4 ≤ b.answer := lawful
  have w1 := (width_bounds b.key).1
  have w2 := (width_bounds b.position).1
  have w3 := (width_bounds b.time).1
  have r : b.key + 30 ≤ receipt b := by
    unfold receipt
    omega
  have fr := (field_bounds (receipt b)).1
  have n1 := (number_bounds b.admitted).1
  have n2 := (number_bounds b.census).1
  have q := (field_bounds b.request).1
  have least : b.key + b.request + 72 ≤ record b := by
    unfold record
    omega
  have ba : record b + 2 ≤ batch b := (field_bounds (record b)).1
  have fb := (field_bounds (batch b)).1
  have p : batch b + 55 ≤ part batchName (batch b) := by
    unfold part
    omega
  have fp := (field_bounds (part batchName (batch b))).1
  unfold body
  omega

theorem owned_ceiling : ∀ xs : List (Nat × Nat),
    owned xs ≤ total (xs.map fun s => s.1 + s.2) + 67 * xs.length
  | [] => Nat.zero_le _
  | (name, payload) :: rest => by
      have ih := owned_ceiling rest
      have f32 := fixed.1
      have a := (field_bounds name).2
      have b := (field_bounds payload).2
      have p : part name payload ≤ name + payload + 56 := by
        unfold part
        omega
      have c := (field_bounds (part name payload)).2
      simp only [owned, List.map_cons, total, List.length_cons]
      omega

/-- The leaf bytes of the record. -/
def leaves (b : Batch) : Nat :=
  b.key + b.answer + total b.effects + given b.space + b.request + given b.frame + total b.dated + total b.units +
    total (b.sections.map fun s => s.1 + s.2)

/-- What the framing can add to the leaves. -/
def framing (b : Batch) : Nat :=
  239 + 11 * (b.effects.length + b.dated.length + b.units.length) + 67 * b.sections.length

/-- The body never exceeds its leaves by more than the framing. -/
theorem body_ceiling (b : Batch) : body b ≤ leaves b + framing b := by
  obtain ⟨f32, fname⟩ := fixed
  have w1 := (width_bounds b.key).2
  have w2 := (width_bounds b.position).2
  have w3 := (width_bounds b.time).2
  have r : receipt b ≤ b.key + b.answer + 53 := by
    unfold receipt
    omega
  have fr := (field_bounds (receipt b)).2
  have e := rows_ceiling b.effects
  have s := maybe_ceiling b.space
  have n1 := (number_bounds b.admitted).2
  have n2 := (number_bounds b.census).2
  have q := (field_bounds b.request).2
  have f := maybe_ceiling b.frame
  have d := rows_ceiling b.dated
  have u := rows_ceiling b.units
  have ba : batch b ≤ record b + 11 := (field_bounds (record b)).2
  have fb := (field_bounds (batch b)).2
  have p : part batchName (batch b) ≤ batch b + 64 := by
    unfold part
    omega
  have fp := (field_bounds (part batchName (batch b))).2
  have o := owned_ceiling b.sections
  unfold record at ba
  unfold body leaves framing
  omega

/-- The charge of an application frame whose body is `body b`, whatever the codecs chose. Below `APPEND_BYTES / 2`
zstd is not tried, so the least such frame is the LZ4 frame of an empty block. -/
theorem charge_within (b : Batch) (lawfulB : b.Lawful) (f : Frame) (lawful : f.Lawful)
    (placed : Bool) (header : f.header = ⟨true, placed, false⟩) (encoded : f.body.record = body b)
    (small : body b < appendHalf) :
    261 ≤ f.charge ∧ f.charge ≤ 251 + bit placed 8 + 24 * f.witnesses + body b := by
  have low := RTDB.Writer.RecordCharge.record_floor f lawful (by rw [header]) (by rw [encoded]; exact small)
  have least := body_floor b lawfulB
  rw [encoded] at low
  have high := RTDB.Writer.RecordCharge.charge_le_plain f lawful
  have plain := RTDB.Writer.RecordCharge.charge_whole f.header f.witnesses (.raw f.body.record)
  have same : f.plain.charge = (Frame.mk f.header f.witnesses (.raw f.body.record) .whole).charge := rfl
  have len : (RTDB.Writer.RecordCharge.Body.raw f.body.record).len = f.body.record := rfl
  have timed : bit f.header.timed 8 = 8 := by simp [header, bit]
  have place : bit f.header.placed 8 = bit placed 8 := by rw [header]
  have restore : bit f.header.restore 33 = 0 := by simp [header, bit]
  omega

/-- A small applied batch with a request of `n` bytes. -/
def sample (n : Nat) : Batch := ⟨16, 23, 1, 4, [40, 40], none, 1, 1, n, none, [], [], []⟩

/-- One more request byte is not one more body byte when its length prefix widens. -/
theorem widens : body (sample 127) + 2 ≤ body (sample 128) ∧ body (sample 126) + 1 = body (sample 127) := by
  decide

end RTDB.Writer.BatchLength
