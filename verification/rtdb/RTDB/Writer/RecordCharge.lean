import RTDB.Writer.LogHeadroom

/-!
# The native byte charge of one log record

`LogBudget::admit` (rust/crates/writer/src/pipeline.rs) charges each sealed record of a group
`retained_charge(record.bytes.len())` (`Frame::new`, rust/crates/writer/src/acknowledged.rs), and
`retained_charge` (rust/crates/log/src/segment_log/charge.rs) is the length, or 1 for an empty record.
The record is the stored form `charge::pack(RECORD, opening, sealed)`, read back by `charge::stored`, so its length is
fixed by four encoders,
transcribed here for a continuing frame that is neither an idle beacon, a genesis frame nor an extension:

* the stored record (`charge::pack`, read by `charge::stored`): the 12-byte `RTDB-RECORD` mark, a 4-byte opening
  length, the opening and the sealed unit;
* the opening (`FrameOpening::encode`, rust/crates/frame-evidence/src/frame_header/opening.rs): the 32-byte record leaf, then
  `FrameHeader::encode`: version, variant, segment (16), hiding digest (32) and tag byte, 51 bytes, then 8 for a
  committed time, 8 for a nonzero version offset, and 33 for a restore commitment (untimed only);
* the sealed unit (`RecordPayload::seal`, rust/crates/record-payload/src/lib.rs; `unit::seal`,
  rust/crates/unit-store/src/unit.rs; `Frames`, rust/crates/seal/src/frames.rs): a 34-byte key locator, the 38-byte
  fixed frame header, 7 bytes and a 16-byte GCM tag per chunk, and the payload wire.
  The wire is the 32-byte salt and the entry in one chunk, or, when the entry is 64 bytes to 16 MiB and its LZ4 block
  is more than 36 bytes smaller, the salt in one chunk and a 4-byte size and the block in another;
* the entry (`record_frame::encode`, rust/crates/log/src/segment_log/record_frame.rs): a 4-byte codec tag, one
  masking byte, the 8-byte writer epoch, a 4-byte witness count and 24 bytes per folded witness, then the record body: raw, or, when the
  record is at least `APPEND_BYTES / 2` and its zstd block is more than 4 bytes smaller, a 4-byte length and the block.

Uncompressed, a frame charges `243 + 8·timed + 8·placed + 33·restore + 24·witnesses + r` bytes for a record body of
`r` bytes (`charge_whole`), and every frame charges at least 243 (`charge_floor`): the `max 1` branch of
`retained_charge` is unreachable for a framed record (`charge_stored`). Either codec only lowers the charge
(`lz4_lowers`, `zstd_lowers`, `charge_le_plain`); its outcome is not decided here, since no encoder is run.

Four quantities stay apart.
Positions: one per record, whatever its size (`group_floor` bounds bytes by positions).
Budget charge: the stored length above.
Read-back bytes: the opened form the writer hashes (`opened`), 123 bytes shorter than the charge (`opened_apart`).
On-disk bytes: the keeper's own framing and sector rounding (Logkeeper `WalPacking`), not modelled here.

A group is charged its sum and admitted or refused whole (`admit_whole`); on a nonempty group the saturating Rust
comparison is `LogHeadroom.run` (`admit_run`), and only an empty group separates them (`admit_empty`).
`LogBudget::admit` also refuses when the group's sum or the new stock overflows `u64` (`admitWord`, `checked_add`).
Under a quota neither refusal ever decides: `admitWord` is `admit` on every group, including one whose sum overflows
(`quota_exact`). Only a budget without a quota can meet them (`no_quota`, `overflow_apart`).
The ceiling itself is admitted and one byte more is refused (`one_short`).
Grouping alone can refuse a record that fits by itself (`grouping`).
Replay recharges each record from the length its opened tag carries (`charge::opened`), the same charge (`replayed`).
After an unknown outcome the stock keeps the group's charge until recovery reads the retained prefix back and
`refresh_published` takes the replayed stock (rust/crates/tx/src/replay.rs `retained_bytes`), which keeps exactly the
charges of the records that landed (`unknown_refresh`). A trim below the floor frees exactly the trimmed rows' charges
(`replay/charges.rs` `Charges::trim`, `trim_frees`).
-/

set_option linter.unusedSimpArgs false

namespace RTDB.Writer.RecordCharge

/-- `retained_charge`. -/
def retained (len : Nat) : Nat := if len = 0 then 1 else len

def bit (b : Bool) (n : Nat) : Nat := if b then n else 0

/-- The variable parts of a continuing `FrameHeader::encode`: a committed time, a nonzero version offset
(`FrameCoordinates::offset`), and a restore commitment. -/
structure Header where
  timed : Bool
  placed : Bool
  restore : Bool
  deriving DecidableEq, Repr

/-- `FrameHeader::encode` refuses a restore commitment on a timed frame. -/
def Header.Lawful (h : Header) : Prop := h.restore = true → h.timed = false

def Header.len (h : Header) : Nat := 51 + bit h.timed 8 + bit h.placed 8 + bit h.restore 33

/-- `FrameOpening::encode`: the record leaf, then the header. -/
def opening (h : Header) : Nat := 32 + h.len

/-- The record body of the entry: raw, or the zstd block of a record of `r` bytes. -/
inductive Body where
  | raw (r : Nat)
  | packed (r z : Nat)
  deriving DecidableEq, Repr

/-- `APPEND_BYTES / 2`. -/
def appendHalf : Nat := 2 * 1024 * 1024

def Body.len : Body → Nat
  | .raw r => r
  | .packed _ z => 4 + z

def Body.record : Body → Nat
  | .raw r => r
  | .packed r _ => r

/-- `PreparedPlain::new` tries zstd only from `APPEND_BYTES / 2`, and `record_frame::encode` keeps it only when
more than 4 bytes smaller. -/
def Body.Lawful : Body → Prop
  | .raw _ => True
  | .packed r z => appendHalf ≤ r ∧ z + 4 < r

/-- The payload wire of the sealed unit. -/
inductive Wire where
  | whole
  | lz4 (s : Nat)
  deriving DecidableEq, Repr

/-- `MAX_COMPRESSED_INPUT`. -/
def lz4Limit : Nat := 16 * 1024 * 1024

/-- `RecordPayload::compressed`: an entry of 64 bytes to 16 MiB whose block, with its 4-byte size and the
32-byte chunk budget, is smaller than the entry. -/
def Wire.Lawful (p : Nat) : Wire → Prop
  | .whole => True
  | .lz4 s => 64 ≤ p ∧ p ≤ lz4Limit ∧ s + 4 + 32 < p

/-- `LOCATOR_BYTES`. -/
def locator : Nat := 34
/-- `FIXED_HEADER_BYTES`. -/
def fixedHeader : Nat := 38
/-- `ENTRY_BYTES` of the chunk table. -/
def chunkEntry : Nat := 7
/-- `GCM_TAG_BYTES`. -/
def tag : Nat := 16
def salt : Nat := 32

/-- The sealed unit of an entry of `p` bytes. -/
def sealed (p : Nat) : Wire → Nat
  | .whole => locator + fixedHeader + (chunkEntry + tag) + salt + p
  | .lz4 s => locator + fixedHeader + 2 * (chunkEntry + tag) + salt + 4 + s

structure Frame where
  header : Header
  witnesses : Nat
  body : Body
  wire : Wire
  deriving DecidableEq, Repr

/-- `record_frame::encode`: tag, masking byte, epoch, witness count, witnesses, body. -/
def Frame.entry (f : Frame) : Nat := 17 + 24 * f.witnesses + f.body.len

/-- The stored record `charge::pack(RECORD, opening, sealed)`, read by `charge::stored`. -/
def Frame.stored (f : Frame) : Nat := 12 + 4 + opening f.header + sealed f.entry f.wire

/-- The charge `LogBudget::admit` and replay give the record. -/
def Frame.charge (f : Frame) : Nat := retained f.stored

def Frame.Lawful (f : Frame) : Prop := f.header.Lawful ∧ f.body.Lawful ∧ f.wire.Lawful f.entry

/-- The same frame with neither codec. -/
def Frame.plain (f : Frame) : Frame := ⟨f.header, f.witnesses, .raw f.body.record, .whole⟩

/-- The opened form `charge::pair` returns beside the stored one, for read-back: the 16-byte opened tag, the opening length, the opening and
the plaintext entry. -/
def opened (f : Frame) : Nat := 16 + 4 + opening f.header + f.entry

/-! ## One record -/

theorem charge_stored (f : Frame) : f.charge = f.stored := by
  have pos : f.stored ≠ 0 := by
    unfold Frame.stored
    omega
  exact ite_eq_right pos

theorem charge_whole (h : Header) (w : Nat) (b : Body) :
    (Frame.mk h w b .whole).charge =
      243 + bit h.timed 8 + bit h.placed 8 + bit h.restore 33 + 24 * w + b.len := by
  rw [charge_stored]
  simp only [Frame.stored, Frame.entry, sealed, opening, Header.len, locator, fixedHeader, chunkEntry, tag, salt]
  omega

/-- Every framed record charges at least 243 bytes. -/
theorem charge_floor (f : Frame) : 243 ≤ f.charge := by
  rw [charge_stored]
  obtain ⟨_, _, _, wire⟩ := f
  cases wire <;>
    simp only [Frame.stored, Frame.entry, sealed, opening, Header.len, locator, fixedHeader, chunkEntry, tag, salt] <;>
    omega

/-- A timed record below zstd's threshold charges at least its raw frame or an LZ4 frame of an empty block. -/
theorem record_floor (f : Frame) (lawful : f.Lawful) (timed : f.header.timed = true)
    (small : f.body.record < appendHalf) : min (251 + f.body.record) 261 ≤ f.charge := by
  obtain ⟨h, w, b, wire⟩ := f
  obtain ⟨_, lb, _⟩ := lawful
  have eight : bit h.timed 8 = 8 := by
    have t : h.timed = true := timed
    simp [bit, t]
  rw [charge_stored]
  cases b with
  | packed r z =>
    obtain ⟨big, _⟩ := lb
    have less : r < appendHalf := small
    omega
  | raw r =>
    cases wire <;>
      simp only [Frame.stored, Frame.entry, Body.len, Body.record, sealed, opening, Header.len, locator, fixedHeader,
        chunkEntry, tag, salt] <;>
      omega

/-- LZ4 only lowers the charge of the same entry. -/
theorem lz4_lowers (h : Header) (w : Nat) (b : Body) (s : Nat)
    (lawful : Wire.Lawful (Frame.entry ⟨h, w, b, .whole⟩) (.lz4 s)) :
    (Frame.mk h w b (.lz4 s)).charge < (Frame.mk h w b .whole).charge := by
  rw [charge_stored, charge_stored]
  obtain ⟨_, _, smaller⟩ := lawful
  revert smaller
  simp only [Frame.stored, Frame.entry, sealed, locator, fixedHeader, chunkEntry, tag, salt]
  intro smaller
  omega

/-- zstd only shortens the entry of the same record. -/
theorem zstd_lowers (r z : Nat) (lawful : Body.Lawful (.packed r z)) :
    (Body.packed r z).len < (Body.raw r).len := by
  obtain ⟨_, smaller⟩ := lawful
  show 4 + z < r
  omega

/-- A lawful frame charges at most its plain charge. -/
theorem charge_le_plain (f : Frame) (lawful : f.Lawful) : f.charge ≤ f.plain.charge := by
  obtain ⟨_, _, b, wire⟩ := f
  obtain ⟨_, lb, lw⟩ := lawful
  rw [charge_stored, charge_stored]
  revert lb lw
  cases b <;> cases wire <;>
    simp only [Frame.plain, Frame.stored, Frame.entry, Body.len, Body.record, Body.Lawful, Wire.Lawful, sealed,
      locator, fixedHeader, chunkEntry, tag, salt] <;>
    intros <;> omega

/-- Positions do not determine bytes: one more body byte is one more charged byte. -/
theorem charge_apart (h : Header) (w r : Nat) :
    (Frame.mk h w (.raw (r + 1)) .whole).charge = (Frame.mk h w (.raw r) .whole).charge + 1 := by
  rw [charge_whole, charge_whole]
  simp only [Body.len]
  omega

/-- Replay recharges a record from the stored length its opened tag carries (`charge::opened`). -/
def replayed (f : Frame) : Nat := retained f.stored

theorem replay_eq (f : Frame) : replayed f = f.charge := rfl

/-- The bytes the writer reads back are not the bytes it is charged. -/
theorem opened_apart (h : Header) (w : Nat) (b : Body) :
    (Frame.mk h w b .whole).charge = opened (Frame.mk h w b .whole) + 123 := by
  rw [charge_stored]
  simp only [Frame.stored, opened, sealed, locator, fixedHeader, chunkEntry, tag, salt]
  omega

/-! ## Groups -/

def total : List Nat → Nat
  | [] => 0
  | x :: xs => x + total xs

theorem total_append : ∀ xs ys : List Nat, total (xs ++ ys) = total xs + total ys
  | [], ys => by simp [total]
  | x :: xs, ys => by
      simp only [List.cons_append, total]
      rw [total_append xs ys]
      omega

/-- The charges of a sealed group, in position order. -/
def group (fs : List Frame) : Nat := total (fs.map Frame.charge)

def Frame.positions (_ : Frame) : Nat := 1

/-- A group of `n` positions charges at least `243 n` bytes. -/
theorem group_floor : ∀ fs : List Frame, 243 * fs.length ≤ group fs
  | [] => by simp [group, total]
  | f :: fs => by
      have ih := group_floor fs
      have hf := charge_floor f
      simp only [group, List.map_cons, total, List.length_cons] at ih ⊢
      omega

/-- `LogBudget::admit`: the group's sum against the class ceiling less the stock, saturating; no quota admits all.
The `u64` overflow refusals of `checked_add` are not modelled. -/
def admit (limit : Option Nat) (held : Nat) (charges : List Nat) (c : LogHeadroom.Class) : Option Nat :=
  match limit with
  | none => some (held + total charges)
  | some T =>
    if total charges ≤ LogHeadroom.ceiling T c - held then some (held + total charges) else none

/-- A group is charged whole or refused whole. -/
theorem admit_whole (T held : Nat) (cs : List Nat) (c : LogHeadroom.Class) :
    admit (some T) held cs c = some (held + total cs) ∨ admit (some T) held cs c = none := by
  by_cases fits : total cs ≤ LogHeadroom.ceiling T c - held
  · left
    simp only [admit, ite_eq_left fits]
  · right
    simp only [admit, ite_eq_right fits]

/-- On a group of positive charge the Rust comparison is `LogHeadroom.run`. -/
theorem admit_run (T held : Nat) (cs : List Nat) (c : LogHeadroom.Class) (pos : 0 < total cs) :
    admit (some T) held cs c = LogHeadroom.run T held [(c, total cs)] := by
  simp only [admit, LogHeadroom.run]
  by_cases fits : held + total cs ≤ LogHeadroom.ceiling T c
  · have g : total cs ≤ LogHeadroom.ceiling T c - held := by omega
    rw [ite_eq_left g, ite_eq_left fits]
  · have g : ¬ total cs ≤ LogHeadroom.ceiling T c - held := by omega
    rw [ite_eq_right g, ite_eq_right fits]

/-- Every sealed group has positive charge. -/
theorem group_pos (fs : List Frame) (nonempty : fs ≠ []) : 0 < group fs := by
  cases fs with
  | nil => exact absurd rfl nonempty
  | cons f rest =>
    have hf := charge_floor f
    simp only [group, List.map_cons, total]
    omega

/-- So `admit` is `run` on every group the writer prepares. -/
theorem admit_frames (T held : Nat) (fs : List Frame) (c : LogHeadroom.Class) (nonempty : fs ≠ []) :
    admit (some T) held (fs.map Frame.charge) c = LogHeadroom.run T held [(c, group fs)] :=
  admit_run T held _ c (group_pos fs nonempty)

/-- Only an empty group separates the saturating comparison from `run`: above the ceiling it is admitted. -/
theorem admit_empty :
    admit (some 65536) 60000 [] .client = some 60000 ∧
    LogHeadroom.run 65536 60000 [(.client, 0)] = none := by
  decide

/-! ## Machine width -/

/-- `u64::MAX + 1`. -/
def word : Nat := 18446744073709551616

/-- `u64::checked_add`. -/
def checkedAdd (a b : Nat) : Option Nat := if a + b < word then some (a + b) else none

/-- `try_fold(held, u64::checked_add)`. -/
def foldChecked : Nat → List Nat → Option Nat
  | held, [] => some held
  | held, x :: xs =>
    match checkedAdd held x with
    | none => none
    | some next => foldChecked next xs

/-- The checked fold refuses exactly when the whole sum does not fit. -/
theorem foldChecked_eq : ∀ (xs : List Nat) (held : Nat), held < word →
    foldChecked held xs = if held + total xs < word then some (held + total xs) else none
  | [], held, small => by
      have same : held + total [] = held := rfl
      rw [same, ite_eq_left small]
      rfl
  | x :: xs, held, _ => by
      have sum : held + total (x :: xs) = held + x + total xs := by
        simp only [total]
        omega
      rw [sum]
      by_cases next : held + x < word
      · have ih := foldChecked_eq xs (held + x) next
        simp only [foldChecked, checkedAdd, ite_eq_left next]
        exact ih
      · have big : ¬ held + x + total xs < word := by omega
        simp only [foldChecked, checkedAdd, ite_eq_right next, ite_eq_right big]

/-- `LogBudget::admit` with both `checked_add`s. After the group is summed it is `log_headroom::stock` (link area
`log_headroom`). -/
def admitWord (limit : Option Nat) (held : Nat) (charges : List Nat) (c : LogHeadroom.Class) : Option Nat :=
  match foldChecked 0 charges with
  | none => none
  | some bytes =>
    match limit with
    | none => checkedAdd held bytes
    | some T => if bytes ≤ LogHeadroom.ceiling T c - held then checkedAdd held bytes else none

theorem ceiling_le (T : Nat) (c : LogHeadroom.Class) : LogHeadroom.ceiling T c ≤ T := by
  cases c <;> simp only [LogHeadroom.ceiling] <;> omega

/-- Under a quota the overflow refusals never decide: a sum that does not fit `u64` is already over the ceiling, and an
admitted stock is at most the quota. -/
theorem quota_exact (T held : Nat) (cs : List Nat) (c : LogHeadroom.Class) (quota : T < word) (stock : held < word) :
    admitWord (some T) held cs c = admit (some T) held cs c := by
  have sum := foldChecked_eq cs 0 (by decide)
  rw [Nat.zero_add] at sum
  have top := ceiling_le T c
  by_cases small : total cs < word
  · rw [ite_eq_left small] at sum
    by_cases fits : total cs ≤ LogHeadroom.ceiling T c - held
    · have room : held + total cs < word := by omega
      simp only [admitWord, admit, sum, checkedAdd, ite_eq_left fits, ite_eq_left room]
    · simp only [admitWord, admit, sum, ite_eq_right fits]
  · rw [ite_eq_right small] at sum
    have over : ¬ total cs ≤ LogHeadroom.ceiling T c - held := by omega
    simp only [admitWord, admit, sum, ite_eq_right over]

/-- Without a quota the new stock must still fit `u64`. -/
theorem no_quota (held : Nat) (cs : List Nat) (c : LogHeadroom.Class) :
    admitWord none held cs c = if held + total cs < word then some (held + total cs) else none := by
  have sum := foldChecked_eq cs 0 (by decide)
  rw [Nat.zero_add] at sum
  by_cases small : total cs < word
  · rw [ite_eq_left small] at sum
    simp only [admitWord, sum, checkedAdd]
  · rw [ite_eq_right small] at sum
    have big : ¬ held + total cs < word := by omega
    simp only [admitWord, sum, ite_eq_right big]

/-- Without a quota the two models differ at the last byte. -/
theorem overflow_apart :
    admit none 18446744073709551615 [1] .client = some 18446744073709551616 ∧
    admitWord none 18446744073709551615 [1] .client = none := by
  decide

/-- A group that reaches the ceiling exactly is admitted, and any group one byte larger is refused. -/
theorem one_short (T held : Nat) (cs ds : List Nat) (c : LogHeadroom.Class)
    (edge : held + total cs = LogHeadroom.ceiling T c) (more : total ds = total cs + 1) :
    admit (some T) held cs c = some (LogHeadroom.ceiling T c) ∧ admit (some T) held ds c = none := by
  have fits : total cs ≤ LogHeadroom.ceiling T c - held := by omega
  have over : ¬ total ds ≤ LogHeadroom.ceiling T c - held := by omega
  constructor
  · simp only [admit, ite_eq_left fits]
    rw [edge]
  · simp only [admit, ite_eq_right over]

/-- The bytes the submission loop reports in flight for a group, the length of its records and at least one, are the
group's charge. -/
theorem flight_bytes (fs : List Frame) (nonempty : fs ≠ []) : max 1 (total (fs.map Frame.stored)) = group fs := by
  have same : fs.map Frame.stored = fs.map Frame.charge :=
    List.map_congr_left fun f _ => (charge_stored f).symm
  have pos := group_pos fs nonempty
  rw [same]
  show max 1 (group fs) = group fs
  omega

/-- The least timed frame charges 251 and the least untimed one 243. -/
theorem least :
    (Frame.mk ⟨true, false, false⟩ 0 (.raw 0) .whole).charge = 251 ∧
    (Frame.mk ⟨false, false, false⟩ 0 (.raw 0) .whole).charge = 243 := by
  decide

/-- Grouping alone refuses: a 251-byte record fits the client stock by itself, and the same record behind a
243-byte record in one group is refused whole. -/
theorem grouping :
    admit (some 65536) 48900 [251] .client = some 49151 ∧
    admit (some 65536) 48900 [243, 251] .client = none := by
  decide

/-! ## Unknown outcomes and trims -/

/-- `refresh_published`: the stock becomes the replayed charges of the acknowledged prefix above the floor. -/
def refresh (acked : List Nat) : Nat := total acked

/-- A prepared group's charge is committed with the cursor before the send. After an unknown outcome the stock holds
it whatever landed. Recovery keeps the first `k` records of the group in the acknowledged prefix (`k = 0` when none
landed, `k = cs.length` when all did), and the refreshed stock keeps exactly their charges. -/
theorem unknown_refresh (acked cs : List Nat) (k : Nat) :
    refresh acked + total cs = total acked + total cs ∧
    refresh (acked ++ cs.take k) = total acked + total (cs.take k) ∧
    total (cs.take k) ≤ total cs ∧
    refresh (acked ++ cs.take 0) = refresh acked ∧
    refresh (acked ++ cs.take cs.length) = refresh acked + total cs := by
  have split := total_append (cs.take k) (cs.drop k)
  rw [List.take_append_drop] at split
  refine ⟨rfl, total_append _ _, by omega, ?_, ?_⟩
  · simp [refresh]
  · simp [refresh, total_append]

/-- `Charges::trim`: the rows after a trim of the first `k`. -/
def trimmed (rows : List Nat) (k : Nat) : List Nat := rows.drop k

/-- A trim frees exactly the charges of the rows it removes. -/
theorem trim_frees (rows : List Nat) (k : Nat) :
    total rows = total (rows.take k) + total (trimmed rows k) := by
  have split := total_append (rows.take k) (rows.drop k)
  rw [List.take_append_drop] at split
  exact split

end RTDB.Writer.RecordCharge
