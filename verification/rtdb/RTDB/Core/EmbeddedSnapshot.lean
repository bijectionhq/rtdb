import RTDB.Core.Resolve

/-! The retained projections of typed-memory/src/memory/snapshot.rs.
The input is one frozen cut. Wire records are typed, after successful field
codecs and validation, with the original database and key. No byte decoder,
authenticity, matching of distinct fingerprints or atomic capture theorem. -/

namespace RTDB.Core.EmbeddedSnapshot

open Resolve.Retained

variable {A : Type}

/-- The payload includes the recorded head and result or cause.
The position common to both wire arms is factored out after head validation. -/
inductive Recorded (A : Type) where
  | applied (answer : A)
  | refused (answer : A)

def Recorded.decision : Recorded A → Decision A
  | .applied a => .applied a
  | .refused a => .refused a

structure Body (A : Type) where
  fingerprint : Digest
  recorded : Recorded A
  units : List Digest
  tables : List Nat
  anyTable : Bool
  since : Nat

inductive Receipt (A : Type) where
  | comparable (pos : Pos) (body : Body A)
  | redacted (pos : Pos)

/-- Common projection for an ordinary submission without folds before
the first erase. The embedded producer supplies its own fingerprint. -/
def ofTx (fp : Digest) (tx : Tx A) : Option (Receipt A) :=
  match tx.decision with
  | .applied a => some (.comparable tx.pos ⟨fp, .applied a, tx.units, [], false, 0⟩)
  | .refused a => some (.comparable tx.pos ⟨fp, .refused a, tx.units, [], false, 0⟩)
  | .sourcesRetired => none

/-- Standalone family order after Family::record. Table names project
to their bound prefixes. Sequence is reconstructed in erase cut order. -/
structure Erase where
  sequence : Nat
  units : List Digest
  tables : List Nat

abbrev EraseRow := List Digest × List Nat

def eraseRow (e : Erase) : EraseRow := (e.units, e.tables)

/-- Family::encode_snapshot omits sequence. The independent database
records in increasing cut order, starting at epoch one. -/
def number : Nat → List EraseRow → List Erase
  | _, [] => []
  | n, r :: rs => ⟨n, r.1, r.2⟩ :: number (n + 1) rs

theorem renumber (rows : List EraseRow) (n : Nat) :
    number n ((number n rows).map eraseRow) = number n rows := by
  induction rows generalizing n with
  | nil => rfl
  | cons r rs ih => simp [number, eraseRow, ih]

def covered (ledger : List Erase) (b : Body A) : Bool :=
  ledger.any fun e =>
    b.units.any (fun u => e.units.contains u) ||
      (decide (b.since < e.sequence) &&
        (b.anyTable || b.tables.any (fun t => e.tables.contains t)))

def mask (ledger : List Erase) : Receipt A → Receipt A
  | .redacted p => .redacted p
  | .comparable p b => if covered ledger b then .redacted p else .comparable p b

/-- MemoryReceipt::read followed by replay_ordered on an occupied live key,
after family, ticket and scope checks. wanted is needed only for comparison. -/
def retry (ledger : List Erase) (wanted : Digest) (r : Receipt A) : Observation A :=
  match mask ledger r with
  | .redacted p => .unverifiable p
  | .comparable p b =>
    if wanted = b.fingerprint then .original p b.recorded.decision else .conflict

/-- At one principal and retry identity. The optional tail is the comparable tag. -/
structure Wire (A : Type) where
  position : Pos
  tail : Option (Body A)

def encodeReceipt (ledger : List Erase) : Receipt A → Wire A
  | .redacted p => ⟨p, none⟩
  | .comparable p b => ⟨p, if covered ledger b then none else some b⟩

def decodeReceipt (w : Wire A) : Receipt A :=
  match w.tail with
  | none => .redacted w.position
  | some b => .comparable w.position b

inductive Family where
  | standalone (ledger : List Erase)
  | linked
  | unsettled

def exportReceipt (family : Family) (r : Receipt A) : Option (Wire A) :=
  match family with
  | .standalone ledger => some (encodeReceipt ledger r)
  | .linked | .unsettled => none

theorem unsupported (r : Receipt A) :
    exportReceipt .linked r = none ∧ exportReceipt .unsettled r = none := ⟨rfl, rfl⟩

theorem decoded_mask (ledger : List Erase) (r : Receipt A) :
    decodeReceipt (encodeReceipt ledger r) = mask ledger r := by
  cases r with
  | redacted => rfl
  | comparable p b => cases h : covered ledger b <;> simp [encodeReceipt, decodeReceipt, mask, h]

/-- Permanent redaction is safe even if the next question follows more
local erases. An uncovered row must carry its fold dependencies forward. -/
theorem retry_extension (ledger more : List Erase) (fingerprint : Digest) (r : Receipt A) :
    retry (ledger ++ more) fingerprint (decodeReceipt (encodeReceipt ledger r)) =
      retry (ledger ++ more) fingerprint r := by
  rw [decoded_mask]
  cases r with
  | redacted => rfl
  | comparable p b =>
    cases h : covered ledger b with
    | false => simp [mask, h]
    | true =>
      have hit : covered (ledger ++ more) b = true := by
        unfold covered at h ⊢
        obtain ⟨e, mem, hit⟩ := List.any_eq_true.mp h
        exact List.any_eq_true.mpr ⟨e, List.mem_append.mpr (.inl mem), hit⟩
      simp [retry, mask, h, hit]

theorem retry_roundtrip (ledger : List Erase) (fingerprint : Digest) (r : Receipt A) :
    retry ledger fingerprint (decodeReceipt (encodeReceipt ledger r)) =
      retry ledger fingerprint r := by
  simpa using retry_extension ledger [] fingerprint r

theorem retry_clear (wanted : Digest) (p : Pos) (b : Body A) :
    retry [] wanted (decodeReceipt (encodeReceipt [] (.comparable p b))) =
      if wanted = b.fingerprint then .original p b.recorded.decision else .conflict := by
  rw [retry_roundtrip]
  simp [retry, mask, covered]

/-- A folded refusal survives an erase already reflected at decision
time. A second erase reaching the same table withholds even the cause. -/
theorem folded_refusal (fp : Digest) (cause : A) :
    let before := number 1 [([], [7])]
    let later := number 2 [([], [7])]
    let r : Receipt A := .comparable 2 ⟨fp, .refused cause, [], [7], false, 1⟩
    let restored := decodeReceipt (encodeReceipt before r)
    retry before fp restored = .original 2 (.refused cause) ∧
      retry (before ++ later) fp restored = .unverifiable 2 := by
  constructor
  · change (if fp = fp then Observation.original 2 (.refused cause) else .conflict) = _
    rw [if_pos rfl]
  · rfl

/-- The same scoped directory is used for retry_route and comparison.
The horizon is decoded from the retry identity. No history-floor filter. -/
structure Key where
  principal : Digest
  ticket : List UInt8
  horizon : Option Time

abbrev Directory (A : Type) := Key → Option (Receipt A)

def reopen (ledger : List Erase) (rows : Directory A) : Directory A :=
  fun k => ((rows k).map (encodeReceipt ledger)).map decodeReceipt

def probe (rows : Directory A) (k : Key) (lower : Option Time)
    (ledger : List Erase) (wanted : Digest) : Observation A :=
  if reached lower k.horizon then .expired else
  match rows k with
  | none => .miss
  | some r => retry ledger wanted r

theorem probe_reopened (ledger more : List Erase) (rows : Directory A)
    (k : Key) (lower : Option Time) (wanted : Digest) :
    probe (reopen ledger rows) k lower (ledger ++ more) wanted =
      probe rows k lower (ledger ++ more) wanted := by
  cases h : rows k <;> simp [probe, reopen, h, retry_extension]

theorem occupied (ledger : List Erase) (rows : Directory A) (k : Key) :
    (reopen ledger rows k).isSome = (rows k).isSome := by
  cases h : rows k <;> simp [reopen, h]

/-- The record's dependency descriptor travels with the body. The caller
still has to open both tokens, check erasure and validate the recipe. -/
structure Held (E : Type) where
  position : Pos
  body : List UInt8
  erasure : E

variable {E : Type}

abbrev Handle := Pos × Digest

def handle (digest : List UInt8 → Digest) (a : Held E) : Handle :=
  (a.position, digest a.body)

def lookupHeld (digest : List UInt8 → Digest) (key : Handle) : List (Held E) → Option (Held E)
  | [] => none
  | a :: rows => if handle digest a = key then some a else lookupHeld digest key rows

/-- Re-index by position and body on decode. Even the erasure descriptor
agrees with the live lookup after equivalent reclaim. -/
theorem held_reopened (digest : List UInt8 → Digest) (key : Handle)
    (floor : Pos) (rows : List (Held E)) :
    lookupHeld digest key (rows.filter fun a => decide (floor ≤ a.position)) =
      if floor ≤ key.1 then lookupHeld digest key rows else none := by
  induction rows with
  | nil => simp [lookupHeld]
  | cons a rows ih =>
    by_cases same : handle digest a = key
    · subst key
      by_cases keep : floor ≤ a.position
      · simp [lookupHeld, keep, handle]
      · simpa [lookupHeld, handle, keep] using ih
    · by_cases keep : floor ≤ a.position <;> simp [lookupHeld, keep, same, ih]

structure Fence where
  through : Nat
  marker : Pos
  cap : Pos
  capTime : Option Time

structure Succession where
  predecessor : Iid
  successor : Iid
  cut : Pos
  cutTime : Option Time

structure TurnRow (F : Type) where
  sequence : Nat
  principal : Digest
  lapse : Time
  footprint : List F

/-- Entries in ascending sequence order, with footprints already opened.
Limits are the optional (outstanding, attempt lease in microseconds) header. -/
structure Book (F : Type) where
  limits : Option (Nat × Nat)
  sequence : Nat
  fence : Option Fence
  succession : Option Succession
  live : List (TurnRow F)

variable {F : Type}

def fenceHigh (b : Book F) := (b.fence.map Fence.through).getD 0

def Bounded (b : Book F) : Prop :=
  fenceHigh b ≤ b.sequence ∧ ∀ t ∈ b.live, t.sequence ≤ b.sequence

/-- decode_book installs the fence before restoring turns, then calls
resume_above even if the last issued ticket has already left the book. -/
def decodeBook (b : Book F) : Book F :=
  let restored := b.live.foldl (fun high t => max high t.sequence) (fenceHigh b)
  { b with sequence := max restored b.sequence }

private theorem restore_bound (rows : List (TurnRow F)) (top start : Nat)
    (initial : start ≤ top) (bound : ∀ t ∈ rows, t.sequence ≤ top) :
    rows.foldl (fun high t => max high t.sequence) start ≤ top := by
  induction rows generalizing start with
  | nil => exact initial
  | cons t ts ih =>
    exact ih (max start t.sequence) (Nat.max_le.mpr ⟨initial, bound t (by simp)⟩)
      (fun r mem => bound r (List.mem_cons_of_mem _ mem))

theorem book_roundtrip (b : Book F) (valid : Bounded b) : decodeBook b = b := by
  simp [decodeBook, Nat.max_eq_right (restore_bound b.live b.sequence (fenceHigh b) valid.1 valid.2)]

/-- Book::reserve after deadline, stock and footprint checks. -/
def nextTicket (b : Book F) : Option Nat :=
  if b.sequence < 2 ^ 64 - 1 then some (b.sequence + 1) else none

def expire (b : Book F) (now : Time) : Book F :=
  { b with live := b.live.filter fun t => decide (now < t.lapse) }

/-- Single enabled grant from an empty book with one slot and lease one,
followed by expiry. Forget only the high water mark in the retained book. -/
theorem sequence_matters (principal : Digest) (footprint : F) :
    let idle : Book F := ⟨some (1, 1), 0, none, none, []⟩
    let issued := { idle with sequence := 1, live := [⟨1, principal, 1, [footprint]⟩] }
    let spent := expire issued 1
    nextTicket idle = some 1 ∧
    { spent with sequence := 0 } = idle ∧
    nextTicket (decodeBook idle) = some 1 ∧ nextTicket (decodeBook spent) = some 2 := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- The projections used together by one reopening. floor is FrozenPins::floor
at the captured head, witnessed is the separately serialized lower time.
Other history and admission fields must be validated before these queries. -/
structure Cut (A E F : Type) where
  floor : Pos
  witnessed : Option Time
  receipts : Directory A
  answers : List (Held E)
  book : Book F

structure Frame (A E F : Type) where
  floor : Pos
  witnessed : Option Time
  erases : List EraseRow
  receipts : Key → Option (Wire A)
  answers : List (Held E)
  book : Book F

def encode (family : Family) (cut : Cut A E F) : Option (Frame A E F) :=
  match family with
  | .linked | .unsettled => none
  | .standalone ledger =>
    some ⟨cut.floor, cut.witnessed, ledger.map eraseRow,
      fun k => (cut.receipts k).map (encodeReceipt ledger),
      cut.answers.filter (fun a => decide (cut.floor ≤ a.position)), cut.book⟩

def restore (frame : Frame A E F) : Cut A E F :=
  ⟨frame.floor, frame.witnessed, fun k => (frame.receipts k).map decodeReceipt,
    frame.answers, decodeBook frame.book⟩

theorem no_family_frame (cut : Cut A E F) :
    encode .linked cut = none ∧ encode .unsettled cut = none := ⟨rfl, rfl⟩

theorem roundtrip (cut : Cut A E F) (rows : List EraseRow) (valid : Bounded cut.book) :
    ∃ frame, encode (.standalone (number 1 rows)) cut = some frame ∧
      (restore frame).floor = cut.floor ∧
      (restore frame).book = cut.book ∧
      (∀ digest key, lookupHeld digest key (restore frame).answers =
        if cut.floor ≤ key.1 then lookupHeld digest key cut.answers else none) ∧
      ∀ (more : List Erase) k wanted,
        probe (restore frame).receipts k (restore frame).witnessed (number 1 frame.erases ++ more) wanted =
          probe cut.receipts k cut.witnessed (number 1 rows ++ more) wanted := by
  refine ⟨_, rfl, rfl, book_roundtrip cut.book valid, ?_, ?_⟩
  · intro digest key
    exact held_reopened digest key cut.floor cut.answers
  · intro more k wanted
    change probe (reopen (number 1 rows) cut.receipts) k cut.witnessed
      (number 1 ((number 1 rows).map eraseRow) ++ more) wanted = _
    rw [renumber]
    exact probe_reopened (number 1 rows) more cut.receipts k cut.witnessed wanted

end RTDB.Core.EmbeddedSnapshot
