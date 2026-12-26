import RTDB.Recovery.CanonicalPages

set_option autoImplicit false

/-!
# RTDB.Read.PageBytes

A page of a data file decodes to the page that was written, or is refused.

The file's directory holds a digest of each page's stored bytes, and `PageDirectory::verify` refuses bytes with another
digest before they are decoded. So the digest settles which bytes are decoded, whatever the store or a cache returns, and
the decoder owes only `RoundTrips`: it reads back what the writer encoded. What it does with any other bytes is
irrelevant, and unlike a catalog page (`CanonicalPages.checked`) no second encoding is compared.

`Distinct` is that the digest tells the written bytes from the ones returned (X-1, digests are not broken).
-/

namespace RTDB.Read.PageBytes

open RTDB.Recovery.CanonicalPages (Codec RoundTrips)

variable {V D : Type}

/-- The production read: refuse another digest, then decode. -/
def read [DecidableEq D] (c : Codec V) (digest : List UInt8 → D) (published : D) (stored : List UInt8) : Option V :=
  if digest stored = published then c.dec stored else none

/-- The digest tells `written` from the bytes `returned`. -/
def Distinct (digest : List UInt8 → D) (written returned : List UInt8) : Prop :=
  digest returned = digest written → returned = written

/-- A page reads as it was written, or is refused. -/
theorem read_is_written_or_refused [DecidableEq D] (c : Codec V) (round : RoundTrips c) (digest : List UInt8 → D)
    (v : V) (returned : List UInt8) (distinct : Distinct digest (c.enc v) returned) :
    read c digest (digest (c.enc v)) returned = some v ∨ read c digest (digest (c.enc v)) returned = none := by
  unfold read
  by_cases same : digest returned = digest (c.enc v)
  · rw [ite_eq_left same, distinct same]
    exact Or.inl (round v)
  · rw [ite_eq_right same]
    exact Or.inr rfl

/-- The written bytes are never refused. -/
theorem written_reads [DecidableEq D] (c : Codec V) (round : RoundTrips c) (digest : List UInt8 → D) (v : V) :
    read c digest (digest (c.enc v)) (c.enc v) = some v := by
  unfold read
  rw [ite_eq_left rfl]
  exact round v

/-- Without a directory the bytes are the store's word: a page reads as written when they come back unchanged (X-2). -/
theorem unverified_reads (c : Codec V) (round : RoundTrips c) (v : V) (returned : List UInt8)
    (unchanged : returned = c.enc v) : c.dec returned = some v := by
  rw [unchanged]
  exact round v

/-- A codec that reads the first byte. -/
def firstByte : Codec UInt8 := ⟨fun v => [v], fun bytes => bytes.head?⟩

/-- Control: a changed byte decodes to another page, and only the digest refuses it. -/
theorem an_unverified_page_is_another :
    firstByte.dec [8] = some 8 ∧ read firstByte id (firstByte.enc 7) [8] = none := by
  constructor <;> decide

/-- These decoders also accept caller input. A stored page has no caller to blame. -/
def sharedDecoder (event arrow rtdbArrow : Bool) : Prop :=
  event = true ∨ arrow = true ∨ rtdbArrow = true

inductive ReadFailure where
  | damage
  | unavailable

def unreadAs (endedEarly : Bool) : ReadFailure :=
  if endedEarly then .damage else .unavailable

/-- A wrapped refusal from the store takes precedence over the outer I/O kind. -/
def reportedFailure (embedded : Option V) (endedEarly : Bool) : Sum V ReadFailure :=
  match embedded with
  | some anomaly => .inl anomaly
  | none => .inr (unreadAs endedEarly)

theorem reported_damage_iff (embedded : Option V) (endedEarly : Bool) :
    reportedFailure embedded endedEarly = .inr .damage ↔ embedded = none ∧ endedEarly = true := by
  cases embedded <;> cases endedEarly <;> simp [reportedFailure, unreadAs]

theorem blame_exhausted (event arrow rtdbArrow : Bool) :
    ¬ sharedDecoder event arrow rtdbArrow ↔ event = false ∧ arrow = false ∧ rtdbArrow = false := by
  cases event <;> cases arrow <;> cases rtdbArrow <;> simp [sharedDecoder]

end RTDB.Read.PageBytes
