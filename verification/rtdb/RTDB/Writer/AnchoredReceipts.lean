import Std

/-!
Anchored receipts are read where they are written (SHARD-v1 §11 F8).

Source, bound in `shells/anchored-receipts.json`:
- `tx-derive/src/family/request.rs` wraps the encoded request in optional fence, admission and custody headers before adding the place tag.
  `split_anchor` strips the complete tag and takes four place bytes; the link area `anchored_request` binds both to
  `family/request/placed.rs`.
  A home payload may start with the same byte as the place tag.
- `fold-core/src/temporal/time_map.rs` appends the four place bytes to the entire home ID.
  `receipt_anchor` strips that exact prefix and accepts only zero or four remaining bytes.
- `tx/src/transact/receipts.rs`: `StoredReceipt::of` takes the transaction's anchor and `row` builds the
  `ReceiptRow` at it.
- `tx/src/transact/db_writer.rs`: `ReceiptRow::cells` writes `_id = id()`, `columns` recovers the anchor from
  `_id` alone (the body does not carry it), and `append` stages the row at `TableIids::at(anchor, id())`;
  `Reads::receipt_at` holds `ReadKey::Receipt` at the anchor it is given, which `decide_request` and `read_keys`
  give as the request's anchor.
- `fold-persisted/src/persisted/read_set/prefetch.rs`: `ReadKey::Receipt` reads `TableIids::at(anchor,
  anchored_receipt_id(anchor, ..))`.
- `value/src/id.rs`: `TableIids::at` is `of` at `Home` and `placed` at a place.

Bytes, receipt keys and iids are opaque; `receipt_id` and the table's iid derivation are functions.
-/

namespace RTDB.Writer.AnchoredReceipts

def requestBinding (sameKey : Bool) (admitted committed : Int) (frame : Option (Int × Int)) : Prop :=
  sameKey = true ∧ match frame with
    | none => admitted ≤ committed
    | some (observed, assigned) => admitted = observed ∧ committed = assigned

theorem a_record_binds_its_key_and_clocks {sameKey : Bool} {admitted committed : Int}
    {frame : Option (Int × Int)} (bound : requestBinding sameKey admitted committed frame) :
    sameKey = true ∧ (frame = none → admitted ≤ committed) ∧
      (frame ≠ none → frame = some (admitted, committed)) := by
  refine ⟨bound.1, ?_, ?_⟩
  · intro absent
    subst frame
    exact bound.2
  · intro present
    cases frame with
    | none => exact (present rfl).elim
    | some pair =>
      obtain ⟨observed, assigned⟩ := pair
      have clocks : admitted = observed ∧ committed = assigned := bound.2
      rw [clocks.1, clocks.2]

def backsPayload (supplied admitted : Bool) : Prop :=
  supplied = true → admitted = true

def sameAdmission (recorded supplied equal : Bool) : Prop :=
  (recorded = false ∧ supplied = false) ∨ (recorded = true ∧ supplied = true ∧ equal = true)

/-- The peer opens the supplied payload against the recorded permit before installing the request. -/
theorem forwarded_payload_is_recorded (recorded admitted equal : Bool)
    (evidence : backsPayload true admitted)
    (checked : admitted = true → sameAdmission recorded true equal) :
    admitted = true ∧ recorded = true ∧ equal = true := by
  have present := evidence rfl
  have agrees := checked present
  exact ⟨present, by simpa [sameAdmission] using agrees⟩

variable {B K Iid : Type} [DecidableEq B]

/-- `rtdb_value::id::Place`; a place's bytes are 4 long (`[u8; 4]`), carried as `WellFormed`. -/
inductive Place (Byte : Type) where
  | home
  | inPlace (bytes : List Byte)
  deriving DecidableEq

/-- A place is 4 bytes. -/
def Place.WellFormed : Place B → Prop
  | .home => True
  | .inPlace bytes => bytes.length = 4

/-- `<[u8]>::strip_prefix`. -/
def stripPrefix : List B → List B → Option (List B)
  | [], bytes => some bytes
  | _ :: _, [] => none
  | t :: ts, b :: bs => if t = b then stripPrefix ts bs else none

/-- `<[u8]>::split_first_chunk::<n>`. -/
def firstChunk (n : Nat) (bytes : List B) : Option (List B × List B) :=
  if n ≤ bytes.length then some (bytes.take n, bytes.drop n) else none

/-- `split_anchor`: the anchor place and the encoding after it. -/
def splitAnchor (tag bytes : List B) : Place B × List B :=
  match (stripPrefix tag bytes).bind (firstChunk 4) with
  | some (place, rest) => (.inPlace place, rest)
  | none => (.home, bytes)

/-- `GuardedWrite::canonical_request` over the framed encoding `payload`. -/
def canonical (tag : List B) : Place B → List B → List B
  | .home, payload => payload
  | .inPlace place, payload => tag ++ place ++ payload

/-- `RecordedRequest::anchor`, and through it `ResolvedTransact::anchor`. -/
def requestAnchor (tag bytes : List B) : Place B := (splitAnchor tag bytes).1

theorem stripPrefix_append (tag rest : List B) : stripPrefix tag (tag ++ rest) = some rest := by
  induction tag with
  | nil => rfl
  | cons t ts ih => simp [stripPrefix, ih]

theorem stripPrefix_of_head (t : B) (ts payload : List B) (head : payload.head? ≠ some t) :
    stripPrefix (t :: ts) payload = none := by
  cases payload with
  | nil => rfl
  | cons b bs =>
    have distinct : t ≠ b := fun same => head (by simp [same])
    simp [stripPrefix, distinct]

/-- An anchored request's canonical bytes split back into its place and its encoding. -/
theorem an_anchored_request_splits_at_its_place (tag place payload : List B) (four : place.length = 4) :
    splitAnchor tag (canonical tag (.inPlace place) payload) = (.inPlace place, payload) := by
  have chunk : firstChunk 4 (place ++ payload) = some (place, payload) := by
    have long : 4 ≤ (place ++ payload).length := by
      rw [List.length_append, four]
      omega
    unfold firstChunk
    rw [ite_eq_left long, List.take_left' four, List.drop_left' four]
  show splitAnchor tag (tag ++ place ++ payload) = (.inPlace place, payload)
  unfold splitAnchor
  rw [List.append_assoc, stripPrefix_append]
  simp [chunk]

/-- The non-anchor headers all begin with 0xff and "rtdb.".
The next byte of custody, client admission or fence differs from place. -/
theorem wrapped_home (tagTail payload : List UInt8) :
    let prefixBytes : List UInt8 := [255, 114, 116, 100, 98, 46]
    let tag := prefixBytes ++ 112 :: tagTail
    stripPrefix tag (prefixBytes ++ 99 :: payload) = none ∧
    stripPrefix tag (prefixBytes ++ 102 :: payload) = none := by
  constructor <;> rfl

theorem a_home_request_splits_as_home (t : B) (ts payload : List B)
    (framing : stripPrefix (t :: ts) payload = none) :
    canonical (t :: ts) .home payload = payload ∧
      splitAnchor (t :: ts) (canonical (t :: ts) .home payload) = (.home, payload) := by
  simp [canonical, splitAnchor, framing]

/-- A record's anchor is recovered from its recorded request alone: decoding the bytes the leader logged gives the
anchor the leader decided under, so replay keys the receipt row as the leader did. -/
theorem a_record_s_anchor_is_its_request_s (t : B) (ts payload : List B) (anchor : Place B)
    (formed : anchor.WellFormed) (framing : anchor = .home → stripPrefix (t :: ts) payload = none) :
    requestAnchor (t :: ts) (canonical (t :: ts) anchor payload) = anchor ∧
      (splitAnchor (t :: ts) (canonical (t :: ts) anchor payload)).2 = payload := by
  cases anchor with
  | home =>
    have split := (a_home_request_splits_as_home t ts payload (framing rfl)).2
    exact ⟨by rw [requestAnchor, split], by rw [split]⟩
  | inPlace place =>
    have split := an_anchored_request_splits_at_its_place (t :: ts) place payload formed
    exact ⟨by rw [requestAnchor, split], by rw [split]⟩

omit [DecidableEq B] in
/-- Dropping the anchor from the canonical bytes, which the digest covers, makes two requests of one encoding at
different anchors digest alike: the bytes must carry it. -/
theorem the_canonical_bytes_separate_anchors (tag place payload : List B) (four : place.length = 4) :
    canonical tag (.inPlace place) payload ≠ canonical tag .home payload := by
  intro same
  have lengths := congrArg List.length same
  simp only [canonical, List.length_append, four] at lengths
  omega

/-- `receipt_id` (16 bytes) and `TableIids::{of, placed}`. -/
structure Ids (Byte Key Index : Type) where
  home : Key → List Byte
  of : List Byte → Index
  placed : List Byte → List Byte → Index

/-- `anchored_receipt_id`. -/
def anchoredId (ids : Ids B K Iid) : Place B → K → List B
  | .home, key => ids.home key
  | .inPlace place, key => ids.home key ++ place

/-- `receipt_anchor`; `none` for an id neither form gives. -/
def receiptAnchor (ids : Ids B K Iid) (id : List B) (key : K) : Option (Place B) :=
  match stripPrefix (ids.home key) id with
  | none => none
  | some rest =>
    if rest = [] then some .home else if rest.length = 4 then some (.inPlace rest) else none

/-- `TableIids::at`. -/
def iidAt (ids : Ids B K Iid) : Place B → List B → Iid
  | .home, id => ids.of id
  | .inPlace place, id => ids.placed place id

/-- The iid the decision reads a receipt under: `ReadKey::Receipt` at the request's anchor. -/
def readIid (ids : Ids B K Iid) (anchor : Place B) (key : K) : Iid :=
  iidAt ids anchor (anchoredId ids anchor key)

/-- The iid staging writes a receipt row under: `from_cells` recovers the anchor from the row's `_id`, and `append`
keys the row at it; `none` is `from_cells`'s refusal. -/
def stagedIid (ids : Ids B K Iid) (rowId : List B) (key : K) : Option Iid :=
  (receiptAnchor ids rowId key).map fun anchor => iidAt ids anchor (anchoredId ids anchor key)

/-- The suffix distinguishes Home from every well-formed place for any fixed scoped key. -/
theorem an_id_names_its_anchor (ids : Ids B K Iid) (anchor : Place B) (key : K)
    (formed : anchor.WellFormed) :
    receiptAnchor ids (anchoredId ids anchor key) key = some anchor := by
  cases anchor with
  | home =>
    have home : stripPrefix (ids.home key) (ids.home key) = some [] := by
      simpa using stripPrefix_append (ids.home key) []
    simp [receiptAnchor, anchoredId, home]
  | inPlace place =>
    have four : place.length = 4 := formed
    have nonempty : place ≠ [] := by
      intro empty
      simp [empty] at four
    simp [receiptAnchor, anchoredId, stripPrefix_append, nonempty, four]

theorem malformed_suffix (ids : Ids B K Iid) (key : K) (suffix : List B)
    (present : suffix ≠ []) (wrong : suffix.length ≠ 4) :
    receiptAnchor ids (ids.home key ++ suffix) key = none := by
  simp [receiptAnchor, stripPrefix_append, present, wrong]

/-- The decision reads a request's receipt at the iid staging writes its row under, for every anchor. -/
theorem a_receipt_is_read_where_it_is_written (ids : Ids B K Iid) (anchor : Place B) (key : K)
    (formed : anchor.WellFormed) :
    stagedIid ids (anchoredId ids anchor key) key = some (readIid ids anchor key) := by
  unfold stagedIid
  rw [an_id_names_its_anchor ids anchor key formed]
  rfl

/-- End to end: the decision reads at the request's anchor; the record's row is built at the anchor its canonical
request names (`StoredReceipt::of` takes `ResolvedTransact::anchor`), and staging recovers it from `_id`. The leader
and a replay of the record stage it at the iid the decision read. -/
theorem a_logged_request_s_receipt_is_read_where_it_is_written (ids : Ids B K Iid) (t : B) (ts payload : List B)
    (anchor : Place B) (key : K) (formed : anchor.WellFormed) (framing : anchor = .home → stripPrefix (t :: ts) payload = none) :
    stagedIid ids (anchoredId ids (requestAnchor (t :: ts) (canonical (t :: ts) anchor payload)) key) key =
      some (readIid ids anchor key) := by
  rw [(a_record_s_anchor_is_its_request_s t ts payload anchor formed framing).1]
  exact a_receipt_is_read_where_it_is_written ids anchor key formed

/-- At `Home` the id is today's `receipt_id`, the iid is `TableIids::of`, and the request's canonical bytes are its
encoding. -/
theorem at_home_it_is_today_s_receipt (ids : Ids B K Iid) (tag payload : List B) (key : K) :
    anchoredId ids .home key = ids.home key ∧ readIid ids .home key = ids.of (ids.home key) ∧
      stagedIid ids (ids.home key) key = some (ids.of (ids.home key)) ∧ canonical tag .home payload = payload := by
  refine ⟨rfl, rfl, ?_, rfl⟩
  exact a_receipt_is_read_where_it_is_written ids .home key True.intro

/-- The selected event supplies its own transaction version and system_from.
The body is optional because redaction retains only occupancy.
The caller uses the scoped key, including the authenticated namespace. -/
def adapterOrigin [DecidableEq K] (key : K) (fingerprint : List B)
    (event : Nat × Int) (body : Option (K × List B × (Nat × Int))) : Option (Nat × Int) := do
  let (stored, digest, origin) ← body
  if stored = key ∧ digest = fingerprint ∧ origin = event then some origin else none

theorem anchored_origin [DecidableEq K] (ids : Ids B K Iid) (anchor : Place B) (key : K)
    (formed : anchor.WellFormed)
    (fingerprint : List B) (event answer : Nat × Int) (body : Option (K × List B × (Nat × Int))) :
    stagedIid ids (anchoredId ids anchor key) key = some (readIid ids anchor key) ∧
    (adapterOrigin key fingerprint event body = some answer ↔
      body = some (key, fingerprint, event) ∧ answer = event) := by
  refine ⟨a_receipt_is_read_where_it_is_written ids anchor key formed, ?_⟩
  rcases body with _ | ⟨stored, digest, origin⟩
  · simp [adapterOrigin]
  · by_cases same : stored = key ∧ digest = fingerprint ∧ origin = event
    · obtain ⟨rfl, rfl, rfl⟩ := same
      simp [adapterOrigin, eq_comm]
    · simp [adapterOrigin, same]

def occupancy {T E : Type} : Except E (Option T) → Except E Bool
  | .error reason => .error reason
  | .ok row => .ok row.isSome

def disclosure {T E : Type} : Option (Except E T) → Except E (Option T)
  | none => .ok none
  | some (.error reason) => .error reason
  | some (.ok stored) => .ok (some stored)

def spendable (anchor identity : Bool) : Prop := anchor = true ∧ identity = true

inductive Slot (R V : Type) where
  | taken (row : R)
  | vacant (witness : V)

def takenReceipt {R V : Type} : Slot R V → Option R
  | .taken row => some row
  | .vacant _ => none

theorem a_retained_denial_is_occupied {T E V : Type} (reason : E) :
    let selected := takenReceipt (V := V) (.taken (.error reason : Except E T))
    occupancy (E := E) (.ok selected) = .ok true ∧ disclosure selected = .error reason :=
  ⟨rfl, rfl⟩

theorem only_a_vacancy_has_no_receipt {R V : Type} (slot : Slot R V) :
    takenReceipt slot = none ↔ ∃ witness, slot = .vacant witness := by
  cases slot <;> simp [takenReceipt]

theorem only_a_complete_miss {T E : Type} (read : Except E (Option T)) :
    occupancy read = .ok false ↔ read = .ok none := by
  cases read with
  | error => simp [occupancy]
  | ok row => cases row <;> simp [occupancy]

/-- Redaction can deny a body while preserving occupancy and the original refusal. -/
theorem hidden_still_occupies {T E : Type} (reason : E) :
    occupancy (E := E) (.ok (some (.error reason : Except E T))) = .ok true ∧
    disclosure (T := T) (some (.error reason)) = .error reason := ⟨rfl, rfl⟩

/-- The selected key includes the authenticated namespace.
The checked anchor and key determine the iid of the row staged after this lookup. -/
theorem vacancy_spent_at_the_read_iid {T E : Type} (ids : Ids B K Iid)
    {read : Except E (Option T)} {asked written : Place B} {key recorded : K}
    {sameAnchor sameIdentity : Bool} (formed : asked.WellFormed)
    (miss : occupancy read = .ok false)
    (anchor : sameAnchor = true ↔ asked = written)
    (identity : sameIdentity = true ↔ key = recorded)
    (spent : spendable sameAnchor sameIdentity) :
    read = .ok none ∧
      stagedIid ids (anchoredId ids written recorded) recorded = some (readIid ids asked key) := by
  refine ⟨(only_a_complete_miss read).mp miss, ?_⟩
  rw [← anchor.mp spent.1, ← identity.mp spent.2]
  exact a_receipt_is_read_where_it_is_written ids asked key formed

#print axioms only_a_complete_miss
#print axioms hidden_still_occupies
#print axioms vacancy_spent_at_the_read_iid

end RTDB.Writer.AnchoredReceipts
