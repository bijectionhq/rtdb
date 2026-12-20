import Std

/-!
Anchored receipts are read where they are written (SHARD-v1 §11 F8).

Source, bound in `shells/anchored-receipts.json`:
- `tx/src/transact.rs`: `canonical_request` is the positional encoding at `Home` and `ANCHOR_CANONICAL ‖ place ‖
  encoding` at a place; `split_anchor` strips `ANCHOR_CANONICAL` and takes the next 4 bytes as the place, else reads
  `Home` and the whole encoding; `decode_canonical_request` sets the request's anchor from `split_anchor`, and
  `CanonicalRequest::anchor` and `ResolvedTransact::anchor` read it from the canonical bytes alone. The positional
  encoding is bincode's default (varint) options over `GuardedWrite`, whose first field is `key: Vec<u8>`: its first byte is
  a varint length tag, which is never `0xff`, the first byte of `ANCHOR_CANONICAL`.
- `fold-core/src/temporal/time_map.rs`: `anchored_receipt_id` is `receipt_id` at `Home` and `place ‖ receipt_id[..12]`
  at a place; `receipt_anchor` reads `Home` from the home id and a place from a 16-byte id whose last 12 bytes are the
  home id's first 12.
- `tx/src/transact/receipts.rs`: `StoredReceipt::of` takes the transaction's anchor and `row` builds the
  `ReceiptRow` at it.
- `tx/src/transact/db_writer.rs`: `ReceiptRow::cells` writes `_id = id()`, `from_cells` recovers the anchor from
  `_id` alone (the body does not carry it), and `append` stages the row at `TableIids::at(anchor, id())`;
  `Reads::receipt_at` holds `ReadKey::Receipt` at the anchor it is given, which `decide_request` and `read_keys`
  give as the request's anchor.
- `fold-persisted/src/persisted/read_set/prefetch.rs`: `ReadKey::Receipt` reads `TableIids::at(anchor,
  anchored_receipt_id(anchor, ..))`.
- `keys/src/lineage.rs`: `TableIids::at` is `of` at `Home` and `placed` at a place.

Bytes, receipt keys and iids are opaque; `receipt_id` and the table's iid derivation are functions.
-/

namespace RTDB.Writer.AnchoredReceipts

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

/-- `GuardedWrite::canonical_request` over the positional encoding `payload`. -/
def canonical (tag : List B) : Place B → List B → List B
  | .home, payload => payload
  | .inPlace place, payload => tag ++ place ++ payload

/-- `CanonicalRequest::anchor`, and through it `ResolvedTransact::anchor`. -/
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

/-- A home request's canonical bytes are its encoding, unchanged, and split as `Home` whenever the encoding does not
begin with the tag's first byte (a varint length tag never is `0xff`). -/
theorem a_home_request_splits_as_home (t : B) (ts payload : List B) (head : payload.head? ≠ some t) :
    canonical (t :: ts) .home payload = payload ∧
      splitAnchor (t :: ts) (canonical (t :: ts) .home payload) = (.home, payload) := by
  refine ⟨rfl, ?_⟩
  show splitAnchor (t :: ts) payload = (.home, payload)
  unfold splitAnchor
  rw [stripPrefix_of_head t ts payload head]
  rfl

/-- A record's anchor is recovered from its canonical request alone: decoding the bytes the leader logged gives the
anchor the leader decided under, so replay keys the receipt row as the leader did. -/
theorem a_record_s_anchor_is_its_request_s (t : B) (ts payload : List B) (anchor : Place B)
    (formed : anchor.WellFormed) (head : payload.head? ≠ some t) :
    requestAnchor (t :: ts) (canonical (t :: ts) anchor payload) = anchor ∧
      (splitAnchor (t :: ts) (canonical (t :: ts) anchor payload)).2 = payload := by
  cases anchor with
  | home =>
    have split := (a_home_request_splits_as_home t ts payload head).2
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
  | .inPlace place, key => place ++ (ids.home key).take 12

/-- `receipt_anchor`; `none` for an id neither form gives. -/
def receiptAnchor (ids : Ids B K Iid) (id : List B) (key : K) : Option (Place B) :=
  if id = ids.home key then some .home
  else
    match firstChunk 4 id with
    | some (place, rest) => if rest.length = 12 ∧ rest = (ids.home key).take 12 then some (.inPlace place) else none
    | none => none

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

/-- The premise on `receipt_id`: an anchored id is not the home id of its own key. An equality would need SHA-256's
first 16 bytes to repeat their own prefix 4 bytes on, which no key is known to give. -/
def Separated (ids : Ids B K Iid) (anchor : Place B) (key : K) : Prop :=
  anchor ≠ .home → anchoredId ids anchor key ≠ ids.home key

/-- `receipt_anchor` recovers the anchor an `_id` was built at. -/
theorem an_id_names_its_anchor (ids : Ids B K Iid) (anchor : Place B) (key : K) (formed : anchor.WellFormed)
    (sixteen : (ids.home key).length = 16) (separated : Separated ids anchor key) :
    receiptAnchor ids (anchoredId ids anchor key) key = some anchor := by
  cases anchor with
  | home => simp [receiptAnchor, anchoredId]
  | inPlace place =>
    have four : place.length = 4 := formed
    have distinct : place ++ (ids.home key).take 12 ≠ ids.home key := separated (by intro same; cases same)
    have twelve : ((ids.home key).take 12).length = 12 := by
      rw [List.length_take, sixteen]
      omega
    have long : 4 ≤ (place ++ (ids.home key).take 12).length := by
      rw [List.length_append, four, twelve]
      omega
    have chunk : firstChunk 4 (place ++ (ids.home key).take 12) = some (place, (ids.home key).take 12) := by
      unfold firstChunk
      rw [ite_eq_left long, List.take_left' four, List.drop_left' four]
    show receiptAnchor ids (place ++ (ids.home key).take 12) key = some (.inPlace place)
    unfold receiptAnchor
    rw [ite_eq_right distinct, chunk]
    simp [twelve]

/-- The decision reads a request's receipt at the iid staging writes its row under, for every anchor. -/
theorem a_receipt_is_read_where_it_is_written (ids : Ids B K Iid) (anchor : Place B) (key : K)
    (formed : anchor.WellFormed) (sixteen : (ids.home key).length = 16) (separated : Separated ids anchor key) :
    stagedIid ids (anchoredId ids anchor key) key = some (readIid ids anchor key) := by
  unfold stagedIid
  rw [an_id_names_its_anchor ids anchor key formed sixteen separated]
  rfl

/-- End to end: the decision reads at the request's anchor; the record's row is built at the anchor its canonical
request names (`StoredReceipt::of` takes `ResolvedTransact::anchor`), and staging recovers it from `_id`. The leader
and a replay of the record stage it at the iid the decision read. -/
theorem a_logged_request_s_receipt_is_read_where_it_is_written (ids : Ids B K Iid) (t : B) (ts payload : List B)
    (anchor : Place B) (key : K) (formed : anchor.WellFormed) (head : payload.head? ≠ some t)
    (sixteen : (ids.home key).length = 16) (separated : Separated ids anchor key) :
    stagedIid ids (anchoredId ids (requestAnchor (t :: ts) (canonical (t :: ts) anchor payload)) key) key =
      some (readIid ids anchor key) := by
  rw [(a_record_s_anchor_is_its_request_s t ts payload anchor formed head).1]
  exact a_receipt_is_read_where_it_is_written ids anchor key formed sixteen separated

/-- At `Home` the id is today's `receipt_id`, the iid is `TableIids::of`, and the request's canonical bytes are its
encoding. -/
theorem at_home_it_is_today_s_receipt (ids : Ids B K Iid) (tag payload : List B) (key : K) :
    anchoredId ids .home key = ids.home key ∧ readIid ids .home key = ids.of (ids.home key) ∧
      stagedIid ids (ids.home key) key = some (ids.of (ids.home key)) ∧ canonical tag .home payload = payload := by
  refine ⟨rfl, rfl, ?_, rfl⟩
  simp [stagedIid, receiptAnchor, iidAt, anchoredId]

/-- The selected event supplies its own transaction version and system_from.
The body is optional because redaction retains only occupancy.
The caller uses the scoped key, including the authenticated namespace. -/
def adapterOrigin [DecidableEq K] (key : K) (fingerprint : List B)
    (event : Nat × Int) (body : Option (K × List B × (Nat × Int))) : Option (Nat × Int) := do
  let (stored, digest, origin) ← body
  if stored = key ∧ digest = fingerprint ∧ origin = event then some origin else none

theorem anchored_origin [DecidableEq K] (ids : Ids B K Iid) (anchor : Place B) (key : K)
    (formed : anchor.WellFormed) (sixteen : (ids.home key).length = 16) (separated : Separated ids anchor key)
    (fingerprint : List B) (event answer : Nat × Int) (body : Option (K × List B × (Nat × Int))) :
    stagedIid ids (anchoredId ids anchor key) key = some (readIid ids anchor key) ∧
    (adapterOrigin key fingerprint event body = some answer ↔
      body = some (key, fingerprint, event) ∧ answer = event) := by
  refine ⟨a_receipt_is_read_where_it_is_written ids anchor key formed sixteen separated, ?_⟩
  rcases body with _ | ⟨stored, digest, origin⟩
  · simp [adapterOrigin]
  · by_cases same : stored = key ∧ digest = fingerprint ∧ origin = event
    · obtain ⟨rfl, rfl, rfl⟩ := same
      simp [adapterOrigin, eq_comm]
    · simp [adapterOrigin, same]

end RTDB.Writer.AnchoredReceipts
