import RTDB.Core.Values
import RTDB.Recovery.OrderedIndex
import RTDB.Writer.SessionClaim

namespace RTDB.Query.TypedRange

open RTDB.Core.Values (Byte precedes unsignedWord unsigned_word_order_matches_lexicographic_bytes
  flipped_sign_bit_refines_unsigned_long_order)

private def decidePrecedes : (left right : List Byte) → Decidable (precedes left right)
  | [], [] => isFalse id
  | [], _ :: _ => isTrue True.intro
  | _ :: _, [] => isFalse id
  | first :: left, second :: right =>
    letI := decidePrecedes left right
    inferInstanceAs (Decidable (first.val < second.val ∨ (first.val = second.val ∧ precedes left right)))

local instance (left right : List Byte) : Decidable (precedes left right) := decidePrecedes left right

private def bigEndian : Nat → Nat → List Byte
  | 0, _ => []
  | width + 1, word =>
    ⟨word / 256 ^ width % 256, Nat.mod_lt _ (by decide)⟩ :: bigEndian width (word % 256 ^ width)

private theorem big_endian_length (width word : Nat) : (bigEndian width word).length = width := by
  induction width generalizing word with
  | zero => rfl
  | succ width ih => simp only [bigEndian, List.length_cons, ih]

private theorem big_endian_word (width word : Nat) (fits : word < 256 ^ width) :
    unsignedWord (bigEndian width word) = word := by
  induction width generalizing word with
  | zero =>
    change word < 1 at fits
    have zero : word = 0 := by omega
    subst word
    rfl
  | succ width ih =>
    have positive : 0 < (256 : Nat) ^ width := Nat.pow_pos (by decide)
    have high : word / 256 ^ width < 256 :=
      (Nat.div_lt_iff_lt_mul positive).mpr (by simpa only [Nat.pow_succ'] using fits)
    calc
      unsignedWord (bigEndian (width + 1) word) =
          word / 256 ^ width * 256 ^ width + word % 256 ^ width := by
        simp only [bigEndian, unsignedWord, big_endian_length, Nat.mod_eq_of_lt high,
          ih _ (Nat.mod_lt word positive)]
      _ = word := Nat.div_add_mod' word (256 ^ width)

private def signMask : BitVec 64 := 0x8000000000000000#64

def integerPayload (signed : BitVec 64) : List Byte :=
  bigEndian 8 (signed ^^^ signMask).toNat

private theorem integer_payload_word (signed : BitVec 64) :
    unsignedWord (integerPayload signed) = (signed ^^^ signMask).toNat := by
  apply big_endian_word
  have radix : (256 : Nat) ^ 8 = 2 ^ 64 := by decide
  rw [radix]
  exact (signed ^^^ signMask).isLt

theorem integer_payload_order (left right : BitVec 64) :
    precedes (integerPayload left) (integerPayload right) ↔ left.toInt < right.toInt := by
  have sameWidth : (integerPayload left).length = (integerPayload right).length := by
    simp only [integerPayload, big_endian_length]
  rw [← unsigned_word_order_matches_lexicographic_bytes _ _ sameWidth,
    integer_payload_word, integer_payload_word]
  have compared := flipped_sign_bit_refines_unsigned_long_order (left ^^^ signMask) (right ^^^ signMask)
  simp only [signMask, BitVec.xor_assoc, BitVec.xor_self, BitVec.xor_zero] at compared
  rw [← BitVec.ult_iff_toNat_lt, ← BitVec.slt_iff_toInt_lt, compared, signMask]

inductive EntityId where
  | string (utf8 : List Byte)
  | keyword (utf8 : List Byte)
  | integer (bits : BitVec 64)
  | uuid (bytes : Vector Byte 16)
  | binary (bytes : List Byte)

def EntityId.rank : EntityId → Nat
  | .string _ => 0
  | .keyword _ => 1
  | .integer _ => 2
  | .uuid _ => 3
  | .binary _ => 4

def EntityId.tag (id : EntityId) : Byte := ⟨id.rank, by cases id <;> simp only [rank] <;> decide⟩

def EntityId.payload : EntityId → List Byte
  | .string utf8 | .keyword utf8 | .binary utf8 => utf8
  | .integer bits => integerPayload bits
  | .uuid bytes => bytes.toList

def EntityId.handleBytes (id : EntityId) : List Byte := id.tag :: id.payload

def EntityId.before (left right : EntityId) : Prop :=
  left.rank < right.rank ∨
    match left, right with
    | .string a, .string b | .keyword a, .keyword b | .binary a, .binary b => precedes a b
    | .integer a, .integer b => a.toInt < b.toInt
    | .uuid a, .uuid b => precedes a.toList b.toList
    | _, _ => False

theorem handle_bytes_order (left right : EntityId) :
    precedes left.handleBytes right.handleBytes ↔ left.before right := by
  change (left.rank < right.rank ∨
    (left.rank = right.rank ∧ precedes left.payload right.payload)) ↔ left.before right
  cases left <;> cases right <;> simp only [EntityId.rank, EntityId.payload, EntityId.before] <;> simp
  exact integer_payload_order _ _

structure Range where
  start : List Byte
  stop : Option (List Byte)

def encodingParts : List Byte → Byte × List Byte
  | [] => (0, [])
  | tag :: payload => (tag, payload)

private def partsBefore (left right : Byte × List Byte) : Prop :=
  left.1.val < right.1.val ∨ (left.1.val = right.1.val ∧ precedes left.2 right.2)

private theorem parts_before_handle (tag : Byte) (payload bound : List Byte) :
    partsBefore (tag, payload) (encodingParts bound) ↔ precedes (tag :: payload) bound := by
  cases bound with
  | nil => cases payload <;> simp [encodingParts, partsBefore, precedes]
  | cons first rest => rfl

def Range.contains (range : Range) (id : EntityId) : Prop :=
  let atOrAbove := fun bound => ¬ partsBefore (id.tag, id.payload) (encodingParts bound)
  atOrAbove range.start ∧
    match range.stop with
    | none => True
    | some stop => ¬ atOrAbove stop

def Range.inHalfOpen (range : Range) (handle : List Byte) : Prop :=
  ¬ precedes handle range.start ∧
    match range.stop with
    | none => True
    | some stop => precedes handle stop

theorem contains_iff_half_open (range : Range) (id : EntityId) :
    range.contains id ↔ range.inHalfOpen id.handleBytes := by
  rcases range with ⟨start, stop⟩
  cases stop with
  | none =>
    exact and_congr (not_congr (parts_before_handle id.tag id.payload start)) Iff.rfl
  | some stop =>
    have upper : (¬ ¬ partsBefore (id.tag, id.payload) (encodingParts stop)) ↔
        precedes id.handleBytes stop := Classical.not_not.trans (parts_before_handle id.tag id.payload stop)
    exact and_congr (not_congr (parts_before_handle id.tag id.payload start)) upper

def between (start : EntityId) (stop : Option EntityId) : Option Range :=
  match stop with
  | none => some ⟨start.handleBytes, none⟩
  | some stop =>
    if start.rank = stop.rank ∧ precedes start.handleBytes stop.handleBytes then
      some ⟨start.handleBytes, some stop.handleBytes⟩
    else none

theorem between_refuses_mixed_endpoints (start stop : EntityId) (mixed : start.rank ≠ stop.rank) :
    between start (some stop) = none := by
  simp only [between, mixed, false_and, ite_false]

theorem typed_endpoints_membership (id start : EntityId) (stop : Option EntityId) :
    (⟨start.handleBytes, stop.map EntityId.handleBytes⟩ : Range).contains id ↔
      ¬ id.before start ∧ match stop with
      | none => True
      | some stop => id.before stop := by
  rw [contains_iff_half_open]
  cases stop with
  | none => exact and_congr (not_congr (handle_bytes_order id start)) Iff.rfl
  | some stop => exact and_congr (not_congr (handle_bytes_order id start)) (handle_bytes_order id stop)

theorem omitting_sign_flip_reverses_negative_one_and_zero :
    precedes (integerPayload 0xffffffffffffffff#64) (integerPayload 0#64) ∧
      precedes (bigEndian 8 0) (bigEndian 8 0xffffffffffffffff) := by decide_cbv

theorem little_endian_reverses_255_and_256 :
    precedes (integerPayload 255#64) (integerPayload 256#64) ∧
      precedes (integerPayload 256#64).reverse (integerPayload 255#64).reverse := by decide_cbv

theorem length_prefix_reverses_text_order :
    precedes (EntityId.string [97, 97]).handleBytes (EntityId.string [122]).handleBytes ∧
      precedes [0, 1, 122] [0, 2, 97, 97] := by decide_cbv

#print axioms integer_payload_order
#print axioms handle_bytes_order
#print axioms contains_iff_half_open
#print axioms between_refuses_mixed_endpoints
#print axioms typed_endpoints_membership
#print axioms omitting_sign_flip_reverses_negative_one_and_zero
#print axioms little_endian_reverses_255_and_256
#print axioms length_prefix_reverses_text_order

open RTDB.Recovery.OrderedIndex (Hit Event eventsFor tableAt postings posting_mem postings_unique signedCount signed_count_exact
  hitOrder indexedRows indexed_eq_scan indexed_mem scanRows resume)
open RTDB.Repr.Layout.OrderedRead (observation)

/-- One forward ordered run, at a point, projecting the order key, IID and one payload.
The authenticated recipe fixes the cursor and the effective row limit. -/
structure OrderedGuard where
  lower : Int
  upper : Int
  cursor : Option Hit
  limit : Nat
  allow : Nat → Nat → Int → Bool

structure GuardCut where
  log : List (Nat × Event Int)
  systemAt : Nat
  validAt : Int
  clock : Int
  scope : Nat
  expires : Nat → Option Int
  payload : Nat → Nat

def insideRun (q : OrderedGuard) (key : Int) := decide (q.lower ≤ key ∧ key < q.upper)

def visible (q : OrderedGuard) (c : GuardCut) (id : Nat) (key : Int) :=
  q.allow c.scope id key && (c.expires id).all (fun stop => decide (c.clock < stop))

def route (q : OrderedGuard) (c : GuardCut) :=
  indexedRows (c.log.map Prod.fst) (eventsFor c.log) c.systemAt c.validAt
    (insideRun q) (visible q c) q.cursor

def literal (q : OrderedGuard) (c : GuardCut) :=
  scanRows (c.log.map Prod.fst) (eventsFor c.log) c.systemAt c.validAt
    (insideRun q) (visible q c) q.cursor

def page (q : OrderedGuard) (c : GuardCut) (rows : List Hit) :=
  observation (rows.map fun h => (h, c.payload h.2)) q.limit

/-- The suffix through the first extra hit, inclusive. Exhaustion leaves the
original exclusive upper endpoint in force even if no posting was returned. -/
def through (stop : Option Hit) (h : Hit) := stop.all (hitOrder.le h)

def captured (q : OrderedGuard) (stop : Option Hit) (h : Hit) :=
  (insideRun q h.1 && q.cursor.all (fun last => !hitOrder.le h last)) && through stop h

/-- Endpoint images before range selection or ordering. Expiry removes an image
even in the absence of a log append. -/
def images (q : OrderedGuard) (c : GuardCut) :=
  (postings (c.log.map Prod.fst) fun id => tableAt (eventsFor c.log id) c.systemAt c.validAt).filter
    (fun h => visible q c h.2 h.1)

/-- One direction of the net signed change. A replacement can keep the same index key. -/
def touches (q : OrderedGuard) (stop : Option Hit) (a b : GuardCut) :=
  (images q a).any fun h => captured q stop h &&
    decide (h ∉ images q b ∨ a.payload h.2 ≠ b.payload h.2)

/-- The survivor count comes from the signed edits of this log, split
arbitrarily between two complementary owners. -/
def signedImage (q : OrderedGuard) (c : GuardCut) (owns : Event Int → Bool) (h : Hit) : Prop :=
  (h.2 ∈ c.log.map Prod.fst ∧
    0 < signedCount (eventsFor c.log h.2) owns c.systemAt c.validAt h.1) ∧ visible q c h.2 h.1 = true

private theorem image_iff_signed (q : OrderedGuard) (c : GuardCut) (owns : Event Int → Bool)
    (bounds : ∀ id, ∀ e ∈ eventsFor c.log id, e.valid.lower ≤ e.valid.upper) (h : Hit) :
    h ∈ images q c ↔ signedImage q c owns h := by
  simp only [images, List.mem_filter, posting_mem, signedImage,
    signed_count_exact (eventsFor c.log h.2) owns c.systemAt c.validAt h.1 (bounds h.2)]
  by_cases found : tableAt (eventsFor c.log h.2) c.systemAt c.validAt = some h.1 <;> simp [found]

theorem touches_iff_signed (q : OrderedGuard) (stop : Option Hit) (a b : GuardCut)
    (owns : Event Int → Bool)
    (left : ∀ id, ∀ e ∈ eventsFor a.log id, e.valid.lower ≤ e.valid.upper)
    (right : ∀ id, ∀ e ∈ eventsFor b.log id, e.valid.lower ≤ e.valid.upper) :
    touches q stop a b = true ↔ ∃ h, signedImage q a owns h ∧ captured q stop h = true ∧
      (¬ signedImage q b owns h ∨ a.payload h.2 ≠ b.payload h.2) := by
  simp only [touches, List.any_eq_true, Bool.and_eq_true, decide_eq_true_eq,
    image_iff_signed q a owns left, image_iff_signed q b owns right]

/-- Use the original frontier for every commit, even if an intermediate
page would have produced a different cursor. -/
def fired (q : OrderedGuard) (stop : Option Hit) (now : GuardCut) :
    GuardCut → List GuardCut → Bool
  | old, [] => touches q stop old now || touches q stop now old
  | old, mid :: rest =>
    (touches q stop old mid || touches q stop mid old) || fired q stop now mid rest

/-- After handle, retention, generation and erasure admission. A changed
authority refuses redemption before either the quiet or replay branch. -/
def validatePath (q : OrderedGuard) (old now : GuardCut) (cuts : List GuardCut) : Option Bool :=
  if old.scope ≠ now.scope then none
  else if fired q (route q old)[q.limit]? now old cuts then
    some (decide (page q old (route q old) = page q now (route q now)))
  else some true

def validate (q : OrderedGuard) (old now : GuardCut) := validatePath q old now []

private theorem route_mem (q : OrderedGuard) (c : GuardCut) (h : Hit) :
    h ∈ route q c ↔ h ∈ images q c ∧
      (insideRun q h.1 && q.cursor.all (fun last => !hitOrder.le h last)) = true := by
  simp only [route, indexed_mem, images, List.mem_filter, posting_mem, Bool.and_eq_true]
  constructor
  · rintro ⟨⟨found, inside, allowed⟩, after⟩
    exact ⟨⟨found, allowed⟩, inside, after⟩
  · rintro ⟨⟨found, allowed⟩, inside, after⟩
    exact ⟨⟨found, inside, allowed⟩, after⟩

private theorem quiet_sign (q : OrderedGuard) (stop : Option Hit) (a b : GuardCut)
    (quiet : touches q stop a b = false) (h : Hit) (held : through stop h = true)
    (seen : h ∈ route q a) : h ∈ route q b ∧ a.payload h.2 = b.payload h.2 := by
  obtain ⟨image, selected⟩ := (route_mem q a h).mp seen
  have bound : captured q stop h = true := by simp only [captured, selected, held, Bool.and_self]
  have unchanged : ¬ (h ∉ images q b ∨ a.payload h.2 ≠ b.payload h.2) := by
    intro changed
    have fired : touches q stop a b = true :=
      List.any_eq_true.mpr ⟨h, image, by simp [bound, changed]⟩
    simp [quiet] at fired
  exact ⟨(route_mem q b h).mpr ⟨Classical.byContradiction (fun n => unchanged (.inl n)), selected⟩,
    Classical.byContradiction (fun n => unchanged (.inr n))⟩

private def ordered (rows : List Hit) :=
  rows.Pairwise (fun a b => hitOrder.le a b = true) ∧ rows.Nodup

private theorem route_ordered (q : OrderedGuard) (c : GuardCut) : ordered (route q c) := by
  unfold route indexedRows resume
  constructor
  · exact List.Pairwise.filter _ (List.Pairwise.filter _
      (List.pairwise_mergeSort hitOrder.trans hitOrder.total _))
  · exact List.Pairwise.filter _ (List.Pairwise.filter _
      ((List.mergeSort_perm _ _).nodup_iff.mpr (postings_unique _ _)))

private theorem covered_prefix (a b : Nat → Nat) (n : Nat) (xs ys : List Hit)
    (left : ordered xs) (right : ordered ys)
    (same : ∀ h, through xs[n]? h = true →
      (h ∈ xs ↔ h ∈ ys) ∧ (h ∈ xs → a h.2 = b h.2)) :
    ((xs.map fun h => (h, a h.2)).take (n + 1)) =
      ((ys.map fun h => (h, b h.2)).take (n + 1)) := by
  induction xs generalizing ys n with
  | nil =>
    cases ys with
    | nil => rfl
    | cons y ys =>
      have bad := (same y (by simp [through])).1.mpr (by simp)
      simp at bad
  | cons x xs ih =>
    obtain ⟨⟨first, rest⟩, fresh, unique⟩ :=
      And.intro (List.pairwise_cons.mp left.1) (List.nodup_cons.mp left.2)
    have held : through (x :: xs)[n]? x = true := by
      cases stop : (x :: xs)[n]? with
      | none => rfl
      | some h =>
        rcases List.mem_cons.mp (List.mem_of_getElem? stop) with eq | mem
        · subst h
          simpa [through] using hitOrder.total x x
        · exact first h mem
    obtain ⟨both, value⟩ := same x held
    have present := both.mp (by simp)
    cases ys with
    | nil => simp at present
    | cons y ys =>
      obtain ⟨⟨next, tail⟩, freshY, uniqueY⟩ :=
        And.intro (List.pairwise_cons.mp right.1) (List.nodup_cons.mp right.2)
      have le : hitOrder.le y x = true := by
        rcases List.mem_cons.mp present with eq | mem
        · subst y
          simpa using hitOrder.total x x
        · exact next x mem
      have heldY : through (x :: xs)[n]? y = true := by
        cases stop : (x :: xs)[n]? with
        | none => rfl
        | some h =>
          rw [stop] at held
          exact hitOrder.trans y x h le held
      have eq : y = x := by
        rcases List.mem_cons.mp ((same y heldY).1.mpr (by simp)) with eq | mem
        · exact eq
        · exact hitOrder.antisymm y x le (first y mem)
      subst y
      simp only [List.map_cons, List.take_succ_cons, value (by simp)]
      apply congrArg (List.cons _)
      cases n with
      | zero => rfl
      | succ n =>
        apply ih (n := n) (ys := ys) ⟨rest, unique⟩ ⟨tail, uniqueY⟩
        intro h covered
        obtain ⟨members, payload⟩ := same h (by simpa only [List.getElem?_cons_succ] using covered)
        by_cases eq : h = x
        · subst h
          simp [fresh, freshY]
        · simpa only [List.mem_cons, eq, false_or] using And.intro members payload

private theorem quiet_path (q : OrderedGuard) (stop : Option Hit) (old now : GuardCut)
    (cuts : List GuardCut) (quiet : fired q stop now old cuts = false)
    (h : Hit) (held : through stop h = true) :
    (h ∈ route q old ↔ h ∈ route q now) ∧ (h ∈ route q old → old.payload h.2 = now.payload h.2) := by
  induction cuts generalizing old with
  | nil =>
    simp only [fired, Bool.or_eq_false_iff] at quiet
    have minus := quiet_sign q stop old now quiet.1 h held
    have plus := quiet_sign q stop now old quiet.2 h held
    exact ⟨⟨fun m => (minus m).1, fun m => (plus m).1⟩, fun m => (minus m).2⟩
  | cons mid rest ih =>
    simp only [fired, Bool.or_eq_false_iff] at quiet
    obtain ⟨later, value⟩ := ih mid quiet.2
    have minus := quiet_sign q stop old mid quiet.1.1 h held
    have plus := quiet_sign q stop mid old quiet.1.2 h held
    exact ⟨⟨fun m => later.mp (minus m).1, fun m => (plus (later.mpr m)).1⟩,
      fun m => (minus m).2.trans (value (minus m).1)⟩

private theorem quiet_page (q : OrderedGuard) (old now : GuardCut) (cuts : List GuardCut)
    (quiet : fired q (route q old)[q.limit]? now old cuts = false) :
    page q old (route q old) = page q now (route q now) := by
  have prefixEq := covered_prefix old.payload now.payload q.limit (route q old) (route q now)
    (route_ordered q old) (route_ordered q now) (quiet_path q _ old now cuts quiet)
  have rows := congrArg (List.take q.limit) prefixEq
  have count := congrArg List.length prefixEq
  simp only [List.take_take, Nat.min_eq_left (Nat.le_succ _)] at rows
  simp only [List.length_take, List.length_map] at count
  have more : (q.limit < (route q old).length) = (q.limit < (route q now).length) := by
    apply propext
    omega
  simp only [page, observation, rows, List.length_map, more]

theorem indexed_path_iff (q : OrderedGuard) (old now : GuardCut) (cuts : List GuardCut) :
    validatePath q old now cuts = some true ↔ old.scope = now.scope ∧
      page q old (literal q old) = page q now (literal q now) := by
  have refines (c : GuardCut) : route q c = literal q c := indexed_eq_scan _ _ _ _ _ _ _
  rw [← refines old, ← refines now]
  by_cases scope : old.scope = now.scope
  · cases h : fired q (route q old)[q.limit]? now old cuts with
    | false => simp [validatePath, scope, h, quiet_page q old now cuts h]
    | true => simp [validatePath, scope, h]
  · simp [validatePath, scope]

theorem indexed_guard_iff (q : OrderedGuard) (old now : GuardCut) :
    validate q old now = some true ↔ old.scope = now.scope ∧
      page q old (literal q old) = page q now (literal q now) :=
  indexed_path_iff q old now []

open RTDB.Writer.SessionClaim (Version validRange later boundary disjoint_extension_iff)

/-- Compare supports on the same ordered key domain. The conservative
history validator also watches keys beyond the typed page frontier.
A retained captured key rules out *any* new version of that IID,
including a keyless delete, and any newly crossed valid boundary. -/
theorem valid_extension_protects_capture (q : OrderedGuard) (old : GuardCut)
    {position : Nat} {cut start stop : Int} {edits : List (List Version × List Version)}
    (prior : cut ≤ start) (advance : start ≤ stop)
    (fresh : ∀ e ∈ edits, ∀ v ∈ e.1, later position cut v)
    (pending : validRange (some q.lower) (some q.upper) position cut start (edits.map Prod.snd))
    (valid : validRange (some q.lower) (some q.upper) position cut stop
      (edits.map fun e => e.1 ++ e.2))
    (h : Hit) (held : captured q (route q old)[q.limit]? h = true)
    (added retained : List Version) (member : (added, retained) ∈ edits) :
    h.1 ∉ added.filterMap Version.key ∧
      (h.1 ∈ retained.filterMap Version.key →
        added = [] ∧ ∀ v ∈ retained, ¬ boundary start stop v) := by
  simp only [captured, insideRun, Bool.and_eq_true, decide_eq_true_eq] at held
  have inside := held.1.1
  have apart := (disjoint_extension_iff prior advance fresh pending).mp valid
  obtain ⟨absent, stable⟩ := apart (added, retained) member
  exact ⟨fun hit => absent ⟨h.1, hit, inside⟩, fun hit => stable ⟨h.1, hit, inside⟩⟩

private def threshold (n : Int) : OrderedGuard := ⟨n, 12, none, 3, fun _ _ _ => true⟩

private def initialCut : GuardCut := ⟨[], 1, 0, 1, 0, fun _ => none, fun _ => 7⟩

private def inserted : GuardCut :=
  { initialCut with log := [(1, ⟨2, ⟨0, 1⟩, .put 10⟩)], systemAt := 2, clock := 2 }

theorem empty_thresholds_diverge :
    let a := threshold 10
    let b := threshold 11
    page a initialCut (route a initialCut) = ([], false) ∧
    page b initialCut (route b initialCut) = ([], false) ∧
    captured a (route a initialCut)[a.limit]? (10, 1) = true ∧
    captured b (route b initialCut)[b.limit]? (10, 1) = false ∧
    captured a none (12, 1) = false ∧
    validate a initialCut inserted = some false ∧ validate b initialCut inserted = some true ∧
    page a inserted (literal a inserted) = ([((10, 1), 7)], false) ∧
    page b inserted (literal b inserted) = ([], false) := by decide_cbv

theorem short_page_dependencies :
    let q := threshold 10
    let removed := { inserted with log := inserted.log ++ [(1, ⟨3, ⟨0, 1⟩, .delete⟩)], systemAt := 3, clock := 3 }
    let replaced := { inserted with log := inserted.log ++ [(1, ⟨3, ⟨0, 1⟩, .put 10⟩)],
      systemAt := 3, clock := 3, payload := fun _ => 8 }
    let live := { inserted with expires := fun _ => some 3 }
    validate q inserted removed = some false ∧
    validate q inserted replaced = some false ∧
    validate q inserted { inserted with scope := 1 } = none ∧
    validate q live { live with clock := 3 } = some false ∧
    fired q none removed initialCut [inserted] = true ∧
    validatePath q initialCut removed [inserted] = some true := by decide_cbv

theorem lookahead_is_part_of_the_guard :
    let q := { threshold 10 with limit := 1 }
    let extra := { inserted with log := inserted.log ++ [(2, ⟨3, ⟨0, 1⟩, .put 11⟩)], systemAt := 3, clock := 3 }
    (page q inserted (route q inserted)).1 = (page q extra (route q extra)).1 ∧
    validate q inserted extra = some false ∧
    captured q (route q extra)[1]? (11, 2) = true ∧
    captured q (route q extra)[1]? (11, 3) = false := by decide_cbv

#print axioms valid_extension_protects_capture
#print axioms touches_iff_signed
#print axioms indexed_path_iff
#print axioms indexed_guard_iff
#print axioms empty_thresholds_diverge
#print axioms short_page_dependencies
#print axioms lookahead_is_part_of_the_guard

end RTDB.Query.TypedRange
