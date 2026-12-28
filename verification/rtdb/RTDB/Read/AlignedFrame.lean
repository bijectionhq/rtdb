import Std
import RTDB.Read.EpochView

set_option autoImplicit false

/-!
RTDBAF01 in `rust/crates/storage-encoding/src/aligned.rs`, after successful allocation and projection.
The two slices below are the directory and payload of one immutable borrow.
A failed opening has no visitor prefix. Byte equality says nothing about read authority.
-/

namespace RTDB.Read.AlignedFrame

abbrev Bytes := List UInt8

structure Row where
  key : Bytes
  value : Bytes
  label : Bytes
  epoch : Nat
  deriving DecidableEq

private def le : Nat → Nat → Bytes
  | 0, _ => []
  | n + 1, x => UInt8.ofNat x :: le n (x / 256)

private theorem le_length (n x : Nat) : (le n x).length = n := by
  induction n generalizing x with
  | zero => rfl
  | succ n ih => simp [le, ih]

private def number : Bytes → Nat
  | [] => 0
  | b :: bs => b.toNat + 256 * number bs

private theorem number_le (n x : Nat) (fits : x < 256 ^ n) : number (le n x) = x := by
  induction n generalizing x with
  | zero => simp [le, number] at * <;> omega
  | succ n ih =>
    rw [Nat.pow_succ] at fits
    have smaller : x / 256 < 256 ^ n := by omega
    rw [le, number, ih _ smaller]
    change x % 256 + 256 * (x / 256) = x
    exact Nat.mod_add_div x 256

private def word (n : Nat) (bs : Bytes) : Nat × Bytes :=
  (number (bs.take n), bs.drop n)

private theorem word_le (n x : Nat) (fits : x < 256 ^ n) (bs : Bytes) :
    word n (le n x ++ bs) = (x, bs) := by
  unfold word
  rw [List.take_left' (le_length n x), List.drop_left' (le_length n x), number_le n x fits]

private def padding (stop : Nat) : Bytes := List.replicate ((8 - stop % 8) % 8) 0
def advance (stop : Nat) : Nat := stop + (padding stop).length

theorem aligned_end (stop : Nat) : advance stop = (stop + 7) / 8 * 8 := by
  simp only [advance, padding, List.length_replicate]
  omega

def epochFits (stop limit : Nat) : Prop :=
  ∃ start, stop ≤ start ∧ start % 8 = 0 ∧ start + 8 ≤ limit

/-- The first aligned offset after a field fits exactly when some complete epoch can follow it. -/
theorem epoch_room (stop limit : Nat) :
    advance stop + 8 ≤ limit ↔ epochFits stop limit := by
  unfold epochFits
  rw [aligned_end]
  constructor
  · intro fits
    exact ⟨(stop + 7) / 8 * 8, by omega, by omega, fits⟩
  · rintro ⟨start, after, aligned, fits⟩
    omega

private def padded (start : Nat) (bs : Bytes) : Bytes := bs ++ padding (start + bs.length)

private def field (start stop : Nat) (bs : Bytes) : Option (Bytes × Bytes) :=
  let n := stop - start
  let rest := bs.drop n
  let pad := padding stop
  if start ≤ stop ∧ n ≤ bs.length ∧ rest.take pad.length = pad then
    some (bs.take n, rest.drop pad.length)
  else none

private theorem field_padded (start : Nat) (bs tail : Bytes) :
    field start (start + bs.length) (padded start bs ++ tail) = some (bs, tail) := by
  let pad := padding (start + bs.length)
  have first : (bs ++ (pad ++ tail)).take bs.length = bs := List.take_left' rfl
  have rest : (bs ++ (pad ++ tail)).drop bs.length = pad ++ tail := List.drop_left' rfl
  have zeros : (pad ++ tail).take pad.length = pad := List.take_left' rfl
  have last : (pad ++ tail).drop pad.length = tail := List.drop_left' rfl
  unfold pad at first rest zeros last
  simp [field, padded, List.append_assoc, first, rest, zeros, last]

private def vStart (c : Nat) (r : Row) := advance (c + r.key.length)
private def lStart (c : Nat) (r : Row) := advance (vStart c r + r.value.length)
private def eStart (c : Nat) (r : Row) := advance (lStart c r + r.label.length)

def directory : Nat → List Row → Bytes
  | _, [] => []
  | c, r :: rs =>
    le 4 c ++ (le 4 (c + r.key.length) ++ (le 4 (vStart c r + r.value.length) ++
      (le 4 (lStart c r + r.label.length) ++ directory (eStart c r + 8) rs)))

private def payload : Nat → List Row → Bytes
  | _, [] => []
  | c, r :: rs =>
    padded c r.key ++ (padded (vStart c r) r.value ++ (padded (lStart c r) r.label ++
      (le 8 r.epoch ++ payload (eStart c r + 8) rs)))

theorem directory_length (c : Nat) (rows : List Row) :
    (directory c rows).length = 16 * rows.length := by
  induction rows generalizing c with
  | nil => rfl
  | cons r rs ih =>
    simp only [directory, List.length_append, le_length, ih, List.length_cons]
    omega

private theorem payload_length (c : Nat) (r : Row) (rs : List Row) :
    c + (payload c (r :: rs)).length =
      eStart c r + 8 + (payload (eStart c r + 8) rs).length := by
  rw [payload]
  simp only [padded, List.length_append, le_length, eStart, lStart, vStart, advance]
  omega

private def magic : Bytes := [82, 84, 68, 66, 65, 70, 48, 49]

def encode (rows : List Row) : Bytes :=
  let c := 16 + 16 * rows.length
  magic ++ (le 4 1 ++ (le 4 rows.length ++ (directory c rows ++ payload c rows)))

def Fits (rows : List Row) : Prop :=
  (encode rows).length < 2^32 ∧ ∀ r ∈ rows, r.epoch < 2^64

private theorem encoded_length (rows : List Row) :
    (encode rows).length = 16 + 16 * rows.length + (payload (16 + 16 * rows.length) rows).length := by
  simp only [encode, List.length_append, le_length, directory_length, show magic.length = 8 from rfl]
  omega

/-- Each row consumes a directory entry and a complete epoch even when its three fields are empty. -/
theorem minimum_frame (rows : List Row) : 16 + 24 * rows.length ≤ (encode rows).length := by
  have epochs (c : Nat) (rs : List Row) : 8 * rs.length ≤ (payload c rs).length := by
    induction rs generalizing c with
    | nil => simp
    | cons r rs ih =>
      have tail := ih (eStart c r + 8)
      simp only [payload, List.length_append, le_length, List.length_cons]
      omega
  rw [encoded_length]
  have words := epochs (16 + 16 * rows.length) rows
  omega

-- The header guard ensures four complete words per remaining entry.
private def openRows : Nat → Nat → Bytes → Bytes → Option (List Row)
  | 0, _, dir, body => if dir = [] ∧ body = [] then some [] else none
  | n + 1, c, dir, body =>
    let start := word 4 dir
    let k := word 4 start.2
    let v := word 4 k.2
    let l := word 4 v.2
    if start.1 = c then
      (field c k.1 body).bind fun key =>
      (field (advance k.1) v.1 key.2).bind fun value =>
      (field (advance v.1) l.1 value.2).bind fun label =>
      if label.2.length < 8 then none else
        let epoch := word 8 label.2
        (openRows n (advance l.1 + 8) l.2 epoch.2).bind fun rows =>
          some (⟨key.1, value.1, label.1, epoch.1⟩ :: rows)
    else none

private theorem open_written (c : Nat) (rows : List Row)
    (room : c + (payload c rows).length < 2^32)
    (epochs : ∀ r ∈ rows, r.epoch < 2^64) :
    openRows rows.length c (directory c rows) (payload c rows) = some rows := by
  induction rows generalizing c with
  | nil => rfl
  | cons r rs ih =>
    rw [payload_length] at room
    have tail := ih (eStart c r + 8) room (fun t h => epochs t (List.mem_cons_of_mem _ h))
    have epoch := epochs r (List.mem_cons_self ..)
    have bounds : lStart c r + r.label.length ≤ eStart c r ∧
        vStart c r + r.value.length ≤ lStart c r ∧ c + r.key.length ≤ vStart c r := by
      simp only [eStart, lStart, vStart, advance]
      omega
    change eStart c r + 8 + (payload (eStart c r + 8) rs).length < 4294967296 at room
    have w₀ := word_le 4 c (by change c < 4294967296; omega)
    have w₁ := word_le 4 (c + r.key.length) (by change c + r.key.length < 4294967296; omega)
    have w₂ := word_le 4 (vStart c r + r.value.length) (by change vStart c r + r.value.length < 4294967296; omega)
    have w₃ := word_le 4 (lStart c r + r.label.length) (by change lStart c r + r.label.length < 4294967296; omega)
    have enough : ¬ (le 8 r.epoch ++ payload (eStart c r + 8) rs).length < 8 := by
      simp [le_length]
    rw [List.length_cons, directory, payload, openRows]
    simp only [eStart, lStart, vStart] at w₂ w₃ enough tail ⊢
    simp only [w₀, w₁, w₂, w₃, ↓reduceIte, field_padded, Option.bind_some, enough,
      word_le 8 r.epoch epoch, tail]

def decode (base : Nat) (bytes : Bytes) : Option (List Row) :=
  if base % 8 = 0 ∧ 16 ≤ bytes.length ∧ bytes.length < 2^32 ∧ bytes.take 8 = magic then
    let version := word 4 (bytes.drop 8)
    let count := word 4 version.2
    let size := 16 * count.1
    if version.1 = 1 ∧ size ≤ count.2.length then
      openRows count.1 (16 + size) (count.2.take size) (count.2.drop size)
    else none
  else none

theorem roundtrip (rows : List Row) (base : Nat) (aligned : base % 8 = 0) (fits : Fits rows) :
    decode base (encode rows) = some rows := by
  let c := 16 + 16 * rows.length
  have length : (encode rows).length = c + (payload c rows).length := encoded_length rows
  have room := fits.1
  rw [length] at room
  have count : rows.length < 256^4 := by
    change 16 + 16 * rows.length + (payload c rows).length < 4294967296 at room
    change rows.length < 4294967296
    omega
  have header : 16 ≤ (encode rows).length := by rw [length]; unfold c; omega
  have tag : magic.length = 8 := rfl
  have size := directory_length c rows
  have within : 16 * rows.length ≤ (directory c rows ++ payload c rows).length := by
    rw [List.length_append, size]
    omega
  unfold decode
  have good : base % 8 = 0 ∧ 16 ≤ (encode rows).length ∧ (encode rows).length < 2^32 ∧
      (encode rows).take 8 = magic := by
    refine ⟨aligned, header, fits.1, ?_⟩
    unfold encode
    exact List.take_left' tag
  rw [ite_eq_left good]
  unfold encode
  simp only [List.drop_left' tag, word_le 4 1 (by decide), word_le 4 rows.length count]
  rw [ite_eq_left (And.intro True.intro within), List.take_left' size, List.drop_left' size]
  exact open_written c rows room fits.2

/-- A loaded copy and a leased slice can be at different aligned addresses.
The consumer may fail and may inspect order, multiplicity or absence at any index. -/
theorem project {α : Type} (rows : List Row) (loaded borrowed : Nat)
    (hl : loaded % 8 = 0) (hb : borrowed % 8 = 0) (fits : Fits rows)
    (visit : List Row → Option α) :
    (decode loaded (encode rows)).bind visit = visit rows ∧
    (decode borrowed (encode rows)).bind visit = visit rows := by
  rw [roundtrip rows loaded hl fits, roundtrip rows borrowed hb fits]
  exact ⟨rfl, rfl⟩

/-- Fixed read authority, query, scope and lifetime. The observer sees the epoch
hit bit and, on a hit, either a failed opening or the complete ordered page.
Detailed epoch and frame diagnostics remain with the respective owners. -/
theorem checked_iff {E : Type} (F : Logkeeper.Fold.Fold E Nat) (position : E → Nat)
    (v w : Logkeeper.Catalog.CutView.View) (s t : List E)
    (a b : Nat) (left right : Bytes) :
    (∀ e, (if EpochView.fresh F position v e s then some (decode a left) else none) =
          (if EpochView.fresh F position w e t then some (decode b right) else none)) ↔
      Logkeeper.Catalog.CutView.read F position v s = Logkeeper.Catalog.CutView.read F position w t ∧
      (Logkeeper.Catalog.CutView.read F position v s ≠ none → decode a left = decode b right) := by
  constructor
  · intro agree
    have hits : ∀ e, EpochView.fresh F position v e s = true ↔
        EpochView.fresh F position w e t = true := by
      intro e
      have h := agree e
      cases l : EpochView.fresh F position v e s <;>
        cases r : EpochView.fresh F position w e t <;> simp [l, r] at h ⊢
    refine ⟨(EpochView.substitute_iff F position v w s t).mp hits, ?_⟩
    intro available
    cases read : Logkeeper.Catalog.CutView.read F position v s with
    | none => exact (available read).elim
    | some e =>
      have hit := (EpochView.fresh_read_iff F position v e s).mpr read
      simpa only [hit, (hits e).mp hit, ↓reduceIte, Option.some.injEq] using agree e
  · rintro ⟨same, payloads⟩ e
    have hits := (EpochView.substitute_iff F position v w s t).mpr same e
    by_cases hit : EpochView.fresh F position v e s = true
    · have read := (EpochView.fresh_read_iff F position v e s).mp hit
      have visible := payloads (by rw [read]; simp)
      rw [ite_eq_left hit, ite_eq_left (hits.mp hit), visible]
    · rw [ite_eq_right hit, ite_eq_right (mt hits.mpr hit)]

/-- A sibling advance can leave a stale advisory hit. Refreshing the mirror
then produces a false miss for the still-readable historical cut. -/
theorem mirror_disagrees :
    let F := Logkeeper.Fold.tally (fun _ : Nat => 1)
    EpochView.fresh F id ⟨1, 0, 1⟩ 1 [1] = true ∧
    EpochView.fresh F id ⟨2, 0, 2⟩ 1 [1, 2] = false ∧
    EpochView.fresh F id ⟨1, 0, 2⟩ 1 [1, 2] = true := by
  decide

/-- Cut admission belongs to the enclosing read. Even a complete frame can
survive retirement of its original cut. A newer mirror would admit the wrong cut. -/
theorem advisory_control :
    decode 0 (encode [⟨[], [], [], 5⟩]) = some [⟨[], [], [], 5⟩] ∧
    CutView.select 6 8 5 = .retired ∧ CutView.select 6 8 8 = .admitted ∧
    CutView.select 5 5 5 = .admitted ∧ CutView.select 5 5 8 = .ahead := by
  decide

/-- An empty key, one byte of data, seven padding bytes and an empty label.
The epoch uses two significant bytes to distinguish byte order. -/
theorem wire_example :
    encode [⟨[], [65], [], 258⟩] =
      [82,84,68,66,65,70,48,49, 1,0,0,0, 1,0,0,0,
       32,0,0,0, 32,0,0,0, 33,0,0,0, 40,0,0,0,
       65,0,0,0,0,0,0,0, 2,1,0,0,0,0,0,0] := by
  decide

theorem refusal_controls :
    decode 1 (encode []) = none ∧ decode 0 [] = none ∧ decode 0 (encode []) = some [] ∧
    decode 0 (encode [] ++ [0]) = none ∧
    decode 0 (encode [⟨[], [], [], 0⟩]) ≠ some [] := by
  decide

/-! One successful allocation, from publication until its final owner drops.
Names are creation occurrences, never pointers or reusable slot numbers.
A new allocation gets a fresh name even at the same address.
The caller supplies the current admission occurrence (including reader
incarnation and scope) or none. The parser cannot produce that evidence. -/
namespace Lease

structure Backing where
  allocation : Nat
  admission : Nat
  base : Nat
  bytes : Bytes

structure Shares where
  next : Nat
  live : List Nat
  deriving DecidableEq

def initial : Shares := ⟨1, [0]⟩

inductive Event where
  | clone (owner : Nat)
  | drop (owner : Nat)
  deriving DecidableEq

/-- Cancellation drops the captured share. A dispatched worker retaining
another share has its own drop, potentially after the caller disappears. -/
def step (s : Shares) : Event → Shares
  | .clone h => if h ∈ s.live then ⟨s.next + 1, s.next :: s.live⟩ else s
  | .drop h => { s with live := s.live.filter (· != h) }

/-- Project a schedule by allocation identity before interpreting local
handle numbers. An old callback cannot drop handle zero of a reused slot. -/
def run (allocation : Nat) (s : Shares) (events : List (Nat × Event)) : Shares :=
  events.foldl (fun t e => if e.1 = allocation then step t e.2 else t) s

theorem disjoint (allocation : Nat) (s : Shares) (events : List (Nat × Event))
    (other : ∀ e ∈ events, e.1 ≠ allocation) : run allocation s events = s := by
  induction events with
  | nil => rfl
  | cons e rest ih =>
    have outside := other e List.mem_cons_self
    have tail := ih (fun x hx => other x (List.mem_cons_of_mem _ hx))
    unfold run at tail ⊢
    rw [List.foldl_cons, ite_eq_right outside]
    exact tail

theorem frame (s : Shares) (h : Nat) (ev : Event) (old : h < s.next) :
    h < (step s ev).next ∧
    (h ∈ (step s ev).live ↔ h ∈ s.live ∧ ev ≠ .drop h) := by
  cases ev with
  | clone source =>
    by_cases held : source ∈ s.live
    · simp [step, held, Nat.ne_of_lt old, Nat.lt_succ_of_lt old]
    · simp [step, held, old]
  | drop k => simp [step, old, ne_comm]

/-- No suffix can resurrect an old handle, even by cloning a sibling. -/
theorem dropped (allocation h : Nat) (s : Shares) (old : h < s.next)
    (events : List (Nat × Event)) :
    h ∉ (run allocation (step s (.drop h)) events).live := by
  suffices ∀ t : Shares, h < t.next → h ∉ t.live → h ∉ (run allocation t events).live by
    exact this _ (frame s h (.drop h) old).1 (by simp [step])
  induction events with
  | nil => exact fun _ _ absent => absent
  | cons e rest ih =>
    intro t prior absent
    unfold run
    rw [List.foldl_cons]
    split
    · have law := frame t h e.2 prior
      exact ih _ law.1 (fun seen => absent (law.2.mp seen).1)
    · exact ih t prior absent

/-- Count actual nonempty-to-empty edges, including repeated cancellation
and attempts to clone a dead handle. No fairness or eventual drop premise. -/
def releases (s : Shares) : List Event → Nat
  | [] => 0
  | e :: es =>
    (if s.live ≠ [] ∧ (step s e).live = [] then 1 else 0) + releases (step s e) es

theorem last_release (s : Shares) (events : List Event) :
    releases s events + (if (events.foldl step s).live = [] then 0 else 1) =
      (if s.live = [] then 0 else 1) := by
  induction events generalizing s with
  | nil => simp [releases]
           rfl
  | cons e rest ih =>
    rw [releases, List.foldl_cons, Nat.add_assoc, ih]
    by_cases empty : s.live = []
    · have dead : (step s e).live = [] := by cases e <;> simp [step, empty]
      simp [empty, dead]
    · by_cases final : (step s e).live = [] <;> simp [empty, final]

/-- The slot offsets used by the arena. Native arithmetic additionally
requires checked total allocation size and both indices below slot count. -/
theorem slot_separation (i j size len : Nat) (ordered : i < j) (fits : len ≤ size) :
    i * size + len ≤ j * size := by
  have bound : i.succ * size ≤ j * size := Nat.mul_le_mul_right size ordered
  rw [Nat.succ_mul] at bound
  omega

def access (b : Backing) (events : List (Nat × Event)) (handle : Nat × Nat)
    (permit : Option Nat) : Option (List Row) :=
  if handle.1 = b.allocation ∧ handle.2 ∈ (run b.allocation initial events).live ∧
      permit = some b.admission then decode b.base b.bytes else none

/-- A partial visitor on the owned rows and on the reopened lease,
including refusal on either missing permission or missing handle. -/
theorem access_project {α : Type} (allocation admission base : Nat) (rows : List Row)
    (events : List (Nat × Event)) (handle : Nat × Nat) (permit : Option Nat)
    (visit : List Row → Option α) (aligned : base % 8 = 0) (fits : Fits rows) :
    (access ⟨allocation, admission, base, encode rows⟩ events handle permit).bind visit =
      if handle.1 = allocation ∧ handle.2 ∈ (run allocation initial events).live ∧
          permit = some admission then visit rows else none := by
  by_cases allowed : handle.1 = allocation ∧ handle.2 ∈ (run allocation initial events).live ∧
      permit = some admission <;> simp [access, allowed, roundtrip rows base aligned fits]

theorem cancellation_control :
    let delayed : List (Nat × Event) := [(7, .clone 0), (7, .drop 0)]
    let b : Backing := ⟨7, 9, 0, encode []⟩
    access b delayed (7, 0) (some 9) = none ∧ access b delayed (7, 1) (some 9) = some [] ∧
    access b delayed (7, 1) none = none ∧ access b delayed (7, 1) (some 10) = none ∧
    access { b with allocation := 8 } [] (7, 0) (some 9) = none ∧
    releases initial [.clone 0, .drop 0] = 0 ∧
    releases initial [.clone 0, .drop 0, .drop 1, .drop 1] = 1 ∧
    run 8 initial [(7, .drop 0)] = initial := by decide

end Lease

#print axioms Lease.disjoint
#print axioms Lease.frame
#print axioms Lease.dropped
#print axioms Lease.last_release
#print axioms Lease.slot_separation
#print axioms Lease.access_project
#print axioms Lease.cancellation_control

#print axioms aligned_end
#print axioms directory_length
#print axioms epoch_room
#print axioms minimum_frame
#print axioms roundtrip
#print axioms project
#print axioms checked_iff
#print axioms mirror_disagrees
#print axioms advisory_control
#print axioms wire_example
#print axioms refusal_controls

end RTDB.Read.AlignedFrame
