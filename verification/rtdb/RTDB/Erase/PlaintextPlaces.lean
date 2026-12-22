import RTDB.Erase.Physical

/-!
# After an erase, every place that can hold its plaintext is empty within a bound, or is named as owed

The erasure receipt covers what is stored: pages, log, objects, backups, derived files and indexes. It does not cover the
memory and the local files of a running process. This file names those places, says what ends a copy in each, and derives
the `plaintextDrained` premise of `RTDB.Erase.Physical` for the places whose rule is in the code.

| Place | Today | What ends the copy |
| --- | --- | --- |
| `telemetry` | never | log lines, spans and panic text carry codes, not text that can quote a row (shell `plaintext-egress`) |
| `coreDump` | never | `process_runtime::harden_process_memory` in the `rtdb` program; an embedded engine lives in the user's process |
| `deadFile` | never | a scratch, spool or spill file is sealed under a key that only its process had (`rtdb-scratch`), and the next start sweeps it |
| `leaseCache` | within | the unit cache and the decoded section caches drop an entry when the lease of its keyring ends (`L_KEY`) |
| `follower` | within | one that follows masks each head it publishes and drops the rows with the root that settles the Log line; one that ended, or read nothing for `UNREAD_FOR`, leaves memory (`cell::followers`) |
| `segmentKey` | within | `RTDB.Erase.SegmentKeyCopies`; the longest hold is that of a writer that is cut off |
| `writerLive` | owed | the root that settles the Log line empties it on a live seat; a seat that is cut off has no derived bound |
| `query` | owed | nothing is delivered after the in-flight deadline, but a stalled client keeps its buffers, open spool and held head |
| `catalogCache` | owed | decoded catalog pages (row bounds, sketches) leave by memory pressure only (`catalog/pages/read.rs` `PageCache`) |
| `freedMemory` | owed | freed buffers are not zeroed, and only the unit cache locks its pages against swap |

`window` is how long after the erase a copy may still make another one: the in-flight deadline (`require_within`), and
for a follower its served claim. No link area ties `Step` to Rust.
-/

namespace RTDB.Erase.PlaintextPlaces

inductive Place
  | telemetry | coreDump | deadFile | leaseCache | follower | segmentKey
  | writerLive | query | catalogCache | freedMemory
  deriving DecidableEq

inductive Discipline
  /-- The place takes no plaintext. -/
  | never
  /-- A copy is gone by a limit that is fixed when it is made. -/
  | within
  /-- No rule ends a copy in bounded time. -/
  | owed
  deriving DecidableEq

def today : Place → Discipline
  | .telemetry | .coreDump | .deadFile => .never
  | .leaseCache | .follower | .segmentKey => .within
  | .writerLive | .query | .catalogCache | .freedMemory => .owed

structure Copy where
  place : Place
  limit : Option Nat

/-- The copies of one erased item in every process. -/
structure State where
  now : Nat
  erased : Option Nat
  copies : List Copy

def State.born (now : Nat) : State := { now, erased := none, copies := [] }

/-- What a place asks of a copy that is made at `now`. -/
def Admits (rule : Place → Discipline) (hold : Place → Nat) (now : Nat) (c : Copy) : Prop :=
  (rule c.place = .owed ∧ c.limit = none) ∨
    (rule c.place = .within ∧ ∃ l, c.limit = some l ∧ now ≤ l ∧ l ≤ now + hold c.place)

inductive Step (rule : Place → Discipline) (hold : Place → Nat) (window : Nat) (s : State) : State → Prop
  /-- Read from storage, which needs a live key. -/
  | read (c : Copy) (live : s.erased = none) (admitted : Admits rule hold s.now c) :
      Step rule hold window s { s with copies := c :: s.copies }
  /-- Made from a copy in memory. The gate refuses it once the window of the erase is over. -/
  | derive (source c : Copy) (held : source ∈ s.copies) (gate : ∀ T, s.erased = some T → s.now ≤ T + window)
      (admitted : Admits rule hold s.now c) :
      Step rule hold window s { s with copies := c :: s.copies }
  | drop (left : List Copy) (fewer : ∀ c ∈ left, c ∈ s.copies) : Step rule hold window s { s with copies := left }
  | erase (live : s.erased = none) : Step rule hold window s { s with erased := some s.now }
  /-- Time passes a limit only once its copy is dropped. -/
  | tick (t : Nat) (later : s.now ≤ t) (kept : ∀ c ∈ s.copies, ∀ l, c.limit = some l → t ≤ l) :
      Step rule hold window s { s with now := t }

inductive Reach (rule : Place → Discipline) (hold : Place → Nat) (window : Nat) : State → State → Prop
  | refl (s : State) : Reach rule hold window s s
  | step {s t u : State} (past : Reach rule hold window s t) (next : Step rule hold window t u) :
      Reach rule hold window s u

def Kept (rule : Place → Discipline) (hold : Place → Nat) (window : Nat) (s : State) (c : Copy) : Prop :=
  rule c.place = .owed ∨
    (rule c.place = .within ∧
      ∃ l, c.limit = some l ∧ s.now ≤ l ∧ l ≤ s.erased.getD s.now + window + hold c.place)

variable {rule : Place → Discipline} {hold : Place → Nat} {window : Nat}

theorem Admits.kept {s : State} {c : Copy} (admitted : Admits rule hold s.now c)
    (gate : ∀ T, s.erased = some T → s.now ≤ T + window) : Kept rule hold window s c := by
  rcases admitted with ⟨owed, _⟩ | ⟨bound, l, eq, ahead, due⟩
  · exact .inl owed
  · refine .inr ⟨bound, l, eq, ahead, ?_⟩
    cases erased : s.erased with
    | none => simp only [Option.getD_none]; omega
    | some T => have := gate T erased; simp only [Option.getD_some]; omega

theorem Step.kept {s t : State} (step : Step rule hold window s t)
    (held : ∀ c ∈ s.copies, Kept rule hold window s c) : ∀ c ∈ t.copies, Kept rule hold window t c := by
  cases step with
  | read c live admitted =>
    intro x mem
    rcases List.mem_cons.mp mem with rfl | mem
    · exact admitted.kept (fun T eq => by simp [live] at eq)
    · exact held x mem
  | derive source c _ gate admitted =>
    intro x mem
    rcases List.mem_cons.mp mem with rfl | mem
    · exact admitted.kept gate
    · exact held x mem
  | drop left fewer => exact fun x mem => held x (fewer x mem)
  | erase live =>
    intro x mem
    rcases held x mem with owed | ⟨bound, l, eq, ahead, due⟩
    · exact .inl owed
    · exact .inr ⟨bound, l, eq, ahead, by simpa [live] using due⟩
  | tick t later kept =>
    intro x mem
    rcases held x mem with owed | ⟨bound, l, eq, _, due⟩
    · exact .inl owed
    · refine .inr ⟨bound, l, eq, kept x mem l eq, ?_⟩
      cases erased : s.erased with
      | none => simp only [erased, Option.getD_none] at due ⊢; omega
      | some T => simpa [erased] using due

theorem Reach.kept {start : Nat} {s : State} (run : Reach rule hold window (.born start) s) :
    ∀ c ∈ s.copies, Kept rule hold window s c := by
  generalize first : State.born start = b at run
  induction run with
  | refl => subst first; intro c mem; simp [State.born] at mem
  | step _ next ih => exact next.kept (ih first)

/-- **One place.** A place that is not owed holds no copy once the window and its own hold have passed since the erase. -/
theorem place_is_empty {start T : Nat} {s : State} {p : Place} (run : Reach rule hold window (.born start) s)
    (erased : s.erased = some T) (ruled : rule p ≠ .owed) (passed : T + window + hold p < s.now) :
    ∀ c ∈ s.copies, c.place ≠ p := by
  rintro c mem rfl
  rcases run.kept c mem with owed | ⟨_, l, _, ahead, due⟩
  · exact ruled owed
  · simp only [erased, Option.getD_some] at due
    omega

/-- **The whole.** After the receipt destroyed the keys, and after the bound of every ruled place, an erased item is
unrecoverable from storage and from every process, provided that no copy is at an owed place. That last premise has no
discharger today: `owed_places` lists what is behind it. -/
theorem erased_item_is_unrecoverable {Item Key : Type} {inventory : Physical.Inventory Item Key} {live : Key → Prop}
    {tainted : Item → Prop} {copies : Item → State} {start T bound : Nat}
    (everyPlace : ∀ name, inventory.plaintext name → (copies name).copies ≠ [])
    (run : ∀ name, tainted name → Reach rule hold window (.born start) (copies name))
    (erased : ∀ name, tainted name → (copies name).erased = some T)
    (covers : ∀ p, rule p ≠ .owed → T + window + hold p ≤ bound)
    (passed : ∀ name, tainted name → bound < (copies name).now)
    (noneOwed : ∀ name, tainted name → ∀ c ∈ (copies name).copies, rule c.place ≠ .owed)
    (keysDestroyed : ∀ name key, tainted name → inventory.wraps name key → ¬ live key)
    {name : Item} (gone : tainted name) : ¬ inventory.recoverable live name := by
  refine Physical.erasure_complete_unrecoverable keysDestroyed (fun item taint plain => ?_) gone
  obtain ⟨c, mem⟩ := List.exists_mem_of_ne_nil _ (everyPlace item plain)
  have ruled := noneOwed item taint c mem
  exact place_is_empty (run item taint) (erased item taint) ruled
    (Nat.lt_of_le_of_lt (covers c.place ruled) (passed item taint)) c mem rfl

/-- The places that no rule empties today. Closing one is an edit of `today` that breaks this statement. -/
theorem owed_places (p : Place) :
    today p = .owed ↔ p = .writerLive ∨ p = .query ∨ p = .catalogCache ∨ p = .freedMemory := by
  cases p <;> decide

/-- A place that takes no plaintext holds none at any time, before or after an erase. -/
theorem never_holds {start : Nat} {s : State} (run : Reach rule hold window (.born start) s) :
    ∀ c ∈ s.copies, rule c.place ≠ .never := by
  intro c mem no
  rcases run.kept c mem with owed | ⟨bound, _⟩
  · simp [no] at owed
  · simp [no] at bound

/-- **Control.** An owed place can hold the item at any time after the erase, so `noneOwed` cannot be dropped. A followed
replica that had ended was such a place until the follower cache dropped it at its end. -/
theorem owed_place_keeps_the_item {p : Place} (owed : rule p = .owed) (later : Nat) :
    ∃ s, Reach rule hold window (.born 0) s ∧ s.erased = some 0 ∧ s.now = later ∧ s.copies ≠ [] := by
  have holds : Reach rule hold window (.born 0) { now := 0, erased := none, copies := [⟨p, none⟩] } :=
    Reach.step (t := .born 0) (.refl _) (Step.read (s := .born 0) ⟨p, none⟩ rfl (.inl ⟨owed, rfl⟩))
  have gone : Reach rule hold window (.born 0) { now := 0, erased := some 0, copies := [⟨p, none⟩] } :=
    holds.step (Step.erase (s := { now := 0, erased := none, copies := [⟨p, none⟩] }) rfl)
  refine ⟨_, gone.step (.tick later (Nat.zero_le _) ?_), rfl, rfl, by simp⟩
  intro c mem l eq
  have same : c = ⟨p, none⟩ := by simpa using mem
  simp [same] at eq

end RTDB.Erase.PlaintextPlaces
