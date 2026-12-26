import RTDB.Erase.Physical

/-!
# After an erase, every place that can hold its plaintext is empty within a bound, or is named as owed

The erasure receipt covers what is stored: pages, log, objects, backups, derived files and indexes. It does not cover the
memory and the local files of a running process. This file names those places, says what ends a copy in each, and derives
the `plaintextDrained` premise of `RTDB.Erase.Physical` for the places whose rule is in the code.

| Place | Today | What ends the copy |
| --- | --- | --- |
| `telemetry` | never | log lines, spans and panic text carry codes, not text that can quote a row (shell `plaintext-egress`) |
| `coreDump` | never | `rtdb_effects::core_dumps::disable` in every command of the `rtdb` program (shell `plaintext-egress`), and at each open of an embedded engine in the process of its user |
| `deadFile` | never | a scratch, spool or spill file is sealed under a key that only its process had (`rtdb-scratch`), and the next start sweeps it |
| `leaseCache` | within | the unit cache and the decoded section caches drop an entry when the lease of its keyring ends (`L_KEY`) |
| `follower` | within | one that follows masks each head it publishes and drops the rows with the root that settles the Log line; one that ended, or read nothing for `UNREAD_FOR`, owns its rows and drops them with its task (`Replica::let_go`) |
| `segmentKey` | within | `RTDB.Erase.SegmentKeyCopies`; Logkeeper holds one bound for its cache, its page reads and a writer that is cut off |
| `writerLive` | within | the root that settles the Log line empties it on a live seat; a writer whose head no read finds here for `SEAT_UNREAD_FOR` is ended and its rows dropped (`cell` `release_unread`, `WriterHandle::end`) |
| `query` | within | a held read is judged every 10 s and fails 30 s after its last judgement (`HeldJudgement`), for callers of the C ABI in one task of the region (`ffi/src/held.rs`), whose Arrow arrays, once handed out, are the caller's; an answer nobody pulls loses its body, then its connection (`grpc/src/egress.rs`); a pgwire client that takes nothing loses its connection after 30 s, or at once when the read must go (`pgwire/src/wire.rs`, `Unread`) |
| `catalogCache` | within | a decoded page leaves `PageCache` at `PAGE_AGE`, used or not |
| `freedMemory` | owed | the opened bytes of a unit are zeroed when freed (`rtdb-seal` `Frames`); rows decoded or copied out of them are not |

`window` is how long after the erase a copy may still make another one: the in-flight deadline (`require_within`), which
is an hour by default and at most a day. `seconds` is the longest hold of each place. Shell `plaintext-egress` keeps the
constants of the writer, the page cache and the zeroed bytes. `seconds` is the shipped table
`rtdb_effects::plaintext_hold::longest_hold_seconds` (link area `plaintext_hold`), and each owner asserts at compile time
that its period fits its row. `Step` is not derived from Rust: that an owner drops its copies when its period ends is
checked by its tests and by the shell.

## The one number, and what the host has to do

After `window + 900` seconds no process has the value or the segment key that its log record is sealed under
(`only_freed_memory_remains`). The longest hold is that of a writer that is cut off.

The number is about processes that run: `Step.tick` lets time pass a limit only once the copy is dropped. A process that is
suspended, or whose clearing task stalls, keeps its bytes until it runs again, and no number covers those. It uses no
segment key then (`SegmentKeyCopies.recorded_hold`).

What a process does after it wakes differs by place. A follower dates its rows by a clock that counts the suspend, so the
suspend spends their hold: it adds to the bound only the time it slept since the last look that kept the rows, and the
rows go within one look of the wake (`dated_copy_is_gone`). A leased key, a judged read and an answer that nobody pulls
count it too. The page cache and the unread writers count running time only, so after a wake they can keep a copy for the
rest of their period. So does the connection of an answer that nobody pulled, for the frames that HTTP/2 had taken.

Freed memory is the exception, and the host is what bounds it: **the host gives freed pages to no other process
unzeroed, takes no image of the memory of a running node (no core dump, snapshot or hibernation), and has no swap or
encrypts it under a key that a restart loses.** Under that assumption a freed copy is readable only inside its own process
until its memory is used again. No code here checks it, except that the unit cache stays off without locked pages or
encrypted swap.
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
  | .leaseCache | .follower | .segmentKey | .writerLive | .query | .catalogCache => .within
  | .freedMemory => .owed

/-- The longest that a copy at each place lasts once it is made, or, for the writer and the follower, once an erase could
stop reaching it.
- `leaseCache`: `L_KEY + KEY_WATCH` (35 s) and the clock-rate margin.
- `query`: 30 s for an answer that nobody pulls and 15 s for its connection to go, on a clock that runs half as fast.
- `catalogCache`: `PAGE_AGE` (600 s), and 60 s for the clock rate and one turn of the timer.
- `follower`: `UNREAD_FOR` (600 s) from the start of the read that the published head shows, `LastSeen::LOOK_EVERY` (5 s)
  between two looks, one poll of the task and the clock rate. `dated_copy_is_gone` is that count.
- `writerLive`: `SEAT_UNREAD_FOR` (600 s), the 5 s between two looks and one act that has the turn (`ACT_TIMEOUT`, 120 s).
- `segmentKey`: `KEY_COPY_HOLD` (35 s) and the clock-rate margin. -/
def seconds : Place → Nat
  | .telemetry | .coreDump | .deadFile | .freedMemory => 0
  | .leaseCache => 36
  | .query => 90
  | .catalogCache | .follower => 660
  | .writerLive => 900
  | .segmentKey => 36

/-- A period including the wait until the next check must fit the published bound. -/
def periodFits (periodNs : Nat) (place : Place) : Bool :=
  decide (periodNs ≤ seconds place * 1000000000)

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
  /-- Time passes a limit only once its copy is dropped. That is the premise that the process runs. -/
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
  | step _ next ih => exact next.kept ih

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
unrecoverable from storage and from every process, provided that no copy is at an owed place. The host discharges that last premise, by the assumption above: `owed_places`
says that freed memory is all there is behind it. -/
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

/-- The place that no rule empties today. Closing it is an edit of `today` that breaks this statement. -/
theorem owed_places (p : Place) : today p = .owed ↔ p = .freedMemory := by
  cases p <;> decide

/-- **The number.** `window + 900` seconds after an erase, freed memory is the only place in a running process that can have
the value or the key of its log record. -/
theorem only_freed_memory_remains {start T : Nat} {s : State} (run : Reach today seconds window (.born start) s)
    (erased : s.erased = some T) (passed : T + window + 900 < s.now) : ∀ c ∈ s.copies, c.place = .freedMemory := by
  intro c mem
  by_cases freed : c.place = .freedMemory
  · exact freed
  · have ruled : today c.place ≠ .owed := fun owed => freed ((owed_places _).mp owed)
    have longest : seconds c.place ≤ 900 := by cases c.place <;> decide
    exact absurd rfl (place_is_empty run erased ruled (by omega) c mem)

/-- A place that takes no plaintext holds none at any time, before or after an erase. -/
theorem never_holds {start : Nat} {s : State} (run : Reach rule hold window (.born start) s) :
    ∀ c ∈ s.copies, rule c.place ≠ .never := by
  intro c mem no
  rcases run.kept c mem with owed | ⟨bound, _⟩
  · simp [no] at owed
  · simp [no] at bound

/-- `rtdb_effects::plaintext_hold::still_held`: whether an owner keeps its rows at this age of the last read that could
have shown it an erase (link area `plaintext_hold`). -/
def stillHeld (age hold : Nat) : Bool := decide (age < hold)

/-- **An owner that dates its rows by the start of its reads** holds no erased row longer than `hold + late` after the
erase, and the time `slept` that its host was suspended for since its last look. Every instant is on a clock that counts a
suspend. `missed`: a read that began after the erase shows it, and the owner then drops the row. `looked`: the owner still
held the row at `looked` by `stillHeld`, and it looks again and drops at most `late` of running time afterwards. A suspend
before `looked` is in the age that `stillHeld` judged, so it lengthens nothing. -/
theorem dated_copy_is_gone {erased seen looked dropped hold late slept : Nat} (missed : seen ≤ erased)
    (after : seen ≤ looked) (held : stillHeld (looked - seen) hold = true) (next : dropped ≤ looked + late + slept) :
    dropped < erased + hold + late + slept := by
  have young := of_decide_eq_true held
  omega

/-- A read judged in whole microseconds and checked again within the reserved interval
    gives the published bound in nanoseconds, plus a suspend since that judgement. -/
theorem dated_copy_meets_place_bound {erased seen looked dropped hold late slept : Nat} {place : Place}
    (missed : seen ≤ erased) (after : seen ≤ looked)
    (held : stillHeld ((looked - seen) / 1000) (hold / 1000) = true)
    (next : dropped ≤ looked + late + slept)
    (fits : periodFits (hold + late) place = true) :
    dropped < erased + seconds place * 1000000000 + slept := by
  have young := of_decide_eq_true held
  have withinPeriod : stillHeld (looked - seen) hold = true := by
    unfold stillHeld
    exact decide_eq_true (by omega)
  have gone := dated_copy_is_gone missed after withinPeriod next
  have bound := of_decide_eq_true fits
  omega

/-- **Control.** An owner that judges the age by running time alone (`ran`) finds the row young after an hour's suspend,
though its host has not slept since that look. -/
theorem running_time_outlives_a_suspend :
    ∃ erased seen looked ran dropped, seen ≤ erased ∧ seen ≤ looked ∧ ran ≤ looked - seen ∧ stillHeld ran 600 = true ∧
      dropped ≤ looked + 5 ∧ ¬ dropped < erased + 600 + 5 :=
  ⟨0, 0, 4199, 599, 4199, by decide⟩

/-- **Control.** A fetch up to a pushed position, or a read of a fenced segment, does not show an erase after it. An owner
that dates its rows by such a read (`seen` after `erased`) keeps the row for as long as the reads go on. -/
theorem a_read_that_misses_the_erase_dates_nothing :
    ∃ erased seen looked dropped, seen ≤ looked ∧ stillHeld (looked - seen) 600 = true ∧ dropped ≤ looked + 1 ∧
      ¬ dropped < erased + 600 + 1 :=
  ⟨0, 86400, 86401, 86401, by decide⟩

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
