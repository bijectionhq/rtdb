/-!
# After a segment key is retired, every plaintext copy of it is gone within a bound

A keeper that signs a drop still may have blocks of the records on its device (Logkeeper `DropErasure`). They are sealed
under the segment's data key, which the keeper read as retired. So they are unreadable only once no process has a copy of
that key in memory. `retired_key_is_gone` is that statement over every order of reads, writes, retirement and time.

## Who can have a copy

RTDB has none of its own: no crate calls `SegmentKeys::get` or `create` (shell `keyring-lease`, law "no RTDB crate takes a
segment key"). Every copy is in Logkeeper, in the same processes:

| Copy | Kind | Held until |
| --- | --- | --- |
| the lease cache of the key home, `keyhome/src/leases.rs` | `cache` | `L_KEY` (30 s) after the clock read before the bucket read, on the clock that counts a suspend |
| a page read, `src/log/reads.rs`, which every follower, recovery and compactor goes through | `page` | it takes the key after its records have arrived, opens them, and releases nothing if the lease ended meanwhile |
| the writer of the segment, `src/writer.rs` `Secrets::data_key`, and before it the seal that made the key (`PreparedKey`) | `writer` | `L_KEY` after the claim of its last acknowledged batch or its last read of the key: a retired key needs a seal, and a seal needs a fenced quorum, so no acknowledgement proves a retired key live |

`KeyLease::apply` is the only access to the last two. A timer then removes a copy from memory within `KEY_WATCH` (5 s) of
running time. A host that was suspended may still have the bytes for those 5 s after it wakes, and no use passes the
lease then.

While a host sleeps, no wait bounds how long its memory keeps the bytes (`no_wait_covers_a_suspended_host`). A copy is gone
within `KEY_WATCH` of running time after its lease ended (`a_copy_ends_within_the_watch`), and no use passes the lease
(`no_use_after_the_lease`). So the bound below is about use on every host, and about memory on a host that runs.
The lease cache of `rtdb_keys`, which holds page keyrings, keeps the same two bounds and the same wait.

A checkpoint, a compaction and a cold object hold rows under RTDB's own page keys, never under this key. `Key32` has no
serializer and is zeroed when dropped, and the key home stores only its wrapped form.

## What the bound is

One bound holds for every kind, so a writer that is cut off and never learns that it was replaced costs nothing extra:
`WitnessedDeadline::after_segment_key` waits `L_KEY + KEY_WATCH` after the retirement (`recorded_hold`).
`a_longer_writer_hold_outlives_the_bound` is why the writer needs its lease: with any longer hold, as when it kept the key
for the segment lifetime, it still has the key when that deadline has passed.

Premises of a use: a copy is taken only from a live key, a process zeroes a copy by its limit, and clocks are within the
bound that the deadline adds. No link area ties `Step` to Rust.
-/

namespace RTDB.Erase.SegmentKeyCopies

inductive Kind | cache | page | writer

/-- `limit` is the instant by which the process that has this copy zeroes it. -/
structure Copy where
  kind : Kind
  limit : Int

structure State where
  clock : Int
  retired : Option Int
  copies : List Copy

def State.born (clock : Int) : State := { clock, retired := none, copies := [] }

/-- `hold k` is how long after it was taken a copy of kind `k` can last. -/
inductive Step (hold : Kind → Int) (s : State) : State → Prop
  /-- The key home answers only for a live key, and a writer renews its hold only on evidence that the key is live. -/
  | take (k : Kind) (limit : Int) (live : s.retired = none) (ahead : s.clock ≤ limit)
      (due : limit ≤ s.clock + hold k) :
      Step hold s { s with copies := ⟨k, limit⟩ :: s.copies }
  | drop (left : List Copy) (fewer : ∀ c ∈ left, c ∈ s.copies) : Step hold s { s with copies := left }
  | retire (live : s.retired = none) : Step hold s { s with retired := some s.clock }
  /-- Time passes a limit only once its copy is dropped. -/
  | tick (t : Int) (later : s.clock ≤ t) (kept : ∀ c ∈ s.copies, t ≤ c.limit) : Step hold s { s with clock := t }

inductive Reach (hold : Kind → Int) : State → State → Prop
  | refl (s : State) : Reach hold s s
  | step {s t u : State} (past : Reach hold s t) (next : Step hold t u) : Reach hold s u

/-- Every copy was taken while the key was live, and none outlives its limit. -/
def Bounded (hold : Kind → Int) (s : State) : Prop :=
  (∀ T, s.retired = some T → T ≤ s.clock) ∧
    ∀ c ∈ s.copies, s.clock ≤ c.limit ∧ c.limit ≤ s.retired.getD s.clock + hold c.kind

theorem Step.bounded {hold : Kind → Int} {s t : State} (step : Step hold s t) (held : Bounded hold s) :
    Bounded hold t := by
  obtain ⟨past, held⟩ := held
  cases step with
  | take k limit live ahead due =>
    refine ⟨past, fun c mem => ?_⟩
    rcases List.mem_cons.mp mem with rfl | mem
    · exact ⟨ahead, by simpa [live] using due⟩
    · exact held c mem
  | drop left fewer => exact ⟨past, fun c mem => held c (fewer c mem)⟩
  | retire live =>
    refine ⟨fun T eq => ?_, fun c mem => ?_⟩
    · simp only [Option.some.injEq] at eq
      exact eq ▸ Int.le_refl _
    · simpa [live] using held c mem
  | tick t later kept =>
    refine ⟨fun T eq => Int.le_trans (past T eq) later, fun c mem => ?_⟩
    have old := (held c mem).2
    refine ⟨kept c mem, ?_⟩
    cases dead : s.retired with
    | none => simp only [dead, Option.getD_none] at old ⊢; omega
    | some T => simpa [dead] using old

theorem Reach.bounded {hold : Kind → Int} {clock : Int} {s : State} (run : Reach hold (.born clock) s) :
    Bounded hold s := by
  generalize start : State.born clock = b at run
  induction run with
  | refl => subst start; exact ⟨fun T eq => by simp [State.born] at eq, fun c mem => by simp [State.born] at mem⟩
  | step _ next ih => exact next.bounded (ih start)

/-- **The premise of a signed drop.** Once `deadline` has passed, no process has the retired key, for any `deadline` that
covers the longest hold of any kind from the retirement on. -/
theorem retired_key_is_gone {hold : Kind → Int} {clock T deadline : Int} {s : State}
    (run : Reach hold (.born clock) s) (retired : s.retired = some T) (covers : ∀ k, T + hold k ≤ deadline)
    (passed : deadline < s.clock) : s.copies = [] := by
  cases copies : s.copies with
  | nil => rfl
  | cons c rest =>
    have mem : c ∈ s.copies := copies ▸ List.mem_cons_self
    obtain ⟨late, limit⟩ := run.bounded.2 c mem
    have cover := covers c.kind
    simp only [retired, Option.getD_some] at limit
    omega

/-- No copy is taken after the retirement, so once the key is gone it stays gone. -/
theorem gone_stays_gone {hold : Kind → Int} {s t : State} {T : Int} (step : Step hold s t)
    (retired : s.retired = some T) (gone : s.copies = []) : t.retired = some T ∧ t.copies = [] := by
  cases step with
  | take _ _ live _ _ => simp [live] at retired
  | drop left fewer =>
    refine ⟨retired, List.eq_nil_iff_forall_not_mem.mpr fun c mem => ?_⟩
    simpa [gone] using fewer c mem
  | retire live => simp [live] at retired
  | tick => exact ⟨retired, gone⟩

/-- With one bound for every kind, that bound after the retirement is enough. -/
theorem one_bound_for_every_kind {hold : Kind → Int} {clock T lease : Int} {s : State}
    (run : Reach hold (.born clock) s) (retired : s.retired = some T) (each : ∀ k, hold k ≤ lease)
    (passed : T + lease < s.clock) : s.copies = [] :=
  retired_key_is_gone run retired (fun k => by have := each k; omega) passed

/-- **The deadline that RTDB records for a segment key**, `KEY_COPY_HOLD` after its retirement, covers every copy.
`leased` is Logkeeper's rule, for all kinds alike: `lease` is `L_KEY` and `watch` is `KEY_WATCH`. -/
theorem recorded_hold {hold : Kind → Int} {lease watch : Nat} {clock T : Int} {s : State}
    (run : Reach hold (.born clock) s) (leased : ∀ k, hold k ≤ lease + watch) (retired : s.retired = some T)
    (passed : T + (lease + watch) < s.clock) : s.copies = [] :=
  one_bound_for_every_kind run retired leased passed

/-- **Control.** The writer needs the same bound: with a longer hold, one that is cut off when its segment is retired
still has the key after it. -/
theorem a_longer_writer_hold_outlives_the_bound {hold : Kind → Int} {lease : Int} (positive : 0 ≤ lease)
    (longer : lease < hold .writer) :
    ∃ s, Reach hold (.born 0) s ∧ s.retired = some 0 ∧ lease < s.clock ∧ s.copies ≠ [] := by
  refine ⟨{ clock := lease + 1, retired := some 0, copies := [⟨.writer, hold .writer⟩] },
    .step (.step (.step (.refl _) (.take .writer (hold .writer) rfl
      (by simp only [State.born]; omega) (by simp only [State.born]; omega)))
      (.retire rfl)) (.tick (lease + 1) (by simp only [State.born]; omega) ?_), rfl, by simp only; omega, by simp⟩
  · intro c mem
    simp only [State.born, List.mem_singleton] at mem
    subst mem
    simp only
    omega

/-! ## Two clocks -/

/-- One copy on one host. `real` counts a suspend and `run` does not. `looked` is the running time at which the timer last
read `real`, and `ended` the running time at which the lease ended. -/
structure Host where
  real : Int
  run : Int
  looked : Int
  ended : Option Int
  held : Bool

def Host.fresh : Host := { real := 0, run := 0, looked := 0, ended := none, held := true }

/-- Every use reads `real` first, and drops what it made if the lease ended meanwhile. -/
def Host.Usable (lease : Int) (h : Host) : Prop := h.held = true ∧ h.real < lease

inductive HostStep (lease watch : Int) (h : Host) : Host → Prop
  /-- Both clocks move, inside the lease or after its end. The timer sleeps for at most `watch`. -/
  | run (d : Int) (forward : 0 ≤ d) (timer : h.held = true → h.run + d ≤ h.looked + watch)
      (inside : h.ended = none → h.real + d < lease) :
      HostStep lease watch h { h with real := h.real + d, run := h.run + d }
  /-- The lease ends while the host runs. -/
  | reach (d : Int) (forward : 0 ≤ d) (timer : h.held = true → h.run + d ≤ h.looked + watch) (live : h.ended = none)
      (to_end : h.real + d = lease) :
      HostStep lease watch h { h with real := h.real + d, run := h.run + d, ended := some (h.run + d) }
  /-- Only `real` moves, inside the lease or after its end. -/
  | sleep (d : Int) (forward : 0 ≤ d) (inside : h.ended = none → h.real + d < lease) :
      HostStep lease watch h { h with real := h.real + d }
  /-- The lease ends in a suspend, so it ended at the running time at which the suspend began. -/
  | oversleep (d : Int) (forward : 0 ≤ d) (live : h.ended = none) (past : lease ≤ h.real + d) :
      HostStep lease watch h { h with real := h.real + d, ended := some h.run }
  | look : HostStep lease watch h { h with looked := h.run, held := h.held && decide (h.real < lease) }

inductive HostReach (lease watch : Int) : Host → Prop
  | fresh : HostReach lease watch .fresh
  | step {h k : Host} (past : HostReach lease watch h) (next : HostStep lease watch h k) : HostReach lease watch k

structure Host.Watched (lease watch : Int) (h : Host) : Prop where
  timer : h.held = true → h.run ≤ h.looked + watch
  before : h.looked ≤ h.run
  over : ∀ e, h.ended = some e → lease ≤ h.real ∧ e ≤ h.run ∧ (h.held = true → h.looked ≤ e)

theorem HostStep.watched {lease watch : Int} (positive : 0 ≤ watch) {h k : Host} (step : HostStep lease watch h k)
    (old : h.Watched lease watch) : k.Watched lease watch := by
  obtain ⟨timer, before, over⟩ := old
  cases step with
  | run d forward slept inside =>
    refine ⟨slept, ?_, fun e eq => ?_⟩
    · show h.looked ≤ h.run + d
      omega
    · obtain ⟨past, ran, looked⟩ := over e eq
      exact ⟨show lease ≤ h.real + d by omega, show e ≤ h.run + d by omega, looked⟩
  | reach d forward slept live to_end =>
    refine ⟨slept, ?_, fun e eq => ?_⟩
    · show h.looked ≤ h.run + d
      omega
    · have same : h.run + d = e := by simpa using eq
      exact ⟨show lease ≤ h.real + d by omega, show e ≤ h.run + d by omega, fun _ => show h.looked ≤ e by omega⟩
  | sleep d forward inside =>
    refine ⟨timer, before, fun e eq => ?_⟩
    obtain ⟨past, ran, looked⟩ := over e eq
    exact ⟨show lease ≤ h.real + d by omega, ran, looked⟩
  | oversleep d forward live past =>
    refine ⟨timer, before, fun e eq => ?_⟩
    have same : h.run = e := by simpa using eq
    exact ⟨past, show e ≤ h.run by omega, fun _ => show h.looked ≤ e by omega⟩
  | look =>
    refine ⟨fun _ => show h.run ≤ h.run + watch by omega, Int.le_refl _, fun e eq => ?_⟩
    obtain ⟨past, ran, _⟩ := over e eq
    refine ⟨past, ran, fun held => ?_⟩
    simp only [Bool.and_eq_true, decide_eq_true_eq] at held
    omega

theorem HostReach.watched {lease watch : Int} (positive : 0 ≤ watch) {h : Host}
    (run : HostReach lease watch h) : h.Watched lease watch := by
  induction run with
  | fresh =>
    exact ⟨fun _ => by simp only [Host.fresh]; omega, Int.le_refl _, fun e eq => by simp [Host.fresh] at eq⟩
  | step _ next ih => exact next.watched positive ih

/-- **No use passes the lease**, suspended or not. -/
theorem no_use_after_the_lease {lease : Int} {h : Host} (late : lease ≤ h.real) : ¬ h.Usable lease := by
  intro ⟨_, live⟩
  omega

/-- **The second bound.** A copy that is still in memory has seen at most `watch` of running time since its lease ended. -/
theorem a_copy_ends_within_the_watch {lease watch e : Int} (positive : 0 ≤ watch) {h : Host}
    (run : HostReach lease watch h) (ended : h.ended = some e) (held : h.held = true) : h.run ≤ e + watch := by
  have now := run.watched positive
  have timer := now.timer held
  have looked := (now.over e ended).2.2 held
  omega

/-- On a host that has not slept, `lease + watch` covers the copy: the term that `KEY_COPY_HOLD` adds to a wait. -/
theorem a_running_host_clears_in_time {lease watch e : Int} (positive : 0 ≤ watch) {h : Host}
    (run : HostReach lease watch h) (ended : h.ended = some e) (awake : e ≤ lease) (level : h.run = h.real)
    (passed : lease + watch < h.real) : h.held = false := by
  cases held : h.held with
  | false => rfl
  | true =>
    have bound := a_copy_ends_within_the_watch positive run ended held
    omega

/-- **Control.** Whatever the wait, a host that slept through it still has the bytes, and cannot use them. So the wait is a
claim about use on every host, and about memory only on a host that runs. -/
theorem no_wait_covers_a_suspended_host {lease watch : Int} (leased : 0 < lease) (wait : Int) (long : 0 ≤ wait) :
    ∃ h, HostReach lease watch h ∧ h.held = true ∧ lease + wait ≤ h.real ∧ ¬ h.Usable lease := by
  refine ⟨_, .step .fresh (.oversleep (lease + wait) (by omega) rfl (by simp only [Host.fresh]; omega)), rfl, ?_, ?_⟩
  · simp only [Host.fresh]
    omega
  · rintro ⟨_, live⟩
    simp only [Host.fresh] at live
    omega

end RTDB.Erase.SegmentKeyCopies
