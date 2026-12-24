import Std

/-!
# A hold lease that comes back never keeps a family's secret

The disposal of a fork spends its id, deletes its hold lease and then its birth record. A writer that outlived its database
can store the lease again afterwards. The disposal of the family's last member lists every lease that is left. It reads
one, then the id of its stream in the lineage register, and deletes exactly the version that it read, or it refuses.

A `Step` is one write or read of one of these records, by whoever makes it, in any order. No step takes a spent id back:
that is `RTDB.System.Compose.Lifecycle`. `taken` holds the streams whose lease the retirement deleted.

* `no_lease_of_a_live_stream_is_taken`: a stream whose id is not spent has its lease.
* `the_pass_ends_when_every_stream_is_spent`: a pass over the listed leases ends exactly when each belongs to a spent stream.
* `a_returned_lease_held_the_disposal`: the rule that refuses every lease never ends once one came back.

Assumed: a stream with a spent id sends nothing any more. The disposal spends an id only after the log ended.
-/

namespace RTDB.Erase.SpentLease

variable {Stream : Type}

/-- One pass over the listed leases: whether it ends, and what it leaves. -/
def pass (spent : Stream → Bool) : List Stream → Bool × List Stream
  | [] => (true, [])
  | s :: rest => if spent s then pass spent rest else (false, s :: rest)

theorem the_pass_ends_when_every_stream_is_spent (spent : Stream → Bool) (listed : List Stream) :
    (pass spent listed).1 = true ↔ ∀ s ∈ listed, spent s = true := by
  induction listed with
  | nil => simp [pass]
  | cons s rest ih => cases ended : spent s <;> simp [pass, ended, ih]

/-- The rule as it was ends only without any lease, and nothing else removes one that came back. -/
theorem a_returned_lease_held_the_disposal (spent : Stream → Bool) (s : Stream) (ended : spent s = true) :
    ([s] : List Stream).isEmpty = false ∧ (pass spent [s]).1 = true := by
  simp [pass, ended]

structure Family (Stream : Type) where
  spent : Stream → Prop
  /-- The version stored for each stream. -/
  lease : Stream → Option Nat
  /-- The version that the retirement read before it found the id spent. -/
  judged : Stream → Option Nat
  taken : Stream → Prop

variable [DecidableEq Stream]

def put (at_ : Stream) (value : Option Nat) (old : Stream → Option Nat) : Stream → Option Nat :=
  fun s => if s = at_ then value else old s

inductive Step : Family Stream → Family Stream → Prop where
  | spend {f : Family Stream} (s : Stream) : Step f { f with spent := fun t => t = s ∨ f.spent t }
  /-- A writer stores a lease, also one whose database is gone. -/
  | write {f : Family Stream} (s : Stream) (version : Nat) : Step f { f with lease := put s (some version) f.lease }
  /-- The disposal of a stream deletes its own lease. -/
  | forget {f : Family Stream} (s : Stream) (ended : f.spent s) : Step f { f with lease := put s none f.lease }
  | judge {f : Family Stream} (s : Stream) (version : Nat) (ended : f.spent s) :
      Step f { f with judged := put s (some version) f.judged }
  | take {f : Family Stream} (s : Stream) (version : Nat) (read : f.judged s = some version)
      (stored : f.lease s = some version) :
      Step f { f with lease := put s none f.lease, taken := fun t => t = s ∨ f.taken t }

inductive Run (start : Family Stream) : Family Stream → Prop where
  | start : Run start start
  | next {before after : Family Stream} (rest : Run start before) (step : Step before after) : Run start after

structure Inv (f : Family Stream) : Prop where
  judged : ∀ s version, f.judged s = some version → f.spent s
  taken : ∀ s, f.taken s → f.spent s

theorem step_inv {before after : Family Stream} (step : Step before after) (inv : Inv before) : Inv after := by
  cases step with
  | spend s => exact ⟨fun t v h => Or.inr (inv.judged t v h), fun t h => Or.inr (inv.taken t h)⟩
  | write s version => exact ⟨inv.judged, inv.taken⟩
  | forget s ended => exact ⟨inv.judged, inv.taken⟩
  | judge s version ended =>
    refine ⟨fun t v h => ?_, inv.taken⟩
    by_cases same : t = s
    · exact same ▸ ended
    · exact inv.judged t v (by simpa [put, same] using h)
  | take s version read stored =>
    exact ⟨inv.judged, fun t h => h.elim (fun same => same ▸ inv.judged s version read) (inv.taken t)⟩

theorem run_inv {start f : Family Stream} (fresh : Inv start) (run : Run start f) : Inv f := by
  induction run with
  | start => exact fresh
  | next _ step ih => exact step_inv step ih

/-- Whatever writers, disposals and retirements did in between, a stream that may still send has not lost its lease here. -/
theorem no_lease_of_a_live_stream_is_taken {start f : Family Stream} (fresh : Inv start) (run : Run start f) {s : Stream}
    (live : ¬ f.spent s) : ¬ f.taken s :=
  fun gone => live ((run_inv fresh run).taken s gone)

end RTDB.Erase.SpentLease
