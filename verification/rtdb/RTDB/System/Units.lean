import Std

set_option autoImplicit false

namespace RTDB.System.Units

/-- RTDB duration in microseconds. -/
structure Duration where
  microseconds : Nat
  deriving DecidableEq, Repr

def ofMillis (milliseconds : Nat) : Duration :=
  ⟨milliseconds * 1000⟩

def floorMillis (duration : Duration) : Nat :=
  duration.microseconds / 1000

/-- Smallest keeper duration covering the requested RTDB duration. -/
def ceilMillis (duration : Duration) : Nat :=
  (duration.microseconds + 999) / 1000

@[simp] theorem floorMillis_ofMillis (milliseconds : Nat) :
    floorMillis (ofMillis milliseconds) = milliseconds := by
  simp [floorMillis, ofMillis]

@[simp] theorem ceilMillis_ofMillis (milliseconds : Nat) :
    ceilMillis (ofMillis milliseconds) = milliseconds := by
  simp only [ceilMillis, ofMillis]
  omega

theorem ofMillis_le_ofMillis {a b : Nat} :
    (ofMillis a).microseconds ≤ (ofMillis b).microseconds ↔ a ≤ b := by
  simp only [ofMillis]
  omega

theorem ofMillis_sub (later earlier : Nat) :
    (ofMillis (later - earlier)).microseconds =
      (ofMillis later).microseconds - (ofMillis earlier).microseconds := by
  simp [ofMillis, Nat.sub_mul]

theorem floorMillis_spec (duration : Duration) (milliseconds : Nat) :
    milliseconds ≤ floorMillis duration ↔
      (ofMillis milliseconds).microseconds ≤ duration.microseconds := by
  simp only [floorMillis, ofMillis]
  omega

theorem ceilMillis_spec (duration : Duration) (milliseconds : Nat) :
    ceilMillis duration ≤ milliseconds ↔
      duration.microseconds ≤ (ofMillis milliseconds).microseconds := by
  simp only [ceilMillis, ofMillis]
  omega

/-- A due timer is paced at `ceilMillis` of its deadline (`rtdb_cell::maintenance::pacing::pacing_millis`, Verus area
`due_pacing`): by `ceilMillis_spec` it is the earliest millisecond whose instant is at or after the deadline.
Control: pacing by the floor, as `due.rs` once did, fires a timer up to 999 microseconds before its deadline. -/
theorem floor_pacing_fires_early :
    (ofMillis (floorMillis (Duration.mk 1001))).microseconds < 1001 /\
      1001 <= (ofMillis (ceilMillis (Duration.mk 1001))).microseconds := by
  decide

theorem floorMillis_monotone {before after : Duration}
    (ordered : before.microseconds ≤ after.microseconds) : floorMillis before ≤ floorMillis after :=
  Nat.div_le_div_right ordered

theorem floorMillis_elapsed_lower_bound {start finish : Duration} {elapsedMs : Nat}
    (sampled : elapsedMs ≤ floorMillis finish - floorMillis start) :
    (ofMillis elapsedMs).microseconds - 999 ≤ finish.microseconds - start.microseconds := by
  simp only [floorMillis, ofMillis] at sampled ⊢
  omega

theorem millisecond_boundary_can_overstate_elapsed_by_999_microseconds :
    let start : Duration := ⟨999⟩
    let finish : Duration := ⟨1000⟩
    (ofMillis (floorMillis finish - floorMillis start)).microseconds =
      finish.microseconds - start.microseconds + 999 := by decide

theorem floorMicros_elapsed_lower_bound {startNanos finishNanos elapsedMicros : Nat}
    (sampled : elapsedMicros ≤ finishNanos / 1000 - startNanos / 1000) :
    elapsedMicros * 1000 - 999 ≤ finishNanos - startNanos := by
  omega

theorem floorMillis_delay {sent received delay : Duration}
    (bounded : received.microseconds ≤ sent.microseconds + delay.microseconds) :
    floorMillis received ≤ floorMillis sent + ceilMillis delay := by
  simp only [floorMillis, ceilMillis]
  omega

def partsPerMillion : Nat := 1000000

/-- Rate bounds for an interval between two readings, all in ticks of the clock. A clock reads in whole ticks, so each
reading can be one tick off. -/
def RateBound (errorPpm elapsed localElapsed : Nat) : Prop :=
  elapsed * (partsPerMillion - errorPpm) ≤ (localElapsed + 2) * partsPerMillion ∧
    localElapsed * partsPerMillion ≤ elapsed * (partsPerMillion + errorPpm) + 2 * partsPerMillion

/-- Keeper clock sample at a whole-millisecond instant. -/
def keeperReading (reading : Nat → Nat) (realMillis : Nat) : Nat :=
  floorMillis ⟨reading (ofMillis realMillis).microseconds⟩

/-- Rounding to whole milliseconds hides up to 999 microseconds and the two readings one more each. -/
theorem keeperReading_rate {errorPpm start finish : Nat} {reading : Nat → Nat}
    (monotone : reading (ofMillis start).microseconds ≤ reading (ofMillis finish).microseconds)
    (rate : RateBound errorPpm ((ofMillis finish).microseconds - (ofMillis start).microseconds)
      (reading (ofMillis finish).microseconds - reading (ofMillis start).microseconds)) :
    (finish - start) * (partsPerMillion - errorPpm) ≤
        (keeperReading reading finish - keeperReading reading start) * partsPerMillion + 1001 * 1000 ∧
      (keeperReading reading finish - keeperReading reading start) * partsPerMillion ≤
        (finish - start) * (partsPerMillion + errorPpm) + 1001 * 1000 := by
  let localStart := reading (ofMillis start).microseconds
  let localFinish := reading (ofMillis finish).microseconds
  let elapsed := finish - start
  let localElapsed := localFinish / 1000 - localStart / 1000
  have localOrdered : localStart ≤ localFinish := monotone
  have lowerRound : localFinish - localStart ≤ localElapsed * 1000 + 999 := by
    dsimp [localElapsed]
    omega
  have upperRound : localElapsed * 1000 ≤ localFinish - localStart + 999 := by
    dsimp [localElapsed]
    omega
  rw [← ofMillis_sub] at rate
  change elapsed * 1000 * (partsPerMillion - errorPpm) ≤
      (localFinish - localStart + 2) * partsPerMillion ∧
    (localFinish - localStart) * partsPerMillion ≤
      elapsed * 1000 * (partsPerMillion + errorPpm) + 2 * partsPerMillion at rate
  rw [Nat.mul_right_comm elapsed 1000 (partsPerMillion - errorPpm),
    Nat.mul_right_comm elapsed 1000 (partsPerMillion + errorPpm)] at rate
  change elapsed * (partsPerMillion - errorPpm) ≤ localElapsed * partsPerMillion + 1001 * 1000 ∧
      localElapsed * partsPerMillion ≤ elapsed * (partsPerMillion + errorPpm) + 1001 * 1000
  have lower := Nat.le_trans rate.1 (Nat.mul_le_mul_right partsPerMillion (Nat.add_le_add_right lowerRound 2))
  have upper := Nat.mul_le_mul_right partsPerMillion upperRound
  rw [Nat.add_mul, Nat.add_mul, Nat.mul_right_comm localElapsed 1000 partsPerMillion] at lower
  rw [Nat.add_mul, Nat.mul_right_comm localElapsed 1000 partsPerMillion] at upper
  have million : partsPerMillion = 1000000 := rfl
  constructor <;> omega

end RTDB.System.Units
