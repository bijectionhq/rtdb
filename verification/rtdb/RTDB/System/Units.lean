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

/-- Rate bounds for elapsed readings in a common unit. -/
def RateBound (errorPpm elapsed localElapsed : Nat) : Prop :=
  elapsed * (partsPerMillion - errorPpm) ≤ localElapsed * partsPerMillion ∧
    localElapsed * partsPerMillion ≤ elapsed * (partsPerMillion + errorPpm)

theorem rateBound_ofMillis (errorPpm elapsed localElapsed : Nat) :
    RateBound errorPpm (ofMillis elapsed).microseconds (ofMillis localElapsed).microseconds ↔
      RateBound errorPpm elapsed localElapsed := by
  simp only [RateBound, ofMillis,
    Nat.mul_right_comm elapsed 1000 (partsPerMillion - errorPpm),
    Nat.mul_right_comm localElapsed 1000 partsPerMillion,
    Nat.mul_right_comm elapsed 1000 (partsPerMillion + errorPpm)]
  omega

/-- Keeper clock sample at a whole-millisecond instant. -/
def keeperReading (reading : Nat → Nat) (realMillis : Nat) : Nat :=
  floorMillis ⟨reading (ofMillis realMillis).microseconds⟩

theorem keeperReading_rate {errorPpm start finish : Nat} {reading : Nat → Nat}
    (monotone : reading (ofMillis start).microseconds ≤ reading (ofMillis finish).microseconds)
    (rate : RateBound errorPpm ((ofMillis finish).microseconds - (ofMillis start).microseconds)
      (reading (ofMillis finish).microseconds - reading (ofMillis start).microseconds)) :
    (finish - start) * (partsPerMillion - errorPpm) ≤
        (keeperReading reading finish - keeperReading reading start) * partsPerMillion + (partsPerMillion - 1) ∧
      (keeperReading reading finish - keeperReading reading start) * partsPerMillion ≤
        (finish - start) * (partsPerMillion + errorPpm) + (partsPerMillion - 1) := by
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
      (localFinish - localStart) * partsPerMillion ∧
    (localFinish - localStart) * partsPerMillion ≤ elapsed * 1000 * (partsPerMillion + errorPpm) at rate
  rw [Nat.mul_right_comm elapsed 1000 (partsPerMillion - errorPpm),
    Nat.mul_right_comm elapsed 1000 (partsPerMillion + errorPpm)] at rate
  change elapsed * (partsPerMillion - errorPpm) ≤ localElapsed * partsPerMillion + (partsPerMillion - 1) ∧
      localElapsed * partsPerMillion ≤ elapsed * (partsPerMillion + errorPpm) + (partsPerMillion - 1)
  have lower := Nat.le_trans rate.1 (Nat.mul_le_mul_right partsPerMillion lowerRound)
  have upperScaled := Nat.mul_le_mul_right partsPerMillion upperRound
  rw [Nat.add_mul] at upperScaled
  have upper := Nat.le_trans upperScaled (Nat.add_le_add_right rate.2 (999 * partsPerMillion))
  rw [Nat.add_mul, Nat.mul_right_comm localElapsed 1000 partsPerMillion] at lower
  rw [Nat.mul_right_comm localElapsed 1000 partsPerMillion] at upper
  have rounding : 999 * partsPerMillion ≤ (partsPerMillion - 1) * 1000 := by decide
  constructor
  · apply Nat.le_of_mul_le_mul_right _ (by decide : 0 < 1000)
    rw [Nat.add_mul]
    exact Nat.le_trans lower (Nat.add_le_add_left rounding _)
  · apply Nat.le_of_mul_le_mul_right _ (by decide : 0 < 1000)
    rw [Nat.add_mul]
    exact Nat.le_trans upper (Nat.add_le_add_left rounding _)

end RTDB.System.Units
