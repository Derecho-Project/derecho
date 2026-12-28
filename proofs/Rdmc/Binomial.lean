/-
RDMC's binomial schedule: which member sends which block to which other member
in each step. Lean 4, no libraries.

The first part transcribes `binomial_schedule` from src/rdmc/schedule.cpp, one
definition for each C++ function, with the same names and the same branches. The
test compares it with the C++ for every group of up to 40 members. The rest
proves, for every number of members and of blocks, what the engine relies on
(`valid`, at the end).

Differences from the C++: loops are recursive functions, and numbers do not
overflow. In the code they do not either while there are fewer than 2^17 members
and at most 65,535 blocks. RDMC refuses messages with more blocks. With more
members, `neighbor << log2_num_members` exceeds 32 bits and blocks go astray.
-/
import Rdmc.Schedule
namespace Rdmc.Binomial

/-! ### The code

`n` is `num_members`, `L` is `log2_num_members` and `B` is `num_blocks`. -/

def totalSteps (n L B : Nat) : Nat :=
  if 2 ^ L = n then B + L - 1 else B + L

/-- The loop over `index` in `get_vertex_outgoing_transfer`: the first set bit of
`r` from `index` on, looking at `fuel` bits. -/
def firstSetBit (r : Nat) : (fuel index : Nat) → Option Nat
  | 0, _ => none
  | fuel + 1, index => if r.testBit index then some index else firstSetBit r fuel (index + 1)

def vertexOutgoing (n L B sender step : Nat) : Option Transfer :=
  let stepIndex := step % L
  let neighbor := sender ^^^ (1 <<< stepIndex)
  if step ≥ totalSteps n L B ∨ neighbor = 0 ∨ (step = totalSteps n L B - 1 ∧ n > 2 ^ L) then none
  else
    let rotatedRank := ((neighbor ||| (neighbor <<< L)) >>> stepIndex) &&& (2 ^ L - 1)
    if rotatedRank.testBit 0 = false then
      if step < L then none else some ⟨neighbor, step - L⟩
    else
      match firstSetBit rotatedRank (L - 1) 1 with
      | some index => if step + index < L then none else some ⟨neighbor, min (step + index - L) (B - 1)⟩
      | none => some ⟨neighbor, min step (B - 1)⟩

def vertexIncoming (n L B vertex step : Nat) : Option Transfer :=
  let neighbor := vertex ^^^ (1 <<< (step % L))
  (vertexOutgoing n L B neighbor step).map fun t => ⟨neighbor, t.block⟩

/-- The set bits of `vertex` below bit `i`. -/
def bitsBelow (vertex : Nat) : Nat → Nat
  | 0 => 0
  | i + 1 => bitsBelow vertex i + (if vertex.testBit i then 1 else 0)

def totalFlips (L vertex step : Nat) : Nat :=
  (step / L) * bitsBelow vertex 32 + bitsBelow vertex (step % L)

/-- The vertex has one member only. -/
def single (n L vertex : Nat) : Prop := vertex + 2 ^ L - 1 ≥ n ∨ vertex = 0
instance : Decidable (single n L v) := inferInstanceAs (Decidable (_ ∨ _))

def intervertexReceiver (n L vertex step : Nat) : Nat :=
  if single n L vertex then vertex
  else if totalFlips L vertex step % 2 = 1 then vertex + 2 ^ L - 1
  else vertex

/-- The loop that decrements `prev_receive_block_step` while `p` is false. -/
def backTo (p : Nat → Bool) : Nat → Nat
  | 0 => 0
  | s + 1 => if p (s + 1) then s + 1 else backTo p s

def intravertexBlock (n L B vertex step : Nat) : Option Nat :=
  if single n L vertex then none
  else
    let flips := totalFlips L vertex step
    if flips = 0 then none
    else if flips ≠ totalFlips L vertex (step - 1) then
      if flips ≤ 1 then none
      else
        let prev := backTo (fun s => totalFlips L vertex s = flips - 2) (step - 1)
        (vertexIncoming n L B vertex prev).map (·.block)
    else (vertexIncoming n L B vertex (step - 1)).map (·.block)

def vertexOf (L node : Nat) : Nat := if node < 2 ^ L then node else node + 1 - 2 ^ L
def twinOf (L node : Nat) : Nat := if node < 2 ^ L then node + 2 ^ L - 1 else node + 1 - 2 ^ L

/-- The other member of a vertex, or the same one if it is alone. -/
def partner (n L node : Nat) : Nat :=
  if node = 0 then node
  else if node ≥ 2 ^ L then node + 1 - 2 ^ L
  else if node + 2 ^ L - 1 < n then node + 2 ^ L - 1
  else node

def outgoing (n L B node step : Nat) : Option Transfer :=
  let vertex := vertexOf L node
  let receiver := intervertexReceiver n L vertex step
  if step ≥ totalSteps n L B then none
  else if step = totalSteps n L B - 1 ∧ B = 1 ∧ n > 2 ^ L then
    let target := intervertexReceiver n L (vertex ^^^ 1) step
    let nodeHasTwin := node ≠ 0 ∧ vertex + 2 ^ L - 1 < n
    let targetHasTwin := target ≠ 0 ∧ (target ≥ 2 ^ L ∨ target + 2 ^ L - 1 < n)
    if (nodeHasTwin ∧ node = receiver) ∨ node = 1 ∨ ¬ targetHasTwin then none
    else some ⟨target, 0⟩
  else if node = receiver ∧ vertex ≠ 0 ∧ vertex + 2 ^ L - 1 < n then
    (intravertexBlock n L B vertex step).map fun b => ⟨twinOf L node, b⟩
  else if step = totalSteps n L B - 1 ∧ n > 2 ^ L then
    if single n L vertex then none
    else
      let twin := twinOf L node
      let s := backTo (fun s => intervertexReceiver n L vertex s ≠ twin) (step - 1)
      (vertexIncoming n L B vertex s).map fun t => ⟨twin, t.block⟩
  else
    (vertexOutgoing n L B vertex step).map fun t => ⟨intervertexReceiver n L t.target step, t.block⟩

def incoming (n L B node step : Nat) : Option Transfer :=
  let vertex := vertexOf L node
  let receiver := intervertexReceiver n L vertex step
  if step ≥ totalSteps n L B then none
  else if step = totalSteps n L B - 1 ∧ B = 1 ∧ n > 2 ^ L then
    let target := partner n L (intervertexReceiver n L (vertex ^^^ 1) step)
    let nodeHasTwin := node ≠ 0 ∧ vertex + 2 ^ L - 1 < n
    if ¬ nodeHasTwin ∨ node ≠ receiver then none
    else some ⟨target, 0⟩
  else if node ≠ receiver then
    (intravertexBlock n L B vertex step).map fun b => ⟨twinOf L node, b⟩
  else if step = totalSteps n L B - 1 ∧ n > 2 ^ L then
    if single n L vertex then none
    else (outgoing n L B (twinOf L node) step).map fun t => ⟨twinOf L node, t.block⟩
  else
    (vertexIncoming n L B vertex step).map fun t =>
      ⟨partner n L (intervertexReceiver n L t.target step), t.block⟩

/-- The loop over the dimensions in `get_connections`. -/
def connections (n L node : Nat) : List Nat :=
  let twin := twinOf L node
  let vertex := min node twin
  (if node > 0 ∧ twin < n then [twin] else []) ++
    (List.range L).flatMap fun i =>
      let neighbor := vertex ^^^ (1 <<< i)
      neighbor :: (if neighbor > 0 ∧ neighbor + 2 ^ L - 1 < n then [neighbor + 2 ^ L - 1] else [])

/-- The loop in `get_first_block`, which assumes a message of 1024 blocks because the
real number is not known yet. -/
def firstFrom (n L node : Nat) : (fuel step : Nat) → Option Transfer
  | 0, _ => none
  | fuel + 1, step =>
    match incoming n L 1024 node step with
    | some t => some t
    | none => firstFrom n L node fuel (step + 1)

def firstBlock (n L node : Nat) : Option Transfer :=
  if node = 0 then none else firstFrom n L node (totalSteps n L 1024) 0

/-- What the C++ takes for granted: `L` is the logarithm of `n`, rounded down. -/
structure Size (n L : Nat) : Prop where
  pos  : 0 < L
  le   : L ≤ 32
  low  : 2 ^ L ≤ n
  high : n < 2 * 2 ^ L

/-- Vertex `v` has a one in the dimension that step `s` uses. -/
def one (L v s : Nat) : Bool := v.testBit (s % L)
def neighbor (L v s : Nat) : Nat := v ^^^ (1 <<< (s % L))

section
variable {n L B v s t u b : Nat}

theorem one_periodic : one L v (s + L) = one L v s := by simp [one]

theorem mod_ne (h : s < u) (h' : u < s + L) : u % L ≠ s % L := by
  intro e
  have := Nat.sub_mod_eq_zero_of_mod_eq e
  rw [Nat.mod_eq_of_lt (by omega)] at this
  omega

theorem one_neighbor_self : one L (neighbor L v s) s = !one L v s := by
  simp [one, neighbor, Nat.testBit_xor, Nat.one_shiftLeft]

theorem one_neighbor_other (h : u % L ≠ s % L) : one L (neighbor L v s) u = one L v u := by
  have : ¬ s % L = u % L := fun e => h e.symm
  simp [one, neighbor, Nat.testBit_xor, Nat.one_shiftLeft, this]

theorem neighbor_neighbor : neighbor L (neighbor L v s) s = v := by
  simp [neighbor, Nat.xor_assoc]

theorem neighbor_lt (hL : 0 < L) (hv : v < 2 ^ L) : neighbor L v s < 2 ^ L := by
  apply Nat.xor_lt_two_pow hv
  rw [Nat.one_shiftLeft]
  exact Nat.pow_lt_pow_right (by omega) (Nat.mod_lt _ hL)

/-- In any `L` steps in a row, a vertex other than 0 has a one. -/
theorem exists_one (hv : v < 2 ^ L) (h0 : v ≠ 0) (t : Nat) : ∃ s, t ≤ s ∧ s < t + L ∧ one L v s = true := by
  induction t with
  | zero =>
      obtain ⟨d, hd⟩ := Nat.exists_testBit_of_ne_zero h0
      have : d < L := by
        apply Classical.byContradiction; intro h
        have := Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le hv (Nat.pow_le_pow_right (by omega) (Nat.le_of_not_lt h)))
        simp [this] at hd
      exact ⟨d, by omega, by omega, by simp [one, Nat.mod_eq_of_lt this, hd]⟩
  | succ t ih =>
      obtain ⟨s, h1, h2, h3⟩ := ih
      by_cases e : s = t
      · exact ⟨t + L, by omega, by omega, by rw [one_periodic, ← e, h3]⟩
      · exact ⟨s, by omega, by omega, h3⟩

theorem backTo_unique {p : Nat → Bool} (hs : p s = true) (hle : s ≤ t) (hu : ∀ u, s < u → u ≤ t → p u = false) :
    backTo p t = s := by
  induction t with
  | zero => simp [backTo]; omega
  | succ t ih =>
      by_cases e : s = t + 1
      · subst e; simp [backTo, hs]
      · simp [backTo, hu (t + 1) (by omega) (by omega)]
        exact ih (by omega) fun u h1 h2 => hu u h1 (by omega)

/-- The last step before `t` in which `v` has a one. -/
def IsLast (L v t s : Nat) : Prop := s < t ∧ one L v s = true ∧ ∀ u, s < u → u < t → one L v u = false

theorem IsLast.unique {s' : Nat} (h : IsLast L v t s) (h' : IsLast L v t s') : s = s' := by
  obtain ⟨h1, h2, h3⟩ := h
  obtain ⟨g1, g2, g3⟩ := h'
  apply Classical.byContradiction; intro e
  by_cases l : s < s'
  · have := h3 s' l g1; simp [g2] at this
  · have := g3 s (by omega) h1; simp [h2] at this

theorem last_below (p : Nat → Bool) (t : Nat) (h : ∃ s, s < t ∧ p s = true) :
    ∃ s, s < t ∧ p s = true ∧ ∀ u, s < u → u < t → p u = false := by
  induction t with
  | zero => obtain ⟨s, h, _⟩ := h; omega
  | succ t ih =>
      by_cases e : p t = true
      · exact ⟨t, by omega, e, fun u h1 h2 => by omega⟩
      · obtain ⟨s, h1, h2⟩ := h
        have : s ≠ t := fun x => e (x ▸ h2)
        obtain ⟨r, r1, r2, r3⟩ := ih ⟨s, by omega, h2⟩
        refine ⟨r, by omega, r2, fun u a b => ?_⟩
        by_cases x : u = t
        · subst x; simpa using e
        · exact r3 u a (by omega)

theorem exists_last (hv : v < 2 ^ L) (h0 : v ≠ 0) (ht : L ≤ t) : ∃ s, IsLast L v t s := by
  obtain ⟨s, _, h2, h3⟩ := exists_one hv h0 (t - L)
  exact last_below _ t ⟨s, by omega, h3⟩

/-! ### Transfers between vertices -/

theorem rotated_bit (hL : 0 < L) (hv : v < 2 ^ L) {i : Nat} (hi : i < L) :
    (((v ||| (v <<< L)) >>> (s % L)) &&& (2 ^ L - 1)).testBit i = one L v (s + i) := by
  have hd := Nat.mod_lt s hL
  have hm : (s + i) % L = if s % L + i < L then s % L + i else s % L + i - L := by
    rw [← Nat.mod_add_mod]
    split
    · next h => exact Nat.mod_eq_of_lt h
    · next h => rw [Nat.mod_eq_sub_mod (by omega), Nat.mod_eq_of_lt (by omega)]
  simp only [Nat.testBit_and, Nat.testBit_shiftRight, Nat.testBit_or, Nat.testBit_shiftLeft, Nat.testBit_two_pow_sub_one, hi,
    decide_true, Bool.and_true, one, hm]
  split
  · next h => simp; omega
  · next h =>
      have : v.testBit (s % L + i) = false :=
        Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le hv (Nat.pow_le_pow_right (by omega) (by omega)))
      simp [this]; omega

theorem firstSetBit_spec (r : Nat) (fuel i : Nat) :
    match firstSetBit r fuel i with
    | some k => i ≤ k ∧ k < i + fuel ∧ r.testBit k = true ∧ ∀ u, i ≤ u → u < k → r.testBit u = false
    | none => ∀ u, i ≤ u → u < i + fuel → r.testBit u = false := by
  induction fuel generalizing i with
  | zero => simp [firstSetBit]; intro u a b; omega
  | succ f ih =>
      by_cases h : r.testBit i = true
      · simp [firstSetBit, h]; intro u a b; omega
      · have h' : r.testBit i = false := by simpa using h
        have := ih (i + 1)
        simp only [firstSetBit, h', Bool.false_eq_true, ite_false]
        split
        · next k e =>
            rw [e] at this
            obtain ⟨a, b, c, d⟩ := this
            refine ⟨by omega, by omega, c, fun u x y => ?_⟩
            by_cases z : u = i
            · rw [z, h']
            · exact d u (by omega) y
        · next e =>
            rw [e] at this
            intro u x y
            by_cases z : u = i
            · rw [z, h']
            · exact this u (by omega) (by omega)

/-- `t` is the next step after `s` in which `v` has a one. -/
def IsNext (L v s t : Nat) : Prop := s < t ∧ one L v t = true ∧ ∀ u, s < u → u < t → one L v u = false

theorem late_iff (z : Size n L) (hB : 0 < B) :
    (s ≥ totalSteps n L B ∨ (s = totalSteps n L B - 1 ∧ n > 2 ^ L)) ↔ B + L - 1 ≤ s := by
  have := z.low; have := z.pos
  unfold totalSteps
  split <;> omega

/-- The block that vertex `v` receives in step `s`. -/
def vertexBlock (n L B v s : Nat) : Option Nat := (vertexIncoming n L B v s).map (·.block)

theorem vertexIncoming_eq : vertexIncoming n L B v s = (vertexBlock n L B v s).map fun b => ⟨neighbor L v s, b⟩ := by
  simp [vertexBlock, vertexIncoming, neighbor, Function.comp_def]

theorem vertexOutgoing_eq : vertexOutgoing n L B v s = (vertexBlock n L B (neighbor L v s) s).map fun b => ⟨neighbor L v s, b⟩ := by
  have e : neighbor L v s ^^^ (1 <<< (s % L)) = v := neighbor_neighbor
  simp only [vertexBlock, vertexIncoming, e, Option.map_map, Function.comp_def]
  have : ∀ t, vertexOutgoing n L B v s = some t → t.target = neighbor L v s := by
    intro t
    simp only [vertexOutgoing, neighbor]
    repeat' split
    all_goals simp
    all_goals intro h; simp [← h]
  cases h : vertexOutgoing n L B v s with
  | none => rfl
  | some t => simp [← this t h]

theorem vertexBlock_none (z : Size n L) (hB : 0 < B) (h : v = 0 ∨ B + L - 1 ≤ s) : vertexBlock n L B v s = none := by
  have e : neighbor L v s ^^^ (1 <<< (s % L)) = v := neighbor_neighbor
  have : vertexOutgoing n L B (neighbor L v s) s = none := by
    unfold vertexOutgoing
    simp only [e]
    rw [ite_eq_left]
    rcases h with h | h
    · exact Or.inr (Or.inl h)
    · rcases (late_iff z hB).2 h with h | h
      · exact Or.inl h
      · exact Or.inr (Or.inr h)
  show ((vertexOutgoing n L B (neighbor L v s) s).map _).map _ = none
  rw [this]; rfl

theorem vertexBlock_clear (z : Size n L) (hB : 0 < B) (hv : v < 2 ^ L) (h0 : v ≠ 0) (hs : s < B + L - 1)
    (h : one L v s = false) : vertexBlock n L B v s = if s < L then none else some (s - L) := by
  have e : neighbor L v s ^^^ (1 <<< (s % L)) = v := neighbor_neighbor
  have r := rotated_bit (s := s) z.pos hv (i := 0) z.pos
  have late := (late_iff (s := s) z hB)
  show ((vertexOutgoing n L B (neighbor L v s) s).map _).map _ = _
  unfold vertexOutgoing
  simp only [e]
  rw [ite_eq_right (by rintro (x | x | x); exact absurd (late.1 (.inl x)) (by omega); exact h0 x; exact absurd (late.1 (.inr x)) (by omega))]
  rw [ite_eq_left (by rw [r]; exact h)]
  split <;> rfl

theorem vertexBlock_one (z : Size n L) (hB : 0 < B) (hv : v < 2 ^ L) (h0 : v ≠ 0) (hs : s < B + L - 1)
    (h : one L v s = true) : ∃ t, IsNext L v s t ∧ t ≤ s + L ∧
      vertexBlock n L B v s = if t < L then none else some (min (t - L) (B - 1)) := by
  have e : neighbor L v s ^^^ (1 <<< (s % L)) = v := neighbor_neighbor
  have r := fun i => rotated_bit (s := s) z.pos hv (i := i)
  have late := (late_iff (s := s) z hB)
  have go : vertexBlock n L B v s = ((vertexOutgoing n L B (neighbor L v s) s).map fun t => (⟨neighbor L v s, t.block⟩ : Transfer)).map (·.block) := by
    rfl
  rw [go]
  unfold vertexOutgoing
  simp only [e]
  rw [ite_eq_right (by rintro (x | x | x); exact absurd (late.1 (.inl x)) (by omega); exact h0 x; exact absurd (late.1 (.inr x)) (by omega))]
  rw [ite_eq_right (by rw [r 0 z.pos]; simp [h])]
  have f := firstSetBit_spec (((v ||| (v <<< L)) >>> (s % L)) &&& (2 ^ L - 1)) (L - 1) 1
  have := z.pos
  split
  · next k hk =>
      rw [hk] at f
      obtain ⟨a, b, c, d⟩ := f
      refine ⟨s + k, ⟨by omega, by rw [← r k (by omega)]; exact c, fun u x y => ?_⟩, by omega, ?_⟩
      · have := d (u - s) (by omega) (by omega)
        rw [r _ (by omega)] at this
        rwa [show s + (u - s) = u by omega] at this
      · split <;> simp
  · next hk =>
      rw [hk] at f
      refine ⟨s + L, ⟨by omega, by rw [one_periodic, h], fun u x y => ?_⟩, by omega, ?_⟩
      · have := f (u - s) (by omega) (by omega)
        rw [r _ (by omega)] at this
        rwa [show s + (u - s) = u by omega] at this
      · rw [ite_eq_right (by omega)]; simp

/-- When vertex `v` receives block `b`. -/
def IsTime (L B v b s : Nat) : Prop :=
  if one L v b = true ∨ b + 1 = B then IsLast L v (b + L) s else s = b + L

theorem isTime_unique {s' : Nat} (h : IsTime L B v b s) (h' : IsTime L B v b s') : s = s' := by
  unfold IsTime at h h'
  split at h <;> rename_i c
  · rw [ite_eq_left c] at h'; exact h.unique h'
  · rw [ite_eq_right c] at h'; omega

theorem exists_time (hv : v < 2 ^ L) (h0 : v ≠ 0) (b : Nat) : ∃ s, IsTime L B v b s := by
  unfold IsTime
  split
  · exact exists_last hv h0 (by omega)
  · exact ⟨_, rfl⟩

theorem isTime_lt (hb : b < B) (h : IsTime L B v b s) : s < B + L - 1 := by
  unfold IsTime at h
  split at h
  · have := h.1; omega
  · omega

theorem vertexBlock_iff (z : Size n L) (hB : 0 < B) (hv : v < 2 ^ L) (h0 : v ≠ 0) :
    vertexBlock n L B v s = some b ↔ b < B ∧ IsTime L B v b s := by
  have hL := z.pos
  constructor
  · intro h
    have hs : s < B + L - 1 := by
      apply Classical.byContradiction; intro hs
      rw [vertexBlock_none z hB (.inr (by omega))] at h; cases h
    by_cases o : one L v s = true
    · obtain ⟨t, ⟨n1, n2, n3⟩, t1, e⟩ := vertexBlock_one z hB hv h0 hs o
      rw [e] at h
      split at h
      · cases h
      · have h := Option.some.inj h
        refine ⟨by omega, ?_⟩
        unfold IsTime
        by_cases c : t - L < B - 1
        · have : b + L = t := by omega
          rw [ite_eq_left (.inl (by rw [← one_periodic, this, n2])), this]
          exact ⟨n1, o, n3⟩
        · rw [ite_eq_left (.inr (by omega))]
          exact ⟨by omega, o, fun u x y => n3 u x (by omega)⟩
    · have o : one L v s = false := by simpa using o
      rw [vertexBlock_clear z hB hv h0 hs o] at h
      split at h
      · cases h
      · have h := Option.some.inj h
        refine ⟨by omega, ?_⟩
        have : s = b + L := by omega
        unfold IsTime
        rw [ite_eq_right, this]
        rw [← one_periodic, ← this, o]
        simp; omega
  · rintro ⟨hb, h⟩
    have hs := isTime_lt hb h
    unfold IsTime at h
    split at h
    · next c =>
        obtain ⟨l1, l2, l3⟩ := h
        obtain ⟨t, ⟨n1, n2, n3⟩, t1, e⟩ := vertexBlock_one z hB hv h0 hs l2
        have : b + L ≤ t := by
          apply Classical.byContradiction; intro x
          have := l3 t n1 (by omega); simp [n2] at this
        rw [e, ite_eq_right (by omega)]
        rcases c with c | c
        · have : t = b + L := by
            apply Classical.byContradiction; intro x
            have := n3 (b + L) l1 (by omega)
            rw [one_periodic, c] at this; cases this
          congr 1; omega
        · congr 1; omega
    · next c =>
        have o : one L v s = false := by
          rw [h, one_periodic]
          simp only [not_or] at c
          simpa using c.1
        rw [vertexBlock_clear z hB hv h0 hs o, ite_eq_right (by omega)]
        congr 1; omega

/-- **A vertex has every block before it sends it.** Its own step comes before, and the
vertex has no one in between, so the block is with the member that sends. -/
theorem vertex_causal (z : Size n L) (hB : 0 < B) (hv : v < 2 ^ L) (h0 : v ≠ 0)
    (h : vertexBlock n L B (neighbor L v s) s = some b) :
    ∃ x, IsTime L B v b x ∧ IsLast L v s x := by
  have hL := z.pos
  have hw : neighbor L v s < 2 ^ L := neighbor_lt hL hv
  have w0 : neighbor L v s ≠ 0 := by
    intro e; rw [vertexBlock_none z hB (.inl e)] at h; cases h
  obtain ⟨hb, ht⟩ := (vertexBlock_iff z hB hw w0).1 h
  have hs := isTime_lt hb ht
  have self : one L (neighbor L v s) s = !one L v s := one_neighbor_self
  by_cases o : one L v s = true
  · -- the receiver has a zero in this dimension: the sender passes on what it had a round ago
    rw [o] at self
    have hs' : s = b + L := by
      unfold IsTime at ht
      split at ht
      · have := ht.2.1; simp [self] at this
      · exact ht
    obtain ⟨x, hx⟩ := exists_last (t := s) hv h0 (by omega)
    refine ⟨x, ?_, hx⟩
    unfold IsTime
    rw [ite_eq_left (.inl (by rw [← one_periodic, ← hs', o])), ← hs']
    exact hx
  · have o : one L v s = false := by simpa using o
    rw [o] at self
    obtain ⟨t, ⟨n1, n2, n3⟩, t1, e⟩ := vertexBlock_one z hB hw w0 hs self
    rw [e] at h
    split at h
    · cases h
    · next tL =>
      have h := Option.some.inj h
      have near : ∀ u, s < u → u < t → one L v u = false := by
        intro u x y
        rw [← one_neighbor_other (v := v) (mod_ne x (by omega)), n3 u x y]
      obtain ⟨u, u1, u2, u3⟩ := exists_one hv h0 (s + 1)
      have u4 : u ≠ s + L := by intro x; rw [x, one_periodic, o] at u3; cases u3
      have tu : t ≤ u := by
        apply Classical.byContradiction; intro x
        have := near u (by omega) (by omega); simp [u3] at this
      have vt : one L v t = true := by
        rw [← one_neighbor_other (v := v) (mod_ne n1 (by omega)), n2]
      obtain ⟨x, x1, x2, x3⟩ := exists_last (t := b + L) hv h0 (by omega)
      have xs : x < s := by
        apply Classical.byContradiction; intro y
        by_cases e : x = s
        · rw [e, o] at x2; cases x2
        · have := near x (by omega) (by omega); simp [x2] at this
      refine ⟨x, ?_, xs, x2, fun u a c => ?_⟩
      · unfold IsTime
        rw [ite_eq_left]
        · exact ⟨x1, x2, x3⟩
        · by_cases c : t - L < B - 1
          · left; rw [← one_periodic, show b + L = t by omega, vt]
          · right; omega
      · exact x3 u a (by omega)
end

section
variable {n L B v s t u b x j : Nat}

/-! ### Which member of a vertex receives -/

theorem bitsBelow_top (hv : v < 2 ^ L) {i : Nat} (hi : L ≤ i) : bitsBelow v i = bitsBelow v L := by
  induction i with
  | zero => congr 1; omega
  | succ i ih =>
      by_cases e : L = i + 1
      · rw [e]
      · have : v.testBit i = false :=
          Nat.testBit_lt_two_pow (Nat.lt_of_lt_of_le hv (Nat.pow_le_pow_right (by omega) (by omega)))
        simp [bitsBelow, this, ih (by omega)]

theorem flips_zero : totalFlips L v 0 = 0 := by simp [totalFlips, bitsBelow]

theorem flips_succ (z : Size n L) (hv : v < 2 ^ L) :
    totalFlips L v (s + 1) = totalFlips L v s + (if one L v s = true then 1 else 0) := by
  have hL := z.pos
  have hr := Nat.mod_lt s hL
  have e := Nat.div_add_mod s L
  unfold totalFlips one
  rw [bitsBelow_top hv z.le]
  by_cases c : s % L + 1 < L
  · have h1 : (s + 1) / L = s / L := by
      rw [Nat.div_eq_iff hL]; rw [Nat.mul_comm] at e; omega
    have h2 : (s + 1) % L = s % L + 1 := by
      rw [← Nat.mod_add_mod]; exact Nat.mod_eq_of_lt c
    rw [h1, h2]; simp only [bitsBelow]; omega
  · have h1 : (s + 1) / L = s / L + 1 := by
      rw [Nat.div_eq_iff hL]
      have : (s / L + 1) * L = L * (s / L) + L := by rw [Nat.add_mul, Nat.mul_comm]; omega
      omega
    have h2 : (s + 1) % L = 0 := by
      rw [← Nat.mod_add_mod, show s % L + 1 = L by omega]; exact Nat.mod_self L
    have h3 : bitsBelow v L = bitsBelow v (s % L) + (if v.testBit (s % L) = true then 1 else 0) := by
      rw [show L = s % L + 1 by omega]
      simp only [bitsBelow]
      rw [show s % (s % L + 1) = s % L by rw [show s % L + 1 = L by omega]]
    rw [h1, h2, Nat.add_mul, Nat.one_mul, h3]; simp only [bitsBelow]; omega

theorem flips_mono (z : Size n L) (hv : v < 2 ^ L) (h : s ≤ t) : totalFlips L v s ≤ totalFlips L v t := by
  induction h with
  | refl => exact Nat.le_refl _
  | step _ ih => rw [flips_succ z hv]; omega

theorem flips_same (z : Size n L) (hv : v < 2 ^ L) (h : s ≤ t) (hn : ∀ u, s ≤ u → u < t → one L v u = false) :
    totalFlips L v t = totalFlips L v s := by
  induction h with
  | refl => rfl
  | @step m hm ih =>
      rw [flips_succ z hv, hn m hm (Nat.lt_succ_self m)]
      simpa using ih fun u a b => hn u a (Nat.lt_succ_of_lt b)

/-- From just after a one up to and including the next. -/
theorem flips_after (z : Size n L) (hv : v < 2 ^ L) (h : x < t) (h1 : one L v x = true)
    (hn : ∀ u, x < u → u < t → one L v u = false) : totalFlips L v t = totalFlips L v x + 1 := by
  rw [flips_same z hv (s := x + 1) h fun u a b => hn u a b, flips_succ z hv, ite_eq_left h1]

/-- A block that one member of `v` received in step `x` reaches the other in step `s`:
at once if the roles stay the same, and otherwise when they have changed twice. -/
def IsForward (L v x s : Nat) : Prop :=
  (one L v x = false ∧ s = x + 1) ∨
  (one L v x = true ∧ one L v (s - 1) = true ∧ x < s - 1 ∧ ∀ u, x < u → u < s - 1 → one L v u = false)

theorem IsForward.unique {t : Nat} (h : IsForward L v x s) (h' : IsForward L v x t) : s = t := by
  rcases h with ⟨a, b⟩ | ⟨a, b, c, d⟩ <;> rcases h' with ⟨a', b'⟩ | ⟨a', b', c', d'⟩
  · omega
  · simp [a] at a'
  · simp [a] at a'
  · apply Classical.byContradiction; intro e
    by_cases l : s < t
    · have := d' (s - 1) (by omega) (by omega); simp [b] at this
    · have := d (t - 1) (by omega) (by omega); simp [b'] at this

theorem forward_flips (z : Size n L) (hv : v < 2 ^ L) (h : IsForward L v x s) :
    totalFlips L v s % 2 = totalFlips L v x % 2 := by
  rcases h with ⟨a, b⟩ | ⟨a, b, c, d⟩
  · rw [b, flips_succ z hv, a]; simp
  · have h1 := flips_after z hv c a d
    have h2 := flips_succ (s := s - 1) z hv
    rw [ite_eq_left b, show s - 1 + 1 = s by omega] at h2
    omega

theorem intravertexBlock_iff (z : Size n L) (hB : 0 < B) (hv : v < 2 ^ L) (hs : ¬ single n L v) :
    intravertexBlock n L B v s = some b ↔ ∃ x, IsForward L v x s ∧ vertexBlock n L B v x = some b := by
  have v0 : v ≠ 0 := fun e => hs (.inr e)
  have hL := z.pos
  have def_ : intravertexBlock n L B v s =
      if totalFlips L v s = 0 then none
      else if totalFlips L v s ≠ totalFlips L v (s - 1) then
        if totalFlips L v s ≤ 1 then none
        else vertexBlock n L B v (backTo (fun u => totalFlips L v u = totalFlips L v s - 2) (s - 1))
      else vertexBlock n L B v (s - 1) := by
    unfold intravertexBlock; rw [ite_eq_right hs]; rfl
  rw [def_]
  by_cases s0 : s = 0
  · subst s0; rw [flips_zero]; simp [IsForward]
  have step := flips_succ (s := s - 1) z hv
  rw [show s - 1 + 1 = s by omega] at step
  constructor
  · intro h
    split at h
    · cases h
    split at h
    · next c =>
        split at h
        · cases h
        have o : one L v (s - 1) = true := by
          apply Classical.byContradiction; intro o; rw [ite_eq_right o] at step; omega
        rw [ite_eq_left o] at step
        have ex : ∃ x, x < s - 1 ∧ one L v x = true := by
          apply Classical.byContradiction; intro no
          have := flips_same z hv (s := 0) (t := s - 1) (by omega) fun u _ hu => by
            apply Classical.byContradiction; intro y; exact no ⟨u, hu, by simpa using y⟩
          rw [flips_zero] at this; omega
        obtain ⟨x, x1, x2, x3⟩ := last_below _ _ ex
        have fx := flips_after z hv x1 x2 x3
        have : backTo (fun u => decide (totalFlips L v u = totalFlips L v s - 2)) (s - 1) = x := by
          apply backTo_unique
          · simp; omega
          · omega
          · intro u a b
            have := flips_after z hv a x2 fun w p q => x3 w p (by omega)
            simp; omega
        rw [this] at h
        exact ⟨x, .inr ⟨x2, o, x1, x3⟩, h⟩
    · next c =>
        refine ⟨s - 1, .inl ⟨?_, by omega⟩, h⟩
        apply Classical.byContradiction; intro o
        rw [ite_eq_left (by simpa using o)] at step; omega
  · rintro ⟨x, h, hx⟩
    rcases h with ⟨a, e⟩ | ⟨a, o, x1, x3⟩
    · subst e
      have big : L ≤ x := by
        have hx' : x < B + L - 1 := by
          apply Classical.byContradiction; intro q
          rw [vertexBlock_none z hB (.inr (by omega))] at hx; cases hx
        rw [vertexBlock_clear z hB hv v0 hx' a] at hx
        apply Classical.byContradiction; intro q
        rw [ite_eq_left (by omega)] at hx; cases hx
      obtain ⟨y, _, y2, y3⟩ := exists_one hv v0 0
      have := flips_mono z hv (s := y + 1) (t := x + 1) (by omega)
      rw [flips_succ (s := y) z hv, ite_eq_left y3] at this
      simp only [Nat.add_sub_cancel] at step ⊢
      rw [a] at step
      simp at step
      rw [ite_eq_right (by omega), ite_eq_right (by omega)]
      exact hx
    · rw [ite_eq_left o] at step
      have fx := flips_after z hv x1 a x3
      have : backTo (fun u => decide (totalFlips L v u = totalFlips L v s - 2)) (s - 1) = x := by
        apply backTo_unique
        · simp; omega
        · omega
        · intro u p q
          have := flips_after z hv p a fun w p q => x3 w p (by omega)
          simp; omega
      rw [ite_eq_right (by omega), ite_eq_left (by omega), ite_eq_right (by omega), this]
      exact hx

/-! ### What each member receives -/

theorem receiver_single (h : single n L v) : intervertexReceiver n L v s = v := by
  unfold intervertexReceiver; rw [ite_eq_left h]

theorem receiver_double (h : ¬ single n L v) :
    intervertexReceiver n L v s = if totalFlips L v s % 2 = 1 then v + 2 ^ L - 1 else v := by
  unfold intervertexReceiver; rw [ite_eq_right h]

theorem receiver_same (h : ¬ single n L v) (e : totalFlips L v s % 2 = totalFlips L v t % 2) :
    intervertexReceiver n L v s = intervertexReceiver n L v t := by
  rw [receiver_double h, receiver_double h, e]

/-- When member `j` receives block `b`: when its vertex does, if it is the receiver then,
and otherwise when the other member forwards it, at the latest in the final step. -/
def Receives (n L B j s b : Nat) : Prop :=
  b < B ∧ ∃ x, IsTime L B (vertexOf L j) b x ∧
    ((intervertexReceiver n L (vertexOf L j) x = j ∧ s = x) ∨
     (intervertexReceiver n L (vertexOf L j) x ≠ j ∧
       ((IsForward L (vertexOf L j) x s ∧ s < B + L) ∨ (s = B + L - 1 ∧ IsLast L (vertexOf L j) (B + L - 1) x))))

theorem receives_unique (z : Size n L) (h : Receives n L B j s b) (h' : Receives n L B j t b) : s = t := by
  obtain ⟨hb, x, hx, h⟩ := h
  obtain ⟨_, y, hy, h'⟩ := h'
  obtain rfl := isTime_unique hx hy
  have clash : ∀ {s}, IsForward L (vertexOf L j) x s → s < B + L → IsLast L (vertexOf L j) (B + L - 1) x → False := by
    intro s f l g
    have := z.pos
    rcases f with ⟨a, _⟩ | ⟨_, a, c, _⟩
    · have := g.2.1; simp [a] at this
    · have := g.2.2 (s - 1) c (by omega); simp [a] at this
  rcases h with ⟨r, e⟩ | ⟨r, h⟩ <;> rcases h' with ⟨r', e'⟩ | ⟨r', h'⟩
  · omega
  · exact absurd r r'
  · exact absurd r' r
  · rcases h with ⟨f, l⟩ | ⟨e, g⟩ <;> rcases h' with ⟨f', l'⟩ | ⟨e', g'⟩
    · exact f.unique f'
    · exact (clash f l g').elim
    · exact (clash f' l' g).elim
    · omega

/-- Facts about a member other than the root. -/
structure Member (n L j v : Nat) : Prop where
  vertex : vertexOf L j = v
  lt     : v < 2 ^ L
  pos    : v ≠ 0
  cases  : j = v ∨ (¬ single n L v ∧ j = v + 2 ^ L - 1)

theorem member (z : Size n L) (h0 : 0 < j) (hj : j < n) : Member n L j (vertexOf L j) := by
  have := z.low; have := z.high
  have : 0 < 2 ^ L := Nat.two_pow_pos L
  unfold vertexOf
  split
  · next h => exact ⟨by simp [vertexOf, h], h, by omega, .inl rfl⟩
  · next h => exact ⟨by simp [vertexOf, h], by omega, by omega, .inr ⟨by unfold single; omega, by omega⟩⟩

theorem receives_exists (z : Size n L) (h0 : 0 < j) (hj : j < n) (hb : b < B) : ∃ s, Receives n L B j s b := by
  have m := member z h0 hj
  have hL := z.pos
  obtain ⟨x, hx⟩ := exists_time m.lt m.pos b
  have xE := isTime_lt hb hx
  by_cases r : intervertexReceiver n L (vertexOf L j) x = j
  · exact ⟨x, hb, x, hx, .inl ⟨r, rfl⟩⟩
  by_cases o : one L (vertexOf L j) x = true
  · by_cases more : ∃ u, x < u ∧ u < B + L - 1 ∧ one L (vertexOf L j) u = true
    · -- the first such step
      have first : ∀ k, (∃ u, x < u ∧ u < x + k ∧ one L (vertexOf L j) u = true) →
          ∃ u, x < u ∧ u < x + k ∧ one L (vertexOf L j) u = true ∧ ∀ w, x < w → w < u → one L (vertexOf L j) w = false := by
        intro k
        induction k with
        | zero => rintro ⟨u, a, c, _⟩; omega
        | succ k ih =>
            intro h
            by_cases e : ∃ u, x < u ∧ u < x + k ∧ one L (vertexOf L j) u = true
            · obtain ⟨u, a, c, d, f⟩ := ih e
              exact ⟨u, a, by omega, d, f⟩
            · obtain ⟨u, a, c, d⟩ := h
              refine ⟨u, a, c, d, fun w p q => ?_⟩
              apply Classical.byContradiction; intro y
              exact e ⟨w, p, by omega, by simpa using y⟩
      obtain ⟨u, a, c, d⟩ := more
      obtain ⟨u, a, c, d, f⟩ := first (B + L - 1 - x) ⟨u, a, by omega, d⟩
      exact ⟨u + 1, hb, x, hx, .inr ⟨r, .inl ⟨.inr ⟨o, by simpa using d, by omega, by simpa using f⟩, by omega⟩⟩⟩
    · refine ⟨B + L - 1, hb, x, hx, .inr ⟨r, .inr ⟨rfl, xE, o, fun u a c => ?_⟩⟩⟩
      apply Classical.byContradiction; intro y
      exact more ⟨u, a, c, by simpa using y⟩
  · exact ⟨x + 1, hb, x, hx, .inr ⟨r, .inl ⟨.inl ⟨by simpa using o, rfl⟩, by omega⟩⟩⟩

def memberBlock (n L B j s : Nat) : Option Nat := (incoming n L B j s).map (·.block)

theorem memberBlock_single (z : Size n L) (hB : 0 < B) (h0 : 0 < j) (hj : j < n) (hs : single n L (vertexOf L j)) :
    memberBlock n L B j s = vertexBlock n L B (vertexOf L j) s := by
  have m := member z h0 hj
  have hL := z.pos; have := z.low
  have jv : j = vertexOf L j := by rcases m.cases with h | h; exact h; exact absurd hs h.1
  have alone : ¬ (j ≠ 0 ∧ vertexOf L j + 2 ^ L - 1 < n) := by
    unfold single at hs; omega
  unfold memberBlock incoming
  simp only [receiver_single hs]
  by_cases l : s < B + L - 1
  · have : ¬ s ≥ totalSteps n L B := by unfold totalSteps; split <;> omega
    have q : ¬ (s = totalSteps n L B - 1 ∧ n > 2 ^ L) := by unfold totalSteps; split <;> omega
    rw [ite_eq_right this, ite_eq_right (fun h => q ⟨h.1, h.2.2⟩), ite_eq_right (fun h => h jv), ite_eq_right q, Option.map_map]
    rfl
  · rw [vertexBlock_none z hB (.inr (by omega))]
    split
    · rfl
    · next h1 =>
        have q : s = totalSteps n L B - 1 ∧ n > 2 ^ L := by revert h1; unfold totalSteps; split <;> intro h1 <;> omega
        by_cases one : B = 1
        · rw [ite_eq_left ⟨q.1, one, q.2⟩, ite_eq_left (.inl alone)]; rfl
        · rw [ite_eq_right (fun h => one h.2.1), ite_eq_right (fun h => h jv), ite_eq_left q]; rfl

theorem two_le (z : Size n L) : 2 ≤ 2 ^ L := by
  simpa using Nat.pow_le_pow_right (n := 2) (by omega) z.pos

theorem twin_facts (z : Size n L) (h0 : 0 < j) (hj : j < n) (hs : ¬ single n L (vertexOf L j)) :
    twinOf L j ≠ j ∧ vertexOf L (twinOf L j) = vertexOf L j ∧ twinOf L (twinOf L j) = j ∧
      0 < twinOf L j ∧ twinOf L j < n := by
  have := two_le z; have := z.high; have := z.low
  by_cases q : j < 2 ^ L
  · have e : vertexOf L j = j := by simp [vertexOf, q]
    have e' : twinOf L j = j + 2 ^ L - 1 := by simp [twinOf, q]
    rw [e] at hs ⊢; unfold single at hs
    have q' : ¬ j + 2 ^ L - 1 < 2 ^ L := by omega
    rw [e']; simp only [vertexOf, twinOf, q', ite_false]; omega
  · have e : vertexOf L j = j + 1 - 2 ^ L := by simp [vertexOf, q]
    have e' : twinOf L j = j + 1 - 2 ^ L := by simp [twinOf, q]
    have q' : j + 1 - 2 ^ L < 2 ^ L := by omega
    rw [e, e']; simp only [vertexOf, twinOf, q', ite_true, true_and]; omega

theorem group_facts (z : Size n L) (h0 : 0 < j) (hj : j < n) (hs : ¬ single n L (vertexOf L j)) :
    n > 2 ^ L ∧ totalSteps n L B = B + L ∧ j ≠ 0 ∧ vertexOf L j ≠ 0 ∧ vertexOf L j + 2 ^ L - 1 < n := by
  have m := member z h0 hj
  have := m.pos
  have hn : n > 2 ^ L := by unfold single at hs; omega
  refine ⟨hn, ?_, by omega, m.pos, by unfold single at hs; omega⟩
  unfold totalSteps; rw [ite_eq_right (by omega)]

theorem outgoing_last (z : Size n L) (h0 : 0 < j) (hj : j < n) (hs : ¬ single n L (vertexOf L j)) (hB : B ≠ 1)
    (hB0 : 0 < B) (r : j ≠ intervertexReceiver n L (vertexOf L j) (B + L - 1)) :
    outgoing n L B j (B + L - 1) =
      (vertexBlock n L B (vertexOf L j)
        (backTo (fun u => intervertexReceiver n L (vertexOf L j) u ≠ twinOf L j) (B + L - 1 - 1))).map fun b => ⟨twinOf L j, b⟩ := by
  obtain ⟨hn, T, _, _, _⟩ := group_facts (B := B) z h0 hj hs
  have hL := z.pos
  unfold outgoing
  simp only [T]
  rw [ite_eq_right (by omega), ite_eq_right (fun h => hB h.2.1), ite_eq_right (fun h => r h.1), ite_eq_left (by simpa using hn), ite_eq_right hs]
  simp only [vertexBlock, Option.map_map]; rfl

theorem memberBlock_double (z : Size n L) (h0 : 0 < j) (hj : j < n) (hs : ¬ single n L (vertexOf L j)) (hB : 0 < B) :
    memberBlock n L B j s =
      if s ≥ B + L then none
      else if s = B + L - 1 ∧ B = 1 then (if j = intervertexReceiver n L (vertexOf L j) s then some 0 else none)
      else if j ≠ intervertexReceiver n L (vertexOf L j) s then intravertexBlock n L B (vertexOf L j) s
      else if s = B + L - 1 then
        vertexBlock n L B (vertexOf L j) (backTo (fun u => intervertexReceiver n L (vertexOf L j) u ≠ j) (s - 1))
      else vertexBlock n L B (vertexOf L j) s := by
  obtain ⟨hn, T, j0, v0, two⟩ := group_facts (B := B) z h0 hj hs
  obtain ⟨t1, t2, t3, t4, t5⟩ := twin_facts z h0 hj hs
  have hL := z.pos
  unfold memberBlock incoming
  simp only [T]
  by_cases a : s ≥ B + L
  · rw [ite_eq_left a, ite_eq_left a]; rfl
  rw [ite_eq_right a, ite_eq_right a]
  by_cases c : s = B + L - 1 ∧ B = 1
  · rw [ite_eq_left ⟨c.1, c.2, hn⟩, ite_eq_left c]
    by_cases r : j = intervertexReceiver n L (vertexOf L j) s
    · rw [ite_eq_right (by rintro (h | h); exact h ⟨j0, two⟩; exact h r), ite_eq_left r]; rfl
    · rw [ite_eq_left (.inr r), ite_eq_right r]; rfl
  rw [ite_eq_right (fun h => c ⟨h.1, h.2.1⟩), ite_eq_right c]
  by_cases r : j = intervertexReceiver n L (vertexOf L j) s
  · have r' : ¬ j ≠ intervertexReceiver n L (vertexOf L j) s := fun h => h r
    rw [ite_eq_right r', ite_eq_right r']
    by_cases e : s = B + L - 1
    · subst e
      rw [ite_eq_left (show B + L - 1 = B + L - 1 ∧ n > 2 ^ L from ⟨rfl, hn⟩), ite_eq_left (show B + L - 1 = B + L - 1 from rfl), ite_eq_right hs,
        outgoing_last z t4 t5 (by rw [t2]; exact hs) (fun h => c ⟨rfl, h⟩) hB (by rw [t2, ← r]; exact t1), t2, t3]
      simp [Option.map_map, Function.comp_def]
    · rw [ite_eq_right (show ¬ (s = B + L - 1 ∧ n > 2 ^ L) from fun h => e h.1), ite_eq_right e]
      simp [vertexBlock, Option.map_map, Function.comp_def]
  · have r' : j ≠ intervertexReceiver n L (vertexOf L j) s := r
    rw [ite_eq_left r', ite_eq_left r']
    simp [Option.map_map, Function.comp_def]

theorem receiver_or (h : ¬ single n L v) :
    intervertexReceiver n L v s = v ∨ intervertexReceiver n L v s = v + 2 ^ L - 1 := by
  rw [receiver_double h]; split
  · exact .inr rfl
  · exact .inl rfl

/-- After an odd number of role changes the other member receives. -/
theorem receiver_flip (z : Size n L) (h : ¬ single n L v) (m : j = v ∨ j = v + 2 ^ L - 1)
    (e : totalFlips L v s = totalFlips L v t + 1) :
    intervertexReceiver n L v s = j ↔ intervertexReceiver n L v t ≠ j := by
  have := two_le z
  have v0 : v ≠ 0 := fun x => h (.inr x)
  rw [receiver_double h, receiver_double h]
  rcases m with m | m <;> split <;> split <;> omega

/-- **Member `j` receives block `b` in the one step that `Receives` says.** -/
theorem memberBlock_iff (z : Size n L) (hB : 0 < B) (h0 : 0 < j) (hj : j < n) :
    memberBlock n L B j s = some b ↔ Receives n L B j s b := by
  have m := member z h0 hj
  have hL := z.pos
  by_cases hs : single n L (vertexOf L j)
  · have jv : j = vertexOf L j := by rcases m.cases with h | h; exact h; exact absurd hs h.1
    rw [memberBlock_single z hB h0 hj hs, vertexBlock_iff z hB m.lt m.pos]
    unfold Receives
    have : ∀ x, intervertexReceiver n L (vertexOf L j) x = j := fun x => (receiver_single hs).trans jv.symm
    simp [this]
  have two : j = vertexOf L j ∨ j = vertexOf L j + 2 ^ L - 1 := by
    rcases m.cases with h | h
    · exact .inl h
    · exact .inr h.2
  have time := fun x (b : Nat) => vertexBlock_iff (s := x) (b := b) z hB m.lt m.pos
  rw [memberBlock_double z h0 hj hs hB]
  unfold Receives
  generalize vertexOf L j = v at *
  -- the last one before the final step, after which nothing is forwarded in time
  obtain ⟨y, hy⟩ := exists_last (t := B + L - 1) m.lt m.pos (by omega)
  have fy := flips_after z m.lt hy.1 hy.2.1 hy.2.2
  have swap := receiver_flip z hs two fy
  have keep : ∀ {x s}, IsForward L v x s → (intervertexReceiver n L v x = j ↔ intervertexReceiver n L v s = j) := by
    intro x s h; rw [receiver_same hs (forward_flips z m.lt h)]
  split
  · constructor
    · intro h; cases h
    · rintro ⟨hb, x, hx, h⟩
      have := isTime_lt hb hx
      rcases h with h | ⟨_, h | h⟩ <;> omega
  split
  · next a c =>
      obtain ⟨c1, c2⟩ := c
      subst c1
      constructor
      · intro h
        split at h
        · next r =>
            have := Option.some.inj h
            refine ⟨by omega, y, ?_, .inr ⟨swap.1 r.symm, .inr ⟨rfl, hy⟩⟩⟩
            unfold IsTime
            rw [ite_eq_left (.inr (by omega)), show b + L = B + L - 1 by omega]; exact hy
        · cases h
      · rintro ⟨hb, x, hx, h⟩
        have xy : x = y := by
          unfold IsTime at hx
          rw [ite_eq_left (.inr (by omega)), show b + L = B + L - 1 by omega] at hx
          exact hx.unique hy
        subst xy
        have := hy.1
        rcases h with h | ⟨r, h | h⟩
        · omega
        · rcases h.1 with ⟨o, _⟩ | ⟨_, o, l, _⟩
          · have := hy.2.1; simp [o] at this
          · have := hy.2.2 _ l (by omega); simp [o] at this
        · rw [ite_eq_left (swap.2 r).symm]; congr 1; omega
  split
  · next a c r =>
      have r : intervertexReceiver n L v s ≠ j := fun h => r h.symm
      rw [intravertexBlock_iff z hB m.lt hs]
      constructor
      · rintro ⟨x, f, h⟩
        obtain ⟨hb, hx⟩ := (time x b).1 h
        exact ⟨hb, x, hx, .inr ⟨fun h => r ((keep f).1 h), .inl ⟨f, by omega⟩⟩⟩
      · rintro ⟨hb, x, hx, h⟩
        rcases h with ⟨h, e⟩ | ⟨h, ⟨f, _⟩ | ⟨e, f⟩⟩
        · exact absurd (e ▸ h) r
        · exact ⟨x, f, (time x b).2 ⟨hb, hx⟩⟩
        · obtain rfl := f.unique hy
          exact absurd (swap.2 h) (e ▸ r)
  next a c r =>
  have r : intervertexReceiver n L v s = j := by
    apply Classical.byContradiction; intro h; exact r fun x => h x.symm
  split
  · next e =>
      subst e
      have : backTo (fun u => decide (intervertexReceiver n L v u ≠ j)) (B + L - 1 - 1) = y := by
        apply backTo_unique
        · simpa using swap.1 r
        · have := hy.1; omega
        · intro u p q
          have f := flips_after z m.lt p hy.2.1 fun w i k => hy.2.2 w i (by omega)
          simpa using (receiver_flip z hs two f).2 (swap.1 r)
      rw [this, time]
      constructor
      · rintro ⟨hb, hx⟩
        exact ⟨hb, y, hx, .inr ⟨swap.1 r, .inr ⟨rfl, hy⟩⟩⟩
      · rintro ⟨hb, x, hx, h⟩
        have := isTime_lt hb hx
        rcases h with h | ⟨h, ⟨f, _⟩ | ⟨_, f⟩⟩
        · omega
        · exact absurd ((keep f).2 r) h
        · obtain rfl := f.unique hy
          exact ⟨hb, hx⟩
  · next e =>
      rw [time]
      constructor
      · rintro ⟨hb, hx⟩; exact ⟨hb, s, hx, .inl ⟨r, rfl⟩⟩
      · rintro ⟨hb, x, hx, h⟩
        rcases h with ⟨_, h⟩ | ⟨h, ⟨f, _⟩ | ⟨h, _⟩⟩
        · exact ⟨hb, h ▸ hx⟩
        · exact absurd ((keep f).2 r) h
        · exact absurd h e
end

section
variable {n L B v w s t u b x i j : Nat}

/-! ### Sends and receives agree -/

theorem receiver_facts (z : Size n L) (hv : v < 2 ^ L) :
    intervertexReceiver n L v s < n ∧ vertexOf L (intervertexReceiver n L v s) = v := by
  have := z.low; have := two_le z
  by_cases h : single n L v
  · rw [receiver_single h]; exact ⟨by omega, by simp [vertexOf, hv]⟩
  · rcases receiver_or (s := s) h with e | e <;> rw [e] <;> unfold single at h
    · exact ⟨by omega, by simp [vertexOf, hv]⟩
    · refine ⟨by omega, ?_⟩
      unfold vertexOf; rw [ite_eq_right (by omega)]; omega

/-- In each step the member that does not receive for the vertex sends for it. -/
theorem partner_facts (z : Size n L) (hv : v < 2 ^ L) :
    partner n L (intervertexReceiver n L v s) < n ∧ vertexOf L (partner n L (intervertexReceiver n L v s)) = v ∧
    ∀ i, i < n → vertexOf L i = v →
      (i = partner n L (intervertexReceiver n L v s) ↔ (single n L v ∨ i ≠ intervertexReceiver n L v s)) := by
  have := z.low; have := two_le z; have := z.high
  by_cases h : single n L v
  · have e : partner n L (intervertexReceiver n L v s) = v := by
      rw [receiver_single h]; unfold partner; unfold single at h
      split
      · omega
      · rw [ite_eq_right (by omega), ite_eq_right (by omega)]
    rw [e]
    refine ⟨by omega, by simp [vertexOf, hv], fun i hi ei => ?_⟩
    simp only [h, true_or, iff_true]
    unfold vertexOf at ei; unfold single at h
    split at ei <;> omega
  · have h' := h
    unfold single at h
    rcases receiver_or (s := s) h' with e | e <;> rw [e]
    · have p : partner n L v = v + 2 ^ L - 1 := by
        unfold partner; rw [ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_left (by omega)]
      rw [p]
      refine ⟨by omega, by unfold vertexOf; rw [ite_eq_right (by omega)]; omega, fun i hi ei => ?_⟩
      simp only [h', false_or]
      unfold vertexOf at ei; split at ei <;> omega
    · have p : partner n L (v + 2 ^ L - 1) = v := by
        unfold partner; rw [ite_eq_right (by omega), ite_eq_left (by omega)]; omega
      rw [p]
      refine ⟨by omega, by simp [vertexOf, hv], fun i hi ei => ?_⟩
      simp only [h', false_or]
      unfold vertexOf at ei; split at ei <;> omega

theorem vertexOf_lt (z : Size n L) (hi : i < n) : vertexOf L i < 2 ^ L := by
  have := z.high; have := z.low; unfold vertexOf; split <;> omega

theorem vertexOf_pos (z : Size n L) (hi : 0 < i) : vertexOf L i ≠ 0 := by
  have := two_le z; unfold vertexOf; split <;> omega

theorem vertexOf_zero : vertexOf L 0 = 0 := by simp [vertexOf, Nat.two_pow_pos]

theorem neighbor_final : neighbor L v L = v ^^^ 1 := by simp [neighbor, Nat.mod_self]

/-- The final step with a single block: across dimension 0, to vertices with two members. -/
theorem outgoing_only (z : Size n L) (hn : n > 2 ^ L) (hi : i < n) :
    outgoing n L 1 i L = some ⟨j, b⟩ ↔
      ¬ single n L (neighbor L (vertexOf L i) L) ∧ i = partner n L (intervertexReceiver n L (vertexOf L i) L) ∧
        j = intervertexReceiver n L (neighbor L (vertexOf L i) L) L ∧ b = 0 := by
  have hL := z.pos; have := two_le z; have high := z.high
  have T : totalSteps n L 1 = 1 + L := by unfold totalSteps; rw [ite_eq_right (by omega)]
  have hv := vertexOf_lt z hi
  have hw : neighbor L (vertexOf L i) L < 2 ^ L := neighbor_lt hL hv
  have p := (partner_facts (s := L) z hv).2.2 i hi rfl
  have r := receiver_facts (s := L) z hw
  unfold outgoing
  simp only [T]
  rw [ite_eq_right (by omega), ite_eq_left ⟨by omega, trivial, hn⟩, p, ← neighbor_final (L := L) (v := vertexOf L i)]
  have ti : (i ≠ 0 ∧ vertexOf L i + 2 ^ L - 1 < n) ↔ ¬ single n L (vertexOf L i) := by
    unfold single
    by_cases e : i = 0
    · subst e; rw [vertexOf_zero]; omega
    · have := vertexOf_pos z (i := i) (by omega); omega
  have tj : (intervertexReceiver n L (neighbor L (vertexOf L i) L) L ≠ 0 ∧
      (intervertexReceiver n L (neighbor L (vertexOf L i) L) L ≥ 2 ^ L ∨
        intervertexReceiver n L (neighbor L (vertexOf L i) L) L + 2 ^ L - 1 < n)) ↔
      ¬ single n L (neighbor L (vertexOf L i) L) := by
    by_cases h : single n L (neighbor L (vertexOf L i) L)
    · rw [receiver_single h]; simp only [h, not_true_eq_false, iff_false]; unfold single at h; omega
    · simp only [h, not_false_eq_true, iff_true]
      rcases receiver_or (s := L) h with e | e <;> rw [e] <;> unfold single at h <;> omega
  have i1 : i = 1 → single n L (neighbor L (vertexOf L i) L) := by
    intro e; right
    subst e; rw [neighbor_final]; unfold vertexOf; rw [ite_eq_left (by omega)]; rfl
  simp only [ti, tj]
  split
  · next h =>
      constructor
      · intro h; cases h
      · rintro ⟨a, c, _⟩
        rcases h with h | h | h
        · rcases c with c | c
          · exact absurd c h.1
          · exact absurd h.2 c
        · exact absurd (i1 h) a
        · exact absurd a h
  · next h =>
      simp only [not_or] at h
      constructor
      · intro e
        simp only [Option.some.injEq, Transfer.mk.injEq] at e
        refine ⟨by simpa using h.2.2, ?_, e.1.symm, e.2.symm⟩
        by_cases q : single n L (vertexOf L i)
        · exact .inl q
        · exact .inr fun x => h.1 ⟨q, x⟩
      · rintro ⟨_, _, e, e'⟩; rw [e, e']

theorem incoming_only (z : Size n L) (hn : n > 2 ^ L) (hj : j < n) :
    incoming n L 1 j L = some ⟨i, b⟩ ↔
      ¬ single n L (vertexOf L j) ∧ j = intervertexReceiver n L (vertexOf L j) L ∧
        i = partner n L (intervertexReceiver n L (neighbor L (vertexOf L j) L) L) ∧ b = 0 := by
  have hL := z.pos
  have T : totalSteps n L 1 = 1 + L := by unfold totalSteps; rw [ite_eq_right (by omega)]
  have tj : (j ≠ 0 ∧ vertexOf L j + 2 ^ L - 1 < n) ↔ ¬ single n L (vertexOf L j) := by
    unfold single
    by_cases e : j = 0
    · subst e; rw [vertexOf_zero]; omega
    · have := vertexOf_pos z (i := j) (by omega); omega
  unfold incoming
  simp only [T]
  rw [ite_eq_right (by omega), ite_eq_left ⟨by omega, trivial, hn⟩, ← neighbor_final (L := L) (v := vertexOf L j)]
  simp only [tj]
  split
  · next h =>
      constructor
      · intro h; cases h
      · rintro ⟨a, c, _⟩
        rcases h with h | h
        · exact absurd a h
        · exact absurd c h
  · next h =>
      simp only [not_or] at h
      constructor
      · intro e
        simp only [Option.some.injEq, Transfer.mk.injEq] at e
        exact ⟨by simpa using h.1, by simpa using h.2, e.1.symm, e.2.symm⟩
      · rintro ⟨_, _, e, e'⟩; rw [e, e']

/-- What `outgoing` does in all other steps. -/
theorem outgoing_other (z : Size n L) (hB : 0 < B) (hi : i < n) (ho : ¬ (s = B + L - 1 ∧ B = 1 ∧ n > 2 ^ L)) :
    outgoing n L B i s = some ⟨j, b⟩ ↔ s < totalSteps n L B ∧
      ((¬ single n L (vertexOf L i) ∧ i = intervertexReceiver n L (vertexOf L i) s ∧ j = twinOf L i ∧
          intravertexBlock n L B (vertexOf L i) s = some b) ∨
       (i = partner n L (intervertexReceiver n L (vertexOf L i) s) ∧ s < B + L - 1 ∧
          j = intervertexReceiver n L (neighbor L (vertexOf L i) s) s ∧
          vertexBlock n L B (neighbor L (vertexOf L i) s) s = some b) ∨
       (¬ single n L (vertexOf L i) ∧ i ≠ intervertexReceiver n L (vertexOf L i) s ∧ s = B + L - 1 ∧ n > 2 ^ L ∧
          j = twinOf L i ∧ memberBlock n L B j s = some b)) := by
  have hL := z.pos; have low := z.low
  have hv := vertexOf_lt z hi
  have p := (partner_facts (s := s) z hv).2.2 i hi rfl
  have T : totalSteps n L B = if 2 ^ L = n then B + L - 1 else B + L := rfl
  have one : ¬ (s = totalSteps n L B - 1 ∧ B = 1 ∧ n > 2 ^ L) := by
    rintro ⟨a, c, d⟩; rw [T, ite_eq_right (by omega)] at a; exact ho ⟨a, c, d⟩
  have fin : s < totalSteps n L B → ((s = totalSteps n L B - 1 ∧ n > 2 ^ L) ↔ s = B + L - 1) := by
    rw [T]; split <;> omega
  have dbl : (vertexOf L i ≠ 0 ∧ vertexOf L i + 2 ^ L - 1 < n) ↔ ¬ single n L (vertexOf L i) := by unfold single; omega
  by_cases l : s ≥ totalSteps n L B
  · have : outgoing n L B i s = none := by unfold outgoing; simp only []; rw [ite_eq_left l]
    rw [this]; constructor
    · intro h; cases h
    · intro h; omega
  have lt : s < totalSteps n L B := by omega
  have := fin lt
  simp only [lt, true_and]
  by_cases r : i = intervertexReceiver n L (vertexOf L i) s ∧ ¬ single n L (vertexOf L i)
  · have : outgoing n L B i s = (intravertexBlock n L B (vertexOf L i) s).map fun b => ⟨twinOf L i, b⟩ := by
      unfold outgoing; simp only []
      rw [ite_eq_right l, ite_eq_right one, ite_eq_left ⟨r.1, dbl.2 r.2⟩]
    rw [this, p]
    simp only [← r.1, r.2, ne_eq, not_true_eq_false, or_false, false_and, or_self, not_false_eq_true, true_and, and_false]
    cases intravertexBlock n L B (vertexOf L i) s <;> simp [eq_comm]
  · have np : i = partner n L (intervertexReceiver n L (vertexOf L i) s) := by
      rw [p]; by_cases q : single n L (vertexOf L i)
      · exact .inl q
      · exact .inr fun h => r ⟨h, q⟩
    have r1 : ¬ (¬ single n L (vertexOf L i) ∧ i = intervertexReceiver n L (vertexOf L i) s) := fun h => r ⟨h.2, h.1⟩
    by_cases e : s = B + L - 1
    · by_cases q : single n L (vertexOf L i)
      · have : outgoing n L B i s = none := by
          unfold outgoing; simp only []
          rw [ite_eq_right l, ite_eq_right one, ite_eq_right (fun h => dbl.1 h.2 q), ite_eq_left ((fin lt).2 e), ite_eq_left q]
        rw [this]; simp only [q, not_true_eq_false, false_and, false_or, or_false]
        constructor
        · intro h; cases h
        · intro h; omega
      · have ir : i ≠ intervertexReceiver n L (vertexOf L i) s := fun h => r ⟨h, q⟩
        have i0 : 0 < i := by
          apply Classical.byContradiction; intro h
          exact q (.inr (by rw [show i = 0 by omega, vertexOf_zero]))
        obtain ⟨hn, _, _, _⟩ := group_facts (B := B) z i0 hi q
        have B1 : B ≠ 1 := fun h => ho ⟨e, h, hn⟩
        obtain ⟨t1, t2, t3, t4, t5⟩ := twin_facts z i0 hi q
        have twinR : twinOf L i = intervertexReceiver n L (vertexOf L i) s := by
          apply Classical.byContradiction; intro h
          have a := ((partner_facts (s := s) z hv).2.2 _ t5 t2).2 (.inr h)
          exact t1 (a.trans np.symm)
        have out := outgoing_last z i0 hi q B1 hB (e ▸ ir)
        have mem := memberBlock_double (B := B) (s := s) z t4 t5 (by rw [t2]; exact q) hB
        rw [t2, ite_eq_right (by omega), ite_eq_right (fun h => B1 h.2), ite_eq_right (fun h => h twinR), ite_eq_left e] at mem
        rw [e] at mem ⊢
        rw [out]
        simp only [q, not_false_eq_true, true_and, ← e, ir, false_and, false_or, ne_eq, hn]
        simp only [e, Nat.lt_irrefl, false_and, and_false, false_or]
        constructor
        · intro h
          cases k : vertexBlock n L B (vertexOf L i) (backTo (fun u => decide (intervertexReceiver n L (vertexOf L i) u ≠ twinOf L i)) (B + L - 1 - 1)) with
          | none => rw [k] at h; cases h
          | some c =>
              rw [k] at h
              simp only [Option.map_some, Option.some.injEq, Transfer.mk.injEq] at h
              obtain ⟨rfl, rfl⟩ := h
              exact ⟨rfl, by rw [mem, k]⟩
        · rintro ⟨rfl, h⟩
          rw [mem] at h; rw [h]; rfl
    · have : outgoing n L B i s = (vertexOutgoing n L B (vertexOf L i) s).map fun t =>
          ⟨intervertexReceiver n L t.target s, t.block⟩ := by
        unfold outgoing; simp only []
        rw [ite_eq_right l, ite_eq_right one, ite_eq_right (fun h => r ⟨h.1, dbl.1 h.2⟩), ite_eq_right (fun h => e ((fin lt).1 h))]
      have lt' : s < B + L - 1 := by rw [T] at lt; split at lt <;> omega
      rw [this, vertexOutgoing_eq]
      simp only [e, lt', false_and, and_false, or_false, true_and, ← np]
      have r2 : ∀ q : Prop, (¬ single n L (vertexOf L i) ∧ i = intervertexReceiver n L (vertexOf L i) s ∧ q) ↔ False :=
        fun q => ⟨fun h => r1 ⟨h.1, h.2.1⟩, False.elim⟩
      rw [r2, false_or]
      cases vertexBlock n L B (neighbor L (vertexOf L i) s) s <;> simp [eq_comm]

/-- What `incoming` does in all other steps. -/
theorem incoming_other (z : Size n L) (_hj : j < n) (ho : ¬ (s = B + L - 1 ∧ B = 1 ∧ n > 2 ^ L)) :
    incoming n L B j s = some ⟨i, b⟩ ↔ s < totalSteps n L B ∧
      ((j ≠ intervertexReceiver n L (vertexOf L j) s ∧ i = twinOf L j ∧
          intravertexBlock n L B (vertexOf L j) s = some b) ∨
       (j = intervertexReceiver n L (vertexOf L j) s ∧ s < B + L - 1 ∧
          i = partner n L (intervertexReceiver n L (neighbor L (vertexOf L j) s) s) ∧
          vertexBlock n L B (vertexOf L j) s = some b) ∨
       (¬ single n L (vertexOf L j) ∧ j = intervertexReceiver n L (vertexOf L j) s ∧ s = B + L - 1 ∧ n > 2 ^ L ∧
          i = twinOf L j ∧ memberBlock n L B j s = some b)) := by
  have hL := z.pos; have low := z.low
  have T : totalSteps n L B = if 2 ^ L = n then B + L - 1 else B + L := rfl
  have one : ¬ (s = totalSteps n L B - 1 ∧ B = 1 ∧ n > 2 ^ L) := by
    rintro ⟨a, c, d⟩; rw [T, ite_eq_right (by omega)] at a; exact ho ⟨a, c, d⟩
  have fin : s < totalSteps n L B → ((s = totalSteps n L B - 1 ∧ n > 2 ^ L) ↔ s = B + L - 1) := by
    rw [T]; split <;> omega
  by_cases l : s ≥ totalSteps n L B
  · have : incoming n L B j s = none := by unfold incoming; simp only []; rw [ite_eq_left l]
    rw [this]; constructor
    · intro h; cases h
    · intro h; omega
  have lt : s < totalSteps n L B := by omega
  simp only [lt, true_and]
  by_cases r : j = intervertexReceiver n L (vertexOf L j) s
  · have r' : ¬ j ≠ intervertexReceiver n L (vertexOf L j) s := fun h => h r
    by_cases e : s = B + L - 1
    · have hn : n > 2 ^ L := ((fin lt).2 e).2
      by_cases q : single n L (vertexOf L j)
      · have : incoming n L B j s = none := by
          unfold incoming; simp only []
          rw [ite_eq_right l, ite_eq_right one, ite_eq_right r', ite_eq_left ((fin lt).2 e), ite_eq_left q]
        rw [this]
        constructor
        · intro h; cases h
        · rintro (h | h | h)
          · exact absurd h.1 r'
          · omega
          · exact absurd q h.1
      · have : incoming n L B j s = (outgoing n L B (twinOf L j) s).map fun t => ⟨twinOf L j, t.block⟩ := by
          unfold incoming; simp only []
          rw [ite_eq_right l, ite_eq_right one, ite_eq_right r', ite_eq_left ((fin lt).2 e), ite_eq_right q]
        have m : memberBlock n L B j s = (outgoing n L B (twinOf L j) s).map (·.block) := by
          unfold memberBlock; rw [this, Option.map_map]; rfl
        rw [m, this]
        constructor
        · intro h
          cases k : outgoing n L B (twinOf L j) s with
          | none => rw [k] at h; cases h
          | some c =>
              rw [k] at h
              simp only [Option.map_some, Option.some.injEq, Transfer.mk.injEq] at h
              exact .inr (.inr ⟨q, r, e, hn, h.1.symm, by simp [h.2]⟩)
        · rintro (h | h | h)
          · exact absurd h.1 r'
          · omega
          · obtain ⟨_, _, _, _, rfl, h⟩ := h
            cases k : outgoing n L B (twinOf L j) s with
            | none => rw [k] at h; cases h
            | some c => rw [k] at h; simp at h; simp [h]
    · have : incoming n L B j s = (vertexIncoming n L B (vertexOf L j) s).map fun t =>
          ⟨partner n L (intervertexReceiver n L t.target s), t.block⟩ := by
        unfold incoming; simp only []
        rw [ite_eq_right l, ite_eq_right one, ite_eq_right r', ite_eq_right (fun h => e ((fin lt).1 h))]
      have lt' : s < B + L - 1 := by rw [T] at lt; split at lt <;> omega
      rw [this, vertexIncoming_eq]
      constructor
      · intro h
        cases k : vertexBlock n L B (vertexOf L j) s with
        | none => rw [k] at h; cases h
        | some c =>
            rw [k] at h
            simp only [Option.map_some, Option.some.injEq, Transfer.mk.injEq] at h
            exact .inr (.inl ⟨r, lt', h.1.symm, by rw [h.2]⟩)
      · rintro (h | h | h)
        · exact absurd h.1 r'
        · obtain ⟨_, _, rfl, h⟩ := h; rw [h]; rfl
        · exact absurd h.2.2.1 e
  · have : incoming n L B j s = (intravertexBlock n L B (vertexOf L j) s).map fun b => ⟨twinOf L j, b⟩ := by
      unfold incoming; simp only []
      rw [ite_eq_right l, ite_eq_right one, ite_eq_left r]
    rw [this]
    constructor
    · intro h
      cases k : intravertexBlock n L B (vertexOf L j) s with
      | none => rw [k] at h; cases h
      | some c =>
          rw [k] at h
          simp only [Option.map_some, Option.some.injEq, Transfer.mk.injEq] at h
          exact .inl ⟨r, h.1.symm, by rw [h.2]⟩
    · rintro (h | h | h)
      · obtain ⟨_, rfl, h⟩ := h; rw [h]; rfl
      · exact absurd h.1 r
      · exact absurd h.2.1 r

theorem not_receiver_double (z : Size n L) (hj : j < n) (h : j ≠ intervertexReceiver n L (vertexOf L j) s) :
    ¬ single n L (vertexOf L j) ∧ 0 < j := by
  have := z.low
  have hs : ¬ single n L (vertexOf L j) := by
    intro q; apply h; rw [receiver_single q]
    unfold single vertexOf at *; split at q <;> simp_all; omega
  refine ⟨hs, ?_⟩
  apply Classical.byContradiction; intro e
  exact hs (.inr (by rw [show j = 0 by omega, vertexOf_zero]))

theorem twin_receives (z : Size n L) (i0 : 0 < i) (hi : i < n) (q : ¬ single n L (vertexOf L i)) :
    twinOf L i = intervertexReceiver n L (vertexOf L i) s ↔ i ≠ intervertexReceiver n L (vertexOf L i) s := by
  obtain ⟨t1, t2, t3, t4, t5⟩ := twin_facts z i0 hi q
  have p := partner_facts (s := s) z (vertexOf_lt z hi)
  constructor
  · intro h g; exact t1 (h.trans g.symm)
  · intro h
    apply Classical.byContradiction; intro g
    exact t1 (((p.2.2 _ t5 t2).2 (.inr g)).trans ((p.2.2 _ hi rfl).2 (.inr h)).symm)

/-- **Every send has a matching receive, in the same step and for the same block.** -/
theorem matched_out (z : Size n L) (hB : 0 < B) (hi : i < n) (h : outgoing n L B i s = some ⟨j, b⟩) :
    0 < j ∧ j < n ∧ incoming n L B j s = some ⟨i, b⟩ := by
  have hL := z.pos
  have hv := vertexOf_lt z hi
  have hw : neighbor L (vertexOf L i) s < 2 ^ L := neighbor_lt hL hv
  by_cases ho : s = B + L - 1 ∧ B = 1 ∧ n > 2 ^ L
  · obtain ⟨a, c, hn⟩ := ho
    subst c
    obtain rfl : s = L := by omega
    obtain ⟨a, c, d, e⟩ := (outgoing_only z hn hi).1 h
    have r := receiver_facts (s := s) z hw
    rw [← d] at r
    refine ⟨?_, r.1, (incoming_only z hn r.1).2 ?_⟩
    · apply Classical.byContradiction; intro x
      have : j = 0 := by omega
      rw [this, vertexOf_zero] at r
      exact a (.inr r.2.symm)
    · rw [r.2]; exact ⟨a, d, by rw [neighbor_neighbor]; exact c, e⟩
  · replace h := (outgoing_other z hB hi ho).1 h
    obtain ⟨lt, h⟩ := h
    rcases h with ⟨q, r, rfl, h⟩ | ⟨r, l, rfl, h⟩ | ⟨q, r, e, hn, rfl, h⟩
    · have i0 : 0 < i := by
        apply Classical.byContradiction; intro h
        exact q (.inr (by rw [show i = 0 by omega, vertexOf_zero]))
      obtain ⟨t1, t2, t3, t4, t5⟩ := twin_facts z i0 hi q
      refine ⟨t4, t5, (incoming_other z t5 ho).2 ⟨lt, .inl ⟨?_, t3.symm, by rw [t2]; exact h⟩⟩⟩
      rw [t2]; exact fun x => (twin_receives z i0 hi q).1 x r
    · have r' := receiver_facts (s := s) z hw
      refine ⟨?_, r'.1, (incoming_other z r'.1 ho).2 ⟨lt, .inr (.inl ⟨by rw [r'.2], l, ?_, by rw [r'.2]; exact h⟩)⟩⟩
      · apply Classical.byContradiction; intro x
        have x : intervertexReceiver n L (neighbor L (vertexOf L i) s) s = 0 := by omega
        rw [x, vertexOf_zero] at r'
        rw [vertexBlock_none z hB (.inl r'.2.symm)] at h; cases h
      · rw [r'.2, neighbor_neighbor]; exact r
    · have i0 : 0 < i := by
        apply Classical.byContradiction; intro h
        exact q (.inr (by rw [show i = 0 by omega, vertexOf_zero]))
      obtain ⟨t1, t2, t3, t4, t5⟩ := twin_facts z i0 hi q
      refine ⟨t4, t5, (incoming_other z t5 ho).2 ⟨lt, .inr (.inr ⟨by rw [t2]; exact q, ?_, e, hn, t3.symm, h⟩)⟩⟩
      rw [t2]; exact (twin_receives z i0 hi q).2 r

/-- **Every receive has a matching send.** -/
theorem matched_in (z : Size n L) (hB : 0 < B) (hj : j < n) (h : incoming n L B j s = some ⟨i, b⟩) :
    0 < j ∧ i < n ∧ outgoing n L B i s = some ⟨j, b⟩ := by
  have hL := z.pos
  have hv := vertexOf_lt z hj
  have hw : neighbor L (vertexOf L j) s < 2 ^ L := neighbor_lt hL hv
  have positive : vertexOf L j ≠ 0 → 0 < j := by
    intro h; apply Classical.byContradiction; intro x
    exact h (by rw [show j = 0 by omega, vertexOf_zero])
  by_cases ho : s = B + L - 1 ∧ B = 1 ∧ n > 2 ^ L
  · obtain ⟨a, c, hn⟩ := ho
    subst c
    obtain rfl : s = L := by omega
    obtain ⟨a, c, d, e⟩ := (incoming_only z hn hj).1 h
    have p := partner_facts (s := s) z hw
    rw [← d] at p
    refine ⟨positive fun x => a (.inr x), p.1, (outgoing_only z hn p.1).2 ?_⟩
    rw [p.2.1, neighbor_neighbor]; exact ⟨a, d, c, e⟩
  · replace h := (incoming_other z hj ho).1 h
    obtain ⟨lt, h⟩ := h
    rcases h with ⟨r, rfl, h⟩ | ⟨r, l, rfl, h⟩ | ⟨q, r, e, hn, rfl, h⟩
    · obtain ⟨q, j0⟩ := not_receiver_double z hj r
      obtain ⟨t1, t2, t3, t4, t5⟩ := twin_facts z j0 hj q
      refine ⟨j0, t5, (outgoing_other z hB t5 ho).2 ⟨lt, .inl ⟨by rw [t2]; exact q, ?_, t3.symm, by rw [t2]; exact h⟩⟩⟩
      rw [t2]; exact (twin_receives z j0 hj q).2 r
    · have p := partner_facts (s := s) z hw
      refine ⟨positive fun x => ?_, p.1, (outgoing_other z hB p.1 ho).2 ⟨lt, .inr (.inl ⟨by rw [p.2.1], l, ?_, ?_⟩)⟩⟩
      · rw [vertexBlock_none z hB (.inl x)] at h; cases h
      · rw [p.2.1, neighbor_neighbor]; exact r
      · rw [p.2.1, neighbor_neighbor]; exact h
    · have j0 := positive fun x => q (.inr x)
      obtain ⟨t1, t2, t3, t4, t5⟩ := twin_facts z j0 hj q
      refine ⟨j0, t5, (outgoing_other z hB t5 ho).2 ⟨lt, .inr (.inr ⟨by rw [t2]; exact q, ?_, e, hn, t3.symm, h⟩)⟩⟩
      rw [t2]; exact fun x => (twin_receives z j0 hj q).1 x r
end

section
variable {n L B v w s t u b x i j k : Nat}

theorem memberBlock_some : memberBlock n L B j s = some b ↔ ∃ i, incoming n L B j s = some ⟨i, b⟩ := by
  unfold memberBlock
  cases incoming n L B j s with
  | none => simp
  | some t => cases t; simp

/-- Whoever sends for a vertex in step `s` is the one that received for it when it last did. -/
theorem sender_has_it (z : Size n L) (hi : i < n) (h : IsLast L (vertexOf L i) s x)
    (p : i = partner n L (intervertexReceiver n L (vertexOf L i) s)) : intervertexReceiver n L (vertexOf L i) x = i := by
  have hv := vertexOf_lt z hi
  have f := partner_facts (s := s) z hv
  have r := receiver_facts (s := x) z hv
  by_cases q : single n L (vertexOf L i)
  · exact ((f.2.2 _ r.1 r.2).2 (.inl q)).trans p.symm
  · have two : i = vertexOf L i ∨ i = vertexOf L i + 2 ^ L - 1 := by
      have := z.low; unfold vertexOf; split <;> omega
    have np := (f.2.2 i hi rfl).1 p
    apply Classical.byContradiction; intro c
    rcases np with np | np
    · exact q np
    · exact np ((receiver_flip z q two (flips_after z hv h.1 h.2.1 h.2.2)).2 c).symm

theorem causal (z : Size n L) (hB : 0 < B) (i0 : 0 < i) (hi : i < n) (h : outgoing n L B i s = some ⟨j, b⟩) :
    ∃ t, t < s ∧ memberBlock n L B i t = some b := by
  have hL := z.pos
  have hv := vertexOf_lt z hi
  have v0 := vertexOf_pos z i0
  by_cases ho : s = B + L - 1 ∧ B = 1 ∧ n > 2 ^ L
  · obtain ⟨a, c, hn⟩ := ho
    subst c
    obtain rfl : s = L := by omega
    obtain ⟨_, p, _, rfl⟩ := (outgoing_only z hn hi).1 h
    obtain ⟨x, hx⟩ := exists_last (t := s) hv v0 (by omega)
    refine ⟨x, hx.1, (memberBlock_iff z hB i0 hi).2 ⟨by omega, x, ?_, .inl ⟨sender_has_it z hi hx p, rfl⟩⟩⟩
    unfold IsTime; rw [ite_eq_left (.inr rfl), Nat.zero_add]; exact hx
  · replace h := (outgoing_other z hB hi ho).1 h
    obtain ⟨_, h⟩ := h
    rcases h with ⟨q, r, _, h⟩ | ⟨p, _, _, h⟩ | ⟨q, r, e, hn, rfl, h⟩
    · obtain ⟨x, f, h⟩ := (intravertexBlock_iff z hB hv q).1 h
      obtain ⟨hb, hx⟩ := (vertexBlock_iff z hB hv v0).1 h
      have xs : x < s := by rcases f with ⟨_, f⟩ | ⟨_, _, f, _⟩ <;> omega
      have := receiver_same q (forward_flips z hv f)
      exact ⟨x, xs, (memberBlock_iff z hB i0 hi).2 ⟨hb, x, hx, .inl ⟨this ▸ r.symm, rfl⟩⟩⟩
    · obtain ⟨x, hx, l⟩ := vertex_causal z hB hv v0 h
      have hw : neighbor L (vertexOf L i) s < 2 ^ L := neighbor_lt hL hv
      have w0 : neighbor L (vertexOf L i) s ≠ 0 := by
        intro e; rw [vertexBlock_none z hB (.inl e)] at h; cases h
      have hb := ((vertexBlock_iff z hB hw w0).1 h).1
      exact ⟨x, l.1, (memberBlock_iff z hB i0 hi).2 ⟨hb, x, hx, .inl ⟨sender_has_it z hi l p, rfl⟩⟩⟩
    · obtain ⟨t1, t2, t3, t4, t5⟩ := twin_facts z i0 hi q
      obtain ⟨hb, x, hx, h⟩ := (memberBlock_iff z hB t4 t5).1 h
      rw [t2] at hx h
      have xE := isTime_lt hb hx
      have rx : intervertexReceiver n L (vertexOf L i) x ≠ twinOf L i := by
        rcases h with h | h
        · omega
        · exact h.1
      have : i = intervertexReceiver n L (vertexOf L i) x := by
        apply Classical.byContradiction; intro c
        exact rx ((twin_receives z i0 hi q).2 c).symm
      exact ⟨x, by omega, (memberBlock_iff z hB i0 hi).2 ⟨hb, x, hx, .inl ⟨this.symm, rfl⟩⟩⟩

/-! ### The first block -/

theorem time_after (h : IsLast L v L t) (hx : IsTime L B v b x) : t ≤ x ∧ (x < L → x = t) := by
  unfold IsTime at hx
  split at hx
  · have low : t ≤ x := by
      apply Classical.byContradiction; intro c
      have := hx.2.2 t (by omega) (by have := h.1; omega); simp [h.2.1] at this
    refine ⟨low, fun l => ?_⟩
    apply Classical.byContradiction; intro c
    have := h.2.2 x (by omega) l; simp [hx.2.1] at this
  · have := h.1; omega

theorem isNext_unique (h : IsNext L v s t) (h' : IsNext L v s u) : t = u := by
  apply Classical.byContradiction; intro e
  by_cases l : t < u
  · have := h'.2.2 t h.1 l; simp [h.2.1] at this
  · have := h.2.2 u h'.1 (by omega); simp [h'.2.1] at this

theorem incoming_lt (_z : Size n L) (_hj : j < n) (h : incoming n L B j s = some ⟨i, b⟩) : s < totalSteps n L B := by
  apply Classical.byContradiction; intro l
  have : incoming n L B j s = none := by unfold incoming; simp only []; rw [ite_eq_left (by omega)]
  rw [this] at h; cases h

theorem first (z : Size n L) (j0 : 0 < j) (hj : j < n) : ∃ s i c, c ≤ L ∧ ∀ B, 0 < B →
    (∀ t, t < s → incoming n L B j t = none) ∧ incoming n L B j s = some ⟨i, min c (B - 1)⟩ := by
  have hL := z.pos
  have hv := vertexOf_lt z hj
  have v0 := vertexOf_pos z j0
  obtain ⟨y, hy⟩ := exists_last (t := L) hv v0 (by omega)
  have none_ : ∀ {B t}, 0 < B → (∀ b, ¬ Receives n L B j t b) → incoming n L B j t = none := by
    intro B t hB h
    cases k : incoming n L B j t with
    | none => rfl
    | some c => exact absurd ((memberBlock_iff z hB j0 hj).1 (memberBlock_some.2 ⟨c.target, k⟩)) (h c.block)
  by_cases r : intervertexReceiver n L (vertexOf L j) y = j
  · obtain ⟨t, nt, tl, _⟩ := vertexBlock_one (B := 1) z (by omega) hv v0 (by have := hy.1; omega) hy.2.1
    have tL : L ≤ t := by
      apply Classical.byContradiction; intro c
      have := hy.2.2 t nt.1 (by omega); simp [nt.2.1] at this
    refine ⟨y, partner n L (intervertexReceiver n L (neighbor L (vertexOf L j) y) y), t - L, by have := hy.1; omega, fun B hB => ⟨fun s hs => ?_, ?_⟩⟩
    · apply none_ hB
      rintro b ⟨hb, x, hx, h⟩
      have := (time_after hy hx).1
      have := hy.1
      rcases h with h | ⟨_, h | h⟩
      · omega
      · rcases h.1 with h | h <;> omega
      · omega
    · have := hy.1
      obtain ⟨t', nt', _, e⟩ := vertexBlock_one (B := B) z hB hv v0 (by omega) hy.2.1
      obtain rfl := isNext_unique nt nt'
      rw [ite_eq_right (by omega)] at e
      refine (incoming_other z hj (by omega)).2 ⟨?_, .inr (.inl ⟨r.symm, by omega, rfl, e⟩)⟩
      unfold totalSteps; split <;> omega
  · have q : ¬ single n L (vertexOf L j) := by
      intro q
      have m := member z j0 hj
      rcases m.cases with c | c
      · exact r (by rw [receiver_single q]; exact c.symm)
      · exact c.1 q
    have hn := (group_facts (B := 1) z j0 hj q).1
    have two : j = vertexOf L j ∨ j = vertexOf L j + 2 ^ L - 1 := by
      have := z.low; unfold vertexOf; split <;> omega
    have rL := (receiver_flip z q two (flips_after z hv hy.1 hy.2.1 hy.2.2)).2 r
    -- the block that a longer message brings in this step
    have ex : ∃ c, c ≤ L ∧ ∀ B, 1 < B → vertexBlock n L B (vertexOf L j) L = some (min c (B - 1)) := by
      by_cases o : one L (vertexOf L j) L = true
      · obtain ⟨t, nt, tl, _⟩ := vertexBlock_one (B := 2) z (by omega) hv v0 (by omega) o
        refine ⟨t - L, by omega, fun B hB => ?_⟩
        obtain ⟨t', nt', _, e⟩ := vertexBlock_one (B := B) z (by omega) hv v0 (by omega) o
        obtain rfl := isNext_unique nt nt'
        have := nt.1
        rw [e, ite_eq_right (by omega)]
      · refine ⟨0, by omega, fun B hB => ?_⟩
        rw [vertexBlock_clear z (by omega) hv v0 (by omega) (by simpa using o), ite_eq_right (by omega)]
        simp
    obtain ⟨c, cL, hc⟩ := ex
    refine ⟨L, partner n L (intervertexReceiver n L (neighbor L (vertexOf L j) L) L), c, cL, fun B hB => ⟨fun s hs => ?_, ?_⟩⟩
    · apply none_ hB
      rintro b ⟨hb, x, hx, h⟩
      have a := (time_after hy hx).2
      rcases h with ⟨h, e⟩ | ⟨_, h | h⟩
      · rw [a (by omega)] at h; exact r h
      · rcases h.1 with ⟨o, e⟩ | ⟨_, o, l, _⟩
        · rw [a (by omega), hy.2.1] at o; cases o
        · rw [a (by omega)] at l
          have := hy.2.2 _ l (by omega); simp [o] at this
      · omega
    · by_cases B1 : B = 1
      · subst B1
        exact (incoming_only z hn hj).2 ⟨q, rL.symm, rfl, by omega⟩
      · refine (incoming_other z hj (fun h => B1 h.2.1)).2 ⟨?_, .inr (.inl ⟨rL.symm, by omega, rfl, hc B (by omega)⟩)⟩
        unfold totalSteps; rw [ite_eq_right (by omega)]; omega

theorem firstFrom_eq {f : Transfer} {fuel : Nat} (h : ∀ t, t < s → incoming n L 1024 j t = none)
    (e : incoming n L 1024 j s = some f) (lo : k ≤ s) (hi : s < k + fuel) : firstFrom n L j fuel k = some f := by
  induction fuel generalizing k with
  | zero => omega
  | succ m ih =>
      unfold firstFrom
      by_cases c : k = s
      · rw [c, e]
      · rw [h k (by omega)]; exact ih (by omega) (by omega)

/-! ### Connections -/

theorem min_twin (z : Size n L) (_hi : i < n) : min i (twinOf L i) = vertexOf L i := by
  have := two_le z; unfold twinOf vertexOf; split <;> omega

theorem twin_connected (z : Size n L) (i0 : 0 < i) (hi : i < n) (q : ¬ single n L (vertexOf L i)) :
    twinOf L i ∈ connections n L i := by
  obtain ⟨_, _, _, _, t5⟩ := twin_facts z i0 hi q
  unfold connections; simp only []
  rw [ite_eq_left ⟨i0, t5⟩]; simp

theorem neighbor_connected (z : Size n L) (hi : i < n) (hj : j < n) (h : vertexOf L j = neighbor L (vertexOf L i) s) :
    j ∈ connections n L i := by
  have := two_le z
  unfold connections; simp only [min_twin z hi]
  apply List.mem_append_right
  rw [List.mem_flatMap]
  refine ⟨s % L, by simpa using Nat.mod_lt s z.pos, ?_⟩
  have e : vertexOf L i ^^^ (1 <<< (s % L)) = vertexOf L j := h.symm
  rw [e]
  unfold vertexOf
  split
  · simp
  · rw [ite_eq_left (by omega)]; simp; omega

theorem connected (z : Size n L) (hB : 0 < B) (hi : i < n) (h : outgoing n L B i s = some ⟨j, b⟩) :
    j ∈ connections n L i ∧ i ∈ connections n L j := by
  have hL := z.pos
  obtain ⟨j0, hj, _⟩ := matched_out z hB hi h
  have across : ∀ s', j = intervertexReceiver n L (neighbor L (vertexOf L i) s') s' →
      j ∈ connections n L i ∧ i ∈ connections n L j := by
    intro s' e
    have v := (receiver_facts (s := s') z (neighbor_lt (v := vertexOf L i) (s := s') hL (vertexOf_lt z hi))).2
    rw [← e] at v
    exact ⟨neighbor_connected z hi hj v, neighbor_connected (s := s') z hj hi (by rw [v, neighbor_neighbor])⟩
  have within : ¬ single n L (vertexOf L i) → j = twinOf L i → j ∈ connections n L i ∧ i ∈ connections n L j := by
    intro q e
    have i0 : 0 < i := by
      apply Classical.byContradiction; intro h
      exact q (.inr (by rw [show i = 0 by omega, vertexOf_zero]))
    obtain ⟨t1, t2, t3, t4, t5⟩ := twin_facts z i0 hi q
    subst e
    exact ⟨twin_connected z i0 hi q, by simpa [t3] using twin_connected z t4 t5 (by rw [t2]; exact q)⟩
  by_cases ho : s = B + L - 1 ∧ B = 1 ∧ n > 2 ^ L
  · obtain ⟨a, c, hn⟩ := ho
    subst c
    obtain rfl : s = L := by omega
    exact across s ((outgoing_only z hn hi).1 h).2.2.1
  · replace h := (outgoing_other z hB hi ho).1 h
    obtain ⟨_, h⟩ := h
    rcases h with ⟨q, _, e, _⟩ | ⟨_, _, e, _⟩ | ⟨q, _, _, _, e, _⟩
    · exact within q e
    · exact across s e
    · exact within q e
end

/-- The schedule for `n` members. `n.log2` is `floor(log2(num_members))`. -/
def schedule (n : Nat) : Schedule where
  members     := n
  totalSteps  := totalSteps n n.log2
  outgoing    := outgoing n n.log2
  incoming    := incoming n n.log2
  firstBlock  := firstBlock n n.log2
  connections := connections n n.log2

/-- **The schedule is correct for every group of two or more members and every number of
blocks,** as long as numbers do not overflow. The code sets a lower bound on that than the
one here, which is only that `log2_num_members` is at most 32. -/
theorem valid (n : Nat) (two : 2 ≤ n) (bound : n < 2 ^ 32) : (schedule n).Valid := by
  have n0 : n ≠ 0 := by omega
  have z : Size n n.log2 := by
    refine ⟨?_, ?_, Nat.log2_self_le n0, ?_⟩
    · exact (Nat.le_log2 n0).2 (by simpa using two)
    · have := (Nat.log2_lt n0).2 bound; omega
    · have := Nat.lt_log2_self (n := n); rw [Nat.pow_succ] at this; omega
  have block : ∀ {B j s i b}, 0 < B → 0 < j → j < n → incoming n n.log2 B j s = some ⟨i, b⟩ → b < B :=
    fun hB j0 hj h => ((memberBlock_iff z hB j0 hj).1 (memberBlock_some.2 ⟨_, h⟩)).1
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro B i s j b hB hi h
    obtain ⟨j0, hj, m⟩ := matched_out z hB hi h
    exact ⟨hj, block hB j0 hj m, incoming_lt z hj m, (connected z hB hi h).1, m⟩
  · intro B j s i b hB hj h
    obtain ⟨j0, hi, m⟩ := matched_in z hB hj h
    exact ⟨j0, hi, block hB j0 hj h, incoming_lt z hj h, (connected z hB hi m).2, m⟩
  · intro B i s j b hB i0 hi h
    obtain ⟨t, ht, m⟩ := causal z hB i0 hi h
    obtain ⟨k, m⟩ := memberBlock_some.1 m
    exact ⟨t, k, ht, m⟩
  · intro B j b j0 hj hb
    obtain ⟨s, hs⟩ := receives_exists z j0 hj hb
    obtain ⟨i, h⟩ := memberBlock_some.1 ((memberBlock_iff z (by omega) j0 hj).2 hs)
    exact ⟨s, i, h⟩
  · intro B j s t i k b hB hj h h'
    have j0 := (matched_in z hB hj h).1
    exact receives_unique z ((memberBlock_iff z hB j0 hj).1 (memberBlock_some.2 ⟨_, h⟩))
      ((memberBlock_iff z hB j0 hj).1 (memberBlock_some.2 ⟨_, h'⟩))
  · intro j j0 hj
    obtain ⟨s, i, c, hc, h⟩ := first z j0 hj
    obtain ⟨before, at_⟩ := h 1024 (by omega)
    refine ⟨⟨i, min c 1023⟩, ?_, fun B hB => ⟨s, (h B hB).1, ?_⟩⟩
    · show firstBlock n n.log2 j = _
      unfold firstBlock
      rw [ite_eq_right (by omega)]
      exact firstFrom_eq before at_ (by omega) (by have := incoming_lt z hj at_; omega)
    · have := z.le
      show incoming n n.log2 B j s = _
      rw [(h B hB).2]
      congr 2; simp only []; omega

end Rdmc.Binomial
