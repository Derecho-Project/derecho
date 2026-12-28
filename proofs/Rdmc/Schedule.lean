/-
What RDMC's engine needs from a schedule. Lean 4, no libraries.
-/
namespace Rdmc

structure Transfer where
  target : Nat
  block  : Nat
deriving DecidableEq, Repr

/-- The interface of the C++ class `schedule`, for all members at once. The functions
take the number of blocks, the member and the step. -/
structure Schedule where
  members     : Nat
  totalSteps  : Nat → Nat
  outgoing    : Nat → Nat → Nat → Option Transfer
  incoming    : Nat → Nat → Nat → Option Transfer
  firstBlock  : Nat → Option Transfer
  connections : Nat → List Nat

/-- For every number of blocks `B`. In `incoming`, `target` is the sender. -/
structure Schedule.Valid (S : Schedule) : Prop where
  /-- Whatever a member sends, the other expects in the same step, over a connection that it has. -/
  sent : ∀ {B i s j b}, 0 < B → i < S.members → S.outgoing B i s = some ⟨j, b⟩ →
    j < S.members ∧ b < B ∧ s < S.totalSteps B ∧ j ∈ S.connections i ∧ S.incoming B j s = some ⟨i, b⟩
  /-- Whatever a member expects, the other sends. The root receives nothing. -/
  expected : ∀ {B j s i b}, 0 < B → j < S.members → S.incoming B j s = some ⟨i, b⟩ →
    0 < j ∧ i < S.members ∧ b < B ∧ s < S.totalSteps B ∧ i ∈ S.connections j ∧ S.outgoing B i s = some ⟨j, b⟩
  /-- A member other than the root receives a block before the step in which it sends it. -/
  causal : ∀ {B i s j b}, 0 < B → 0 < i → i < S.members → S.outgoing B i s = some ⟨j, b⟩ →
    ∃ t k, t < s ∧ S.incoming B i t = some ⟨k, b⟩
  /-- It receives every block, -/
  every : ∀ {B j b}, 0 < j → j < S.members → b < B → ∃ s i, S.incoming B j s = some ⟨i, b⟩
  /-- and none twice. -/
  once : ∀ {B j s t i k b}, 0 < B → j < S.members →
    S.incoming B j s = some ⟨i, b⟩ → S.incoming B j t = some ⟨k, b⟩ → s = t
  /-- Before it knows `B`, a member can tell who sends its first block and, up to the
  bound that `receive_block` applies, which block that is. -/
  first : ∀ {j}, 0 < j → j < S.members → ∃ f, S.firstBlock j = some f ∧ ∀ B, 0 < B →
    ∃ s, (∀ t, t < s → S.incoming B j t = none) ∧ S.incoming B j s = some ⟨f.target, min f.block (B - 1)⟩

end Rdmc