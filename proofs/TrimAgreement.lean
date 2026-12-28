/-
The protocol by which survivors agree on the ragged trim, as implemented in
`agree_on_ragged_trim` in view_manager.cpp. Lean 4, no libraries. Check with
`lean TrimAgreement.lean`. RaggedTrim.lean explains why it was needed.

When a view ends, the lowest ranked live member proposes a trim: which messages
every survivor must deliver. It can fail while doing so, and others can suspect
it wrongly, so there can be several proposers. Each has a ballot number, its rank
plus one.

* Before proposing, a leader waits until a majority has promised to ignore lower
  ballots. It adopts the trim with the highest ballot logged so far, or computes
  a new one if there is none.
* A member logs the trim of the ballot it has promised to follow, and echoes it.
* A trim is final once a majority has logged it under one ballot. A member acts
  on a trim only if it is final, or if another member says that it is.

Modelling choices:
* Any member may propose under any unused ballot, crash or fall silent at any
  time, and suspect anyone. None of the theorems depends on suspicions being
  right. A crashed member is one that takes no more steps.
* A leader reads the rows of its majority after their promises. In the code this
  follows from writing the echo before the promise on the same connection.
* `Quorum` is any family of sets of which every two intersect, such as
  majorities.
* Progress is not proved. It needs the failure detector to settle down, a live
  majority, and no further failures for long enough.
-/
namespace TrimAgreement

structure State (P T : Type) where
  promised : P → Nat
  /-- `logged p b`: member `p` has at some time logged the trim of ballot `b`. -/
  logged   : P → Nat → Prop
  value    : Nat → Option T
  acted    : P → T → Prop

variable {P T : Type} [DecidableEq P]

def initial : State P T where
  promised := fun _ => 0
  logged   := fun _ _ => False
  value    := fun _ => none
  acted    := fun _ _ => False

/-- What a leader has established about the ballots below `b` before it proposes `t`. -/
def Prepared (Quorum : (P → Prop) → Prop) (fresh : T → Prop) (s : State P T) (b : Nat) (t : T) : Prop :=
  ∃ Q, Quorum Q ∧ (∀ q, Q q → b ≤ s.promised q) ∧
    ((fresh t ∧ ∀ q, Q q → ∀ c, c < b → ¬ s.logged q c) ∨
     (∃ c, c < b ∧ s.value c = some t ∧ ∀ q, Q q → ∀ d, c < d → d < b → ¬ s.logged q d))

/-- The trim of ballot `b` is final. -/
def Final (Quorum : (P → Prop) → Prop) (s : State P T) (b : Nat) : Prop :=
  ∃ Q, Quorum Q ∧ ∀ q, Q q → s.logged q b

/-- `fresh t` says which trims a leader may compute when it finds none to adopt. -/
inductive Step (Quorum : (P → Prop) → Prop) (fresh : T → Prop) : State P T → State P T → Prop
  | promise (s) (p : P) (b : Nat) : s.promised p < b →
      Step Quorum fresh s { s with promised := fun q => if q = p then b else s.promised q }
  | propose (s) (b : Nat) (t : T) : s.value b = none → Prepared Quorum fresh s b t →
      Step Quorum fresh s { s with value := fun c => if c = b then some t else s.value c }
  | log (s) (p : P) (b : Nat) (t : T) : s.value b = some t → s.promised p = b →
      Step Quorum fresh s { s with logged := fun q c => s.logged q c ∨ (q = p ∧ c = b) }
  | decide (s) (p : P) (b : Nat) (t : T) : s.value b = some t → Final Quorum s b →
      Step Quorum fresh s { s with acted := fun q u => s.acted q u ∨ (q = p ∧ u = t) }
  | learn (s) (p q : P) (t : T) : s.acted q t →
      Step Quorum fresh s { s with acted := fun r u => s.acted r u ∨ (r = p ∧ u = t) }

inductive Reachable (Quorum : (P → Prop) → Prop) (fresh : T → Prop) : State P T → Prop
  | init : Reachable Quorum fresh initial
  | step {s s'} : Reachable Quorum fresh s → Step Quorum fresh s s' → Reachable Quorum fresh s'

section
variable {Quorum : (P → Prop) → Prop} {fresh : T → Prop}

/-- What was prepared stays true: those who promised log nothing lower later. -/
theorem prepared_stable {s s' : State P T} (h : Step Quorum fresh s s') {b : Nat} {t : T}
    (hp : Prepared Quorum fresh s b t) : Prepared Quorum fresh s' b t := by
  obtain ⟨Q, hQ, promised, rest⟩ := hp
  cases h with
  | promise p c hc =>
      refine ⟨Q, hQ, ?_, rest⟩
      intro q hq
      have := promised q hq
      by_cases e : q = p
      · subst e; simp; omega
      · simpa [e] using this
  | propose c u hn _ =>
      refine ⟨Q, hQ, promised, ?_⟩
      cases rest with
      | inl h => exact Or.inl h
      | inr h =>
          obtain ⟨d, hd, hv, none⟩ := h
          refine Or.inr ⟨d, hd, ?_, none⟩
          by_cases e : d = c
          · subst e; rw [hn] at hv; cases hv
          · simpa [e] using hv
  | log p c u _ hpc =>
      refine ⟨Q, hQ, promised, ?_⟩
      have new : ∀ q, Q q → ∀ d, d < b → ¬ (q = p ∧ d = c) := by
        intro q hq d hd e
        have := promised q hq
        rw [e.1, hpc, ← e.2] at this
        omega
      cases rest with
      | inl h =>
          exact Or.inl ⟨h.1, fun q hq d hd hl => hl.elim (h.2 q hq d hd) (new q hq d hd)⟩
      | inr h =>
          obtain ⟨d, hd, hv, none⟩ := h
          exact Or.inr ⟨d, hd, hv, fun q hq e he hb hl => hl.elim (none q hq e he hb) (new q hq e hb)⟩
  | decide => exact ⟨Q, hQ, promised, rest⟩
  | learn => exact ⟨Q, hQ, promised, rest⟩

theorem all_prepared {s : State P T} (h : Reachable Quorum fresh s) :
    ∀ b t, s.value b = some t → Prepared Quorum fresh s b t := by
  induction h with
  | init => intro b t h; cases h
  | @step s s' _ st ih =>
      intro b t hv
      cases st with
      | propose c u hn hp =>
          refine prepared_stable (.propose s c u hn hp) ?_
          by_cases e : b = c
          · subst e
            have : u = t := by simpa using hv
            subst this; exact hp
          · exact ih b t (by simpa [e] using hv)
      | promise p c hc => exact prepared_stable (.promise s p c hc) (ih b t hv)
      | log p c u hu hp => exact prepared_stable (.log s p c u hu hp) (ih b t hv)
      | decide p c u hu hf => exact prepared_stable (.decide s p c u hu hf) (ih b t hv)
      | learn p q u hu => exact prepared_stable (.learn s p q u hu) (ih b t hv)

/-- **Once a trim is final, every later ballot proposes the same one.** -/
theorem later_ballots_agree (intersect : ∀ Q R, Quorum Q → Quorum R → ∃ q, Q q ∧ R q)
    {s : State P T} (h : Reachable Quorum fresh s) {b : Nat} {t : T}
    (final : Final Quorum s b) (hb : s.value b = some t) :
    ∀ c u, b ≤ c → s.value c = some u → u = t := by
  intro c
  induction c using Nat.strongRecOn with
  | ind c ih =>
      intro u hbc hc
      by_cases e : b = c
      · subst e; rw [hb] at hc; exact (Option.some.inj hc).symm
      · have lt : b < c := by omega
        obtain ⟨Q, hQ, all⟩ := final
        obtain ⟨R, hR, _, rest⟩ := all_prepared h c u hc
        obtain ⟨q, hq, hr⟩ := intersect Q R hQ hR
        cases rest with
        | inl none => exact (none.2 q hr b lt (all q hq)).elim
        | inr adopted =>
            obtain ⟨d, hd, hv, none⟩ := adopted
            by_cases low : d < b
            · exact (none q hr b low lt (all q hq)).elim
            · exact ih d hd u (by omega) hv

theorem final_stable {s s' : State P T} (h : Step Quorum fresh s s') {b : Nat}
    (hf : Final Quorum s b) : Final Quorum s' b := by
  obtain ⟨Q, hQ, all⟩ := hf
  cases h with
  | log => exact ⟨Q, hQ, fun q hq => Or.inl (all q hq)⟩
  | _ => exact ⟨Q, hQ, all⟩

theorem value_stable {s s' : State P T} (h : Step Quorum fresh s s') {b : Nat} {t : T}
    (hv : s.value b = some t) : s'.value b = some t := by
  cases h with
  | propose c u hn _ =>
      by_cases e : b = c
      · subst e; rw [hn] at hv; cases hv
      · simpa [e] using hv
  | _ => exact hv

/-- Whoever acted did so on a trim that is final. -/
theorem acted_final {s : State P T} (h : Reachable Quorum fresh s) :
    ∀ p t, s.acted p t → ∃ b, s.value b = some t ∧ Final Quorum s b := by
  induction h with
  | init => intro p t h; exact h.elim
  | @step s s' _ st ih =>
      intro p t hp
      have carry : (∃ b, s.value b = some t ∧ Final Quorum s b) → ∃ b, s'.value b = some t ∧ Final Quorum s' b :=
        fun ⟨b, hv, hf⟩ => ⟨b, value_stable st hv, final_stable st hf⟩
      apply carry
      cases st with
      | decide q b u hv hf =>
          cases hp with
          | inl h => exact ih p t h
          | inr e => rw [e.2]; exact ⟨b, hv, hf⟩
      | learn q r u hu =>
          cases hp with
          | inl h => exact ih p t h
          | inr e => rw [e.2]; exact ih r u hu
      | promise => exact ih p t hp
      | propose => exact ih p t hp
      | log => exact ih p t hp

/-- **No two members ever act on different trims**, whoever fails and whoever is
suspected, rightly or wrongly. -/
theorem agreement (intersect : ∀ Q R, Quorum Q → Quorum R → ∃ q, Q q ∧ R q)
    {s : State P T} (h : Reachable Quorum fresh s) {p q : P} {t u : T}
    (hp : s.acted p t) (hq : s.acted q u) : t = u := by
  obtain ⟨b, hb, fb⟩ := acted_final h p t hp
  obtain ⟨c, hc, fc⟩ := acted_final h q u hq
  by_cases le : b ≤ c
  · exact (later_ballots_agree intersect h fb hb c u le hc).symm
  · exact later_ballots_agree intersect h fc hc b t (by omega) hb

/-- **A restart by any majority recovers the trim.** If anyone acted on `t`, then
in every quorum someone has it on disk, and the highest ballot found there is
for `t`. -/
theorem recoverable (intersect : ∀ Q R, Quorum Q → Quorum R → ∃ q, Q q ∧ R q)
    {s : State P T} (h : Reachable Quorum fresh s) {p : P} {t : T} (hp : s.acted p t)
    {R : P → Prop} (hR : Quorum R) :
    (∃ q b, R q ∧ s.logged q b ∧ s.value b = some t) ∧
    ∀ r c u, R r → s.logged r c → s.value c = some u →
      (∀ q b, R q → s.logged q b → b ≤ c) → u = t := by
  obtain ⟨b, hb, fb⟩ := acted_final h p t hp
  have fb' := fb
  obtain ⟨Q, hQ, all⟩ := fb'
  obtain ⟨q, hq, hr⟩ := intersect Q R hQ hR
  exact ⟨⟨q, b, hr, all q hq, hb⟩, fun r c u _ _ hu highest =>
    later_ballots_agree intersect h fb hb c u (highest q b hr (all q hq)) hu⟩

/-- Every trim ever proposed is one that some leader was allowed to compute. -/
theorem values_fresh {s : State P T} (h : Reachable Quorum fresh s) :
    ∀ b t, s.value b = some t → fresh t := by
  intro b
  induction b using Nat.strongRecOn with
  | ind b ih =>
      intro t hv
      obtain ⟨_, _, _, rest⟩ := all_prepared h b t hv
      cases rest with
      | inl h => exact h.1
      | inr h => obtain ⟨c, hc, hv, _⟩ := h; exact ih c hc t hv
end

/-! ### The trim itself

For one sender in one shard. `received m` is how many of its messages member `m`
has. That no longer changes: a barrier precedes the protocol. A leader takes the
least count over the members of the shard that it has not marked as failed. The
trim carries that list, and a member on it stops instead of acting. -/

structure Trim (P : Type) where
  upto   : Nat
  failed : P → Prop

def least (received : P → Nat) (t : Trim P) : Prop :=
  (∀ m, ¬ t.failed m → t.upto ≤ received m) ∧ ∃ m, ¬ t.failed m ∧ t.upto = received m

/-- **Acting on a trim is always possible, and loses nothing.** Each survivor has
every message that it must deliver. Any message that a member delivered during
the view, even one that has since crashed, is included, because members deliver a
message only when the whole shard has it. -/
theorem trim_sound {Quorum : (P → Prop) → Prop} {received : P → Nat}
    {s : State P (Trim P)} (h : Reachable Quorum (least received) s) {p : P} {t : Trim P}
    (hp : s.acted p t) :
    (∀ m, ¬ t.failed m → t.upto ≤ received m) ∧
    ∀ n, (∀ m, n ≤ received m) → n ≤ t.upto := by
  obtain ⟨b, hb, _⟩ := acted_final h p t hp
  obtain ⟨all, m, _, eq⟩ := values_fresh h b t hb
  exact ⟨all, fun n hn => by rw [eq]; exact hn m⟩

end TrimAgreement

#print axioms TrimAgreement.agreement
#print axioms TrimAgreement.recoverable
#print axioms TrimAgreement.trim_sound
