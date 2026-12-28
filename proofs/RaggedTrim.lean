/-
The ragged trim rule that the code used before, compared with the rule
in the TOCS paper. Lean 4, no libraries. Check with `lean RaggedTrim.lean`.
The code no longer uses that rule. See TrimAgreement.lean.

When a view ends, the shard leader proposes a trim: the set of messages that
survivors will deliver. The members log it, and may then act on it.

* Paper: act once a majority of the top-level view has logged the trim.
* Code (`everyone_echoed_pred` in view_manager.cpp): act once every shard
  member that this process does not itself suspect has logged the trim.

The question is what survivors can still learn if processes that acted then
crash. If the trim could be forgotten, a new leader might choose another one,
and messages already delivered would be lost or reordered.

Modelling choices:
* One leader per epoch. The code establishes this with a barrier just before
  the trim is computed.
* Processes read each other's rows directly. Really they read possibly stale
  copies, but a row is written once, so an echo that is seen has happened.
* Processes fail by crashing and do not return within the epoch.
* Taking over after the leader fails is not modelled. The code has no such
  step; these theorems say whether one could recover the trim.
-/
namespace RaggedTrim

structure State (P T : Type) where
  crashed  : P → Prop
  suspects : P → P → Prop
  logged   : P → Option T
  acted    : P → Option T

variable {P T : Type} [DecidableEq P]

def set (f : P → Option T) (p : P) (t : T) : P → Option T :=
  fun q => if q = p then some t else f q

def initial : State P T where
  crashed  := fun _ => False
  suspects := fun _ _ => False
  logged   := fun _ => none
  acted    := fun _ => none

/-- `ready s p t`: may `p` act on `t`?  `may s q`: may anyone suspect `q`? -/
inductive Step (member : P → Prop) (leader : P)
    (ready : State P T → P → T → Prop) (may : State P T → P → Prop) :
    State P T → State P T → Prop
  | propose (s) (t : T) : ¬ s.crashed leader → s.logged leader = none →
      Step member leader ready may s { s with logged := set s.logged leader t }
  | echo (s) (p : P) (t : T) : member p → ¬ s.crashed p → s.logged p = none →
      s.logged leader = some t →
      Step member leader ready may s { s with logged := set s.logged p t }
  | suspect (s) (p q : P) : may s q →
      Step member leader ready may s
        { s with suspects := fun a b => s.suspects a b ∨ (a = p ∧ b = q) }
  | crash (s) (p : P) :
      Step member leader ready may s { s with crashed := fun a => s.crashed a ∨ a = p }
  | act (s) (p : P) (t : T) : ¬ s.crashed p → s.logged p = some t → ready s p t →
      Step member leader ready may s { s with acted := set s.acted p t }

inductive Reachable (member : P → Prop) (leader : P)
    (ready : State P T → P → T → Prop) (may : State P T → P → Prop) :
    State P T → Prop
  | init : Reachable member leader ready may initial
  | step {s s'} : Reachable member leader ready may s →
      Step member leader ready may s s' → Reachable member leader ready may s'

/-- The code: every member that `p` does not suspect has logged `t`. -/
def liveRule (member : P → Prop) (s : State P T) (p : P) (t : T) : Prop :=
  ∀ q, member q → ¬ s.suspects p q → s.logged q = some t

/-- The paper: some quorum has logged `t`. -/
def quorumRule (quorum : (P → Prop) → Prop) (s : State P T) (_ : P) (t : T) : Prop :=
  ∃ Q, quorum Q ∧ ∀ q, Q q → s.logged q = some t

/-- Suspicions are never wrong. -/
def accurate (s : State P T) (q : P) : Prop := s.crashed q
/-- Suspicions can be wrong, for instance after a broken link. -/
def arbitrary (_ : State P T) (_ : P) : Prop := True

section Lemmas
variable {member : P → Prop} {leader : P}
variable {ready : State P T → P → T → Prop} {may : State P T → P → Prop}

theorem set_same (f : P → Option T) (p : P) (t : T) : set f p t p = some t := by
  simp [set]

theorem set_keep {f : P → Option T} {p q : P} {t u : T} (hn : f p = none)
    (h : f q = some t) : set f p u q = some t := by
  by_cases e : q = p
  · subst e; rw [hn] at h; cases h
  · simpa [set, e] using h

theorem set_cases {f : P → Option T} {p q : P} {t u : T} (h : set f p u q = some t) :
    (q = p ∧ u = t) ∨ f q = some t := by
  by_cases e : q = p
  · subst e; exact Or.inl ⟨rfl, by simpa [set] using h⟩
  · exact Or.inr (by simpa [set, e] using h)
/-- A log entry is written once. -/
theorem logged_stable {s s' : State P T} (h : Step member leader ready may s s')
    {q : P} {t : T} (hq : s.logged q = some t) : s'.logged q = some t := by
  cases h with
  | propose _ _ hn => exact set_keep hn hq
  | echo _ _ _ _ hn _ => exact set_keep hn hq
  | suspect _ _ _ => exact hq
  | crash _ => exact hq
  | act _ _ _ _ _ => exact hq
theorem logged_from_leader {s : State P T} (h : Reachable member leader ready may s) :
    ∀ q t, s.logged q = some t → s.logged leader = some t := by
  induction h with
  | init => intro q t h; cases h
  | step _ st ih =>
      cases st with
      | propose _ _ hn =>
          intro q t hq
          cases set_cases hq with
          | inl e => rw [e.1] at hq; exact hq
          | inr h => have := ih q t h; rw [hn] at this; cases this
      | echo _ _ _ _ hn hl =>
          intro q t hq
          cases set_cases hq with
          | inl e => rw [← e.2]; exact set_keep hn hl
          | inr h => exact set_keep hn (ih q t h)
      | suspect _ _ _ => exact ih
      | crash _ => exact ih
      | act _ _ _ _ _ => exact ih
theorem acted_logged {s : State P T} (h : Reachable member leader ready may s) :
    ∀ q t, s.acted q = some t → s.logged q = some t := by
  induction h with
  | init => intro q t h; cases h
  | step _ st ih =>
      intro q t hq
      have old := @logged_stable P T _ member leader ready may _ _ st q t
      cases st with
      | propose _ _ _ => exact old (ih q t hq)
      | echo _ _ _ _ _ _ => exact old (ih q t hq)
      | suspect _ _ _ => exact ih q t hq
      | crash _ => exact ih q t hq
      | act p u _ hl _ =>
          by_cases e : q = p
          · subst e
            have : u = t := by simpa [set] using hq
            subst this; exact hl
          · exact ih q t (by simpa [set, e] using hq)

/-- Under either rule, no two processes ever act on different trims. -/
theorem agreement {s : State P T} (h : Reachable member leader ready may s)
    {p q : P} {t u : T} (hp : s.acted p = some t) (hq : s.acted q = some u) : t = u := by
  have a := logged_from_leader h p t (acted_logged h p t hp)
  have b := logged_from_leader h q u (acted_logged h q u hq)
  rw [a] at b; exact Option.some.inj b

end Lemmas

/-- With accurate suspicion, only crashed processes are suspected. -/
theorem suspects_crashed {member : P → Prop} {leader : P}
    {ready : State P T → P → T → Prop} {s : State P T}
    (h : Reachable member leader ready accurate s) : ∀ p q, s.suspects p q → s.crashed q := by
  induction h with
  | init => intro p q h; exact h.elim
  | step _ st ih =>
      cases st with
      | propose _ _ _ => exact ih
      | echo _ _ _ _ _ _ => exact ih
      | suspect a b hb =>
          intro p q h
          cases h with
          | inl h => exact ih p q h
          | inr h => rw [h.2]; exact hb
      | crash a => intro p q h; exact Or.inl (ih p q h)
      | act _ _ _ _ _ => exact ih

/-- **The rule in the code is safe if suspicions are accurate.** Once anyone has
acted on a trim, every member that has not crashed has logged it, so any
survivor alone can recover it. -/
theorem live_rule_recoverable {member : P → Prop} {leader : P} {s : State P T}
    (h : Reachable member leader (liveRule member) accurate s) :
    ∀ p t, s.acted p = some t → ∀ q, member q → ¬ s.crashed q → s.logged q = some t := by
  induction h with
  | init => intro p t h; cases h
  | step reach st ih =>
      intro p t hp q mq live
      have old := @logged_stable P T _ member leader (liveRule member) accurate _ _ st q t
      cases st with
      | propose _ _ _ => exact old (ih p t hp q mq live)
      | echo _ _ _ _ _ _ => exact old (ih p t hp q mq live)
      | suspect _ _ _ => exact ih p t hp q mq live
      | crash _ => exact ih p t hp q mq (fun c => live (Or.inl c))
      | act a u _ _ hr =>
          by_cases e : p = a
          · subst e
            have : u = t := by simpa [set] using hp
            subst this
            exact hr q mq (fun hs => live (suspects_crashed reach p q hs))
          · exact ih p t (by simpa [set, e] using hp) q mq live

/-- **The rule in the paper is safe even if suspicions are wrong.** Once anyone
has acted on a trim, every quorum contains a process that has logged it. -/
theorem quorum_rule_recoverable {member : P → Prop} {leader : P}
    {quorum : (P → Prop) → Prop}
    (intersect : ∀ Q R, quorum Q → quorum R → ∃ q, Q q ∧ R q) {s : State P T}
    (h : Reachable member leader (quorumRule quorum) arbitrary s) :
    ∀ p t, s.acted p = some t → ∀ R, quorum R → ∃ q, R q ∧ s.logged q = some t := by
  induction h with
  | init => intro p t h; cases h
  | step _ st ih =>
      intro p t hp R hR
      have old := fun q => @logged_stable P T _ member leader (quorumRule quorum) arbitrary _ _ st q t
      have carry : (∃ q, R q ∧ _ = some t) → ∃ q, R q ∧ _ = some t :=
        fun ⟨q, hq, hl⟩ => ⟨q, hq, old q hl⟩
      cases st with
      | propose _ _ _ => exact carry (ih p t hp R hR)
      | echo _ _ _ _ _ _ => exact carry (ih p t hp R hR)
      | suspect _ _ _ => exact ih p t hp R hR
      | crash _ => exact ih p t hp R hR
      | act a u _ _ hr =>
          by_cases e : p = a
          · subst e
            have : u = t := by simpa [set] using hp
            subst this
            obtain ⟨Q, hQ, all⟩ := hr
            obtain ⟨q, hq, hr⟩ := intersect Q R hQ hR
            exact ⟨q, hr, all q hq⟩
          · exact ih p t (by simpa [set, e] using hp) R hR

/-- **The rule in the code is not safe if a suspicion can be wrong.** Two
members: the leader (`true`) wrongly suspects its peer (`false`), acts alone,
and crashes. The peer is alive and has never logged the trim. -/
theorem live_rule_needs_accuracy (t : T) :
    ∃ s : State Bool T,
      Reachable (fun _ => True) true (liveRule (fun _ => True)) arbitrary s ∧
      s.acted true = some t ∧ s.crashed true ∧ ¬ s.crashed false ∧ s.logged false = none := by
  let s1 : State Bool T := { (initial : State Bool T) with logged := set initial.logged true t }
  let s2 : State Bool T := { s1 with suspects := fun a b => s1.suspects a b ∨ (a = true ∧ b = false) }
  let s3 : State Bool T := { s2 with acted := set s2.acted true t }
  let s4 : State Bool T := { s3 with crashed := fun a => s3.crashed a ∨ a = true }
  have r1 : Reachable (fun _ => True) true (liveRule (fun _ => True)) arbitrary s1 :=
    .step .init (.propose _ t (fun h => h) rfl)
  have r2 : Reachable (fun _ => True) true (liveRule (fun _ => True)) arbitrary s2 :=
    .step r1 (.suspect _ true false trivial)
  have r3 : Reachable (fun _ => True) true (liveRule (fun _ => True)) arbitrary s3 := by
    refine .step r2 (.act _ true t (fun h => h) (by simp [s2, s1, set]) ?_)
    intro q _ hs
    cases q with
    | true => simp [s2, s1, set]
    | false => exact (hs (Or.inr ⟨rfl, rfl⟩)).elim
  have r4 : Reachable (fun _ => True) true (liveRule (fun _ => True)) arbitrary s4 :=
    .step r3 (.crash _ true)
  refine ⟨s4, r4, by simp [s4, s3, set], Or.inr rfl, ?_, ?_⟩
  · intro h
    cases h with
    | inl h => exact h
    | inr h => cases h
  · simp [s4, s3, s2, s1, set, initial]

end RaggedTrim

#print axioms RaggedTrim.agreement
#print axioms RaggedTrim.live_rule_recoverable
#print axioms RaggedTrim.quorum_rule_recoverable
#print axioms RaggedTrim.live_rule_needs_accuracy