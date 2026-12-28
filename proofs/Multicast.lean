/-
Derecho's ordered multicast within a view, and what its members have delivered
when the view ends. Lean 4, no libraries.

The model follows src/core/multicast_group.cpp and view_manager.cpp:

* The `n` senders of a shard take turns: message `k` is number `k / n` of sender
  `k % n`. A member receives the messages of each sender in order.
* `receiver_function` publishes in the shared state table (SST) up to where it
  has all messages without a gap (`frontier`).
* `delivery_trigger` delivers the next message once every member has published
  that it has it. A member reads the others' rows from its own copy of the
  table, which may be out of date.
* When the view ends, members stop receiving, agree on a trim, and
  `deliver_messages_upto` delivers what the trim includes and is still undelivered.

The agreement on the trim, with leaders that fail or are suspected wrongly, is
the subject of TrimAgreement.lean, which describes pull request #292.
`virtual_synchrony` combines the two.

Numbers here have no limit. In the code, message numbers have 32 bits and start
again in each view, so the results hold for the first 2^31 messages of a view.

Not modelled: null messages, which are messages without contents; persistence;
the contents of messages, which RDMC or the SST carries; the choice of the next
view. Progress is not proved. It would need a failure detector that settles.
-/
import TrimAgreement
namespace Multicast

/-! ### The code -/

/-- std::min_element: the first index below `i` with the least value. -/
def minIndex (f : Nat → Nat) : Nat → Nat
  | 0 => 0
  | i + 1 => if f i < f (minIndex f i) then i else minIndex f i

/-- `new_seq_num` in `receiver_function`, plus one: `num_received` counts from zero. -/
def frontier (n : Nat) (received : Nat → Nat) : Nat :=
  received (minIndex received n) * n + minIndex received n

/-- Whether a count for each sender includes message `k`. -/
def includes (n : Nat) (counts : Nat → Nat) (k : Nat) : Bool := k / n < counts (k % n)

/-- `max_seq_num` in `deliver_messages_upto`, plus one, over the first `i` senders. -/
def limit (n : Nat) (counts : Nat → Nat) : Nat → Nat
  | 0 => 0
  | i + 1 => max (limit n counts i) (if counts i = 0 then 0 else (counts i - 1) * n + i + 1)

/-- Everything a member has delivered after `deliver_messages_upto`, if it had delivered
the first `d` messages before. -/
def finalLog (n : Nat) (counts : Nat → Nat) (d : Nat) : List Nat :=
  List.range d ++ ((List.range (limit n counts n - d)).map (d + ·)).filter (includes n counts)

/-! ### The protocol -/

structure State (P : Type) where
  /-- `received p s`: how many messages of sender `s` member `p` has -/
  received  : P → Nat → Nat
  /-- `seq_num` in the member's own row -/
  row       : P → Nat
  /-- `seen p q`: that number in `p`'s copy of the row of `q` -/
  seen      : P → P → Nat
  delivered : P → Nat
  wedged    : P → Prop

variable {P : Type} [DecidableEq P]

def initial : State P := ⟨fun _ _ => 0, fun _ => 0, fun _ _ => 0, fun _ => 0, fun _ => False⟩

inductive Step (n : Nat) : State P → State P → Prop
  | receive (st) (p : P) (s : Nat) : ¬ st.wedged p →
      Step n st { st with received := fun q r => if q = p ∧ r = s then st.received q r + 1 else st.received q r }
  | publish (st) (p : P) :
      Step n st { st with row := fun q => if q = p then max (st.row q) (frontier n (st.received q)) else st.row q }
  | observe (st) (p q : P) (v : Nat) : st.seen p q ≤ v → v ≤ st.row q →
      Step n st { st with seen := fun a b => if a = p ∧ b = q then v else st.seen a b }
  | deliver (st) (p : P) : (∀ q, st.delivered p < st.seen p q) →
      Step n st { st with delivered := fun q => if q = p then st.delivered q + 1 else st.delivered q }
  | wedge (st) (p : P) : Step n st { st with wedged := fun q => st.wedged q ∨ q = p }

inductive Reachable (n : Nat) : State P → Prop
  | init : Reachable n initial
  | step {st st'} : Reachable n st → Step n st st' → Reachable n st'

/-- A trim: how many messages of each sender to deliver, and who no longer counts. -/
structure Trim (P : Type) where
  counts : Nat → Nat
  failed : P → Prop

/-- What a leader may propose: for each sender, the least count among the members that it
has not marked as failed, once these have stopped receiving. -/
def Computed (n : Nat) (st : State P) (t : Trim P) : Prop :=
  (∀ m, ¬ t.failed m → st.wedged m) ∧
  ∀ s, s < n → (∀ m, ¬ t.failed m → t.counts s ≤ st.received m s) ∧ ∃ m, ¬ t.failed m ∧ t.counts s = st.received m s

/-! ### Arithmetic -/

theorem minIndex_spec (f : Nat → Nat) (n : Nat) (h : 0 < n) :
    minIndex f n < n ∧ ∀ s, s < n → f (minIndex f n) ≤ f s ∧ (s < minIndex f n → f (minIndex f n) < f s) := by
  induction n with
  | zero => omega
  | succ i ih =>
      unfold minIndex
      by_cases i0 : i = 0
      · subst i0; simp [minIndex]
      · obtain ⟨a, b⟩ := ih (by omega)
        split
        · next c =>
            refine ⟨by omega, fun s hs => ?_⟩
            by_cases e : s = i
            · subst e; exact ⟨Nat.le_refl _, fun x => by omega⟩
            · have := (b s (by omega)).1; exact ⟨by omega, fun _ => by omega⟩
        · next c =>
            refine ⟨by omega, fun s hs => ?_⟩
            by_cases e : s = i
            · subst e; exact ⟨by omega, fun x => by omega⟩
            · exact b s (by omega)

/-- **The formula in `receiver_function` is right:** the member has every message below
the frontier, and not the one at the frontier. -/
theorem frontier_spec {n : Nat} (hn : 0 < n) (f : Nat → Nat) :
    (∀ k, k < frontier n f → includes n f k = true) ∧ includes n f (frontier n f) = false := by
  obtain ⟨a, b⟩ := minIndex_spec f n hn
  unfold frontier includes
  generalize minIndex f n = m at *
  constructor
  · intro k hk
    have r := Nat.mod_lt k hn
    have e := Nat.div_add_mod k n
    have up : k / n < f m + 1 := by
      apply Nat.div_lt_of_lt_mul
      rw [Nat.mul_add, Nat.mul_one, Nat.mul_comm n]; omega
    have := b (k % n) r
    by_cases c : k / n < f m
    · simp; omega
    · have q : k / n = f m := by omega
      rw [q, Nat.mul_comm] at e
      have := this.2 (by omega)
      simp; omega
  · have h1 : (f m * n + m) / n = f m := by
      rw [Nat.add_comm, Nat.add_mul_div_right _ _ hn, Nat.div_eq_of_lt a]; omega
    have h2 : (f m * n + m) % n = m := by
      rw [Nat.add_comm, Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt a]
    rw [h1, h2]; simp

theorem limit_le (n : Nat) (f : Nat → Nat) {i s : Nat} (h : s < i) (h0 : f s ≠ 0) : (f s - 1) * n + s + 1 ≤ limit n f i := by
  induction i with
  | zero => omega
  | succ i ih =>
      unfold limit
      by_cases e : s = i
      · subst e; rw [ite_eq_right h0]; omega
      · have := ih (by omega); omega

theorem includes_limit {n : Nat} (hn : 0 < n) {f : Nat → Nat} {k : Nat} (h : includes n f k = true) : k < limit n f n := by
  unfold includes at h
  have h : k / n < f (k % n) := by simpa using h
  have r := Nat.mod_lt k hn
  have e := Nat.div_add_mod k n
  have l := limit_le n f r (Nat.ne_of_gt (Nat.lt_of_le_of_lt (Nat.zero_le _) h))
  have : n * (k / n) ≤ (f (k % n) - 1) * n := by
    rw [Nat.mul_comm]; exact Nat.mul_le_mul_right n (by omega)
  generalize k / n = q at *
  generalize k % n = r at *
  omega

/-- What a member delivers in the end does not depend on how far it was. -/
theorem finalLog_eq {n : Nat} (hn : 0 < n) {f : Nat → Nat} {d : Nat} (h : ∀ k, k < d → includes n f k = true) :
    finalLog n f d = (List.range (limit n f n)).filter (includes n f) := by
  have le : d ≤ limit n f n := by
    by_cases e : d = 0
    · omega
    · have := includes_limit hn (h (d - 1) (by omega)); omega
  have split : limit n f n = d + (limit n f n - d) := by omega
  have : (List.range d).filter (includes n f) = List.range d := by
    rw [List.filter_eq_self]; intro k hk; exact h k (List.mem_range.1 hk)
  unfold finalLog
  conv => rhs; rw [split, List.range_add, List.filter_append, this]

/-! ### The invariant -/

structure Inv (n : Nat) (st : State P) : Prop where
  row       : ∀ q k, k < st.row q → includes n (st.received q) k = true
  seen      : ∀ p q, st.seen p q ≤ st.row q
  delivered : ∀ p k, k < st.delivered p → ∀ q, includes n (st.received q) k = true

theorem includes_mono {n k : Nat} {f g : Nat → Nat} (h : ∀ s, f s ≤ g s) (hf : includes n f k = true) : includes n g k = true := by
  unfold includes at *; have := h (k % n); simp at *; omega

theorem inv {n : Nat} (hn : 0 < n) {st : State P} (h : Reachable n st) : Inv n st := by
  induction h with
  | init => exact ⟨fun _ _ h => absurd h (Nat.not_lt_zero _), fun _ _ => Nat.le_refl _, fun _ _ h => absurd h (Nat.not_lt_zero _)⟩
  | @step old _ _ s ih =>
      cases s with
      | receive p s _ =>
          have more : ∀ (st : State P) q r, st.received q r ≤ (if q = p ∧ r = s then st.received q r + 1 else st.received q r) := by
            intro st q r; split <;> omega
          exact ⟨fun q k h => includes_mono (more _ q) (ih.row q k h), ih.seen,
            fun a k h q => includes_mono (more _ q) (ih.delivered a k h q)⟩
      | publish p =>
          refine ⟨fun q k h => ?_, fun a b => ?_, ih.delivered⟩
          · simp only [] at h
            split at h
            · by_cases c : k < old.row q
              · exact ih.row q k c
              · refine (frontier_spec hn (old.received q)).1 k ?_; omega
            · exact ih.row q k h
          · have := ih.seen a b; simp only []; split <;> omega
      | observe p q v _ hv =>
          refine ⟨ih.row, fun a b => ?_, ih.delivered⟩
          simp only []; split
          · next e => rw [e.2]; exact hv
          · exact ih.seen a b
      | deliver p h =>
          refine ⟨ih.row, ih.seen, fun a k hk q => ?_⟩
          simp only [] at hk
          split at hk
          · next e =>
              subst e
              by_cases c : k < old.delivered a
              · exact ih.delivered a k c q
              · have := h q; have := ih.seen a q
                exact ih.row q k (by omega)
          · exact ih.delivered a k hk q
      | wedge => exact ⟨ih.row, ih.seen, ih.delivered⟩

/-- A trim that a leader computed earlier is still right: the members that count have
stopped receiving. -/
theorem computed_stable {n : Nat} {st st' : State P} {t : Trim P} (h : Step n st st') (c : Computed n st t) : Computed n st' t := by
  cases h with
  | receive p s hp =>
      have same : ∀ m, ¬ t.failed m → ∀ r, (if m = p ∧ r = s then st.received m r + 1 else st.received m r) = st.received m r := by
        intro m hm r; rw [ite_eq_right]; rintro ⟨rfl, _⟩; exact hp (c.1 m hm)
      refine ⟨c.1, fun r hr => ⟨fun m hm => ?_, ?_⟩⟩
      · simp only [same m hm]; exact (c.2 r hr).1 m hm
      · obtain ⟨m, hm, e⟩ := (c.2 r hr).2
        exact ⟨m, hm, by simp only [same m hm]; exact e⟩
  | wedge p => exact ⟨fun m hm => .inl (c.1 m hm), c.2⟩
  | _ => exact c

/-- Whatever any member has delivered, a computed trim includes. -/
theorem delivered_included {n : Nat} (hn : 0 < n) {st : State P} (h : Reachable n st) {t : Trim P} (c : Computed n st t) (p : P) :
    ∀ k, k < st.delivered p → includes n t.counts k = true := by
  intro k hk
  obtain ⟨m, _, e⟩ := (c.2 (k % n) (Nat.mod_lt k hn)).2
  have := (inv hn h).delivered p k hk m
  unfold includes at *; rw [e]; exact this

/-! ### The result -/

/-- **Virtual synchrony.** Take any state of the multicast, and any two members `p` and `q`
that act on a trim in the agreement protocol, whoever has failed and whoever was suspected.
Then

1. both end the view with the same messages in the same order;
2. every message that any member delivered during the view, even one that has crashed, is
   among them, at the same position;
3. each member that still counts has all these messages, so it can deliver them;
4. each message is delivered once, and the messages of each sender in the order sent. -/
theorem virtual_synchrony {n : Nat} (hn : 0 < n) {st : State P} (h : Reachable n st)
    {Quorum : (P → Prop) → Prop} (intersect : ∀ Q R, Quorum Q → Quorum R → ∃ q, Q q ∧ R q)
    {s : TrimAgreement.State P (Trim P)} (a : TrimAgreement.Reachable Quorum (Computed n st) s)
    {p q : P} {t u : Trim P} (hp : s.acted p t) (hq : s.acted q u) :
    finalLog n t.counts (st.delivered p) = finalLog n u.counts (st.delivered q) ∧
    (∀ r, List.range (st.delivered r) <+: finalLog n t.counts (st.delivered p)) ∧
    (∀ k, k ∈ finalLog n t.counts (st.delivered p) → ∀ m, ¬ t.failed m → includes n (st.received m) k = true) ∧
    (finalLog n t.counts (st.delivered p)).Pairwise (· < ·) := by
  obtain rfl := TrimAgreement.agreement intersect a hp hq
  obtain ⟨b, hb, _⟩ := TrimAgreement.acted_final a p t hp
  have c := TrimAgreement.values_fresh a b t hb
  have eq := fun r => finalLog_eq hn (delivered_included hn h c r)
  refine ⟨by rw [eq p, eq q], fun r => ?_, fun k hk m hm => ?_, ?_⟩
  · rw [eq p, ← eq r]; exact List.prefix_append _ _
  · rw [eq p, List.mem_filter] at hk
    have := (c.2 (k % n) (Nat.mod_lt k hn)).1 m hm
    have := hk.2
    unfold includes at *; simp at *; omega
  · rw [eq p]; exact List.Pairwise.filter _ List.pairwise_lt_range
end Multicast

