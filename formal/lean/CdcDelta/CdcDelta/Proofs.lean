import CdcDelta.Model

namespace CdcDelta

variable {α κ ι : Type} [DecidableEq κ] [DecidableEq ι]

deriving instance DecidableEq for Except

theorem keepLast_cons (key : α → κ) (x : α) (xs : List α) :
    keepLast key (x :: xs) =
      if key x ∈ xs.map key then keepLast key xs else x :: keepLast key xs := rfl

theorem mem_of_mem_keepLast (key : α → κ) {x : α} :
    ∀ {l : List α}, x ∈ keepLast key l → x ∈ l
  | [], h => by simp [keepLast] at h
  | y :: ys, h => by
    unfold keepLast at h
    split at h
    · exact List.mem_cons_of_mem _ (mem_of_mem_keepLast key h)
    · rcases List.mem_cons.mp h with rfl | h
      · exact List.mem_cons_self
      · exact List.mem_cons_of_mem _ (mem_of_mem_keepLast key h)

theorem keepLast_keys_nodup (key : α → κ) :
    ∀ l : List α, ((keepLast key l).map key).Nodup
  | [] => by simp [keepLast]
  | y :: ys => by
    unfold keepLast
    split
    · exact keepLast_keys_nodup key ys
    · rename_i h
      rw [List.map_cons, List.nodup_cons]
      refine ⟨fun hm => h ?_, keepLast_keys_nodup key ys⟩
      obtain ⟨x, hx, hk⟩ := List.mem_map.mp hm
      exact List.mem_map.mpr ⟨x, mem_of_mem_keepLast key hx, hk⟩

theorem keepLast_filter (key : α → κ) (p : κ → Bool) :
    ∀ l : List α,
      keepLast key (l.filter (fun a => p (key a))) =
        (keepLast key l).filter (fun a => p (key a))
  | [] => by simp [keepLast]
  | y :: ys => by
    have ih := keepLast_filter key p ys
    cases hp : p (key y)
    · rw [List.filter_cons_of_neg (by simp [hp]), ih]
      conv => rhs; unfold keepLast
      split
      · rfl
      · rw [List.filter_cons_of_neg (by simp [hp])]
    · have hm : key y ∈ (ys.filter (fun a => p (key a))).map key ↔ key y ∈ ys.map key := by
        simp only [List.mem_map, List.mem_filter]
        constructor
        · rintro ⟨x, ⟨hx, _⟩, hk⟩
          exact ⟨x, hx, hk⟩
        · rintro ⟨x, hx, hk⟩
          exact ⟨x, ⟨hx, by rw [hk, hp]⟩, hk⟩
      rw [List.filter_cons_of_pos (by simp [hp])]
      unfold keepLast
      by_cases h : key y ∈ ys.map key
      · rw [ite_eq_left (hm.mpr h), ite_eq_left h, ih]
      · rw [ite_eq_right (fun c => h (hm.mp c)), ite_eq_right h,
          List.filter_cons_of_pos (by simp [hp]), ih]

theorem keepLast_append (key : α → κ) (b : List α) :
    ∀ a : List α, (∀ x ∈ a, key x ∉ b.map key) →
      keepLast key (a ++ b) = keepLast key a ++ keepLast key b
  | [], _ => by simp [keepLast]
  | y :: ys, h => by
    have ih := keepLast_append key b ys (fun x hx => h x (List.mem_cons_of_mem _ hx))
    have hy := h y List.mem_cons_self
    have hm : key y ∈ (ys ++ b).map key ↔ key y ∈ ys.map key := by
      rw [List.map_append, List.mem_append]
      exact ⟨fun c => c.resolve_right hy, Or.inl⟩
    rw [List.cons_append, keepLast_cons, keepLast_cons]
    by_cases c : key y ∈ ys.map key
    · rw [ite_eq_left (hm.mpr c), ite_eq_left c, ih]
    · rw [ite_eq_right (fun x => c (hm.mp x)), ite_eq_right c, ih, List.cons_append]

theorem mem_touched_compact (key : α → κ) (d1 d2 : Delta α) (k : κ) :
    k ∈ touched key (compact key d1 d2) ↔ k ∈ touched key d1 ∨ k ∈ touched key d2 := by
  simp only [touched, compact, List.map_append, List.mem_append, List.mem_map,
    List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro (⟨e, ⟨he, _⟩, hk⟩ | h)
    · exact Or.inl ⟨e, he, hk⟩
    · exact Or.inr h
  · rintro (⟨e, he, hk⟩ | h)
    · by_cases c : ∃ f, f ∈ d2 ∧ key f.2 = k
      · exact Or.inr c
      · exact Or.inl ⟨e, ⟨he, hk ▸ c⟩, hk⟩
    · exact Or.inr h

omit [DecidableEq κ] in
theorem mem_deleted (key : α → κ) (d : Delta α) (k : κ) :
    k ∈ deleted key d ↔ ∃ a, (Op.D, a) ∈ d ∧ key a = k := by
  simp only [deleted, touched, List.mem_map, List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro ⟨⟨op, a⟩, ⟨he, rfl⟩, hk⟩
    exact ⟨a, he, hk⟩
  · rintro ⟨a, he, hk⟩
    exact ⟨(.D, a), ⟨he, rfl⟩, hk⟩

theorem mem_touched_of_mem_lastWrites (key : α → κ) {d : Delta α} {a : α}
    (h : a ∈ lastWrites key d) : key a ∈ touched key d := by
  obtain ⟨e, he, rfl⟩ := List.mem_map.mp h
  have hd := (List.mem_filter.mp (mem_of_mem_keepLast _ he)).1
  exact List.mem_map.mpr ⟨e, hd, rfl⟩

theorem lastWrites_compact (key : α → κ) (d1 d2 : Delta α) :
    lastWrites key (compact key d1 d2) =
      (lastWrites key d1).filter (fun a => decide (key a ∉ touched key d2)) ++
        lastWrites key d2 := by
  have swap :
      (d1.filter (fun e => decide (key e.2 ∉ touched key d2))).filter
          (fun e => decide (e.1 ≠ .D)) =
        (d1.filter (fun e => decide (e.1 ≠ .D))).filter
          (fun e => decide (key e.2 ∉ touched key d2)) := by
    simp only [List.filter_filter, Bool.and_comm]
  unfold lastWrites compact
  rw [List.filter_append, swap, keepLast_append, List.map_append,
    keepLast_filter (fun e : Op × α => key e.2) (fun k => decide (k ∉ touched key d2)),
    List.filter_map]
  · rfl
  · intro x hx hm
    have hx2 := of_decide_eq_true (List.mem_filter.mp hx).2
    obtain ⟨y, hy, hk⟩ := List.mem_map.mp hm
    exact hx2 (List.mem_map.mpr ⟨y, (List.mem_filter.mp hy).1, hk⟩)

theorem upserts_compact (key : α → κ) (d1 d2 : Delta α) :
    upserts key (compact key d1 d2) =
      (upserts key d1).filter (fun a => decide (key a ∉ touched key d2)) ++
        upserts key d2 := by
  have del : ∀ k, k ∈ deleted key (compact key d1 d2) ↔
      (k ∈ deleted key d1 ∧ k ∉ touched key d2) ∨ k ∈ deleted key d2 := by
    intro k
    simp only [mem_deleted, compact, List.mem_append, List.mem_filter, decide_eq_true_eq]
    constructor
    · rintro ⟨a, ⟨h, hn⟩ | h, rfl⟩
      · exact Or.inl ⟨⟨a, h, rfl⟩, hn⟩
      · exact Or.inr ⟨a, h, rfl⟩
    · rintro (⟨⟨a, h, rfl⟩, hn⟩ | ⟨a, h, rfl⟩)
      · exact ⟨a, Or.inl ⟨h, hn⟩, rfl⟩
      · exact ⟨a, Or.inr h, rfl⟩
  unfold upserts
  rw [lastWrites_compact, List.filter_append, List.filter_filter, List.filter_filter]
  congr 1
  · apply List.filter_congr
    intro a _
    rw [Bool.eq_iff_iff]
    simp only [Bool.and_eq_true, decide_eq_true_eq, del]
    constructor
    · rintro ⟨h, hn⟩
      exact ⟨hn, fun c => h (Or.inl ⟨c, hn⟩)⟩
    · rintro ⟨hn, h⟩
      refine ⟨fun c => ?_, hn⟩
      rcases c with ⟨c, _⟩ | c
      · exact h c
      · obtain ⟨b, hb, hk⟩ := (mem_deleted key d2 _).mp c
        exact hn (List.mem_map.mpr ⟨(.D, b), hb, hk⟩)
  · apply List.filter_congr
    intro a ha
    have h2 := mem_touched_of_mem_lastWrites key ha
    rw [Bool.eq_iff_iff]
    simp only [decide_eq_true_eq, del]
    exact ⟨fun h c => h (Or.inr c), fun h c => c.elim (fun x => x.2 h2) h⟩

/-- Holds for any state and any deltas: no uniqueness hypothesis is needed. -/
theorem apply_compact (key : α → κ) (s : List α) (d1 d2 : Delta α) :
    applyDelta key (applyDelta key s d1) d2 = applyDelta key s (compact key d1 d2) := by
  unfold applyDelta
  rw [upserts_compact, List.filter_append, List.filter_filter, List.append_assoc]
  congr 1
  apply List.filter_congr
  intro a _
  rw [Bool.eq_iff_iff]
  simp only [Bool.and_eq_true, decide_eq_true_eq, mem_touched_compact, not_or, and_comm]

theorem upserts_keys_nodup (key : α → κ) (d : Delta α) : ((upserts key d).map key).Nodup := by
  refine (List.filter_sublist.map key).nodup ?_
  simpa [lastWrites, Function.comp_def] using
    keepLast_keys_nodup (fun e : Op × α => key e.2) (d.filter (fun e => decide (e.1 ≠ .D)))

theorem apply_keys_nodup (key : α → κ) (s : List α) (d : Delta α)
    (h : (s.map key).Nodup) : ((applyDelta key s d).map key).Nodup := by
  unfold applyDelta
  rw [List.map_append, List.nodup_append]
  refine ⟨(List.filter_sublist.map key).nodup h, upserts_keys_nodup key d, ?_⟩
  intro k hk k' hk' e
  obtain ⟨a, ha, rfl⟩ := List.mem_map.mp hk
  obtain ⟨b, hb, rfl⟩ := List.mem_map.mp hk'
  have hn := of_decide_eq_true (List.mem_filter.mp ha).2
  exact hn (e ▸ mem_touched_of_mem_lastWrites key (List.mem_filter.mp hb).1)

theorem delete_wins (key : α → κ) (s : List α) (d : Delta α) (a : α) (h : (Op.D, a) ∈ d) :
    key a ∉ (applyDelta key s d).map key := by
  intro hm
  obtain ⟨b, hb, hk⟩ := List.mem_map.mp hm
  rcases List.mem_append.mp hb with hb | hb
  · have hn := of_decide_eq_true (List.mem_filter.mp hb).2
    exact hn (hk ▸ List.mem_map.mpr ⟨(.D, a), h, rfl⟩)
  · have hn := of_decide_eq_true (List.mem_filter.mp hb).2
    exact hn (hk ▸ (mem_deleted key d _).mpr ⟨a, h, rfl⟩)

omit [DecidableEq κ] in
theorem eq_of_keys_nodup (key : α → κ) {a b : α} :
    ∀ {l : List α}, (l.map key).Nodup → a ∈ l → b ∈ l → key a = key b → a = b
  | [], _, ha, _, _ => by cases ha
  | x :: xs, h, ha, hb, e => by
    rw [List.map_cons, List.nodup_cons] at h
    cases ha with
    | head =>
      cases hb with
      | head => rfl
      | tail _ hb => exact absurd (List.mem_map.mpr ⟨b, hb, e.symm⟩) h.1
    | tail _ ha =>
      cases hb with
      | head => exact absurd (List.mem_map.mpr ⟨a, ha, e⟩) h.1
      | tail _ hb => exact eq_of_keys_nodup key h.2 ha hb e

/-- The last `I`/`U` of a key with no `D` is in the output, and is the only row of that key. -/
theorem last_upsert_wins (key : α → κ) (s : List α) (pre post : Delta α) (op : Op) (a : α)
    (hop : op ≠ .D) (hlast : key a ∉ touched key post)
    (hdel : key a ∉ deleted key (pre ++ (op, a) :: post)) :
    a ∈ applyDelta key s (pre ++ (op, a) :: post) ∧
      ∀ b ∈ applyDelta key s (pre ++ (op, a) :: post), key b = key a → b = a := by
  suffices won : a ∈ upserts key (pre ++ (op, a) :: post) by
    refine ⟨List.mem_append_right _ won, fun b hb e => ?_⟩
    rcases List.mem_append.mp hb with hb | hb
    · have hn := of_decide_eq_true (List.mem_filter.mp hb).2
      exact absurd (e ▸ List.mem_map.mpr ⟨(op, a), by simp, rfl⟩) hn
    · exact eq_of_keys_nodup key (upserts_keys_nodup key _) hb won e
  refine List.mem_filter.mpr ⟨?_, decide_eq_true hdel⟩
  refine List.mem_map.mpr ⟨(op, a), ?_, rfl⟩
  have keeps : ∀ l : List (Op × α),
      (op, a) ∈ keepLast (fun e => key e.2)
        (l ++ (op, a) :: post.filter (fun e => decide (e.1 ≠ .D))) := by
    intro l
    induction l with
    | nil =>
      have : key a ∉ (post.filter (fun e => decide (e.1 ≠ .D))).map (fun e => key e.2) := by
        intro c
        obtain ⟨y, hy, hk⟩ := List.mem_map.mp c
        exact hlast (List.mem_map.mpr ⟨y, (List.mem_filter.mp hy).1, hk⟩)
      rw [List.nil_append, keepLast, ite_eq_right this]
      exact List.mem_cons_self
    | cons x xs ih =>
      rw [List.cons_append, keepLast]
      split
      · exact ih
      · exact List.mem_cons_of_mem _ ih
  rw [List.filter_append, List.filter_cons_of_pos (by simpa using hop)]
  exact keeps _

theorem guarded_ok (identity : α → ι) (key : α → κ) {s next : List α} {d : Delta α}
    (h : guarded identity key s d = .ok next) :
    next = applyDelta key s d ∧ deltaRows identity d = 0 := by
  unfold guarded at h
  split at h
  · rename_i c
    exact ⟨(Except.ok.inj h).symm, c.1⟩
  · cases h

/-- An accepted delta repeats no identity, so D-wins and last-wins never decide in CNES_LOCAL. -/
theorem accepted_delta_nodup (identity : α → ι) (key : α → κ) {s next : List α} {d : Delta α}
    (h : guarded identity key s d = .ok next) : (touched identity d).Nodup := by
  have zero := (guarded_ok identity key h).2
  rw [List.nodup_iff_count]
  intro i
  refine Nat.le_of_not_lt (fun c => ?_)
  have mem : i ∈ touched identity d := List.count_pos_iff.mp (by omega)
  exact List.countP_eq_zero.mp zero i mem (decide_eq_true c)

theorem guarded_chain_eq_compact (identity : α → ι) (key : α → κ) {s s1 s2 : List α}
    {d1 d2 : Delta α} (h1 : guarded identity key s d1 = .ok s1)
    (h2 : guarded identity key s1 d2 = .ok s2) :
    s2 = applyDelta key s (compact key d1 d2) := by
  rw [(guarded_ok identity key h2).1, (guarded_ok identity key h1).1, apply_compact]

/-- Plain concatenation is not a compaction: the earlier D would beat the later I. -/
theorem concat_is_not_compaction :
    applyDelta id (applyDelta id [0] [(.D, 0)]) [(.I, 0)] ≠
      applyDelta id [0] ([(.D, 0)] ++ [(.I, 0)]) := by decide

/-- D then I is accepted delta by delta, but its compaction is refused. -/
theorem guard_rejects_compaction :
    guardedReplay id id 1 [0] [[(.D, 0)], [(.I, 0)]] = .ok [0] ∧
      guarded id id [0] (compact id [(.D, 0)] [(.I, 0)]) = .error (0, 1) := by decide

/-- Without unique keys in the base, the output keys are not unique either. -/
theorem untouched_duplicate_survives :
    ¬ ((applyDelta id [0, 0] [(.I, 1)]).map id).Nodup := by decide

end CdcDelta
