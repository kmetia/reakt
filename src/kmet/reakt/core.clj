(ns kmet.reakt.core
  "Standalone reactive engine: a Babashka port of reagent.ratom's semantics
   — auto-dependency-discovering reactions, cursors, batching — with plain
   clojure.lang.Atoms as first-class inputs. Generic by design: no terminal,
   rendering, or component concepts; a host layer may bind *tracking-scope*
   and *on-tracked-read* for render-body caching, drain flush! on its wake
   cadence, and register an enqueue hook so a dirty reaction wakes the host.

   There is no custom atom type: Babashka seals IWatchable/IReset/IRef away
   from pure-source implementations, so a drop-in RAtom cannot exist.
   Dependency capture rides the deref funnel instead — tracked-deref, which
   records into BOTH capture frames: the render-body tracking scope
   (*tracking-scope*, bound by a tracking-scope binder) and any running
   reaction (*reaction-frame*). Reactions and cursors are reify'd IDeref refs carrying
   their own watcher registries; they record themselves into an enclosing
   reaction from their own deref, and are watched/disposed through
   watch-ref/unwatch-ref (core add-watch cannot take them — they are not
   IRefs).

   A reaction is kept alive by its derefers, never by its dependencies: dep
   watches are registered through kmet.reakt.weak against the reaction (the
   handler captures the registry key only, never the reaction), so an
   unreachable reaction is collected and the next sweep unsubscribes its dep
   watches. Owned liveness is the flip side — a reaction
   nothing derefs could never be invalidated usefully — so weak holders that
   cache validated reactions pin them.

   Coverage contract: tracked reads are explicit tracked-deref calls and
   nested reaction/cursor derefs (automatic); bodies lexically rewritten with
   rewrite-derefs (such as reaction or a host render macro) get the same. A
   bare @plain-atom inside a hand-written body is untracked — correct under
   the batched fallback, just not narrow.

   Scheduling: a reaction whose deps change (by =) is marked dirty and
   ENQUEUED; flush! drains the queue and runs each dirty reaction exactly
   once per pass. Deref OUTSIDE any reaction settles the queue first and
   always answers with the CURRENT value (Reagent's non-reactive deref:
   flush, then inline-run when dirty) — the queued path exists purely for
   dep-change re-runs between frames.

   Thread model: dependency writes may arrive on any thread (dep watches
   enqueue and wake hooks run on the mutator's thread). Reader/drainer entry
   points — deref, flush!, force-run!, dispose! — are serialized by
   engine-lock, so a second reader waits instead of observing a :busy
   reaction mid-run. Dependency writes and enqueue hooks stay lock-free; a
   reaction body must not block waiting on another thread that reads a
   reaction (engine-lock is held across the body).

   Examined against reagent.ratom (2.0.1) and rum's derived-atom/cursor
   (battle-tested references, ~/src/cvstree/). Adopted from them: sticky
   caught errors (a failed body's exception is rethrown by derefs without
   re-execution; force-run! retries; the next dep change clears it), callback
   callback scheduling (:auto-run? fn), manual-track
   value caching, last-watcher auto-dispose for manual reactions, and force-run!
   flushing the queue first. One deliberate deviation from current Reagent:
   plain reactions re-run QUEUED at the loop's flush, not synchronously in the
   watch handler — coalescing matters at streaming write rates.

   Failures and disposal are not value changes: watchers fire only when a
   reaction's output value changes, so dependents of a failed or disposed ref
   are not auto-invalidated. Retry a failed reaction with force-run! (or a
   dep change); each owner disposes the refs it created.

   Writable cursors (writable-cursor) are read-only cursors plus a write
   path: reads track exactly like a cursor's, cursor-reset!/cursor-swap!
   write back through the source (=-gated, nested lenses composing), and a
   disposed lens refuses writes instead of writing back from the dead."
  (:refer-clojure :exclude [derive])
  (:require [kmet.reakt.report :as report]
            [kmet.reakt.weak :as weak]))

;; ═══════════════════════════════════════════════════════════════════════════
;; Context
;; ═══════════════════════════════════════════════════════════════════════════

(def ^:dynamic *tracking-scope*
  "During a tracking scope, [ATOMS RX]: the two capture buckets a cache
   layer builds its cache from, each an atom of a map — ATOMS is {ref value}
   for plain IRefs, RX is {ref value} for library refs. tracked-deref files
   each read into the bucket ref-kind selects. Bound by the host's
   tracking-scope binder around body execution; nil outside one."
  nil)

(def ^:dynamic *on-tracked-read*
  "Called with each trackable REF and its kind (:plain or :rx) just before
   tracked-deref derefs it inside a tracking scope. A tracking-scope binder
   typically installs a :plain ref's watch there, so a write landing between
   the read and the body's end cannot be lost; a :rx watch stays a post-body
   job, because a reaction's own derive fires its watchers and would
   invalidate the pass that just read it. Nil outside a tracking scope. A
   var of its own, not a third slot in *tracking-scope*: that shape stays
   [ATOMS RX] for binders that destructure it."
  nil)

(def ^:dynamic *reaction-frame*
  "The running reaction's capture frame ({:pending (atom []) :self ref}) —
   pending is a vector of [ref value] pairs in first-read order — bound around
   reaction bodies below. nil outside one."
  nil)

(defn in-reaction?
  "True when called inside a running reaction body (derefs here become
   tracked dependencies of that reaction)."
  []
  (some? *reaction-frame*))

(defn- report-error!
  "Report a handled error from a watch/callback edge without disturbing the
   writer or sibling callbacks."
  [label e]
  (report/report! (str "kmet.reakt.core " label) e))

(defn register-error-hook!
  "Install F as OWNER's handled-error hook, replacing OWNER's previous hook.
   F receives {:label LABEL :error THROWABLE} for handled failures in watches,
   enqueue hooks, auto-run callbacks, disposers and weak on-dead fns. It runs
   on the reporting thread, isolated from sibling hooks; with no hooks
   installed errors fall back to *err*. Call unregister-error-hook! with OWNER
   on stop."
  [owner f]
  (report/register-error-hook! owner f))

(defn unregister-error-hook!
  "Remove OWNER's handled-error hook. A no-op when OWNER has none."
  [owner]
  (report/unregister-error-hook! owner))

;; ═══════════════════════════════════════════════════════════════════════════
;; Universal watching — plain atoms take the core path, library refs the
;; internal registry (SCI exposes no IWatchable implementation to hook)
;; ═══════════════════════════════════════════════════════════════════════════

(defprotocol RXRef
  "Internal surface of this library's refs (reactions, cursors).
   Plain atoms are watched through core add-watch; these refs are not IRefs,
   so they carry their own watcher registry. Not for external use — go
   through watch-ref/unwatch-ref, force-run!, dispose!."
  (-add-watch [this key f] "Register watcher F under KEY.")
  (-remove-watch [this key] "Drop the watcher under KEY.")
  (-cell [this] "The internal state atom.")
  (-dispose [this] "Kill the ref: unwatch deps, purge from the queue.")
  (-force-run [this] "Bring the ref current without going through deref."))

(defn reaction?
  "True for the library's own refs (reactions, cursors)."
  [ref]
  (satisfies? RXRef ref))

(defn- ref-kind
  "Classify REF for dependency capture: :plain (IRef instances — plain
   atoms, vars; core add-watch works), :rx (library reactive refs —
   reactions, cursors; watched through RXRef), or nil (volatiles and delays
   can't take watches and are never tracked). The kind selects the
   *tracking-scope* bucket the read lands in, so one classification here
   serves every capture frame — tracking-scope consumers use the buckets as-is.

   IRef stays first on both hosts: the common value is a plain atom, which
   short-circuits on one class check, while RXRef-first pays the class
   check after its protocol miss."
  [ref]
  (cond
    (instance? clojure.lang.IRef ref) :plain
    (satisfies? RXRef ref) :rx
    :else nil))

(defn trackable-ref?
  "True when REF can be a tracked dependency: an IRef (plain atom, var) or
   a library reactive ref (reaction, cursor) — see ref-kind."
  [ref]
  (some? (ref-kind ref)))

(defn record-dep!
  "Record REF — with the FIRST VALUE the body read — in the active reaction's
   pending-dependency capture, if a reaction is running. Called from
   tracked-deref; reactions and cursors additionally record themselves from
   their own deref implementations. Entries are a vector of [ref value] pairs
   in first-read order, matched by identity, so diffing never hashes a
   reify'd ref and the unchanged-deps fast path sees deref order. A repeated
   read keeps the first value, so a write landing between two reads in one
   body still fails the post-run staleness check (run-sync!) and forces a
   re-run. The value is what that check compares against REF's current value:
   a dep written between this read and the watch registration would otherwise
   be lost — add-watch never replays, and nothing was watching yet (callers
   mutate app state from futures, timers and agent events)."
  [ref value]
  (when-some [{:keys [pending self]} *reaction-frame*]
    (when-not (identical? self ref)
      (swap! pending
             (fn [deps]
               (let [i (loop [i 0]
                         (if (>= i (count deps))
                           -1
                           (if (identical? (first (nth deps i)) ref)
                             i
                             (recur (inc i)))))]
                 (if (neg? i)
                   (conj deps [ref value])
                   deps))))))
  nil)

(defn tracked-deref
  "Deref wrapper recording REF in every active capture frame: the tracking
   scope (*tracking-scope*, when one is bound — the read lands in the bucket
   ref-kind selects) and the running reaction (*reaction-frame*). Trackable
   refs (plain atoms/vars and library reactions/cursors, see ref-kind) are
   registered as dependencies; volatiles and delays can't take watches and
   are skipped (read but never registered, here or in a running reaction).
   This is the entry point for reactive reads outside reaction bodies and
   for macro-rewritten @ / (deref x) forms (see rewrite-derefs).

   Classified once per call and shared by both capture frames, and
   *on-tracked-read* (when bound alongside a tracking scope) runs BEFORE the
   deref, with the kind: a dependency watch installed at the read cannot miss
   a write that lands between the read and a post-body registration."
  [ref]
  (let [kind (ref-kind ref)]
    ;; Install-then-read: a write in the window fires the watch the hook just
    ;; installed, and the read below already sees the new value.
    (when (and kind *tracking-scope* *on-tracked-read*)
      (*on-tracked-read* ref kind))
    (let [v (deref ref)]
      (when kind
        ;; Record the read in the tracking scope when one is bound, then in
        ;; the running reaction (record-dep! no-ops without one).
        (when-some [[atoms rx] *tracking-scope*]
          (case kind
            :plain (swap! atoms assoc ref v)
            :rx (swap! rx assoc ref v)))
        (record-dep! ref v))
      v)))

(defn add-on-dispose!
  "Register F to run when R is disposed; F receives R (Reagent's
   add-on-dispose!). Runs after R is inert — deps unwatched, queue purged."
  [r f]
  (when (reaction? r)
    (swap! (-cell r) update :on-dispose (fnil conj []) f))
  r)

(defn watch-ref
  "add-watch for any reactive ref: plain atoms go through
   clojure.core/add-watch, library refs (reactions, cursors) through their
   internal registry. F receives (key ref old-val new-val) either way.
   A watch does not keep a library ref alive: hold the reaction yourself (a
   var, a store, a cache entry) or it is collected and the next sweep drops
   both its weak-registry entry and its dep watches."
  [ref key f]
  (if (reaction? ref)
    (-add-watch ref key f)
    (add-watch ref key f)))

(defn unwatch-ref
  "remove-watch counterpart of watch-ref."
  [ref key]
  (if (reaction? ref)
    (-remove-watch ref key)
    (remove-watch ref key)))

;; ═══════════════════════════════════════════════════════════════════════════
;; Batch queue — drained by flush!
;; ═══════════════════════════════════════════════════════════════════════════

(def ^:private max-rounds 100)

(defonce ^:private queue (atom []))

(defonce ^:private flushing? (atom false))

(defonce ^:private engine-lock
  ;; Serializes reader/drainer entry points (flush!, reaction deref,
  ;; force-run!, dispose!): a second reader waits instead of observing :busy
  ;; mid-run or returning while another drain is in progress. Reentrant for
  ;; nested reads on the same thread; dependency writes stay lock-free.
  (Object.))

(defonce ^:private enqueue-hooks (atom {}))

(defn register-enqueue-hook!
  "Install F as OWNER's batch-queue wake hook: called (on the mutating thread)
   when a reaction is newly ENQUEUED, so an event-driven host can wake its
   frame loop and drain the batch — without it, a derived ref's re-run waits
   for the host's own flush cadence. OWNER is any stable token identifying
   the host; replaces OWNER's previous hook. Call unregister-enqueue-hook!
   with the same OWNER on stop. Runs inside a dep watch: a failure is logged
   and swallowed, never thrown into the write that dirtied the dep."
  [owner f]
  (swap! enqueue-hooks assoc owner f)
  nil)

(defn unregister-enqueue-hook!
  "Remove OWNER's batch-queue wake hook. A no-op when OWNER has none."
  [owner]
  (swap! enqueue-hooks dissoc owner)
  nil)

(defn- notify-enqueued!
  "Run every registered enqueue hook, isolated: hooks fire on the MUTATOR's
   thread, inside a watch, and must not disturb the write that dirtied a dep."
  []
  (doseq [f (vals @enqueue-hooks)]
    (try
      (f)
      (catch Throwable e
        (report-error! "enqueue hook" e))))
  nil)

(defn- enqueue!
  "Add R to the batch queue unless it is already waiting — N invalidations
   between frames collapse into one run — and wake the host once per newly
   queued reaction. The waiting flag lives in R's cell (:queued?), set
   atomically with the dirty state and cleared when the entry leaves the
   queue (a flush drains or skips it, discard-queued!, dispose!), so the
   dedup is O(1) and a mid-run enqueue cannot double-append. A write
   while the body runs just marks :dirty; run-sync! settles it inline (or
   requeues it after a failure). Disposed reactions are ignored."
  [r]
  (let [c (-cell r)
        added? (volatile! false)]
    (swap! c (fn [m]
               (cond
                 (= :disposed (:state m)) m
                 ;; A running reaction settles mid-run dirt inline in
                 ;; run-sync!; a queued one already has its entry.
                 (or (:queued? m) (= :busy (:state m)))
                 (assoc m :state :dirty :caught nil)
                 :else (do (vreset! added? true)
                           (assoc m :state :dirty :caught nil :queued? true)))))
    (when @added?
      (swap! queue conj r)
      (notify-enqueued!)))
  nil)

(defn- mark-dirty-for-callback!
  "Atomically mark CELL :dirty and return true when it was neither :dirty
   nor :disposed, so the caller should invoke the :auto-run? callback."
  [cell]
  (let [notify? (volatile! false)]
    (swap! cell (fn [{:keys [state] :as m}]
                  (if (or (= :disposed state) (= :dirty state))
                    m
                    (do (vreset! notify? true)
                        (assoc m :state :dirty :caught nil)))))
    @notify?))

(defn- schedule-callback!
  "Mark R dirty and invoke its :auto-run? callback when it was not already
   dirty; callback failures are logged, never thrown into the caller."
  [r cell auto-run?]
  (when (mark-dirty-for-callback! cell)
    (try
      (auto-run? r)
      (catch Throwable e
        (report-error! "auto-run? callback" e)))))

(defn- take-batch!
  "Atomically remove and return everything currently queued."
  ;; swap! returns the NEW value, so capture the old one inside the swap fn.
  []
  (let [captured (volatile! nil)]
    (swap! queue (fn [q]
                   (vreset! captured q)
                   []))
    @captured))

(defn queued-count
  "Number of reactions waiting in the batch queue (tests, debug counters)."
  []
  (count @queue))

(defn live-reaction-count
  "Live reactions in the weak registry (tests and guards): reactions whose
   subject is still reachable. Dead-but-unswept entries are excluded.
   Other consumers can share the registry with different payload shapes and
   count their entries with weak/live-count."
  []
  (weak/live-count (fn [payload] (contains? payload :rx-watch-key))))

(defn discard-queued!
  "Teardown-only: drop every queued reaction without running it, so a mode
   that stops mid-batch does not keep the queue (and the closures a queued
   reaction reaches) alive. Clears each dropped reaction's :queued? flag so a
   later dep change can enqueue it again. Never runs bodies; the next host
   starts from an empty queue."
  []
  (locking engine-lock
    (let [batch (take-batch!)]
      (doseq [r batch]
        (swap! (-cell r) dissoc :queued?))
      nil)))

(defn flush!
  "Drain the batch queue: bring every queued reaction current, repeating
   until empty (one reaction's run may dirty another — chained updates
   settle within one flush). Throws when the queue does not settle within
   max-rounds passes (cyclic reactions). A throwing reaction surfaces its
   error AFTER the batch finished draining — the rest of the batch still
   runs, so no reaction is left dirty but dequeued. Additional reaction
   errors in the same batch are reported through the error hooks/fallback.
   Reactions dirtied by batch entries running later stay queued and settle
   at the next flush. Reentrant calls are no-ops; the outer drain wins. An
   empty queue short-circuits before the CAS: non-reactive derefs settle the
   queue on every read (reaction deref-fn), and the empty case is the common
   one — the swap machinery must not be its price. A weak subscription sweep
   runs on every flush! call (one `.poll` when nothing died), so headless
   consumers that never drain from a host loop still reclaim collected
   subscribers even when the queue was empty. Serialized with other reader/drainer entry points
   through engine-lock."
  []
  (locking engine-lock
    (when (and (pos? (count @queue))
               (compare-and-set! flushing? false true))
      (try
        (loop [round 0]
          (let [batch (take-batch!)]
            (when (seq batch)
              ;; Run every entry even if one throws: the batch was already
              ;; dequeued, so bailing early would strand the rest dirty with
              ;; nothing to re-enqueue them. Reagent's _queued-run skip-clean
              ;; check lives here: entries whose state is already current
              ;; (settled synchronously earlier in this drain) don't re-run.
              (let [error (volatile! nil)]
                (doseq [r batch]
                  (try
                    ;; The entry has left the global queue; clear its membership
                    ;; flag before running or skipping so a mid-run enqueue appends once.
                    (let [state (:state (swap! (-cell r) dissoc :queued?))]
                      (when-not (#{:idle :failed} state)
                        (-force-run r)))
                    (catch Throwable e
                      (if @error
                        (report-error! "reaction run" e)
                        (vreset! error e)))))
                (when-some [e @error]
                  (throw e)))
              (when (> round max-rounds)
                (throw (ex-info "kmet.reakt.core: reaction queue did not settle (cyclic reactions?)"
                                {:rounds round})))
              (recur (inc round)))))
        (finally
          (reset! flushing? false))))
    ;; Outside the flushing? guard (on-dead only unwatches, so no re-entry);
    ;; sweep even when the queue was empty; keep the historical nil return.
    (weak/sweep!)
    nil))

;; ═══════════════════════════════════════════════════════════════════════════
;; Reaction
;; ═══════════════════════════════════════════════════════════════════════════

;; Cell states: :unrun (created, never executed) → :idle (cached value
;; valid) → :dirty (a dep changed; queued) → :busy (body running right now)
;; → :failed (body threw; :caught holds the ex, sticky until next change or
;; explicit force-run!). :disposed is terminal. Watches on the reaction itself live in the cell;
;; so does the dependency set (:watching).

;; ═══════════════════════════════════════════════════════════════════════════
;; Identity plumbing
;; ═══════════════════════════════════════════════════════════════════════════

;; Identity plumbing:
;; — our reify'd reactions/cursors are identity objects: two are never `=`,
;;   and structural equality dispatch is unreliable across hosts. Dep-set
;;   scans and the batch queue therefore use VECTOR + identical?, and a
;;   reaction's pending capture is a VECTOR of [ref value] pairs in
;;   first-read (deref) order.
;; — watch KEYS installed on plain atoms go through a record wrapper
;;   (structural hash/equals on a unique uid): an atom's internal watch map
;;   upgrades array-map→hash-map past 8 watchers, so the wrapper gives every
;;   subscription a stable portable key (per-message subscriptions).
(defrecord RxKey [uid])

(defn- identical-member?
  "True when COLL contains REF by identity."
  [coll ref]
  (boolean (some #(identical? % ref) coll)))

(defn- same-refs?
  "True when A and B hold the same refs in the same order, by identity —
   the unchanged-dependency fast path. A re-run that read the same refs in
   the same order pays one linear scan instead of the diff's O(n·m)
   membership scans and can skip the watch-set write entirely; the order is
   the first-read (deref) order, stable while the body's read path is."
  [a b]
  (let [n (count a)]
    (and (= n (count b))
         (loop [i 0]
           (if (= i n)
             true
             (and (identical? (nth a i) (nth b i))
                  (recur (inc i))))))))

(defn- extend-watching
  "EXISTING plus any ref in NEW not already present, preserving order."
  [existing new]
  (vec (concat existing
               (remove #(identical-member? existing %) new))))

(defn changed?
  "Reagent-style change gate: identical? fast path, structural = otherwise.
   Public because tests and engine extensions need the same gate."
  [a b]
  (not (or (identical? a b) (= a b))))

(defn- dep-changed?
  "True when DEP's current value differs from CAPTURED (the post-run
   staleness check; a deref failure counts as changed)."
  [dep captured]
  (try
    (changed? captured (deref dep))
    (catch Throwable _ true)))

(defn- pending-changed?
  "True when DEP's current value differs from the value recorded for it in
   the PENDING capture vector (missing entry counts as changed)."
  [pending dep]
  (if-let [entry (some (fn [entry]
                         (when (identical? (first entry) dep) entry))
                       pending)]
    (dep-changed? dep (second entry))
    true))

(defn- mark-run-failed!
  "Transition a :busy reaction cell to :failed with E, preserving queue
   membership and leaving a disposed cell untouched."
  [cell e]
  (swap! cell
         (fn [m]
           (if (= :disposed (:state m))
             m
             (assoc m :state :failed :caught e)))))

(defn make-reaction
  "Wrap F in a reaction: running it captures every tracked deref as a
   dependency; when a dependency changes by =, F is marked dirty and brought
   current at the next flush!. Watchers registered through watch-ref fire
   only when F's OUTPUT changes by =.
   Options:
     :auto-run? controls scheduling (Reagent's :auto-run):
       true  (default) — dep changes enqueue F for the next flush!;
               derefs outside a reaction always answer CURRENT (they
               settle the queue and sync-run unrun/dirty bodies)
       false — manual track: also enqueued on change (like Reagent); the
               first read runs it and later reads return the cached value
               until a change is flushed, and it disposes itself when its
               last watcher is removed
       ifn   — callback scheduling: the fn receives the reaction instead of
               any queueing — a host callback can invalidate a component/cache
               and request a frame
     :rerun-without-deps? (default false) — when a run collects NO tracked
       dependencies beyond :implicit-deps, leave the reaction :unrun so the
       next deref re-runs it (batched-mode fallback). This keeps bodies that
       read only UNTRACKED values (bare @plain-atom in a hand-written fn,
       static trees) never stale: they re-derive every pass exactly as
       pre-reaction code did, instead of caching once forever. A body with
       at least one real tracked dep is cached normally — mixed bodies must
       read their reactive inputs through tracked-deref/cursors/slices
       (coverage contract).
     :implicit-deps — collection of refs to ignore in the emptiness check
       (a framework's own seeded reads, e.g. its component props/tree)
     :on-dispose — fn receiving the reaction when it is disposed; installed
       like add-on-dispose! (which may add more)"
  ([f] (make-reaction f nil))
  ([f {:keys [auto-run? rerun-without-deps? implicit-deps on-dispose]
       :or {auto-run? true}}]
   ;; The closures below need the reaction VALUE they collectively
   ;; constitute, but r is only complete once the reify form evaluates;
   ;; every closure runs strictly later (watch callbacks, body runs), so
   ;; they read the finished value through this holder.
   (let [cell (atom {:f f :state :unrun :value nil :watching []
                     :watches {} :caught nil :queued? false
                     :auto-run? auto-run?
                     :on-dispose (if-some [od on-dispose] [od] [])})
         ;; set of the framework's own reads to ignore; (set nil) = #{}
         exempt? (set implicit-deps)
         self (atom nil)
         watch-key (RxKey. (gensym "rx"))
         ;; Weak-registry key: the dep watches and the
         ;; unsubscribe payload hang off the REACTION, but nothing on the dep
         ;; side may capture it — the handler below closes over this key
         ;; only and finds the live reaction through the registry.
         rx-key (gensym "rx")
         on-dead
         (fn [_k {:keys [rx-watch-key watching]}]
           ;; The reaction was collected: unsubscribe its dep watches. The
           ;; entry is already removed; the dead subject is never touched.
           (doseq [dep watching] (unwatch-ref dep rx-watch-key)))
         dep-handler
         (fn [_key _ref old new]
           ;; Reagent's _handle-change gate: identical fast path, structural
           ;; =, skip if already dirty or dead. A disposed reaction stays
           ;; dead: watches can still fire once after dispose (watch-fire
           ;; order vs the unwatch), and must not resurrect it. The body is
           ;; isolated — it runs on the MUTATOR's thread (any background
           ;; thread swapping app state), so a failure here must never
           ;; propagate into whoever wrote the dep.
           ;;
           ;; Key-only by construction: the reaction is resolved in
           ;; the weak registry when the watch fires, never captured.
           (try
             (when-let [r (weak/subject rx-key)]
               (let [c (-cell r)
                     {:keys [state auto-run?]} @c]
                 (when (and (changed? old new)
                            (not= :disposed state))
                   (if (fn? auto-run?)
                     (schedule-callback! r c auto-run?)
                     (enqueue! r)))))
             (catch Throwable e
               (report-error! "dep-handler" e))))
         update-watching!
         (fn [collected]
           ;; Set-diff (Reagent's _update-watching), identity-flavored:
           ;; watch newly-captured refs, unwatch refs this run stopped
           ;; reading. VECTOR + identical? — see Identity plumbing above.
           ;; Returns the newly watched refs: the caller compares their
           ;; current values against the ones captured as-read to close the
           ;; write-between-read-and-watch gap.
           ;;
           ;; Single writer for the dep set: the registry payload is the
           ;; record; the cell's :watching is its introspection mirror. The
           ;; payload is refreshed only when a dep was actually added or
           ;; dropped — an unconditional registry write per run is a
           ;; hot-path cost for nothing. The same-order fast path skips the
           ;; diff, the cell write and the registry write alike.
           (let [collected (vec collected)
                 {:keys [watching]} (weak/payload rx-key)
                 watching (or watching (:watching @cell))]
             (if (same-refs? watching collected)
               []
               (let [added (vec (remove #(identical-member? watching %) collected))
                     dropped (filter #(and (identical-member? watching %)
                                           (not (identical-member? collected %)))
                                     watching)]
                 (doseq [dep added]
                   (watch-ref dep watch-key dep-handler))
                 (doseq [dep dropped]
                   (unwatch-ref dep watch-key))
                 (swap! cell assoc :watching collected)
                 (when (or (seq added) (seq dropped))
                   (weak/register! rx-key @self
                                   {:rx-watch-key watch-key
                                    :watching collected}
                                   on-dead))
                 added))))
         run-sync!
         (fn []
           (loop [guard 0]
             (let [{:keys [state value] :as snap} @cell]
               (cond
                 (= :disposed state) nil
                 ;; Reentrant deref of R inside R's own body: hand back the
                 ;; value being replaced rather than recursing forever.
                 (= :busy state) value
                 (> guard max-rounds)
                 (throw (ex-info "kmet.reakt.core: reaction did not converge after repeated mid-run invalidation"
                                 {:rounds guard}))
                 :else
                 ;; Fresh re-check: dispose may have landed between the
                 ;; loop-top read and here — never execute a dead body.
                 (if (= :disposed (:state @cell))
                   nil
                   (let [_ (swap! cell assoc :state :busy)
                         ;; Mark BUSY before the body runs: a :dirty seen AFTER
                         ;; the pass can then only mean a dep was written while
                         ;; the body executed (mid-run invalidation), never the
                         ;; stale flag this run was started for.
                         pending (atom [])
                         result (try
                                  (binding [*reaction-frame* {:pending pending :self @self}]
                                    ((:f snap)))
                                  (catch Throwable e
                                    ;; Body threw: sticky failure unless the
                                    ;; dep set changed while the body ran (or a
                                    ;; newly read dep was written before its
                                    ;; watch was installed) — then keep R :dirty
                                    ;; and enqueue it so the invalidation is not
                                    ;; lost. Keep existing watches and add the
                                    ;; deps read before the throw so a first-run
                                    ;; failure can still recover. The waiting
                                    ;; flag stays as is: flush! cleared it before
                                    ;; this run, and a mid-run enqueue keeps it true,
                                    ;; so the trailing enqueue! does not append twice.
                                    (try
                                      (let [added (when-not (= :disposed (:state @cell))
                                                    (let [existing (or (:watching (weak/payload rx-key))
                                                                       (:watching @cell))]
                                                      (update-watching!
                                                       (extend-watching existing (mapv first @pending)))))
                                            read-stale? (some #(pending-changed? @pending %) added)
                                            [_ new] (swap-vals!
                                                     cell
                                                     (fn [m]
                                                       (cond
                                                         (= :disposed (:state m)) m
                                                         ;; Keep :dirty from a mid-run write, and requeue a stale
                                                         ;; failure unless a write already queued it.
                                                         (or (= :dirty (:state m)) read-stale?)
                                                         (assoc m :state :dirty :caught nil)
                                                         :else (assoc m :state :failed :caught e))))]
                                        (when (= :dirty (:state new))
                                          (enqueue! @self)))
                                      (catch Throwable wiring-e
                                        ;; Wiring failed while handling the body error: keep the body error as
                                        ;; the reaction's sticky failure, report the wiring failure, and rethrow.
                                        (mark-run-failed! cell e)
                                        (report-error! "run wiring" wiring-e)))
                                    (throw e)))
                         collected @pending]
                     ;; Disposed while the body ran: keep it dead — no watch
                     ;; re-registration, no value write, nothing observable.
                     (if (= :disposed (:state @cell))
                       nil
                       (let [next (try
                                    (let [added (update-watching! (mapv first collected))
                                          read-stale? (some #(pending-changed? collected %) added)
                                          [_ new] (swap-vals!
                                                   cell
                                                   (fn [m]
                                                    ;; :queued? is queue membership only; a flush cleared it before
                                                    ;; this run, so a mid-run enqueue stays true.
                                                     (assoc m :value result :caught nil
                                                            :state (cond
                                                                    ;; A dep written while the body ran, or
                                                                    ;; while the check above ran, left :dirty.
                                                                     (= :dirty (:state m)) :dirty
                                                                    ;; A dep written between its read in the
                                                                    ;; body and the watch registration just
                                                                    ;; above: add-watch never replays, so
                                                                    ;; nothing else catches it — re-read and
                                                                    ;; compare against the value as read.
                                                                     read-stale? :dirty
                                                                    ;; Batched fallback: nothing tracked was
                                                                    ;; read beyond the framework's own seeded
                                                                    ;; deps, so this cached value could never
                                                                    ;; be invalidated — re-run on next deref
                                                                    ;; instead of caching stale output.
                                                                     (and rerun-without-deps?
                                                                          (empty? (remove exempt?
                                                                                          (map first collected)))) :unrun
                                                                     :else :idle))))]
                                      new)
                                    (catch Throwable wiring-e
                                      (mark-run-failed! cell wiring-e)
                                      (throw wiring-e)))]
                         (when (changed? result value)
                           ;; Watcher isolation: a throwing watcher must not abort its siblings nor
                           ;; propagate into whatever thread triggered the change.
                           (doseq [[key fl] (:watches @cell)]
                             (try
                               (fl key @self value result)
                               (catch Throwable e
                                 (report-error! "watcher" e)))))
                         (if (= :dirty (:state next))
                           (recur (inc guard))
                           result)))))))))
         deref-fn
         (fn []
           (let [{:keys [state value caught]} @cell]
             (cond
               (= :disposed state) nil
               ;; Sticky failure: rethrow the captured error without
               ;; re-executing the body (Reagent's caught) — a read must
               ;; never re-run side effects. force-run! is the explicit retry.
               (some? caught) (throw caught)
               (= :busy state) value
               :else (do
                       ;; Non-reactive reads settle the queue FIRST (Reagent
                       ;; flushes on every non-reactive deref): upstream
                       ;; reactions dirtied since the last frame must be
                       ;; current before this ref answers, or chained reads
                       ;; see a stale slice. The flush may run THIS reaction
                       ;; too (it can sit queued), so re-read after.
                       (when (nil? *reaction-frame*)
                         (flush!))
                       (let [{:keys [state value caught]} @cell]
                         (cond
                           (= :disposed state) nil
                           (some? caught) (throw caught)
                           (= :busy state) value
                           ;; Cached-valid — plain reactions AND manual tracks
                           ;; hand back without running (Reagent's Track caches
                           ;; its inner reaction); an in-context parent reading
                           ;; a clean child must not force a redundant run.
                           (= :idle state) value
                           ;; Everything else runs synchronously: first reads
                           ;; anywhere (unrun — Reagent births reactions dirty),
                           ;; manual tracks' first read, dirty reactions. An
                           ;; in-context parent captured SELF just before (reify
                           ;; deref → record-dep!), so it tracks this ref.
                           :else (run-sync!)))))))
         r (reify
             RXRef
             (-add-watch [_ key fl]
               (locking engine-lock
                 (swap! cell assoc-in [:watches key] fl))
               _)
             (-remove-watch [_ key]
               ;; Reagent's GC hygiene: when a MANUAL reaction's last watcher
               ;; leaves, it disposes itself — its dep watches would otherwise
               ;; pin it (and them) forever. Plain/callback reactions keep
               ;; running; they are disposed explicitly. (Unlike Reagent,
               ;; dispose is TERMINAL — a dead reaction never resurrects on
               ;; deref — so anything driven by derefs or the auto-run
               ;; callback must not self-dispose here.)
               (locking engine-lock
                 (let [was (:watches @cell)]
                   (swap! cell update :watches dissoc key)
                   (when (and (seq was)
                              (empty? (:watches @cell))
                              (false? auto-run?))
                     (-dispose @self))))
               _)
             (-cell [_] cell)
             (-dispose [_]
               ;; Deterministic unsubscribe: the registry payload holds the
               ;; dep set (the cell mirror is the fallback when the entry is
               ;; already gone). unregister! removes the entry and returns
               ;; the payload; on-dead does not run on this path. The cell
               ;; transition is atomic so a second dispose (or a racing
               ;; enqueue) can neither resurrect nor re-fire disposers.
               (let [[old _] (swap-vals!
                              cell
                              (fn [m]
                                (if (= :disposed (:state m))
                                  m
                                  (assoc m :state :disposed :watching []
                                         :watches {} :value nil :caught nil
                                         :queued? false :on-dispose []
                                         :f nil :auto-run? nil))))]
                 (when-not (= :disposed (:state old))
                   (let [payload (weak/unregister! rx-key)]
                     (doseq [dep (or (:watching payload) (:watching old))]
                       (unwatch-ref dep watch-key)))
                   ;; Purge from the batch queue too: a disposed reaction must be
                   ;; fully inert immediately, not skipped-later (watch-fire order
                   ;; relative to dispose is arbitrary — without the purge its own
                   ;; dep-handler can enqueue it after it died).
                   (swap! queue (fn [q]
                                  (filterv (fn [x] (not (identical? x @self))) q)))
                   ;; Disposers fire last, once the reaction is fully inert;
                   ;; each receives the reaction (Reagent contract). Isolate
                   ;; one throwing disposer from the rest.
                   (doseq [f (:on-dispose old)]
                     (try
                       (f @self)
                       (catch Throwable t
                         (report-error! "on-dispose" t))))))
               nil)
             (-force-run [_]
               ;; Explicit recompute: retries through sticky failures, always
               ;; runs unless disposed. The queue's clean-skip lives in
               ;; flush!, not here.
               (locking engine-lock
                 (let [{:keys [state]} @cell]
                   (when-not (= :disposed state)
                     (run-sync!)))))
             clojure.lang.IDeref
             (deref [_]
               ;; Produce the value under our own frame, then record R as a
               ;; dependency of the ENCLOSING reaction, if one is running
               ;; (see the RXRef docstring).
               (locking engine-lock
                 (let [v (deref-fn)]
                   (record-dep! @self v)
                   v))))]
     (reset! self r)
     ;; Register LAST: the dep watches resolve the reaction through this
     ;; entry, so none may be installed before it exists — and the payload
     ;; must never reference the reaction, or the entry would root it.
     (weak/register! rx-key r {:rx-watch-key watch-key :watching []} on-dead)
     r)))

(defn reaction-state
  "Debugging introspection: {:state :value :watching} of R."
  [r]
  (let [{:keys [state value watching]} @(-cell r)]
    {:state state :value value :watching watching}))

(defn force-run!
  "Flush the batch queue (so upstream reactions are current), then bring R
   current synchronously — Reagent's run. Retries through sticky failures;
   manual tracks always recompute here (deref is the cached path)."
  [r]
  (locking engine-lock
    (flush!)
    (-force-run r)))

(defn invalidate!
  "Force R to re-run its body even though no dependency changed (normal
   caching hands back the value while every dep is unchanged). For inputs
   that shape output without being tracked deps — e.g. a caller invokes this
   when a dynamic render width changes, since width is not an atom. Queue-scheduled reactions are enqueued as :dirty; callback-scheduled
   ones call their :auto-run? callback once when not already dirty. Either
   way the next deref (or flush! for queued reactions) brings R current.
   Disposed refs are ignored."
  [r]
  (when (reaction? r)
    (let [c (-cell r)
          {:keys [auto-run?]} @c]
      (if (fn? auto-run?)
        (schedule-callback! r c auto-run?)
        (enqueue! r))))
  nil)

(defn dispose!
  "Kill R: unwatch every dependency, drop watchers, leave the queue.
   Later derefs return nil. Idempotent. Disposal is terminal and is not a
   value change: dependents are not notified and owners dispose their own
   refs."
  [r]
  (when (reaction? r)
    (locking engine-lock
      (-dispose r)))
  nil)

;; ═══════════════════════════════════════════════════════════════════════════
;; Public sugar
;; ═══════════════════════════════════════════════════════════════════════════

(defn derive
  "A derived reactive ref over DEPS: sugar over make-reaction whose body
   reads every dep through a tracked deref and applies F to their current
   values. The reaction re-derives when any dependency changes by = — the
   explicit DEPS list seeds tracking, and everything F itself reads through
   tracked channels (tracked-deref, other derives/reactions, cursors)
   joins the discovered set automatically. A recomputation to an equal
   value notifies nobody: watchers fire only on real output changes.

   F is applied to the CURRENT VALUES of the deps as arguments:
   (derive [theme-atom] identity) and (derive [a b] +) work directly; with
   an empty dep list F takes no arguments and may close over its own
   slices. Returns a reaction: derefable everywhere (@d), watchable via
   watch-ref, never reset!. Create once per owner — one built bare inside
   a re-running body leaks a reaction per pass."
  [deps f]
  (make-reaction (fn [] (apply f (mapv tracked-deref deps)))))

(defn- deref-form?
  [form]
  (and (seq? form)
       (symbol? (first form))
       (or (= 'clojure.core/deref (first form))
           (= 'deref (first form)))
       (= 2 (count form))))

(defn rewrite-derefs
  "Macro helper: replace every @atom / (deref atom) form in FORM with
   kmet.reakt.core/tracked-deref so a macro body records its reads; quoted
   forms are left as data. Used by reaction and consumer macros that need the
   same lexical rewrite."
  [form]
  (cond
    (or (symbol? form) (not (coll? form))) form
    (and (seq? form) (= 'quote (first form))) form
    (deref-form? form)
    (list 'kmet.reakt.core/tracked-deref (rewrite-derefs (second form)))
    (seq? form) (apply list (map rewrite-derefs form))
    (vector? form) (mapv rewrite-derefs form)
    (map? form) (into (empty form)
                      (map (fn [[k v]] [(rewrite-derefs k) (rewrite-derefs v)]))
                      form)
    (set? form) (into (empty form) (map rewrite-derefs) form)
    :else form))

(defmacro reaction
  "Form-1 reactive body: (reaction body...) ≡
   (make-reaction (fn [] body...)). @atom and (deref atom) forms in BODY are
   rewritten to tracked-deref so dependencies are discovered without writing
   tracked-deref explicitly; quoted forms are left alone."
  [& body]
  `(make-reaction (fn [] ~@(map rewrite-derefs body))))

(defn cursor
  "A derived view over SOURCE at PATH: (get-in @source path) with the source
   read captured, so reactions reading the cursor track the source. PATH is
   a seq, or varargs keys. Implemented as an auto-running reaction (the
   Reagent ≥0.10 model). Create one ONCE per owner and dispose it when the
   owner goes away — a bare cursor built inside a re-running body leaks a
   reaction per pass (like any reaction)."
  ([source path]
   ;; Accept a seq/vector or a bare key (Reagent-style (cur src k1 k2)):
   ;; normalize so get-in always gets a sequential path.
   (let [path (if (sequential? path) path [path])]
     (make-reaction #(get-in (tracked-deref source) path))))
  ([source k & ks]
   (cursor source (cons k ks))))

;; ═══════════════════════════════════════════════════════════════════════════
;; Writable cursors — the lens's write half
;; ═══════════════════════════════════════════════════════════════════════════

(defprotocol IWritableCursor
  "Internal surface of writable cursors (see writable-cursor). Not for
   external use — go through cursor-reset!/cursor-swap!."
  (-cursor-set
    [this v]
    "Write V through to the source at this cursor's path. V on success (an
     already-equal value lands trivially); nil when the write could not
     land — this cursor, or a lens it writes through, is disposed.")
  (-cursor-apply
    [this f args]
    "Apply F to the current value and write the result back. The new value,
     or nil when the write could not land (see -cursor-set)."))

(defn writable-cursor?
  "True for refs created by writable-cursor — the write-capable lens over a
   source ref. Plain atoms, read-only cursors and reactions answer false."
  [ref]
  (satisfies? IWritableCursor ref))

(defn- write-through!
  "The lens's write half: put V into SOURCE at PATH, returning V when the
   value landed, nil when the write was refused. PATH is already normalized;
   empty means replace the whole value (assoc-in would assoc a nil key
   instead). SOURCE is a plain ref (swap! + assoc-in) or another writable
   cursor — written through its own setter, so nested lenses compose and a
   refusal anywhere up the chain (a disposed lens) propagates as nil."
  [source path v]
  (if (writable-cursor? source)
    (-cursor-set source (if (seq path) (assoc-in @source path v) v))
    (do (swap! source (fn [m] (if (seq path) (assoc-in m path v) v)))
        v)))

(defn- disposed-lens?
  "True when a cursor's inner reaction has been disposed. Such a cursor is
   inert: its `=`-gate can no longer read (deref answers nil), so writes
   must not sneak through it — a zombie write-back into a live source is
   exactly what disposal is supposed to end."
  [rx]
  (= :disposed (:state (reaction-state rx))))

(defn writable-cursor
  "A writable cursor (lens) over SOURCE at PATH — the read-write sibling of
   cursor. Reads are (get-in @source path), tracked exactly like a cursor's,
   so reactions reading it track the source; cursor-reset!/cursor-swap!
   write back through the source with assoc-in and return the new value, so
   a two-way binding is just @cur plus a setter call — no separate setter
   callback threaded through props.

   Writes are =-gated: an equal value touches neither the source nor its
   watchers (the differing check that keeps an on-change → write-back →
   re-render cycle from looping). Otherwise a write is an ordinary source
   change: the queued invalidation, watch-ref watchers and the :auto-run?
   callback all flow normally through the lens's reaction.

   Keep writable cursors for state the UI EDITS (a setting, a filter, a
   draft field); read-only derivation stays on cursor, whose subscribers
   cannot write. SOURCE is a plain atom (or another writable cursor, for a
   nested path); unlike the read-only cursor, a reaction cannot be a
   source — there is no write-back path — and that throws at construction.
   PATH is a seq or varargs keys, [] for the whole value.
   Create one ONCE per owner (a bare cursor built inside a re-running body
   leaks a reaction per pass, like any reaction), and dispose it when the
   owner goes away: a disposed cursor is inert — derefs answer nil and
   writes are ignored (nil), so nothing writes back through a dead lens.
   The cursor delegates its watch/dispose surface to that inner reaction:
   `watch-ref`, `add-on-dispose!`, `force-run!` and `dispose!` all reach it.
   Watchers registered on the cursor receive the cursor itself; disposers
   receive the inner reaction. Disposing a lens does not invalidate cursors
   or reactions derived from it (disposal is not a value change): dispose
   dependents with the owner. A cursor may be sourced from another writable
   cursor (a nested lens); a refusal anywhere up that chain — some ancestor
   disposed — refuses the write rather than writing through a dead lens."
  ([source path]
   (let [path (if (sequential? path) path [path])
         _ (when-not (or (writable-cursor? source)
                         (instance? clojure.lang.IAtom source))
             (throw (ex-info
                     (str "kmet.reakt.core/writable-cursor: source must be "
                          "a plain atom or another writable cursor — "
                          (pr-str (class source))
                          " has no write-back path (a read-only cursor "
                          "and a reaction are read-only)")
                     {:source source})))
         rx (make-reaction #(get-in (tracked-deref source) path))
         self (atom nil)
         cur (reify
               IWritableCursor
               (-cursor-set [_ v]
                 (locking engine-lock
                   (when-not (disposed-lens? rx)
                     (if (changed? @rx v)
                       (write-through! source path v)
                       v))))
               (-cursor-apply [_ f args]
                 (locking engine-lock
                   (when-not (disposed-lens? rx)
                     (let [current @rx
                           v (apply f current args)]
                       (if (changed? current v)
                         (write-through! source path v)
                         v)))))
               RXRef
               (-add-watch [_ key f]
                 (-add-watch rx key
                             (fn [k _ old new]
                               (f k @self old new))))
               (-remove-watch [_ key] (-remove-watch rx key))
               (-cell [_] (-cell rx))
               (-dispose [_] (-dispose rx))
               (-force-run [_] (-force-run rx))
               clojure.lang.IDeref
               (deref [_]
                 ;; Record the cursor (not only its inner reaction) as the
                 ;; enclosing reaction's dependency — the same contract
                 ;; reactions carry (see the RXRef docstring).
                 (let [v (deref rx)]
                   (record-dep! @self v)
                   v)))]
     (reset! self cur)
     cur))
  ([source k & ks]
   (writable-cursor source (cons k ks))))

(defn- not-writable! [fname ref]
  (throw (ex-info
          (str "kmet.reakt.core/" fname ": not a writable cursor — make one "
               "over the source with kmet.reakt.core/writable-cursor "
               "(a read-only cursor has no path to write back to, and a "
               "plain atom is written with swap!/reset! directly)")
          {:ref ref})))

(defn cursor-reset!
  "Write V through writable cursor CUR into its source (assoc-in at CUR's
   path) and return V. =-gated: an equal value touches neither the source
   nor its watchers. Nil when the write could not land — CUR, or a lens it
   writes through, is disposed (a nil V that DID land is also nil; the
   refusal is for writes that stay out of the source). Throws when CUR is
   not a writable cursor."
  [cur v]
  (if (writable-cursor? cur)
    (-cursor-set cur v)
    (not-writable! "cursor-reset!" cur)))

(defn cursor-swap!
  "Apply F to CUR's current value plus ARGS and write the result back
   through the source (=-gated), returning the new value — the writable
   cursor's swap!. F's argument is the value read at call time (read and
   write are two steps; the write itself is a swap! on the source), so a
   concurrent writer of the same slice is last-write-wins, as with any
   read-then-swap. Nil when the write could not land — CUR, or a lens it
   writes through, is disposed. Throws when CUR is not a writable cursor."
  [cur f & args]
  (if (writable-cursor? cur)
    (-cursor-apply cur f args)
    (not-writable! "cursor-swap!" cur)))
