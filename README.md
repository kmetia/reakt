# reakt

Standalone reactive engine: auto-dependency-discovering reactions, derived
refs, cursors, writable cursors, batching, and weak subscriptions over plain
`clojure.lang.IRef` inputs (atoms, vars).

## Quick start

```clojure
(require '[kmet.reakt.core :as r])

(def a (atom 1))
(def doubled (r/derive [a] #(* 2 %)))
@doubled                     ;=> 2

(r/watch-ref doubled :log println)
(swap! a inc)
(r/flush!)                   ; drain queued reactions
@doubled                     ;=> 4
```

`reaction` is the form-based alternative: `(r/reaction (+ @a 1))` rewrites
`@atom` / `(deref atom)` forms to tracked reads. Hand-written reaction bodies
must read through `tracked-deref` (or pass through `derive` / an existing
reaction/cursor) for automatic dependency tracking.

## API overview

- reactions: `make-reaction`, `reaction`, `derive`
- cursors: `cursor`, `writable-cursor`, `writable-cursor?`,
  `cursor-reset!`, `cursor-swap!`
- tracking: `tracked-deref`, `trackable-ref?`, `reaction?`, `changed?`,
  `in-reaction?`; `rewrite-derefs` for macro authors
- lifecycle/watching: `watch-ref`, `unwatch-ref`, `add-on-dispose!`,
  `force-run!`, `invalidate!`, `dispose!`, `reaction-state`
- batch/host: `flush!`, `queued-count`, `discard-queued!`,
  `register-enqueue-hook!`, `unregister-enqueue-hook!`
- errors: `register-error-hook!`, `unregister-error-hook!`
- weak registry: `kmet.reakt.weak` (`register!`, `sweep!`, `subject`,
  `payload`, `unregister!`, `live-count`, `entry-count`)

`make-reaction` options: `:auto-run?` (`true` queued, `false` manual cached
track, or a callback fn), `:rerun-without-deps?`, `:implicit-deps`, and
`:on-dispose`.

## Scheduling and value semantics

- A reaction tracks the refs it reads through tracked channels. A dependency
  change by `=` marks it `:dirty` and queues it; `flush!` drains the queue.
- Watchers fire only when a reaction's output value changes by `=`. Equal
  recomputations do not notify.
- A throwing body gets a sticky `:failed` error: derefs rethrow without
  re-running; `force-run!` retries, and a dependency change clears the error.
- Failures and disposal are not value changes: dependents of a failed or
  disposed ref are not auto-invalidated. Retry with `force-run!` or a dep
  change; owners dispose the refs they create. `dispose!` clears the
  reaction's watches, dependencies, value, disposers, body closure and
  `:auto-run?` callback, so a still-referenced disposed ref retains none of
  the state its body closed over.
- Manual tracks (`:auto-run? false`) cache between runs and dispose themselves
  when their last watcher is removed.
- `writable-cursor` writes are `=`-gated and return the written value, or
  `nil` when the cursor/lens is disposed (writing `nil` also returns `nil`).

## Threading and locking

- Dependency writes may arrive on any thread; dep watches run on the mutator's
  thread and only mark dirty/enqueue/wake.
- Reader/drainer entry points (`deref`, `flush!`, `force-run!`, `dispose!`) and
  writable-cursor writes serialize through one engine lock.
- Reaction bodies, watchers, disposers, and writable-cursor writes run under
  that lock; enqueue hooks run on the mutating thread and error hooks on the
  reporting thread. Do not block them waiting on another thread that touches
  reakt — that can deadlock.
- `flush!` drains all queued rounds before returning; a reaction error is
  surfaced after the batch, while additional reaction errors in the same batch
  go through the error hooks/fallback report.

## Tracking-scope seam

Host layers that need a render-style cache can bind `*tracking-scope*` to
`[atom-bucket rx-bucket]` (each an atom of a map) around body execution and
optionally bind `*on-tracked-read*` to `(fn [ref kind] ...)` to install plain
watches at the read. `rewrite-derefs` is the public macro helper that rewrites
`@x` / 1-arg `(deref x)` forms to `tracked-deref`.

## Errors

`register-error-hook!` installs an owner-scoped hook receiving
`{:label string :error throwable}` for handled failures (watchers, enqueue
hooks, auto-run callbacks, disposers, weak `on-dead`, additional `flush!`
reaction errors). With no hooks installed, reports print to `*err*` with the
exception class, message, and non-empty ex-data.

## Tests

    bb test         # fast suite (excludes ^:slow GC/race tests)
    bb test-slow    # slow tests only
    jolt test

The JVM suite runs with `clojure -M:test` (fast) or `clojure -M:test-slow`
(slow tests only); `bb test` / `bb test-slow` mirror both.

## License

Copyright © 2026 — present Marko Kocic <marko@euptera.com>

Licensed under the Eclipse Public License 2.0 ([EPL-2.0](LICENSE)).
