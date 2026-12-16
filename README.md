# reakt

Standalone reactive engine: auto-dependency-discovering reactions, cursors,
batching, and weak subscriptions over plain atoms.

## Tests

    bb test         # fast suite (excludes ^:slow GC tests)
    bb test-slow    # slow GC tests only
    jolt test

The JVM suite runs with `clojure -M:test` (fast) or `clojure -M:test-slow`
(slow GC tests only); `bb test` / `bb test-slow` mirror both.

## License

Copyright © 2026 — present Marko Kocic <marko@euptera.com>

Licensed under the Eclipse Public License 2.0 ([EPL-2.0](LICENSE)).
