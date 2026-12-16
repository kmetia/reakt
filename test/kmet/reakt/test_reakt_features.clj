(ns kmet.reakt.test-reakt-features
  "Additional behavior-oriented tests for kmet.reakt.core."
  (:require [clojure.string :as str]
            [clojure.test :as t :refer [deftest is testing]]
            [kmet.reakt.core :as r]
            [kmet.reakt.test-utils :as test-utils]))

(deftest test-in-reaction-predicate
  (let [a (atom 1)
        inside (atom nil)
        rx (r/make-reaction
            (fn []
              (reset! inside (r/in-reaction?))
              (r/tracked-deref a)))]
    (is (not (r/in-reaction?)))
    (is (= 1 @rx))
    (is @inside)))

(deftest test-reaction-macro
  (let [a (atom 7)
        rx (r/reaction (+ 1 (r/tracked-deref a)))]
    (is (= 8 @rx))
    (swap! a inc)
    (r/flush!)
    (is (= 9 @rx))))

(deftest test-make-reaction-options
  (testing "auto-run callback"
    (let [a (atom 1)
          calls (atom [])
          rx (r/make-reaction (fn [] (r/tracked-deref a))
                              {:auto-run? (fn [react] (swap! calls conj react))})]
      (is (= 1 @rx))
      (swap! a inc)
      (is (= [rx] @calls))
      (r/flush!)
      (is (= 2 @rx))
      (r/dispose! rx)))
  (testing "invalidate!"
    (let [a (atom 1)
          runs (atom 0)
          rx (r/make-reaction (fn [] (swap! runs inc) (r/tracked-deref a)))]
      (is (= 1 @rx))
      (is (= 1 @runs))
      (r/invalidate! rx)
      (is (= :dirty (get (r/reaction-state rx) :state)))
      (is (= 1 @rx))
      (is (= 2 @runs))
      (r/dispose! rx)))
  (testing "add-on-dispose!"
    (let [a (atom 1)
          calls (atom [])
          rx (r/make-reaction (fn [] (r/tracked-deref a)))]
      (r/add-on-dispose! rx (fn [react] (swap! calls conj react)))
      @rx
      (r/dispose! rx)
      (is (= [rx] @calls)))))

(deftest test-rerun-without-deps-option
  (testing "depless body re-runs"
    (let [runs (atom 0)
          rx (r/make-reaction (fn [] (swap! runs inc) 5)
                              {:rerun-without-deps? true})]
      (is (= 5 @rx))
      (is (= 1 @runs))
      (is (= 5 @rx))
      (is (= 2 @runs))
      (r/dispose! rx)))
  (testing "implicit-deps are still accepted by make-reaction"
    (let [a (atom 1)
          rx (r/make-reaction
              (fn [] (r/tracked-deref a))
              {:rerun-without-deps? true
               :implicit-deps [a]})]
      (is (= 1 @rx))
      (r/dispose! rx))))

(deftest test-watcher-error-isolation
  (let [a (atom 1)
        order (atom [])
        rx (r/make-reaction (fn [] (r/tracked-deref a)))]
    @rx
    (r/watch-ref rx :first (fn [& _] (swap! order conj :first) (throw (ex-info "first" {}))))
    (r/watch-ref rx :second (fn [& _] (swap! order conj :second)))
    (swap! a inc)
    (r/flush!)
    (is (= [:first :second] @order))
    (is (= 2 @rx))
    (r/dispose! rx)))

(deftest test-equal-output-does-not-fire-watcher
  (let [a (atom 2)
        fired (atom 0)
        rx (r/make-reaction (fn [] (if (odd? (r/tracked-deref a)) :other 0)))]
    @rx
    (r/watch-ref rx :w (fn [& _] (swap! fired inc)))
    (swap! a inc)
    (swap! a dec)
    (r/flush!)
    (is (zero? @fired))
    (r/dispose! rx)))

(deftest test-changed-output-fires-watcher-once
  (let [a (atom 2)
        fired (atom 0)
        rx (r/make-reaction (fn [] (if (odd? (r/tracked-deref a)) :other 0)))]
    @rx
    (r/watch-ref rx :w (fn [& _] (swap! fired inc)))
    (reset! a 1)
    (r/flush!)
    (is (= 1 @fired))
    (r/dispose! rx)))

(deftest test-dispose-runs-disposers-once
  (let [a (atom 1)
        calls (atom 0)
        rx (r/make-reaction (fn [] (r/tracked-deref a)))]
    @rx
    (r/add-on-dispose! rx (fn [_] (swap! calls inc)))
    (r/dispose! rx)
    (r/dispose! rx)
    (is (= 1 @calls) "repeated dispose fires on-dispose once")
    (is (nil? @rx))))

(deftest test-dispose-releases-body-and-callback
  (let [a (atom 1)
        rx (r/make-reaction (fn [] (r/tracked-deref a))
                            {:auto-run? (fn [_] nil)})]
    @rx
    (is (some? (:f @(r/-cell rx))))
    (is (some? (:auto-run? @(r/-cell rx))))
    (r/dispose! rx)
    (is (nil? (:f @(r/-cell rx))) "body closure released")
    (is (nil? (:auto-run? @(r/-cell rx))) "callback released")))

(deftest test-first-run-failure-recovers-on-dep-change
  (let [a (atom 0)
        fail? (atom true)
        runs (atom 0)
        rx (r/make-reaction
            (fn []
              (swap! runs inc)
              (let [v (r/tracked-deref a)]
                (when @fail? (throw (ex-info "boom" {})))
                v)))]
    (try
      (is (thrown? Exception @rx))
      (is (= 1 @runs))
      (reset! fail? false)
      (swap! a inc)
      (is (pos? (r/queued-count))
          "a dep change re-enqueues a reaction that failed on its first run")
      (r/flush!)
      (is (= 1 @rx))
      (is (= 2 @runs))
      (finally
        (r/dispose! rx)))))

(deftest test-invalidate-enqueues-and-flushes
  (let [a (atom 1)
        runs (atom 0)
        wakes (atom 0)
        rx (r/make-reaction (fn [] (swap! runs inc) (r/tracked-deref a)))]
    (try
      (is (= 1 @rx))
      (is (= 1 @runs))
      (r/register-enqueue-hook! ::invalidate-wake #(swap! wakes inc))
      (r/invalidate! rx)
      (is (= 1 @wakes) "invalidate! wakes the host through the enqueue hook")
      (is (= :dirty (:state (r/reaction-state rx))))
      (r/flush!)
      (is (= 2 @runs) "flush! brings the invalidated reaction current")
      (is (= :idle (:state (r/reaction-state rx))))
      (finally
        (r/unregister-enqueue-hook! ::invalidate-wake)
        (r/dispose! rx)))))

(deftest test-discard-queued-re-enqueues-later
  (let [a (atom 0)
        wakes (atom 0)
        rx (r/derive [a] identity)]
    (try
      (is (= 0 @rx))
      (r/register-enqueue-hook! ::discard-wake #(swap! wakes inc))
      (swap! a inc)
      (is (pos? (r/queued-count)))
      (is (= 1 @wakes))
      (r/discard-queued!)
      (is (zero? (r/queued-count)))
      (swap! a inc)
      (is (= 1 (r/queued-count)) "a later dep change enqueues after discard")
      (is (= 2 @wakes) "the next host wake hook fires")
      (r/flush!)
      (is (= 2 @rx))
      (finally
        (r/unregister-enqueue-hook! ::discard-wake)
        (r/dispose! rx)))))

(deftest test-unwatch-ref
  (let [a (atom 1)
        rx (r/make-reaction (fn [] (r/tracked-deref a)))
        first (atom 0)
        second (atom 0)]
    @rx
    (r/watch-ref rx :first (fn [& _] (swap! first inc)))
    (r/watch-ref rx :second (fn [& _] (swap! second inc)))
    (r/unwatch-ref rx :first)
    (swap! a inc)
    (r/flush!)
    (is (zero? @first))
    (is (= 1 @second))
    (r/dispose! rx)))

(deftest test-invalidate-callback-scheduled
  (let [a (atom 1)
        calls (atom [])
        rx (r/make-reaction (fn [] (r/tracked-deref a))
                            {:auto-run? (fn [react] (swap! calls conj react))})]
    (try
      (is (= 1 @rx))
      (r/invalidate! rx)
      (is (= [rx] @calls) "invalidate! runs the callback once")
      (is (zero? (r/queued-count)) "callback scheduling bypasses the batch queue")
      (r/invalidate! rx)
      (is (= [rx] @calls) "already dirty, no second callback")
      (is (= 1 @rx))
      (is (= [rx] @calls))
      (finally
        (r/dispose! rx)))))

(deftest test-failed-run-mid-run-write-is-not-lost
  (let [a (atom 0)
        fail? (atom true)
        runs (atom 0)
        rx (r/make-reaction
            (fn []
              (swap! runs inc)
              (let [v (r/tracked-deref a)]
                (when (zero? v)
                  (reset! a 1))
                (when @fail? (throw (ex-info "boom" {})))
                v)))]
    (try
      (is (thrown? Exception @rx))
      (is (= 1 @runs))
      (reset! fail? false)
      (is (= 1 @rx) "the mid-run write is not lost when the body throws")
      (is (= 2 @runs))
      (finally
        (r/dispose! rx)))))

(deftest test-disposer-error-isolation
  (let [a (atom 1)
        order (atom [])
        rx (r/make-reaction (fn [] (r/tracked-deref a)))]
    @rx
    (r/add-on-dispose! rx (fn [_]
                            (swap! order conj :first)
                            (throw (ex-info "boom" {}))))
    (r/add-on-dispose! rx (fn [_] (swap! order conj :second)))
    (let [[_ err] (test-utils/captured-err #(r/dispose! rx))]
      (is (= [:first :second] @order))
      (is (str/includes? err "on-dispose error")))
    (is (nil? @rx))))

(deftest test-reaction-macro-rewrites-deref-forms
  (testing "@atom and (deref atom) in a reaction body are tracked"
    (let [a (atom 7)
          rx (r/reaction (+ 1 @a))]
      (is (= 8 @rx))
      (swap! a inc)
      (r/flush!)
      (is (= 9 @rx))
      (r/dispose! rx)))
  (testing "quoted deref forms stay data"
    (let [rx (r/reaction (quote (deref a)))]
      (is (= '(deref a) @rx))
      (r/dispose! rx))))

(deftest test-error-hook-replaces-stderr-and-isolates-hooks
  (testing "registered hook receives label + throwable instead of stderr"
    (let [a (atom 1)
          rx (r/make-reaction (fn [] (r/tracked-deref a)))
          reports (atom [])]
      @rx
      (r/add-on-dispose! rx (fn [_]
                              (throw (ex-info "boom" {:where :dispose}))))
      (r/register-error-hook! ::error-hook #(swap! reports conj %))
      (try
        (let [[_ err] (test-utils/captured-err #(r/dispose! rx))]
          (is (empty? err))
          (is (= 1 (count @reports)))
          (let [{:keys [label error]} (first @reports)]
            (is (str/includes? label "kmet.reakt.core on-dispose"))
            (is (= "boom" (ex-message error)))
            (is (= {:where :dispose} (ex-data error)))))
        (finally
          (r/unregister-error-hook! ::error-hook)))))
  (testing "a throwing hook does not stop its sibling"
    (let [a (atom 1)
          rx (r/make-reaction (fn [] (r/tracked-deref a)))
          seen (atom [])]
      @rx
      (r/add-on-dispose! rx (fn [_] (throw (ex-info "boom" {}))))
      (r/register-error-hook! ::bad-hook
                              (fn [_] (throw (ex-info "hook boom" {}))))
      (r/register-error-hook! ::good-hook
                              #(swap! seen conj (:label %)))
      (try
        (let [[_ err] (test-utils/captured-err #(r/dispose! rx))]
          (is (= 1 (count @seen)))
          (is (str/includes? err "error hook")))
        (finally
          (r/unregister-error-hook! ::bad-hook)
          (r/unregister-error-hook! ::good-hook))))))

(deftest test-failed-queued-run-requeues-after-mid-run-write
  (let [a (atom 2)
        fail? (atom false)
        rx (r/make-reaction
            (fn []
              (let [v (r/tracked-deref a)]
                (when (zero? v)
                  (reset! a 1))
                (when @fail?
                  (throw (ex-info "boom" {})))
                v)))]
    (try
      (is (= 2 @rx))
      (reset! fail? true)
      (reset! a 0)
      (is (pos? (r/queued-count)))
      (is (thrown? Exception (r/flush!)))
      (is (= :dirty (:state (r/reaction-state rx))))
      (is (pos? (r/queued-count)) "the stale failure is re-enqueued")
      (reset! fail? false)
      (r/flush!)
      (is (= :idle (:state (r/reaction-state rx))))
      (is (= 1 (:value (r/reaction-state rx)))
          "flush alone brings the recovered reaction current")
      (finally
        (r/dispose! rx)))))

(deftest test-on-tracked-read-requires-a-tracking-scope
  (let [a (atom 1)
        calls (atom 0)]
    (binding [r/*on-tracked-read* (fn [_ _] (swap! calls inc))]
      (is (= 1 (r/tracked-deref a))))
    (is (zero? @calls) "the hook only runs inside a tracking scope")
    (binding [r/*tracking-scope* [(atom {}) (atom {})]
              r/*on-tracked-read* (fn [_ _] (swap! calls inc))]
      (is (= 1 (r/tracked-deref a))))
    (is (= 1 @calls))))

(deftest test-writable-cursor-watcher-receives-the-cursor
  (let [src (atom {:n 1})
        cur (r/writable-cursor src [:n])
        seen (atom nil)]
    (try
      @cur
      (r/watch-ref cur :w (fn [_ ref _ _] (reset! seen ref)))
      (is (= 2 (r/cursor-reset! cur 2)))
      (r/flush!)
      (is (identical? cur @seen))
      (finally
        (r/dispose! cur)))))

(deftest test-make-reaction-on-dispose-option
  (let [calls (atom [])
        rx (r/make-reaction (fn [] 1)
                            {:on-dispose #(swap! calls conj %)})]
    @rx
    (r/dispose! rx)
    (is (= [rx] @calls))))

(deftest test-stale-failure-enqueues-once
  (let [a (atom 0)
        fail? (atom false)
        wakes (atom 0)
        rx (r/make-reaction
            (fn []
              (let [v (r/tracked-deref a)]
                (when @fail?
                  (reset! a 1))
                (when @fail?
                  (throw (ex-info "boom" {})))
                v)))]
    (try
      (is (= 0 @rx))
      (r/register-enqueue-hook! ::single-wake #(swap! wakes inc))
      (reset! fail? true)
      (is (thrown? Exception (r/force-run! rx)))
      (is (= 1 (r/queued-count)) "one queue entry for the stale failure")
      (is (= 1 @wakes) "the already-queued reaction does not wake twice")
      (reset! fail? false)
      (r/flush!)
      (is (= :idle (:state (r/reaction-state rx))))
      (is (= 1 (:value (r/reaction-state rx))))
      (finally
        (r/unregister-enqueue-hook! ::single-wake)
        (r/dispose! rx)))))

(deftest test-wiring-failure-marks-reaction-failed
  (let [a (atom 1)
        rx (r/make-reaction (fn [] (r/tracked-deref a)))]
    (try
      (with-redefs [r/watch-ref (fn [& _] (throw (ex-info "watch boom" {})))]
        (is (thrown-with-msg? Exception #"watch boom" @rx)))
      (is (= :failed (:state (r/reaction-state rx))))
      (is (thrown-with-msg? Exception #"watch boom" @rx)
          "sticky failure, not a :busy deref returning a stale value")
      (r/force-run! rx)
      (is (= 1 @rx))
      (is (= :idle (:state (r/reaction-state rx))))
      (finally
        (r/dispose! rx)))))

(deftest test-catch-wiring-failure-keeps-body-error
  (let [a (atom 1)
        reports (atom [])
        rx (r/make-reaction (fn []
                              (r/tracked-deref a)
                              (throw (ex-info "body boom" {}))))]
    (try
      (r/register-error-hook! ::wiring-hook #(swap! reports conj %))
      (with-redefs [r/watch-ref (fn [& _] (throw (ex-info "watch boom" {})))]
        (is (thrown-with-msg? Exception #"body boom" @rx)))
      (is (= :failed (:state (r/reaction-state rx))))
      (is (= 1 (count @reports)))
      (is (str/includes? (:label (first @reports)) "run wiring"))
      (is (= "watch boom" (ex-message (:error (first @reports)))))
      (finally
        (r/unregister-error-hook! ::wiring-hook)
        (r/dispose! rx)))))

(deftest ^:slow test-cursor-write-is-serialized-with-dispose
  (let [src (atom {:n 1})
        cur (r/writable-cursor src [:n])
        entered (promise)
        release (promise)
        disposed (promise)]
    (try
      (is (= 1 @cur))
      (add-watch src :block
                 (fn [_ _ _ _]
                   (deliver entered true)
                   @release))
      (let [write (future (r/cursor-reset! cur 2))
            _ (deref entered 1000 false)
            _ (future
                (r/dispose! cur)
                (deliver disposed true))]
        (is (= :timeout (deref disposed 50 :timeout))
            "dispose waits for the in-flight write under engine-lock")
        (deliver release true)
        (is (= 2 (deref write 1000 nil)))
        (is (= true (deref disposed 1000 false)))
        (is (= {:n 2} @src))
        (is (nil? @cur)))
      (finally
        (deliver release true)
        (r/dispose! cur)
        (remove-watch src :block)))))

(deftest test-failure-and-disposal-are-not-value-notifications
  (testing "disposed dependency leaves dependents cached until force-run!"
    (let [a (atom 1)
          rx (r/make-reaction (fn [] (r/tracked-deref a)))
          dep (r/derive [rx] identity)]
      (try
        (is (= 1 @dep))
        (r/dispose! rx)
        (reset! a 2)
        (r/flush!)
        (is (= 1 (:value (r/reaction-state dep))))
        (r/force-run! dep)
        (is (nil? @dep))
        (finally
          (r/dispose! dep)
          (r/dispose! rx)))))
  (testing "a failed dependency does not auto-recover its parent"
    (let [a (atom 0)
          fail? (atom true)
          child (r/make-reaction
                 (fn []
                   (let [v (r/tracked-deref a)]
                     (when @fail?
                       (throw (ex-info "child" {})))
                     v)))
          parent (r/make-reaction (fn [] (r/tracked-deref child)))]
      (try
        (is (thrown-with-msg? Exception #"child" @parent))
        (is (= :failed (:state (r/reaction-state parent))))
        (is (empty? (:watching (r/reaction-state parent))))
        (reset! fail? false)
        (reset! a 1)
        (r/flush!)
        (is (= 1 @child))
        (is (= :failed (:state (r/reaction-state parent))))
        (r/force-run! parent)
        (is (= 1 @parent))
        (is (= :idle (:state (r/reaction-state parent))))
        (finally
          (r/dispose! parent)
          (r/dispose! child))))))

(deftest test-flush-reports-additional-reaction-errors
  (let [a (atom 0)
        b (atom 0)
        fail? (atom false)
        r1 (r/make-reaction
            (fn []
              (let [v (r/tracked-deref a)]
                (when @fail? (throw (ex-info "boom-1" {})))
                v)))
        r2 (r/make-reaction
            (fn []
              (let [v (r/tracked-deref b)]
                (when @fail? (throw (ex-info "boom-2" {})))
                v)))
        reports (atom [])]
    (try
      (is (= 0 @r1))
      (is (= 0 @r2))
      (reset! fail? true)
      (reset! a 1)
      (reset! b 1)
      (r/register-error-hook! ::flush-hook #(swap! reports conj %))
      (is (thrown-with-msg? Exception #"boom-1" (r/flush!)))
      (is (= 1 (count @reports)))
      (is (str/includes? (:label (first @reports)) "reaction run"))
      (is (= "boom-2" (ex-message (:error (first @reports)))))
      (finally
        (r/unregister-error-hook! ::flush-hook)
        (r/dispose! r1)
        (r/dispose! r2)))))

(deftest test-default-error-report-includes-class-and-data
  (let [a (atom 1)
        rx (r/make-reaction (fn [] (r/tracked-deref a)))
        thrown (atom nil)]
    @rx
    (r/watch-ref rx :w
                 (fn [& _]
                   (let [e (ex-info "boom" {:where :watch})]
                     (reset! thrown e)
                     (throw e))))
    (try
      (let [[_ err] (test-utils/captured-err
                     #(do (swap! a inc) (r/flush!)))]
        (is (str/includes? err "boom"))
        (is (str/includes? err (str (class @thrown))))
        (is (str/includes? err "{:where :watch}")))
      (finally
        (r/dispose! rx)))))
