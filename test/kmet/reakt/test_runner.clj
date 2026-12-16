(ns kmet.reakt.test-runner
  "Test entry points for `bb test` and `clojure -M:test`."
  (:require [clojure.test :as t]))

(def ^:private test-namespaces
  '[kmet.reakt.test-reakt
    kmet.reakt.test-reakt-features
    kmet.reakt.test-weak])

(defn- selected?
  [mode v]
  (let [slow? (boolean (:slow (meta v)))]
    (case mode
      :all true
      :slow slow?
      :fast (not slow?)
      (throw (ex-info (str "unknown test mode: " (pr-str mode))
                      {:mode mode})))))

(defn run
  "Require and run every reakt test namespace in MODE — :fast (default,
   excludes ^:slow vars), :slow (only ^:slow vars), or :all. Returns the
   clojure.test summary."
  ([] (run :fast))
  ([mode]
   (doseq [ns-sym test-namespaces]
     (require ns-sym))
   (let [test-vars (for [ns-sym test-namespaces
                         [_ v] (ns-interns (the-ns ns-sym))
                         :when (:test (meta v))]
                     v)
         dropped (remove #(selected? mode %) test-vars)
         saved (mapv (juxt identity meta) dropped)]
     (try
       (doseq [[v _] saved]
         (alter-meta! v dissoc :test))
       (apply t/run-tests test-namespaces)
       (finally
         (doseq [[v m] saved]
           (alter-meta! v (fn [_] m))))))))

(defn -main
  [& args]
  (let [mode (case (first args)
               "slow" :slow
               "all" :all
               :fast)
        {:keys [fail error]} (run mode)]
    (when (pos? (+ fail error))
      (System/exit 1))))
