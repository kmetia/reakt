(ns kmet.reakt.report
  "Owner-scoped reporting for handled engine errors.

   Hooks receive {:label LABEL :error THROWABLE} on the reporting thread and
   run isolated from each other. With no hooks installed, errors print to
   *err* with the exception class, message, and non-empty ex-data.")

(defonce ^:private error-hooks (atom {}))

(defn- format-error
  [label e]
  (let [d (ex-data e)]
    (str label " error: " (str (class e)) ": "
         (or (ex-message e) (pr-str e))
         (when (seq d)
           (str " " (pr-str d))))))

(defn register-error-hook!
  "Install F as OWNER's handled-error hook, replacing OWNER's previous hook."
  [owner f]
  (swap! error-hooks assoc owner f)
  nil)

(defn unregister-error-hook!
  "Remove OWNER's handled-error hook. A no-op when OWNER has none."
  [owner]
  (swap! error-hooks dissoc owner)
  nil)

(defn report!
  "Report handled error E for LABEL to every registered hook, isolated; with
   no hooks installed, print the default message to *err*."
  [label e]
  (let [hooks (vals @error-hooks)
        payload {:label label :error e}]
    (if (seq hooks)
      (doseq [f hooks]
        (try
          (f payload)
          (catch Throwable hook-error
            (binding [*out* *err*]
              (println (format-error "kmet.reakt.report error hook" hook-error))))))
      (binding [*out* *err*]
        (println (format-error label e)))))
  nil)
