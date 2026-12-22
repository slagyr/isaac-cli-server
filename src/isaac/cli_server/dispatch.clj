(ns isaac.cli-server.dispatch
  (:require
    [cheshire.core :as json]
    [clojure.string :as str]
    [isaac.foundation.cli.args :as cli-args]
    [isaac.foundation.cli.host :as host]
    [isaac.foundation.cli.registry :as registry]
    [isaac.foundation.logger :as log]
    [isaac.foundation.nexus :as nexus]
    [isaac.foundation.startup.classpath-cache :as classpath-cache]
    [ring.util.codec :as codec])
  (:import
    (java.util UUID)
    (java.util.concurrent LinkedBlockingQueue)))

(def ^:dynamic *server-root* nil)
(def ^:dynamic *stream-id-factory* #(str (UUID/randomUUID)))
(def DEFAULT-GRACE-MS
  "Default reconnect window in milliseconds; allows for Wi-Fi and VPN handoffs."
  30000)
(def DEFAULT-MAX-DETACHED
  "Most detached streams the server holds at once (config:cli-server.max-detached).
   Each holds a running command and every frame it printed since the drop; past
   the cap the oldest detached stream is cancelled, so a long grace window
   cannot pile up commands nobody will reattach to."
  32)
(def ^:dynamic *grace-period-ms*
  "Overrides config and the default when bound (specs)."
  nil)
(def ^:dynamic *schedule-grace-timeout*
  (fn [delay-ms f]
    (future
      (Thread/sleep delay-ms)
      (f))))
(def ^:dynamic *cancel-grace-timeout*
  (fn [token]
    (when (future? token)
      (future-cancel token))))
(def ^:dynamic *now-ms* #(System/currentTimeMillis))
(def ^:dynamic *basis-current?*
  (fn []
    (let [config (some-> (nexus/get :config) deref)
          loaded (nexus/get :module-basis)]
      (or (nil? loaded)
          (= loaded (classpath-cache/identity-basis config))))))
(def ^:dynamic *principal* nil)

(defonce ^:private streams (atom {}))
(defonce ^:private channel->stream-id (atom {}))
(defonce ^:private detach-sequence (atom 0))

(defn- b64-encode [^String s]
  (when (seq s)
    (codec/base64-encode (.getBytes s "UTF-8"))))

(defn- send-frame! [send! frame]
  (send! frame))

(defn- send-error! [send! message]
  (send-frame! send! {:type "error" :message message}))

(defn- command-for [argv]
  (let [{:keys [args]} (cli-args/extract-root-flag (vec (or argv [])))]
    (registry/get-command (first args))))

(defn- first-subcommand [argv]
  (let [{:keys [args]} (cli-args/extract-root-flag (vec (or argv [])))]
    (first (remove #(str/starts-with? % "-") (rest args)))))

(defn- read-only-command? [argv command]
  (let [hint (:read-only command)]
    (or (true? hint)
        (and (set? hint) (contains? hint (first-subcommand argv))))))

(defn- stale-refusal [argv]
  (when (and (not (*basis-current?*))
             (not (read-only-command? argv (command-for argv))))
    (log/warn :cli/refused-stale-basis :argv (vec argv))
    {:stderr "server restart pending — restart the server, or run with --local\n"
     :code 75}))

(defn- principal-name [principal]
  (when-let [name (:name principal)]
    (if (keyword? name) (clojure.core/name name) (str name))))

(defn- principal-scopes [principal]
  (set (map #(if (keyword? %) % (keyword %)) (:scopes principal))))

(defn- required-scope [argv]
  (let [{:keys [args]} (cli-args/extract-root-flag (vec (or argv [])))
        command (first args)]
    (when (and (seq command) (not (str/starts-with? command "-")))
      (keyword "cli" command))))

(defn- scope-refusal [argv]
  (let [required (required-scope argv)
        scopes   (principal-scopes *principal*)]
    (when (and *principal* required
               (not (or (contains? scopes :*)
                        (contains? scopes :cli)
                        (contains? scopes required))))
      (log/warn :cli/refused-scope
                :principal (principal-name *principal*)
                :argv (vec argv))
      {:stderr (str "requires " (subs (str required) 1) "\n")
       :code 77})))

(declare route-frame!)

(defn- line-writer [stream-id type]
  (proxy [java.io.Writer] []
    (write
      ([chars offset length]
       (let [text (if (string? chars)
                    (subs chars offset (+ offset length))
                    (String. ^chars chars offset length))]
         (when (seq text)
           (route-frame! stream-id {:type type :data (b64-encode text)}))))
      ([value]
       (let [text (if (number? value) (str (char value)) (str value))]
         (route-frame! stream-id {:type type :data (b64-encode text)}))))
    (flush [] nil)
    (close [] nil)))

(def ^:private stdin-eof ::stdin-eof)

(defn- frame-reader
  "Reader fed by `stdin` frames. java.io.PipedInputStream binds to the thread
   that last wrote it and throws \"Write end dead\" once that thread exits — and
   every frame arrives on whichever server worker happens to carry it. A queue
   has no thread affinity, so the command's stdin survives the socket's threads."
  [^LinkedBlockingQueue queue]
  (let [pending (volatile! "")]
    (proxy [java.io.Reader] []
      (read [^chars cbuf ^Integer off ^Integer len]
        (loop []
          (let [waiting @pending]
            (cond
              (= stdin-eof waiting) -1

              (pos? (count waiting))
              (let [n (min (int len) (count waiting))]
                (.getChars ^String waiting 0 n cbuf (int off))
                (vreset! pending (subs waiting n))
                n)

              :else
              (do (vreset! pending (.take queue))
                  (recur))))))
      (close [] (vreset! pending stdin-eof)))))

(defn- close-stdin-queue! [^LinkedBlockingQueue queue]
  (when queue
    (.offer queue stdin-eof)))

(defn- start-hosted! [stream-id argv stdout-tty]
  (if-let [{:keys [stderr code]} (or (scope-refusal argv) (stale-refusal argv))]
    {:refusal {:stderr stderr :code code}}
    (let [stdin-queue (LinkedBlockingQueue.)
          start-gate  (promise)
          cli-host    (host/embedded-host {:in (frame-reader stdin-queue)
                                           :out (line-writer stream-id "stdout")
                                           :err (line-writer stream-id "stderr")
                                           :env {}
                                           :cwd (or *server-root* ".")
                                           :tty? stdout-tty})
          task        (future
                        @start-gate
                        (host/run-embedded* cli-host {:argv argv
                                                      :root (or *server-root* (nexus/get :root))}))]
      {:host cli-host
       :stdin-queue stdin-queue
       :start-gate start-gate
       :task task})))

(defn- channel-key [channel]
  (System/identityHashCode channel))

(defn- bind-channel! [channel stream-id]
  (swap! channel->stream-id assoc (channel-key channel) stream-id))

(defn- unbind-channel! [channel]
  (swap! channel->stream-id dissoc (channel-key channel)))

(defn- stream-id-for-channel [channel]
  (get @channel->stream-id (channel-key channel)))

(defn- stream-state [stream-id]
  (get @streams stream-id))

(declare buffer-frame! log-command-finished!)

(defn- send-live-frame! [stream-id frame]
  (when-let [send! (:send! (stream-state stream-id))]
    (try
      (send-frame! send! frame)
      (catch Exception _
        (buffer-frame! stream-id frame)))))

(defn- buffer-frame! [stream-id frame]
  (swap! streams update-in [stream-id :buffer] (fnil conj []) frame))

(defn- attached? [stream-id]
  (boolean (:send! (stream-state stream-id))))

(defn- clear-grace-token! [stream-id]
  (when-let [task (:grace-task (stream-state stream-id))]
    (*cancel-grace-timeout* task))
  (swap! streams update stream-id assoc :grace-task nil :grace-token nil))

(defn- remove-stream! [stream-id reason]
  (when-let [{:keys [channel] :as stream} (stream-state stream-id)]
    (when reason
      (log-command-finished! stream-id :reason reason))
    (when channel
      (unbind-channel! channel))
    (swap! streams dissoc stream-id)
    stream))

(defn- cancel-execution! [{:keys [task host stdin-queue]}]
  ;; Shutdown hooks can write to the stream or wait for the command thread.
  ;; Run them after removing the stream and outside the stream-table lock.
  (close-stdin-queue! stdin-queue)
  (when task
    (try
      (host/cancel! host)
      (catch Exception _)
      (finally
        (future-cancel task)))))

(defn- expire-grace! [stream-id token]
  (when-let [expired (locking streams
                       (let [{:keys [grace-token send! exited?]} (stream-state stream-id)]
                         (when (and (= token grace-token) (nil? send!))
                           (remove-stream! stream-id (when-not exited? :grace-window-expired)))))]
    (when-not (:exited? expired)
      (cancel-execution! expired))))

(defn- grace-ms [stream]
  (long (max 0 (or *grace-period-ms*
                   (some-> (:config stream) deref (get-in [:cli-server :grace-ms]))
                   DEFAULT-GRACE-MS))))

(defn- max-detached [stream]
  (long (max 0 (or (some-> (:config stream) deref (get-in [:cli-server :max-detached]))
                   DEFAULT-MAX-DETACHED))))

(defn- evict-detached! [limit]
  (let [detached (->> (vals @streams)
                      (filter #(and (nil? (:send! %)) (not (:exited? %))))
                      (sort-by (juxt :detached-at :detach-order)))]
    (mapv (fn [{:keys [stream-id]}]
            (clear-grace-token! stream-id)
            (remove-stream! stream-id :detached-limit))
          (take (- (count detached) limit) detached))))

(defn- schedule-grace-expiry! [stream-id token delay-ms]
  (let [task (*schedule-grace-timeout* delay-ms #(expire-grace! stream-id token))]
    (locking streams
      (when-let [stream (stream-state stream-id)]
        (if (= token (:grace-token stream))
          (swap! streams assoc-in [stream-id :grace-task] task)
          (*cancel-grace-timeout* task))))))

(defn- disconnect-stream! [stream-id {:keys [channel exited?] :as stream}]
  (unbind-channel! channel)
  (if exited?
    (do (remove-stream! stream-id nil) nil)
    (let [delay-ms (grace-ms stream)
          token    (Object.)
          limit    (max-detached stream)
          expired  (when (zero? delay-ms) (remove-stream! stream-id :grace-window-expired))]
      (when (pos? delay-ms)
        (swap! streams update stream-id assoc
               :channel nil :send! nil :abandoned? true :grace-token token
               :detached-at (long (*now-ms*)) :detach-order (swap! detach-sequence inc)))
      (let [evicted (evict-detached! limit)]
        {:cancelled (cond-> evicted expired (conj expired))
         :timer     (when (= token (:grace-token (stream-state stream-id))) [stream-id token delay-ms])}))))

(defn- route-frame!
  "A destroyed stream's command can still print on its way out (a cancel ends
   it with an InterruptedException on stderr); that output goes nowhere rather
   than recreating the stream as an entry nothing will ever remove."
  [stream-id frame]
  (locking streams
    (cond
      (attached? stream-id)     (send-live-frame! stream-id frame)
      (stream-state stream-id)  (buffer-frame! stream-id frame))))

(defn- command-timeout-ms [runtime]
  (some-> (:config runtime) deref (get-in [:cli-server :timeout-ms])))

(defn- finish-task! [stream-id exit-code]
  (locking streams
    (when (stream-state stream-id)
      (swap! streams assoc-in [stream-id :exited?] true)
      (log-command-finished! stream-id :code exit-code)
      (route-frame! stream-id {:type "exit" :code exit-code})
      (when (attached? stream-id)
        (remove-stream! stream-id nil)))))

(defn- await-task! [stream-id task cli-host runtime]
  (future
    (try
      (let [timeout-ms (command-timeout-ms runtime)
            exit-code  (if timeout-ms
                         (let [result (deref task timeout-ms ::timeout)]
                           (if (= ::timeout result)
                             (do (host/cancel! cli-host) (future-cancel task) 124)
                             result))
                         @task)]
        (finish-task! stream-id (long exit-code)))
      (catch Exception e
        (when-let [send! (:send! (stream-state stream-id))]
          (send-error! send! (.getMessage e)))))))

(defn- now-ms []
  (long (*now-ms*)))

(defn- duration-ms [stream-id]
  (let [{:keys [started-at-ms]} (stream-state stream-id)]
    (max 0 (- (now-ms) (long (or started-at-ms (now-ms)))))))

(defn- log-command-started! [stream-id argv]
  (apply log/log* :info :cli/command-started *file* 0
         (concat [:argv (vec (or argv []))
                  :stream-id stream-id
                  :hosted true]
                 (when-let [name (principal-name *principal*)]
                   [:principal name]))))

(defn- log-command-finished! [stream-id & kvs]
  (when-let [{:keys [argv abandoned? finished-logged?]} (stream-state stream-id)]
    (when-not finished-logged?
      (swap! streams assoc-in [stream-id :finished-logged?] true)
      (apply log/log* :info :cli/command-finished *file* 0
             (concat [:argv        (vec (or argv []))
                      :stream-id   stream-id
                      :duration-ms (duration-ms stream-id)]
                     kvs
                     (when (and abandoned? (not (some #{:reason} kvs)))
                       [:reason :abandoned-stream]))))))

(defn- start-stream! [channel argv stdout-tty send!]
  (let [stream-id (*stream-id-factory*)
        runtime   (nexus/necho)
        execution (start-hosted! stream-id argv stdout-tty)
        stream    (merge {:argv          (vec (or argv []))
                          :buffer        []
                          :channel       channel
                          :config        (:config runtime)
                          :exited?       false
                          :send!         send!
                          :started-at-ms (now-ms)
                          :stream-id     stream-id}
                         execution)
        replaced  (locking streams
                    (let [old (when-let [id (stream-id-for-channel channel)]
                                (remove-stream! id nil))]
                      (swap! streams assoc stream-id stream)
                      (bind-channel! channel stream-id)
                      (log-command-started! stream-id argv)
                      old))]
    (cancel-execution! replaced)
    (send-frame! send! {:type "start-ack" :stream-id stream-id :grace-ms (grace-ms stream)})
    (when-let [gate (:start-gate execution)]
      (deliver gate true))
    (if-let [{:keys [stderr code]} (:refusal execution)]
      (do
        (route-frame! stream-id {:type "stderr" :data (b64-encode stderr)})
        (finish-task! stream-id code))
      (await-task! stream-id (:task execution) (:host execution) runtime))
    stream-id))

(defn- attach-stream! [channel stream-id send!]
  (locking streams
    (if-let [{:keys [buffer exited?] previous :channel :as stream} (stream-state stream-id)]
      (do
        (clear-grace-token! stream-id)
        (when previous
          (unbind-channel! previous))
        (swap! streams update stream-id assoc :abandoned? false :buffer [] :channel channel :send! send!)
        (bind-channel! channel stream-id)
        (send-frame! send! {:type "attach-ack" :stream-id stream-id :grace-ms (grace-ms stream)})
        (doseq [frame buffer]
          (send-frame! send! frame))
        (when exited?
          (remove-stream! stream-id nil)))
      (send-error! send! (str "unknown stream-id: " stream-id)))))

(defn -send-stdin! [stream-id data]
  (when-let [^LinkedBlockingQueue queue (:stdin-queue (stream-state stream-id))]
    (try
      (.put queue (str data "\n"))
      (catch Exception _))))

(defn- send-stdin! [channel data]
  (when-let [stream-id (stream-id-for-channel channel)]
    (-send-stdin! stream-id data)))

(defn- close-stdin! [channel]
  (locking streams
    (when-let [stream-id (stream-id-for-channel channel)]
      (when-let [stdin-queue (:stdin-queue (stream-state stream-id))]
        (close-stdin-queue! stdin-queue)
        (swap! streams update stream-id dissoc :stdin-queue)))))

(defn receive-line!
  "Handle one client JSON frame on `channel`. `send!` is invoked with wire maps."
  [channel line send!]
  (try
    (let [msg (json/parse-string line true)]
      (case (:type msg)
        "start"
        (start-stream! channel (:argv msg) (:stdout-tty msg) send!)

        "attach"
        (attach-stream! channel (:stream-id msg) send!)

        "stdin"
        (send-stdin! channel
                     (String. (.decode (java.util.Base64/getDecoder) (:data msg))))

        "stdin-close"
        (close-stdin! channel)

        (send-error! send! (str "unknown frame type: " (:type msg)))))
    (catch Exception e
      (send-error! send! (.getMessage e)))))

(defn task-running? []
  (boolean (some (fn [{:keys [task]}]
                   (and task (not (realized? task))))
                 (vals @streams))))

(defn disconnect! [channel]
  (let [{:keys [timer cancelled]} (locking streams
                                    (when-let [id (stream-id-for-channel channel)]
                                      (when-let [stream (stream-state id)]
                                        (when (identical? channel (:channel stream))
                                          (disconnect-stream! id stream)))))]
    (when timer
      (apply schedule-grace-expiry! timer))
    (doseq [stream cancelled]
      (cancel-execution! stream))))
