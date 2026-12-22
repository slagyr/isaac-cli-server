(ns isaac.cli-server.cli-server-steps
  (:require
    [cheshire.core :as json]
    [clojure.edn :as edn]
    [clojure.string :as str]
    [gherclj.core :as g :refer [defgiven defwhen defthen helper!]]
    [isaac.cli-server.dispatch :as dispatch]
    [isaac.cli-server.ws :as ws]
    [isaac.foundation.cli.host :as host]
    [isaac.foundation.cli.registry :as registry]
    [isaac.foundation.config.api :as config]
    [isaac.foundation.log-steps :as foundation-log]
    [isaac.foundation.logger :as log]
    [isaac.foundation.nexus :as nexus]
    [isaac.foundation.spec-helper :as helper]
    [isaac.foundation.step-tables :as match]
    [org.httpkit.server :as httpkit]
    [ring.util.codec :as codec]))

(helper! isaac.cli-server.cli-server-steps)

(defn- capture-frame! [sent-frames _channel payload]
  (swap! sent-frames conj (json/parse-string payload true)))

(defn- decode-frame-data [frame]
  (if-let [data (:data frame)]
    (assoc frame :data (String. (.decode (java.util.Base64/getDecoder) data)))
    frame))

(defn- frames-for-matching []
  (->> @(g/get :cli-server-sent-frames)
       (map decode-frame-data)
       (partition-by :type)
       (mapcat (fn [frames]
                 (if (contains? #{"stdout" "stderr"} (:type (first frames)))
                   [(assoc (first frames) :data (apply str (map :data frames)))]
                   frames)))
       vec))

(defn- reset-handler-state! []
  ;; extra clients (the detached-cap scenarios) are cancelled through their
  ;; pending grace timers, which never fire on their own here
  (doseq [task (vals (g/get :cli-server-grace-tasks))]
    (try (task) (catch Exception _)))
  (when-let [channel (g/get :cli-server-ws-channel)]
    ;; grace 0: the last scenario's commands are cancelled now, not after the
    ;; real default grace window (30 s) while the next scenario runs
    (try
      (binding [dispatch/*grace-period-ms* 0]
        (dispatch/disconnect! channel))
      (catch Exception _)))
  (log/set-output! :memory)
  (log/clear-entries!)
  (g/assoc! :cli-server-clock (atom 0))
  (g/assoc! :cli-server-basis-current? true)
  (g/assoc! :cli-server-channel-opts nil)
  (g/assoc! :cli-server-grace-period-ms nil)
  (g/assoc! :cli-server-grace-tasks {})
  (g/assoc! :cli-server-grace-delays [])
  (g/assoc! :cli-server-disconnected? false)
  (g/assoc! :cli-server-shutdown-ran? (atom false))
  (g/assoc! :cli-server-block-parked (promise))
  (g/assoc! :cli-server-write-late (promise))
  (g/assoc! :cli-server-late-printed (promise))
  (g/assoc! :cli-server-client-streams [])
  (g/assoc! :cli-server-sent-frames (atom []))
  (g/assoc! :cli-server-ws-channel (Object.))
  (alter-var-root #'dispatch/*server-root* (constantly "/srv/isaac"))
  (alter-var-root #'ws/*frame-sender* (constantly nil)))

(defn- parse-scopes [scopes]
  (->> (str/split (str scopes) #",")
       (map str/trim)
       (remove str/blank?)
       (map #(if (= "*" %) :* (keyword %)))
       set))

(defn- invoke-handler! []
  (with-redefs [httpkit/as-channel (fn [_request opts]
                                     (g/assoc! :cli-server-channel-opts opts)
                                     {:body :channel})]
    (let [principal (g/get :cli-server-principal)
          request   (cond-> {:websocket? true :uri "/cli" :headers {}}
                      principal (assoc :isaac/principal principal))
          response  (ws/handler request)]
      (g/should= :channel (:body response))
      (when-let [on-open (:on-open (g/get :cli-server-channel-opts))]
        (on-open (g/get :cli-server-ws-channel))))))

(defn- install-handler! []
  (reset-handler-state!)
  (let [sent-frames (g/get :cli-server-sent-frames)]
    (alter-var-root #'ws/*frame-sender* (constantly (partial capture-frame! sent-frames))))
  (invoke-handler!))

(defn cli-server-handler []
  (install-handler!))

(defn- register-fixture-commands! []
  (let [shutdown-ran? (g/get :cli-server-shutdown-ran?)
        parked        (g/get :cli-server-block-parked)
        write-late    (g/get :cli-server-write-late)
        late-printed  (g/get :cli-server-late-printed)]
    (registry/register! {:name "fx-echo"
                         :run-fn (fn [_]
                                   (loop []
                                     (when-let [line (read-line)]
                                       (println line)
                                       (recur)))
                                   0)})
    (registry/register! {:name "fx-print"
                         :run-fn (fn [{:keys [_raw-args]}] (println (str/join " " _raw-args)) 0)})
    (registry/register! {:name "fx-config"
                         :run-fn (fn [{:keys [config _raw-args]}]
                                   (println (get config (keyword (first _raw-args))))
                                   0)})
    (registry/register! {:name "fx-read" :read-only true
                         :run-fn (fn [_] (println "read ok") 0)})
    (registry/register! {:name "fx-multi" :read-only #{"list"}
                         :run-fn (constantly 0)})
    (registry/register! {:name "fx-exit"
                         :run-fn (fn [{:keys [_raw-args]}] (host/exit! (parse-long (first _raw-args))))})
    (registry/register! {:name "fx-throw"
                         :run-fn (fn [{:keys [_raw-args]}] (throw (ex-info (first _raw-args) {})))})
    (registry/register! {:name "fx-block"
                         :run-fn (fn [_]
                                   (host/on-shutdown! #(reset! shutdown-ran? true))
                                   (deliver parked true)
                                   (host/block-until-cancelled!)
                                   0)})
    ;; Wait for the test to release the final write after grace expiry returns.
    (registry/register! {:name "fx-late"
                         :run-fn (fn [_]
                                   (deliver parked true)
                                   (try
                                     (host/block-until-cancelled!)
                                     (catch InterruptedException _))
                                   (loop []
                                     (when (= ::interrupted (try (deref write-late 5000 false)
                                                                 (catch InterruptedException _ ::interrupted)))
                                       (recur)))
                                   (binding [*out* *err*] (println "on my way out") (flush))
                                   (deliver late-printed true)
                                   0)})
    (registry/register! {:name "fx-local" :local-only true :run-fn (constantly 0)})))

(defn cli-server-handler-with-fixture-commands []
  (install-handler!)
  (nexus/init! {:root "/srv/isaac"})
  (register-fixture-commands!))

(defn server-live-config-is [text]
  (reset! (nexus/get :config) (edn/read-string text)))

(defn cli-server-handler-with-fixture-commands-and-grace [grace-ms]
  (cli-server-handler-with-fixture-commands)
  (g/assoc! :cli-server-grace-period-ms (Long/parseLong (str grace-ms))))

(defn- parse-argv [argv-text]
  (let [text (str/trim argv-text)]
    (cond
      (str/starts-with? text "[") (edn/read-string text)
      (str/includes? text ",")    (mapv str/trim (str/split text #","))
      :else                        (vec (remove str/blank? (str/split text #"\s+"))))))

(defn- schedule-grace-timeout! [delay-ms f]
  (let [token (Object.)]
    (g/update! :cli-server-grace-delays (fnil conj []) delay-ms)
    (g/update! :cli-server-grace-tasks assoc token f)
    token))

(defn- cancel-grace-timeout! [token]
  (g/update! :cli-server-grace-tasks dissoc token)
  nil)

(defn- with-dispatch-bindings [f]
  (let [clock (g/get :cli-server-clock)]
    (binding [dispatch/*grace-period-ms*        (g/get :cli-server-grace-period-ms)
              dispatch/*schedule-grace-timeout* schedule-grace-timeout!
              dispatch/*cancel-grace-timeout*   cancel-grace-timeout!
              dispatch/*now-ms*                 #(swap! clock inc)
              dispatch/*basis-current?*         #(not (false? (g/get :cli-server-basis-current?)))]
      (f))))

(defn- send-client-line! [line]
  (let [on-receive (:on-receive (g/get :cli-server-channel-opts))]
    (g/should (fn? on-receive))
    (with-dispatch-bindings #(on-receive (g/get :cli-server-ws-channel) line))))

(defn server-basis-behind []
  (g/assoc! :cli-server-basis-current? false))

(defn cli-client-is-principal [name scopes]
  (g/assoc! :cli-server-principal {:name (keyword name) :scopes (parse-scopes scopes)})
  (when (g/get :cli-server-channel-opts)
    (invoke-handler!)))

(defn cli-client-sends-start [argv-text]
  (when-not (g/get :cli-server-channel-opts)
    (cli-server-handler))
  (send-client-line! (json/generate-string {:type "start" :argv (parse-argv argv-text)})))

(defn cli-client-sends-stdin [text]
  (if (g/get :cli-server-disconnected?)
    (let [stream-id (:stream-id (first @(g/get :cli-server-sent-frames)))]
      (dispatch/-send-stdin! stream-id text)
      ;; In this fixture the detached command echoes the line. Wait for that
      ;; write so an attach checks replay, not subsequent live delivery.
      (let [buffered? #(seq (get-in @@#'dispatch/streams [stream-id :buffer]))]
        (helper/await-condition buffered? 5000)
        (g/should (buffered?))))
    (send-client-line! (json/generate-string {:type "stdin"
                                              :data (codec/base64-encode (.getBytes text))}))))

(defn cli-client-sends-stdin-close []
  (send-client-line! (json/generate-string {:type "stdin-close"})))

(defn cli-client-attaches-to-issued-stream []
  (let [stream-id (:stream-id (first @(g/get :cli-server-sent-frames)))]
    (g/assoc! :cli-server-ws-channel (Object.))
    (g/assoc! :cli-server-disconnected? false)
    (send-client-line! (json/generate-string {:type "attach" :stream-id stream-id}))))

(defn cli-client-disconnects []
  (let [on-close (:on-close (g/get :cli-server-channel-opts))]
    (g/should (fn? on-close))
    (g/assoc! :cli-server-disconnected? true)
    (with-dispatch-bindings #(on-close (g/get :cli-server-ws-channel) 1000))))

(defn- frame-type-expected? [expected-types frame]
  (contains? expected-types (:type frame)))

(defn- index-table [table]
  (if (some #(= "#index" %) (:headers table))
    table
    {:headers (into ["#index"] (:headers table))
     :rows    (mapv (fn [idx row] (into [(str idx)] row))
                    (range)
                    (:rows table))}))

(defn- handler-frame-result [table]
  (let [expected-types (->> (:rows table) (map first) set)
        entries        (->> (frames-for-matching)
                            (filter (partial frame-type-expected? expected-types))
                            vec)]
    (match/match-entries (if (contains? expected-types "attach-ack") (index-table table) table) entries)))

(defn handler-sends-frames [table]
  (helper/await-condition #(empty? (:failures (handler-frame-result table))) 15000)
  (g/should= [] (:failures (handler-frame-result table))))

(defn grace-window-elapses []
  ;; Do not cancel fx-block before it registers its shutdown hook.
  (deref (g/get :cli-server-block-parked) 5000 nil)
  (doseq [[token task] (g/get :cli-server-grace-tasks)]
    (when (= task (get (g/get :cli-server-grace-tasks) token))
      (g/update! :cli-server-grace-tasks dissoc token)
      (task))))

(defn grace-window-scheduled-for [ms]
  (g/should= [ms] (g/get :cli-server-grace-delays)))

(defn- start-acked-ids []
  (->> @(g/get :cli-server-sent-frames) (filter #(= "start-ack" (:type %))) (mapv :stream-id)))

(defn clients-start-and-disconnect [n argv-text]
  (when-not (g/get :cli-server-channel-opts)
    (cli-server-handler))
  (let [{:keys [on-receive on-close]} (g/get :cli-server-channel-opts)
        before (count (start-acked-ids))]
    (dotimes [_ n]
      (let [channel (Object.)]
        (with-dispatch-bindings
          #(do (on-receive channel (json/generate-string {:type "start" :argv (parse-argv argv-text)}))
               (on-close channel 1000)))))
    (g/assoc! :cli-server-client-streams (subvec (start-acked-ids) before))))

(defn- detached-limit-cancels []
  (->> (log/get-entries)
       (filter #(and (= :cli/command-finished (:event %)) (= :detached-limit (:reason %))))
       (map :stream-id)
       set))

(defn only-client-cancelled-for-limit [n]
  (let [id (nth (g/get :cli-server-client-streams) (dec n))]
    (g/should= #{id} (detached-limit-cancels))))

(defn none-cancelled-for-limit []
  (g/should= #{} (detached-limit-cancels)))

(defn hosted-command-started []
  (g/should= true (deref (g/get :cli-server-block-parked) 5000 false)))

(defn late-output-leaves-no-stream []
  (let [stream-id (:stream-id (first @(g/get :cli-server-sent-frames)))]
    (deliver (g/get :cli-server-write-late) true)
    (g/should= true (deref (g/get :cli-server-late-printed) 5000 false))
    (g/should= {} (select-keys @@#'dispatch/streams [stream-id]))))

(defn hosted-command-running []
  (g/should (dispatch/task-running?)))

(defn hosted-command-not-running []
  (helper/await-condition #(not (dispatch/task-running?)) 5000)
  (g/should-not (dispatch/task-running?)))

(defn hosted-shutdown-ran []
  (g/should @(g/get :cli-server-shutdown-ran?)))

(defn process-state-snapshotted []
  (g/assoc! :cli-server-process-state
            {:config   (config/process-memo-snapshot)
             :logger   (dissoc (log/snapshot) :entries)
             :nexus    (nexus/necho)
             :registry (registry/snapshot)}))

(defn process-state-unchanged []
  (g/should= (g/get :cli-server-process-state)
             {:config   (config/process-memo-snapshot)
              :logger   (dissoc (log/snapshot) :entries)
              :nexus    (nexus/necho)
              :registry (registry/snapshot)}))

(g/after-scenario reset-handler-state!)

(def cli-log-entries-match #'foundation-log/log-entries-match)
(def cli-log-entries-dont-match #'foundation-log/log-entries-dont-match)

(defgiven "the cli-server handler" isaac.cli-server.cli-server-steps/cli-server-handler)
(defgiven "the cli-server handler with the fixture commands registered" isaac.cli-server.cli-server-steps/cli-server-handler-with-fixture-commands)
(defgiven #"^the cli-server handler with the fixture commands registered and grace window (\d+) ms$"
  isaac.cli-server.cli-server-steps/cli-server-handler-with-fixture-commands-and-grace)
(defgiven "the server's live config is:" isaac.cli-server.cli-server-steps/server-live-config-is)
(defgiven "the server process state is snapshotted" isaac.cli-server.cli-server-steps/process-state-snapshotted)
(defgiven "the server's loaded module basis is behind the on-disk basis" isaac.cli-server.cli-server-steps/server-basis-behind)
(defgiven "the /cli client is principal {name:string} with scopes {scopes:string}"
  isaac.cli-server.cli-server-steps/cli-client-is-principal)

(defwhen "a /cli client sends start with argv {argv:string}" isaac.cli-server.cli-server-steps/cli-client-sends-start)
(defwhen "the /cli client sends stdin {text:string}" isaac.cli-server.cli-server-steps/cli-client-sends-stdin)
(defwhen "the /cli client sends stdin-close" isaac.cli-server.cli-server-steps/cli-client-sends-stdin-close)
(defwhen "the /cli client disconnects" isaac.cli-server.cli-server-steps/cli-client-disconnects)
(defwhen "a /cli client sends attach with the issued stream-id" isaac.cli-server.cli-server-steps/cli-client-attaches-to-issued-stream)
(defwhen "the grace window elapses" isaac.cli-server.cli-server-steps/grace-window-elapses)
(defthen "the server holds the detached command for {ms:int} ms" isaac.cli-server.cli-server-steps/grace-window-scheduled-for)
(defwhen "the server's live config changes to:" isaac.cli-server.cli-server-steps/server-live-config-is)
(defwhen "the hosted command has started" isaac.cli-server.cli-server-steps/hosted-command-started)
(defwhen "{n:int} more /cli clients each send start with argv {argv:string} and disconnect, one after another"
  isaac.cli-server.cli-server-steps/clients-start-and-disconnect)
(defthen "only the command of client {n:int} was cancelled for the detached limit" isaac.cli-server.cli-server-steps/only-client-cancelled-for-limit)
(defthen "no command was cancelled for the detached limit" isaac.cli-server.cli-server-steps/none-cancelled-for-limit)
(defthen "the command's output after its cancel leaves no stream entry behind" isaac.cli-server.cli-server-steps/late-output-leaves-no-stream)

(defthen "the handler sends frames:" isaac.cli-server.cli-server-steps/handler-sends-frames)
(defthen "the hosted command is still running" isaac.cli-server.cli-server-steps/hosted-command-running)
(defthen "the hosted command is no longer running" isaac.cli-server.cli-server-steps/hosted-command-not-running)
(defthen "the hosted command's shutdown fn ran" isaac.cli-server.cli-server-steps/hosted-shutdown-ran)
(defthen "the server process state is unchanged" isaac.cli-server.cli-server-steps/process-state-unchanged)
(defthen "the cli log has entries matching:" isaac.cli-server.cli-server-steps/cli-log-entries-match)
(defthen "the cli log has no entries matching:" isaac.cli-server.cli-server-steps/cli-log-entries-dont-match)
