(ns isaac.cli-server.detached-cap-spec
  "A long grace window must not let detached streams pile up: past
   config:cli-server.max-detached (default 32) the oldest detached stream is
   cancelled and logged with :reason :detached-limit."
  (:require
    [cheshire.core :as json]
    [isaac.cli-server.dispatch :as sut]
    [isaac.foundation.cli.host :as host]
    [isaac.foundation.cli.registry :as registry]
    [isaac.foundation.logger :as log]
    [isaac.foundation.nexus :as nexus]
    [speclj.core :refer :all]))

(defn- start! [channel argv send!]
  (sut/receive-line! channel (json/generate-string {:type "start" :argv argv}) send!))

(defn- finished [reason]
  (->> @log/captured-logs
       (filter #(and (= :cli/command-finished (:event %)) (= reason (:reason %))))
       (map :stream-id)
       set))

(defn- drop-streams!
  "Start one parked command per id, drop each socket in order (clock 1, 2, 3 …),
   and return the ids cancelled for the cap. Fire remaining timers to clean up."
  [cfg ids]
  (let [cancelled (atom #{})
        timers    (atom [])]
    (registry/register! {:name "parked" :run-fn (fn [_] (host/block-until-cancelled!) 0)})
    (nexus/-with-nexus {:root "/srv/isaac" :config cfg}
      (let [ids* (atom ids)]
        (binding [sut/*server-root*            "/srv/isaac"
                  sut/*stream-id-factory*      #(let [id (first @ids*)] (swap! ids* rest) id)
                  sut/*schedule-grace-timeout* (fn [_ f] (swap! timers conj f) f)
                  sut/*cancel-grace-timeout*   (fn [_] nil)]
          (doseq [_ ids]
            (let [channel (Object.)]
              (start! channel ["parked"] (fn [_]))
              (sut/disconnect! channel)))
          (reset! cancelled (finished :detached-limit))
          (doseq [expire! @timers]
            (expire!)))))
    @cancelled))

(describe "cli-server detached-stream cap"
  (around [it]
    (binding [sut/*principal* nil]
      (log/capture-logs (it))))

  (it "cancels the oldest detached stream past config:cli-server.max-detached"
    (should= #{"s-1"} (drop-streams! (atom {:cli-server {:max-detached 2}}) ["s-1" "s-2" "s-3"])))

  (it "evicts the earliest disconnect when several share a timestamp"
    (let [ids (into ["z-first"] (map #(str "next-" %) (range 10)))]
      (binding [sut/*now-ms* (constantly 42)]
        (should= #{"z-first"} (drop-streams! (atom {:cli-server {:max-detached 10}}) ids)))))

  (it "cancels as many of the oldest as it takes to get back under the cap"
    (should= #{"s-1" "s-2"} (drop-streams! (atom {:cli-server {:max-detached 1}}) ["s-1" "s-2" "s-3"])))

  (it "holds 32 detached streams by default"
    (let [ids (mapv #(str "s-" %) (range 1 34))]
      (should= #{"s-1"} (drop-streams! (atom {}) ids))))

  (it "leaves attached streams out of the count"
    (let [cfg (atom {:cli-server {:max-detached 1}})
          timer (atom nil)]
      (registry/register! {:name "parked" :run-fn (fn [_] (host/block-until-cancelled!) 0)})
      (nexus/-with-nexus {:root "/srv/isaac" :config cfg}
        (binding [sut/*server-root*            "/srv/isaac"
                  sut/*schedule-grace-timeout* (fn [_ f] (reset! timer f))
                  sut/*cancel-grace-timeout*   (fn [_] nil)]
          (let [live (Object.) gone (Object.)]
            (binding [sut/*stream-id-factory* (constantly "live")] (start! live ["parked"] (fn [_])))
            (binding [sut/*stream-id-factory* (constantly "gone")] (start! gone ["parked"] (fn [_])))
            (sut/disconnect! gone)
            (should= #{} (finished :detached-limit))
            (@timer)
            (binding [sut/*grace-period-ms* 0]
              (sut/disconnect! live))))))))

(describe "cli-server stream table after a cancel"
  (around [it]
    (binding [sut/*principal* nil]
      (log/capture-logs (it))))

  (it "leaves no entry behind when a cancelled command prints after its stream was destroyed"
    (let [printed (promise)
          running (promise)
          write-now (promise)]
      (registry/register! {:name "late-printer"
                           :run-fn (fn [_]
                                     (deliver running true)
                                     (try
                                       (host/block-until-cancelled!)
                                       (catch InterruptedException _))
                                     (loop []
                                       (when (= ::interrupted (try (deref write-now 5000 nil)
                                                                   (catch InterruptedException _ ::interrupted)))
                                         (recur)))
                                     (binding [*out* *err*] (println "on my way out") (flush))
                                     (deliver printed true)
                                     0)})
      (nexus/-with-nexus {:root "/srv/isaac" :config (atom {})}
        (binding [sut/*server-root*            "/srv/isaac"
                  sut/*stream-id-factory*      (constantly "s-ghost")
                  sut/*grace-period-ms*        1
                  sut/*schedule-grace-timeout* (fn [_ f] (f) ::elapsed)]
          (let [channel (Object.)]
            (start! channel ["late-printer"] (fn [_]))
            (should= true (deref running 5000 false))
            (sut/disconnect! channel))))
      (deliver write-now true)
      (should= true (deref printed 5000 false))
      (should= {} (select-keys @@#'sut/streams ["s-ghost"])))))
