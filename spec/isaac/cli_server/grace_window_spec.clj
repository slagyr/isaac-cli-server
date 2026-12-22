(ns isaac.cli-server.grace-window-spec
  "The reattach grace window comes from config:cli-server.grace-ms (hot-reloaded,
   read when the socket drops), defaults to 30 s, and is advertised in start-ack
   so isaac remote knows how long to retry fast."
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

(defn- drop-and-capture-grace
  "Start a parked command under `cfg`, run `before-drop!`, drop the socket, and
   return [start-ack, the delay the grace timer was scheduled with, expired?]. The timer
   fires at once, so the parked command is cancelled before the example ends."
  [cfg before-drop!]
  (let [sent      (atom [])
        delays    (atom [])
        channel   (Object.)
        stream-id (str (gensym "stream-grace-"))]   ; unique: a cancelled command's last stderr can trail into a reused id
    (registry/register! {:name "parked" :run-fn (fn [_] (host/block-until-cancelled!) 0)})
    (nexus/-with-nexus {:root "/srv/isaac" :config cfg}
      (binding [sut/*server-root*            "/srv/isaac"
                sut/*stream-id-factory*      (constantly stream-id)
                sut/*schedule-grace-timeout* (fn [delay-ms f] (swap! delays conj delay-ms) (f) ::elapsed)
                sut/*cancel-grace-timeout*   (fn [_] nil)]
        (start! channel ["parked"] #(swap! sent conj %))
        (before-drop!)
        (sut/disconnect! channel)))
    [(some-> (first @sent) (update :stream-id #(when (= stream-id %) "stream-grace")))
     (first @delays)
     (boolean (some #(= :grace-window-expired (:reason %)) @log/captured-logs))]))

(defn- reattach-and-capture-ack
  "Start a parked command under `cfg`, run `before-drop!`, drop the socket, reattach
   on a new channel and capture the attach-ack. Then drop again and fire that grace
   timer by hand, so the command is cancelled and no detached stream outlives the
   example (the detached-cap spec counts them)."
  [cfg before-drop!]
  (let [sent      (atom [])
        timers    (atom [])
        channel   (Object.)
        stream-id (str (gensym "stream-ack-"))]
    (registry/register! {:name "parked" :run-fn (fn [_] (host/block-until-cancelled!) 0)})
    (nexus/-with-nexus {:root "/srv/isaac" :config cfg}
      (binding [sut/*server-root*            "/srv/isaac"
                sut/*stream-id-factory*      (constantly stream-id)
                sut/*schedule-grace-timeout* (fn [_ f] (swap! timers conj f) f)
                sut/*cancel-grace-timeout*   (fn [_] nil)]
        (start! channel ["parked"] (fn [_]))
        (before-drop!)
        (sut/disconnect! channel)
        (let [channel-2 (Object.)]
          (sut/receive-line! channel-2 (json/generate-string {:type "attach" :stream-id stream-id}) #(swap! sent conj %))
          (sut/disconnect! channel-2))
        ((last @timers))))
    (some-> (first @sent) (update :stream-id #(when (= stream-id %) "stream-ack")))))

(describe "cli-server grace window"
  (around [it]
    (binding [sut/*principal* nil]
      (log/capture-logs (it))))

  (it "holds a detached stream for config:cli-server.grace-ms"
    (let [[_ delay-ms] (drop-and-capture-grace (atom {:cli-server {:grace-ms 7000}}) (fn []))]
      (should= 7000 delay-ms)))

  (it "expires the detached stream even if the timer fires before scheduling returns"
    (let [[_ _ expired?] (drop-and-capture-grace (atom {:cli-server {:grace-ms 1}}) (fn []))]
      (should expired?)))

  (it "defaults the grace window to 30 s when config sets none"
    (let [[_ delay-ms] (drop-and-capture-grace (atom {}) (fn []))]
      (should= 30000 delay-ms)))

  (it "reads grace-ms when the socket drops, so a hot-reloaded value applies to running commands"
    (let [cfg (atom {:cli-server {:grace-ms 7000}})
          [_ delay-ms] (drop-and-capture-grace cfg #(swap! cfg assoc-in [:cli-server :grace-ms] 12000))]
      (should= 12000 delay-ms)))

  (it "treats a negative grace-ms as no grace: the command is cancelled when the socket drops"
    (let [[_ delay-ms expired?] (drop-and-capture-grace (atom {:cli-server {:grace-ms -5}}) (fn []))]
      (should= nil delay-ms)
      (should expired?)))

  (it "cancels at once with grace-ms 0 instead of leaking the detached stream"
    (let [[_ delay-ms expired?] (drop-and-capture-grace (atom {:cli-server {:grace-ms 0}}) (fn []))]
      (should= nil delay-ms)
      (should expired?)))

  (it "advertises the grace window in start-ack"
    (let [[ack _] (drop-and-capture-grace (atom {:cli-server {:grace-ms 7000}}) (fn []))]
      (should= {:type "start-ack" :stream-id "stream-grace" :grace-ms 7000} ack)))

  (it "advertises the grace window in force at reattach in attach-ack, so a hot-reloaded value reaches a running proxy"
    (let [cfg (atom {:cli-server {:grace-ms 7000}})]
      (should= {:type "attach-ack" :stream-id "stream-ack" :grace-ms 12000}
               (reattach-and-capture-ack cfg #(swap! cfg assoc-in [:cli-server :grace-ms] 12000)))))

  (it "ignores an old grace callback after reattaching and dropping again"
    (let [timers (atom [])
          first-channel (Object.)
          next-channel (Object.)
          stream-id (str (gensym "stream-"))]
      (registry/register! {:name "parked" :run-fn (fn [_] (host/block-until-cancelled!) 0)})
      (nexus/-with-nexus {:root "/srv/isaac"}
        (binding [sut/*stream-id-factory*      (constantly stream-id)
                  sut/*schedule-grace-timeout* (fn [_ f] (swap! timers conj f) f)
                  sut/*cancel-grace-timeout*   (fn [_] nil)]
          (start! first-channel ["parked"] (constantly nil))
          (sut/disconnect! first-channel)
          (sut/receive-line! next-channel (json/generate-string {:type "attach" :stream-id stream-id}) (constantly nil))
          (sut/disconnect! next-channel)
          ((first @timers))
          (should (sut/task-running?))
          ((last @timers))
          (should-not (sut/task-running?))))))

  (it "advertises the default grace window in attach-ack when config sets none"
    (should= {:type "attach-ack" :stream-id "stream-ack" :grace-ms 30000}
             (reattach-and-capture-ack (atom {}) (fn [])))))
