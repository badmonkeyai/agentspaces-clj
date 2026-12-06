;; Copyright 2026 Bad Monkey, Inc.
;;
;; Licensed under the Apache License, Version 2.0 (the "License");
;; you may not use this file except in compliance with the License.
;; You may obtain a copy of the License at
;;
;;      https://www.apache.org/licenses/LICENSE-2.0
;;
;; Unless required by applicable law or agreed to in writing, software
;; distributed under the License is distributed on an "AS IS" BASIS,
;; WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
;; See the License for the specific language governing permissions and
;; limitations under the License.

(ns agentspaces.models-test
  "Message parts from Clojure with no model framework (srad/agentspaces-springai-agent.md
  §10.15): agentspaces.models calls the fleet model service and
  agentspaces.sessions keeps the conversation in the shared session log, and a
  model's reasoning with its provider signature arrives intact both ways. The
  model server is a script over the records a Spring AI or LangChain4j model
  server writes; interop/run-langchain4j.sh runs the namespaces against
  LangChain4j's own server and store."
  (:require [clojure.test :refer [deftest is testing]]
            [agentspaces.fleet :as fleet]
            [agentspaces.models :as models]
            [agentspaces.sessions :as sessions])
  (:import (ai.badmonkey.agentspaces.api.space Lease Matchers Space TakenEntry Template)
           (ai.badmonkey.agentspaces.springai.model.wire ModelCancel ModelChunk ModelRequest ModelResponse SessionEventRecord WireGeneration
                                                         WireMessage WirePart WirePayload WireUsage)
           (java.time Duration Instant)
           (java.util Optional)))

(defn- free-port [] (ai.badmonkey.agentspaces.test.Ports/free))

(defn- await-truthy [timeout-ms f]
  (let [deadline (+ (System/nanoTime) (* timeout-ms 1000000))]
    (loop []
      (or (f)
          (when (< (System/nanoTime) deadline)
            (Thread/sleep 100)
            (recur))))))

(defn- config [port seed-port]
  {:bind (str "127.0.0.1:" port)
   :tick "200ms"
   :group {:name "clj-models"
           :founding "clj-models-v1"
           :seeds (if seed-port [(str "127.0.0.1:" seed-port)] [])
           :membership-tuning {:probe "2s" :indirect 2}
           :spaces [{:name "model-requests" :settle "150ms"} {:name "conversations" :settle "150ms"}]}})

(defn- scripted-thinker
  "A thinking model on a space: answers each request for \"thinker\" with
  reasoning signed sig-1, and keeps what it was sent. Answers [received stop!]."
  [^Space space]
  (let [received (atom [])
        running (atom true)
        template (.where (Template/of ModelRequest) "model" (Matchers/eq "thinker"))
        worker (future
                 (while @running
                   (let [^Optional taken (.take space template (Lease/of (Duration/ofSeconds 30)) (Duration/ofMillis 200))]
                     (when (.isPresent taken)
                       (let [^TakenEntry t (.get taken)
                             ^ModelRequest request (.entry t)
                             turn (count (swap! received conj request))
                             reasoning (WirePart. WirePart/REASONING (str "weighing rail, turn " turn) "" nil nil nil
                                                  (WirePayload. "anthropic" "signature" "sig-1") {} "" "")
                             answer (WireMessage. "assistant" "Take the ICE 578" [] [] [] {} [reasoning])]
                         (.complete space t (ModelResponse. (.requestId request) "thinker"
                                                            [(WireGeneration. answer "STOP")] (WireUsage. (int 12) (int 30) (int 42))
                                                            nil "scripted" 1)
                                    (Lease/of (Duration/ofMinutes 2))))))))]
    [received (fn [] (reset! running false) (deref worker 2000 nil))]))

(deftest clojure-carries-reasoning-and-its-signature-through-the-model-service-and-the-session-log
  (let [port-a (free-port)
        server (fleet/start (config port-a nil))
        client (fleet/start (config (free-port) port-a))
        [received stop!] (scripted-thinker (fleet/space server "model-requests"))]
    (try
      (let [svc (models/service client {:model "thinker" :timeout "30s"})
            first-reply (models/chat svc ["which way?"])]
        (testing "from the model: the reasoning and its signature"
          (is (= "Take the ICE 578" (:text first-reply)))
          (is (= "weighing rail, turn 1" (models/thinking first-reply)))
          (is (= "sig-1" (get-in first-reply [:reasoning 0 :payload :data])))
          (is (= 42 (get-in first-reply [:usage :total]))))
        (testing "back to the model: a reply map goes into the next call as it came"
          (let [second-reply (models/chat svc ["which way?" first-reply "and after Basel?"])
                ^WireMessage replayed (nth (.messages ^ModelRequest (nth @received 1)) 1)]
            (is (= "weighing rail, turn 2" (models/thinking second-reply)))
            (is (= "assistant" (.role replayed)))
            (is (= "sig-1" (.data (.payload ^WirePart (first (.parts replayed))))))))
        (testing "through the session log: the conversation on another peer, parts intact"
          (let [log (sessions/log client {:agent "clj"})
                reader (sessions/log server)]
            (sessions/append! log "trip-C1" ["which way?"])
            (sessions/append! log "trip-C1" [first-reply])
            (is (await-truthy 30000 #(= 2 (count (sessions/messages reader "trip-C1")))))
            (is (= "sig-1" (get-in (sessions/messages reader "trip-C1") [1 :reasoning 0 :payload :data])))
            (testing "a turn through the session: history to the model, the turn and the answer appended"
              (let [third (sessions/chat! log "trip-C1" svc ["and after Basel?"])]
                (is (= "weighing rail, turn 3" (models/thinking third)))
                (is (= ["user" "assistant" "user"] (mapv #(.role ^WireMessage %) (.messages ^ModelRequest (nth @received 2)))))
                (is (= [1 2 3 4] (mapv #(.seq ^SessionEventRecord %) (sessions/events log "trip-C1"))))
                (is (= [1 2 3 3] (mapv #(.version ^SessionEventRecord %) (sessions/events log "trip-C1"))))
                (is (= [:user :assistant :user :assistant] (mapv :role (sessions/messages log "trip-C1"))))))
            (sessions/delete! log "trip-C1")
            (is (not (sessions/exists? log "trip-C1")))
            (is (empty? (sessions/messages log "trip-C1"))))))
      (finally
        (stop!)
        (fleet/stop! client)
        (fleet/stop! server)))))

(deftest a-boundary-keeps-only-the-events-it-names-and-what-follows-it
  (let [event (fn [id seq type text]
                (SessionEventRecord. id "s" seq 1 Instant/EPOCH type "USER" text
                                     (when (= type "MESSAGE") (WireMessage. "user" text [] [] [] {}))
                                     (if (= type "COMPACTION")
                                       {"pinnedEventIds" "[\"e1\"]" "summaryEventIds" "[]" "preservedEventIds" "[]"}
                                       {})
                                     {} false))
        log [(event "e1" 1 "MESSAGE" "pinned") (event "e2" 2 "MESSAGE" "dropped")
             (event "b" 3 "COMPACTION" "") (event "e4" 4 "MESSAGE" "after")]]
    (is (= ["pinned" "after"] (mapv #(.text ^SessionEventRecord %) (sessions/active-view log))))))

(deftest messages-round-trip-through-maps
  (let [tool {:role :tool :id "c1" :name "trains" :text "[]" :error true}
        back (models/wire->map (models/->wire tool))]
    (is (= {:role :tool :id "c1" :name "trains" :text "[]" :error true} (dissoc back :content)))
    (is (= "user" (.role (models/->wire "hello"))))))

;; ------------------------------------------------------------------ streaming (§10.16)

(defn- chunk [id attempt seq text parts last]
  (ModelChunk. id (int attempt) (int seq)
               [(WireGeneration. (WireMessage. "assistant" text [] [] [] {} parts) (when last "STOP"))]
               last (when last (WireUsage. (int 4) (int 6) (int 10))) nil (str "server-a" attempt)))

(defn- take-request [^Space space model]
  (let [^java.util.Optional t (.take space (.where (Template/of ModelRequest) "model" (Matchers/eq model))
                                     (Lease/of (Duration/ofSeconds 30)) (Duration/ofSeconds 20))]
    (.get t)))

(deftest a-stream-arrives-in-order-and-a-higher-attempt-starts-it-over
  (let [system (fleet/start (config (free-port) nil))
        space (fleet/space system "model-requests")]
    (try
      (let [server (future
                     (let [^TakenEntry t (take-request space "thinker")
                           id (.requestId ^ModelRequest (.entry t))
                           partial (WirePart. WirePart/REASONING "weighing rail" "" nil nil nil nil {"partial" "true"} "" "")
                           signed (WirePart. WirePart/REASONING "" "" nil nil nil (WirePayload. "anthropic" "signature" "sig-S1") {} "" "")]
                       (.write space (chunk id 1 0 "Take th" [] false) (Lease/of (Duration/ofMinutes 1)))
                       (Thread/sleep 300)
                       (.write space (chunk id 2 1 "ICE 578" [signed] true) (Lease/of (Duration/ofMinutes 1)))
                       (.write space (chunk id 2 0 "Take the " [partial] false) (Lease/of (Duration/ofMinutes 1)))
                       (.complete space t)))
            texts (atom []) thoughts (atom []) restarts (atom [])
            reply (models/stream (models/service system {:model "thinker" :timeout "20s"}) ["Which way?"]
                                 {:on-text #(swap! texts conj %) :on-thinking #(swap! thoughts conj %)
                                  :on-restart #(swap! restarts conj [%1 %2])})]
        (deref server 5000 nil)
        (is (= "Take the ICE 578" (:text reply)))
        (is (= [[1 2]] @restarts))
        (is (= ["Take th" "Take the " "ICE 578"] @texts))
        (is (= ["weighing rail"] @thoughts))
        (is (= "weighing rail" (models/thinking reply)))
        (is (= "sig-S1" (get-in reply [:reasoning 0 :payload :data])))
        (is (= 10 (get-in reply [:usage :total])))
        (is (= "server-a2" (:served-by reply))))
      (finally (fleet/stop! system)))))

(deftest a-stream-that-does-not-finish-is-cancelled-at-the-timeout
  (let [system (fleet/start (config (free-port) nil))
        space (fleet/space system "model-requests")]
    (try
      (let [server (future
                     (let [^TakenEntry t (take-request space "slow")]
                       (.write space (chunk (.requestId ^ModelRequest (.entry t)) 1 0 "hm" [] false) (Lease/of (Duration/ofMinutes 1)))))
            failure (try (models/stream (models/service system {:model "slow" :timeout "2s"}) ["Which way?"]) nil
                         (catch clojure.lang.ExceptionInfo e (ex-message e)))]
        (deref server 5000 nil)
        (is (re-find #"did not finish within" (str failure)))
        (is (await-truthy 10000 #(seq (.readAll space (Template/of ModelCancel) 10))))
        (is (= (.value (fleet/peer-id system)) (.requester ^ModelCancel (first (.readAll space (Template/of ModelCancel) 10))))))
      (finally (fleet/stop! system)))))
