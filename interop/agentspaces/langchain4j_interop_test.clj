;; Copyright 2026 Bad Monkey, Inc.
;;
;; Licensed under the Apache License, Version 2.0 (the "License");
;; you may not use this file except in compliance with the License.
;; You may obtain a copy of the License at
;;
;;     https://www.apache.org/licenses/LICENSE-2.0
;;
;; Unless required by applicable law or agreed to in writing, software
;; distributed under the License is distributed on an "AS IS" BASIS,
;; WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
;; See the License for the specific language governing permissions and
;; limitations under the License.

(ns agentspaces.langchain4j-interop-test
  "Message parts from Clojure (srad/agentspaces-springai-agent.md section 10.14): Clojure code calls the fleet
  model and keeps a conversation in the shared session log through the LangChain4j library, by Java interop, and a
  model's reasoning and its provider signature arrive intact on both paths. Run with interop/run-langchain4j.sh."
  (:require [clojure.test :refer [deftest is testing]])
  (:import (ai.badmonkey.agentspaces.langchain4j LangChain4jFleet LangChain4jSettings$ModelClient
                                                 LangChain4jSettings$ModelServer)
           (ai.badmonkey.agentspaces.langchain4j.memory SpaceSessionStore)
           (ai.badmonkey.agentspaces.langchain4j.model ModelCatalog WireMapping)
           (ai.badmonkey.agentspaces.runtime FleetRuntime PropertiesLoader)
           (dev.langchain4j.data.message AiMessage UserMessage)
           (dev.langchain4j.model.chat ChatModel)
           (dev.langchain4j.model.chat.request ChatRequest)
           (dev.langchain4j.model.chat.response ChatResponse)
           (java.net ServerSocket)
           (java.time Duration)))

(def signature (str WireMapping/PAYLOAD_PREFIX "anthropic.signature"))

(defn- free-port []
  (with-open [s (ServerSocket. 0)] (.getLocalPort s)))

(defn- runtime [port seed]
  (FleetRuntime/start
    (PropertiesLoader/flat
      (cond-> {"agentspaces.bind" (str "127.0.0.1:" port)
               "agentspaces.groups[0].name" "clj-parts"
               "agentspaces.groups[0].founding" "clj-message-parts-v1"
               "agentspaces.groups[0].spaces[0].name" "model-requests"
               "agentspaces.groups[0].spaces[0].settle-window-millis" "100"
               "agentspaces.groups[0].spaces[1].name" "conversations"
               "agentspaces.groups[0].spaces[1].settle-window-millis" "100"}
        seed (assoc "agentspaces.groups[0].seeds[0]" (str "127.0.0.1:" seed))))))

(def thinker
  "A model that thinks."
  (reify ChatModel
    (^ChatResponse doChat [_ ^ChatRequest _request]
      (-> (ChatResponse/builder)
          (.aiMessage (-> (AiMessage/builder) (.text "Take the ICE 578") (.thinking "weighing rail")
                          (.attributes {signature "sig-1"}) (.build)))
          (.build)))))

(defn- await-true [f]
  (loop [n 300] (cond (f) true (zero? n) false :else (do (Thread/sleep 100) (recur (dec n))))))

(deftest clojure-code-gets-reasoning-and-its-signature
  (let [seed (free-port)]
    (with-open [server (runtime seed nil)
                client (runtime (free-port) seed)]
      (-> (LangChain4jFleet/builder server) (.modelServer (LangChain4jSettings$ModelServer/on)) (.build)
          (.modelServer (ModelCatalog/of "thinker" thinker)))
      (let [fleet (-> (LangChain4jFleet/builder client) (.modelClient (LangChain4jSettings$ModelClient/of "thinker"))
                      (.build))
            answer (.chat (.chatModel fleet)
                          (-> (ChatRequest/builder) (.messages [(UserMessage/from "which way?")]) (.build)))
            ai (.aiMessage answer)]
        (testing "the fleet model's reasoning reaches Clojure code"
          (is (= "weighing rail" (.thinking ai)))
          (is (= "sig-1" (get (.attributes ai) signature))))
        (testing "the conversation in the session log keeps it, read on another peer"
          (let [store (SpaceSessionStore. (.space (.group (.context client)) "conversations") (Duration/ofHours 1) 0
                                          "clojure")
                reader (SpaceSessionStore. (.space (.group (.context server)) "conversations") (Duration/ofHours 1) 0
                                           "reader")]
            (.updateMessages store "trip-C1" [(UserMessage/from "which way?") ai])
            (is (await-true #(= 2 (count (.getMessages reader "trip-C1")))))
            (let [stored ^AiMessage (second (.getMessages reader "trip-C1"))]
              (is (= "weighing rail" (.thinking stored)))
              (is (= "sig-1" (get (.attributes stored) signature))))))))))
