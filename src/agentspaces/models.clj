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

(ns agentspaces.models
  "The fleet model service from Clojure, as data, with no model framework.

  A call writes a `ModelRequest` into the model space and takes the
  `ModelResponse` a model server writes: the records and the protocol of the
  Spring AI and LangChain4j clients, so any of their model servers answers.
  Messages are maps; a reply is a message map too, so it goes back into the
  next call as it came, reasoning and provider signature included.

      (def models (models/service system {:model \"thinker\"}))
      (def reply (models/chat models [\"Which way to Basel?\"]))
      (:text reply)        ;=> \"Take the ICE 578\"
      (:reasoning reply)   ;=> [{:kind \"reasoning\" :text \"...\" :payload {...}}]
      (models/chat models [\"Which way to Basel?\" reply \"And after that?\"])

  A message is a string (a user line) or a map:
    {:role :user|:system|:assistant|:tool :text \"...\"}
    {:role :tool :id \"c1\" :name \"trains\" :text \"[]\" :error true}   ; a tool's result
  A reply adds :tool-calls [{:id :name :arguments}], :parts (every part,
  reasoning among them), :reasoning (the reasoning parts), :usage,
  :finish-reason, :model and :served-by.

  Only an answer from a peer the fleet's Authorizer permits to serve the model
  (MODEL_SERVE) is taken. The caller runs the tools a reply asks for; a server
  never runs them."
  (:require [agentspaces.core :as core]
            [agentspaces.fleet :as fleet]
            [clojure.string :as str])
  (:import (ai.badmonkey.agentspaces.api.space Space SpaceEvent SpaceEvent$Kind SpaceListener Space$Issued
                                               Subscription TakenEntry Template Matchers Lease)
           (ai.badmonkey.agentspaces.api.spi Authorizer Authorizer$Operation)
           (ai.badmonkey.agentspaces.common.id AgentId)
           (ai.badmonkey.agentspaces.springai.model.wire ModelCancel ModelChunk ModelRequest ModelResponse WireGeneration WireMedia
                                                         WireMessage WireOptions WirePart WirePayload WireToolCall
                                                         WireToolDefinition WireToolResponse WireUsage)
           (java.time Duration Instant)
           (java.util Optional UUID)
           (java.util.concurrent CompletableFuture TimeUnit TimeoutException)))

(def default-space
  "The model service's space unless told otherwise, as in the Spring and
  LangChain4j clients."
  "model-requests")

;; ------------------------------------------------------------- maps <-> wire

(defn- kw->role [role]
  (if (keyword? role) (name role) (str role)))

(defn- payload->map [^WirePayload p]
  (when p {:provider (.provider p) :kind (.kind p) :data (.data p)}))

(defn- map->payload ^WirePayload [{:keys [provider kind data] :as p}]
  (when p (WirePayload. provider kind data)))

(defn- call->map [^WireToolCall c]
  {:id (.id c) :name (.name c) :arguments (.arguments c)})

(defn- map->call ^WireToolCall [{:keys [id name arguments]}]
  (WireToolCall. id "function" name (or arguments "{}")))

(defn- media->map [^WireMedia m]
  (when m {:mime-type (.mimeType m) :name (.name m) :data (.data m) :url (.url m)}))

(defn- map->media ^WireMedia [{:keys [mime-type data url] :as m}]
  (when m (WireMedia. mime-type (:name m) data url)))

(declare part->map map->part)

(defn- result->map [^WireToolResponse r]
  (when r {:id (.id r) :name (.name r) :text (.responseData r) :error (.isError r)
           :content (mapv part->map (.content r))}))

(defn- map->result ^WireToolResponse [{:keys [id name text error content] :as r}]
  (when r
    (WireToolResponse. id name (or text "") (boolean error)
                       (if (seq content)
                         (mapv map->part content)
                         [(WirePart. WirePart/TEXT (or text "") "" nil nil nil nil {} "" "")]))))

(defn part->map
  "A WirePart as a map; nil fields are left out."
  [^WirePart p]
  (into {}
        (remove (comp nil? val))
        {:kind (.kind p) :text (.text p) :summary (not-empty (.summary p))
         :tool-call (some-> (.toolCall p) call->map) :tool-result (result->map (.toolResult p))
         :media (media->map (.media p)) :payload (payload->map (.payload p))
         :attributes (not-empty (into {} (.attributes p)))
         :origin (not-empty (.origin p)) :origin-kind (not-empty (.originKind p))}))

(defn map->part
  "A part map as a WirePart."
  ^WirePart [{:keys [kind text summary tool-call tool-result media payload attributes origin origin-kind]}]
  (WirePart. (or kind WirePart/TEXT) (or text "") (or summary "") (some-> tool-call map->call)
             (map->result tool-result) (map->media media) (map->payload payload)
             (into {} (map (fn [[k v]] [(name k) (str v)])) attributes) (or origin "") (or origin-kind "")))

(defn ->wire
  "A message (a string is a user line, a map as described in the namespace)
  as a WireMessage."
  ^WireMessage [message]
  (cond
    (instance? WireMessage message) message
    (string? message) (WireMessage. "user" message [] [] [] {})
    (map? message)
    (let [role (kw->role (or (:role message) :user))]
      (if (= role "tool")
        (WireMessage. "tool" nil [] [(map->result message)] [] {})
        (WireMessage. role (:text message) (mapv map->call (:tool-calls message)) []
                      (mapv map->media (:media message)) {}
                      (mapv map->part (or (:parts message) (:reasoning message))))))
    :else (throw (ex-info "not a message" {:message message}))))

(defn wire->map
  "A WireMessage as a message map."
  [^WireMessage m]
  (let [parts (mapv part->map (.parts m))
        role (keyword (.role m))]
    (if (= role :tool)
      (merge {:role :tool} (result->map (first (.toolResponses m))))
      (cond-> {:role role :text (or (.text m) "")}
        (seq (.toolCalls m)) (assoc :tool-calls (mapv call->map (.toolCalls m)))
        (seq (.media m)) (assoc :media (mapv media->map (.media m)))
        (seq parts) (assoc :parts parts
                           :reasoning (filterv #(= WirePart/REASONING (:kind %)) parts))))))

(defn- usage->map [^WireUsage u]
  (when u {:prompt (.promptTokens u) :completion (.completionTokens u) :total (.totalTokens u)}))

(defn- reply [^ModelResponse response]
  (let [^WireGeneration generation (first (filter #(some? (.output ^WireGeneration %)) (.generations response)))]
    (merge (if generation
             (wire->map (.output generation))
             {:role :assistant :text ""})
           {:finish-reason (some-> generation .finishReason)
            :model (.model response)
            :served-by (.servedBy response)
            :usage (usage->map (.usage response))})))

(defn thinking
  "A reply's reasoning text, the parts joined by blank lines; empty when the
  model did not reason."
  [reply]
  (->> (:reasoning reply) (keep :text) (remove empty?) (str/join "\n\n")))

;; ------------------------------------------------------------------ the call

(defn service
  "The model service of a started system (or over a Space, with :authorizer
  and :requester given). Options: :space (default \"model-requests\"), :model
  (the default model), :timeout (default \"60s\")."
  ([system] (service system {}))
  ([system {:keys [space model timeout authorizer requester]}]
   (let [space-obj (if (instance? Space system) system (fleet/space system (or space default-space)))]
     {:space space-obj
      :authorizer (or authorizer (:authorizer system)
                      (throw (ex-info "the model service needs an :authorizer" {})))
      :requester (or requester
                     (when-not (instance? Space system) (.value (fleet/peer-id system)))
                     (throw (ex-info "the model service needs a :requester" {})))
      :model (or model "")
      :timeout (core/duration (or timeout "60s"))})))

(defn- trusted? [{:keys [^Authorizer authorizer]} ^AgentId issuer model]
  (and issuer (.permits authorizer issuer Authorizer$Operation/MODEL_SERVE (or model ""))))

(defn- answers ^Template [request-id]
  (.where (Template/of ModelResponse) "requestId" (Matchers/eq request-id)))

(defn- retire! [^Space space ^Template template]
  (try
    (let [^Optional taken (.take space template (Lease/of (Duration/ofSeconds 30)) Duration/ZERO)]
      (when (.isPresent taken) (.complete space ^TakenEntry (.get taken))))
    (catch RuntimeException _ nil)))

(defn- await-answer [{:keys [^Space space] :as svc} ^CompletableFuture answer ^Template template model ^Instant deadline]
  (loop []
    (when (.isBefore (Instant/now) deadline)
      (let [found (try
                    (.get answer 200 TimeUnit/MILLISECONDS)
                    (catch TimeoutException _
                      (some (fn [^Space$Issued issued]
                              (when (trusted? svc (.issuer issued) model) (.entry issued)))
                            (.readAllIssued space template 16))))]
        (or found (recur))))))

(defn chat
  "Calls a model with messages; answers the reply map. Options: :model,
  :tools [{:name :description :schema}], :max-tokens, :temperature."
  ([svc messages] (chat svc messages {}))
  ([{:keys [^Space space ^Duration timeout requester] :as svc} messages
    {:keys [tools max-tokens temperature] :as opts}]
   (let [model (or (:model opts) (:model svc) "")
         request (ModelRequest. (str (UUID/randomUUID)) model (mapv ->wire messages)
                                (WireOptions. model (some-> temperature double) (some-> max-tokens int)
                                              nil nil nil nil nil)
                                (mapv (fn [{:keys [name description schema]}]
                                        (WireToolDefinition. name (or description "") (or schema "{\"type\":\"object\"}")))
                                      tools)
                                false requester)
         template (answers (.requestId request))
         answer (CompletableFuture.)
         ^Subscription subscription
         (.notify space template
                  (reify SpaceListener
                    (onEvent [_ event]
                      (let [^SpaceEvent event event]
                        (when (and (= SpaceEvent$Kind/WRITTEN (.kind event)) (trusted? svc (.issuer event) model))
                          (.complete answer (.entry event))))))
                  (Lease/of (.plusMinutes timeout 1)))]
     (try
       (.write space request (Lease/of (.plusSeconds timeout 30)))
       (let [^ModelResponse response (await-answer svc answer template model (.plus (Instant/now) timeout))]
         (when-not response
           (throw (ex-info (str "no trusted model server answered request " (.requestId request) " (model '" model
                                "') within " timeout "; a model server serves only the models it names")
                           {:request-id (.requestId request) :model model})))
         (retire! space template)
         (when-let [error (.error response)]
           (throw (ex-info (str "model server " (.servedBy response) " failed: " error)
                           {:served-by (.servedBy response) :error error})))
         (reply response))
       (finally (.close subscription))))))

;; ----------------------------------------------------------------- streaming

(defn- chunk-step
  "Folds one chunk into the stream state, as the Java clients' assembler does:
  in seq order within an attempt, starting over on a higher attempt, done at
  the chunk marked last. Answers [state events], events to hand the caller."
  [{:keys [attempt next-seq pending done] :as st} ^ModelChunk chunk]
  (cond
    (or done (< (.attempt chunk) attempt)) [st []]
    (> (.attempt chunk) attempt)
    (let [restart (when (and (pos? attempt) (pos? next-seq)) [[:restart attempt (.attempt chunk)]])
          [st' events] (chunk-step (assoc st :attempt (.attempt chunk) :next-seq 0 :pending (sorted-map)
                                          :text "" :thinking "" :calls [] :whole [])
                                   chunk)]
      [st' (into (vec restart) events)])
    (< (.seq chunk) next-seq) [st []]
    :else
    (loop [st (update st :pending #(if (contains? % (.seq chunk)) % (assoc % (.seq chunk) chunk)))
           events []]
      (if-let [^ModelChunk nxt (and (not (:done st)) (get (:pending st) (:next-seq st)))]
        (let [st (-> st (update :pending dissoc (:next-seq st)) (update :next-seq inc) (assoc :served-by (.servedBy nxt)))
              [st events]
              (reduce (fn [[st events] ^WireGeneration delta]
                        (let [st (if (.finishReason delta) (assoc st :finish (.finishReason delta)) st)
                              ^WireMessage out (.output delta)]
                          (if-not out
                            [st events]
                            (let [t (.text out)
                                  [st events] (if (seq t) [(update st :text str t) (conj events [:text t])] [st events])
                                  st (update st :calls into (map call->map (.toolCalls out)))]
                              (reduce (fn [[st events] ^WirePart part]
                                        (cond
                                          (not= WirePart/REASONING (.kind part)) [st events]
                                          (= "true" (get (.attributes part) "partial"))
                                          (if (seq (.text part))
                                            [(update st :thinking str (.text part)) (conj events [:thinking (.text part)])]
                                            [st events])
                                          :else [(update st :whole conj (part->map part)) events]))
                                      [st events] (.parts out))))))
                      [st events] (.deltas nxt))
              st (if (.last nxt) (assoc st :done true :usage (usage->map (.usage nxt)) :error (.error nxt)) st)]
          (recur st events))
        [st events]))))

(defn- stream-reply [{:keys [text thinking calls whole finish usage served-by]} model]
  (let [reasoning (cond
                    (and (empty? whole) (seq thinking)) [{:kind WirePart/REASONING :text thinking}]
                    :else (mapv #(if (and (empty? (:text %)) (seq thinking)) (assoc % :text thinking) %) whole))]
    (cond-> {:role :assistant :text text :finish-reason (or finish "STOP") :model model :served-by served-by :usage usage}
      (seq calls) (assoc :tool-calls calls)
      (seq reasoning) (assoc :reasoning reasoning :parts reasoning))))

(defn stream
  "A streamed call: text and thinking deltas go to :on-text and :on-thinking as
  the server writes them; when the server that streamed dies and another takes
  the request, the stream starts over and :on-restart hears (from, to). Answers
  the whole reply map. At the timeout it writes a ModelCancel and throws.

      (models/stream svc [\"Tell me about Basel\"] {:on-text print})"
  ([svc messages] (stream svc messages {}))
  ([{:keys [^Space space ^Duration timeout requester] :as svc} messages
    {:keys [on-text on-thinking on-restart max-tokens temperature tools] :as opts}]
   (let [model (or (:model opts) (:model svc) "")
         request (ModelRequest. (str (UUID/randomUUID)) model (mapv ->wire messages)
                                (WireOptions. model (some-> temperature double) (some-> max-tokens int) nil nil nil nil nil)
                                (mapv (fn [{:keys [name description schema]}]
                                        (WireToolDefinition. name (or description "") (or schema "{\"type\":\"object\"}")))
                                      tools)
                                true requester)
         id (.requestId request)
         state (atom {:attempt 0 :next-seq 0 :pending (sorted-map) :text "" :thinking "" :calls [] :whole []})
         lock (Object.)
         accept! (fn [chunk]
                   (let [events (locking lock
                                  (let [[st events] (chunk-step @state chunk)]
                                    (reset! state st)
                                    events))]
                     (doseq [[kind a b] events]
                       (case kind
                         :text (when on-text (on-text a))
                         :thinking (when on-thinking (on-thinking a))
                         :restart (when on-restart (on-restart a b))))))
         template (.where (Template/of ModelChunk) "requestId" (Matchers/eq id))
         ^Subscription subscription
         (.notify space template
                  (reify SpaceListener
                    (onEvent [_ event]
                      (let [^SpaceEvent event event]
                        (when (and (= SpaceEvent$Kind/WRITTEN (.kind event)) (trusted? svc (.issuer event) model))
                          (accept! (.entry event))))))
                  (Lease/of (.plusMinutes timeout 1)))]
     (try
       (.write space request (Lease/of (.plusSeconds timeout 30)))
       (let [deadline (.plus (Instant/now) timeout)]
         (loop []
           (when (and (not (:done @state)) (.isBefore (Instant/now) deadline))
             (Thread/sleep 100)
             ;; the notification may have raced the subscription: read what is there
             (doseq [^Space$Issued issued (.readAllIssued space template 1000)]
               (when (trusted? svc (.issuer issued) model) (accept! (.entry issued))))
             (recur))))
       (when-not (:done @state)
         (.write space (ModelCancel. id requester) (Lease/of (Duration/ofMinutes 1)))
         (throw (ex-info (str "model stream " id " (model '" model "') did not finish within " timeout)
                         {:request-id id :model model})))
       (when-let [error (:error @state)]
         (throw (ex-info (str "model stream " id " failed: " error) {:request-id id :error error})))
       (retire! space (answers id))
       (stream-reply @state model)
       (finally (.close subscription))))))
