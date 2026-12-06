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

(ns agentspaces.sessions
  "The fleet's session log from Clojure: the SessionRecord, SessionEventRecord
  and SessionLock records Spring AI's SpaceSessionRepository and LangChain4j's
  SpaceSessionStore keep, under the same lock, so a conversation moves between
  a Clojure peer and a Spring or LangChain4j worker. Messages are the maps of
  agentspaces.models.

      (def log (sessions/log system {:agent \"clj\"}))
      (sessions/append! log \"trip-42\" [\"Which way to Basel?\"])
      (sessions/chat! log \"trip-42\" models [\"And after that?\"])  ; history + turn to the model, both appended
      (sessions/messages log \"trip-42\")                              ; the active view, as maps"
  (:require [agentspaces.core :as core]
            [agentspaces.fleet :as fleet]
            [agentspaces.models :as models]
            [clojure.string :as str])
  (:import (ai.badmonkey.agentspaces.api.space Space TakenEntry Template Matchers Lease)
           (ai.badmonkey.agentspaces.springai.model.wire SessionEventRecord SessionLock SessionRecord WireMessage)
           (java.time Duration Instant)
           (java.util Optional UUID)))

(def default-space
  "The session log's space unless told otherwise, as in the Spring and
  LangChain4j memory."
  "conversations")

(def ^:private read-limit 100000)
(def ^:private grace (Duration/ofMinutes 1))
(def ^:private lock-wait (Duration/ofSeconds 10))

(defn log
  "The session log of a started system, or over a Space. Options: :space
  (default \"conversations\"), :ttl (a new session's time to live, default
  \"24h\"), :agent (the name a new session is labelled with)."
  ([system] (log system {}))
  ([system {:keys [space ttl agent]}]
   {:space (if (instance? Space system) system (fleet/space system (or space default-space)))
    :ttl (core/duration (or ttl "24h"))
    :agent agent}))

(defn- by-session ^Template [^Class type id]
  (.where (Template/of type) "sessionId" (Matchers/eq id)))

(defn- record ^SessionRecord [{:keys [^Space space]} id]
  (->> (.readAll space (by-session SessionRecord id) read-limit)
       (sort-by #(.createdAt ^SessionRecord %))
       first))

(defn- quoted [^String text]
  (str "\"" (-> text (.replace "\\" "\\\\") (.replace "\"" "\\\"")) "\""))

(defn- create! [{:keys [^Space space ^Duration ttl agent]} id]
  (let [now (Instant/now)
        lease (Lease/of (.plus ttl grace))]
    (.write space (SessionRecord. id now (.plus now ttl) (if agent {"agentName" (quoted agent)} {})) lease)
    (.write space (SessionLock. id 0 0) lease)))

(defn- lease ^Lease [{:keys [^Duration ttl] :as log} id]
  (if-let [expires (some-> (record log id) .expiresAt)]
    (let [left (Duration/between (Instant/now) expires)]
      (Lease/of (.plus (if (.isNegative left) Duration/ZERO left) grace)))
    (Lease/of ttl)))

(defn- message-type [role]
  (case role "assistant" "ASSISTANT" "system" "SYSTEM" "tool" "TOOL" "USER"))

(defn- take-lock ^TakenEntry [{:keys [^Space space]} id]
  (let [^Optional taken (.take space (by-session SessionLock id) (Lease/of (Duration/ofSeconds 30)) lock-wait)]
    (if (.isPresent taken)
      (.get taken)
      (throw (ex-info (str "session " id " is busy: its lock was not free within " lock-wait) {:session id})))))

(defn append!
  "Appends messages in order under the session's lock, creating the session on
  its first append. Answers the log."
  [{:keys [^Space space] :as log} id messages]
  (let [fresh (mapv models/->wire messages)]
    (when (seq fresh)
      (when-not (record log id) (create! log id))
      (let [lock (take-lock log id)
            ^SessionLock head (.entry lock)
            lease (lease log id)
            version (inc (.version head))
            seq-after (atom (.seq head))]
        (try
          (doseq [^WireMessage m fresh]
            (.write space (SessionEventRecord. (str (UUID/randomUUID)) id (swap! seq-after inc) version (Instant/now)
                                               "MESSAGE" (message-type (.role m)) (.text m) m {} {} false)
                    lease))
          (finally
            (.complete space lock (SessionLock. id @seq-after (if (= @seq-after (.seq head)) (.version head) version))
                       lease)))))
    log))

(defn events
  "Every event of a session, in log order."
  [{:keys [^Space space]} id]
  (vec (sort-by #(.seq ^SessionEventRecord %) (.readAll space (by-session SessionEventRecord id) read-limit))))

(defn- ids [s]
  (if (and s (not (str/blank? s)))
    (mapv second (re-seq #"\"((?:[^\"\\\\]|\\\\.)*)\"" s))
    []))

(defn active-view
  "After the newest compaction boundary, with the events it keeps; messages
  only. As the Java stores read it."
  [log-events]
  (let [v (vec log-events)
        boundary (last (keep-indexed (fn [i ^SessionEventRecord e] (when (= "COMPACTION" (.type e)) i)) v))
        view (if (nil? boundary)
               v
               (let [by-id (reduce (fn [m ^SessionEventRecord e] (if (contains? m (.eventId e)) m (assoc m (.eventId e) e)))
                                   {} v)
                     payload (.payload ^SessionEventRecord (v boundary))
                     kept (->> ["pinnedEventIds" "summaryEventIds" "preservedEventIds"]
                               (mapcat #(ids (get payload %)))
                               (keep by-id))
                     after (subvec v (inc boundary))]
                 (->> (concat kept after)
                      (reduce (fn [[seen out] ^SessionEventRecord e]
                                (if (seen (.eventId e)) [seen out] [(conj seen (.eventId e)) (conj out e)]))
                              [#{} []])
                      second)))]
    (filterv (fn [^SessionEventRecord e] (and (= "MESSAGE" (.type e)) (some? (.message e)))) view)))

(defn messages
  "The session's active view as message maps."
  [log id]
  (mapv #(models/wire->map (.message ^SessionEventRecord %)) (active-view (events log id))))

(defn exists?
  "Whether the session has been written."
  [log id]
  (some? (record log id)))

(defn delete!
  "Removes the session and its log."
  [{:keys [^Space space] :as log} id]
  (when (record log id)
    (let [^Optional lock (.take space (by-session SessionLock id) (Lease/of (Duration/ofSeconds 30)) lock-wait)
          retire! (fn [^Template t]
                    (loop []
                      (let [^Optional taken (.take space t (Lease/of (Duration/ofSeconds 30)) Duration/ZERO)]
                        (when (.isPresent taken)
                          (.complete space ^TakenEntry (.get taken))
                          (recur)))))]
      (retire! (by-session SessionEventRecord id))
      (retire! (by-session SessionRecord id))
      (when (.isPresent lock) (.complete space ^TakenEntry (.get lock)))))
  nil)

(defn chat!
  "Sends the session's messages, then `added`, to the model service; appends
  `added` and the reply as one turn. Answers the reply."
  ([log id svc added] (chat! log id svc added {}))
  ([log id svc added opts]
   (let [reply (models/chat svc (concat (messages log id) added) opts)]
     (append! log id (concat added [reply]))
     reply)))
