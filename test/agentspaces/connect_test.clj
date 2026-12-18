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

(ns agentspaces.connect-test
  "agentspaces.connect over two peers (srad/a2ui-remix.md §6.3.6 L5): a Clojure peer serves a
  typed asset that conforms to two schemas, one a Malli schema card (canonical EDN digest) and
  one a JSON Schema card; another reads its data card, queries typed items as EDN maps, chooses a
  schema through `accepts`, is refused an unlisted one with `unknown-schema`, resolves and
  verifies the Malli card by query, reads the Malli back as EDN data, and checks results, with the
  `not-declared` and `unresolved` rules. No sleeps: the card is awaited on the discovery cache's
  change signal and every query waits on the space."
  (:require [clojure.test :refer [deftest is testing]]
            [agentspaces.connect :as connect]
            [agentspaces.fleet :as fleet])
  (:import (ai.badmonkey.agentspaces.connect DataQueryEntries$DataResult DataQueryEntries$Item
                                             DataQueryEntries$SchemaRef Edn)))

(defn- free-port [] (ai.badmonkey.agentspaces.test.Ports/free))

(defn- config [port seed-port]
  {:bind (str "127.0.0.1:" port)
   :tick "200ms"
   :group {:name "clj-connect"
           :founding "clj-connect-v1"
           :advertise true
           :seeds (if seed-port [(str "127.0.0.1:" seed-port)] [])
           :membership-tuning {:probe "2s" :indirect 2}
           :spaces [{:name "data" :settle "150ms"}]}})

(def order-malli
  [:map {:closed true}
   [:id :string]
   [:qty [:int {:min 0}]]
   [:status [:enum "open" "shipped"]]
   [:placed [:string {:json-schema/format "date"}]]
   [:note {:optional true} :string]])

(def order-v2-json
  {"$id" "urn:example:OrderV2" "type" "object" "required" ["id" "quantity"]
   "properties" {"id" {"type" "string"} "quantity" {"type" "integer"}}})

(def rows
  [{:id "1" :qty 2 :status :open :placed "2026-12-01" :region "eu"}
   {:id "2" :qty 5 :status :shipped :placed "2026-12-03" :region "us"}
   {:id "3" :qty 1 :status :open :placed "2026-12-04" :region "eu"}])

(defn- items-in [params schema-ref]
  (let [matched (filter #(= (get params :region (:region %)) (:region %)) rows)]
    (case (:iri schema-ref)
      "urn:example:Order" (for [r matched] {:key (:id r) :rev "r1" :value (dissoc r :region)})
      "urn:example:OrderV2" (for [r matched] {:key (:id r) :value {:id (:id r) :quantity (:qty r)}})
      nil)))

(deftest an-edn-document-too-deep-or-too-long-is-refused-cleanly
  (testing "srad/a2ui-remix.md §10.37 (S5): read-edn and canonical-edn read with Java's bounds, 64 levels and 1 MiB"
    (is (= 64 Edn/MAX_DEPTH))
    (is (= 1048576 Edn/MAX_BYTES))
    (let [deep (str (apply str (repeat 10000 "[")) (apply str (repeat 10000 "]")))]
      (is (thrown-with-msg? IllegalArgumentException #"^EDN: nesting deeper than 64 levels" (connect/read-edn deep)))
      (is (thrown-with-msg? IllegalArgumentException #"^EDN: nesting deeper than 64 levels" (connect/canonical-edn deep))))
    (is (= [[[1]]] (connect/read-edn "[[[1]]]")))
    (is (thrown-with-msg? IllegalArgumentException #"^EDN: the document is longer than 1048576 bytes"
                          (connect/read-edn (str "\"" (apply str (repeat Edn/MAX_BYTES "a")) "\""))))))

(deftest the-malli-digest-is-taken-over-canonical-edn
  (testing "canonical EDN sorts map entries by their UTF-8 text and drops commas, as Java's Edn does"
    (is (= "{:a 1 :b [1 2.0 3M]}" (connect/canonical-edn "{:b [1, 2.0, 3.00M], :a 1}")))
    (is (= (connect/canonical-edn order-malli) (Edn/canonical (Edn/read (connect/canonical-edn order-malli))))))
  (testing "the digest is over the canonical bytes: layout and map order never move it"
    (is (= (connect/digest order-malli)
           (connect/digest "[:map {:closed true}\n  [:id :string] [:qty [:int {:min 0}]]\n  [:status [:enum \"open\" \"shipped\"]]\n  [:placed [:string {:json-schema/format \"date\"}]]\n  [:note {:optional true} :string]]")))
    (is (re-matches #"sha256:[0-9a-f]{64}" (connect/digest order-malli))))
  (testing "a namespaced keyword in a property map is written plainly, so the Java reader reads it"
    (is (re-find #":json-schema/format" (connect/canonical-edn order-malli))))
  (testing "a served Malli schema maps to JSON Schema, or is refused by path"
    (let [s (connect/schema {:name "Order" :iri "urn:example:Order" :version "1" :malli order-malli :identity [:id]})]
      (is (= {:iri "urn:example:Order" :version "1" :digest (connect/digest order-malli)} (connect/schema-ref s))))
    (is (thrown-with-msg? IllegalArgumentException #"Malli: #/properties/x"
                          (connect/schema {:name "Bad" :iri "urn:example:Bad" :version "1"
                                           :malli [:map [:x [:or :int :string]]]})))))

(deftest values-go-in-and-out-as-edn
  (is (= {"id" "1" "status" "open" "tags" ["a" "b"] "n" 3 "ns/k" "v"}
         (into {} (connect/->java {:id "1" :status :open :tags [:a "b"] :n 3 :ns/k :v}))))
  (is (= {:id "1" "two words" 2 :nested {:ok true} :list [1 2]}
         (connect/->clj (doto (java.util.LinkedHashMap.)
                          (.put "id" "1") (.put "two words" 2)
                          (.put "nested" (java.util.Map/of "ok" true)) (.put "list" (java.util.List/of 1 2))))))
  (is (thrown? clojure.lang.ExceptionInfo (connect/->java {:ratio 1/3}))))

(deftest a-clojure-reader-queries-typed-items-chooses-a-schema-and-verifies-the-malli-card
  (let [port (free-port)
        server (fleet/start (config port nil))
        reader (fleet/start (config (free-port) port))
        malli-ref (connect/schema-ref (connect/schema {:name "Order" :iri "urn:example:Order" :version "1"
                                                       :malli order-malli}))
        served (connect/serve! server
                               {:name "orders-clj"
                                :schemas [{:name "Order" :iri "urn:example:Order" :version "1" :malli order-malli
                                           :identity [:id] :description "An order"}
                                          {:name "OrderV2" :iri "urn:example:OrderV2" :version "2"
                                           :json-schema order-v2-json :identity [:id]}]
                                :assets [{:asset "orders" :description "Orders, typed"
                                          :conforms-to [malli-ref "urn:example:OrderV2@2"]
                                          :items items-in}
                                         ;; a data card pinned to a digest no schema card publishes: its answers
                                         ;; name that forged digest (srad/a2ui-remix.md §6.8, Phase C decision 2)
                                         {:asset "orders-forged" :description "Orders, forged digest"
                                          :conforms-to [{:iri "urn:example:Order" :version "1"
                                                         :digest (str "sha256:" (apply str (repeat 64 "0")))}]
                                          :items items-in}]})]
    (try
      (let [card (connect/await-card reader "orders" "60s")]
        (is (some? card) "the data card reached the reader")
        (testing "the data card names both schemas, the Malli one pinned to its canonical EDN digest"
          (is (= [malli-ref {:iri "urn:example:OrderV2" :version "2" :digest ""}] (connect/conforms-to card)))
          (is (connect/conforms-to? card "urn:example:OrderV2@2"))
          (is (:typed (connect/data-card card))))
        (let [client (connect/client reader {:requester "analyst"})
              result (connect/query client card {:region "eu"})]
          (testing "typed items in the first schema, as EDN maps whose values keep their types"
            (is (= malli-ref (:schema result)))
            (is (= ["1" "3"] (mapv :key (:items result))))
            (is (= [{:id "1" :qty 2 :status "open" :placed "2026-12-01"}
                    {:id "3" :qty 1 :status "open" :placed "2026-12-04"}]
                   (connect/values result)))
            (is (= "orders-clj" (:served-by result))))
          (testing "accepts names the second schema: the provider answers in it"
            (let [v2 (connect/query client card {:region "eu"} {:schema "urn:example:OrderV2@2"})]
              (is (= "urn:example:OrderV2" (get-in v2 [:schema :iri])))
              (is (= [{:id "1" :quantity 2} {:id "3" :quantity 1}] (connect/values v2)))))
          (testing "a schema the data card does not list is refused before the provider runs"
            (let [refused (connect/query client card {:region "eu"} {:schema "urn:example:Invoice@1"})]
              (is (= "unknown-schema" (:error-code refused)))
              (is (empty? (:items refused)))))
          (let [schemas (connect/resolver reader client)]
            (testing "the Malli schema card resolves by query to its issuer and its digest holds"
              (let [resolved (connect/resolve-schema schemas (:schema result))]
                (is (some? resolved) (pr-str (connect/findings schemas)))
                (is (= connect/malli-form (:form resolved)))
                (is (= (fleet/peer-id server) (:issuer resolved)))
                (is (:checks resolved))
                (is (= ["id" "qty" "status" "placed"] (get-in resolved [:schema "required"])))
                (testing "verify reads that schema card's canonical document again and checks its digest"
                  (let [verified (connect/verify schemas (:card resolved))]
                    (is (some? verified) (pr-str (connect/findings schemas)))
                    (is (:checks verified))
                    (is (= (:form resolved) (:form verified)))
                    (is (= (:ref resolved) (:ref verified)))
                    (is (= (:issuer resolved) (:issuer verified)))))
                (testing "the Malli comes back as EDN data, the schema the server published"
                  (is (= order-malli (connect/malli schemas resolved))))
                (testing "the issuer serves the JSON Schema the Malli maps to; JSON-LD needs a $id, so none"
                  (is (re-find #"\"required\":\[\"id\"" (connect/rendering schemas resolved "application/schema+json")))
                  (is (nil? (connect/rendering schemas resolved "application/ld+json"))))))
            (testing "the JSON Schema card of the second schema resolves, with its JSON-LD and Malli renderings"
              (let [v2 (connect/resolve-schema schemas "urn:example:OrderV2@2")]
                (is (= connect/json-schema-form (:form v2)))
                (is (re-find #"owl:Class" (connect/rendering schemas v2 "application/ld+json")))
                (is (= [:map [:id :string] [:quantity :int]] (connect/malli schemas v2)))))
            (testing "the result checks clean against its data card"
              (is (= [] (connect/check schemas result card))))
            (testing "an item that fails the Malli schema is a :schema finding naming its key"
              (let [^DataQueryEntries$DataResult r (:result result)
                    bad (DataQueryEntries$DataResult. (.queryHash r) (.asset r) [] nil (.servedBy r) (.schema r)
                                                      [(DataQueryEntries$Item/of "9" {"id" "9" "qty" -1 "status" "lost"
                                                                                      "placed" "2026-12-01"})]
                                                      nil nil "")]
                (is (= [[:schema "9"]] (mapv (juxt :kind :key) (connect/check schemas {:result bad} card))))))
            (testing "a result naming a schema its data card does not list is not-declared"
              (let [^DataQueryEntries$DataResult r (:result result)
                    other (DataQueryEntries$DataResult. (.queryHash r) (.asset r) [] nil (.servedBy r)
                                                        (DataQueryEntries$SchemaRef. "urn:example:Invoice" "1" "sha256:00")
                                                        [] nil nil "")]
                (is (= [:not-declared] (mapv :kind (connect/check schemas {:result other} card))))))
            (testing "an aggregate's items are not checked as records"
              (let [^DataQueryEntries$DataResult r (:result result)
                    grouped (DataQueryEntries$DataResult. (.queryHash r) (.asset r) [] nil (.servedBy r) (.schema r)
                                                          [(DataQueryEntries$Item/of "open" {"status" "open" "count" 2})]
                                                          nil nil "")]
                (is (= [] (connect/check schemas {:result grouped} card {:params {:groupBy "status"}})))))
            (testing "the issuer checked is the result's writer, never the card's own issuer"
              (is (= (str (fleet/peer-id server)) (str (:writer result))))
              (is (= [] (connect/check schemas result card)))
              (is (= [:issuer] (mapv :kind (connect/check schemas (assoc result :writer (fleet/peer-id reader)) card)))))
            (testing "a forged digest is refused by default, and the opt-outs let it through"
              (let [forged-card (connect/await-card reader "orders-forged" "60s")
                    refused (connect/query client forged-card {:region "eu"})]
                (is (= "untrusted-result" (:error-code refused)) (pr-str (dissoc refused :result)))
                (is (empty? (:items refused)))
                (is (= [:digest] (mapv :kind (:findings refused))))
                (is (= ["1" "3"] (mapv :key (:items (connect/query client forged-card {:region "eu"} {:check false})))))
                (let [unchecked (connect/client reader {:requester "analyst-2" :check-schemas false})]
                  (is (= ["1" "3"] (mapv :key (:items (connect/query unchecked forged-card {:region "eu"}))))))))
            (testing "the default check leaves a clean result whole, with no findings"
              (is (= [] (:findings result))))
            (testing "a schema no card publishes is unresolved, with a finding"
              (is (nil? (connect/resolve-schema schemas "urn:example:Nobody@1")))
              (is (= :unresolved (:kind (last (connect/findings schemas)))))))))
      (finally
        (connect/stop! served)
        (fleet/stop! reader)
        (fleet/stop! server)))))
