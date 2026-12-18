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

(ns agentspaces.connect
  "The connect capability from Clojure, EDN in and out (SPEC §6.1a, srad/a2ui-remix.md
  §6.3.5 and §6.3.6 L5): data cards and their typed items, schema cards resolved and
  verified, Malli schemas as EDN data. It wraps agentspaces-connect-core through
  interop: `DataCard`, `SchemaCard`, `SchemaCards`, `DataQueryClient`,
  `ConnectorRuntime` and `Edn`, so every rule (the query hash, the digest, the
  `unresolved` and `not-declared` findings, `accepts` naming a schema) is Java's.

  Reading, on a peer started with `{:group {:advertise true :spaces [{:name \"data\"}]}}`:

      (let [card (connect/await-card system \"orders\" \"30s\")
            client (connect/client system {:trusted [(:issuer (connect/data-card card))]})
            result (connect/query client card {\"region\" \"eu\"})
            schemas (connect/resolver system client)]
        (connect/conforms-to card)          ; => [{:iri .. :version .. :digest ..}]
        (connect/values result)             ; => [{:id \"1\" :qty 2 ...}]
        (connect/check schemas result card) ; => [] or findings
        (connect/malli schemas (connect/resolve-schema schemas (:schema result))))

  Serving, a typed asset and its Malli schema card (the canonical form is Malli, its
  digest taken over canonical EDN):

      (connect/serve! system
        {:name \"orders\"
         :schemas [{:name \"Order\" :iri \"urn:example:Order\" :version \"1\"
                    :malli [:map [:id :string] [:qty :int]] :identity [\"id\"]}]
         :assets [{:asset \"orders\" :conforms-to [\"urn:example:Order@1\"]
                   :items (fn [params schema] [{:key \"1\" :value {:id \"1\" :qty 2}}])}]})"
  (:refer-clojure :exclude [resolve])
  (:require [agentspaces.core :as core]
            [clojure.edn :as edn]
            [clojure.string :as str])
  (:import (ai.badmonkey.agentspaces.api.ad AssetCard)
           (ai.badmonkey.agentspaces.common.id GroupId PeerId)
           (ai.badmonkey.agentspaces.connect AssetProvider AssetProvider$ItemsResult AssetProvider$QueryResult
                                             ConnectorRuntime DataCard DataQueryClient DataQueryClient$Fetched
                                             DataQueryEntries DataQueryEntries$DataResult DataQueryEntries$Item
                                             DataQueryEntries$Page DataQueryEntries$SchemaRef Edn SchemaCard
                                             SchemaCards SchemaCards$Cards SchemaCards$Finding SchemaCards$Querier
                                             SchemaCards$Resolved SchemaCards$Schema SchemaCards$Server
                                             SchemaCards$Source SchemaForms TypedValues)
           (ai.badmonkey.agentspaces.discovery DiscoveryService)
           (ai.badmonkey.agentspaces.identity PeerIdentity)
           (ai.badmonkey.agentspaces.peering.node GroupRuntime)
           (ai.badmonkey.agentspaces.api.space Space)
           (java.math BigDecimal BigInteger)
           (java.time Clock Duration Instant)
           (java.util Date LinkedHashMap List Map Optional)))

(set! *warn-on-reflection* true)

(def malli-form
  "The Malli form's media type (D24): a rendering, and since release 2 a canonical form."
  SchemaCard/MALLI)

(def json-schema-form
  "JSON Schema 2020-12's media type: the canonical form of release 1, and the form every other
  form maps to for the per-item checks. A resolved map's `:form` is this or `malli-form` for the
  schemas `serve!` publishes."
  SchemaCard/CANONICAL)

;; ------------------------------------------------------------------ values

(def ^:private keyword-name #"[A-Za-z*+!_'?<>=\-][A-Za-z0-9*+!_'?<>=.\-]*(/[A-Za-z0-9*+!_'?<>=.\-]+)?")

(defn- ->key
  "A Java map key as Clojure reads JSON with keyword keys: a keyword when it reads back as one, else the string."
  [k keywordize?]
  (let [s (str k)]
    (if (and keywordize? (re-matches keyword-name s)) (keyword s) s)))

(defn ->clj
  "A Java value (maps, lists, text, numbers, booleans, nulls) as Clojure data: maps with
  keyword keys where the key reads as a keyword (`keywordize?`, true by default), lists as
  vectors, `BigInteger` as a bigint."
  ([v] (->clj v true))
  ([v keywordize?]
   (cond
     (instance? Map v) (persistent! (reduce (fn [m [k x]] (assoc! m (->key k keywordize?) (->clj x keywordize?)))
                                            (transient {}) (seq ^Map v)))
     (instance? List v) (mapv #(->clj % keywordize?) v)
     (instance? BigInteger v) (bigint v)
     (instance? Instant v) (Date/from ^Instant v)
     :else v)))

(defn- name-of [k]
  (if (keyword? k) (subs (str k) 1) (str k)))

(defn ->java
  "Clojure data as the Java values a typed item carries (SPEC §6.1a, `TypedValues`): keyword
  keys and keyword values as their names (a namespaced keyword as `ns/name`), maps in their
  order, sequences and sets as lists, a bigint as a `BigInteger`, a `bigdec` as decimal text.
  A ratio is refused, since no typed value carries it."
  [v]
  (cond
    (map? v) (let [out (LinkedHashMap.)]
               (doseq [[k x] v] (.put out (name-of k) (->java x)))
               out)
    (keyword? v) (name-of v)
    (symbol? v) (str v)
    (or (sequential? v) (set? v)) (java.util.ArrayList. ^java.util.Collection (mapv ->java v))
    (instance? clojure.lang.BigInt v) (.toBigInteger ^clojure.lang.BigInt v)
    (ratio? v) (throw (ex-info "a ratio has no typed value; use a bigdec or a double" {:value v}))
    (instance? BigDecimal v) (TypedValues/decimal ^BigDecimal v)
    :else v))

;; ------------------------------------------------------------------ references

(defn ref->map
  "A `SchemaRef` as {:iri :version :digest}."
  [^DataQueryEntries$SchemaRef r]
  (when r {:iri (.iri r) :version (.version r) :digest (.digest r)}))

(defn ->ref
  "A schema reference from {:iri :version :digest}, from `<iri>@<version>[#<digest>]`, or a `SchemaRef`."
  ^DataQueryEntries$SchemaRef [r]
  (cond
    (instance? DataQueryEntries$SchemaRef r) r
    (string? r) (or (first (DataCard/parse ^String r))
                    (throw (ex-info "not a schema reference" {:ref r})))
    (map? r) (DataQueryEntries$SchemaRef. (:iri r) (:version r) (:digest r))
    :else (throw (ex-info "not a schema reference" {:ref r}))))

;; ------------------------------------------------------------------ data cards

(defn data-card
  "The data card view of an AssetCard: {:asset :issuer (a PeerId) :conforms-to [refs] :typed
  bool :card}. A card that names no schema is a data card with none."
  [^AssetCard card]
  (let [view (DataCard/of card)]
    {:asset (.asset card) :issuer (.issuer card) :typed (.typed view)
     :conforms-to (mapv ref->map (.conformsTo view)) :card card}))

(defn conforms-to
  "The schemas a data card names in `access.conformsTo`, in order: [{:iri :version :digest}],
  the digest empty when the card does not pin it."
  [^AssetCard card]
  (mapv ref->map (.conformsTo (DataCard/of card))))

(defn conforms-to?
  "Whether a data card names a schema, by `<iri>@<version>` or a reference map."
  [^AssetCard card schema]
  (let [shape (if (string? schema) schema (str (:iri schema) "@" (:version schema)))]
    (.conformsTo (DataCard/of card) ^String shape)))

(defn- discovery ^DiscoveryService [system]
  (or (:discovery system)
      (throw (ex-info "no discovery: start the peer with {:group {:advertise true}}" {:keys (keys system)}))))

(defn cards
  "The AssetCards in this peer's discovery cache: all, those of one asset name, or those a predicate keeps."
  ([system] (cards system (constantly true)))
  ([system asset-or-pred]
   (let [pred (if (string? asset-or-pred) #(= asset-or-pred (.asset ^AssetCard %)) asset-or-pred)]
     (vec (.find (discovery system) AssetCard (reify java.util.function.Predicate (test [_ c] (boolean (pred c)))))))))

(defn await-card
  "The first AssetCard of an asset name (or a predicate) once the ads stream carries it, or nil
  after `timeout`. It waits on the discovery cache's change signal, never by polling."
  [system asset-or-pred timeout]
  (let [found (promise)
        check #(when-let [c (first (cards system asset-or-pred))] (deliver found c))
        ^java.lang.AutoCloseable handle (.onChange (discovery system) ^Runnable check)]
    (try
      (check)
      (deref found (.toMillis ^Duration (core/duration timeout)) nil)
      (finally (.close handle)))))

;; ------------------------------------------------------------------ querying

(defn- data-space ^Space [system space-name]
  (or (get-in system [:spaces space-name])
      (throw (ex-info "no data space: name it in the group's :spaces" {:name space-name :known (keys (:spaces system))}))))

(defn client
  "A data query client over the peer's data space (`:space`, \"data\" by default), as agent
  `:requester`. `:trusted` names the connector peers whose results count (PeerIds or their
  text); empty counts every admitted peer's. A query through a card counts its issuer's only.
  Typed results are checked by default (srad/a2ui-remix.md §6.8, Phase C decision 2) against the
  schema cards this peer's discovery finds; `:check-schemas false` returns them as they came."
  ([system] (client system {}))
  ([system {:keys [space requester trusted check-schemas] :or {space "data" requester "clj" check-schemas true}}]
   (doto (DataQueryClient. (data-space system space) ^String requester
                           ^java.util.Set (set (map #(if (instance? PeerId %) % (PeerId. (str %))) trusted)))
     (.schemaCards ^DiscoveryService (discovery system))
     (.checkSchemas (boolean check-schemas)))))

(defn- item->map [^DataQueryEntries$Item item]
  {:key (.key item) :rev (.rev item) :at (some-> (.at item) Date/from) :deleted (.deleted item)
   :value (->clj (.value item))})

(defn result->map
  "A `DataResult` as EDN data: {:asset :served-by :schema {:iri :version :digest} :items [{:key
  :rev :at :deleted :value}] :page {:after :more :total} :as-of :rows :error :error-code}, the
  values with keyword keys and their types kept."
  [^DataQueryEntries$DataResult r]
  (let [^DataQueryEntries$Page page (.page r)]
    (cond-> {:asset (.asset r) :served-by (.servedBy r) :schema (ref->map (.schema r))
             :items (mapv item->map (.items r)) :rows (mapv #(->clj % false) (.rows r))
             :error (.error r) :error-code (.errorCode r)}
      page (assoc :page {:after (.after page) :more (.more page) :total (.total page)})
      (.asOf r) (assoc :as-of (Date/from (.asOf r))))))

(declare finding->map)

(defn query
  "Queries a data card's asset with `params` (a map; keys and values as text). Typed items when
  the card lists `items` in `access.results`, text rows otherwise; from the card's issuer only.
  `:schema` names one of the card's `conformsTo` schemas (a reference map or `<iri>@<version>`):
  the query names it in `accepts` as `schema:<iri>@<version>` and the provider answers in it or
  refuses with `:error-code \"unknown-schema\"` (srad/a2ui-remix.md §6.3.6 L4). Answers the
  result as EDN data with `:from-cache`, `:writer` (the PeerId that wrote the result, as the space
  verified it) and the Java result under `:result`, or nil when no connector answered within
  `:timeout` (30 s by default).

  A typed result is checked by default (srad/a2ui-remix.md §6.8, Phase C decision 2) with
  `SchemaCards.check`: the writer against the card's issuer, the schema against its `conformsTo`,
  the digest against a verified schema card, and each item against the schema. A result that fails
  comes back with no items and `:error-code \"untrusted-result\"`; an item that fails its schema is
  left out. `:findings` says what was found. `:check false` (or the client's `:check-schemas
  false`) returns the result as it came."
  ([client card params] (query client card params {}))
  ([^DataQueryClient client ^AssetCard card params {:keys [schema timeout check] :or {timeout "30s"}}]
   (let [params (into {} (map (fn [[k v]] [(name-of k) (str v)])) params)
         wait (core/duration timeout)
         ^Optional fetched (cond
                             (and schema (some? check)) (.items client card ^Map params (->ref schema) ^Duration wait (boolean check))
                             schema (.items client card ^Map params (->ref schema) ^Duration wait)
                             (some? check) (.items client card ^Map params ^Duration wait (boolean check))
                             :else (.items client card ^Map params ^Duration wait))]
     (when (.isPresent fetched)
       (let [^DataQueryClient$Fetched f (.get fetched)]
         (assoc (result->map (.result f)) :from-cache (.fromCache f) :result (.result f)
                :writer (some-> (.writer f) (.peer))
                :findings (mapv finding->map (.findings f))))))))

(defn values
  "Each live item's value of a query result (tombstones left out), or each text row when the
  provider answered with text."
  [result]
  (if (:schema result)
    (into [] (comp (remove :deleted) (map :value)) (:items result))
    (:rows result)))

;; ------------------------------------------------------------------ schema cards

(defn- finding->map [^SchemaCards$Finding f]
  {:kind (keyword (.kind f)) :iri (.iri f) :version (.version f) :detail (.detail f)
   :digests (vec (.digests f)) :key (.key f)})

(defn resolver
  "A schema card resolver (`SchemaCards`): cards from this peer's discovery cache, then a scoped
  query of the group; a card served by query read through `client` (its issuer only, one answer
  per query hash for every reader); the canonical document checked against the card's digest per
  its form and cached by digest. `:trusted?` (a fn of a PeerId) says whose cards count, every
  admitted peer's by default; `:wait` bounds the group query and each document query (\"5s\")."
  ([system client] (resolver system client {}))
  ([system ^DataQueryClient client {:keys [trusted? wait] :or {wait "5s"}}]
   (let [w (core/duration wait)]
     (SchemaCards. (SchemaCards$Cards/of (discovery system) w) nil (SchemaCards$Querier/of client w)
                   nil (when trusted? (reify java.util.function.Predicate (test [_ p] (boolean (trusted? p)))))))))

(defn- resolved->map [^SchemaCards$Resolved r]
  {:ref (ref->map (.ref r)) :form (.form (.card r)) :issuer (.issuer (.card (.card r)))
   :schema (->clj (.schema r) false) :renderings (into {} (.renderings r)) :checks (.checks r)
   :card (.card (.card r)) :resolved r})

(defn resolve-schema
  "Resolves and verifies a schema reference (a map, `<iri>@<version>[#<digest>]` or a `SchemaRef`):
  local first, across trusted publishers, its digest checked. Answers {:ref :form :issuer :schema
  (the JSON Schema its items are checked against, string keys) :renderings :checks :card}, or nil
  with an `:unresolved`, `:conflict` or `:digest` finding (see `findings`)."
  [^SchemaCards resolver ref]
  (let [^Optional r (.resolve resolver (->ref ref))]
    (when (.isPresent r) (resolved->map (.get r)))))

(defn verify
  "Reads one schema card's canonical document and checks it against the card's digest: the
  resolved map (as `resolve-schema` answers), or nil with a finding. For a schema card met
  directly, from discovery or a resolved map's `:card`, where `resolve-schema` starts from a
  reference and chooses among the trusted publishers' cards."
  [^SchemaCards resolver ^AssetCard card]
  (let [^Optional r (.verify resolver card)]
    (when (.isPresent r) (resolved->map (.get r)))))

(defn findings
  "Every finding the resolver reported so far, as {:kind :iri :version :detail :digests :key}."
  [^SchemaCards resolver]
  (mapv finding->map (.findings resolver)))

(defn check
  "Checks a typed query result against its data card (SPEC §6.1a): the result's issuer must be
  the card's, its schema one the card lists in `conformsTo` (`:not-declared` otherwise), its
  digest one a trusted schema card publishes; each item that fails the schema is a `:schema`
  finding. With `{:aggregate true}` (or `groupBy`/`metrics` among `:params`) the items are not
  checked as records. A schema no trusted card resolves is `:unresolved`: the data stands
  unchecked. The issuer checked is the result's `:writer` (the peer that wrote the result entry,
  as `query` returns it), never the card's own; a result with no `:writer` skips the issuer check.
  Answers the findings, empty when the result holds."
  ([resolver result card] (check resolver result card {}))
  ([^SchemaCards resolver result ^AssetCard card {:keys [aggregate params]}]
   (let [^DataQueryEntries$DataResult r (:result result)
         aggregate (boolean (or aggregate (SchemaCards/aggregate (into {} (map (fn [[k v]] [(name-of k) (str v)])) params))))
         writer (:writer result)
         issuer (when (and card writer) (if (instance? PeerId writer) writer (PeerId. (str writer))))]
     (mapv finding->map (.check resolver r (when card (DataCard/of card)) ^PeerId issuer aggregate)))))

(defn rendering
  "One rendering of a resolved schema card, by media type or name (the canonical form when nil),
  as text: from what the card already gave, else by query to its issuer. Nil when it serves none."
  [^SchemaCards resolver resolved format]
  (let [^Optional t (.rendering resolver ^SchemaCards$Resolved (:resolved resolved) ^String format)]
    (when (.isPresent t) (.get t))))

(defn read-edn
  "Reads EDN text as Clojure data (`clojure.edn`, no code evaluated). The text is first read by
  Java's `Edn` (SPEC §6.1a), so a document past 1 MiB or nested deeper than 64 levels, or one that
  is not EDN, throws IllegalArgumentException rather than a StackOverflowError (srad/a2ui-remix.md
  §10.37, S5): an issuer's rendering is read with the reader's bounds."
  [text]
  (Edn/read text)
  (edn/read-string text))

(defn malli
  "The Malli schema of a resolved schema card as EDN data, such as `[:map [:id :string] ...]`:
  the canonical document when the card's form is Malli, else the Malli rendering the issuer
  derives from JSON Schema. Nil when the card serves no Malli rendering."
  [resolver resolved]
  (some-> (rendering resolver resolved malli-form) read-edn))

;; ------------------------------------------------------------------ canonical EDN

(defn canonical-edn
  "The canonical EDN text of EDN text or of Clojure data (SPEC §6.1a, Java's `Edn`): map entries
  and set elements sorted by their canonical texts as UTF-8 bytes, one space between elements, no
  commas. The bytes a Malli schema card's digest is taken over."
  [edn-or-data]
  (Edn/canonical (Edn/read (if (string? edn-or-data) edn-or-data (binding [*print-namespace-maps* false]
                                                                    (pr-str edn-or-data))))))

(defn digest
  "The digest a schema card names for a document in a canonical form: `sha256:` and the hex
  SHA-256 of its canonical bytes. Malli data or text by default."
  ([malli] (digest malli-form malli))
  ([form document]
   (SchemaForms/digest form (if (string? document) document (binding [*print-namespace-maps* false]
                                                              (pr-str document))))))

;; ------------------------------------------------------------------ serving

(defn schema
  "A schema a host serves on its schema card (`SchemaCards$Schema`), from {:name :iri :version
  :identity :description} and one of `:malli` (EDN data or text; the canonical form is then Malli,
  its digest over canonical EDN), `:json-schema` (a map; the canonical form is JSON Schema), or
  `:form` with `:text` (any canonical form the classpath holds). An empty `:version` is the
  digest's first 12 hex digits. Refuses, naming the path, a Malli schema that maps to no JSON
  Schema, since its items could not be checked."
  ^SchemaCards$Schema [{:keys [name iri version identity description malli json-schema form text]}]
  (let [identity (mapv name-of identity)]
    (cond
      malli (SchemaCards$Schema/of name iri (or version "") malli-form
                                   (if (string? malli) malli (binding [*print-namespace-maps* false] (pr-str malli)))
                                   identity description)
      json-schema (SchemaCards$Schema. ^String name (DataQueryEntries$SchemaRef. iri (or version "") "")
                                       ^Map (->java json-schema) ^List identity ^String description)
      form (SchemaCards$Schema/of name iri (or version "") form text identity description)
      :else (throw (ex-info "a schema names :malli, :json-schema, or :form and :text" {:name name})))))

(defn schema-ref
  "The reference a served schema is published under: {:iri :version :digest}."
  [^SchemaCards$Schema s]
  (ref->map (.ref s)))

(defn- group-id ^GroupId [system]
  (.id ^GroupRuntime (:runtime system)))

(defn- runtime ^ConnectorRuntime [system space-name connector-name ^AssetProvider provider freshness]
  (doto (ConnectorRuntime. (data-space system space-name) (discovery system) ^PeerIdentity (:identity system)
                           ^String connector-name provider (group-id system) (Clock/systemUTC)
                           ^Duration (core/duration freshness))
    (.start)))

(defn serve-schemas!
  "Publishes a schema card for each schema (see `schema`) and answers its queries, as a
  connector host does beside its providers: a `ConnectorRuntime` over `SchemaCards$Server` on this
  peer's data space, named `<name>-schemas`, serving the canonical form and every rendering the
  classpath holds (JSON Schema, JSON-LD and Malli; more with agentspaces-connect-schemas) through
  `format`. Answers the runtime; `stop!` closes it."
  [system {:keys [name schemas space ttl freshness] :or {space "data" ttl "1h" freshness "1m"}}]
  (let [held (mapv #(if (instance? SchemaCards$Schema %) % (schema %)) schemas)
        server (SchemaCards$Server/of (reify SchemaCards$Source (schemas [_] held)) (core/duration ttl))]
    (runtime system space (str name "-schemas") server freshness)))

(defn- ->item ^DataQueryEntries$Item [m]
  (DataQueryEntries$Item. (str (:key m)) (str (:rev m "")) (some-> (:at m) (#(if (instance? Date %) (.toInstant ^Date %) (Instant/parse (str %)))))
                          (boolean (:deleted m)) ^Map (->java (:value m))))

(defn- typed-provider
  "An AssetProvider over Clojure assets: each {:asset :conforms-to [refs] :items (fn [params schema-ref])
  :description :uri :shape :freshness}. `:items` answers item maps {:key :rev :at :deleted :value},
  or nil when it cannot answer in that schema (then `unknown-schema`)."
  ^AssetProvider [assets ttl]
  (let [by-asset (into {} (map (juxt :asset identity)) assets)
        refs-of (fn [a] (mapv ->ref (:conforms-to a)))
        answer (fn [a params ^DataQueryEntries$SchemaRef wanted]
                 (let [found (some #(when (and (= (.iri ^DataQueryEntries$SchemaRef %) (.iri wanted))
                                               (= (.version ^DataQueryEntries$SchemaRef %) (.version wanted))) %)
                                   (refs-of a))
                       items (when found ((:items a) (->clj params) (ref->map found)))]
                   (if (nil? items)
                     (AssetProvider$ItemsResult/failed wanted DataQueryEntries/UNKNOWN_SCHEMA
                                                       (str "the asset " (:asset a) " answers no items in "
                                                            (.iri wanted) "@" (.version wanted)))
                     (AssetProvider$ItemsResult/of found (mapv ->item items) nil nil))))]
    (reify AssetProvider
      (describeAssets [_ group issuer now]
        (vec (for [a assets]
               (let [access (LinkedHashMap. {"mode" "read-only" "query" "aspace:cap/data-query"})]
                 (DataCard/declare access ^List (refs-of a))
                 (AssetCard. (str "aspace://" (.value ^GroupId group) "/asset/" (:asset a)) issuer group now
                             (core/duration ttl) (:asset a) (or (:uri a) (str "clj:" (:asset a)))
                             (or (:description a) "") (or (:shape a) (:asset a)) (or (:freshness a) "PT1M")
                             {} (into {} access))))))
      (query [_ asset params]
        (let [a (by-asset asset)
              first-ref (some-> a refs-of first)]
          (if first-ref
            (.toRows ^AssetProvider$ItemsResult (answer a params first-ref))
            (AssetProvider$QueryResult/failed (str "no typed asset " asset)))))
      (^AssetProvider$ItemsResult queryItems [_ ^String asset ^Map params]
        (when-let [a (by-asset asset)]
          (when-let [first-ref (first (refs-of a))]
            (answer a params first-ref))))
      (^AssetProvider$ItemsResult queryItems [_ ^String asset ^Map params ^DataQueryEntries$SchemaRef wanted]
        (if-let [a (by-asset asset)]
          (answer a params wanted)
          (AssetProvider$ItemsResult/failed wanted DataQueryEntries/UNKNOWN_SCHEMA (str "no asset " asset)))))))

(defn serve!
  "Serves Clojure typed assets and their schemas, as a connector host does: one runtime named
  `:name` answering `DataQuery`s for `:assets` (see below), and, when `:schemas` are given, one
  named `<name>-schemas` publishing and answering their schema cards. Each asset is {:asset
  :conforms-to [references or `<iri>@<version>`] :items (fn [params schema-ref] items)}; the data
  card lists `results=items` and its `conformsTo` (pinned when a reference carries a digest). An
  asker that names a schema in `accepts` gets the asset's answer in it, or `unknown-schema` when
  `:items` answers nil; with none, the first of its `conformsTo`. Answers {:runtime
  :schema-runtime}; `stop!` closes both."
  [system {:keys [name assets schemas space ttl freshness] :or {space "data" ttl "15m" freshness "1m"}}]
  (let [held (mapv #(if (instance? SchemaCards$Schema %) % (schema %)) schemas)
        schemas-runtime (when (seq held) (serve-schemas! system {:name name :schemas held :space space :freshness freshness}))]
    {:runtime (runtime system space name (typed-provider assets ttl) freshness)
     :schema-runtime schemas-runtime}))

(defn stop!
  "Closes what `serve!` or `serve-schemas!` started."
  [served]
  (if (instance? ConnectorRuntime served)
    (.close ^ConnectorRuntime served)
    (doseq [r (vals (select-keys served [:runtime :schema-runtime])) :when r]
      (.close ^ConnectorRuntime r))))
