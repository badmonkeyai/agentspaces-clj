# Typed results and schema cards

Written for: Clojure developers who query typed data, or serve it, with agentspaces-clj.

`agentspaces.connect` is the connect capability with EDN in and out (SPEC §6.1a, srad/a2ui-remix.md §6.3.6 L5). It
wraps agentspaces-connect-core through interop (`DataCard`, `SchemaCard`, `SchemaCards`, `DataQueryClient`,
`ConnectorRuntime`, `Edn`), so every rule is the Java one: the query hash, the digests, the findings and `accepts`
naming a schema.

- A **data card** is the AssetCard of a data asset. Its `access.conformsTo` lists the schemas its data conforms to.
- A **schema card** is the AssetCard of a schema, `schema.<name>@<version>~<issuer>`. A reader queries it for the
  document, and checks the document against the card's digest.

The peer needs discovery and a data space: `{:group {:advertise true :spaces [{:name "data"}]}}`.

## Reading

```clojure
(require '[agentspaces.connect :as connect])

(let [card    (connect/await-card system "orders" "30s")     ; waits on the discovery cache, no polling
      client  (connect/client system {:requester "analyst"})
      result  (connect/query client card {:region "eu"})     ; typed items, from the card's issuer only
      schemas (connect/resolver system client)]
  (connect/conforms-to card)          ; [{:iri "urn:example:Order" :version "1" :digest "sha256:..."} ...]
  (connect/values result)             ; [{:id "1" :qty 2 :status "open"} ...], keyword keys, types kept
  (connect/check schemas result card) ; [] when the result holds
  (let [resolved (connect/resolve-schema schemas (:schema result))]
    (:form resolved)                    ; connect/malli-form or connect/json-schema-form, the canonical form
    (connect/verify schemas (:card resolved)) ; reads that one schema card again, checks its digest: the map, or nil
    (connect/malli schemas resolved)))  ; [:map [:id :string] ...] as EDN data

;; choose one of the card's schemas: accepts names schema:<iri>@<version>
(connect/query client card {:region "eu"} {:schema "urn:example:OrderV2@2"})
;; => {:schema {:iri "urn:example:OrderV2" ...} :items [...]}, or {:error-code "unknown-schema"}
```

`check` answers the findings as maps, `{:kind :iri :version :detail :digests :key}`:

| `:kind` | When |
| --- | --- |
| `:issuer` | the result came from another peer than the data card's issuer |
| `:not-declared` | the result names a schema its data card does not list; treat it as untrusted |
| `:digest` | a document or a result fails the digest a trusted card names |
| `:conflict` | one IRI and version is published under two digests |
| `:schema` | an item fails the schema; `:key` names it |
| `:unresolved` | no trusted card could be read; the data stands unchecked |

With `{:aggregate true}`, or `groupBy` or `metrics` among `:params`, an aggregate's items are not checked as records.

## Serving

`serve!` serves Clojure typed assets and their schema cards, as a connector host does. A Malli schema is published with
Malli as its canonical form, and its digest is taken over canonical EDN:

```clojure
(connect/serve! system
  {:name "orders"
   :schemas [{:name "Order" :iri "urn:example:Order" :version "1" :identity [:id]
              :malli [:map {:closed true} [:id :string] [:qty [:int {:min 0}]]]}]
   :assets [{:asset "orders"
             :conforms-to ["urn:example:Order@1"]
             :items (fn [params schema-ref] [{:key "1" :value {:id "1" :qty 2}}])}]})
```

- `:items` answers the items in the schema asked for, or nil when it cannot (the asker gets `unknown-schema`).
- A schema may instead give `:json-schema` (a map), or `:form` and `:text` for any canonical form the classpath holds.
- `serve-schemas!` publishes schema cards alone; `stop!` closes what either started.
- A Malli schema that maps to no JSON Schema is refused, naming its path, since its items could not be checked.

`canonical-edn` and `digest` give the canonical text and the digest of any Malli schema, as data or as text. Layout,
commas and map order never move the digest.

More forms: the `:schemas` alias adds agentspaces-connect-schemas (Avro, Iceberg, CSVW, Parquet, Turtle, XSD), and a
peer then serves and verifies them too.

## Proof

`test/agentspaces/connect_test.clj`: two peers exercise the data card, typed items, `accepts`, `unknown-schema`, the
Malli card verified by query, the Malli read back as the data published, and the `:schema`, `:not-declared`,
aggregate and `:unresolved` rules.
