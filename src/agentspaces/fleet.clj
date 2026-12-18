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

(ns agentspaces.fleet
  "One peer in a fleet, from a config map to a running system map: identity,
  node, joined group, replicated spaces, ticking, all in `start`, all closed
  by `stop!`. The config shape mirrors the Spring starter's properties
  (spec 10.1), so moving between the two is renaming keys.

      (def system
        (fleet/start
          {:bind \"127.0.0.1:7591\"
           :security {:profile :mtls}
           :group {:name \"research\"
                   :founding \"research-fleet-v1\"
                   :seeds [\"127.0.0.1:7590\"]
                   :spaces [{:name \"tasks\" :settle \"150ms\"}
                            {:name \"tasks-auction\" :strategy :auction
                             :bid-fn (fn [task] (estimate task))}]}}))
      (fleet/space system \"tasks\")
      (fleet/stop! system)"
  (:refer-clojure :exclude [agent])
  (:require [agentspaces.core :as core]
            [agentspaces.pdt :as pdt]
            [clojure.string :as str])
  (:import (ai.badmonkey.agentspaces.api.spi SchemaRegistry)
           (ai.badmonkey.agentspaces.api.ad GroupAdvertisement
                                            GroupAdvertisement$GossipParameters
                                            GroupAdvertisement$MembershipPolicy
                                            PeerAdvertisement$PeerRole
                                            SpaceAdvertisement$Admission)
           (ai.badmonkey.agentspaces.agent AgentIdentityFactory AgentSpaces AgentSpaces$GroupContext)
           (ai.badmonkey.agentspaces.capabilities.aggregate PushSumAggregate)
           (ai.badmonkey.agentspaces.capabilities.learn GossipLearner GossipLearner$Builder
                                                        GossipLearning WeightAveraging)
           (ai.badmonkey.agentspaces.capabilities.orderedlog OrderedTakes)
           (ai.badmonkey.agentspaces.capabilities.runtime CapabilityPipes CapabilityRuntime)
           (ai.badmonkey.agentspaces.capabilities.semantic HashingEmbedder SemanticDiscovery)
           (ai.badmonkey.agentspaces.capabilities.vote VoteCapability)
           (ai.badmonkey.agentspaces.api.security SecurityProfile)
           (ai.badmonkey.agentspaces.api.space ConflictStrategyType)
           (ai.badmonkey.agentspaces.api.ad CredentialRevocation CredentialRevocation$Target)
           (ai.badmonkey.agentspaces.api.spi AgentIdentity Authorizer Authorizer$Operation BeaconLocator
                                             LocatePolicy MembershipValidator Transport)
           (ai.badmonkey.agentspaces.capabilities.keywrap GroupKeyDistributor RingStore)
           (ai.badmonkey.agentspaces.common.crypto Digests GroupKeyRing)
           (ai.badmonkey.agentspaces.common.codec CborCodec)
           (ai.badmonkey.agentspaces.common.crypto GroupKey)
           (ai.badmonkey.agentspaces.common.id AgentId GroupId PeerId)
           (ai.badmonkey.agentspaces.discovery AdCache DiscoveryService)
           (ai.badmonkey.agentspaces.identity AgentKeystore ChannelTrust FileKeystore
                                              PeerIdentity ServingCredential)
           (ai.badmonkey.agentspaces.peering.blocks BlockExchange)
           (ai.badmonkey.agentspaces.peering.bootstrap BootstrapChain MulticastLocator SeedsLocator)
           (ai.badmonkey.agentspaces.content CompositeStore Content Content$Builder ContentSpillStore ContentPolicy ContentPolicy$SeedMode
                                             FilePieceStore InPlaceStore MemoryPieceStore PieceStore SpacePayloads)
           (ai.badmonkey.agentspaces.content.tree TreeStore)
           (ai.badmonkey.agentspaces.common.time TimeSource TtlFloor)
           (ai.badmonkey.agentspaces.peering.membership GroupMembership GroupMembership$Config
                                                        GroupScopedAuthorizer
                                                        MembershipAuthorizer)
           (ai.badmonkey.agentspaces.peering.node FoundingTimeoutException GroupFounding GroupRuntime
                                                  JoinCredentials PeerNode
                                                  PeerNode$Builder PeerNode$ChannelAuth PeerNode$Escalation
                                                  SignedGroupAdvertisement)
           (ai.badmonkey.agentspaces.peering.transport TcpTransport TlsTcpTransport)
           (ai.badmonkey.agentspaces.space DiscoveryPublisher)
           (ai.badmonkey.agentspaces.space.replicated CredentialIndex ReplicatedSpace
                                                      ReplicatedSpace$Builder
                                                      SpaceAdmission)
           (java.io InputStream)
           (java.net InetSocketAddress)
           (java.nio.charset StandardCharsets)
           (java.nio.file Files Path)
           (java.security KeyStore)
           (java.security.cert CertificateFactory X509Certificate X509CRL)
           (java.time Duration Instant InstantSource)
           (java.util Base64)
           (java.util.concurrent TimeoutException)
           (java.util.function BiConsumer Predicate ToDoubleFunction)))

(set! *warn-on-reflection* true)

(def ^:private ^java.lang.System$Logger log (System/getLogger "agentspaces.fleet"))

;; -------------------------------------------------------------- identity

(defn- ->path ^Path [s] (Path/of ^String s (make-array String 0)))

(defn- ->identity ^PeerIdentity [{:keys [identity keystore]}]
  (cond
    (instance? PeerIdentity identity) identity
    keystore (FileKeystore/loadOrCreate (->path keystore))
    :else (PeerIdentity/generate)))

(defn- ->strategy ^ConflictStrategyType [kw]
  (ConflictStrategyType/valueOf
   (-> (name (or kw :lease-race)) str/upper-case (str/replace "-" "_"))))

(defn- ->policy ^GroupAdvertisement$MembershipPolicy [kw]
  (GroupAdvertisement$MembershipPolicy/valueOf (str/upper-case (name (or kw :open)))))

(defn- ->roles ^java.util.Set [roles]
  (into #{} (map #(PeerAdvertisement$PeerRole/valueOf (str/upper-case (name %))))
        (or roles #{})))

;; ------------------------------------------------------- security posture

(defn- ->profile ^SecurityProfile [kw]
  (SecurityProfile/fromName (name (or kw :dev-local))))

(defn- posture
  "Resolves the effective transport and channel-auth keywords: an explicit
  `:transport` / `:channel-auth` wins, otherwise the profile decides, as the
  starter does with agentspaces.transport.* over agentspaces.security.profile.
  With no `:security` at all the profile is :dev-local (plain TCP, session
  channel auth: unsigned frames over channels a handshake authenticated),
  which is what earlier versions of these bindings did."
  [{:keys [transport channel-auth security]}]
  (let [profile-kw (or (:profile security) :dev-local)
        ^SecurityProfile profile (->profile profile-kw)]
    {:profile profile-kw
     :oidc? (.oidcAuthorization profile)
     :transport (or transport (if (.tlsTransport profile) :tls :tcp))
     :channel-auth (or channel-auth
                       (cond (.sessionAuthentication profile) :session
                             (.envelopeSignatureEveryHop profile) :signed
                             :else :attested))}))

(def ^:private grant-operations
  "The twelve operations of Authorizer.Operation, by the starter's
  security.grants.* key."
  {:raft-voter Authorizer$Operation/RAFT_VOTER
   :raft-client Authorizer$Operation/RAFT_CLIENT
   :directive-issuer Authorizer$Operation/DIRECTIVE_ISSUER
   :connector-serve Authorizer$Operation/CONNECTOR_SERVE
   :connector-invoke Authorizer$Operation/CONNECTOR_INVOKE
   :key-holder Authorizer$Operation/KEY_HOLDER
   :key-rotator Authorizer$Operation/KEY_ROTATE
   :space-write Authorizer$Operation/SPACE_WRITE
   :space-take Authorizer$Operation/SPACE_TAKE
   :vote Authorizer$Operation/VOTE
   :model-serve Authorizer$Operation/MODEL_SERVE
   :content-fetch Authorizer$Operation/CONTENT_FETCH})

(defn- ->grants
  "agentspaces.security.grants.*: {:directive-issuer [peer ..] ..} to
  {Operation #{PeerId ..}}; an empty or absent list leaves the operation open
  to any admitted member."
  ^java.util.Map [grants]
  (reduce-kv (fn [m k peers]
               (let [op (or (get grant-operations k)
                            (throw (ex-info "unknown grant operation"
                                            {:operation k :known (keys grant-operations)})))]
                 (if (seq peers)
                   (assoc m op (into #{} (map core/peer-id) peers))
                   m)))
             {}
             (or grants {})))

(defn- ->authorizer
  "The profile's answerer (spec 11): a MembershipAuthorizer over the joined
  group under :dev-local and :mtls; under :mtls-oidc and :zero-trust an
  `:authorizer` instance the caller built (the OIDC authorizer lives in
  agentspaces-auth-oidc, which these bindings do not depend on). An explicit
  `:authorizer` wins under any profile."
  ^Authorizer [{:keys [security]} {:keys [oidc? profile]} ^GroupRuntime runtime ^PeerIdentity identity]
  (let [inner (cond
                (:authorizer security) (:authorizer security)
                oidc? (throw (ex-info (str "security profile " (name profile) " authorizes through"
                                           " an identity provider: pass an Authorizer under"
                                           " [:security :authorizer] (agentspaces-auth-oidc's"
                                           " OidcAuthorizer, or your own)")
                                      {:profile profile}))
                :else (MembershipAuthorizer. (.membership runtime) (.peerId identity)
                                             (->grants (:grants security))))]
    ;; v0.1.13 (review M-4): scoped to the group, so what the group revoked is
    ;; refused, and a shared identity-provider authorizer also needs membership.
    (GroupScopedAuthorizer. inner (.revocationView runtime)
                            (when (or oidc? (:authorizer security)) (.membership runtime))
                            (.peerId identity))))

(defn- clock-of
  "The peer's one time source (srad/agentspaces-event-loop.md EL-C-06): the node's, which `start` puts under
  ::time once the node is built (the `:time` option, or the system's), so every builder below reads the clock the
  node runs on and a test's VirtualTime reaches all of them."
  ^InstantSource [config]
  (or (::time config) (TimeSource/system)))

(defn- agent-identities
  "The agent identity factory `:agent-keys` selects (SPEC 4.2, v0.1.13), as
  the starter's agentspaces.identity.*: `:peer` (default) signs agents with
  the peer key; `:subordinate` gives each agent a renewing, peer-certified key
  of its own (with a certified X25519 key, SPEC 11a.2a), persisted under
  `:agent-keystore` when set, each certificate lasting `:agent-certificate-ttl`
  (default \"24h\")."
  [{:keys [agent-keys agent-keystore agent-certificate-ttl] :or {agent-certificate-ttl "24h"} :as config}
   ^PeerIdentity identity]
  (case (or agent-keys :peer)
    :peer (do (when agent-keystore
                (throw (ex-info (str ":agent-keystore is set but :agent-keys is :peer: peer-signed"
                                     " agents have no keys to persist; use :agent-keys :subordinate")
                                {:agent-keystore agent-keystore})))
              (fn [agent-name] (.agentIdentity identity ^String agent-name)))
    :subordinate
    (let [ttl (core/duration agent-certificate-ttl)
          clock (clock-of config)
          store (when agent-keystore (AgentKeystore/at (->path agent-keystore)))]
      (memoize
       (fn [agent-name]
         (if store
           (.renewingSubordinate identity agent-name
                                 (.signingKeys store (.peerId identity) agent-name)
                                 (.encryptionKeys store (.peerId identity) agent-name) ttl clock)
           (.renewingSubordinate identity agent-name
                                 (ai.badmonkey.agentspaces.common.crypto.Ed25519/generate)
                                 (ai.badmonkey.agentspaces.common.crypto.X25519/generate) ttl clock)))))
    (throw (ex-info ":agent-keys must be :peer or :subordinate" {:agent-keys agent-keys}))))

;; ------------------------------------------------------------- transport

(defn- certificates-in
  "The X.509 certificates of a PKCS#12 (or .jks) trust store, the starter's
  private loader replicated."
  ^java.util.List [store-path password]
  (let [path (->path store-path)
        store (KeyStore/getInstance (if (str/ends-with? (str/lower-case store-path) ".jks")
                                      "JKS" "PKCS12"))]
    (with-open [^InputStream in (Files/newInputStream path (make-array java.nio.file.OpenOption 0))]
      (.load store in (when password (.toCharArray ^String password))))
    (let [certs (into [] (comp (map #(.getCertificate store ^String %))
                               (filter #(instance? X509Certificate %)))
                      (enumeration-seq (.aliases store)))]
      (when (empty? certs)
        (throw (ex-info "no certificates in trust store" {:path store-path})))
      certs)))

(defn- read-crl ^X509CRL [crl-path]
  (with-open [^InputStream in (Files/newInputStream (->path crl-path)
                                                    (make-array java.nio.file.OpenOption 0))]
    (.generateCRL (CertificateFactory/getInstance "X.509") in)))

(defn- tls-transport
  "The TLS transport (spec 5.6): identity-endorsed self-signed mode without a
  `:trust-store`; the enterprise-CA mode with one, where peers attest only
  when their chain validates to the store's CAs, revocation is checked
  against `:crls` (or live under `:revocation-strict`), and `:key-store`
  supplies this node's CA-issued credential."
  ^TlsTcpTransport [^PeerIdentity identity
                    {:keys [key-store key-store-password trust-store trust-store-password
                            crls revocation-strict]}]
  (if-not trust-store
    (TlsTcpTransport. identity)
    (let [authorities (certificates-in trust-store trust-store-password)
          crl-list (mapv read-crl crls)
          ^ChannelTrust trust (if (seq crl-list)
                                (ChannelTrust/withCrls authorities crl-list)
                                (ChannelTrust/of authorities))
          trust (if revocation-strict (.strictOnline trust) trust)
          ^String key-password (or key-store-password "")
          serving (when key-store
                    (ServingCredential/fromKeyStore (->path key-store)
                                                    (.toCharArray key-password)))]
      (TlsTcpTransport. identity ^ServingCredential serving trust))))

(defn- ->transport ^Transport [transport ^PeerIdentity identity tls]
  (case transport
    :tcp (TcpTransport.)
    :tls (tls-transport identity tls)
    transport))

(defn- ->socket-address ^InetSocketAddress [host-port]
  (let [s (str/trim host-port)
        i (str/last-index-of s ":")]
    (when (or (nil? i) (zero? i) (= i (dec (count s))))
      (throw (ex-info "expected host:port" {:value host-port})))
    (InetSocketAddress. (subs s 0 i) (int (parse-long (subs s (inc i)))))))

;; ------------------------------------------------------------------ node

(defn- ->bytes-size
  "A byte count from a number or a \"4MiB\" / \"256KiB\" / \"10GiB\" string."
  [v]
  (cond
    (nil? v) nil
    (number? v) (long v)
    :else (let [[_ n unit] (re-matches #"(?i)\s*(\d+)\s*(B|KiB|MiB|GiB|KB|MB|GB)?\s*" (str v))]
            (when-not n (throw (ex-info "not a byte size" {:value v})))
            (* (Long/parseLong n)
               (case (some-> ^String unit .toLowerCase) ("kib" "kb") 1024 ("mib" "mb") (* 1024 1024)
                     ("gib" "gb") (* 1024 1024 1024) 1)))))

;; The keys of the starter's strict agentspaces.gossip and agentspaces.space blocks
;; (srad/replication-by-entry.md appendix D). A misspelt pace would otherwise be ignored
;; silently, so an unknown key refuses at start and names the keys the block takes, as the
;; starter does (RE-Q-MNT-04).
(def ^:private gossip-keys #{:audit :audit-sessions :audit-budget :probe-hash-streams})
(def ^:private space-keys #{:horizon :renew-shortening-log :caught-up-standing})

(defn- refuse-unknown-keys [block known m]
  (when (some? m)
    (when-not (map? m)
      (throw (ex-info (str block " takes a map of " (str/join ", " (map name (sort known))))
                      {:block block :value m})))
    (doseq [k (keys m)]
      (when-not (contains? known k)
        (throw (ex-info (str block " " k " is not a key this binding knows; " block " takes "
                             (str/join ", " (sort known)))
                        {:block block :key k :known (sort known)}))))))

(defn- ->horizon
  "true for :per-entry (the default), false for :legacy; the starter spells them the same."
  [v]
  (case (when (or (keyword? v) (string? v)) (name v))
    "per-entry" true
    "legacy" false
    (throw (ex-info ":space :horizon must be :per-entry or :legacy" {:value v}))))

(defn- ->flag
  "A boolean key's value. Anything but true or false refuses, since (boolean \"false\") is true
  and a quoted flag would otherwise turn a switch on."
  [block k v]
  (if (boolean? v)
    v
    (throw (ex-info (str block " " k " must be true or false") {:key k :value v}))))

(defn- ->whole
  [block k v]
  (if (integer? v)
    v
    (throw (ex-info (str block " " k " must be a whole number") {:key k :value v}))))

(defn- replication
  "Applies `:gossip` and `:space` to the node builder. Each key the map leaves out keeps the
  core's default, so a config without either block builds the node it always did. The node
  builder judges the ranges and names the key when a value is outside them."
  [^PeerNode$Builder builder gossip space]
  (refuse-unknown-keys ":gossip" gossip-keys gossip)
  (refuse-unknown-keys ":space" space-keys space)
  (let [{:keys [audit audit-sessions audit-budget probe-hash-streams]} gossip]
    (when (some? audit)
      (.audit builder (boolean (->flag ":gossip" :audit audit))))
    (when (some? audit-sessions)
      (.auditSessions builder (int (->whole ":gossip" :audit-sessions audit-sessions))))
    (when (some? audit-budget)
      (.auditBudget builder (long (->bytes-size audit-budget))))
    (when (some? probe-hash-streams)
      (.probeHashStreams builder (int (->whole ":gossip" :probe-hash-streams probe-hash-streams)))))
  (when (some? (:horizon space))
    (.horizon builder (boolean (->horizon (:horizon space)))))
  (when (some? (:renew-shortening-log space))
    (.renewShorteningLog builder (boolean (->flag ":space" :renew-shortening-log (:renew-shortening-log space)))))
  ;; the caught-up standing hints (SPEC 7.3, srad/replica-caught-up.md 3.5, step 2)
  (when (some? (:caught-up-standing space))
    (.caughtUpStanding builder (boolean (->flag ":space" :caught-up-standing (:caught-up-standing space))))))

(defn- build-node
  ^PeerNode [{:keys [roles require-attestation multicast revocation-validator security peer-ad-interval lazy-push appcard-level
                     gossip space time watchdog]}
             {:keys [channel-auth]} ^PeerIdentity identity]
  (let [^PeerNode$Builder builder
        (-> (PeerNode/builder identity)
            (.channelAuth (case channel-auth
                            :attested PeerNode$ChannelAuth/ATTESTED
                            :session PeerNode$ChannelAuth/SESSION
                            :signed PeerNode$ChannelAuth/SIGNED))
            (.roles (->roles roles))
            (.requireAttestation (boolean require-attestation)))]
    (when time
      ;; one time source for the node and everything start builds over it (EL-C-06): VirtualTime in a test
      (.time builder ^TimeSource time))
    (when-let [escalation (:escalation watchdog)]
      ;; agentspaces.watchdog.escalation, as the starter sets it (EL-H-08): "report" (the default) or "exit"
      (.watchdogEscalation builder (PeerNode$Escalation/parse (name escalation))))
    (when peer-ad-interval
      (.peerAdInterval builder (core/duration peer-ad-interval)))
    (when (some? lazy-push)
      (.lazyPush builder (boolean lazy-push)))
    (when appcard-level
      (.appCardLevel builder (int appcard-level)))
    (replication builder gossip space)
    (when multicast
      ;; the core's default interval, 1 min: announce at the join, then after 1, 2, 10 and 20 min (SPEC §10.1,
      ;; EL-O-11); a 5 s beacon sent 396 datagrams per group per 33 minutes on a quiet LAN against 4
      (let [{:keys [group interval] :or {group "239.255.42.99:7787" interval "60s"}}
            (if (map? multicast) multicast {})]
        (.multicast builder (->socket-address group) (core/duration interval))))
    (when revocation-validator
      (.revocationValidator builder revocation-validator))
    (when-let [f (:on-credential-hints security)]
      (.onCredentialHints builder (reify BiConsumer
                                    (accept [_ peer hints]
                                      (f peer (into {} hints))))))
    (.build builder)))

;; ----------------------------------------------------------------- group

(defn found-group
  "Founds a self-certifying group (spec 4.4, 5.1): signs the founding fields
  with `identity` and returns the SignedGroupAdvertisement to join with. Its
  GroupId is the hash of the signed document, so other peers can join it by
  id alone (`:group {:join \"aspace://<id>\"}`) and verify what the seeds
  hand them. `start` does this for you with `:group {:found true}`.

      (found-group identity {:name \"research\" :strategy :lease-race
                             :policy :open :ttl \"365d\"})"
  ^SignedGroupAdvertisement [^PeerIdentity identity
                             {:keys [name strategy policy ttl issued] :or {ttl "365d"}}]
  (GroupFounding/found identity name (->policy policy) (->strategy strategy)
                       (GroupAdvertisement$GossipParameters/defaults)
                       (or issued (Instant/now)) (core/duration ttl)))

(defn- group-advertisement
  "The literal-id advertisement of a fleet whose members share configuration:
  every member derives the same GroupId from `:founding` (the group name when
  absent). Under `:policy :open` (the default) the issuer is a throwaway, as
  in the starter: nobody is the founder of an open group. Under
  `:policy :invite` the issuer is the founder whose credentials admit: the
  peer `:founder` names, or this peer when unset."
  ^GroupAdvertisement [{:keys [name founding strategy policy founder join-credential]} ^PeerIdentity identity]
  (let [group-id (GroupId/fromFounding (.getBytes (str (or founding name))
                                                  StandardCharsets/UTF_8))
        policy (->policy policy)
        issuer (if (= GroupAdvertisement$MembershipPolicy/INVITE policy)
                 (do (when (and join-credential (not founder))
                       (throw (ex-info (str "group '" name "' presents a :join-credential but names"
                                            " no :founder: set :founder to the PeerId that issued it,"
                                            " or every member admits against a different founder")
                                       {:group name})))
                     (if founder (core/peer-id founder) (.peerId identity)))
                 (.peerId (PeerIdentity/generate)))]
    (GroupAdvertisement. (str "aspace://" (.value group-id))
                         issuer
                         group-id Instant/EPOCH (Duration/ofDays 365)
                         name policy
                         (->strategy strategy)
                         (GroupAdvertisement$GossipParameters/defaults))))

(defonce ^:private membership-alias-warned (atom false))

(defn- membership-tuning
  "The SWIM tuning map: `:membership-tuning`, or the deprecated `:membership`
  alias, which still works and logs one warning per process (the starter
  and the Groovy DSL use `membership` for the open/invite policy, which is
  `:policy` here)."
  [{:keys [membership-tuning membership name]}]
  (when (and membership (not membership-tuning)
             (compare-and-set! membership-alias-warned false true))
    (.log log java.lang.System$Logger$Level/WARNING
          ^String (str "group '" name "': :membership is deprecated for SWIM tuning; use"
                       " :membership-tuning {:ttl :probe :indirect} (the membership policy"
                       " is :policy #{:open :invite})")))
  (or membership-tuning membership))

(defn- membership-config
  "The SWIM settings of `:membership-tuning`. Without `:ttl` the member TTL is the core's default, the 45 s floor
  with this node's own keepalive inside 30 s (GroupMembership.Config.defaults(), SPEC §5.2, decision 17); a given
  `:ttl` is the explicit form, which keeps the keepalive inside that TTL, as Java's three-argument Config does."
  ^GroupMembership$Config
  [{:keys [ttl probe indirect] :or {probe "2s" indirect 2}}]
  (let [defaults (GroupMembership$Config/defaults)]
    (if ttl
      (GroupMembership$Config. (core/duration ttl) (core/duration probe) (int indirect))
      (GroupMembership$Config. (.memberTtl defaults) (core/duration probe) (int indirect)
                               (.probeInterval defaults) (.keepaliveTtl defaults) (.cycleFactor defaults)))))

(defn- ->group-id
  "A GroupId from an instance, an \"aspace://<id>\" URI, or the bare id."
  ^GroupId [join]
  (if (instance? GroupId join)
    join
    (let [s (str/trim (str join))
          s (if (str/starts-with? s GroupFounding/URI_PREFIX)
              (subs s (count GroupFounding/URI_PREFIX))
              s)]
      (GroupId/of s))))

(defn- locatable?
  "Whether the join's bootstrap chain has anything to ask (the starter's
  `canLocate` rule): a seed, a `:locators` entry, or the multicast beacon."
  [{:keys [seeds locators]} multicast]
  (boolean (or (some #(not (str/blank? (str %))) seeds)
               (seq locators)
               multicast)))

(defn- validate-group
  "The starter's fail-fast checks, before any port is bound: `:group` is
  required, `:join` excludes `:founding` and `:found`, `:policy` is `:open`
  or `:invite`, and `:join` needs a bootstrap chain with something to ask
  (seeds, `:locators`, or `:multicast`)."
  [{:keys [name join found founding policy locators] :as group} multicast]
  (when-not (map? group)
    (throw (ex-info "fleet/start needs a :group map" {:group group})))
  (when (and join (or founding found))
    (throw (ex-info (str "group '" name "' sets :join together with :founding or"
                         " :found; a group is joined by id, founded, or derived,"
                         " not two of those")
                    {:group (dissoc group :spaces)})))
  (when-not (contains? #{nil :open :invite} policy)
    (throw (ex-info (str "group '" name "': :policy must be :open or :invite, not " (pr-str policy))
                    {:policy policy})))
  (when-not (every? #(instance? BeaconLocator %) locators)
    (throw (ex-info (str "group '" name "': :locators must hold BeaconLocator instances")
                    {:locators locators})))
  (when (and join (not (locatable? group multicast)))
    (throw (ex-info (str "group '" name "' joins by GroupId but its bootstrap chain has"
                         " nothing to ask: seeds (none configured). Set :seeds, add a"
                         " BeaconLocator under :locators, or switch on :multicast")
                    {:join join})))
  group)

(defn- locate-policy
  "The `:bootstrap` block as the chain's LocatePolicy: `:refresh-min` and
  `:refresh-max` pace the re-asks, `:require` refuses an empty first answer,
  `:trace` logs each locator's answer (bootstrap.*)."
  ^LocatePolicy [{:keys [refresh-min refresh-max require trace]}]
  (-> (LocatePolicy/of (some-> refresh-min core/duration) (some-> refresh-max core/duration))
      (.withRequire (boolean require))
      (.withTrace (boolean trace))))

(defn- bootstrap-chain
  "The locator the node joins with, composed as the starter composes it: the
  seeds first, then every `:locators` instance in order, then the multicast
  beacon when `:multicast` is on; `:bootstrap {:first-wins :timeout}` shape
  the chain itself."
  ^BeaconLocator [^PeerNode node {:keys [seeds locators bootstrap]} multicast]
  (let [{:keys [first-wins timeout]} bootstrap
        builder (-> (BootstrapChain/builder)
                    (.add (SeedsLocator/of (vec (or seeds []))))
                    (.addAll (vec (or locators [])))
                    (.locatePolicy (locate-policy bootstrap)))]
    (when multicast (.add builder (MulticastLocator. node)))
    (when first-wins (.firstWins builder))
    (when timeout (.timeout builder (core/duration timeout)))
    (.build builder)))

(defn- membership-hints
  "The `aspace:join` resource hint from `:join-credential`, or none (the
  starter's membershipHints)."
  ^java.util.Map [{:keys [join-credential]}]
  (if (str/blank? (str join-credential))
    {}
    {JoinCredentials/HINT_KEY (str/trim (str join-credential))}))

(defn- join-group
  "Joins the configured group one of three ways, mutually exclusive as in
  the starter: `:join` fetches and verifies the founding document through
  the bootstrap chain; `:found` founds (true) or joins with (an instance) a
  self-certifying advertisement; otherwise `:founding`/`:name` derive a
  literal id locally. Every way joins through the same chain and presents
  the same `:join-credential`. Returns [runtime signed-founding-or-nil]."
  [^PeerNode node ^PeerIdentity identity
   {:keys [name join found seeds join-timeout] :or {join-timeout "10s"} :as group}
   multicast]
  (let [config (membership-config (membership-tuning group))
        locator (bootstrap-chain node group multicast)
        hints (membership-hints group)
        ^MembershipValidator validator nil
        ^String group-name name]
    (cond
      join
      (let [group-id (->group-id join)]
        (try
          [(.joinGroup node group-id config locator (core/duration join-timeout) hints validator group-name)
           nil]
          (catch FoundingTimeoutException e
            (throw (ex-info (str "group '" name "': " (.getMessage e)
                                 (when (pos? (.connected e))
                                   (str ". A group started from a :founding text has no signed"
                                        " founding and cannot be joined by id; the seed must hold"
                                        " the group's signed founding (:found) or have joined by id itself")))
                            {:join join :seeds seeds :timeout join-timeout
                             :locates (.locates e) :dialed (.dialed e) :connected (.connected e)
                             :message (.getMessage e)}
                            e)))
          (catch TimeoutException e
            (throw (ex-info (str "group '" name "': no seed served a verified founding"
                                 " advertisement for " group-id " within " join-timeout)
                            {:join join :seeds seeds :timeout join-timeout :message (.getMessage e)}
                            e)))))

      found
      (let [^SignedGroupAdvertisement signed
            (if (instance? SignedGroupAdvertisement found)
              found
              (found-group identity group))]
        [(.joinGroup node signed config locator hints validator group-name) signed])

      :else
      [(.joinGroup node (group-advertisement group identity) config locator hints validator group-name)
       nil])))

;; ---------------------------------------------------------------- spaces

(defn- ->content-key ^GroupKey [k]
  (cond
    (nil? k) nil
    (instance? GroupKey k) k
    (bytes? k) (GroupKey/fromBytes k)
    (string? k) (GroupKey/fromBytes (.decode (Base64/getDecoder) (str/trim ^String k)))
    :else (throw (ex-info "content key must be 32 bytes, their Base64, or a GroupKey"
                          {:value k}))))

(defn- tag-shard-predicate
  "A `:tag-shard` as a Java predicate over the wire's String->String tag map:
  a function sees it as a keyword map; a literal map means these tag pairs
  must all be present."
  ^Predicate [shard]
  (let [f (if (map? shard)
            (let [wanted (into {} (map (fn [[k v]] [(keyword k) (str v)])) shard)]
              (fn [tags] (= wanted (select-keys tags (keys wanted)))))
            shard)]
    (reify Predicate
      (test [_ tags]
        (boolean (f (into {} (map (fn [[k v]] [(keyword k) v])) tags)))))))

(defn- apply-admission
  ^ReplicatedSpace$Builder [^ReplicatedSpace$Builder builder ^Authorizer authorizer
                            {:keys [name admission allowed-agents credential-issuer]}]
  (case (or admission :group)
    :group builder
    :allowlist
    (let [^java.util.Set allowed (into #{} (map core/agent-id) allowed-agents)]
      (when (empty? allowed)
        (throw (ex-info (str "space '" name "' uses allowlist admission but lists no"
                             " :allowed-agents")
                        {:space name})))
      (.admission builder SpaceAdvertisement$Admission/ALLOWLIST allowed))
    :credential
    (if credential-issuer
      (.admission builder (SpaceAdmission/credentials (core/peer-id credential-issuer)
                                                      (CredentialIndex.)))
      (.admission builder SpaceAdvertisement$Admission/CREDENTIAL ^java.util.Set #{}))
    :authorizer
    (.admission builder (SpaceAdmission/authorizer authorizer name))))

(defn- build-space
  ^ReplicatedSpace
  [{:keys [runtime identity agent-name blocks discovery key-ring authorizer bulk escalate-above schema-registry]}
   {:keys [name strategy settle bid-fn max-lease founder-lease tag-shard]
    :or {settle "200ms"} :as space-config}]
  (let [builder (-> (ReplicatedSpace/builder runtime name identity agent-name)
                    (.settleWindow (core/duration settle))
                    (.strategy (->strategy strategy))
                    (.blocks blocks)
                    (apply-admission authorizer space-config))]
    (when schema-registry (.schemaRegistry builder ^SchemaRegistry schema-registry))
    (when (and bulk escalate-above (pos? (long escalate-above)))
      (.bulk builder bulk (long escalate-above)))
    (when discovery
      (.advertise builder (reify DiscoveryPublisher
                            (publish [_ signed]
                              (.publish ^DiscoveryService discovery signed)))))
    (when key-ring (.keyRing builder key-ring))
    (when max-lease (.maxLease builder (core/duration max-lease)))
    (when founder-lease (.founderLease builder (core/duration founder-lease)))
    (when tag-shard (.tagShard builder (tag-shard-predicate tag-shard)))
    (when bid-fn
      (.bidFunction builder
                    (reify ToDoubleFunction
                      (applyAsDouble [_ task]
                        (double (bid-fn (core/from-entry task)))))))
    (.build builder)))

;; --------------------------------------------------- content-key rotation

(defn- content-key-ring
  "The group's one content-key ring, shared by its spaces (SPEC 11a.3,
  v0.1.13), epoch 0 being `:content-key`; persisted under `:keystore` when
  set. Nil for an unencrypted group."
  [config group ^GroupRuntime runtime codec]
  (let [rotation (:content-key-rotation group)]
    (when-let [key (->content-key (:content-key group))]
      (let [ring (GroupKeyRing/of key)]
        (when-let [grace (:writer-grace rotation)]
          (.writerGrace ring (core/duration grace)))
        (when-let [keystore (:keystore config)]
          (.attach (RingStore. (->path keystore) (.id runtime)
                               (FileKeystore/encryptionKeys (->path keystore)) codec)
                   ring))
        ring))))

(defn- start-key-wrap
  "Runs the key-wrap capability over the group's ring whenever the group has
  a `:content-key` (SPEC 11a.2, 11a.3), as the starter does: serves and
  follows the ring, so a member follows rotations whether or not it sets
  `:content-key-rotation`, and rotates on `:rotate-every` when this peer may.
  Returns the distributor, or nil for an unencrypted group."
  [config group ^GroupRuntime runtime ^PeerIdentity identity ^GroupKeyRing ring
   ^Authorizer authorizer ^DiscoveryService discovery codec]
  (let [{:keys [rotate-every cutover-delay] :as rotation} (:content-key-rotation group)]
    (when (and rotation (nil? ring))
      (throw (ex-info (str "group '" (:name group) "' sets :content-key-rotation but no"
                           " :content-key to rotate")
                      {:group (:name group)})))
    (when ring
      (let [pipes (CapabilityPipes. runtime codec)
            keys (if-let [keystore (:keystore config)]
                   (GroupKeyDistributor. pipes (.peerId identity) codec (clock-of config)
                                         (FileKeystore/encryptionKeys (->path keystore)))
                   (GroupKeyDistributor. pipes (.peerId identity) codec (clock-of config)))]
        (.serve keys ring authorizer (.id runtime))
        (.follow keys ring discovery)
        (when rotate-every
          (when-not (.rotator keys (.peerId identity))
            (throw (ex-info (str "group '" (:name group) "' sets :rotate-every but this peer may"
                                 " not rotate: it is not the founder and holds no :key-rotator grant")
                            {:group (:name group)})))
          (.autoRotate keys identity (core/duration rotate-every)
                       (if cutover-delay
                         (core/duration cutover-delay)
                         (.plusSeconds (.multipliedBy (.period (.gossip (.advertisement runtime))) 2) 30))))
        (.register (CapabilityRuntime. runtime discovery identity) keys)
        keys))))

;; ------------------------------------------------------------- content swarm

(defn- content-store
  "The piece store of `:content {:store {:backends [:file :memory :in-place] :path .. :quota ..}}`;
  default one file backend under `~/.agentspaces/content/<group>`."
  ^PieceStore [{:keys [backends path quota cache-external]
                :or {backends [:file] cache-external false}} group-name codec ^InstantSource clock]
  (let [quota (or (->bytes-size quota) (* 10 1024 1024 1024))
        dir (->path (or path (str (System/getProperty "user.home") "/.agentspaces/content/"
                                  (.replaceAll ^String group-name "[^A-Za-z0-9._-]" "_"))))
        built (mapv (fn [kind]
                      (case (keyword kind)
                        :file (FilePieceStore. dir codec clock (long quota))
                        :memory (MemoryPieceStore. clock (long quota))
                        :in-place (InPlaceStore.)
                        (if (instance? PieceStore kind)
                          kind
                          (throw (ex-info ":content :store :backends: unknown kind" {:kind kind})))))
                    backends)]
    (if (= 1 (count built)) (first built) (CompositeStore. built (boolean cache-external)))))

(defn- content-policy ^ContentPolicy [{:keys [seed-mode upload-bytes-per-day max-sessions max-window max-fetches]
                                        :or {seed-mode :auto upload-bytes-per-day 0 max-sessions 16 max-window 32 max-fetches 4}}]
  (let [mode (ContentPolicy$SeedMode/valueOf (.replace (.toUpperCase (name seed-mode)) "-" "_"))]
    (reify ContentPolicy
      (seedMode [_] mode)
      (uploadBytesPerDay [_] (long (->bytes-size upload-bytes-per-day)))
      (maxSessions [_] (int max-sessions))
      (maxWindow [_] (int max-window))
      (maxFetches [_] (int max-fetches)))))

(defn- build-content
  "The `:content` block (srad/large-networks-bulk-data.md §7.2): the content
  space, the store, the policy, and the capability over the facade's pipes.
  Returns {:content Content :space ReplicatedSpace :bulk SpacePayloads
  :escalate-above n}, or nil without the block."
  [config {:keys [^AgentSpaces$GroupContext group]} context ^GroupRuntime runtime ^PeerIdentity identity
   authorizer ^CborCodec codec]
  (when-let [content-config (let [c (:content config)] (cond (map? c) c (true? c) {} :else nil))]
    ;; `start` switches discovery on whenever :content is set, so the facade's group holds
    ;; the capability runtime the swarm registers with.
    (let [{:keys [space escalate-above holding-lease] :or {space "content" escalate-above "4MiB" holding-lease "5m"}} content-config
          content-space (build-space context {:name space :settle "200ms"})
          store (content-store (:store content-config) (get-in config [:group :name]) codec (clock-of config))
          builder (-> (Content/builder (.pipes group) runtime content-space (.peerId identity))
                      (.codec codec)
                      (.store store)
                      (.blocks ^BlockExchange (:blocks context))
                      (.policy (content-policy content-config))
                      (.holdingLease (core/lease holding-lease)))]
      (when-let [ring (:key-ring context)] (.keyRing ^Content$Builder builder ring))
      (when authorizer (.authorizer ^Content$Builder builder authorizer))
      ;; The members' content-swarm advertisements, read local-first from the group's discovery: whether a
      ;; member speaks the tree exchange (PD-X-01), its PDT level (P2-F-05), and whether the group seals
      ;; (PD-P-03). Without them the swarm sends no tree request, so a PDT value too large to ride inline
      ;; on its head never arrived (2026-11-09).
      (when-let [^DiscoveryService discovery (:discovery context)]
        (.discovery ^Content$Builder builder discovery))
      ;; `:store`: a content store's swarm advertises pdt = "2" (P2-S-01, P2-F-05)
      (when (:store config) (.pdtLevel ^Content$Builder builder (int Content/PDT_LEVEL)))
      ;; `:pdt`: the persistent data trees' node store serves and fetches trees (PD-X-03, PD-C-01).
      (when-let [tree-store (:tree-store context)] (.treeStore ^Content$Builder builder ^TreeStore tree-store))
      (let [content (.build ^Content$Builder builder)]
        ;; SPEC §6.1a.5 (v0.1.32): the swarm takes the parts documents of this group's large cards
        (when-let [^DiscoveryService discovery (:discovery context)]
          (.spillStore discovery (ContentSpillStore. content)))
        {:content content :space content-space :bulk (SpacePayloads. content)
         :escalate-above (->bytes-size escalate-above)}))))

(defn- build-discovery
  "The group's discovery (SPEC §6.3 and §6.1a.5, v0.1.32; AppCard origin and
  formats, 2026-11-09): the cache's entry bound and byte budget from
  `:ad-cache-max-entries` and `:ad-cache-max-bytes`, each the role's default
  when unset (times four for a rendezvous), and the spill fetch bound from
  `:spill-max-fetch-bytes`."
  ^DiscoveryService [config ^GroupRuntime runtime ^CborCodec codec ^PeerIdentity identity]
  (let [roles (->roles (:roles config))
        {:keys [ad-cache-max-entries ad-cache-max-bytes spill-max-fetch-bytes]} config
        clock (clock-of config)
        cache (AdCache. codec clock
                        (int (or ad-cache-max-entries (DiscoveryService/cacheBoundFor roles)))
                        (long (or ad-cache-max-bytes (DiscoveryService/cacheBytesFor roles))))]
    (cond-> (DiscoveryService. runtime cache codec (.peerId identity))
      spill-max-fetch-bytes (.maxSpillFetchBytes (long spill-max-fetch-bytes)))))

(defn- store-fn
  "A function of `agentspaces.store`, loaded only for a `:store` block (PDT 2
  phase 7, P2-C-04), so a classpath the Clojure CLI cached before
  agentspaces-clj named agentspaces-store still loads this namespace."
  [sym]
  (requiring-resolve (symbol "agentspaces.store" (name sym))))

(defn- build-pdt
  "The `:pdt` block (srad/agentspaces-pdt.md §7.2, PD-C-01): the ref space and
  the `Pdt` facade over the node store, built before the content swarm so the
  swarm takes the facade's tree store. Returns {:pdt Pdt :space ReplicatedSpace
  :space-name s}, or nil without the block."
  [config context]
  (when-let [pdt-config (let [c (:pdt config)] (cond (map? c) c (true? c) {} :else nil))]
    (let [space-name (or (:space pdt-config) "pdt")
          ref-space (build-space context {:name space-name :settle "150ms"})]
      {:pdt (pdt/build pdt-config ref-space (get-in config [:group :name]) (:identity context) (:discovery context))
       :space ref-space
       :space-name space-name})))

;; ------------------------------------------------- facade and capabilities

(defn- build-facade
  "The AgentSpaces facade over this peer's one group (the starter's shape):
  agents bind through it, typed clients resolve from it, and the
  capabilities the annotations need are registered on it. Present always;
  cheap when unused. `start` adds the spaces once the content swarm, which
  needs the facade's pipes, exists."
  [config ^PeerIdentity identity agents ^GroupRuntime runtime discovery]
  (let [facade (AgentSpaces. identity (clock-of config)
                             (reify AgentIdentityFactory
                               (identityFor [_ agent-name] (agents agent-name))))
        _ (when-let [reg (:schema-registry config)] (.schemaRegistry facade ^SchemaRegistry reg))
        group-name (get-in config [:group :name])
        ^AgentSpaces$GroupContext group (.register facade group-name (.id runtime) runtime discovery)]
    ;; srad/agentspaces-event-loop.md §10.33: what the starter sets on each group's binder, set here too, so a
    ;; defagent's verb leases meet the TTL floor (EL-E-03) and :watchdog {:hold-limit} stops a hung handler's renewal
    (when-let [floor (::ttl-floor config)]
      (.ttlFloor (.binder group) ^TtlFloor floor))
    (when-let [limit (get-in config [:watchdog :hold-limit])]
      (.holdLimit (.binder group) (core/duration limit)))
    (when discovery
      (.capabilities group (CapabilityRuntime. runtime discovery identity)))
    {:facade facade :group group}))

(defn- ->peer-ids ^java.util.List [members]
  (mapv #(core/peer-id %) members))

(defn- build-capabilities
  "The `:capabilities` block, each key one layer-4 service registered on the
  facade's group so `agents/bind!` finds it and the typed clients resolve:

    :vote      {:space \"votes\"}                 VoteCapability over that space
    :aggregate true                              PushSumAggregate
    :ordered   {:space \"orders\" :members [peer-ids] :seed 1}
                                                 the Raft log over the members and
                                                 the ORDERED take coordinator on that space
    :semantic  true                              SemanticDiscovery (hashing embedder)
    :learn     true                              GossipLearning (weight averaging)
    :learn     {:metrics \"metrics\" :metrics-lease \"1h\"}
                                                 the same, writing each `end-epoch!`
                                                 evaluation into that space (default
                                                 lease 1h); without it `end-epoch!` throws

  Returns a map of the provider instances by key. The vote capability
  counts and casts under the profile's authorizer, so a `:vote` grant is
  enforced as in the starter. `start` switches discovery on whenever
  `:capabilities` is set."
  [{:keys [capabilities] :as config} {:keys [^AgentSpaces$GroupContext group]}
   ^GroupRuntime runtime ^PeerIdentity identity ^Authorizer authorizer discovery ^CborCodec codec
   agent-name spaces]
  (when (seq capabilities)
    (let [pipes (.pipes group)
          clock (clock-of config)
          space-named (fn [k space-name]
                        (or (get spaces space-name)
                            (throw (ex-info (str ":capabilities " k " names a space this peer"
                                                 " does not register")
                                            {:space space-name :spaces (keys spaces)}))))
          space-of (fn [k] (space-named k (get-in capabilities [k :space])))
          vote (when (:vote capabilities)
                 (let [^ReplicatedSpace votes (space-of :vote)
                       v (VoteCapability. votes (.agent identity ^String agent-name) (.peerId identity) clock
                                          VoteCapability/ANY_AUTHENTICATED_ISSUER authorizer)]
                   (.vote group ^String (get-in capabilities [:vote :space]) v)
                   v))
          aggregate (when (:aggregate capabilities)
                      (let [a (PushSumAggregate. pipes (.sampler runtime) (.peerId identity) codec clock)]
                        (.provide group a)
                        a))
          ordered (when (:ordered capabilities)
                    (let [{:keys [space members seed] :or {seed 1}} (:ordered capabilities)
                          ^ReplicatedSpace target (space-of :ordered)
                          o (OrderedTakes/over pipes codec identity ^String agent-name
                                               (->peer-ids members) clock (long seed) target)]
                      (.ordered group ^String space o)
                      o))
          semantic (when (:semantic capabilities)
                     (let [s (SemanticDiscovery. pipes runtime discovery (.peerId identity) codec clock (HashingEmbedder.))]
                       (.provide group s)
                       s))
          learn (when-let [learn-config (:learn capabilities)]
                  (let [{:keys [metrics metrics-lease] :or {metrics-lease "1h"}}
                        (if (map? learn-config) learn-config {})
                        l (if metrics
                            (GossipLearning.
                             (-> ^GossipLearner$Builder
                                 (GossipLearner/builder pipes (.sampler runtime) (.peerId identity)
                                                        codec clock WeightAveraging/INSTANCE)
                                 (.metrics ^ReplicatedSpace (space-named :learn metrics)
                                           (core/lease metrics-lease))
                                 (.build)))
                            (GossipLearning. pipes (.sampler runtime) (.peerId identity) codec clock))]
                    (.provide group l)
                    l))]
      (cond-> {}
        vote (assoc :vote vote)
        aggregate (assoc :aggregate aggregate)
        ordered (assoc :ordered ordered)
        semantic (assoc :semantic semantic)
        learn (assoc :learn learn)))))

;; ---------------------------------------------------------------- start

(defn- card-refresher
  "Re-publishes every bound card and capability advertisement each `period`
  (the starter's AgentSpacesLifecycle), so neither lapses at the 15-minute
  card TTL. One one-shot at a time on the node's time source, re-armed after
  each run (srad/agentspaces-event-loop.md EL-T-12, EL-T-13, EL-X-03): no
  thread of its own, no fixed rate, and VirtualTime drives it in a test.
  Returns an AutoCloseable that `stop!` closes; deref it for {:running
  :refreshes}. A failed refresh is logged and the next one is armed."
  [^AgentSpaces facade ^TimeSource time ^Duration period]
  (let [running (atom true)
        refreshes (atom 0)
        task (atom nil)
        arm (fn arm []
              (locking running
                (when @running
                  (reset! task
                          (.schedule time period
                                     ^Runnable (fn []
                                                 (try (.refreshCards facade)
                                                      (swap! refreshes inc)
                                                      (catch RuntimeException e
                                                        (.log log java.lang.System$Logger$Level/WARNING
                                                              "card refresh failed" ^Throwable e))
                                                      (finally (arm)))))))))]
    (arm)
    (reify
      java.lang.AutoCloseable
      (close [_]
        (locking running
          (reset! running false)
          (when-let [^ai.badmonkey.agentspaces.common.time.TimeSource$Scheduled t @task]
            (.cancel t))))
      clojure.lang.IDeref
      (deref [_] {:running @running :refreshes @refreshes}))))

(defn- check-ttls!
  "The TTL floor (srad/agentspaces-event-loop.md EL-E-03, EL-E-04), as the starter
  runs it at start: each configured TTL against its registered default, which
  passes silently; any other value under 60 s warns, or under `:ttl {:strict
  true}` refuses to start, unless `:ttl {:expert-overrides {\"<key>\" \"reason\"}}`
  names its key. The keys are the starter's property names."
  [{:keys [ttl group content]}]
  (let [{:keys [strict expert-overrides]} ttl
        floor (TtlFloor/of (boolean strict)
                           (into {} (map (fn [[k v]] [(name k) (str v)])) expert-overrides))
        member-ttl (:ttl (membership-tuning group))
        holding (when (map? content) (:holding-lease content))]
    (.check floor "agentspaces.membership.member-ttl"
            (if member-ttl (core/duration member-ttl) GroupMembership/MEMBER_TTL_FLOOR)
            GroupMembership/MEMBER_TTL_FLOOR)
    (when holding
      (.check floor "agentspaces.content.holding-lease" (core/duration holding) (Duration/ofMinutes 5)))
    floor))

(defn start
  "Starts one peer and returns the system map {:identity :node :runtime
  :spaces :authorizer :blocks :discovery :founding :profile :transport
  :channel-auth :facade :group-context :capabilities :card-refresher
  :config}. Config keys, all optional except `:group`; each names the
  starter property it mirrors:

    :capabilities  {:vote {:space ..} :aggregate true
                    :ordered {:space .. :members [..] :seed 1}
                    :semantic true
                    :learn true | {:metrics .. :metrics-lease ..}}: the layer-4 services this
                   peer provides, registered on the facade so agentspaces.agents
                   binds against them and the typed clients resolve
                   (capabilities.*)
    :schema-registry a SchemaRegistry every space and the facade use instead of
                   the default class-name registry, e.g. a NamespaceSchemaRegistry
                   naming records by IRI (schema-registry)
    :agents        true to switch discovery on for agents bound through
                   agentspaces.agents even with no capability
    :card-refresh  how often every bound agent's card and every capability
                   advertisement is re-published, default \"5m\", inside the
                   15-minute card TTL (card-refresh-millis)
    :content       true or {:space \"content\" :escalate-above \"4MiB\"
                    :piece-size \"1MiB\" :seed-mode :auto :holding-lease \"5m\"
                    :max-sessions 16 :max-window 32 :max-fetches 4
                    :upload-bytes-per-day 0
                    :store {:backends [:file] :path .. :quota \"10GiB\" :cache-external false}}:
                   the content swarm (aspace:cap/content-swarm) with its space,
                   store and policy; every application space escalates a payload
                   above :escalate-above to it (agentspaces.content.*,
                   srad/large-networks-bulk-data.md)
    :pdt           true or {:space \"pdt\" :store {:kind :pack :path ..}
                    :inline-delta \"32KiB\" :load-timeout \"10s\" :follow :full
                    :sealing \"none\" :retain {:versions 64 :age \"1h\"}
                    :head-lease \"10m\" :refs {\"name\" {:mode :linear}}}:
                   persistent data trees over the content swarm (switched on
                   when absent) with their ref space; agentspaces.pdt/ref,
                   swap!, and the Clojure collections over PMap, PSet, and
                   PVector (srad/agentspaces-pdt.md appendix C, PD-C-01)
    :store         {:name \"site-a\" :capacity \"2TiB\" :accept-requesters :grant ..}:
                   this peer is a content store that takes pins, holds roots,
                   and answers challenges (agentspaces.store.*; PDT 2 phase 7,
                   P2-C-04); needs :pdt, and its swarm advertises feature
                   level 2. agentspaces.store/policy lists the keys

    :identity      a PeerIdentity to reuse
    :keystore      a directory path for a persistent identity (keystore)
    :bind          \"host:port\" to listen on; omit for a dial-only peer (bind)
    :roles         a set like #{:relay :rendezvous} (roles)
    :tick          the cadence of the deprecated onTick adapters, default \"250ms\"
                   (tick-millis); since 0.7.0 it no longer paces the node, whose
                   loop runs each piece of due work at its own deadline
    :time          the node's TimeSource (default the system's): every builder
                   start makes reads it, so a test passes a VirtualTime and moves
                   protocol time with no real wait (EL-C-06)
    :ttl           {:strict false :expert-overrides {\"<property>\" \"reason\"}}:
                   the TTL floor (agentspaces.ttl.*): a TTL under 60 s warns, or
                   refuses to start when strict, unless an override names it;
                   the floor also judges every bound agent's verb leases
    :watchdog      {:escalation :report|:exit :hold-limit \"5m\"}
                   (agentspaces.watchdog.*): :exit ends the process when the
                   watchdog escalates; :hold-limit stops renewing the take of an
                   ordered handler held past it (off by default)
    :lazy-push         false to gossip with random fan-out only, instead of the
                   self-pruning tree toward members that understand it (default true)
    :peer-ad-interval  how often the self-advertisement is re-flooded, default
                   \"30s\"; newcomers get it directly in between (peer-ad-interval-millis)
    :appcard-level the AppCard level advertised as wire.appcard, 2 by default; 1
                   advertises no hint, so a test builds a mixed fleet (SPEC §6.1a.2)
    :gossip        {:audit true :audit-sessions 4 :audit-budget \"1MiB\"
                    :probe-hash-streams 32}: how members reconcile a space
                   (agentspaces.gossip.*, srad/replication-by-entry.md appendix
                   D). :audit (on by default) advertises wire.ae=2 and audits
                   a space by its fingerprinted trie toward members that also
                   advertise it (SPEC annex I.6), fetching only the entries
                   that differ; off, the peer reconciles as a 0.6.0 member
                   does. :audit-sessions is 1 to 4 per asker, :audit-budget the
                   bytes each answer may hold (4KiB to 4MiB), and
                   :probe-hash-streams how many streams a probe hashes one by
                   one (0 to 256). An unknown key refuses at start
    :space         {:horizon :per-entry :renew-shortening-log true}
                   (agentspaces.space.*). :horizon :per-entry (the default)
                   advertises wire.horizon=1, so a space whose whole view
                   advertises it forgets a withdrawn entry by the entry's own
                   lease, no sooner than its expiry plus the clock-drift
                   bound (SPEC §7.3); :legacy keeps 2 x maxLease. Set :legacy
                   on a peer that renews for an identity another peer renews
                   for at the same time. :renew-shortening-log logs, once per
                   space, the first renewal asking for less than the lease has
                   left (such a renewal changes nothing, see
                   agentspaces.space/renew!). :caught-up-standing (true by
                   default, agentspaces.space.caught-up.standing) advertises
                   space.standing=1 and, per group, space.catching naming the
                   spaces still catching up, so members count this peer's
                   covers only once it has caught up itself (SPEC §7.3);
                   false advertises neither. An unknown key refuses at start
    :ad-cache-max-entries, :ad-cache-max-bytes  the advertisement cache's two
                   bounds, by default 8192 and 33554432 (times four on a
                   rendezvous) (discovery.cache.max-entries, .max-bytes)
    :spill-max-fetch-bytes  the largest parts document resolve-card fetches,
                   default 16777216 (discovery.spill.max-fetch-bytes)
    :security      {:profile :dev-local|:mtls|:mtls-oidc|:zero-trust
                    :grants {:raft-voter [peer ..] :raft-client [..]
                             :directive-issuer [..]
                             :connector-serve [..] :connector-invoke [..]
                             :key-holder [..] :key-rotator [..]
                             :space-write [..] :space-take [..]
                             :vote [..] :model-serve [..] :content-fetch [..]}
                    :authorizer <Authorizer>      ; required under the OIDC profiles
                    :token \"<jwt>\"                ; this node's aspace:oidc hint
                    :on-credential-hints (fn [peer-id hints])}
                   (security.profile, security.grants.*, security.oidc.token).
                   The profile picks the transport and channel-auth defaults
                   like the starter: :dev-local is tcp + session, :mtls is
                   tls + attested, :mtls-oidc tls + attested, :zero-trust
                   tls + signed. Absent :security means :dev-local.
    :transport     :tcp or :tls (identity-endorsed channel certificates,
                   spec 5.6), or a Transport instance; overrides the profile
                   (transport.tls.enabled)
    :channel-auth  :signed, :attested or :session (unsigned frames over authenticated
                   channels); overrides the profile (transport.channel-auth)
    :tls           {:key-store .. :key-store-password .. :trust-store ..
                    :trust-store-password .. :crls [..] :revocation-strict}
                   enterprise-CA mode when :trust-store is set
                   (transport.tls.*)
    :require-attestation  frames must arrive on a channel attested for
                   their sender; pair with :transport :tls (node builder)
    :multicast     true or {:group \"239.255.42.99:7787\" :interval \"60s\"},
                   the LAN bootstrap beacon, also asked as a join locator
                   (multicast.*)
    :revocation-validator  a RevocationRegistry.RevocationValidator
    :agent-keys    :peer (default) or :subordinate: each agent gets a renewing,
                   peer-certified key (identity.agent-keys, v0.1.13)
    :agent-keystore  a directory persisting subordinate agent keys
                   (identity.agent-keystore)
    :agent-certificate-ttl  each agent certificate's lifetime, default \"24h\"
                   (identity.agent-certificate-ttl)
    :group         {:name          the group name (groups[].name)
                    :founding      literal-id string every member derives the
                                   same GroupId from (founding); default :name
                    :policy        :open (default) or :invite: the membership
                                   policy of a derived or founded group; under
                                   :invite the founder's credentials admit
                                   (groups[].membership)
                    :founder       the PeerId whose credentials admit to an
                                   :invite group derived from :founding; default
                                   this peer (groups[].founder)
                    :join-credential  the credential this peer presents, from
                                   JoinCredentials.issue on the founder, sent as
                                   the aspace:join hint (groups[].join-credential)
                    :join          \"aspace://<id>\": fetch and verify the
                                   founding document through the bootstrap
                                   chain (join)
                    :join-timeout  default \"10s\" (join-timeout-millis)
                    :found         true to found a self-certifying group with
                                   this identity, or a SignedGroupAdvertisement
                                   to join with; see `found-group`
                    :seeds         [\"host:port\" ..] (seeds)
                    :locators      [BeaconLocator ..] asked after the seeds, in
                                   order (the starter's BeaconLocator beans)
                    :bootstrap     {:require false :refresh-min .. :refresh-max ..
                                    :trace false :first-wins false :timeout \"3s\"}:
                                   the chain's LocatePolicy and shape (bootstrap.*)
                    :membership-tuning  {:ttl \"45s\" :probe \"2s\" :indirect 2}, the
                                   SWIM settings (:membership is a deprecated alias)
                    :content-key   32 bytes, their Base64, or a GroupKey;
                                   encrypts every space (content-key)
                    :content-key-rotation  {:rotate-every :cutover-delay
                                   :writer-grace}: tunes the key-wrap that
                                   runs over the group's ring whenever
                                   :content-key is set (members follow
                                   rotations either way); :rotate-every rotates
                                   on a schedule (needs the founder or a
                                   :key-rotator grant); needs :content-key
                                   (groups[].content-key-rotation, v0.1.13)
                    :advertise     true publishes each space's advertisement
                                   through a DiscoveryService (starter default)
                    :agent         the local agent name spaces write as (\"clj\";
                                   the starter's is \"app\")
                    :spaces [{:name :strategy :settle :bid-fn
                              :admission :group|:allowlist|:credential|:authorizer
                              :allowed-agents [\"<peerId>/<name>\" ..]
                              :credential-issuer <peer id>   ; default this node
                              :max-lease :founder-lease :tag-shard} ..]}
                   (spaces[].strategy, settle-window-millis, admission,
                   allowed-agents, credential-issuer)

  Every space rides one BlockExchange per group, so bulk payloads travel
  content-addressed as under the starter. Seeds accept \"host:port\" (scheme
  follows the effective transport) or an explicit \"tls://\" / \"tcp://\"."
  [{:keys [bind tick tls group multicast card-refresh] :or {tick "250ms" card-refresh "5m"} :as config}]
  (validate-group group multicast)
  (when (and (:store config) (not (:pdt config)))
    (throw (ex-info "a :store needs :pdt, the persistent data trees it holds roots of" {:keys (keys config)})))
  (let [config (if (and (:pdt config) (not (:content config))) (assoc config :content true) config)
        store-policy (when-let [store (:store config)] ((store-fn 'policy) store))
        config (assoc config ::ttl-floor (check-ttls! config))
        identity (->identity config)
        {:keys [transport channel-auth profile] :as posture} (posture config)
        node (build-node config posture identity)
        ;; the node's time source is every builder's from here on (EL-C-06)
        config (assoc config ::time (.time node))
        transport-instance (->transport transport identity tls)]
    (when-let [token (get-in config [:security :token])]
      (.credentialHint node JoinCredentials/OIDC_HINT_KEY token))
    (when (and (= :tls transport) (not (:require-attestation config)))
      ;; Plain TCP stays available for dialing peers that advertise it, except on a node that
      ;; requires attestation: such a node registers attesting bindings alone (spec 5.6, v0.1.19),
      ;; and would refuse the tcp binding at registration.
      (.transport node (TcpTransport.)))
    (if bind
      (.listen node transport-instance bind)
      (.transport node transport-instance))
    (let [[^GroupRuntime runtime founding] (join-group node identity group multicast)
          authorizer (->authorizer config posture runtime identity)
          codec (CborCodec/defaultCodec)
          blocks (BlockExchange. runtime codec)
          discovery (when (or (:advertise group) (:content-key group)
                              (:content-key-rotation group) (:capabilities config)
                              (:agents config) (:content config))
                      (build-discovery config runtime codec identity))
          agents (agent-identities config identity)
          ring (content-key-ring config group runtime codec)
          key-wrap (start-key-wrap config group runtime identity ring authorizer discovery codec)
          agent-name (or (:agent group) "clj")
          context {:runtime runtime :identity identity
                   :agent-name agent-name
                   :blocks blocks :discovery discovery
                   :key-ring ring
                   :authorizer authorizer
                   :schema-registry (:schema-registry config)}
          ;; The facade first, with no spaces yet: the content swarm needs its pipes and
          ;; every application space needs the swarm as its escalation seam (LB-E-02).
          facade (build-facade config identity agents runtime discovery)
          pdt (build-pdt config context)
          context (cond-> context pdt (assoc :tree-store (.treeStore ^ai.badmonkey.agentspaces.pdt.Pdt (:pdt pdt))))
          content (build-content config facade context runtime identity authorizer codec)
          context (cond-> context
                    content (assoc :bulk (:bulk content) :escalate-above (:escalate-above content)))
          spaces (into {}
                       (map (fn [space-config]
                              [(:name space-config) (build-space context space-config)]))
                       (:spaces group))]
      (doseq [[space-name ^ReplicatedSpace s] spaces]
        (.space ^AgentSpaces$GroupContext (:group facade) ^String space-name s
                (.agent identity ^String agent-name)))
      (let [capabilities (build-capabilities config facade runtime identity authorizer discovery codec
                                             agent-name spaces)
            capabilities (if content
                           (do (.provide ^AgentSpaces$GroupContext (:group facade) ^Content (:content content))
                               (assoc capabilities :content (:content content)))
                           capabilities)
            pdt-tick (when pdt (pdt/attach! (:pdt pdt) (:content content) runtime))
            store (when store-policy
                    ((store-fn 'start!) {:policy store-policy :name (get-in config [:store :name]) :pdt (:pdt pdt)
                                         :discovery discovery :identity identity :authorizer authorizer
                                         :runtime runtime}))]
        (.startTicking node (core/duration tick))
        {:identity identity :node node :runtime runtime :spaces spaces
         :authorizer authorizer :blocks blocks :discovery discovery :founding founding
         :profile profile :transport transport-instance :channel-auth channel-auth
         :agents agents :key-ring ring :key-wrap key-wrap
         :facade (:facade facade) :group-context (:group facade)
         :capabilities capabilities
         :card-refresher (card-refresher (:facade facade) (.time node) (core/duration card-refresh))
         :content (:content content) :content-space (:space content)
         :pdt (:pdt pdt) :pdt-space (:space pdt) :pdt-space-name (:space-name pdt)
         :pdt-tick pdt-tick :pdt-refs (when pdt (atom {}))
         :store (:store store) :store-tick (:tick store) :agent-name agent-name
         :config config}))))

;; ---------------------------------------------------------------- system

(defn space
  "A space of a started system, by name."
  [system space-name]
  (or (get-in system [:spaces space-name])
      (throw (ex-info "no such space" {:name space-name
                                       :known (keys (:spaces system))}))))

(defn peer-id
  "The PeerId of a started system."
  ^PeerId [system]
  (.peerId ^PeerIdentity (:identity system)))

(defn writer
  "The AgentId a started system's spaces write as (its identity plus the
  group's `:agent` name, \"clj\" by default): what an allowlist or a
  `grant!` on another peer names."
  ^AgentId [system]
  (.agent ^PeerIdentity (:identity system)
          (or (get-in system [:config :group :agent]) "clj")))

(defn agent
  "The AgentIdentity `:agent-keys` gives an agent name (SPEC 4.2, v0.1.13):
  peer-signed by default, or a renewing key of its own under :subordinate.
  Pass it to `agentspaces.space/as` to act as that agent.

      (space/write! (space/as (fleet/space sys \"tasks\") (fleet/agent sys \"planner\"))
                    TaskEntry {:topic \"t\" :priority 1})"
  ^AgentIdentity [system agent-name]
  ((:agents system) agent-name))

(def ^:private reasons
  {:key-compromise CredentialRevocation/KEY_COMPROMISE :retired CredentialRevocation/RETIRED
   :superseded CredentialRevocation/SUPERSEDED :privilege-withdrawn CredentialRevocation/PRIVILEGE_WITHDRAWN
   :unspecified CredentialRevocation/UNSPECIFIED})

(defn- ->instant ^Instant [t]
  (cond
    (nil? t) nil
    (instance? Instant t) t
    (string? t) (Instant/parse t)
    :else (throw (ex-info ":effective-from must be an Instant or an ISO-8601 string"
                          {:effective-from t}))))

(defn- x509-leaf-target ^CredentialRevocation$Target [certificate]
  (if (instance? X509Certificate certificate)
    (let [^X509Certificate cert certificate]
      (CredentialRevocation$Target/x509Leaf (.getName (.getIssuerX500Principal cert))
                                            (.toString (.getSerialNumber cert) 16)
                                            (Digests/sha256 (.getEncoded cert))))
    (throw (ex-info ":x509-leaf revocation needs :certificate, an X509Certificate"
                    {:certificate certificate}))))

(defn revoke!
  "Revokes something certified in the system's group (SPEC 5.6, v0.1.13).
  Returns the revocation, or nil when this peer lacks the authority:

      (fleet/revoke! sys {:kind :peer :peer \"z...\" :reason \"compromised\"})  ; founder
      (fleet/revoke! sys {:kind :agent :agent \"z.../planner\" :reason :retired
                          :effective-from \"2026-10-01T00:00:00Z\"})
      (fleet/revoke! sys {:kind :agent-key :agent \"z.../planner\" :key <32 bytes>
                          :reason :key-compromise})
      (fleet/revoke! sys {:kind :x509-leaf :certificate <X509Certificate>
                          :reason :key-compromise})                       ; founder
      (fleet/revoke! sys {:kind :join-credential :credential \"<base64>\"})

  An agent and its keys are revocable by its own peer or the founder; a peer,
  an X.509 leaf (named by issuer DN, hex serial, and the SHA-256 of its DER,
  all derived from `:certificate`), and a join credential by the founder.
  `:reason` is one of :key-compromise, :retired, :superseded,
  :privilege-withdrawn, :unspecified (default). `:effective-from` (an Instant
  or ISO-8601 string, no later than now; default now) applies to :agent,
  :agent-key, and :x509-leaf: under a non-compromise reason, signatures made
  before it keep verifying (the freeze rule)."
  [system {:keys [kind peer agent key credential certificate reason effective-from]
           :or {reason :unspecified}}]
  (let [^GroupRuntime runtime (:runtime system)
        why (if (keyword? reason)
              (or (get reasons reason) (throw (ex-info "unknown revocation reason" {:reason reason})))
              (str reason))
        from (->instant effective-from)]
    (-> (case kind
          :peer (.revoke runtime (core/peer-id peer) ^String why)
          :agent (.revoke runtime (CredentialRevocation$Target/agent (core/agent-id agent))
                          ^String why from)
          :agent-key (.revoke runtime (CredentialRevocation$Target/agentKey
                                       (core/agent-id agent) (Digests/sha256 ^bytes key))
                              ^String why from)
          :x509-leaf (.revoke runtime (x509-leaf-target certificate) ^String why from)
          :join-credential (.revokeJoinCredential runtime ^String credential why)
          (throw (ex-info "unknown revocation kind" {:kind kind})))
        (.orElse nil))))

(defn revoked?
  "Whether the system's group refuses an agent (or, given a PeerId-like
  value, a peer) at any time (SPEC 5.6, v0.1.13)."
  [system who]
  (let [view (.revocationView ^GroupRuntime (:runtime system))]
    (if (and (string? who) (not (str/includes? who "/")))
      (.revoked view (core/peer-id who))
      (.revoked view (core/agent-id who) nil))))

(defn rotate-content-key!
  "Rotates the group's content key now (SPEC 11a.3, v0.1.13), cutting over
  after `cutover-delay` (default two gossip periods plus 30s, as the starter,
  so the new epoch reaches every member before writers switch); needs the
  group's `:content-key` and the founder or a :key-rotator grant. Without a
  `:keystore` the rotated ring lives only in memory, which is logged as a
  warning. Returns the new epoch."
  ([system]
   (rotate-content-key! system
                        (-> (.period (.gossip (.advertisement ^GroupRuntime (:runtime system))))
                            (.multipliedBy 2)
                            (.plusSeconds 30))))
  ([system cutover-delay]
   (let [^GroupKeyDistributor keys (or (:key-wrap system)
                                       (throw (ex-info (str "rotate-content-key! needs the group's"
                                                            " :content-key")
                                                       {})))
         epoch (.rotate keys ^PeerIdentity (:identity system)
                        (.plus (.instant (.time ^PeerNode (:node system))) (core/duration cutover-delay)))]
     (when-not (get-in system [:config :keystore])
       (.log log java.lang.System$Logger$Level/WARNING
             ^String (str "rotated the content key of group '" (get-in system [:config :group :name])
                          "' to epoch " epoch " with no :keystore: the ring is held in memory"
                          " only and is lost on restart")))
     epoch)))

(defn group-uri
  "The joined group's \"aspace://<id>\" URI, which another peer can `:join`."
  [system]
  (.id (.advertisement ^GroupRuntime (:runtime system))))

(defn- health-map [^ai.badmonkey.agentspaces.peering.node.NodeLoop$Health h]
  {:state (keyword (.toLowerCase (.name (.state h)))) :reasons (vec (.reasons h))})

(defn loop-health
  "The node loop's health as its watchdog judges it (srad/agentspaces-event-loop.md
  EL-H-08, EL-H-14): {:state :ok|:degraded|:down :reasons [..]}. A host with a
  liveness probe reports :down as not live, as the starter's LoopLiveness does;
  one with none starts with `:watchdog {:escalation :exit}`."
  [{:keys [^PeerNode node]}]
  (health-map (.loopHealth node)))

(defn on-loop-health!
  "Calls (f health-map) on each change of `loop-health`. It runs on the loop's or
  the watchdog's thread and must be quick."
  [{:keys [^PeerNode node]} f]
  (.onLoopHealth node (reify java.util.function.Consumer
                        (accept [_ h] (f (health-map h))))))

(defn stop!
  "Closes the system's card refresher, spaces and node. Idempotent enough
  for shutdown hooks."
  [{:keys [^PeerNode node spaces ^Content content ^ReplicatedSpace content-space
           ^java.lang.AutoCloseable card-refresher pdt pdt-tick ^ReplicatedSpace pdt-space store store-tick]}]
  (when card-refresher
    (try (.close card-refresher) (catch Exception _)))
  (when store
    ((store-fn 'close!) {:store store :tick store-tick}))
  (when pdt
    (pdt/close! pdt pdt-tick))
  (when pdt-space
    (try (.close pdt-space) (catch Exception _)))
  (when content
    (try (.close content) (catch Exception _)))
  (when content-space
    (try (.close content-space) (catch Exception _)))
  (doseq [^ReplicatedSpace s (vals spaces)]
    (try (.close s) (catch Exception _)))
  (when node
    (try (.close node) (catch Exception _)))
  nil)
