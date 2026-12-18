# agentspaces-clj changelog

What changed in the bindings, newest first. The Java core's history is in
the root `CHANGELOG.md` of the AgentSpaces workspace.

## Unreleased: 0.8.0

- **Caught-up step 2** (SPEC §7.3, Standing; srad/replica-caught-up.md §3.5, §19): the `:space` block takes `:caught-up-standing` (true by default, Java's `agentspaces.space.caught-up.standing`), forwarded to `PeerNode.Builder.caughtUpStanding`; false advertises neither `space.standing` nor `space.catching`. The rule, the hints and the fallback are the Java core's. Test: `fleet_test.clj` (the replication-hints test), red with the forwarding removed.
- **The replica caught-up signal** (SPEC §7.3; srad/replica-caught-up.md §5): `space/replica-state` (`:catching-up` or `:caught-up`), `space/replica-status` (a map with `:reason` `:local`, `:pending`, `:covered`, `:alone` or `:ceiling`, `:since`, `:covers`, `:holders` and `:detail`), `space/on-caught-up` (one-shot, at once when already caught up; returns its remover), `space/on-replica-state` and `space/await-caught-up` (true or false, never a throw on a timeout). They forward to the Java `Space` methods, so a ReplicatedSpace from `fleet/start` reports the core's rule and evidence; a LocalSpace is caught up. Tests: two in `space_test.clj`, each red with its forwarding removed.
- **`agentspaces.models` and `agentspaces.sessions`** (srad/agentspaces-springai-agent.md §10.15): the fleet model service and the shared session log as data, with no model framework. Messages and replies are maps, and a reply goes back into the next call as it came, reasoning and provider signature included; `sessions/chat!` sends a session's history and appends the turn under the Java stores' lock. `deps.edn` gains `agentspaces-model-wire`. Tests: `models_test.clj`, and `interop/run-langchain4j.sh` against LangChain4j's own model server and store, both ways.
- **`models/stream`**: a streamed call with `:on-text`, `:on-thinking` and `:on-restart`, a restart when another server takes the request, and a cancel at the timeout.

## 0.7.0 (on Clojars 2026-11-30): replication by entry

The bindings follow the core's replication-by-entry work
(srad/replication-by-entry.md, RE-L-04, SPEC v0.1.35). Three new tests.

- **Renewal never shortens.** `space/renew!` now documents the SPEC §7.2
  rule the core enforces: the new expiry is the later of the current one and
  now plus the extension. A renewal for less than the lease has left succeeds
  and changes nothing, and the space counts it. To end an entry sooner,
  `cancel!` it; to keep it with a shorter lease, cancel it and write it
  again. `space/local` takes `:renew-shortening-log false` to stop the one
  log line such a renewal writes.
- **The replication settings.** `fleet/start` takes `:gossip {:audit
  :audit-sessions :audit-budget :probe-hash-streams}` and `:space {:horizon
  :renew-shortening-log}`, the starter's `agentspaces.gossip.*` and
  `agentspaces.space.*`. The defaults advertise `wire.ae=2` (the audit) and
  `wire.horizon=1` (the per-entry horizon). An unknown key refuses at start
  and names the keys the block takes.

## 0.6.0 (on Clojars 2026-11-11)

The bindings move to version 0.6.0 with the AgentSpaces core and build on
its 0.6.0 Java libraries.

PDT 2 phase 7 (srad/agentspaces-pdt2.md, P2-C-04) adds texts and content
stores to `agentspaces.pdt`. Eighty-four tests, three of them new.

- **Texts.** `(pdt/ref system "notes" :text)` is a map whose values are
  texts that merge (`PText`). `pdt/text` makes one under this peer's
  replica, and `pdt/insert` and `pdt/delete` edit it. Two peers' edits of
  one text meet in the union of their characters. The heads are version 2.
- **Pins and challenges.** `pdt/store-pin!` asks the group's content
  stores to hold a root and writes a pin this peer signs.
  `pdt/store-status` lists the stores' receipts for a root, and
  `pdt/challenge!` returns a future of a possession challenge's outcome.
  `fleet/start` now gives the facade the peer's identity and the group's
  discovery, which pins need, and takes `:pdt {:challenge-deadline "2s"}`.
- **A store peer.** `:store {:name :capacity :accept-requesters ..}` makes
  the peer a content store, as `agentspaces.store.*` does in Spring
  (`agentspaces.store/policy` lists the keys). The peer's content swarm then
  advertises feature level 2. A `:store` without `:pdt` or `:capacity`
  refuses to start and names the key. `deps.edn` gains `agentspaces-store`,
  and `fleet/start` loads `agentspaces.store` only for a `:store`, so a
  classpath the Clojure CLI cached before this release still loads.
- **DataScript.** `datascript-conn` stays in `agentspaces-datascript`, as
  decision 1 of the design places it, so these bindings pin no DataScript.

## 0.5.0 (on Clojars 2026-11-01)

Parity with the Spring starter at AgentSpaces 0.5.0, from the review
`reviews/review-110226-deadcode-parity.md` §4 (items C1 to C5, §4.3, §4.4).
Seventy tests, five of them new (`agentspaces.fleet-parity-test`).

- **The `:vote` grant is enforced (C1).** `fleet/start` builds the
  `VoteCapability` with `ANY_AUTHENTICATED_ISSUER` and the profile's
  authorizer, as the starter does, so a peer the `:vote` grant leaves out is
  refused when it casts and its ballot never counts.
- **Cards refresh (C2).** A daemon scheduler re-publishes every bound
  agent's card and every capability advertisement each `:card-refresh`
  (default `"5m"`, the starter's `card-refresh-millis`), inside the
  fifteen-minute TTL; `fleet/stop!` shuts it down. The system map carries
  it as `:card-refresher`.
- **The bootstrap chain (C3).** Every join goes through a `BootstrapChain`
  over the `:seeds`, the new `:locators` (`BeaconLocator` instances, in
  order), and the multicast beacon when `:multicast` is on, with the
  `LocatePolicy` from the new `:bootstrap {:require :refresh-min
  :refresh-max :trace :first-wins :timeout}`. A `:join` is refused only when
  the chain has nothing to ask, and the message names `:seeds`,
  `:locators`, and `:multicast`. A timeout's `ex-info` carries the
  `FoundingTimeoutException`'s `:locates`, `:dialed`, `:connected`, and
  `:message`, plus the advice that a group started from a `:founding` text
  cannot be joined by id when a connected seed served nothing. `:join`
  accepts the bare id as well as the `aspace://` URI.
- **Join credentials and policy (C4).** `:join-credential` becomes the
  `aspace:join` hint on every join; `:policy #{:open :invite}` and
  `:founder` on the group map build the advertisement as the starter's
  `membership` and `founder` do; a credential without a founder on a
  derived invite group is refused. The SWIM tuning map is
  `:membership-tuning`; `:membership` stays as a deprecated alias that logs
  one warning per process.
- **Votes and grants (C5).** `vote/on-decision!` takes `{:lease :renew}`
  and renews its subscription at half-life until closed. The grants map
  gains `:raft-client`, `:connector-invoke`, and `:content-fetch`, so all
  twelve operations of `Authorizer.Operation` are reachable. The writer
  agent stays `"clj"`; the README documents that the starter's is `"app"`
  and how to set it.
- **Dead code.** `build-facade` loses its unused codec parameter and empty
  spaces loop; the discovery checks that `start` had already made
  unreachable, the duplicate `CapabilityPipes`/`CapabilityRuntime` import,
  the orphaned section headers, and the twice-computed agent name are gone;
  `->group-id` parses the id itself instead of through `PeerId`; the
  `agents/bind!` refusal now describes the one case the facade leaves it
  (an object with no agent annotations).
- **Docs.** The README states once that 0.5.0 is not yet on Clojars, names
  SPEC v0.1.23 and the 0.5.0 coordinate, lists eleven namespaces with
  `agentspaces.content`, the twelve grant operations, `:session` as the
  `:dev-local` channel auth and as a `:channel-auth` value, every top-level
  and group key, and the test count; new sections cover `:locators`,
  `:bootstrap`, `:policy`, `:founder`, `:join-credential`,
  `:membership-tuning`, and `:card-refresh`. The `space` and `agents`
  docstrings name `:agentspaces/taken` and `reviews/L3L4-COVERAGE.md`.

## 0.4.0 and earlier

See the root `CHANGELOG.md` and `RELEASES.md` of the AgentSpaces workspace.
