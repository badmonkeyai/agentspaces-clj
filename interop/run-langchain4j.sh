#!/usr/bin/env bash
# Message parts through the LangChain4j library, by Java interop (srad/agentspaces-springai-agent.md sections 10.14 and 10.15).
# The alias is given here, so the library's deps.edn, its default classpath and its :test run stay framework-free.
set -euo pipefail
cd "$(dirname "$0")/.."
exec clojure -Sdeps '{:aliases {:langchain4j {:extra-paths ["interop"] :extra-deps {ai.badmonkey.agentspaces/agentspaces-langchain4j {:mvn/version "0.8.0-SNAPSHOT"}}}}}' \
    -M:langchain4j -e "(require 'clojure.test 'agentspaces.langchain4j-interop-test) (let [r (clojure.test/run-tests 'agentspaces.langchain4j-interop-test)] (shutdown-agents) (System/exit (if (zero? (+ (:fail r) (:error r))) 0 1)))"
