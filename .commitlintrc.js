// Scopes name a feature, not a package. Tests take the scope of the feature
// they test.
const scopes = [
  "admin", // operator API: databases, tokens, limits, restore, undelete, purge
  "auth", // token signing, verification and the signing key
  "backup", // replication, compaction, restore, node recovery, backup state
  "deploy", // deploy/linux
  "deps", // dependency updates
  "dev", // tooling, CI, Makefile, test harnesses
  "docs", // README and other documentation
  "engine", // running SQL: engine adapter and profiles, SQL policy, engine limits, memory trimming, the SQLite patch and its build
  "hrana", // client protocol: streams, batches, cursors, batons, request limits
  "meta", // metadata store
  "metering", // usage counting, quotas, sinks
  "observability", // logs, metrics, version
  "release", // make release, license notices, smoke test
  "server", // server lifecycle: database manager and pooling, config and CLI, shutdown, health, tenant limits
].toSorted();

export default {
  extends: ["@commitlint/config-conventional"],
  rules: {
    "header-max-length": [2, "always", 72],
    "scope-empty": [2, "never"],
    "scope-enum": [2, "always", scopes],
  },
};
