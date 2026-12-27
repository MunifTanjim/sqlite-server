import { existsSync, readdirSync } from "node:fs";

// Names of the directories in dir (relative to this file). A missing dir gives no names.
function directories(dir) {
  const url = new URL(`${dir}/`, import.meta.url);
  if (!existsSync(url)) {
    return [];
  }
  return readdirSync(url, { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && !entry.name.startsWith("."))
    .map((entry) => entry.name);
}

// Scopes name a package (internal/<name>) or an area of the repo.
const scopes = [
  ...directories("internal"), // internal/<name>
  "cli", // cmd/sqlite-server
  "deploy", // deploy/linux
  "deps", // dependency updates
  "dev", // development setup: commitlint, husky, CI, Makefile, scripts/build-engine.sh
  "e2e", // test/e2e
  "readme", // README.md
  "release", // make release, scripts/release.sh, scripts/third-party-licenses.sh, test/release, licenses
  "repo", // repository-wide changes that fit no other scope
].toSorted();

export default {
  extends: ["@commitlint/config-conventional"],
  rules: {
    "header-max-length": [2, "always", 72],
    "scope-empty": [2, "never"],
    "scope-enum": [2, "always", scopes],
  },
};
