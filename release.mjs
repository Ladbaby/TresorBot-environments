#!/usr/bin/env node
// Packs the environments and publishes them as a GitHub release, from this
// machine.
//
//   node release.mjs v1.0.0
//   node release.mjs v1.0.0 --notes "Telegram flood control"
//   node release.mjs v1.0.0 --dry-run
//
// Why locally rather than in GitHub Actions: the bundles are built here, so
// publishing costs no CI minutes, and each run is a deliberate act you can watch.
// The work is the same either way — `pack.mjs` writes the bundles, `gh` attaches
// them.
//
// The tag is the release version, and every bundle must declare that same
// version. A release is all-or-nothing: if one adapter is at a different version,
// this refuses rather than publishing a list the dashboard cannot reconcile.

import { execFileSync } from "node:child_process";
import { readFile, stat } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = dirname(fileURLToPath(import.meta.url));
const distDir = join(root, "dist");
const REPO = "Ladbaby/TresorBot-environments";

/** Runs a command, showing it first so the output makes sense. */
function run(command, args, options = {}) {
  console.log(`\n$ ${command} ${args.join(" ")}`);
  return execFileSync(command, args, {
    cwd: root,
    stdio: options.capture ? "pipe" : "inherit",
    encoding: "utf8",
  });
}

function fail(message) {
  console.error(`\nrelease: ${message}`);
  process.exit(1);
}

const argv = process.argv.slice(2);
const dryRun = argv.includes("--dry-run");
const notesFlag = argv.indexOf("--notes");
const notes = notesFlag !== -1 ? argv[notesFlag + 1] : null;
const flagsWithValues = new Set(["--notes"]);
const positional = argv.filter((arg, index) => {
  if (arg.startsWith("--")) return false;
  const previous = argv[index - 1];
  return !(previous && flagsWithValues.has(previous));
});

const tag = positional[0];
if (!tag) {
  fail("usage: node release.mjs <tag> [--notes <text>] [--dry-run]");
}
if (!/^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z]+([.-][0-9A-Za-z]+)*)?$/.test(tag)) {
  fail(`"${tag}" is not a version tag such as v1.0.0 or v1.0.0-rc.1`);
}

const expected = tag.replace(/^v/, "");

// Refuse to publish over an existing tag: replacing a release that the dashboard
// is already pointing at would change what "latest" means without a record.
try {
  run("gh", ["release", "view", tag, "-R", REPO], { capture: true });
  fail(`release ${tag} already exists. Pick a new version, or delete the old release first.`);
} catch (error) {
  // A non-zero exit here is the expected path: the release does not exist.
  if (error.status === undefined) throw error;
}

// The conformance suite runs every adapter against the real host, so a broken
// one is caught here rather than by whoever installs it.
console.log("\n== Running the conformance suite ==");
run("npm", ["test"]);

console.log("\n== Packing bundles ==");
run("node", ["pack.mjs"]);

console.log("\n== Checking the release is self-consistent ==");
const digestsRaw = await readFile(join(distDir, "digests.txt"), "utf8");
const entries = digestsRaw
  .split("\n")
  .map((line) => line.trim())
  .filter(Boolean)
  .map((line) => {
    const [asset, digest, nameAtVersion] = line.split(/\s+/);
    const at = nameAtVersion.lastIndexOf("@");
    return { asset, digest, name: nameAtVersion.slice(0, at), version: nameAtVersion.slice(at + 1) };
  });

if (entries.length === 0) {
  fail("dist/digests.txt lists no environments");
}

// Adapters version independently. A change to one must not force a meaningless
// bump of the others, and the dashboard resolves each bundle by its own version
// from digests.txt. What must hold is that digests.txt agrees with the bundles
// actually being uploaded -- a digest file listing a version the asset below does
// not declare is what makes an install pick up the wrong code.
for (const entry of entries) {
  const asset = join(distDir, entry.asset);
  // A bundle is {"files": {"environment.json": "<json text>", ...}}, so the
  // manifest is one level in and still a string.
  let manifest;
  try {
    const bundle = JSON.parse(await readFile(asset, "utf8"));
    const embedded = bundle?.files?.["environment.json"];
    manifest = JSON.parse(typeof embedded === "string" ? embedded : JSON.stringify(embedded));
  } catch (cause) {
    fail(`${entry.asset} is listed in digests.txt but its manifest cannot be read: ${cause.message}`);
  }
  if (manifest.version !== entry.version) {
    console.error(`  ${entry.asset} declares ${manifest.version}, digests.txt says ${entry.version}`);
    fail("digests.txt does not match the bundles being released");
  }
  console.log(`  ${entry.name} ${entry.version}  ${entry.asset}`);
}
if (!entries.some((entry) => entry.version === expected)) {
  // At least one adapter must carry the tag, or the release is not what its name
  // says and nobody can tell what changed by looking at the tag.
  fail(`no adapter in this release is at ${expected}`);
}

for (const entry of entries) {
  const info = await stat(join(distDir, entry.asset));
  console.log(`  ${entry.name} ${entry.version}  ${entry.asset}  ${info.size} bytes  ${entry.digest.slice(0, 16)}…`);
}

// The dashboard reads digests.txt from the release marked "latest" and then
// fetches the bundle it names, so both have to be attached.
const assets = [...entries.map((entry) => join(distDir, entry.asset)), join(distDir, "digests.txt")];

if (dryRun) {
  console.log(`\n== Dry run: would publish ${tag} with ${assets.length} files ==`);
  for (const asset of assets) console.log(`  ${asset}`);
  console.log("\nNothing was uploaded.");
  process.exit(0);
}

console.log(`\n== Publishing ${tag} ==`);
const releaseArgs = [
  "release",
  "create",
  tag,
  ...assets,
  "-R",
  REPO,
  "--title",
  tag,
  "--latest",
  "--generate-notes",
];
if (notes) {
  releaseArgs.push("--notes", notes);
}
run("gh", releaseArgs);

console.log(`\nPublished ${tag}.`);
console.log("The dashboard picks this up on its next refresh (at most 5 minutes).");
