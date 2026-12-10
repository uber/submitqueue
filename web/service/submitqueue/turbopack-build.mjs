import { spawnSync } from "node:child_process";
import {
  chmodSync, constants, copyFileSync, cpSync, existsSync, lstatSync, mkdirSync,
  mkdtempSync, readdirSync, readlinkSync, rmSync, statSync, symlinkSync, writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { isAbsolute, join, resolve } from "node:path";

// Bazel sandboxes represent individual inputs as links to the execroot. Materialize
// those inputs inside the Turbopack root and keep the relative npm package links.
function materializeInputs(source, dest) {
  const entry = lstatSync(source);
  if (entry.isSymbolicLink()) {
    const target = readlinkSync(source);
    if (!isAbsolute(target)) {
      symlinkSync(target, dest);
      return;
    }
  }

  if (entry.isDirectory() || (entry.isSymbolicLink() && statSync(source).isDirectory())) {
    mkdirSync(dest);
    for (const child of readdirSync(source)) {
      if (child !== ".next") materializeInputs(join(source, child), join(dest, child));
    }
    return;
  }

  copyFileSync(source, dest, constants.COPYFILE_FICLONE);
}

// Turbopack gives externals hashed names inside .next. Load pino from the
// runtime node_modules that Bazel builds for the target platform.
function linkRuntimePino(output) {
  const externals = join(output, "standalone/web/service/submitqueue/.next/node_modules");
  if (!existsSync(externals)) return;
  for (const entry of readdirSync(externals, { withFileTypes: true })) {
    if (!entry.isSymbolicLink() || !/^pino-[0-9a-f]+$/.test(entry.name)) continue;
    const alias = join(externals, entry.name);
    rmSync(alias);
    mkdirSync(alias);
    writeFileSync(join(alias, "index.js"), 'module.exports = require("pino");\n');
  }
}

const app = process.cwd();
const workspace = resolve(app, "../..");
const stage = mkdtempSync(join(tmpdir(), "submitqueue-next-"));
try {
  const stagedWeb = join(stage, "web");
  materializeInputs(workspace, stagedWeb);
  const stagedApp = join(stagedWeb, "service/submitqueue");
  // Next.js can regenerate these files during its TypeScript check.
  chmodSync(join(stagedApp, "next-env.d.ts"), 0o644);
  chmodSync(join(stagedApp, "tsconfig.json"), 0o644);
  const next = join(stagedApp, "node_modules/next/dist/bin/next");
  const result = spawnSync(process.execPath, [next, ...process.argv.slice(2)], { cwd: stagedApp, stdio: "inherit" });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(`Next.js build failed (${result.signal ?? result.status})`);
  const output = join(stagedApp, ".next");
  linkRuntimePino(output);
  cpSync(output, join(app, ".next"), { recursive: true, verbatimSymlinks: true });
} finally {
  rmSync(stage, { recursive: true, force: true });
}
