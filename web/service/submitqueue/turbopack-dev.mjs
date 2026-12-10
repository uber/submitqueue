import { spawn } from "node:child_process";
import { constants, copyFileSync, existsSync, lstatSync, mkdirSync, readdirSync, readlinkSync, realpathSync, symlinkSync, unlinkSync } from "node:fs";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";

const app = process.cwd();
const sandbox = resolve(app, "../../..");
const bazelOutput = realpathSync(resolve(process.env.JS_BINARY__EXECROOT, process.env.BAZEL_BINDIR));
const packageStore = join(sandbox, "web/node_modules/.aspect_rules_js");
const visited = new Set();

function isInside(root, path) {
  const address = relative(root, path);
  return !isAbsolute(address) && address !== ".." && !address.startsWith(`..${sep}`);
}

// rules_js keeps registry packages in the execroot and synchronizes first-party
// files into the dev sandbox. Keep that writable sandbox while making the package
// links relative to it, so Turbopack resolves them inside its workspace root.
function stagePackagePath(path) {
  if (visited.has(path)) return;
  visited.add(path);
  const staged = existsSync(path);
  const outputPath = join(bazelOutput, relative(sandbox, path));
  const source = staged ? path : outputPath;
  const entry = lstatSync(source);

  if (entry.isSymbolicLink()) {
    let target = resolve(dirname(source), readlinkSync(source));
    if (!isInside(bazelOutput, target) && !isInside(sandbox, target)) target = realpathSync(target);
    if (target === outputPath) target = resolve(dirname(outputPath), readlinkSync(outputPath));
    if (isInside(bazelOutput, target)) target = join(sandbox, relative(bazelOutput, target));
    if (!isInside(sandbox, target)) throw new Error(`Package target lies outside the Bazel outputs: ${target}`);

    const packageEntry = isInside(packageStore, target) && relative(packageStore, target).split(sep)[0];
    stagePackagePath(packageEntry ? join(packageStore, packageEntry) : target);
    if (staged) unlinkSync(path);
    else mkdirSync(dirname(path), { recursive: true });
    symlinkSync(relative(dirname(path), target), path);
  } else if (entry.isDirectory()) {
    if (!staged) mkdirSync(path, { recursive: true });
    const names = new Set(readdirSync(source));
    if (staged && path !== packageStore && isInside(packageStore, path) && existsSync(outputPath)) {
      for (const name of readdirSync(outputPath)) names.add(name);
    }
    for (const name of names) stagePackagePath(join(path, name));
  } else if (!staged) {
    mkdirSync(dirname(path), { recursive: true });
    copyFileSync(source, path, constants.COPYFILE_FICLONE);
  }
}

for (const modules of ["web/node_modules", "web/service/submitqueue/node_modules"]) {
  stagePackagePath(join(sandbox, modules));
}
// rules_js exposes these workspace peer links in the execroot runfiles, but
// leaves them out of the staged list when they are supplied by the host.
for (const peer of ["baseui", "styletron-react"]) {
  stagePackagePath(join(sandbox, "web/node_modules", peer));
}

const next = join(app, "node_modules/next/dist/bin/next");
const child = spawn(process.execPath, [next, ...process.argv.slice(2)], { stdio: "inherit" });
for (const signal of ["SIGINT", "SIGTERM"]) process.on(signal, () => child.kill(signal));
child.on("exit", (code, signal) => { process.exitCode = code ?? (signal === "SIGINT" ? 130 : 1); });
