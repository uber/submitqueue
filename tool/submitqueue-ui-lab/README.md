# Submitqueue UI Lab

Run the reference SubmitQueue UI against disposable, local services built from an **existing, trusted checkout**. The starting queue is empty. The sandbox uses real Git and simulated builds, never a production repository or CI credential. A compatible checkout supplies the gateway, orchestrator, Runway, Next image, Compose inputs and database schemas; the tool does not fetch, switch, clean, or change your source checkout.

## Start and stop

Use Linux amd64, Git, Bazel's prerequisites, Docker Compose v2, and an approved direct local Unix socket served by a verifiable local `dockerd` running Engine 28 or newer. Remote contexts, socket proxies, socket-activation arrangements that obscure daemon identity, and unverifiable routing policies are unsupported. The daemon must have explicit, readable startup flags `--allow-direct-routing=false` and `--iptables=true` (plus `--firewall-backend=iptables` on Engine 29 and above). These checks assume a trusted host administrator and an unmodified host firewall. The tool neither modifies nor bypasses those policies. The web container is the only service on the edge network and publishes one kernel-assigned IPv4 loopback port; its network does not constitute an outbound sandbox. The gateway, databases, orchestrator and Runway are on a separate, internal network with no published ports. The Docker daemon and its operators remain trusted. Standard dependency and base-image downloads may occur before the runtime starts.

Build the CLI from the tooling checkout and run the built binary directly in the foreground, not inside a second long-lived Bazel command:

```sh
./tool/bazel build //tool/submitqueue-ui-lab
LAB="$PWD/bazel-bin/tool/submitqueue-ui-lab/submitqueue-ui-lab_/submitqueue-ui-lab"
"$LAB" start --worktree /absolute/path/to/existing/checkout
```

Wait for `Ready` before using the displayed URL. In a separate local terminal, use `"$LAB" credentials SESSION` to see the random password; this is not an automation command. Share neither the password nor your Docker socket. `"$LAB" sessions --json` and `"$LAB" inspect SESSION --json` report live ownership and the source revision without exposing credentials. `start --json` emits one Ready record on stdout; diagnostics go to stderr. A regular start rejects dirty inputs. `--include-dirty` records and rechecks the staged, unstaged and non-ignored untracked inputs. Keep the checkout stable throughout startup: rechecks can detect observed drift, not a temporary edit undone between observations. Never point the tool at untrusted code.

Use `Ctrl+C` in the owning terminal to stop. If that owner died, run `"$LAB" cleanup SESSION` only after inspecting the exact session. Unverifiable ownership, a different Docker daemon process, or labels that do not match the session prevent cleanup. If a daemon-side startup operation was interrupted and cannot be confirmed complete, cleanup remains unavailable; a trusted Docker administrator must reconcile that generation before it can be considered stopped. Discovery does not adopt or signal an owner. Any restart uses a new empty generation.

Session state, per-generation Bazel output, and the private build log are under `${XDG_STATE_HOME:-$HOME/.local/state}/submitqueue-ui-lab`. Choose a roomy private `XDG_STATE_HOME` outside the checkout. `SUBMITQUEUE_UI_LAB_BUILD_ROOT` may point to a separate private directory for shared content-addressed caches; no live output or staged archive is shared. The tool builds without writing Bazel convenience links or a module lockfile into the selected checkout. It resolves from checked-in module inputs, not a potentially stale local ignored lockfile. No remote preview, tunneling, provider authentication, or automatic traffic is part of startup.
