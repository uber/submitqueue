# Submitqueue UI Lab

Run the reference SubmitQueue UI against disposable, local services built from an **existing, trusted checkout**. The starting queue is empty. The sandbox uses real Git and simulated builds, never a production repository or CI credential. A compatible checkout supplies the gateway, orchestrator, Runway, Next image, Compose inputs and database schemas; the tool does not fetch, switch, clean, or change your source checkout.

## Start and stop

Use Linux amd64, Git, Bazel's prerequisites, Docker Compose v2, and a trusted local Docker installation. A direct Unix socket must belong to a verifiable `dockerd` with explicit safe routing and iptables flags. Alternatively, use a trusted same-host rootless Docker broker explicitly configured in `DOCKER_HOST` with a loopback IP or `localhost`, `DOCKER_TLS_VERIFY=1`, and an absolute `DOCKER_CERT_PATH`. The tool verifies TLS through Docker with a private client config and does not copy the certificates or key. Other TCP endpoints and unverified Unix proxies are unsupported. Docker and host firewall administrators are trusted; the lab does not change their settings.

Only the authenticated web UI publishes a port: one ephemeral TCP port on all host interfaces, including IPv6 where the daemon provides it. The lab checks any advertised IPv6 mapping and tests it over HTTP when IPv6 is configured on the invoking machine; IPv4 HTTP is always verified. On the same machine, use the `http://127.0.0.1:PORT` URL from `Ready`. The UI uses plain HTTP: run it only on a trusted network where you intend other machines to be able to reach the login prompt. The gateway, databases, orchestrator and Runway stay on a separate internal bridge without a host IPv4 bridge address or published ports. Standard dependency and base-image downloads may occur before the runtime starts.

Build the CLI from the tooling checkout and run the built binary directly in the foreground, not inside a second long-lived Bazel command:

```sh
./tool/bazel build //tool/submitqueue-ui-lab
LAB="$PWD/bazel-bin/tool/submitqueue-ui-lab/submitqueue-ui-lab_/submitqueue-ui-lab"
"$LAB" start --worktree /absolute/path/to/existing/checkout
```

Wait for `Ready` before using the displayed URL. The foreground command prints the `test` username and generated password only to the controlling terminal, never to redirected output or `--json`. Add `--prompt-password` to choose a password without echo or a command-line argument; it requires a controlling terminal and accepts 1–256 bytes of printable text, not all whitespace and without `$` (Compose interpolation). You can also run `"$LAB" credentials SESSION` in a local terminal. Do not share your password or Docker socket. `"$LAB" sessions --json` and `"$LAB" inspect SESSION --json` report live ownership and the source revision without exposing credentials. `start --json` emits one Ready record on stdout; diagnostics go to stderr. A regular start rejects dirty inputs. `--include-dirty` records and rechecks the staged, unstaged and non-ignored untracked inputs. Keep the checkout stable throughout startup: rechecks can detect observed drift, not a temporary edit undone between observations. Never point the tool at untrusted code.

When running over SSH, use the command printed in the terminal (also available as `data.ssh_forward` in the Ready JSON event) to forward the browser port to the machine with the browser. Use the same destination or alias you used to log in if the printed host name is not reachable. Open the `127.0.0.1` URL after forwarding. The lab never starts a tunnel.

Use `Ctrl+C` in the owning terminal to stop. If that owner died, run `"$LAB" cleanup SESSION` only after inspecting the exact session. Unverifiable ownership, a different Docker daemon process, or labels that do not match the session prevent cleanup. If a daemon-side startup operation was interrupted and cannot be confirmed complete, cleanup remains unavailable; a trusted Docker administrator must reconcile that generation before it can be considered stopped. Discovery does not adopt or signal an owner. Any restart uses a new empty generation.

Session state, per-generation Bazel output, and the private build log are under `${XDG_STATE_HOME:-$HOME/.local/state}/submitqueue-ui-lab`. Choose a roomy private `XDG_STATE_HOME` outside the checkout. `SUBMITQUEUE_UI_LAB_BUILD_ROOT` may point to a separate private directory for shared content-addressed caches; no live output or staged archive is shared. The tool builds without writing Bazel convenience links or a module lockfile into the selected checkout. It resolves from checked-in module inputs, not a potentially stale local ignored lockfile. No remote preview, tunneling, provider authentication, or automatic traffic is part of startup.
