# Deploying the gateway processes

Units, a launcher and an image definition for `oe-gateway`, `oe-stream`, `oe-marketdata` and `oe-projector` on
hosts you manage. The unit files are the same on every host.

| Path | What |
|---|---|
| `systemd/oe-worker@.service` | a process with the external media driver (production): `oe-worker@oe-gateway.service` |
| `systemd/oe-worker-embedded@.service` | a process with the driver inside it (development and demo) |
| `bin/worker-launch` | sets the process's driver mode from the unit, refuses an env file that says otherwise, execs it |
| `env/process.env.example` | the env file layout |
| `oci/Dockerfile`, `oci/smoke.sh` | the image (published binaries on ubuntu:24.04, non-root, read-only root) and its smoke test |
| `render-verify.sh` | renders three hosts and checks the result |

The external media driver unit, `aeronmd@.service`, ships with cluster-tools (`deploy/systemd`).

## Install

1. Create the `openexchange` system user (the processes and their drivers share it).
2. Put the published binaries of the host's architecture at `/opt/openexchange/gateway/`, without the
   `-linux-<arch>` suffix (`oe-gateway`) and executable, and `bin/worker-launch` at
   `/opt/openexchange/gateway/bin/worker-launch` (0755). For the external driver, install the cluster-tools set and
   its `aeronmd@.service`.
3. Settings in `/etc/openexchange/gateway/<process>.env`: `GATEWAY_*`, `STREAM_*`, `MD_*`, `HISTORY_PROJECTOR_*`;
   the process checks every one and exits 78 on any problem. Secrets in `<process>.secrets.env` (root:root 0600) or
   in the files the settings name.
4. `systemctl enable --now oe-worker@oe-gateway.service` (enabling links it into `aeronmd@oe-gateway.service.wants/`).

## Network and trust

The cluster network and every host with access to a cluster's ingress are trusted, the gateway hosts included. Aeron
traffic is neither encrypted nor signed per message, by design, for latency. Login to the clusters is authenticated
([trust model](https://github.com/openexch/cluster-kit/blob/main/docs/auth.md#trust-model)). The engines stay on a private network; of the
whole deployment only the gateway faces users.

Open to users:

- `oe-gateway` and `oe-stream` listen on loopback only; a TLS terminator on the same host serves HTTPS and WSS.
- `oe-marketdata` serves public market data on `MD_PUBLIC_BIND`, in plaintext and with no credential. Put a TLS
  terminator in front of it.

Kept private: every `<P>_ADMIN_BIND` (`/health`, `/ready`, `/metrics`, no credential; for monitoring; on
`oe-stream` also the maintenance notices of `/maintenance`, taken from loopback only), and PostgreSQL.

What each process must reach (port offsets: [matching engine](https://github.com/openexch/match/blob/main/deploy/README.md#network-and-trust),
[core](https://github.com/openexch/core/blob/main/deploy/README.md#ports)). The members send UDP back to the response and replay addresses the process
names, so they must reach those too.

| Process | Connects to |
|---|---|
| `oe-gateway` | core ingress; PostgreSQL, for `demo` auth, order history and balance movements |
| `oe-stream` | core ingress; core and ME node HTTP endpoints, when engine status is configured; PostgreSQL, for `demo` auth |
| `oe-marketdata` | ME ingress, ME journal archive; PostgreSQL, for the market history |
| `oe-projector` | core ingress, core member archives, core node HTTP endpoints; PostgreSQL, for the order history |

## Restarts

`Restart=on-failure`, backoff 2 s to 60 s, `RestartPreventExitStatus=78` (a refused setting is fixed by an operator,
not by a restart). External: the unit `BindsTo=` and is ordered `After=` `aeronmd@<process>`, stops with it, and is
`WantedBy=` it, so a driver that systemd restarts brings it back. cgroup limits go in a per-host drop-in.

## Image

No gateway image is published: build it from the published binaries, renamed as in step 2 of Install.

```sh
docker build -f deploy/oci/Dockerfile --build-context deploy=deploy -t openexchange/gateway <published binaries dir>
docker run --read-only --tmpfs /tmp --env-file oe-gateway.env openexchange/gateway \
    /opt/openexchange/gateway/bin/worker-launch external oe-gateway
```

With the external driver, run the cluster-tools image's aeronmd and share its network namespace, its driver
directory (`AERON_DIR`) and its uid (10001).

## Tests

- `deploy/render-verify.sh [--cluster-tools <checkout>] [--self-test]`: unit identity across three hosts, restart
  and driver wiring, `systemd-analyze verify` on every instance (against the real driver unit when a cluster-tools
  checkout is given), and the launcher (syntax, shellcheck, refusals, the command it execs). `--self-test` runs the
  negative controls.
- `deploy/oci/smoke.sh --set <published binaries dir>`: builds the image and requires 78 from every process started
  without settings, from a contradicting driver mode and from no command.
