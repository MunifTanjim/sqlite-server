# Deploying on a Linux host

Runs sqlite-server under systemd on one Debian 12 or Ubuntu host, with Caddy in
front for HTTPS. The files here do not depend on any cloud provider.

| File | Purpose |
| --- | --- |
| `setup.sh` | One-time host setup: disks, user, directories, Caddy, unit |
| `install.sh` | Installs or upgrades a release tarball |
| `sqlite-server.service` | systemd unit |
| `env.example` | Template for `/etc/sqlite-server/env` |
| `Caddyfile` | Reverse proxy for `{$DOMAIN}` |
| `smoke.sh` | Release smoke test (`make smoke`) |

## Host requirements

- Debian 12 or a recent Ubuntu, x86_64 or arm64 (the release must contain that architecture).
- A data disk. Database files and the meta store live in `/var/lib/sqlite-server`.
- A temp disk of about 10 GiB for `/var/lib/sqlite-server-tmp`, sized from the largest sort or index build you expect. It keeps a large query from filling the data disk.
- Ports 80 and 443 open to the internet (Caddy needs 80 for certificate issuance), and a DNS record for the domain pointing at the host.
- Nothing else is exposed: the server listens on `127.0.0.1:8080` and the admin listener on `127.0.0.1:8081`.

## First deploy

Build the release on a build machine (`make release`, see the root README) and copy the tarball and this directory to the host.

```sh
sudo ./setup.sh --data-device /dev/DATA --tmp-device /dev/TMP --domain db.example.com
```

`--data-device` and `--tmp-device` are optional. A device is formatted with ext4 only when `blkid` exits 2 with no output and no error and `wipefs -n` also finds no signature; any other result aborts. A device that already holds an ext4 filesystem is kept; any other filesystem, or a partition table (pass the partition or wipe the disk), aborts. Devices are mounted by UUID with `noatime,nofail,x-systemd.device-timeout=30s`: a missing disk does not drop the VM into emergency mode, and the unit's `RequiresMountsFor` keeps the server from starting on the root disk without it. Re-running with a device already mounted at its target skips it; mounted elsewhere aborts. Without them the directories are used as they are (already mounted, or on the root disk). `setup.sh` also creates the `sqlite-server` user, installs Caddy from its apt repository, and installs the unit, the Caddyfile and `/etc/sqlite-server/env` (from `env.example`, kept if it exists). It is safe to run again.

Create the token signing key once, on a trusted machine, and store it in your secret manager:

```sh
sqlite-server token-key --key-file token-key.pem
```

The key is a secret you manage: the server never generates or backs it up, and refuses to start without it. Deliver it from the secret manager to `/etc/sqlite-server/token-key.pem` (mode 0640, owner `root`, group `sqlite-server`; `setup.sh` creates the directory and does not create the key). `SQLITE_SERVER_KEY_FILE` in `env.example` points there. If the key is lost, every client token must be reissued.

Edit `/etc/sqlite-server/env`: set `SQLITE_SERVER_ADMIN_TOKEN` (`openssl rand -hex 24`), and for backups `SQLITE_SERVER_NODE_ID` and `SQLITE_SERVER_BACKUP_URL`. Then:

```sh
sudo ./install.sh sqlite-server-<version>-linux-amd64.tar.gz
curl https://db.example.com/readyz
```

`--domain` makes `setup.sh` write the literal domain into `/etc/caddy/Caddyfile`. Without it, an existing Caddyfile is kept (only Debian's package default is replaced), and the new one keeps the `{$DOMAIN}` placeholder; then set `DOMAIN` for Caddy with a drop-in (`sudo systemctl edit caddy`) containing `[Service]` and `Environment=DOMAIN=db.example.com`, and restart Caddy.

Databases are addressed by path: `https://db.example.com/db/<id>/`.

## Upgrade

```sh
sudo ./install.sh sqlite-server-<new-version>-linux-amd64.tar.gz
```

`install.sh` refuses a tarball without `lib/linux_<arch>` for the host architecture, and after the restart waits up to 30 s for `http://127.0.0.1:8080/readyz` (set `READYZ_TIMEOUT=<seconds>` or `READYZ_URL=<url>`; an empty `READYZ_URL` disables the wait, and it is skipped when `curl` is missing); if that never succeeds it exits non-zero with a rollback hint. The tarball is unpacked to a temporary directory and renamed to `/opt/sqlite-server/releases/<version>` only after it unpacks completely. `/opt/sqlite-server/current` is then re-pointed atomically and the unit restarts: systemd stops the old process (SIGTERM, up to 60 s) before starting the new one. Requests during the restart fail; clients should retry. A failed or corrupt tarball changes nothing.

## Rollback

Previous releases stay in `/opt/sqlite-server/releases/`. Run `install.sh` with the old tarball (the unpacked release is reused and `current` is re-pointed), or by hand:

```sh
sudo ln -sfn releases/<old-version> /opt/sqlite-server/current.new
sudo mv -T /opt/sqlite-server/current.new /opt/sqlite-server/current
sudo systemctl restart sqlite-server
```

Remove old releases with `rm -r /opt/sqlite-server/releases/<version>` (not the current one).

## Shutdown timeout

`SQLITE_SERVER_SHUTDOWN_TIMEOUT=30s` in the env file and `TimeoutStopSec=60s` in the unit are coupled. The server's shutdown takes up to `shutdown-timeout` plus about 19 s (state flush 2 s, final meta backup 10 s, usage sample flush up to 5 s, usage commit to the meta store 2 s) plus up to 5 s per batch of 32 open databases closed. `TimeoutStopSec` must exceed that, or systemd kills a server that is still shutting down; with many open databases, raise it. Change them together. If you edit the unit, copy it to `/etc/systemd/system/` and run `systemctl daemon-reload`.

## Backups and bucket access

Set `SQLITE_SERVER_BACKUP_URL` to an `s3://`, `gs://` or `azblob://` URL (`env.example` has examples, including S3-compatible endpoints). Prefer the identity of the machine (an instance role or service account attached to the VM) over stored keys: then no credentials appear in the env file. If you must use keys, put them in the env file (mode 0640, `root:sqlite-server`) and restrict them to the one bucket. A `GOOGLE_APPLICATION_CREDENTIALS` key file must be readable by the server: mode 0640, `root:sqlite-server`. The identity needs permission to read, write, list and delete objects under the URL; conditional writes need no extra permission. The bucket must support conditional writes (S3 `If-None-Match` and `If-Match`, GCS generation match, Azure ETag); `file://` URLs are for tests and a single process only.

On its first start with backups on, the server creates the node marker `nodes/<node-id>/node.json` in the bucket. On later starts, if the meta database holds databases created with ownership records but the bucket has no marker, the server refuses to start with `bucket does not contain this node's marker: wrong bucket, region or credentials?` and changes nothing: check `SQLITE_SERVER_BACKUP_URL`, the region and the identity's access. The marker also holds a bucket id, recorded in the data directory as `node-bucket`; if the two differ, or the marker has none, the server refuses to start with `bucket's node marker belongs to another deployment: wrong bucket or reused node id?` and changes nothing: check `SQLITE_SERVER_BACKUP_URL`, the credentials and `SQLITE_SERVER_NODE_ID`. Node ids must be unique per bucket, so never run two deployments (staging and production, say) with the same node id against one bucket. A data directory with `node-bucket` also refuses a bucket without its marker. Delete `node-bucket` from the data directory only when you mean to point it at a bucket whose marker another data directory wrote. When copying a bucket to seed another deployment, leave out `nodes/` (or give that deployment other node ids): a copied marker carries the bucket id. While the marker is not verified, databases stay fenced and nothing is written to the bucket. Databases that became tombstones because their `owner.json` was missing (for example while the node ran against the wrong bucket) keep their local files and are served again once the node starts on the right bucket (one whose release had already started comes back released; retry the release). To move a node to a new bucket, stop it, copy the whole old bucket (`dbs/` and `nodes/`, marker included) into the new one, then change the URL and start it. A log line `another process may be running with the same node id` means two hosts may share `SQLITE_SERVER_NODE_ID` (for example a cloned VM image); stop the duplicate. See "Node marker" in the root README.

A database whose backups lag by more than `SQLITE_SERVER_MAX_UNSYNCED` (default 2s) refuses writes with the Hrana error `BACKUP_UNAVAILABLE` until the bucket recovers. A long autocommit write that started before that limit can still commit, so during an outage a forced takeover can lose up to one statement's duration (at most `SQLITE_SERVER_STATEMENT_TIMEOUT`) rather than 2s. Creating a database while the bucket is unreachable answers `503` with `Retry-After`; retry it. Reads keep working and `/readyz` returns 200 with `{"status":"degraded"}`. Databases idle for `SQLITE_SERVER_OFFLOAD_AFTER` (default 168h) move to the bucket only and are restored on their next request; a restore needs about 1x the database's size of free space on the data disk. See "Multi-node" and "Tiering" in the root README.

## Metrics

The admin listener serves Prometheus text format at `http://127.0.0.1:8081/metrics`, with no token. Scrape it with any Prometheus-compatible collector running on the host. The listener must stay private: never bind it to a public address or proxy it through Caddy. No metric is labelled per database or tenant.

## Logs

Logs go to the journal as one JSON object per line (`severity`, `message`, `time`, attributes):

```sh
journalctl -u sqlite-server -f
journalctl -u sqlite-server -o cat | jq -R 'fromjson? | select(.severity == "ERROR")'
```

Any log agent that reads the journal can collect them. `/healthz` and `/readyz` are public through Caddy and suit uptime checks.

## Admin API

The admin API is on `127.0.0.1:8081` only. Reach it over an SSH tunnel:

```sh
ssh -L 8081:127.0.0.1:8081 user@db.example.com
curl -H "Authorization: Bearer $ADMIN_TOKEN" localhost:8081/v1/databases
```

## Disk durability

The data disk is the only copy of the live databases. A single-zone or single-machine disk is lost with its zone or machine, and `synchronous=NORMAL` can lose the last transactions of a power loss. Backups to the bucket are the recovery path: see "Backups and restore" in the root README (`sqlite-server recover`). Check that backups are syncing (the `sqlite_server_backup_*` metrics) and test a restore before relying on them.

## Recover on this host

If the data disk is lost or corrupt and the backup bucket is intact, rebuild from it. `recover` rebuilds only the meta database: it marks every database this node owns as offloaded, and each is restored from the bucket on its first request, so it finishes quickly and the first request to each database is slower. It downloads no database files and writes nothing to the bucket.

**When recovering onto a replacement host, the old VM must be confirmed terminated first**: power it off through your cloud API and check that it is gone. A node that is still running can keep writing backups of its databases, and a later restore can then be corrupt. Use the old node's id (`SQLITE_SERVER_NODE_ID`) on the replacement. `recover` keeps the old node's marker (`nodes/<node-id>/node.json`) and refuses to run, leaving nothing behind, if the bucket has no marker for that id but has databases owned by it: check the URL and credentials.

`recover` needs an empty data directory (no `meta.db`), takes the data directory lock (so stop the unit first), requires `--node-id`, and does not read `SQLITE_SERVER_BACKUP_URL` or `SQLITE_SERVER_NODE_ID`, so the command below passes them from the env file. It takes no `--engine-lib`. systemd loads the env file; do not `source` it in a shell.

Before running it, check that the data disk is mounted with `findmnt /var/lib/sqlite-server`; if it is not, recover would write into the empty mountpoint on the root disk (the command's `RequiresMountsFor` makes systemd refuse to start in that case). Clear the old contents of `/var/lib/sqlite-server` first, or mount a fresh disk (see `setup.sh`). See "Recovering a node" in the root README for what is recovered.

```sh
sudo systemctl stop sqlite-server
sudo systemd-run --wait --pty -p User=sqlite-server -p EnvironmentFile=/etc/sqlite-server/env \
  -p RequiresMountsFor=/var/lib/sqlite-server \
  -p ReadWritePaths="/var/lib/sqlite-server /var/lib/sqlite-server-tmp" -p ProtectSystem=strict \
  /bin/sh -c 'exec /opt/sqlite-server/current/bin/sqlite-server recover --node-id "$SQLITE_SERVER_NODE_ID" --backup-url "$SQLITE_SERVER_BACKUP_URL" --data-dir /var/lib/sqlite-server'
sudo systemctl start sqlite-server
```

The signing key is not in the backups. On the replacement host, deliver the same key file from your secret manager to `/etc/sqlite-server/token-key.pem` before starting the unit; existing tokens then stay valid. The server refuses to start without it, and if the key is lost every client token must be reissued.

## Tests

`bash deploy/linux/test/deploy_test.sh` runs both scripts unprivileged in a temporary tree with stubbed `systemctl`, `mkfs`, `blkid`, `wipefs` and `findmnt`. It needs no root and touches no real device, `/etc` or systemd. The scripts honour `ROOT=<dir>` (path prefix; the steps that change the real system are skipped), `SYSTEMCTL`, `MKFS`, `BLKID`, `WIPEFS` and `FINDMNT` for this purpose.

## Smoke test

`make smoke` (run from the repository root) builds the release, unpacks it into a temporary directory, starts the server from the unpacked tree on free local ports with JSON logs, and checks `/readyz`, an admin-created database and token, a `SELECT 1` pipeline request, the request counter in `/metrics`, the JSON log format, and a clean exit on SIGTERM with `/readyz` no longer answering 200. It also runs `caddy validate` on the Caddyfile when `caddy` is installed and otherwise prints that it was skipped. It needs `curl`, `jq`, `tar` and `objdump`, and removes its temporary files on exit. When the root disk is small, export `GOCACHE`, `GOTMPDIR` and `TMPDIR` to a larger disk first: the build uses all three.
