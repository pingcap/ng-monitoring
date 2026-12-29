# Secure NGM access

## Before upgrading

Use the [configuration template](../../config/config.toml.example). The HTTPS
listener and outbound cluster TLS are mandatory. Keep the old server running
until PD, etcd, TiDB and TiKV support verified TLS, and all clients can use
the new listener. Save the old binaries, settings and a closed data backup.

1. Set `advertise-address` to a routable host and port. The certificate SAN
   must cover that host. Set `security` to the cluster CA and the collector's
   client certificate and key. Use bare host and port entries for PD.
2. Set `http.tls` to the server certificate, server key and a dedicated client
   CA. Restrict issuance of the exact common names below. Use unique keys and
   identities. Protect private key files and restrict write access to the
   configuration. Never give another client the Dashboard writer key.
3. Upgrade Dashboard first. For an old NGM, use Dashboard's time-limited
   legacy policy. Coordinate the policy change and restart at cutover.
   Configure HTTPS for health checks, Prometheus, Remote Write and Grafana
   where used. Check the effective configuration after deployment tooling
   renders it. Stop the rollout if any required client still uses HTTP.
4. Stop the old NGM and check [existing files](#existing-files). Start NGM
   and verify HTTPS `/health`, discovery, data collection and query
   results. Check that `info` and `ttl` under this instance's topology address
   correspond to the new process. Look for `dashboard_transport=mtls-v1` and
   the absence of `dashboard_auth`. Retire old addresses and migration rules.

## Client privileges

| Client CN setting | Allowed operations |
| --- | --- |
| No certificate | HTTPS `GET /health` only |
| `reader-cn` | Read config, Top SQL and continuous profiling |
| `writer-cn` | `POST /config` with a trusted actor and request ID |
| `monitor-cn` | Metrics and exposed VictoriaMetrics data APIs, including writes |
| `diagnostic-cn` | NGM's own pprof routes |

Monitoring access requires `monitor-cn`. Leave `diagnostic-cn` unset to keep
remote NGM diagnostics off. This does not disable collection from other
components. Remove wildcard VM rules. Keep only supported exact data routes
from the [allowlist](../../config/victoria-metrics-allowlist.toml.example).
Storage administration is unavailable over this listener.

Dashboard authorizes users before sending an `application/json` patch to
`continuous_profiling`. The writer asserts `X-Ngm-Actor` and `X-Ngm-Request-Id`.
Only Dashboard should hold this credential. Direct configuration tools need
a separate access review before cutover. Match the request ID in both logs.
`published_save_failed` means the in-memory update was published and the
save failed. `published_save_unknown` means the request was interrupted
during persistence. Recheck both running and persisted values before
retrying. Profiling writes run one at a time. Readers can still see an
update before its save completes.

## Rotation and recovery

Restart clients and servers to load new certificates or trust roots. Plan
CA overlap for routine rotation, remove obsolete trust, drain old processes
and verify that retired credentials fail. To revoke a compromised writer,
use a new authorized name and key or replace the issuing CA, then restart
NGM to drop existing connections. Reissuing the same CN under a trusted
CA does not revoke an older certificate. SIGHUP only updates PD endpoints.

For rollback, stop the new server, restore a matching old binary and
configuration, then restore an explicit time-limited migration rule for the
old address. Check historical and recent SQL, profile downloads and saved
configuration before rolling Dashboard back. Legacy transport reopens the
previous access model. Restrict network access during that window.

## Existing files

New private directories use mode `0700`. New SQLite and log files use
`0600`. Opening an existing file preserves its mode, which can also
propagate to rotated logs. Repeat the following checks after any rollback.

1. With NGM stopped and a verified backup, identify the service owner,
   physical data and log paths, working directory and log readers. Arrange
   log forwarding under the expected permissions before changing them.
2. As the service owner, inspect `ng-sqlite.db` and its existing `-wal`,
   `-shm` and `-journal` files in the storage directory. Check `ng.log`,
   `service.log`, `tsdb.log` and `docdb.log` under the configured log path.
   Without that setting, check `tsdb-log/tsdb.log` under the storage path
   and `docdb-log/docdb.log` under the process working directory.
3. On each verified, singly linked regular file, use `chmod u-x,go-rwx`
   to remove excess permissions. Stop on unexpected ownership or links.
   Never apply recursive changes to shared directories. Review directory
   access, ACLs, Genji and VM stores, rotated logs and backups separately.
4. Restart and verify configuration readback, ingestion and log forwarding.
   Recheck file permissions after log rotation. File permissions alone do
   not supply disk encryption or integrity verification.
