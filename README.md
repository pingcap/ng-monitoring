# Next Generation Monitoring Server

## Build

```shell
make
```

## Arguments

```shell
$ bin/ng-monitoring-server --help
  Usage of bin/ng-monitoring-server:
        --address string             TCP address to listen for http connections
        --advertise-address string   tidb server advertise IP
        --config string              config file path
        --log.path string            Log path of ng monitoring server
        --pd.endpoints strings       Addresses of PD instances within the TiDB cluster. Multiple addresses are separated by commas, e.g. --pd.endpoints 10.0.0.1:2379,10.0.0.2:2379
        --retention-period string    Data with timestamps outside the retentionPeriod is automatically deleted
                                     The following optional suffixes are supported: h (hour), d (day), w (week), y (year). If suffix isn't set, then the duration is counted in months (default "1")
        --storage.path string        Storage path of ng monitoring server
pflag: help requested
```

## Config Example

```shell
$ cat config/config.toml.example
  # NG Monitoring Server Configuration.
  
  # Server address.
  address = "0.0.0.0:12020"
  
  advertise-address = "0.0.0.0:12020"
  
  [log]
  # Log path
  # When set, the following log files are written under this directory:
  # - ng.log
  # - service.log
  # - tsdb.log
  # - docdb.log (only when docdb-backend is not "sqlite")
  #
  # Example:
  #   path = "/var/log/ng-monitoring"
  #   => /var/log/ng-monitoring/ng.log
  #   => /var/log/ng-monitoring/service.log
  #   => /var/log/ng-monitoring/tsdb.log
  #   => /var/log/ng-monitoring/docdb.log (only when docdb-backend is not "sqlite")
  #
  # When unset:
  # - ng.log is written to stdout
  # - service.log is written to stdout
  # - tsdb.log is written to <storage.path>/tsdb-log/tsdb.log
  # - docdb.log is written to ./docdb-log/docdb.log (only when docdb-backend is not "sqlite")
  #
  # Example when unset, storage.path = "data", and docdb-backend = "sqlite":
  # - ng.log => stdout
  # - service.log => stdout
  # - tsdb.log => data/tsdb-log/tsdb.log
  # - docdb.log => not generated
  path = "log"
  
  # Log level: DEBUG, INFO, WARN, ERROR
  level = "INFO"

  # Max size per log file in MB before rotation
  max-size = 300

  # Max age in days for rotated logs. 0 means never delete by age
  max-days = 0

  # Maximum number of rotated log files to keep
  max-backups = 10
  
  [pd]
  # Addresses of PD instances within the TiDB cluster. Multiple addresses are separated by commas, e.g. ["10.0.0.1:2379","10.0.0.2:2379"]
  endpoints = ["0.0.0.0:2379"]
  
  [storage]
  # Storage path of ng monitoring server
  path = "data"
  
  [security]
  ca-path = ""
  cert-path = ""
  key-path = ""
```

## Top SQL By Query

For `top > 0`, Summary ranks SQL digests by cumulative usage in the embedded
VictoriaMetrics engine, then fetches the selected SQL/plan curves and an Other
aggregate. Different table series for the same SQL/plan are summed. Subsequent
curve queries run before auxiliary metrics. Independent reads within each stage
share half of VM’s configured `search.maxConcurrentRequests` across requests, rounded down
and bounded to one through six slots. Each request also keeps its own fan-out limit. A request
that finds every slot busy waits for its first slot at most as long as VM's own admission
wait — min(`search.maxQueryDuration`, `search.maxQueueDuration`), both settable through the
`[tsdb]` configuration section — then fails with a queue
wait timeout instead of piling up without limit when no caller deadline exists. After contention for VM memory
or query slots, unfinished reads retry once serially within the caller's budget. Network and
logical IO summaries count a missing input/output or read/write side as zero.
Large selections are batched to fit the query length limit; an oversized Other
filter uses the overall total minus the selected totals.

By Query checks the low-cardinality `instance` topology series for the requested
address and historical interval. When only the requested type is registered,
VM can scan by address and filter the grouped results by type. Missing, ambiguous
or unavailable topology uses an exact storage type filter from the first read.
The result filter also isolates samples arriving ahead of topology updates.

Ranking and subsequent reads do not share a snapshot. The selected SQL set stays
fixed for a request, while late samples can change its curves, plans, and Other.
In the total-minus-selected fallback, samples added to selected SQLs between reads
can appear in the residual Other. A negative residual fails the query instead of
being clamped or silently discarded.
Equal usage at the cutoff can select a different SQL than the previous Go-side
tie-breaker. Unlimited requests (`top <= 0`) return every SQL/plan aggregate.

Summary propagates the incoming request context through VM queries and metadata
reads. Caller cancellation stops subsequent work; an existing caller deadline is
forwarded to VM queries as the remaining time. This change adds no request-wide
timeout or configuration option. VM's existing `tsdb.search-max-query-duration`
still applies. Cancellation is cooperative: an executing VM operation may finish
before NGM can stop processing its result.

## Reload Config

```shell
$ bin/ng-monitoring-server --config config/config.toml.example

# Another shell session
$ pkill -SIGHUP ng-monitoring-server
```

## Dashboard Authentication Token

The Dashboard bearer token rotates automatically every 24 hours after successful
topology publication, with a five-minute overlap for the previous token. See the
[rotation and emergency revocation procedure](docs/security/dashboard-token-rotation.md)
for publication-failure behavior and restart verification. Reloading configuration
does not revoke the current token.

<!-- VERSION_PLACEHOLDER: v8.1.0-alpha -->

<!-- VERSION_PLACEHOLDER: v8.2.0-alpha -->

## Configuration access

Upgrade Dashboard (including embedded copies in PD) before NGM. Roll back NGM
first. No new TLS settings are required. Keep the existing network protections
for HTTP, the monitoring endpoints and etcd. This change does not add encryption.

- Dashboard checks the user's write privilege before issuing a 30-second
  grant for one configuration POST. NGM consumes it atomically. Queries,
  downloads and scrapes use no grants. See [the API examples](component/conprof/README.md).
- Check every PD instance that can serve Dashboard. A Dashboard without
  `token-v1` support (including the one in PD v8.5.7) cannot read Top SQL or
  download profiles from an upgraded NGM. A client with just the topology
  token can read but gets 403 on configuration changes. Move scripts that
  change settings to Dashboard's authenticated JSON endpoint.
  After switching NGM, allow Dashboard's five-second discovery cache to
  expire before checking reads. A request using stale credentials may
  return 502 and invalidate the cache. Check the live settings before
  repeating a configuration change.
- The trust boundary includes PD's etcd. Restrict the prefix
  `/ng-monitoring/config-writes/` to trusted services. Dashboard needs lease
  creation and put access. NGM needs read and delete access. Check any custom
  ACLs before deployment. An unavailable authorization service blocks writes.
  Correlate logs by `request_id`. Configuration audits retain their INFO
  severity even at WARN or ERROR. Include these events in log collection.
  On a persistence error, check both the live and saved values before retrying.
- NGM's own pprof is disabled by default. To use it locally, set
  `http.pprof-token-file` to a private file containing a separate high-entropy
  token (at least 32 bytes). Restart NGM and send that bearer token over
  loopback. Do not expose this route through a local proxy. Collection from
  TiDB, TiKV and PD uses separate endpoints.
- The built-in Prometheus remote write endpoint (`POST /api/v1/write`),
  queries and scrapes keep their existing access. Before upgrading, check
  actual client URLs, including installations that previously relied on
  automatic VictoriaMetrics routing. List each additional method and full
  path in [the allowlist](config/victoria-metrics-allowlist.toml.example).
  This includes protocol aliases, Pushgateway jobs, Graphite queries, VM
  readiness checks and VMUI assets. A legacy `*` enables supported extensions
  only. Storage administration, series deletion, configuration access and
  reload remain unavailable through these rules.
- Newly created private directories, SQLite files and logs use restrictive
  permissions. Check any cross-user log shipping and backup access. Existing
  files retain their modes.
