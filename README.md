# Next Generation Monitoring Server

## Build

```shell
make
```

## Arguments

```shell
$ bin/ng-monitoring-server --help
  Usage of bin/ng-monitoring-server:
        --address string             TCP address to listen for HTTPS connections
        --advertise-address string   tidb server advertise IP
        --config string              config file path
        --log.path string            Log path of ng monitoring server
        --pd.endpoints strings       Addresses of PD instances within the TiDB cluster. Multiple addresses are separated by commas, e.g. --pd.endpoints 10.0.0.1:2379,10.0.0.2:2379
        --retention-period string    Data with timestamps outside the retentionPeriod is automatically deleted
                                     The following optional suffixes are supported: h (hour), d (day), w (week), y (year). If suffix isn't set, then the duration is counted in months (default "1")
        --storage.path string        Storage path of ng monitoring server
pflag: help requested
```

## Configure HTTPS before startup

Copy [the configuration template](config/config.toml.example) and supply your
own addresses and certificates. Read the [migration steps](docs/security/https.md)
before upgrading an existing deployment. The server requires inbound HTTPS and
outbound cluster TLS. A deployment using plaintext needs preparation first.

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
$ bin/ng-monitoring-server --config /etc/ngm/config.toml

# Another shell session
$ pkill -SIGHUP ng-monitoring-server
```

SIGHUP updates PD endpoints only. Restart to apply changes to certificates,
client identities or VictoriaMetrics routes.

<!-- VERSION_PLACEHOLDER: v8.1.0-alpha -->

<!-- VERSION_PLACEHOLDER: v8.2.0-alpha -->
