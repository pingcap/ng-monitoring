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
  path = "log"
  
  # Log level: DEBUG, INFO, WARN, ERROR
  level = "INFO"
  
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

Summary accepts `order_by` (or `orderBy`) with `cpu` (the default), `network`,
`logical_io`, `logical_read`, `logical_write`, or `block_read`. Network usage
sums incoming and outgoing bytes. Logical IO sums logical read and write bytes.
TiKV also supports `group_by=region` alongside `table` and `db` aggregation.
TiKV reports its unselected regions as one bucket, which contributes to Other.
For TiKV versions that report RocksDB block reads, `block_read` returns counts
per window. Divide by the window duration in seconds to obtain reads per second.
Unrecognized sort values use CPU for compatibility with older clients. Top SQL
uses whole-second windows and rounds positive windows shorter than one second
up to one second. A zero, negative, or malformed window returns HTTP 400.

For `top > 0`, Summary ranks SQL digests by cumulative usage of the selected metric
in the embedded VictoriaMetrics engine, then fetches the selected SQL/plan curves
and an Other aggregate. Primary curves are read before auxiliary metrics. Independent reads
within each stage share half of VM’s configured `search.maxConcurrentRequests` across requests, rounded down
and bounded to one through six slots. A request
that finds every slot busy waits for its first slot at most as long as VM's own admission
wait — min(`search.maxQueryDuration`, `search.maxQueueDuration`), both settable through the
`[tsdb]` configuration section — then fails with a queue wait timeout instead of piling up
without limit when no caller deadline exists.
After contention for VM memory or query slots, unfinished reads retry once serially
within the caller's budget. Different table series for the same SQL/plan are summed.
Network and logical IO summaries count a missing input/output or read/write side
as zero.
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
can appear in the residual Other. Negative residuals fail the query beyond a
small floating-point rounding allowance for aggregates at or above 2^53.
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

<!-- VERSION_PLACEHOLDER: v8.5.4 -->

<!-- VERSION_PLACEHOLDER: v8.2.0-alpha -->
