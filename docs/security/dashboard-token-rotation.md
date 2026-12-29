> Historical procedure for older `token-v1` deployments only. Current servers
> publish `mtls-v1`. See [HTTPS migration and revocation](https.md).

# Dashboard token rotation and emergency revocation

ng-monitoring generates a random 32-byte bearer token for Dashboard-only APIs.
This procedure covers that token's automatic rotation and emergency revocation.
It does not change etcd access controls, encrypt the topology record, or add TLS
to the HTTP listener.

## Automatic rotation

The topology keeper checks for rotation on its normal refresh cycle, currently
every 30 seconds. A replacement is due 24 hours after process startup or the last
confirmed rotation. The `token-v1` scheme, etcd key, JSON fields, and HTTP header
remain unchanged. Dashboard versions that already consume `token-v1` do not need
a protocol update.

Rotation follows this sequence:

1. Generate one candidate with `crypto/rand` and start accepting it alongside the
   current token before publishing it.
2. Publish the candidate in the existing atomic `info`/`ttl` transaction. A lost
   acknowledgment can mean the value is already visible, so failed attempts
   continue accepting and retrying the same candidate.
3. After a successful acknowledgment, use the candidate as the current token and
   accept the previous token for another five minutes. This covers Dashboard's
   five-second topology cache and ordinary in-flight requests. Republishing
   topology information does not extend this grace period.
4. Reject the previous token at the grace deadline. Requests already authorized
   before the deadline are allowed to finish.

If topology publication fails, the keeper retries and still attempts to refresh
the existing liveness entry. Rotation is delayed until
publication can be confirmed; the current token is retained to preserve access.
This is not a hard token-expiry guarantee during an etcd outage. A pending token
may also remain accepted when publication is ambiguous. Use the restart procedure
below for emergency revocation rather than waiting for automatic rotation.

## Revoke a compromised token

1. Identify every affected ng-monitoring process and its advertised address.
   Establish a maintenance window: restarting NGM briefly interrupts monitoring
   requests and may interrupt profiling. If an attacker can still read etcd or
   observe the HTTP connection, first contain that access; otherwise they can
   obtain the replacement token too.
2. Securely retain an authorized test client's old token and verify that it can
   access the protected, read-only `GET /config` endpoint before the restart.
   Use the `X-Ng-Monitoring-Dashboard-Token` header. Do not record the token or
   response contents in logs, command history, process arguments, or tickets.
3. Restart each affected **ng-monitoring process** using its deployment's normal
   service-management procedure. A new process generates a fresh token and does
   not retain a grace period for tokens from its predecessor. Configuration
   reload (`SIGHUP`) does not revoke the token.
4. After startup and topology publication, verify the old token receives HTTP 401
   directly from each replaced NGM instance. Verify that a securely obtained new
   token receives HTTP 200 from `GET /config` and Dashboard can query Top SQL and
   profiling normally. Check public `/health` separately for process health;
   it does not establish successful authentication.
5. Confirm no old process is still serving requests. Record process identities,
   restart times, and status codes, without recording credentials. A rolling
   restart is not complete revocation until every affected old process is gone.

Dashboard refreshes cached topology after five seconds or an upstream HTTP 401.
Its proxy maps that internal authentication failure to HTTP 502; a request during
a restart can therefore fail transiently and need retrying. Token rotation does
not invalidate the user's Dashboard login session.

The `info` record remains persistent and contains the token in plaintext. Old
records do not become valid credentials for a fresh process, but this procedure
does not remove historical records or protect current credentials from etcd
readers. Storage, transport protection, and topology cleanup remain separate work.

## CI coverage

The regular Go suite includes token generation, rotation grace, stable retry after
ambiguous publication, repeated rotation, restart revocation, and live HTTP
validator coverage. An embedded-etcd case verifies failed publication, retry,
atomic credential/liveness updates, and ordinary TTL-only refreshes. CI also runs
the token and HTTP middleware cases with race detection.
