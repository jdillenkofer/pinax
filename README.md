# pinax

`pinax` is a local reimplementation of DynamoDB with an AWS-compatible JSON API.

## Current scope

- SQLite storage backend (`mattn/go-sqlite3`)
- Embedded SQL migrations (`golang-migrate` + `iofs`)
- DynamoDB-style target routing (`X-Amz-Target`)
- Registered DynamoDB API operations (handler registration does not imply full AWS parity):
  - Tables: `CreateTable`, `DescribeTable`, `ListTables`, `DeleteTable`, `UpdateTable`, `DescribeLimits`, `DescribeEndpoints`
  - Items and queries: `PutItem`, `GetItem`, `DeleteItem`, `UpdateItem`, `Query`, `Scan`
  - Batch and transactions: `BatchGetItem`, `BatchWriteItem`, `TransactGetItems`, `TransactWriteItems`
  - TTL: `UpdateTimeToLive`, `DescribeTimeToLive`
  - Backups and point-in-time recovery: `CreateBackup`, `DescribeBackup`, `ListBackups`, `DeleteBackup`, `RestoreTableFromBackup`, `UpdateContinuousBackups`, `DescribeContinuousBackups`, `RestoreTableToPointInTime`
  - PartiQL: `ExecuteStatement`, `BatchExecuteStatement`, `ExecuteTransaction`
  - Streams: `ListStreams`, `DescribeStream`, `GetShardIterator`, `GetRecords`
  - Tags: `TagResource`, `UntagResource`, `ListTagsOfResource`
  - Resource policies: `PutResourcePolicy`, `GetResourcePolicy`, `DeleteResourcePolicy`
- SigV4 authentication middleware
- Lua-based request authorization

This is a local DynamoDB-compatible implementation, not a complete AWS DynamoDB replacement. Registered handlers may support only a subset of AWS behavior. APIs not currently registered include global-table management, import/export, Kinesis data-stream destinations, and contributor insights. See the conformance tests and `internal/httpapi/testdata/conformance_known_differences.json` for compatibility coverage and known differences.

## Run

```bash
go run ./cmd/pinax
```

Server defaults:

- bind address: `0.0.0.0`
- port: `8000`
- monitoring port: `9090`
- monitoring port enabled: `true`
- region: `eu-central-1`
- sqlite db: `./pinax.db`

## Settings

Settings are loaded from command-line flags and environment variables.
Environment values override only explicitly set fields, matching the merge model used in `pithos`.

### Core flags

- `-authenticationEnabled`
- `-region`
- `-bindAddress`
- `-port`
- `-monitoringPort`
- `-monitoringPortEnabled`
- `-dbPath`
- `-authorizerPath`
- `-trustForwardedHeaders`
- `-trustedProxyCIDRs`
- `-logLevel`

### Core environment variables

- `PINAX_AUTHENTICATION_ENABLED`
- `PINAX_REGION`
- `PINAX_BIND_ADDRESS`
- `PINAX_PORT`
- `PINAX_MONITORING_PORT`
- `PINAX_MONITORING_PORT_ENABLED`
- `PINAX_DB_PATH`
- `PINAX_AUTHORIZER_PATH`
- `PINAX_TRUST_FORWARDED_HEADERS`
- `PINAX_TRUSTED_PROXY_CIDRS`
- `PINAX_LOG_LEVEL`
- credentials:
  - `PINAX_CREDENTIALS_0_ACCESS_KEY_ID`
  - `PINAX_CREDENTIALS_0_SECRET_ACCESS_KEY`
  - `PINAX_CREDENTIALS_1_ACCESS_KEY_ID`
  - ...

## Monitoring endpoints

`/health` and `/metrics` are served on the monitoring port (default `9090`) rather than the DynamoDB API port.

Examples:

```bash
curl -sS http://localhost:9090/health
curl -sS http://localhost:9090/metrics
```

## Table identifiers

`pinax` uses three related table identifiers in different contexts:

- `table_name`: the logical DynamoDB table name from API requests and responses (for example `orders`).
- `table_key`: the internal storage key used in SQLite rows and foreign keys. It is built exactly as `<account_id>#<table_name>` (`scopedTableKeyFromAccountAndName`).
  - `account_id` comes from request context; if missing/blank it defaults to `000000000000`.
  - logical `table_name` is recovered from `table_key` by splitting on the first `#`.
- `table_arn`: the ARN-form identifier used for resource-addressed APIs. For local mode, it is built as `arn:aws:dynamodb:local:<account_id>:table/<table_name>`.

## Authorization script

If no authorizer file is found:

- with credentials configured: only authenticated requests are allowed
- without credentials configured: all requests are allowed

Example authorizer (`authorizer.lua`):

```lua
function authorizeRequest(request)
  return request:hasAccessKeyId()
    and request:isOperationIn({"GetItem", "Query", "Scan"})
    and request:tableHasPrefix("dev_")
end
```

## Testing

Unit tests:

```bash
go test ./...
```

Integration tests (mirrors `pithos` style flag):

```bash
go test ./... -integration
```

Run conformance checks against DynamoDB Local (requires local container on `http://localhost:8000` or custom endpoint):

```bash
PINAX_CONFORMANCE_DDB_LOCAL_ENDPOINT=http://localhost:8000 go test ./internal/httpapi -integration -run Conformance
```

Run the optional stress conformance profile (larger pagination and concurrent writes):

```bash
PINAX_CONFORMANCE_DDB_LOCAL_ENDPOINT=http://localhost:8000 PINAX_CONFORMANCE_STRESS=1 go test ./internal/httpapi -integration -run ConformanceStress
```

Known conformance differences are tracked in `internal/httpapi/testdata/conformance_known_differences.json`.
When extending conformance coverage, prefer fixing parity gaps first and only add entries to this file when the difference is intentional or externally constrained.
Stale or unknown entries are treated as test failures to keep the registry current.

## Optimistic locking

`pinax` follows the DynamoDB optimistic locking pattern using standard condition and update expressions.
It does not provide a custom versioning API and does not auto-manage version attributes.

Recommended pattern:

- create: `ConditionExpression` with `attribute_not_exists(pk)` and set `version` to `1`
- update: `ConditionExpression` with `version = :expected` and bump version in the same write
- delete: `ConditionExpression` with `version = :expected`

Single-item optimistic update example:

```text
UpdateExpression:    SET #v = #v + :one, #payload = :payload
ConditionExpression: #v = :expected
ExpressionAttributeNames:
  #v -> version
  #payload -> payload
ExpressionAttributeValues:
  :one -> {"N":"1"}
  :expected -> {"N":"7"}
  :payload -> {"S":"next"}
```

Failure semantics:

- stale single-item writes return `ConditionalCheckFailedException`
- stale transactional writes return `TransactionCanceledException` with ordered cancellation reasons

Transactional optimistic update example:

```text
TransactWriteItems:
  - Update:
      TableName: users
      Key: { pk: {"S":"u#1"} }
      UpdateExpression: SET #v = #v + :one, #state = :next
      ConditionExpression: #v = :expected
      ExpressionAttributeNames:
        #v -> version
        #state -> state
      ExpressionAttributeValues:
        :one -> {"N":"1"}
        :expected -> {"N":"12"}
        :next -> {"S":"active"}
```

Application retry guidance:

- on stale write errors, re-read the item, re-apply business logic, and retry with the new expected version
- do not rely on implicit version management; keep version writes explicit in expressions
