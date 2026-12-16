# Cosmos DB for MongoDB connector configuration

Pass `--config cosmos.yaml` after the Cosmos connection URI. A `--config`
before the URI selects the global dsync configuration. The connector file
accepts the connector's flag names without leading dashes. Explicit arguments
override YAML, including `--full-document-key=false`. Unspecified settings keep
their existing defaults. Supply the connection URI separately.

```yaml
full-document-key: true
per-namespace-streams: true
server-timeout: 15s
doc-partition: 50000
partitioning:
  default:
    strategy: default
  namespaces:
    sales.customers:
      strategy: fixed
      types:
        string:
          - "b"
          - "c"
    sales.orders:
      strategy: fixed
      types:
        objectid: ["650000000000000000000000", "660000000000000000000000"]
```

Rules apply to initial sync on `_id`. A fully qualified source namespace
overrides `partitioning.default`. If both are absent, the connector uses
`strategy: default`. Rules do not select collections or change CDC.

- **default** uses the existing planner. It can split large collections by
  ObjectID timestamp and falls back to one partition for other types.
- **fixed** requires exactly one entry in `types`, either `string` or
  `objectid`. Its value must be a nonempty list of strictly increasing
  boundaries. Inline and multiline lists are equivalent. For `["b", "c"]`,
  the filters are `_id < "b"`, `"b" <= _id < "c"`, and `_id >= "c"`.
  The planner skips counting and automatic splitting, so partition counts
  are independent of `doc-partition` and document estimates are unavailable.

Use fixed ranges only when all documents have the declared BSON `_id` type.
MongoDB comparison filters can skip values of other types. Use binary string
ordering for `string`. For `objectid`, use the 24 hexadecimal digits inside
`ObjectId("650000000000000000000000")`. The connector converts each boundary
to a BSON ObjectID and compares all 12 bytes. Quote boundaries to preserve
their literal values. Generate a new plan to change
the boundaries of an existing sync.

## Other Go consumers

Use `cfg, err := cosmos.LoadConfig(path)` and check the error. Call
`cfg.Apply(&settings, nil)` on a `cosmos.ConnectorSettings` value, then apply
any programmatic overrides. Alternatively, pass a function such as `c.IsSet`
in place of `nil` to preserve explicit flags already in settings. Check
`settings.Validate()` before calling `cosmos.NewConn(settings)`.

## Live checks

Set `COSMOS_FIXED_TEST_URI` to a Cosmos DB for MongoDB RU test account and run
`go test -count=1 -v -run '^TestCosmosLiveFixedPartitions$' ./connectors/cosmos`.
The test creates an isolated database, provisions one 400 RU/s collection at a
time, and removes the database afterward. It checks fixed ranges on sharded
and unsharded collections, including duplicate IDs across tenants.

Setting `COSMOS_TEST_BATCH_OVERWRITE=1` additionally reproduces the known
destination overwrite issue. Those checks are expected to fail when the sink
matches only `_id` and multiple tenants share an ID.
