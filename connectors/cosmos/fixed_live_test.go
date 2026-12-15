package cosmos

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"golang.org/x/sync/errgroup"
)

// Opt in with a Cosmos DB MongoDB RU test account. Create only one 400 RU/s
// collection at a time and remove the isolated database even on test failure.
func TestCosmosLiveFixedPartitions(t *testing.T) {
	uri := os.Getenv("COSMOS_FIXED_TEST_URI")
	if uri == "" {
		t.Skip("set COSMOS_FIXED_TEST_URI for live Cosmos partition tests")
	}
	name := "dsync_fixed_" + uuid.NewString()
	path := filepath.Join(t.TempDir(), "cosmos.yaml")
	require.NoError(t, os.WriteFile(path, []byte(fmt.Sprintf(`
full-document-key: true
initial-sync-query: '{"_id":{"$exists":true}}'
max-page-size: 1
ping-timeout: 15s
partitioning:
  default:
    strategy: fixed
    types:
      string:
        - "b"
        - "c"
  namespaces:
    %[1]s.sharded_objectid: &ids
      strategy: fixed
      types:
        objectid:
          - "650000000000000000000002"
          - "650000000000000000000004"
    %[1]s.plain_objectid: *ids
`, name)), 0600))
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	var settings ConnectorSettings
	settings.ConnectionString = uri
	cfg.Apply(&settings, nil)
	require.NoError(t, settings.Validate())
	source := NewConn(settings).(*conn)
	t.Cleanup(source.Teardown)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	db := source.client.Database(name)
	require.NoError(t, db.RunCommand(ctx, bson.D{{Key: "customAction", Value: "CreateDatabase"}}).Err())
	t.Logf("Created %s", name)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		require.NoError(t, db.Drop(cleanup))
		t.Logf("Removed %s", name)
	})

	for _, kind := range []string{"plain", "sharded"} {
		for _, typ := range []string{"string", "objectid"} {
			col := kind + "_" + typ
			t.Run(col, func(t *testing.T) {
				cmd := bson.D{{Key: "customAction", Value: "CreateCollection"}, {Key: "collection", Value: col}, {Key: "offerThroughput", Value: 400}}
				if kind == "sharded" {
					cmd = append(cmd, bson.E{Key: "shardKey", Value: "tenant"})
				}
				require.NoError(t, db.RunCommand(ctx, cmd).Err())
				collection := db.Collection(col)
				defer func() { require.NoError(t, collection.Drop(ctx)) }()
				fields, err := getShardKeyFields(ctx, collection)
				require.NoError(t, err)
				if kind == "sharded" {
					require.Equal(t, []string{"tenant"}, fields)
				} else {
					require.Empty(t, fields)
				}
				ids := []any{"a", "az", "b", "ba", "c", "z"}
				tenants := []string{"north"}
				if kind == "sharded" {
					tenants = append(tenants, "south")
				}
				want := make([][]bson.M, 3)
				for i := range ids {
					if typ == "objectid" {
						id, err := bson.ObjectIDFromHex(fmt.Sprintf("65000000000000000000000%d", i))
						require.NoError(t, err)
						ids[i] = id
					}
					for _, tenant := range tenants {
						doc := bson.M{"_id": ids[i], "tenant": tenant, "value": fmt.Sprintf("%s-%d", tenant, i)}
						want[i/2] = append(want[i/2], doc)
						_, err := collection.InsertOne(ctx, doc)
						require.NoError(t, err)
					}
				}
				plan, err := source.GeneratePlan(ctx, connect.NewRequest(&adiomv1.GeneratePlanRequest{
					InitialSync: true, Namespaces: []string{name + "." + col},
				}))
				require.NoError(t, err)
				require.Len(t, plan.Msg.Partitions, 3)
				got := make([][]bson.M, 3)
				group, readCtx := errgroup.WithContext(ctx)
				for i, part := range plan.Msg.Partitions {
					group.Go(func() error {
						var cursor []byte
						for {
							page, err := source.ListData(readCtx, connect.NewRequest(&adiomv1.ListDataRequest{
								Partition: part, Cursor: cursor, Type: adiomv1.DataType_DATA_TYPE_MONGO_BSON,
							}))
							if err != nil {
								return err
							}
							if len(page.Msg.Data) > 1 {
								return fmt.Errorf("expected max-page-size 1, got %d documents", len(page.Msg.Data))
							}
							for _, raw := range page.Msg.Data {
								var row bson.M
								if err := bson.Unmarshal(raw, &row); err != nil {
									return err
								}
								got[i] = append(got[i], row)
							}
							cursor = page.Msg.NextCursor
							if len(cursor) == 0 {
								return nil
							}
						}
					})
				}
				require.NoError(t, group.Wait())
				for i, rows := range got {
					require.ElementsMatch(t, want[i], rows, "partition %d", i)
				}
				t.Logf("Verified all documents, shard fields %v, partition sizes %d/%d/%d", fields, len(got[0]), len(got[1]), len(got[2]))
				if kind == "sharded" && os.Getenv("COSMOS_TEST_BATCH_OVERWRITE") == "1" {
					t.Run("destination", func(t *testing.T) {
						testBatchOverwrite(t, ctx, source, collection, got)
					})
				}
			})
		}
	}
}

// Separate opt-in reproduction of the known sink issue. Replay into the
// populated test collection, which has duplicate IDs across tenants.
func testBatchOverwrite(t *testing.T, ctx context.Context, sink *conn, collection *mongo.Collection, partitions [][]bson.M) {
	var expected []bson.M
	for _, rows := range partitions {
		expected = append(expected, rows...)
	}
	for _, stage := range []string{"replay", "overwrite"} {
		t.Run(stage, func(t *testing.T) {
			var data [][]byte
			for _, row := range expected {
				if stage == "overwrite" {
					row["value"] = "updated-" + row["value"].(string)
				}
				raw, err := bson.Marshal(row)
				require.NoError(t, err)
				data = append(data, raw)
			}
			_, err := sink.WriteData(ctx, connect.NewRequest(&adiomv1.WriteDataRequest{
				Namespace: collection.Database().Name() + "." + collection.Name(),
				Data:      data, Type: adiomv1.DataType_DATA_TYPE_MONGO_BSON,
			}))
			require.NoError(t, err)
			cur, err := collection.Find(ctx, bson.D{})
			require.NoError(t, err)
			var actual []bson.M
			require.NoError(t, cur.All(ctx, &actual))
			require.ElementsMatch(t, expected, actual)
		})
	}
}
