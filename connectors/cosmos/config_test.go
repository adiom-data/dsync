package cosmos

import (
	"os"
	"path/filepath"
	"testing"

	"connectrpc.com/connect"
	mongoconn "github.com/adiom-data/dsync/connectors/mongo"
	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func loadTestConfig(t *testing.T, contents string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cosmos.yaml")
	require.NoError(t, os.WriteFile(path, []byte(contents), 0600))
	return LoadConfig(path)
}

func TestFixedPlan(t *testing.T) {
	cfg, err := loadTestConfig(t, `
partitioning:
  default:
    strategy: fixed
    types:
      objectid: ["abcdef0123456789abcdef01"]
  namespaces:
    db.strings:
      strategy: fixed
      types:
        string:
          - "b"
          - "c"
    db.auto:
      strategy: default
`)
	require.NoError(t, err)
	c := &conn{connectorSettings: ConnectorSettings{
		MaxNumNamespaces:            8,
		NumParallelPartitionWorkers: 1,
		ConnectorSettings:           mongoconn.ConnectorSettings{TargetDocCountPerPartition: 10},
	}}
	cfg.Apply(&c.connectorSettings, nil)
	plan := func(ns ...string) []*adiomv1.Partition {
		t.Helper()
		result, err := c.GeneratePlan(t.Context(), connect.NewRequest(&adiomv1.GeneratePlanRequest{
			Namespaces: ns, InitialSync: true,
		}))
		require.NoError(t, err)
		return result.Msg.Partitions
	}

	// No client is needed to plan fixed ranges, even for small collections.
	parts := plan("db.strings")
	require.Len(t, parts, 3)
	for i, p := range parts {
		require.Equal(t, "db.strings", p.Namespace)
		require.True(t, bson.Raw(p.Cursor).Lookup("halfOpen").Boolean())
		low, high := mongoconn.DecodeCursor(p.Cursor)
		if i == 0 {
			require.True(t, low.IsZero())
		} else {
			require.Equal(t, []string{"b", "c"}[i-1], low.StringValue())
		}
		if i == 2 {
			require.True(t, high.IsZero())
		} else {
			require.Equal(t, []string{"b", "c"}[i], high.StringValue())
		}
	}
	parts = plan("db.ids")
	require.Len(t, parts, 2)
	_, high := mongoconn.DecodeCursor(parts[0].Cursor)
	low, _ := mongoconn.DecodeCursor(parts[1].Cursor)
	require.Equal(t, "abcdef0123456789abcdef01", high.ObjectID().Hex())
	require.True(t, high.Equal(low))

	c.client = resumePlanningClient(t, bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(2)}})
	// The automatic override must still be planned alongside fixed ranges.
	parts = plan("db.auto", "db.strings", "db.ids")
	counts := make(map[string]int)
	for _, part := range parts {
		counts[part.Namespace]++
		if part.Namespace == "db.auto" {
			require.Empty(t, part.Cursor)
			require.EqualValues(t, 2, part.EstimatedCount)
		}
	}
	require.Equal(t, map[string]int{"db.auto": 1, "db.strings": 3, "db.ids": 2}, counts)
}

func TestInvalidConfig(t *testing.T) {
	for _, rule := range []string{
		"{strategy: auto}",
		"{strategy: default, types: {string: [b]}}",
		"{strategy: fixed}",
		"{strategy: fixed, types: {}}",
		"{strategy: fixed, types: {string: [b], objectid: [abcdef0123456789abcdef01]}}",
		"{strategy: fixed, types: {string: [b], string: [c]}}",
		"{strategy: fixed, types: {string: [123]}}",
		"{strategy: fixed, types: {string: []}}",
		"{strategy: fixed, types: {string: [a, null, c]}}",
		"{strategy: fixed, types: {string: [c,b]}}",
		"{strategy: fixed, types: {string: [b,b]}}",
		"{strategy: fixed, types: {int: [a]}}",
		"{strategy: fixed, types: {objectid: [invalid]}}",
		"{strategy: fixed, types: {objectid: [abcdef0123456789abcdef01, ABCDEF0123456789ABCDEF01]}}",
		"{strategy: fixed, type: string, boundaries: [a]}",
	} {
		_, err := loadTestConfig(t, "partitioning:\n  namespaces:\n    db.col: "+rule)
		require.Error(t, err, rule)
	}
	for _, invalid := range []string{"unknown: true", "partitioning: {namespaces: {db: {strategy: default}}}", "{}\n---\n{}"} {
		_, err := loadTestConfig(t, invalid)
		require.Error(t, err)
	}
}
