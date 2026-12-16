package options

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	connectorsv1 "github.com/adiom-data/dsync/gen/adiom/commands/connectors/v1"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
)

func TestCosmosConfigOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
full-document-key: true
doc-partition: 1234
writer-batch-size: 100
server-timeout: 42s
initial-sync-query: 'invalid until overridden'
cosmos-parallel-partition-workers: 7
per-namespace-streams: true
`), 0600))
	app := connectorsv1.NewCosmosFlagsApp(func(c *cli.Context) error {
		flags, err := connectorsv1.ParseCosmosFlags(c)
		require.NoError(t, err)
		s, err := cosmosSettingsFromFlags(flags, "source", AdditionalSettings{BaseThreadCount: 8}, c.IsSet)
		require.NoError(t, err)
		require.False(t, s.FullDocumentKey)
		require.True(t, s.PerNamespaceStreams)
		require.EqualValues(t, 1234, s.TargetDocCountPerPartition)
		require.Zero(t, s.WriterMaxBatchSize)
		require.Equal(t, 42*time.Second, s.ServerConnectTimeout)
		require.Equal(t, 7, s.NumParallelPartitionWorkers)
		require.Equal(t, 8, s.MaxNumNamespaces)
		require.Equal(t, "source", s.ConnectionString)
		require.Equal(t, `{"a":1}`, s.Query)
		return nil
	})
	globalPath := filepath.Join(t.TempDir(), "global.yaml")
	require.NoError(t, os.WriteFile(globalPath, []byte("verbosity: DEBUG\n"), 0600))
	flags, before := GetFlagsAndBeforeFunc()
	global := &cli.App{Flags: flags, Before: before, Action: func(c *cli.Context) error {
		require.Equal(t, "DEBUG", c.String("verbosity"))
		return app.Run(c.Args().Slice())
	}}
	require.NoError(t, global.Run([]string{"dsync", "--config", globalPath, "source", "--config", path, "--full-document-key=false", "--writer-batch-size=0", "-q", `{"a":1}`}))
}

func TestCosmosRejectsInvalidInitialSyncQuery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte("initial-sync-query: 'invalid'"), 0600))
	_, err := cosmosSettingsFromFlags(&connectorsv1.CosmosFlags{Config: path}, "source", AdditionalSettings{}, nil)
	require.ErrorContains(t, err, "initial-sync-query")
}
