package cosmos

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"gopkg.in/yaml.v3"
)

// Config is the connector's YAML schema. Pointers distinguish omitted settings
// from explicit false, zero, and empty strings.
type Config struct {
	FullDocumentKey     *bool          `yaml:"full-document-key"`
	SkipBatchOverwrite  *bool          `yaml:"skip-batch-overwrite"`
	ServerTimeout       *time.Duration `yaml:"server-timeout"`
	PingTimeout         *time.Duration `yaml:"ping-timeout"`
	WriterBatchSize     *int           `yaml:"writer-batch-size"`
	DocPartition        *int64         `yaml:"doc-partition"`
	MaxPageSize         *int           `yaml:"max-page-size"`
	InitialSyncQuery    *string        `yaml:"initial-sync-query"`
	NamespaceFanout     *int           `yaml:"namespace-fanout"`
	MaxNamespaces       *int           `yaml:"cosmos-reader-max-namespaces"`
	DeletesCDC          *string        `yaml:"cosmos-deletes-cdc"`
	DeleteInterval      *time.Duration `yaml:"cosmos-delete-interval"`
	PartitionWorkers    *int           `yaml:"cosmos-parallel-partition-workers"`
	StreamDeletes       *bool          `yaml:"cosmos-stream-deletes-enabled"`
	PerNamespaceStreams *bool          `yaml:"per-namespace-streams"`
	Partitioning        *Partitioning  `yaml:"partitioning"`
}

// LoadConfig reads a local YAML file selected by the caller. Both absolute
// and relative paths are supported, so callers must supply a trusted path.
func LoadConfig(path string) (Config, error) {
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return Config{}, err
	}
	defer f.Close()
	var cfg Config
	decoder := yaml.NewDecoder(f)
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("reading Cosmos config %s: %w", path, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Config{}, fmt.Errorf("expected one YAML document in %s", path)
	}
	if cfg.Partitioning != nil {
		if err := cfg.Partitioning.validate(); err != nil {
			return Config{}, err
		}
	}
	return cfg, nil
}

func applySetting[T any](dst *T, value *T, name string, explicit func(string) bool) {
	if value != nil && (explicit == nil || !explicit(name)) {
		*dst = *value
	}
}

// Apply merges YAML into settings, preserving explicitly supplied flags.
// Pass nil for explicit when there are no overrides.
func (cfg Config) Apply(s *ConnectorSettings, explicit func(string) bool) {
	applySetting(&s.FullDocumentKey, cfg.FullDocumentKey, "full-document-key", explicit)
	applySetting(&s.SkipBatchOverwrite, cfg.SkipBatchOverwrite, "skip-batch-overwrite", explicit)
	applySetting(&s.ServerConnectTimeout, cfg.ServerTimeout, "server-timeout", explicit)
	applySetting(&s.PingTimeout, cfg.PingTimeout, "ping-timeout", explicit)
	applySetting(&s.WriterMaxBatchSize, cfg.WriterBatchSize, "writer-batch-size", explicit)
	applySetting(&s.TargetDocCountPerPartition, cfg.DocPartition, "doc-partition", explicit)
	applySetting(&s.MaxPageSize, cfg.MaxPageSize, "max-page-size", explicit)
	applySetting(&s.Query, cfg.InitialSyncQuery, "initial-sync-query", explicit)
	applySetting(&s.NamespaceFanout, cfg.NamespaceFanout, "namespace-fanout", explicit)
	applySetting(&s.MaxNumNamespaces, cfg.MaxNamespaces, "cosmos-reader-max-namespaces", explicit)
	if cfg.DeletesCDC != nil && (explicit == nil || !explicit("cosmos-deletes-cdc")) {
		s.WitnessMongoConnString = *cfg.DeletesCDC
		s.EmulateDeletes = s.WitnessMongoConnString != ""
	}
	applySetting(&s.DeletesCheckInterval, cfg.DeleteInterval, "cosmos-delete-interval", explicit)
	applySetting(&s.NumParallelPartitionWorkers, cfg.PartitionWorkers, "cosmos-parallel-partition-workers", explicit)
	applySetting(&s.WithDelete, cfg.StreamDeletes, "cosmos-stream-deletes-enabled", explicit)
	applySetting(&s.PerNamespaceStreams, cfg.PerNamespaceStreams, "per-namespace-streams", explicit)
	if cfg.Partitioning != nil {
		s.Partitioning = *cfg.Partitioning
	}
}

type Partitioning struct {
	Default    PartitionRule            `yaml:"default"`
	Namespaces map[string]PartitionRule `yaml:"namespaces"`
}

type PartitionRule struct {
	Strategy string                `yaml:"strategy"`
	Types    map[string]Boundaries `yaml:"types"`
}

// Boundaries preserves literal split points. The YAML decoder otherwise
// silently drops null entries when decoding into a slice of strings.
type Boundaries []string

func (b *Boundaries) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.SequenceNode {
		return fmt.Errorf("boundaries must be a list")
	}
	for _, item := range node.Content {
		if item.ShortTag() != "!!str" {
			return fmt.Errorf("line %d: expected a string boundary, quote numeric values", item.Line)
		}
	}
	return node.Decode((*[]string)(b))
}

func (p Partitioning) validate() error {
	if p.Default.Strategy != "" || p.Default.Types != nil {
		if _, err := p.Default.bounds(); err != nil {
			return fmt.Errorf("partitioning.default: %w", err)
		}
	}
	for ns, rule := range p.Namespaces {
		db, col, _ := strings.Cut(ns, ".")
		if db == "" || col == "" {
			return fmt.Errorf("expected database.collection, got %q", ns)
		}
		if _, err := rule.bounds(); err != nil {
			return fmt.Errorf("partitioning.namespaces.%s: %w", ns, err)
		}
	}
	return nil
}

func (r PartitionRule) bounds() ([]bson.RawValue, error) {
	switch r.Strategy {
	case "default":
		if r.Types != nil {
			return nil, fmt.Errorf("default strategy does not accept types")
		}
		return nil, nil
	case "fixed":
		if len(r.Types) != 1 {
			return nil, fmt.Errorf("fixed strategy currently requires exactly one entry in types")
		}
		for typ, boundaries := range r.Types {
			return boundaries.parse(typ)
		}
	}
	return nil, fmt.Errorf("unknown partitioning strategy %q", r.Strategy)
}

func (b Boundaries) parse(typ string) ([]bson.RawValue, error) {
	if len(b) == 0 {
		return nil, fmt.Errorf("fixed strategy requires at least one boundary for %q", typ)
	}
	bounds := make([]bson.RawValue, len(b))
	var previous string
	for i, boundary := range b {
		var value any = boundary
		switch typ {
		case "string":
		case "objectid":
			id, err := bson.ObjectIDFromHex(boundary)
			if err != nil {
				return nil, fmt.Errorf("invalid ObjectID boundary %q: %w", boundary, err)
			}
			value, boundary = id, id.Hex()
		default:
			return nil, fmt.Errorf("fixed type must be string or objectid, got %q", typ)
		}
		if i > 0 && previous >= boundary {
			return nil, fmt.Errorf("boundaries must be strictly increasing at %q", boundary)
		}
		previous = boundary
		bsonType, data, err := bson.MarshalValue(value)
		if err != nil {
			return nil, err
		}
		bounds[i] = bson.RawValue{Type: bsonType, Value: data}
	}
	return bounds, nil
}
