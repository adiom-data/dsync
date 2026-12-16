package mongo

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/adiom-data/dsync/connectors/util"
	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/adiom-data/dsync/gen/adiom/v1/adiomv1connect"
	"github.com/adiom-data/dsync/protocol/iface"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	moptions "go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type ConnectorSettings struct {
	ConnectionString string

	ServerConnectTimeout       time.Duration
	PingTimeout                time.Duration
	WriterMaxBatchSize         int   // applies to batch inserts only; 0 means no limit
	TargetDocCountPerPartition int64 //target number of documents per partition (256k docs is 256MB with 1KB average doc size)
	SampleFactor               int   // a factor to determine how many extra samples per partition are used
	MaxPageSize                int
	NamespaceFanout            int
	DocumentDBSamplingFanout   int
	PerNamespaceStreams        bool
	SkipBatchOverwrite         bool
	FullDocumentKey            bool

	Query string // query filter, as a v2 Extended JSON string, e.g., '{\"x\":{\"$gt\":1}}'"
}

const (
	defaultNamespaceFanoutLimit          = 100
	defaultDocumentDBSamplingFanoutLimit = 100
)

func setDefault[T comparable](field *T, defaultValue T) {
	if *field == *new(T) {
		*field = defaultValue
	}
}

type bufferData struct {
	data [][]byte
	err  error
}

type buffer struct {
	ctr     int64
	ch      <-chan bufferData
	last    *adiomv1.ListDataResponse
	cleanup *time.Timer
	err     error
}

type conn struct {
	adiomv1connect.UnimplementedConnectorServiceHandler
	client *mongo.Client

	settings ConnectorSettings
	flavor   MongoFlavor

	nextCursorID    atomic.Int64
	ctx             context.Context
	cancel          context.CancelFunc
	buffersMutex    sync.RWMutex
	buffers         map[int64]buffer
	cleanupInterval time.Duration

	query bson.D
}

// get all database names except system databases
func getAllDatabases(ctx context.Context, client *mongo.Client) ([]string, error) {
	dbNames, err := client.ListDatabaseNames(ctx, bson.M{})
	if err != nil {
		return nil, err
	}

	dbs := slices.DeleteFunc(dbNames, func(d string) bool {
		return slices.Contains(ExcludedDBListForIC, d)
	})

	return dbs, nil
}

// get all collections in a database except system collections
func getAllCollections(ctx context.Context, client *mongo.Client, dbName string) ([]string, error) {
	collectionsAll, err := client.Database(dbName).ListCollectionNames(ctx, bson.M{})
	if err != nil {
		return nil, err
	}

	//remove all system collections that match the pattern
	r, _ := regexp.Compile(ExcludedSystemCollPattern)
	collections := slices.DeleteFunc(collectionsAll, func(n string) bool {
		return r.Match([]byte(n))
	})

	return collections, nil
}

func GetCol(client *mongo.Client, ns string) (*mongo.Collection, iface.Namespace, bool) {
	n, ok := ToNS(ns)
	return client.Database(n.Db).Collection(n.Col), n, ok
}

func ToNS(ns string) (iface.Namespace, bool) {
	db, col, ok := strings.Cut(ns, ".")
	return iface.Namespace{Db: db, Col: col}, ok
}

func NamespacePartitions(ctx context.Context, namespaces []string, client *mongo.Client) ([]*adiomv1.Partition, error) {
	var dbsToResolve []string //database names that we need to resolve
	var partitions []*adiomv1.Partition

	if len(namespaces) < 1 {
		var err error
		dbsToResolve, err = getAllDatabases(ctx, client)
		if err != nil {
			return nil, err
		}
	} else {
		// iterate over provided namespaces
		// if it has a dot, then it is a fully qualified namespace
		// otherwise, it is a database name to resolve
		for _, ns := range namespaces {
			db, _, isFQN := strings.Cut(ns, ".")
			if isFQN {
				partitions = append(partitions, &adiomv1.Partition{
					Namespace: ns,
				})
			} else {
				dbsToResolve = append(dbsToResolve, db)
			}
		}
	}

	slog.Debug(fmt.Sprintf("Databases to resolve: %v", dbsToResolve))

	//iterate over unresolved databases and get all collections
	for _, db := range dbsToResolve {
		cols, err := getAllCollections(ctx, client, db)
		if err != nil {
			return nil, err
		}
		for _, col := range cols {
			partitions = append(partitions, &adiomv1.Partition{
				Namespace: fmt.Sprintf("%v.%v", db, col),
			})
		}
	}

	return partitions, nil
}

func findLargestID(ctx context.Context, col *mongo.Collection) (bson.RawValue, error) {
	res, err := col.Find(ctx, bson.M{}, options.Find().SetSort(bson.M{"_id": -1}).SetLimit(1).SetProjection(bson.D{{"_id", 1}}))
	if err != nil {
		return bson.RawValue{}, fmt.Errorf("err in find: %w", err)
	}
	defer res.Close(ctx)
	for res.Next(ctx) {
		return res.Current.Lookup("_id"), nil
	}
	if res.Err() != nil {
		return bson.RawValue{}, fmt.Errorf("err in iterating: %w", res.Err())
	}
	return bson.RawValue{}, nil
}

func findSmallestID(ctx context.Context, col *mongo.Collection) (bson.RawValue, error) {
	res, err := col.Find(ctx, bson.M{}, options.Find().SetSort(bson.M{"_id": 1}).SetLimit(1).SetProjection(bson.D{{"_id", 1}}))
	if err != nil {
		return bson.RawValue{}, fmt.Errorf("err in find: %w", err)
	}
	defer res.Close(ctx)
	for res.Next(ctx) {
		return res.Current.Lookup("_id"), nil
	}
	if res.Err() != nil {
		return bson.RawValue{}, fmt.Errorf("err in iterating: %w", res.Err())
	}
	return bson.RawValue{}, nil
}

// GeneratePlan implements adiomv1connect.ConnectorServiceHandler.
func (c *conn) GeneratePlan(ctx context.Context, r *connect.Request[adiomv1.GeneratePlanRequest]) (*connect.Response[adiomv1.GeneratePlanResponse], error) {
	partitions, err := NamespacePartitions(ctx, r.Msg.GetNamespaces(), c.client)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}

	var updatesPartitions []*adiomv1.UpdatesPartition

	if r.Msg.GetUpdates() {
		if c.settings.PerNamespaceStreams {
			// TODO: maybe parallelize
			for _, partition := range partitions {
				ns, _ := ToNS(partition.Namespace)
				col := c.client.Database(ns.Db).Collection(ns.Col)
				resumeToken, err := getLatestResumeToken(ctx, col)
				if err != nil {
					slog.Error(fmt.Sprintf("Failed to get latest resume token for ns %v: %v", partition.GetNamespace(), err))
					return nil, connect.NewError(connect.CodeInternal, err)
				}

				updatesPartitions = append(updatesPartitions, &adiomv1.UpdatesPartition{
					Namespaces: []string{partition.GetNamespace()},
					Cursor:     resumeToken,
				})
			}
		} else {
			resumeToken, err := getLatestResumeToken(ctx, c.client)
			if err != nil {
				slog.Error(fmt.Sprintf("Failed to get latest resume token: %v", err))
				return nil, connect.NewError(connect.CodeInternal, err)
			}

			var updatesNamespaces []string
			if len(r.Msg.GetNamespaces()) > 0 {
				for _, partition := range partitions {
					updatesNamespaces = append(updatesNamespaces, partition.GetNamespace())
				}
			}
			updatesPartitions = []*adiomv1.UpdatesPartition{{Namespaces: updatesNamespaces, Cursor: resumeToken}}
		}
	}

	done := make(chan struct{})
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(c.planningFanoutLimit())
	var finalPartitions []*adiomv1.Partition
	ch := make(chan *adiomv1.Partition)

	go func() {
		defer close(done)
		for p := range ch {
			finalPartitions = append(finalPartitions, p)
		}
	}()

	for _, partition := range partitions {
		if !r.Msg.GetInitialSync() {
			break
		}
		eg.Go(func() error {
			ns, _ := ToNS(partition.Namespace)
			col := c.client.Database(ns.Db).Collection(ns.Col)

			lowest, err := findSmallestID(ctx, col)
			if err != nil {
				return fmt.Errorf("err finding smallest id: %w", err)
			}
			high, err := findLargestID(ctx, col)
			if err != nil {
				return fmt.Errorf("err finding largest id: %w", err)
			}
			if !lowest.IsZero() && !high.IsZero() && lowest.Type != high.Type {
				return fmt.Errorf("mixed _id types not supported in %v: found %v and %v", partition.Namespace, lowest.Type, high.Type)
			}

			count, err := col.EstimatedDocumentCount(ctx)
			if err != nil {
				return err
			}
			if count < c.settings.TargetDocCountPerPartition*2 {
				ch <- &adiomv1.Partition{
					Namespace:      partition.GetNamespace(),
					EstimatedCount: uint64(count),
					Cursor:         EncodeCursor(bson.RawValue{}, high),
				}
				return nil
			}
			numSamples := (count / c.settings.TargetDocCountPerPartition) * int64(c.settings.SampleFactor)
			if numSamples*21 >= count {
				return fmt.Errorf("too many samples requested (%v of %v)- adjust sample factor or target documents per partition", numSamples, count)
			}
			if numSamples > 1000000 {
				slog.Warn("More than 1000000 samples requested", "samples", numSamples)
			}
			slog.Debug("Getting samples for namespace", "namespace", partition.GetNamespace(), "samples", numSamples)
			ids, err := c.sampleIDs(ctx, col, numSamples)
			if err != nil {
				return fmt.Errorf("error getting %v samples for partition: %w", numSamples, err)
			}
			var factorCount = c.settings.SampleFactor / 2
			var low bson.RawValue
			for _, id := range ids {
				if factorCount > 0 {
					factorCount -= 1
					continue
				}
				factorCount = c.settings.SampleFactor - 1
				high := id
				ch <- &adiomv1.Partition{
					Namespace:      partition.GetNamespace(),
					EstimatedCount: uint64(c.settings.TargetDocCountPerPartition),
					Cursor:         EncodeCursor(low, high),
				}
				low = high
			}
			ch <- &adiomv1.Partition{
				Namespace:      partition.GetNamespace(),
				EstimatedCount: uint64(c.settings.TargetDocCountPerPartition),
				Cursor:         EncodeCursor(low, high),
			}
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		close(ch)
		return nil, err
	}
	close(ch)
	<-done

	return connect.NewResponse(&adiomv1.GeneratePlanResponse{
		Partitions:        finalPartitions,
		UpdatesPartitions: updatesPartitions,
	}), nil
}

func (c *conn) planningFanoutLimit() int {
	if c.settings.NamespaceFanout > 0 {
		return c.settings.NamespaceFanout
	}
	return defaultNamespaceFanoutLimit
}

// GetInfo implements adiomv1connect.ConnectorServiceHandler.
func (c *conn) GetInfo(ctx context.Context, r *connect.Request[adiomv1.GetInfoRequest]) (*connect.Response[adiomv1.GetInfoResponse], error) {
	// Get version of the MongoDB server
	var commandResult bson.M
	err := c.client.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&commandResult)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	version := commandResult["version"]

	return connect.NewResponse(&adiomv1.GetInfoResponse{
		Id:      string(generateConnectorID(c.settings.ConnectionString + c.settings.Query)),
		DbType:  connectorDBType,
		Version: version.(string),
		Spec:    connectorSpec,
		Capabilities: &adiomv1.Capabilities{
			Source: &adiomv1.Capabilities_Source{
				SupportedDataTypes: []adiomv1.DataType{adiomv1.DataType_DATA_TYPE_MONGO_BSON},
				LsnStream:          true,
				MultiNamespacePlan: true,
				DefaultPlan:        !c.settings.PerNamespaceStreams,
				GetByIds:           true,
			},
			Sink: &adiomv1.Capabilities_Sink{
				SupportedDataTypes:  []adiomv1.DataType{adiomv1.DataType_DATA_TYPE_MONGO_BSON},
				PartialWriteResults: true,
			},
		},
	}), nil
}

// GetNamespaceMetadata implements adiomv1connect.ConnectorServiceHandler.
func (c *conn) GetNamespaceMetadata(ctx context.Context, r *connect.Request[adiomv1.GetNamespaceMetadataRequest]) (*connect.Response[adiomv1.GetNamespaceMetadataResponse], error) {
	collection, _, ok := GetCol(c.client, r.Msg.GetNamespace())
	if !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("namespace should be fully qualified"))
	}
	count, err := collection.EstimatedDocumentCount(ctx)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			slog.Error(fmt.Sprintf("Failed to count documents: %v", err))
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&adiomv1.GetNamespaceMetadataResponse{
		Count: uint64(count),
	}), nil
}

func EncodeCursor(low, high bson.RawValue) []byte {
	return encodeCursor(low, high, false)
}

// EncodeHalfOpenCursor persists [low, high) semantics across restarts.
// Historical cursors use (low, high].
func EncodeHalfOpenCursor(low, high bson.RawValue) []byte {
	return encodeCursor(low, high, true)
}

func encodeCursor(low, high bson.RawValue, halfOpen bool) []byte {
	if low.IsZero() && high.IsZero() {
		return nil
	}
	var d bson.D
	if halfOpen {
		d = append(d, bson.E{Key: "halfOpen", Value: true})
	}
	if !low.IsZero() {
		d = append(d, bson.E{Key: "low", Value: low})
	}
	if !high.IsZero() {
		d = append(d, bson.E{Key: "high", Value: high})
	}
	res, _ := bson.Marshal(d)
	return res
}

func DecodeCursor(cursor []byte) (bson.RawValue, bson.RawValue) {
	if len(cursor) == 0 {
		return bson.RawValue{}, bson.RawValue{}
	}
	raw := bson.Raw(cursor)
	low := raw.Lookup("low")
	high := raw.Lookup("high")
	return low, high
}

func createFindFilterFromCursor(cursor []byte, query bson.D) bson.D {
	low, high := DecodeCursor(cursor)

	lower, upper := "$gt", "$lte"
	if halfOpen, _ := bson.Raw(cursor).Lookup("halfOpen").BooleanOK(); halfOpen {
		lower, upper = "$gte", "$lt"
	}
	var bounds bson.D
	if !low.IsZero() {
		bounds = append(bounds, bson.E{Key: lower, Value: low})
	}
	if !high.IsZero() {
		bounds = append(bounds, bson.E{Key: upper, Value: high})
	}
	if len(bounds) == 0 {
		return query
	}
	filter := bson.D{{Key: "_id", Value: bounds}}
	// A second top-level _id key could silently override the partition range.
	if slices.ContainsFunc(query, func(e bson.E) bool { return e.Key == "_id" }) {
		return bson.D{{Key: "$and", Value: bson.A{filter, query}}}
	}
	return append(filter, query...)
}

// ListData implements adiomv1connect.ConnectorServiceHandler.
func (c *conn) ListData(ctx context.Context, r *connect.Request[adiomv1.ListDataRequest]) (*connect.Response[adiomv1.ListDataResponse], error) {
	partition := r.Msg.GetPartition()
	collection, _, ok := GetCol(c.client, partition.GetNamespace())
	if !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("namespace should be fully qualified"))
	}

	var cursorID, ctr int64

	pageCursor := r.Msg.GetCursor()
	if pageCursor == nil {
		cursorID = c.nextCursorID.Add(1)
		ch := make(chan bufferData, 10)
		c.buffersMutex.Lock()
		c.buffers[cursorID] = buffer{
			ctr:  0,
			ch:   ch,
			last: nil,
			cleanup: time.AfterFunc(c.cleanupInterval, func() {
				c.buffersMutex.Lock()
				delete(c.buffers, cursorID)
				c.buffersMutex.Unlock()
			}),
		}
		c.buffersMutex.Unlock()

		filter := createFindFilterFromCursor(partition.GetCursor(), c.query)
		cursor, err := collection.Find(ctx, filter)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				slog.Debug("Find Error", "filter", filter)
				slog.Error(fmt.Sprintf("Failed to find documents: %v", err))
			}
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		go func(ctx context.Context) {
			defer cursor.Close(ctx)
			defer close(ch)
			var dataBatch [][]byte
			for cursor.Next(ctx) {
				dataBatch = append(dataBatch, cursor.Current)
				if cursor.RemainingBatchLength() == 0 || (c.settings.MaxPageSize != 0 && len(dataBatch) == int(c.settings.MaxPageSize)) {
					select {
					case ch <- bufferData{data: dataBatch}:
						dataBatch = nil
					case <-ctx.Done():
						ch <- bufferData{err: ctx.Err()}
						return
					}
				}
			}
			if cursor.Err() != nil {
				if !errors.Is(cursor.Err(), context.Canceled) {
					slog.Error(fmt.Sprintf("Failed to iterate through documents: %v", cursor.Err()))
				}
				ch <- bufferData{err: cursor.Err()}
			}
		}(c.ctx)
	} else {
		var err error
		br := bytes.NewReader(r.Msg.GetCursor())
		cursorID, err = binary.ReadVarint(br)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid cursor: %w", err))
		}
		ctr, err = binary.ReadVarint(br)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid cursor: %w", err))
		}
	}
	c.buffersMutex.RLock()
	buffer, ok := c.buffers[cursorID]
	c.buffersMutex.RUnlock()
	if !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid cursor"))
	}
	buffer.cleanup.Reset(c.cleanupInterval)
	if buffer.err != nil {
		return nil, connect.NewError(connect.CodeInternal, buffer.err)
	}
	if ctr+1 == buffer.ctr && buffer.last != nil {
		return connect.NewResponse(buffer.last), nil
	}
	if ctr != buffer.ctr { // Reject for old or invalid pages
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("no longer available"))
	}

	for {
		select {
		case dataBatch, ok := <-buffer.ch:
			if dataBatch.err != nil {
				buffer.err = dataBatch.err
				c.buffersMutex.Lock()
				c.buffers[cursorID] = buffer
				c.buffersMutex.Unlock()
				return nil, connect.NewError(connect.CodeInternal, buffer.err)
			}
			var nextCursor []byte
			if !ok {
				buffer.last = &adiomv1.ListDataResponse{}
				return connect.NewResponse(buffer.last), nil
			}
			buffer.ctr++
			nextCursor = binary.AppendVarint(nil, cursorID)
			nextCursor = binary.AppendVarint(nextCursor, ctr+1)

			resp := &adiomv1.ListDataResponse{
				Data:       dataBatch.data,
				NextCursor: nextCursor,
			}
			buffer.last = resp
			buffer.cleanup.Reset(c.cleanupInterval)
			c.buffersMutex.Lock()
			c.buffers[cursorID] = buffer
			c.buffersMutex.Unlock()
			return connect.NewResponse(resp), nil
		case <-ctx.Done():
			return nil, connect.NewError(connect.CodeCanceled, ctx.Err())
		}
	}
}

// StreamLSN implements adiomv1connect.ConnectorServiceHandler.
func (c *conn) StreamLSN(ctx context.Context, r *connect.Request[adiomv1.StreamLSNRequest], s *connect.ServerStream[adiomv1.StreamLSNResponse]) error {
	var watcher Watchable
	var pipeline mongo.Pipeline

	var namespaces []iface.Namespace
	for _, namespace := range r.Msg.GetNamespaces() {
		ns, ok := ToNS(namespace)
		if !ok {
			return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("namespace should be fully qualified"))
		}
		namespaces = append(namespaces, ns)
	}

	if c.settings.PerNamespaceStreams {
		if len(namespaces) != 1 {
			return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("expected exactly 1 namespace"))
		}
		watcher = c.client.Database(namespaces[0].Db).Collection(namespaces[0].Col)
		pipeline = mongo.Pipeline{}
	} else {
		watcher = c.client
		nsFilter := createChangeStreamNamespaceFilterFromNamespaces(namespaces)
		slog.Debug(fmt.Sprintf("Change stream namespace filter: %v", nsFilter))
		pipeline = mongo.Pipeline{
			{{"$match", nsFilter}},
		}
	}
	opts := c.changeStreamOpts(r.Msg.GetCursor())

	changeStream, err := watcher.Watch(ctx, pipeline, opts)
	if err != nil {
		slog.Error(fmt.Sprintf("LSN tracker: Failed to open change stream: %v", err))
		return connect.NewError(connect.CodeInternal, err)
	}
	defer changeStream.Close(ctx)

	lsn := 0
	for changeStream.Next(ctx) {
		lsn++
		if changeStream.RemainingBatchLength() == 0 {
			err := s.Send(&adiomv1.StreamLSNResponse{
				Lsn:        uint64(lsn),
				NextCursor: changeStream.ResumeToken(),
			})
			if err != nil {
				if errors.Is(err, context.Canceled) {
					break
				}
			}
		}
	}
	if changeStream.Err() != nil {
		if errors.Is(changeStream.Err(), context.Canceled) {
			return nil
		}
		return connect.NewError(connect.CodeInternal, changeStream.Err())
	}
	return nil
}

// creates a filter for the change stream to include only the specified namespaces
func createChangeStreamNamespaceFilterFromNamespaces(namespaces []iface.Namespace) bson.D {
	if len(namespaces) == 0 {
		return createChangeStreamNamespaceFilter()
	}

	var filters []bson.D
	for _, namespace := range namespaces {
		filters = append(filters, bson.D{{"ns.db", namespace.Db}, {"ns.coll", namespace.Col}})
	}
	return bson.D{{"$or", filters}}
}

func convertChangeStreamEventToUpdate(change MongoUpdate, fullDocumentKey bool) (*adiomv1.Update, error) {
	// slog.Debug(fmt.Sprintf("Converting change stream event %v", change))

	optype := change.OperationType
	var update *adiomv1.Update

	var id []*adiomv1.BsonValue
	for _, k := range change.DocumentKey {
		if !fullDocumentKey && k.Key != "_id" {
			continue
		}
		idType, idVal, err := bson.MarshalValue(k.Value)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal %v: %v", k.Key, err)
		}
		id = append(id, &adiomv1.BsonValue{
			Data: idVal,
			Type: uint32(idType),
			Name: k.Key,
		})
	}

	switch optype {
	case "insert":
		update = &adiomv1.Update{
			Id:   id,
			Type: adiomv1.UpdateType_UPDATE_TYPE_INSERT,
			Data: change.FullDocument,
		}
	case "update", "replace":
		// get the full state of the document after the change
		if len(change.FullDocument) == 0 {
			//TODO (AK, 6/2024): find a better way to report that we need to ignore this event
			return nil, nil // no full document, nothing to do (probably got deleted before we got to the event in the change stream)
		}
		update = &adiomv1.Update{
			Id:   id,
			Type: adiomv1.UpdateType_UPDATE_TYPE_UPDATE,
			Data: change.FullDocument,
		}
	case "delete":
		update = &adiomv1.Update{
			Id:   id,
			Type: adiomv1.UpdateType_UPDATE_TYPE_DELETE,
		}
	default:
		return nil, fmt.Errorf("unsupported change event operation type: %v", optype)
	}

	return update, nil
}

func toTimestampPB(t bson.Timestamp) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(time.Unix(int64(t.T), 0))
}

type MongoUpdate struct {
	NS            bson.M          `bson:"ns"`
	ClusterTime   *bson.Timestamp `bson:"clusterTime"`
	DocumentKey   bson.D          `bson:"documentKey"`
	FullDocument  bson.Raw        `bson:"fullDocument"`
	OperationType string          `bson:"operationType"`
}

// StreamUpdates implements adiomv1connect.ConnectorServiceHandler.
func (c *conn) StreamUpdates(ctx context.Context, r *connect.Request[adiomv1.StreamUpdatesRequest], s *connect.ServerStream[adiomv1.StreamUpdatesResponse]) error {
	var watcher Watchable
	var pipeline mongo.Pipeline

	var namespaces []iface.Namespace
	for _, namespace := range r.Msg.GetNamespaces() {
		ns, ok := ToNS(namespace)
		if !ok {
			return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("namespace should be fully qualified"))
		}
		namespaces = append(namespaces, ns)
	}

	if c.settings.PerNamespaceStreams {
		if len(namespaces) != 1 {
			return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("expected exactly 1 namespace"))
		}
		watcher = c.client.Database(namespaces[0].Db).Collection(namespaces[0].Col)
		pipeline = mongo.Pipeline{}
	} else {
		watcher = c.client
		nsFilter := createChangeStreamNamespaceFilterFromNamespaces(namespaces)
		slog.Debug(fmt.Sprintf("Change stream namespace filter: %v", nsFilter))
		pipeline = mongo.Pipeline{
			{{"$match", nsFilter}},
		}
	}
	opts := c.changeStreamOpts(r.Msg.GetCursor()).SetFullDocument("updateLookup")

	changeStream, err := watcher.Watch(ctx, pipeline, opts)
	if err != nil {
		slog.Error(fmt.Sprintf("Failed to open change stream: %v", err))
		return connect.NewError(connect.CodeInternal, err)
	}
	defer changeStream.Close(ctx)

	var updates []*adiomv1.Update
	var currentNamespace string
	var lastResumeToken bson.Raw
	var lastTime bson.Timestamp

	for changeStream.Next(ctx) {
		var change MongoUpdate
		if err := changeStream.Decode(&change); err != nil {
			slog.Error(fmt.Sprintf("Failed to decode change stream event: %v", err))
			continue
		}

		update, err := convertChangeStreamEventToUpdate(change, c.settings.FullDocumentKey)
		if err != nil {
			slog.Error(fmt.Sprintf("Failed to convert change stream event to data message: %v", err))
			continue
		}
		if update == nil {
			continue
		}

		db := change.NS["db"].(string)
		col := change.NS["coll"].(string)
		newNamespace := fmt.Sprintf("%v.%v", db, col)

		if currentNamespace == "" || currentNamespace != newNamespace {
			if len(updates) > 0 {
				err := s.Send(&adiomv1.StreamUpdatesResponse{
					Updates:    updates,
					Namespace:  currentNamespace,
					NextCursor: lastResumeToken,
					Time:       toTimestampPB(lastTime),
				})
				if err != nil {
					if errors.Is(err, context.Canceled) {
						return nil
					}
					slog.Error(fmt.Sprintf("failed to send updates: %v", err))
				}
			}
			currentNamespace = newNamespace
			updates = nil
		}

		updates = append(updates, update)
		lastResumeToken = changeStream.ResumeToken()
		if change.ClusterTime != nil {
			lastTime = *change.ClusterTime
		}

		if changeStream.RemainingBatchLength() == 0 {
			err := s.Send(&adiomv1.StreamUpdatesResponse{
				Updates:    updates,
				Namespace:  currentNamespace,
				NextCursor: lastResumeToken,
				Time:       toTimestampPB(lastTime),
			})
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return nil
				}
				slog.Error(fmt.Sprintf("failed to send updates: %v", err))
			}
			updates = nil
		}
	}
	if changeStream.Err() != nil {
		if errors.Is(changeStream.Err(), context.Canceled) {
			return nil
		}
		return connect.NewError(connect.CodeInternal, changeStream.Err())
	}

	if len(updates) > 0 {
		err := s.Send(&adiomv1.StreamUpdatesResponse{
			Updates:    updates,
			Namespace:  currentNamespace,
			NextCursor: lastResumeToken,
			Time:       toTimestampPB(lastTime),
		})
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				slog.Error(fmt.Sprintf("failed to send updates: %v", err))
			}
		}
	}

	return nil
}

type indexedDocument struct {
	document bson.Raw
	index    uint32
}

// insertBatchOverwrite inserts a batch and overwrites existing documents on
// duplicate-key errors. When partialResults is true, errors that MongoDB ties
// to specific operations are returned as item failures. Otherwise the first
// such error fails the batch. Errors with ambiguous outcomes always fail the
// batch.
func insertBatchOverwrite(ctx context.Context, collection *mongo.Collection, documents []indexedDocument, skipBatchOverwrite, partialResults bool) ([]*adiomv1.ItemFailure, error) {
	if len(documents) == 0 {
		return nil, nil
	}

	rawDocuments := make([]interface{}, len(documents))
	for i, document := range documents {
		rawDocuments[i] = document.document
	}

	_, insertErr := collection.InsertMany(ctx, rawDocuments, options.InsertMany().SetOrdered(false))
	if insertErr == nil {
		return nil, nil
	}

	var bulkErr mongo.BulkWriteException
	if !errors.As(insertErr, &bulkErr) {
		if isBSONObjectTooLargeError(insertErr) {
			if len(documents) == 1 {
				if partialResults {
					return []*adiomv1.ItemFailure{{Index: documents[0].index, Message: insertErr.Error()}}, nil
				}
				return nil, insertErr
			}
			mid := len(documents) / 2
			first, err := insertBatchOverwrite(ctx, collection, documents[:mid], skipBatchOverwrite, partialResults)
			if err != nil {
				return nil, err
			}
			second, err := insertBatchOverwrite(ctx, collection, documents[mid:], skipBatchOverwrite, partialResults)
			if err != nil {
				return nil, err
			}
			return append(first, second...), nil
		}
		return nil, insertErr
	}
	if bulkErr.WriteConcernError != nil || len(bulkErr.WriteErrors) == 0 {
		return nil, insertErr
	}

	failures := make([]*adiomv1.ItemFailure, 0, len(bulkErr.WriteErrors))
	replacements := make([]mongo.WriteModel, 0, len(bulkErr.WriteErrors))
	replacementDocuments := make([]indexedDocument, 0, len(bulkErr.WriteErrors))
	for _, writeErr := range bulkErr.WriteErrors {
		if writeErr.Index < 0 || writeErr.Index >= len(documents) {
			return nil, fmt.Errorf("MongoDB returned out-of-range insert error index %d for %d documents", writeErr.Index, len(documents))
		}
		document := documents[writeErr.Index]
		if mongo.IsDuplicateKeyError(writeErr) {
			if skipBatchOverwrite {
				continue
			}
			id := document.document.Lookup("_id")
			replacements = append(replacements, mongo.NewReplaceOneModel().SetFilter(bson.M{"_id": id}).SetReplacement(document.document).SetUpsert(true))
			replacementDocuments = append(replacementDocuments, document)
			continue
		}
		if !partialResults {
			return nil, insertErr
		}
		failures = append(failures, &adiomv1.ItemFailure{Index: document.index, Message: writeErr.Error()})
	}

	if len(replacements) == 0 {
		return failures, nil
	}

	_, replaceErr := collection.BulkWrite(ctx, replacements, options.BulkWrite().SetOrdered(false))
	if replaceErr == nil {
		return failures, nil
	}
	if !partialResults {
		return nil, replaceErr
	}
	var replaceBulkErr mongo.BulkWriteException
	if !errors.As(replaceErr, &replaceBulkErr) || replaceBulkErr.WriteConcernError != nil || len(replaceBulkErr.WriteErrors) == 0 {
		return nil, replaceErr
	}
	for _, writeErr := range replaceBulkErr.WriteErrors {
		if writeErr.Index < 0 || writeErr.Index >= len(replacementDocuments) {
			return nil, fmt.Errorf("MongoDB returned out-of-range replacement error index %d for %d documents", writeErr.Index, len(replacementDocuments))
		}
		document := replacementDocuments[writeErr.Index]
		failures = append(failures, &adiomv1.ItemFailure{Index: document.index, Message: writeErr.Error()})
	}
	return failures, nil
}

func normalizeWriteFailures(failures []*adiomv1.ItemFailure) []*adiomv1.ItemFailure {
	slices.SortFunc(failures, func(a, b *adiomv1.ItemFailure) int {
		if a.GetIndex() < b.GetIndex() {
			return -1
		}
		if a.GetIndex() > b.GetIndex() {
			return 1
		}
		return 0
	})
	if len(failures) < 2 {
		return failures
	}

	normalized := failures[:1]
	for _, failure := range failures[1:] {
		if failure.GetIndex() == normalized[len(normalized)-1].GetIndex() {
			continue
		}
		normalized = append(normalized, failure)
	}
	return normalized
}

// WriteData implements adiomv1connect.ConnectorServiceHandler.
func (c *conn) WriteData(ctx context.Context, r *connect.Request[adiomv1.WriteDataRequest]) (*connect.Response[adiomv1.WriteDataResponse], error) {
	col, _, ok := GetCol(c.client, r.Msg.GetNamespace())
	if !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("namespace should be fully qualified"))
	}
	partialResults := r.Msg.GetPartialWriteResults()
	var failures []*adiomv1.ItemFailure
	var batch []indexedDocument
	flush := func() error {
		currentBatch := batch
		batch = nil
		batchFailures, err := insertBatchOverwrite(ctx, col, currentBatch, c.settings.SkipBatchOverwrite, partialResults)
		if err != nil {
			if !partialResults || ctx.Err() != nil {
				return err
			}
			message := fmt.Sprintf("batch write failed: %v", err)
			for _, document := range currentBatch {
				failures = append(failures, &adiomv1.ItemFailure{Index: document.index, Message: message})
			}
			return nil
		}
		failures = append(failures, batchFailures...)
		return nil
	}

	for i, data := range r.Msg.GetData() {
		batch = append(batch, indexedDocument{document: bson.Raw(data), index: uint32(i)}) // #nosec G115 -- protobuf messages cannot contain more than uint32 items
		if c.settings.WriterMaxBatchSize > 0 && len(batch) >= c.settings.WriterMaxBatchSize {
			if err := flush(); err != nil {
				if !errors.Is(err, context.Canceled) {
					slog.Error(fmt.Sprintf("Failed to insert batch: %v", err))
				}
				return nil, maybeUnavailableError(err)
			}
		}
	}
	if len(batch) > 0 {
		if err := flush(); err != nil {
			if !errors.Is(err, context.Canceled) {
				slog.Error(fmt.Sprintf("Failed to insert batch: %v", err))
			}
			return nil, maybeUnavailableError(err)
		}
	}
	return connect.NewResponse(&adiomv1.WriteDataResponse{Failures: normalizeWriteFailures(failures)}), nil
}

func (c *conn) buildIdFilter(update *adiomv1.Update) (bson.D, string, error) {
	var idFilter bson.D
	var normalized []*adiomv1.BsonValue
	if len(update.GetId()) == 0 {
		return nil, "", fmt.Errorf("err update with unexpected empty id")
	}
	for _, idPart := range update.GetId() {
		key := idPart.GetName()
		// For backwards compatibility- we used to pass no key
		if key == "" {
			key = "_id"
		}
		if !c.settings.FullDocumentKey && key != "_id" {
			continue
		}
		typ := bson.Type(idPart.GetType())
		idFilter = append(idFilter, bson.E{Key: key, Value: bson.RawValue{Type: typ, Value: idPart.GetData()}})
		normalized = append(normalized, &adiomv1.BsonValue{Name: key, Type: idPart.GetType(), Data: idPart.GetData()})
	}
	if len(idFilter) == 0 {
		return nil, "", fmt.Errorf("err with _id not found- enable full-document-key or ensure an id part has the name _id: %v", update.GetId())
	}
	return idFilter, util.BsonIdKey(normalized), nil
}

func stripIdFields(raw bson.Raw, idFilter bson.D) (bson.Raw, error) {
	idKeys := make(map[string]struct{}, len(idFilter))
	for _, e := range idFilter {
		idKeys[e.Key] = struct{}{}
	}
	elems, err := raw.Elements()
	if err != nil {
		return nil, fmt.Errorf("stripIdFields: malformed bson: %w", err)
	}
	filtered := make(bson.D, 0, len(elems))
	stripped := false
	for _, elem := range elems {
		if _, ok := idKeys[elem.Key()]; ok {
			stripped = true
			continue
		}
		filtered = append(filtered, bson.E{Key: elem.Key(), Value: elem.Value()})
	}
	if !stripped {
		return raw, nil
	}
	if len(filtered) == 0 {
		return nil, nil
	}
	out, err := bson.Marshal(filtered)
	if err != nil {
		return nil, fmt.Errorf("stripIdFields: marshal filtered doc: %w", err)
	}
	return out, nil
}

type indexedWriteModel struct {
	model   mongo.WriteModel
	indices []uint32
	idKey   string
}

func (c *conn) buildWriteModel(update *adiomv1.Update) (mongo.WriteModel, string, error) {
	idFilter, idKey, err := c.buildIdFilter(update)
	if err != nil {
		return nil, "", err
	}

	switch update.GetType() {
	case adiomv1.UpdateType_UPDATE_TYPE_INSERT, adiomv1.UpdateType_UPDATE_TYPE_UPDATE:
		return mongo.NewReplaceOneModel().SetFilter(idFilter).SetReplacement(bson.Raw(update.GetData())).SetUpsert(true), idKey, nil
	case adiomv1.UpdateType_UPDATE_TYPE_DELETE:
		return mongo.NewDeleteOneModel().SetFilter(idFilter), idKey, nil
	case adiomv1.UpdateType_UPDATE_TYPE_PARTIAL_UPDATE:
		theUpdate := bson.M{}
		if update.GetData() != nil {
			stripped, err := stripIdFields(bson.Raw(update.GetData()), idFilter)
			if err != nil {
				return nil, "", err
			}
			if len(stripped) > 0 {
				theUpdate["$set"] = stripped
			}
		}
		if len(update.GetPartialUpdateUnset()) > 0 {
			idKeys := make(map[string]struct{}, len(idFilter))
			for _, e := range idFilter {
				idKeys[e.Key] = struct{}{}
			}
			inner := bson.M{}
			for _, field := range update.GetPartialUpdateUnset() {
				if _, isID := idKeys[field]; isID {
					continue
				}
				inner[field] = 1
			}
			if len(inner) > 0 {
				theUpdate["$unset"] = inner
			}
		}
		if len(theUpdate) == 0 {
			return nil, idKey, nil
		}
		return mongo.NewUpdateOneModel().SetFilter(idFilter).SetUpdate(theUpdate).SetUpsert(true), idKey, nil
	default:
		return nil, idKey, nil
	}
}

// buildIndexedBulkModels converts updates into models while retaining the
// original request indices represented by each model.
func (c *conn) buildIndexedBulkModels(updates []*adiomv1.Update) ([]indexedWriteModel, bool, error) {
	type compiledUpdate struct {
		model mongo.WriteModel
		idKey string
		typ   adiomv1.UpdateType
		index uint32
	}

	compiled := make([]compiledUpdate, 0, len(updates))
	for i, update := range updates {
		model, idKey, err := c.buildWriteModel(update)
		if err != nil {
			return nil, false, err
		}
		// Unknown update types and empty partial updates preserve the legacy
		// successful-noop behavior and must not participate in deduplication.
		if model == nil {
			continue
		}
		compiled = append(compiled, compiledUpdate{model: model, idKey: idKey, typ: update.GetType(), index: uint32(i)}) // #nosec G115 -- protobuf messages cannot contain more than uint32 items
	}

	var models []indexedWriteModel
	var orderedModels []indexedWriteModel
	seen := map[string]adiomv1.UpdateType{}
	superseded := map[string][]uint32{}

	for i := len(compiled) - 1; i >= 0; i-- {
		update := compiled[i]
		lastType, found := seen[update.idKey]
		isNew := !found
		if isNew {
			seen[update.idKey] = update.typ
			lastType = update.typ
		}

		indexed := indexedWriteModel{model: update.model, indices: []uint32{update.index}, idKey: update.idKey}
		if isNew {
			models = append(models, indexed)
		} else if lastType == adiomv1.UpdateType_UPDATE_TYPE_PARTIAL_UPDATE {
			orderedModels = append(orderedModels, indexed)
		} else {
			superseded[update.idKey] = append(superseded[update.idKey], update.index)
		}
	}

	for i := range models {
		models[i].indices = append(models[i].indices, superseded[models[i].idKey]...)
	}
	if len(orderedModels) > 0 {
		slices.Reverse(orderedModels)
		return append(orderedModels, models...), true, nil
	}
	return models, false, nil
}

// buildBulkModels converts a sequence of updates into a slice of mongo.WriteModel
// ready for BulkWrite, along with whether the batch must run ordered.
func (c *conn) buildBulkModels(updates []*adiomv1.Update) ([]mongo.WriteModel, bool, error) {
	indexed, ordered, err := c.buildIndexedBulkModels(updates)
	if err != nil {
		return nil, false, err
	}
	models := make([]mongo.WriteModel, len(indexed))
	for i, model := range indexed {
		models[i] = model.model
	}
	return models, ordered, nil
}

func failuresFromBulkWrite(err error, models []indexedWriteModel, ordered bool) ([]*adiomv1.ItemFailure, bool) {
	var bulkErr mongo.BulkWriteException
	if !errors.As(err, &bulkErr) || bulkErr.WriteConcernError != nil || len(bulkErr.WriteErrors) == 0 {
		return nil, false
	}

	var failures []*adiomv1.ItemFailure
	if ordered {
		firstFailed := len(models)
		message := err.Error()
		for _, writeErr := range bulkErr.WriteErrors {
			if writeErr.Index < 0 || writeErr.Index >= len(models) {
				return nil, false
			}
			if writeErr.Index < firstFailed {
				firstFailed = writeErr.Index
				message = writeErr.Error()
			}
		}
		for i := firstFailed; i < len(models); i++ {
			failureMessage := "not attempted after an earlier ordered write failed"
			if i == firstFailed {
				failureMessage = message
			}
			for _, index := range models[i].indices {
				failures = append(failures, &adiomv1.ItemFailure{Index: index, Message: failureMessage})
			}
		}
		return failures, true
	}

	for _, writeErr := range bulkErr.WriteErrors {
		if writeErr.Index < 0 || writeErr.Index >= len(models) {
			return nil, false
		}
		for _, index := range models[writeErr.Index].indices {
			failures = append(failures, &adiomv1.ItemFailure{Index: index, Message: writeErr.Error()})
		}
	}
	return failures, true
}

// WriteUpdates implements adiomv1connect.ConnectorServiceHandler.
func (c *conn) WriteUpdates(ctx context.Context, r *connect.Request[adiomv1.WriteUpdatesRequest]) (*connect.Response[adiomv1.WriteUpdatesResponse], error) {
	col, _, ok := GetCol(c.client, r.Msg.GetNamespace())
	if !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("namespace should be fully qualified"))
	}
	indexedModels, ordered, err := c.buildIndexedBulkModels(r.Msg.GetUpdates())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	if len(indexedModels) == 0 {
		return connect.NewResponse(&adiomv1.WriteUpdatesResponse{}), nil
	}

	models := make([]mongo.WriteModel, len(indexedModels))
	for i, model := range indexedModels {
		models[i] = model.model
	}
	_, err = col.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(ordered))
	if err != nil {
		if r.Msg.GetPartialWriteResults() {
			if failures, attributable := failuresFromBulkWrite(err, indexedModels, ordered); attributable {
				return connect.NewResponse(&adiomv1.WriteUpdatesResponse{Failures: normalizeWriteFailures(failures)}), nil
			}
		}
		if !errors.Is(err, context.Canceled) {
			slog.Error(fmt.Sprintf("Failed to insert bulk updates: %v", err))
		}
		return nil, maybeUnavailableError(err)
	}

	return connect.NewResponse(&adiomv1.WriteUpdatesResponse{}), nil
}

func MongoClient(ctx context.Context, settings ConnectorSettings) (*mongo.Client, error) {
	setDefault(&settings.ServerConnectTimeout, 10*time.Second)
	setDefault(&settings.PingTimeout, 2*time.Second)

	// Connect to the MongoDB instance
	clientOptions := moptions.Client().SetAppName("dsync").ApplyURI(settings.ConnectionString).SetConnectTimeout(settings.ServerConnectTimeout)
	client, err := mongo.Connect(clientOptions)
	if err != nil {
		return nil, err
	}

	// Check the connection
	ctxPing, cancelPing := context.WithTimeout(ctx, settings.PingTimeout)
	defer cancelPing()
	err = client.Ping(ctxPing, nil)
	if err != nil {
		return nil, err
	}

	return client, err
}

func (c *conn) Teardown() {
	c.cancel()
	c.buffersMutex.Lock()
	for id, buf := range c.buffers {
		buf.cleanup.Stop()
		delete(c.buffers, id)
	}
	c.buffersMutex.Unlock()
	_ = c.client.Disconnect(context.Background())
}

func NewConn(connSettings ConnectorSettings) (adiomv1connect.ConnectorServiceHandler, error) {
	setDefault(&connSettings.TargetDocCountPerPartition, 512*1000)
	setDefault(&connSettings.SampleFactor, 1)
	setDefault(&connSettings.NamespaceFanout, defaultNamespaceFanoutLimit)
	setDefault(&connSettings.DocumentDBSamplingFanout, defaultDocumentDBSamplingFanoutLimit)
	client, err := MongoClient(context.Background(), connSettings)
	if err != nil {
		slog.Error(fmt.Sprintf("unable to connect to mongo client: %v", err))
		return nil, err
	}
	return NewConnWithClient(client, connSettings), nil
}

func NewConnWithClient(client *mongo.Client, settings ConnectorSettings) adiomv1connect.ConnectorServiceHandler {
	ctx, cancel := context.WithCancel(context.Background())
	query, err := ParseInitialSyncQuery(settings.Query)
	if err != nil {
		slog.Error(fmt.Sprintf("Failed to parse query (%v): %v", settings.Query, err))
	}
	return &conn{
		client:          client,
		settings:        settings,
		flavor:          GetMongoFlavor(settings.ConnectionString),
		ctx:             ctx,
		cancel:          cancel,
		buffers:         map[int64]buffer{},
		cleanupInterval: 5 * time.Minute,
		query:           query,
	}
}

func (c *conn) changeStreamOpts(cursor []byte) *moptions.ChangeStreamOptionsBuilder {
	opts := moptions.ChangeStream()
	if c.flavor == FlavorDocumentDB {
		opts.SetResumeAfter(bson.Raw(cursor))
	} else {
		opts.SetStartAfter(bson.Raw(cursor))
	}
	return opts
}

func maybeUnavailableError(err error) error {
	if mongo.IsNetworkError(err) {
		return connect.NewError(connect.CodeUnavailable, err)
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return connect.NewError(connect.CodeUnavailable, err)
	}
	return connect.NewError(connect.CodeInternal, err)
}

func mongoIDPart(id []*adiomv1.BsonValue) *adiomv1.BsonValue {
	if len(id) == 0 {
		return nil
	}
	// The BSON ID contract places MongoDB's _id last. Single-part legacy IDs
	// are therefore handled by the same rule without relying on the name.
	return id[len(id)-1]
}

// GetByIds implements adiomv1connect.ConnectorServiceHandler.
func (c *conn) GetByIds(ctx context.Context, r *connect.Request[adiomv1.GetByIdsRequest]) (*connect.Response[adiomv1.GetByIdsResponse], error) {
	col, _, ok := GetCol(c.client, r.Msg.GetNamespace())
	if !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("namespace should be fully qualified"))
	}

	// TODO: maybe use batch endpoint if we need to optimize
	res := make([]*adiomv1.GetByIdsResponse_ResponseItem, len(r.Msg.GetIds()))
	var eg errgroup.Group
	for i, id := range r.Msg.GetIds() {
		eg.Go(func() error {
			if len(id.GetId()) < 1 {
				res[i] = &adiomv1.GetByIdsResponse_ResponseItem{}
				return nil
			}
			bv := mongoIDPart(id.GetId())
			rawVal := bson.RawValue{
				Type:  bson.Type(bv.GetType()),
				Value: bv.GetData(),
			}
			v, err := col.FindOne(ctx, bson.M{"_id": rawVal}).Raw()
			if err != nil {
				if errors.Is(err, mongo.ErrNoDocuments) {
					res[i] = &adiomv1.GetByIdsResponse_ResponseItem{}
					return nil
				}
				return fmt.Errorf("err in findone: %w", err)
			}
			res[i] = &adiomv1.GetByIdsResponse_ResponseItem{
				Data: v,
			}
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("err finding ids: %w", err))
	}

	return connect.NewResponse(&adiomv1.GetByIdsResponse{
		Data: res,
	}), nil
}
