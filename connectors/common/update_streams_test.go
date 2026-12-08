/*
 * Copyright (C) 2026 Adiom, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

package common

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/adiom-data/dsync/protocol/iface"
	"github.com/adiom-data/dsync/protocol/iface/mocks"
	transportlocal "github.com/adiom-data/dsync/transports/local"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type partitionedUpdateHandler struct {
	failingUpdateStreamHandler
	starts chan partitionStart
}

type partitionStart struct {
	namespace string
	cursor    string
}

func (h partitionedUpdateHandler) GeneratePlan(context.Context, *connect.Request[adiomv1.GeneratePlanRequest]) (*connect.Response[adiomv1.GeneratePlanResponse], error) {
	return connect.NewResponse(&adiomv1.GeneratePlanResponse{UpdatesPartitions: []*adiomv1.UpdatesPartition{
		{Namespaces: []string{"db.first"}, Cursor: []byte("first-old")},
		{Namespaces: []string{"db.second"}, Cursor: []byte("second-old")},
	}}), nil
}

func (h partitionedUpdateHandler) StreamUpdates(ctx context.Context, req *connect.Request[adiomv1.StreamUpdatesRequest], stream *connect.ServerStream[adiomv1.StreamUpdatesResponse]) error {
	namespace := req.Msg.GetNamespaces()[0]
	cursor := string(req.Msg.GetCursor())
	h.starts <- partitionStart{namespace: namespace, cursor: cursor}
	if err := stream.Send(&adiomv1.StreamUpdatesResponse{
		Namespace: namespace, NextCursor: []byte(cursor + "-next"), Updates: []*adiomv1.Update{
			{Type: adiomv1.UpdateType_UPDATE_TYPE_INSERT, Data: []byte(namespace)},
		},
	}); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestPerPartitionStreamingCheckpoints(t *testing.T) {
	coordinator := mocks.NewCoordinator(t)
	coordinator.On("RegisterConnector", mock.Anything, mock.Anything).Return(iface.ConnectorID("source"), nil)
	planned := make(chan iface.ConnectorReadPlanResult, 1)
	coordinator.On("PostReadPlanningResult", iface.FlowID("flow"), iface.ConnectorID("source"), mock.Anything).Run(func(args mock.Arguments) {
		planned <- args.Get(2).(iface.ConnectorReadPlanResult)
	}).Return(nil).Once()
	done := make(chan struct{}, 1)
	coordinator.On("NotifyDone", iface.FlowID("flow"), iface.ConnectorID("source")).Run(func(mock.Arguments) {
		done <- struct{}{}
	}).Return(nil).Twice()

	transport := transportlocal.NewTransportLocal(coordinator)
	starts := make(chan partitionStart, 2)
	handler := partitionedUpdateHandler{starts: starts}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	newConnector := func() *localConnector {
		source := NewLocalConnector("source", handler, ConnectorSettings{ResumeTokenUpdateInterval: time.Millisecond})
		t.Cleanup(source.Teardown)
		require.NoError(t, source.Setup(ctx, transport))
		return source
	}
	source := newConnector()
	options := iface.ConnectorOptions{Mode: iface.SyncModeCDC}
	require.NoError(t, source.RequestCreateReadPlan("flow", options))
	var plan iface.ConnectorReadPlan
	select {
	case result := <-planned:
		require.True(t, result.Success)
		plan = result.ReadPlan
	case <-ctx.Done():
		t.Fatal("no read plan")
	}

	for run, wantStarts := range [][]partitionStart{
		{{"db.first", "first-old"}, {"db.second", "second-old"}},
		{{"db.first", "first-old-next"}, {"db.second", "second-old-next"}},
	} {
		if run > 0 {
			source = newConnector()
		}
		channelID, err := transport.CreateDataChannel()
		require.NoError(t, err)
		data, err := transport.GetDataChannelEndpoint(channelID)
		require.NoError(t, err)
		require.NoError(t, source.StartReadToChannel("flow", options, plan, channelID))
		var gotStarts []partitionStart
		for range wantStarts {
			select {
			case start := <-starts:
				gotStarts = append(gotStarts, start)
			case <-ctx.Done():
				t.Fatal("stream partition did not start")
			}
		}
		require.ElementsMatch(t, wantStarts, gotStarts)

		var receivedNamespaces []string
	checkpoints:
		for {
			select {
			case message, open := <-data:
				require.True(t, open, "read channel closed before checkpoint")
				if message.MutationType != iface.MutationType_Barrier {
					receivedNamespaces = append(receivedNamespaces, message.Loc)
					continue
				}
				cursors, err := decodeStreamCursors(message.BarrierCdcResumeToken, 2)
				require.NoError(t, err)
				if string(cursors[0]) == wantStarts[0].cursor+"-next" && string(cursors[1]) == wantStarts[1].cursor+"-next" {
					plan.CdcResumeToken = message.BarrierCdcResumeToken
					break checkpoints
				}
			case <-ctx.Done():
				t.Fatal("did not receive a checkpoint for both partitions")
			}
		}
		require.ElementsMatch(t, []string{"db.first", "db.second"}, receivedNamespaces)
		// Exercise the same serialization as the coordinator metadata store.
		encoded, err := bson.Marshal(plan)
		require.NoError(t, err)
		plan = iface.ConnectorReadPlan{}
		require.NoError(t, bson.Unmarshal(encoded, &plan))
		source.flowCancelFunc()
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("reader did not shut down")
		}
	}
}
