/*
 * Copyright (C) 2026 Adiom, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

package common

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"connectrpc.com/connect"
	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type streamCheckpoint struct {
	Cursors [][]byte
}

func encodeStreamCursors(cursors [][]byte) ([]byte, error) {
	if len(cursors) == 1 {
		return cursors[0], nil
	}
	token, err := bson.Marshal(streamCheckpoint{Cursors: cursors})
	if err != nil {
		return nil, fmt.Errorf("encoding CDC checkpoint: %w", err)
	}
	return token, nil
}

func decodeStreamCursors(token []byte, partitions int) ([][]byte, error) {
	if partitions == 1 {
		return [][]byte{token}, nil
	}
	var checkpoint streamCheckpoint
	if err := bson.Unmarshal(token, &checkpoint); err != nil {
		return nil, fmt.Errorf("decoding CDC checkpoint: %w", err)
	}
	if len(checkpoint.Cursors) != partitions {
		return nil, fmt.Errorf("CDC checkpoint contains %d cursors for %d stream partitions", len(checkpoint.Cursors), partitions)
	}
	return checkpoint.Cursors, nil
}

type updateStreamBatch struct {
	partition int
	response  *adiomv1.StreamUpdatesResponse
}

func (c *connector) failUpdateStream(err error) {
	slog.Error("Failed during stream updates", "error", err)
	c.coord.NotifyError(fmt.Errorf("stream updates failed: %w", err))
	c.flowCancelFunc()
}

func (c *connector) readUpdateStreams(namespaces [][]string, cursors [][]byte) <-chan updateStreamBatch {
	batches := make(chan updateStreamBatch)
	var workers sync.WaitGroup
	var firstFailure sync.Once
	for i, scope := range namespaces {
		workers.Go(func() {
			res, err := c.impl.StreamUpdates(c.flowCtx, connect.NewRequest(&adiomv1.StreamUpdatesRequest{
				Namespaces: scope,
				Type:       c.settings.SourceDataType,
				Cursor:     cursors[i],
			}))
			if err == nil {
				defer res.Close()
				c.progressTracker.CDCActive()
				for res.Receive() {
					select {
					case batches <- updateStreamBatch{partition: i, response: res.Msg()}:
					case <-c.flowCtx.Done():
						return
					}
				}
				err = res.Err()
			}
			if err != nil && !errors.Is(err, context.Canceled) {
				firstFailure.Do(func() { c.failUpdateStream(err) })
			}
		})
	}
	go func() {
		workers.Wait()
		close(batches)
	}()
	return batches
}
