/*
 * Copyright (C) 2024 Adiom, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

package cosmos

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	mongoconn "github.com/adiom-data/dsync/connectors/mongo"
	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/adiom-data/dsync/protocol/iface"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"golang.org/x/exp/rand"
)

var (
	// System databases that we don't want to copy
	ExcludedDBListForIC = []string{"local", "config", "admin", "adiom-internal"}
	// System collections that we don't want to copy (regex pattern)
	ExcludedSystemCollPattern = "^system[.]"
)

type planner struct {
	Ctx      context.Context
	Client   *mongo.Client
	settings ConnectorSettings
}

func (p *planner) initialPartitions(nsTasks []iface.Namespace) ([]*adiomv1.Partition, error) {
	var partitions []*adiomv1.Partition
	var automatic []iface.Namespace
	for _, ns := range nsTasks {
		name := nsToString(ns)
		rule, ok := p.settings.Partitioning.Namespaces[name]
		if !ok {
			rule = p.settings.Partitioning.Default
		}
		if rule.Strategy != "fixed" {
			automatic = append(automatic, ns)
			continue
		}
		bounds, err := rule.bounds()
		if err != nil {
			return nil, err
		}
		// A zero BSON value denotes an unbounded end of the range.
		var low bson.RawValue
		for _, high := range append(bounds, bson.RawValue{}) {
			partitions = append(partitions, &adiomv1.Partition{
				Namespace: name,
				Cursor:    mongoconn.EncodeHalfOpenCursor(low, high),
			})
			low = high
		}
	}
	partitionedTasks, err := p.partitionTasksIfNecessary(automatic)
	if err != nil {
		return nil, err
	}

	// TODO: clean up read plan task usage
	for _, task := range partitionedTasks {
		var low bson.RawValue
		var high bson.RawValue
		if task.Def.Low != nil {
			low = task.Def.Low.(bson.RawValue)
		}
		if task.Def.High != nil {
			high = task.Def.High.(bson.RawValue)
		}
		partitions = append(partitions, &adiomv1.Partition{
			Namespace:      fmt.Sprintf("%v.%v", task.Def.Db, task.Def.Col),
			Cursor:         mongoconn.EncodeCursor(low, high),
			EstimatedCount: uint64(task.EstimatedDocCount),
		})
	}
	if len(nsTasks) > 1 {
		rand.Shuffle(len(partitions), func(i, j int) { partitions[i], partitions[j] = partitions[j], partitions[i] })
	}
	return partitions, nil
}

// partitionTasksIfNecessary checks all the namespace tasks and partitions them if necessary
// returns the final list of tasks to be executed with unique task ids
func (cc *planner) partitionTasksIfNecessary(namespaceTasks []iface.Namespace) ([]iface.ReadPlanTask, error) {
	if len(namespaceTasks) == 0 {
		return nil, nil
	}
	countCheckChannel := make(chan iface.Namespace, len(namespaceTasks))
	approxTasksChannel := make(chan iface.ReadPlanTask, len(namespaceTasks))

	finalTasksChannel := make(chan iface.ReadPlanTask, len(namespaceTasks))
	finalTasks := make([]iface.ReadPlanTask, 0, len(namespaceTasks))

	// add namespace tasks to the queue to check their counts
	go func() {
		for _, task := range namespaceTasks {
			countCheckChannel <- task
		}
		close(countCheckChannel)
	}()

	// do parallel counting (async) and generate approximate boundaries
	go cc.parallelNamespaceTaskPreparer(countCheckChannel, finalTasksChannel, approxTasksChannel)
	// do parallel task generation based on approximate boundaries (skip those with matching boundaries - empty tasks)
	go cc.parallelTaskBoundsClarifier(approxTasksChannel, finalTasksChannel)

	// get all the finalized tasks and assign sequential task ids
	taskId := iface.ReadPlanTaskID(1)
	for task := range finalTasksChannel {
		task.Id = taskId
		finalTasks = append(finalTasks, task)
		taskId++
	}
	return finalTasks, nil
}

// In parallel clarifies bounds for tasks that have approximate boundaries
// Replaces the approximate bound with the closest lower or equal value found
// Disconiues the task if the bounds are the same
// Outputs finalized tasks into the finalTasksChannel
func (cc *planner) parallelTaskBoundsClarifier(approxTasksChannel <-chan iface.ReadPlanTask, finalTasksChannel chan<- iface.ReadPlanTask) {
	//define workgroup
	wg := sync.WaitGroup{}
	wg.Add(cc.settings.NumParallelPartitionWorkers)
	// create workers to do the work
	for i := 0; i < cc.settings.NumParallelPartitionWorkers; i++ {
		go func() {
			for task := range approxTasksChannel {
				collection := cc.Client.Database(task.Def.Db).Collection(task.Def.Col)

				// first, clarify the low value
				valLow, errLow := findClosestLowerValue(cc.Ctx, collection, task.Def.PartitionKey, task.Def.Low)
				if errLow != nil {
					slog.Error(fmt.Sprintf("Failed to clarify low value for task %v: %v", task, errLow))
					continue //XXX: this task will be skipped, should we panic here?
				}

				// then, clarify the high value
				valHigh, errHigh := findClosestLowerValue(cc.Ctx, collection, task.Def.PartitionKey, task.Def.High)
				if errHigh != nil {
					slog.Error(fmt.Sprintf("Failed to clarify high value for task %v: %v", task, errHigh))
					continue //XXX: this task will be skipped, should we panic here?
				}

				// if the bounds are the same, then we don't need to do anything
				if !valLow.Equal(valHigh) {
					task.Def.Low = valLow
					task.Def.High = valHigh
					task.EstimatedDocCount = cc.settings.TargetDocCountPerPartition
					finalTasksChannel <- task
				}
			}
			wg.Done()
		}()
	}

	// wait for all workers to finish and close the finalTasksChannel channel
	wg.Wait()
	close(finalTasksChannel)
}

func (cc *planner) createReadPlanTaskForNs(ns iface.Namespace) iface.ReadPlanTask {
	task := iface.ReadPlanTask{}
	task.Def.Db = ns.Db
	task.Def.Col = ns.Col
	task.DocsCopied = 0

	return task
}

// In parallel checks the count of the namespace and segregates them into two channels
// One for finalized tasks, and another for partitioned tasks with approximate bounds that need to be clarified
func (cc *planner) parallelNamespaceTaskPreparer(countCheckChannel <-chan iface.Namespace, finalTasksChannel chan<- iface.ReadPlanTask, approxTasksChannel chan<- iface.ReadPlanTask) {
	//define workgroup
	wg := sync.WaitGroup{}
	wg.Add(cc.settings.NumParallelPartitionWorkers)
	// create workers to do the counting
	for i := 0; i < cc.settings.NumParallelPartitionWorkers; i++ {
		go func() {
			for nsTask := range countCheckChannel {
				collection := cc.Client.Database(nsTask.Db).Collection(nsTask.Col)
				count, err := collection.EstimatedDocumentCount(cc.Ctx)
				slog.Debug(fmt.Sprintf("Count for task %v: %v", nsToString(nsTask), count))

				if err != nil {
					if cc.Ctx.Err() == context.Canceled {
						slog.Debug(fmt.Sprintf("Count error: %v, but the context was cancelled", err))
					} else {
						slog.Warn(fmt.Sprintf("Failed to count documents, not splitting: %v", err))
						task := cc.createReadPlanTaskForNs(nsTask)
						task.EstimatedDocCount = count
						finalTasksChannel <- task
						continue
					}
				}

				if count < cc.settings.TargetDocCountPerPartition*2 { //not worth doing anything
					task := cc.createReadPlanTaskForNs(nsTask)
					task.EstimatedDocCount = count
					finalTasksChannel <- task
				} else { //we need to split it
					slog.Debug(fmt.Sprintf("Need to split task %v with count %v", nsTask, count))
					//get min and max bounds
					min, max, err := getMinAndMax(cc.Ctx, cc.Client, nsTask, cc.settings.partitionKey)
					if err != nil {
						slog.Warn(fmt.Sprintf("Failed to get min and max boundaries for a task %v so not splitting: %v", nsTask, err))
						task := cc.createReadPlanTaskForNs(nsTask)
						task.EstimatedDocCount = count
						finalTasksChannel <- task
						continue
					}
					slog.Debug(fmt.Sprintf("Min and max boundaries for task %v: %v, %v", nsTask, min, max))
					// find approximate split points
					numParts := int(count / cc.settings.TargetDocCountPerPartition)
					approxBounds, err := splitRange(min, max, numParts)
					if err != nil {
						slog.Warn(fmt.Sprintf("Failed to split range for task %v so not splitting: %v", nsTask, err))
						task := cc.createReadPlanTaskForNs(nsTask)
						task.EstimatedDocCount = count
						finalTasksChannel <- task
						continue
					}
					slog.Debug(fmt.Sprintf("Number of approximate split points for task %v: %v", nsTask, len(approxBounds)))

					//send min and max tasks to finalized channel
					minTask := cc.createReadPlanTaskForNs(nsTask)
					minTask.Def.PartitionKey = cc.settings.partitionKey
					minTask.Def.High = min        //only setting the high boundary indicating that we want (-INF, min)
					minTask.EstimatedDocCount = 0 //we don't expect anything to be there

					maxTask := cc.createReadPlanTaskForNs(nsTask)
					maxTask.Def.PartitionKey = cc.settings.partitionKey
					maxTask.Def.Low = max         //only setting the low boundary indicating that we want (max, INF)
					maxTask.EstimatedDocCount = 0 //we don't expect anything to be there

					finalTasksChannel <- minTask
					finalTasksChannel <- maxTask

					//send the tasks with approx boundaries downstream
					for i := 0; i < len(approxBounds)-1; i++ {
						task := cc.createReadPlanTaskForNs(nsTask)
						task.Def.PartitionKey = cc.settings.partitionKey
						task.Def.Low = approxBounds[i]
						task.Def.High = approxBounds[i+1]
						task.EstimatedDocCount = cc.settings.TargetDocCountPerPartition
						approxTasksChannel <- task
					}

				}
			}
			wg.Done()
		}()
	}

	// wait for all workers to finish and close the approxTasksChannel channel
	wg.Wait()
	close(approxTasksChannel)
}
