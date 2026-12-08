/*
 * Copyright (C) 2026 Adiom, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

package cosmos

import (
	"testing"

	mongoconn "github.com/adiom-data/dsync/connectors/mongo"
	adiomv1 "github.com/adiom-data/dsync/gen/adiom/v1"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCosmosFullDocumentKey(t *testing.T) {
	change := mongoconn.MongoUpdate{
		DocumentKey: bson.D{{Key: "_id", Value: "doc"}, {Key: "tenant", Value: "event-tenant"}},
		FullDocument: mustMarshalBSON(t, bson.M{
			"_id": "doc", "tenant": "document-tenant", "address": bson.M{"region": int32(7)},
		}),
	}
	fields := []string{"tenant", "address.region"}
	update, err := convertChangeStreamEventToUpdate(change, true, fields)
	require.NoError(t, err)
	require.Len(t, update.GetId(), 3)
	require.Equal(t, "tenant", update.GetId()[0].GetName())
	tenant := bson.RawValue{Type: bson.Type(update.GetId()[0].GetType()), Value: update.GetId()[0].GetData()}
	require.Equal(t, "event-tenant", tenant.StringValue())
	require.Equal(t, "address.region", update.GetId()[1].GetName())
	region := bson.RawValue{Type: bson.Type(update.GetId()[1].GetType()), Value: update.GetId()[1].GetData()}
	require.Equal(t, int32(7), region.Int32())
	require.Equal(t, "_id", update.GetId()[2].GetName())

	update, err = convertChangeStreamEventToUpdate(change, false, fields)
	require.NoError(t, err)
	require.Len(t, update.GetId(), 1)
	require.Equal(t, "_id", update.GetId()[0].GetName())

	_, err = convertChangeStreamEventToUpdate(change, true, []string{"address.missing"})
	require.ErrorContains(t, err, "shard key field \"address.missing\" missing")
}

func TestCosmosNativeDeleteFullDocumentKey(t *testing.T) {
	change := mongoconn.MongoUpdate{
		OperationType: "delete",
		DocumentKey: bson.D{
			{Key: "TenantId", Value: "tenant"}, {Key: "_id", Value: "doc"}, {Key: "region", Value: "west"},
		},
	}
	fields := []string{"region", "TenantId"}
	update, err := convertChangeStreamEventToUpdate(change, true, fields)
	require.NoError(t, err)
	require.Equal(t, adiomv1.UpdateType_UPDATE_TYPE_DELETE, update.GetType())
	require.Empty(t, update.GetData())
	require.Len(t, update.GetId(), 3)
	require.Equal(t, "region", update.GetId()[0].GetName())
	require.Equal(t, "TenantId", update.GetId()[1].GetName())
	require.Equal(t, "_id", update.GetId()[2].GetName())

	insert := mongoconn.MongoUpdate{
		DocumentKey:  bson.D{{Key: "_id", Value: "doc"}},
		FullDocument: mustMarshalBSON(t, bson.M{"_id": "doc", "TenantId": "tenant", "region": "west"}),
	}
	insertUpdate, err := convertChangeStreamEventToUpdate(insert, true, fields)
	require.NoError(t, err)
	require.Equal(t, insertUpdate.GetId(), update.GetId(), "both operations must use the same ordered key")

	update, err = convertChangeStreamEventToUpdate(change, true, []string{"region", "_id", "TenantId"})
	require.NoError(t, err)
	require.Len(t, update.GetId(), 3)
	require.Equal(t, "region", update.GetId()[0].GetName())
	require.Equal(t, "_id", update.GetId()[1].GetName())
	require.Equal(t, "TenantId", update.GetId()[2].GetName())

	_, err = convertChangeStreamEventToUpdate(change, true, []string{"missing"})
	require.ErrorContains(t, err, "shard key field \"missing\" missing from Cosmos delete documentKey")

	update, err = convertChangeStreamEventToUpdate(change, false, fields)
	require.NoError(t, err)
	require.Len(t, update.GetId(), 1)
	require.Equal(t, "_id", update.GetId()[0].GetName())
}
