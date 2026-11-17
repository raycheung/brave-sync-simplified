package command_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"

	"github.com/brave/go-sync/cache"
	"github.com/brave/go-sync/command"
	"github.com/brave/go-sync/datastore"
	"github.com/brave/go-sync/schema/protobuf/sync_pb"
)

const deviceInfoType = 154522

func TestNewClientDeviceCountPagesPastFirstBatch(t *testing.T) {
	t.Setenv("BOLT_PATH", filepath.Join(t.TempDir(), "sync.db"))
	db, err := datastore.NewBolt()
	require.NoError(t, err)
	ctx := context.Background()
	batchSize := *command.MaxGUBatchSize
	*command.MaxGUBatchSize = 2
	t.Cleanup(func() { *command.MaxGUBatchSize = batchSize })

	for i := range 3 {
		_, err := db.InsertSyncEntity(ctx, &datastore.SyncEntity{
			ClientID:  clientID,
			ID:        fmt.Sprintf("device_%d", i),
			Version:   aws.Int64(1),
			Mtime:     aws.Int64(int64(i + 1)),
			Ctime:     aws.Int64(int64(i + 1)),
			Deleted:   aws.Bool(i > 0),
			Folder:    aws.Bool(false),
			DataType:  aws.Int(deviceInfoType),
			Specifics: []byte("specifics"),
		})
		require.NoError(t, err)
	}

	msg := getClientToServerGUMsg(nil, sync_pb.SyncEnums_NEW_CLIENT, true, nil)
	rsp := &sync_pb.ClientToServerResponse{}
	require.NoError(t, command.HandleClientToServerMessage(
		ctx, cache.NewCache(cache.NewMemCache()), msg, rsp, db, clientID))
	require.Equal(t, sync_pb.SyncEnums_SUCCESS, *rsp.ErrorCode, rsp.GetErrorMessage())
}
