package native

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
	"github.com/wisdomatom/stateless-graph/protos/pb"
	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/x"
)

func TestDDLJobCrashRecoveryAndPromote(t *testing.T) {
	dir := t.TempDir()
	opt := badger.DefaultOptions(dir).WithLoggingLevel(badger.ERROR)
	db, err := badger.OpenManaged(opt)
	require.NoError(t, err)
	defer db.Close()

	kvDB := x.NewBadgerKV(db)
	store := &Store{db: kvDB, engine: flat.NewEngine()}
	ctx := context.Background()

	// Register schema in schema.State and Active Catalog with `code` initially unindexed
	schema.Init(kvDB)
	schema.State().Set(x.NamespaceAttr(0, "DDLOrder.code"), &pb.SchemaUpdate{
		Predicate: x.NamespaceAttr(0, "DDLOrder.code"),
		ValueType: pb.Posting_STRING,
		Directive: pb.SchemaUpdate_INDEX,
		Tokenizer: []string{"exact"},
	})

	_, err = store.PublishSchemas(ctx, 0, []CatalogSchema{{
		TypeName: "DDLOrder",
		Fields: []CatalogField{{
			Predicate:  "DDLOrder.code",
			ValueType:  "string",
			Tokenizers: []string{"exact"},
			State:      FieldStateWriteOnly,
		}},
	}})
	require.NoError(t, err)

	// Seed 25 rows directly into NodeRow KV (no secondary index yet)
	wTxn := store.Begin(0, true)
	typeID := flat.TypeNameToTypeID("DDLOrder")
	attrID := flat.PredicateToAttrID("DDLOrder.code")
	for i := 1; i <= 25; i++ {
		uid := uint64(1000 + i)
		rowBytes := flat.EncodeNodeRowWithVersion(1, []flat.RowField{{
			AttrID:   attrID,
			ValType:  byte(pb.Posting_STRING),
			ValBytes: []byte(fmt.Sprintf("ORD-%03d", i)),
		}})
		require.NoError(t, wTxn.kvTxn.Set(flat.EncodeNodeKey(0, 0, typeID, uid), rowBytes))
	}
	require.NoError(t, wTxn.Commit(ctx))

	// Create a persistent DDLJob with batchSize=10 and simulate a crash after 1 batch!
	job := &DDLJob{
		ID:       "ddl-crash-test-1",
		NS:       0,
		TypeName: "DDLOrder",
		Kind:     DDLJobFieldIndex,
		Field: CatalogField{
			Predicate:  "DDLOrder.code",
			ValueType:  "string",
			Tokenizers: []string{"exact"},
			State:      FieldStateWriteOnly,
		},
		BatchSize:    10,
		State:        DDLJobPending,
		PromoteField: true,
	}
	require.NoError(t, store.CreateDDLJob(ctx, job))

	// Simulate crash after first batch (10 rows): run one batch manually then save crashed state with expired lease
	_, err = store.backfillFieldIndexWithCheckpoint(ctx, 0, "DDLOrder", job.Field, 10, 0, true, func(lastUID uint64, batchProcessed int64) error {
		job.State = DDLJobRunning
		job.Owner = "crashed-instance-1"
		job.LeaseExpire = time.Now().Unix() - 10 // already expired!
		job.LastUID = lastUID
		job.Processed += batchProcessed
		require.NoError(t, store.saveDDLJob(ctx, job))
		return context.Canceled // simulate abrupt kill after batch 1!
	})
	require.ErrorIs(t, err, context.Canceled)

	midJob, ok, err := store.GetDDLJob(ctx, job.ID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, DDLJobRunning, midJob.State)
	require.Equal(t, uint64(1010), midJob.LastUID)
	require.Equal(t, int64(10), midJob.Processed)

	// Verify field is STILL write_only before recovery
	csBefore, ok := DefaultCatalog().GetSchema(0, typeID)
	require.True(t, ok)
	require.Equal(t, FieldStateWriteOnly, csBefore.Fields[0].State)

	// Now a healthy instance recovers expired DDL jobs -> must resume from LastUID=1010 and promote to public!
	recovered, err := store.RecoverPendingDDLJobs(ctx, "healthy-instance-2")
	require.NoError(t, err)
	require.Equal(t, 1, recovered)

	finalJob, ok, err := store.GetDDLJob(ctx, job.ID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, DDLJobCompleted, finalJob.State)
	require.Equal(t, int64(25), finalJob.Processed, "must resume from checkpoint and total 25 rows without duplicating batch 1")
	require.Equal(t, "healthy-instance-2", finalJob.Owner)

	// Verify field is now promoted to public!
	csAfter, ok := DefaultCatalog().GetSchema(0, typeID)
	require.True(t, ok)
	require.Equal(t, FieldStatePublic, csAfter.Fields[0].State)

	// Verify row #1 (from before crash) AND row #25 (from after recovery) are both indexed!
	uids1, err := store.LookupIndexEq(ctx, 0, "DDLOrder.code", "ORD-001", 0, 10)
	require.NoError(t, err)
	require.Equal(t, []uint64{1001}, uids1)
	uids25, err := store.LookupIndexEq(ctx, 0, "DDLOrder.code", "ORD-025", 0, 10)
	require.NoError(t, err)
	require.Equal(t, []uint64{1025}, uids25)
}
