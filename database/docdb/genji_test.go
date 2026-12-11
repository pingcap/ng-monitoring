package docdb

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v3"
	"github.com/genjidb/genji"
	"github.com/genjidb/genji/engine"
	"github.com/genjidb/genji/engine/badgerengine"
	"github.com/pingcap/ng-monitoring/utils/testutil"
	"github.com/pingcap/tipb/go-tipb"

	"github.com/stretchr/testify/require"
)

func TestGenji(t *testing.T) {
	dir, err := os.MkdirTemp(os.TempDir(), "ngm-test-.*")
	require.NoError(t, err)
	db, err := NewGenjiDBFromGenji(testutil.NewGenjiDB(t, dir))
	require.NoError(t, err)
	testDocDB(t, db)
}

func TestGC(t *testing.T) {
	tmpDir, err := os.MkdirTemp(os.TempDir(), "ngm-test-.*")
	require.NoError(t, err)
	defer func() {
		err := os.RemoveAll(tmpDir)
		require.NoError(t, err)
	}()

	db := testutil.NewBadgerDB(t, tmpDir)
	ts, err := getLastFlattenTs(db)
	require.NoError(t, err)
	require.Equal(t, int64(0), ts)

	ts = time.Now().Unix()
	err = storeLastFlattenTs(db, ts)
	require.NoError(t, err)

	lastTs, err := getLastFlattenTs(db)
	require.NoError(t, err)
	require.Equal(t, ts, lastTs)

	require.False(t, needFlatten(db))
	runGC(db)

	lastTs = ts - int64(flattenInterval/time.Second)
	err = storeLastFlattenTs(db, lastTs)
	require.NoError(t, err)
	require.True(t, needFlatten(db))

	runGC(db)
	lastFlattenTs, err := getLastFlattenTs(db)
	require.NoError(t, err)
	require.NotEqual(t, lastTs, lastFlattenTs)
	require.Less(t, time.Now().Unix()-lastFlattenTs, int64(10))
}

// Cancel at the storage boundary while Genji owns its database read lock.
type cancelReadEngine struct {
	engine.Engine
	beforeBegin, beforeRollback context.CancelFunc
	readBegins, storeLookups    int
}

func (e *cancelReadEngine) Begin(ctx context.Context, opts engine.TxOptions) (engine.Transaction, error) {
	if opts.Writable {
		return e.Engine.Begin(ctx, opts)
	}
	e.readBegins++
	if e.beforeBegin != nil {
		e.beforeBegin()
		e.beforeBegin = nil
	}
	tx, err := e.Engine.Begin(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &cancelReadTx{tx, e}, nil
}

type cancelReadTx struct {
	engine.Transaction
	owner *cancelReadEngine
}

func (tx *cancelReadTx) GetStore(name []byte) (engine.Store, error) {
	tx.owner.storeLookups++
	return tx.Transaction.GetStore(name)
}

func (tx *cancelReadTx) Rollback() error {
	if tx.owner.beforeRollback != nil {
		tx.owner.beforeRollback()
		tx.owner.beforeRollback = nil
	}
	return tx.Transaction.Rollback()
}

func TestGenjiCanceledMetaReadAllowsWrite(t *testing.T) {
	for _, meta := range []string{"sql", "plan"} {
		for _, phase := range []string{"before-lookup", "begin", "rollback"} {
			t.Run(meta+"/"+phase, func(t *testing.T) {
				b, err := badgerengine.NewEngine(badger.DefaultOptions("").WithInMemory(true).WithLogger(nil))
				require.NoError(t, err)
				e := &cancelReadEngine{Engine: b}
				g, err := genji.New(context.Background(), e)
				require.NoError(t, err)
				db, err := NewGenjiDBFromGenji(g)
				require.NoError(t, err)
				e.readBegins, e.storeLookups = 0, 0

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				switch phase {
				case "before-lookup":
					cancel()
				case "begin":
					e.beforeBegin = cancel
				case "rollback":
					e.beforeRollback = cancel
				}
				if meta == "sql" {
					_, err = db.QuerySQLMeta(ctx, "01")
				} else {
					_, _, err = db.QueryPlanMeta(ctx, "01")
				}
				require.ErrorIs(t, err, context.Canceled)
				switch phase {
				case "before-lookup":
					require.Zero(t, e.readBegins, "a pre-canceled lookup must skip the read transaction")
				case "begin":
					require.Zero(t, e.storeLookups, "cancellation at lock acquisition must skip the digest lookup")
				}

				written := make(chan error, 1)
				go func() {
					written <- db.WriteSQLMeta(context.Background(), &tipb.SQLMeta{SqlDigest: []byte{1}, NormalizedSql: "select ?"})
				}()
				select {
				case err := <-written:
					require.NoError(t, err)
				case <-time.After(2 * time.Second):
					t.Fatal("metadata writer is blocked after canceling the read")
				}
				require.NoError(t, db.Close())
			})
		}
	}
}
