package topsql_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/pingcap/ng-monitoring/database/docdb"

	"github.com/dgraph-io/badger/v3"
	"github.com/genjidb/genji"
	"github.com/genjidb/genji/engine"
	"github.com/genjidb/genji/engine/badgerengine"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

// Only intercept the marked request. Genji v0.13 reads primary-key matches
// via Iterator.Item().ValueCopy. Interrupt after Badger has found the target
// value, while the read transaction still holds Genji's lock.
type metaReadKey struct{}

func onMetadataHit(ctx context.Context, text string, interrupt func()) context.Context {
	return context.WithValue(ctx, metaReadKey{}, func(value []byte) {
		if ctx.Err() == nil && bytes.Contains(value, []byte(text)) {
			interrupt()
		}
	})
}

type metaReadEngine struct{ engine.Engine }
type metaReadTx struct {
	engine.Transaction
	onRead func([]byte)
}
type metaReadStore struct {
	engine.Store
	onRead func([]byte)
}
type metaReadIterator struct {
	engine.Iterator
	onRead func([]byte)
}
type metaReadItem struct {
	engine.Item
	onRead func([]byte)
}

func (e metaReadEngine) Begin(ctx context.Context, opts engine.TxOptions) (engine.Transaction, error) {
	tx, err := e.Engine.Begin(ctx, opts)
	onRead, _ := ctx.Value(metaReadKey{}).(func([]byte))
	if err != nil || opts.Writable || onRead == nil {
		return tx, err
	}
	return metaReadTx{tx, onRead}, nil
}

func (tx metaReadTx) GetStore(name []byte) (engine.Store, error) {
	s, err := tx.Transaction.GetStore(name)
	if err != nil {
		return nil, err
	}
	return metaReadStore{s, tx.onRead}, nil
}

func (s metaReadStore) Iterator(opts engine.IteratorOptions) engine.Iterator {
	return metaReadIterator{s.Store.Iterator(opts), s.onRead}
}

func (it metaReadIterator) Item() engine.Item {
	return metaReadItem{it.Iterator.Item(), it.onRead}
}

func (i metaReadItem) ValueCopy(buf []byte) ([]byte, error) {
	value, err := i.Item.ValueCopy(buf)
	if err == nil {
		i.onRead(value)
	}
	return value, err
}

func newMetaReadDB(t *testing.T) docdb.DocDB {
	t.Helper()
	b, err := badgerengine.NewEngine(badger.DefaultOptions("").WithInMemory(true).WithLogger(nil))
	require.NoError(t, err)
	g, err := genji.New(t.Context(), metaReadEngine{b})
	require.NoError(t, err)
	db, err := docdb.NewGenjiDBFromGenji(g)
	require.NoError(t, err)
	t.Cleanup(func() {
		// A leaked read lock also blocks Close. Bound cleanup on regression.
		closed := make(chan error, 1)
		go func() { closed <- db.Close() }()
		require.NoError(t, awaitTopSQL(t, closed, "Genji close"))
	})
	return db
}

func awaitTopSQL[T any](t *testing.T, done <-chan T, what string) T {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func TestGenjiInterruptedMetadataHit(t *testing.T) {
	for _, kind := range []string{"sql", "plan"} {
		for _, mode := range []string{"cancel", "deadline"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				db := newMetaReadDB(t)
				write := func(id byte) error {
					err := db.WriteSQLMeta(t.Context(), &tipb.SQLMeta{SqlDigest: []byte{id}, NormalizedSql: fmt.Sprintf("sql-%d", id)})
					if err != nil {
						return err
					}
					return db.WritePlanMeta(t.Context(), &tipb.PlanMeta{
						PlanDigest: []byte{id}, NormalizedPlan: fmt.Sprintf("plan-%d", id),
						EncodedNormalizedPlan: fmt.Sprintf("encoded-%d", id),
					})
				}
				require.NoError(t, write(1))

				var ctx context.Context
				var cancel context.CancelFunc
				want := context.Canceled
				if mode == "deadline" {
					ctx, cancel = context.WithTimeout(t.Context(), 500*time.Millisecond)
					want = context.DeadlineExceeded
				} else {
					ctx, cancel = context.WithCancel(t.Context())
				}
				defer cancel()
				hit := false
				request := onMetadataHit(ctx, kind+"-1", func() {
					// Keep the transaction open until the original request ends.
					hit = true
					if mode == "cancel" {
						cancel()
					}
					<-ctx.Done()
				})
				var err error
				if kind == "sql" {
					_, err = db.QuerySQLMeta(request, "01")
				} else {
					_, _, err = db.QueryPlanMeta(request, "01")
				}
				require.True(t, hit, "request must still be live when Badger returns the seed")
				require.ErrorIs(t, err, want)

				written := make(chan error, 1)
				go func() { written <- write(2) }()
				require.NoError(t, awaitTopSQL(t, written, "next metadata write"))
				sql, err := db.QuerySQLMeta(t.Context(), "01")
				require.NoError(t, err)
				require.Equal(t, "sql-1", sql)
				plan, encoded, err := db.QueryPlanMeta(t.Context(), "01")
				require.NoError(t, err)
				require.Equal(t, "plan-1", plan)
				require.Equal(t, "encoded-1", encoded)
			})
		}
	}
}
