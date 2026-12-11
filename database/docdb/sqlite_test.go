package docdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"testing"

	"github.com/pingcap/ng-monitoring/component/conprof/meta"
	"github.com/stretchr/testify/require"
)

func TestSQLite(t *testing.T) {
	dir, err := os.MkdirTemp(os.TempDir(), "ngm-test-.*")
	require.NoError(t, err)
	db, err := NewSQLiteDB(dir, true)
	require.NoError(t, err)
	testDocDB(t, db)
}

func TestSQLiteQueryCancellationAndRowsErr(t *testing.T) {
	db, err := NewSQLiteDB(t.TempDir(), true)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	bg := context.Background()
	target := meta.ProfileTarget{Kind: "profile", Component: "tidb", Address: "127.0.0.1:10080"}
	for id := int64(1); id <= 3; id++ {
		require.NoError(t, db.ConprofCreateTargetInfo(bg, target, meta.TargetInfo{
			ID:           id,
			LastScrapeTs: 100 + id,
		}))
	}
	require.NoError(t, db.ConprofCreateProfileTables(bg, 1))
	for ts := int64(1); ts <= 3; ts++ {
		require.NoError(t, db.ConprofWriteProfileData(bg, 1, ts, []byte("payload")))
		require.NoError(t, db.ConprofWriteProfileMeta(bg, 1, ts, "ok"))
	}

	sentinel := errors.New("callback failure")

	t.Run("ConprofQueryTargetInfo", func(t *testing.T) {
		ctx, cancel := context.WithCancel(bg)
		rows := 0
		err := db.ConprofQueryTargetInfo(ctx, target, func(meta.TargetInfo) error {
			rows++
			cancel()
			return nil
		})
		require.Error(t, err)
		require.Less(t, rows, 3)

		rows = 0
		err = db.ConprofQueryTargetInfo(bg, target, func(meta.TargetInfo) error {
			rows++
			return sentinel
		})
		require.ErrorIs(t, err, sentinel)
		require.Equal(t, 1, rows)

		var got []int64
		require.NoError(t, db.ConprofQueryTargetInfo(bg, target, func(info meta.TargetInfo) error {
			got = append(got, info.ID)
			return nil
		}))
		require.Len(t, got, 3)
	})

	t.Run("ConprofQueryAllProfileTargets", func(t *testing.T) {
		ctx, cancel := context.WithCancel(bg)
		rows := 0
		err := db.ConprofQueryAllProfileTargets(ctx, func(meta.ProfileTarget, meta.TargetInfo) error {
			rows++
			cancel()
			return nil
		})
		require.Error(t, err)
		require.Less(t, rows, 3)

		rows = 0
		err = db.ConprofQueryAllProfileTargets(bg, func(meta.ProfileTarget, meta.TargetInfo) error {
			rows++
			return sentinel
		})
		require.ErrorIs(t, err, sentinel)
		require.Equal(t, 1, rows)

		var got []int64
		require.NoError(t, db.ConprofQueryAllProfileTargets(bg, func(_ meta.ProfileTarget, info meta.TargetInfo) error {
			got = append(got, info.ID)
			return nil
		}))
		require.Len(t, got, 3)
	})

	t.Run("ConprofQueryProfileData", func(t *testing.T) {
		ctx, cancel := context.WithCancel(bg)
		rows := 0
		err := db.ConprofQueryProfileData(ctx, 1, 1, 3, func(int64, []byte) error {
			rows++
			cancel()
			return nil
		})
		require.Error(t, err)
		require.Less(t, rows, 3)

		rows = 0
		err = db.ConprofQueryProfileData(bg, 1, 1, 3, func(int64, []byte) error {
			rows++
			return sentinel
		})
		require.ErrorIs(t, err, sentinel)
		require.Equal(t, 1, rows)

		var got []int64
		require.NoError(t, db.ConprofQueryProfileData(bg, 1, 1, 3, func(ts int64, _ []byte) error {
			got = append(got, ts)
			return nil
		}))
		require.Equal(t, []int64{3, 2, 1}, got)
	})

	t.Run("ConprofQueryProfileMeta", func(t *testing.T) {
		ctx, cancel := context.WithCancel(bg)
		rows := 0
		err := db.ConprofQueryProfileMeta(ctx, 1, 1, 3, func(int64, string) error {
			rows++
			cancel()
			return nil
		})
		require.Error(t, err)
		require.Less(t, rows, 3)

		rows = 0
		err = db.ConprofQueryProfileMeta(bg, 1, 1, 3, func(int64, string) error {
			rows++
			return sentinel
		})
		require.ErrorIs(t, err, sentinel)
		require.Equal(t, 1, rows)

		var got []int64
		require.NoError(t, db.ConprofQueryProfileMeta(bg, 1, 1, 3, func(ts int64, _ string) error {
			got = append(got, ts)
			return nil
		}))
		require.Equal(t, []int64{3, 2, 1}, got)
	})

	t.Run("LoadConfig", func(t *testing.T) {
		want := map[string]string{"m1": "v1", "m2": "v2", "m3": "v3"}
		require.NoError(t, db.SaveConfig(bg, want))

		canceledCtx, cancel := context.WithCancel(bg)
		cancel()
		got, err := db.LoadConfig(canceledCtx)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, got)

		got, err = db.LoadConfig(bg)
		require.NoError(t, err)
		require.Equal(t, want, got)

		// Verify LoadConfig also propagates mid-iteration Rows.Err() after reading a row.
		sqlDB := sql.OpenDB(&partialConfigConnector{err: context.Canceled})
		defer func() {
			require.NoError(t, sqlDB.Close())
		}()
		fakeSQLite := &sqliteDB{db: sqlDB}
		got, err = fakeSQLite.LoadConfig(bg)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, got)
	})
}

type partialConfigConnector struct {
	err error
}

func (c *partialConfigConnector) Connect(context.Context) (driver.Conn, error) {
	return &partialConfigConn{err: c.err}, nil
}

func (c *partialConfigConnector) Driver() driver.Driver {
	return nil
}

type partialConfigConn struct {
	err error
}

func (c *partialConfigConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected Prepare")
}

func (c *partialConfigConn) Close() error {
	return nil
}

func (c *partialConfigConn) Begin() (driver.Tx, error) {
	return nil, errors.New("unexpected Begin")
}

func (c *partialConfigConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &partialConfigRows{err: c.err}, nil
}

type partialConfigRows struct {
	step int
	err  error
}

func (r *partialConfigRows) Columns() []string {
	return []string{"module", "config"}
}

func (r *partialConfigRows) Close() error {
	return nil
}

func (r *partialConfigRows) Next(dest []driver.Value) error {
	r.step++
	if r.step == 1 {
		dest[0] = "m1"
		dest[1] = "c1"
		return nil
	}
	return r.err
}
