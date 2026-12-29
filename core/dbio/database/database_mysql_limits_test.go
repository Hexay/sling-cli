package database

import (
	"math"
	"testing"
	"time"

	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMySQLLimitWiderType(t *testing.T) {
	date := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	east := time.FixedZone("", 2*60*60)

	for _, tc := range []struct {
		columnType       string
		precision, scale int
		val              any
		want             iop.ColumnType // empty: the value fits
	}{
		{"bigint", 19, 0, int64(math.MaxInt64), ""},
		{"bigint", 19, 0, "15001.000000", ""},
		{"bigint", 19, 0, 1e3, ""},
		{"bigint", 19, 0, "1e3", ""},
		{"bigint", 19, 0, "0.00", ""},
		{"bigint", 19, 0, " +42 ", ""},
		{"bigint", 19, 0, "", ""},
		{"bigint", 19, 0, true, ""},
		{"bigint", 19, 0, 15001.75, iop.DecimalType},
		{"bigint", 19, 0, "15001.75", iop.DecimalType},
		{"bigint", 19, 0, "1e-3", iop.DecimalType},
		{"bigint", 19, 0, 18446744073709551615.0, iop.StringType},
		{"bigint", 19, 0, "1234567890123456789.5", iop.StringType},
		{"bigint", 19, 0, "n/a", iop.StringType},
		{"bigint", 19, 0, "true", iop.StringType},
		{"bigint", 19, 0, "1e999999999", iop.StringType},
		{"bigint unsigned", 20, 0, "18446744073709551615", ""},
		{"bigint unsigned", 20, 0, int64(-1), iop.BigIntType},
		{"int(11)", 10, 0, int64(math.MaxInt32), ""},
		{"int", 10, 0, int64(math.MinInt32), ""},
		{"int", 10, 0, int64(math.MaxInt32) + 1, iop.BigIntType},
		{"smallint", 5, 0, int32(40000), iop.BigIntType},
		{"decimal(24,6)", 24, 6, "999999999999999999.999999", ""},
		{"decimal(24,6)", 24, 6, "0000000000000000000000001.5", ""},
		{"decimal(24,6)", 24, 6, "-1000000000000000000", iop.StringType},
		{"decimal(24,6)", 24, 6, "0.12345678", ""}, // rounds, not rejected
		{"decimal(24,6)", 24, 6, 1.5, ""},
		{"decimal(24,6)", 24, 6, "n/a", iop.StringType},
		{"decimal(3,3)", 3, 3, "0.5", ""},
		{"double", 22, 0, "1.5e10", ""},
		{"double", 22, 0, "n/a", iop.StringType},
		{"date", 0, 0, date, ""},
		{"date", 0, 0, time.Date(2026, 1, 2, 0, 0, 0, 0, east), ""},
		{"date", 0, 0, date.In(east), ""},
		{"date", 0, 0, "", ""},
		{"date", 0, 0, date.Add(time.Microsecond), iop.DatetimeType},
		{"date", 0, 0, "unknown", iop.StringType},
		{"datetime(6)", 0, 0, date.Add(time.Microsecond), ""},
		{"datetime(6)", 0, 0, "unknown", iop.StringType},
	} {
		limit, ok := newMySQLLimit("v", tc.columnType, tc.precision, tc.scale)
		require.True(t, ok, tc.columnType)
		assert.Equal(t, tc.want, limit.widerType(tc.val), "%T %v in %s", tc.val, tc.val, tc.columnType)
	}

	boolean, ok := newMySQLLimit("v", "tinyint(1)", 3, 0)
	require.True(t, ok)
	boolean.isBool = true
	for val, want := range map[any]iop.ColumnType{"true": "", "false": "", "": "", "maybe": iop.StringType, "5": iop.StringType} {
		assert.Equal(t, want, boolean.widerType(val), "%v in a bool column", val)
	}

	for _, columnType := range []string{"varchar(255)", "mediumtext", "json", "longblob"} {
		_, ok := newMySQLLimit("v", columnType, 0, 0)
		assert.False(t, ok, columnType)
	}
}

func TestMySQLRowCheckStopsStream(t *testing.T) {
	limit, _ := newMySQLLimit("price", "bigint", 19, 0)
	limits := mysqlLimits{limit}

	columns := iop.NewColumns(iop.Column{Name: "id", Type: iop.BigIntType}, iop.Column{Name: "Price", Type: iop.BigIntType})
	ds := iop.NewDatastream(columns)
	ds.NewRowCheck = limits.rowCheck
	batch := ds.NewBatch(columns)
	batch.Push([]any{int64(1), int64(10)})
	batch.Push([]any{int64(2), nil})
	batch.Push([]any{int64(3), 19.99})
	batch.Push([]any{int64(4), int64(40)})
	batch.Close()

	rows := 0
	for range batch.Rows() {
		rows++
	}
	assert.Equal(t, 2, rows)
	assert.ErrorContains(t, ds.Err(), "value 19.99 of column price does not fit bigint")
	assert.ErrorContains(t, ds.Err(), "`columns: {price: decimal}`")
	assert.ErrorContains(t, ds.Err(), "SLING_SAMPLE_SIZE")
}
