package database

import (
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/shopspring/decimal"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/spf13/cast"
)

// mysqlLimit is what a column of a MySQL table holds.
type mysqlLimit struct {
	name      string
	dbType    string          // for the error message, such as decimal(24,6)
	kind      iop.ColumnType  // BigIntType for all integers, DecimalType, FloatType, DateType or DatetimeType
	min, max  decimal.Decimal // integers
	intDigits int             // decimals: digits before the point
	isBool    bool            // sling loads true and false into it as 1 and 0
}

// mysqlLimits rejects a value that MySQL would round, cut or write as 0
// without an error. LOAD DATA LOCAL does so in all SQL modes, and inserts
// round fractions and drop the time of a date.
type mysqlLimits []mysqlLimit

// getLimits gives the limits of the columns whose type sling inferred. A type
// from the user or from the source schema is a choice, so its values pass.
func (conn *MySQLConn) getLimits(tableFName string, ds *iop.Datastream, columns iop.Columns) (limits mysqlLimits, err error) {
	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		return nil, g.Error(err, "could not parse table name: "+tableFName)
	}

	// the stream can change a table column on this connection at the same time
	mux := ds.Context.Mux
	if df := ds.Df(); df != nil {
		mux = df.Context.Mux
	}
	mux.Lock()
	defer mux.Unlock()

	escape := func(s string) string { return strings.ReplaceAll(s, "'", "''") }
	data, err := conn.Query(g.F(`select column_name, lower(column_type), numeric_precision, numeric_scale
		from information_schema.columns where table_schema = '%s' and table_name = '%s'`,
		escape(table.Schema), escape(table.Name)) + noDebugKey)
	if err != nil {
		return nil, g.Error(err, "could not get column limits")
	}

	for _, row := range data.Rows {
		limit, ok := newMySQLLimit(cast.ToString(row[0]), cast.ToString(row[1]), cast.ToInt(row[2]), cast.ToInt(row[3]))
		if !ok {
			continue
		}
		col := columns.GetColumn(limit.name)
		if col == nil || (col.Sourced && limit.sameKind(col.Type)) {
			continue
		}
		limit.isBool = col.Type.IsBool()
		limits = append(limits, limit)
	}
	return limits, nil
}

func newMySQLLimit(name, columnType string, precision, scale int) (limit mysqlLimit, ok bool) {
	limit = mysqlLimit{name: name, dbType: columnType}
	baseType, _, _ := strings.Cut(columnType, "(")
	baseType, _, _ = strings.Cut(baseType, " ")

	bits, isInteger := map[string]uint{"tinyint": 8, "smallint": 16, "mediumint": 24, "int": 32, "bigint": 64}[baseType]
	switch {
	case isInteger:
		limit.kind = iop.BigIntType
		low, high := new(big.Int), new(big.Int).Lsh(big.NewInt(1), bits)
		if !strings.Contains(columnType, "unsigned") {
			high.Rsh(high, 1)
			low.Neg(high)
		}
		limit.min = decimal.NewFromBigInt(low, 0)
		limit.max = decimal.NewFromBigInt(high.Sub(high, big.NewInt(1)), 0)
	case baseType == "decimal":
		limit.kind, limit.intDigits = iop.DecimalType, precision-scale
	case baseType == "double" || baseType == "float":
		limit.kind = iop.FloatType
	case baseType == "date":
		limit.kind = iop.DateType
	case baseType == "datetime" || baseType == "timestamp":
		limit.kind = iop.DatetimeType
	default:
		return limit, false
	}
	return limit, true
}

func (l mysqlLimit) sameKind(t iop.ColumnType) bool {
	switch l.kind {
	case iop.BigIntType:
		return t.IsInteger() || t.IsBool()
	case iop.DecimalType, iop.FloatType:
		return t.IsNumber() && !t.IsInteger()
	case iop.DateType:
		return t.IsDate()
	}
	return t.IsDatetime()
}

// rowCheck gives the check for rows that have these columns.
func (ml mysqlLimits) rowCheck(columns iop.Columns) func(row []any) error {
	type indexedLimit struct {
		index int
		limit mysqlLimit
	}
	checks := []indexedLimit{}
	for i, col := range columns {
		for _, l := range ml {
			if strings.EqualFold(l.name, col.Name) {
				checks = append(checks, indexedLimit{i, l})
			}
		}
	}

	return func(row []any) error {
		for _, c := range checks {
			if c.index >= len(row) || row[c.index] == nil {
				continue
			}
			if hint := c.limit.widerType(row[c.index]); hint != "" {
				return c.limit.error(row[c.index], hint)
			}
		}
		return nil
	}
}

func (l mysqlLimit) error(val any, hint iop.ColumnType) error {
	text := cast.ToString(val)
	if t, ok := val.(time.Time); ok {
		text = t.Format("2006-01-02 15:04:05.999999999")
	}
	if runes := []rune(text); len(runes) > 100 {
		text = string(runes[:100]) + "..."
	}
	return g.Error("value %s of column %s does not fit %s, the type that sling chose from the first rows. Set a wider type for the column, for example with `columns: {%s: %s}`, or use more rows to choose the type with a higher SLING_SAMPLE_SIZE (now %d)",
		text, l.name, l.dbType, l.name, hint, iop.SampleSize)
}

// widerType gives the type to suggest when the column would change val, and ""
// when it holds val. A decimal column may round digits after the point.
func (l mysqlLimit) widerType(val any) iop.ColumnType {
	text, isText := val.(string)
	if isText && text == "" {
		return ""
	}

	if l.isBool {
		_, err := cast.ToBoolE(val)
		return lo.Ternary(err != nil, iop.StringType, "")
	}

	if l.kind == iop.DateType || l.kind == iop.DatetimeType {
		t, isTime := val.(time.Time)
		if !isTime {
			return iop.StringType
		}
		// midnight in the zone of the value, or in UTC as sling infers dates
		if l.kind == iop.DateType && !isMidnight(t) && !isMidnight(t.UTC()) {
			return iop.DatetimeType
		}
		return ""
	}

	if l.kind == iop.DecimalType && isText && len(text) <= l.intDigits && isPlainNumber(text) {
		return "" // fast path
	}

	number, ok := toMySQLNumber(val)
	switch {
	case !ok:
		return iop.StringType
	case l.kind == iop.BigIntType && !number.IsInteger():
		// `decimal` alone gives decimal(24,6)
		return lo.Ternary(number.Abs().LessThan(decimal.New(1, 18)), iop.DecimalType, iop.StringType)
	case l.kind == iop.BigIntType && (number.LessThan(l.min) || number.GreaterThan(l.max)):
		return lo.Ternary(number.BigInt().IsInt64(), iop.BigIntType, iop.StringType)
	case l.kind == iop.DecimalType && !number.Abs().LessThan(decimal.New(1, int32(l.intDigits))):
		return iop.StringType
	}
	return ""
}

func isMidnight(t time.Time) bool {
	return t.Hour() == 0 && t.Minute() == 0 && t.Second() == 0 && t.Nanosecond() == 0
}

// isPlainNumber tells if s has only digits, with at most a sign and one point.
func isPlainNumber(s string) bool {
	digits, points := 0, 0
	for i, c := range []byte(s) {
		switch {
		case c >= '0' && c <= '9':
			digits++
		case c == '.':
			points++
		case i == 0 && (c == '-' || c == '+'):
		default:
			return false
		}
	}
	return digits > 0 && points <= 1
}

func toMySQLNumber(val any) (number decimal.Decimal, ok bool) {
	switch v := val.(type) {
	case int64:
		return decimal.NewFromInt(v), true
	case bool:
		return decimal.NewFromInt(lo.Ternary[int64](v, 1, 0)), true
	}

	text := strings.TrimSpace(cast.ToString(val))
	f, err := strconv.ParseFloat(text, 64)
	abs := math.Abs(f)
	switch {
	case err != nil || math.IsNaN(f) || abs > 1e66: // no MySQL decimal is as large
		return number, false
	case abs < 1e-66: // decimal would write out all the zeros
		return number, true
	}
	number, err = decimal.NewFromString(text)
	return number, err == nil
}
