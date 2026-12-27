package database

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/stretchr/testify/assert"
)

func TestAthenaCancelStopsQuery(t *testing.T) {
	stream := func(conn *AthenaConn, ctx context.Context, sql string) error {
		_, err := conn.StreamRowsContext(ctx, sql)
		return err
	}
	exec := func(conn *AthenaConn, ctx context.Context, sql string) error {
		_, err := conn.ExecContext(ctx, sql)
		return err
	}

	cases := []struct {
		name         string
		run          func(*AthenaConn, context.Context, string) error
		sql          string
		cancelInPoll bool // cancel during the status request, not between two of them
		state        string
		stops        int32
	}{
		{"stream", stream, "select * from t", false, "RUNNING", 1},
		{"stream, cancel in poll", stream, "select * from t", true, "RUNNING", 1},
		{"stream, comment and cte", stream, "-- c\nwith a as (select 1) select * from a", false, "RUNNING", 1},
		{"stream, failed query", stream, "select * from t", false, "FAILED", 0},
		{"unload to sling temp folder", exec, "unload (select 1)\nto 's3://b/stage/sling_temp/x'", false, "RUNNING", 1},
		{"unload, cancel in poll", exec, "unload (select 1)\nto 's3://b/stage/sling_temp/x'", true, "RUNNING", 1},
		{"merge", exec, "merge into t using s on t.id = s.id when matched then delete", false, "RUNNING", 1},
		{"unload to user folder", exec, "unload (select 1) to 's3://b/mine/x'", false, "RUNNING", 0},
		{"insert", exec, "insert into t select * from s", false, "RUNNING", 0},
		{"insert, cancel in poll", exec, "insert into t select * from s", true, "RUNNING", 0},
		{"ctas", exec, "create table t as select * from s", false, "RUNNING", 0},
		{"insert as stream", stream, "insert into t select * from s", false, "RUNNING", 0},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var stops atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.1")
				switch strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "AmazonAthena.") {
				case "StartQueryExecution":
					w.Write([]byte(`{"QueryExecutionId":"q1"}`))
				case "GetQueryExecution":
					if c.cancelInPoll {
						cancel()
						time.Sleep(100 * time.Millisecond)
					} else {
						time.AfterFunc(100*time.Millisecond, cancel)
					}
					w.Write([]byte(`{"QueryExecution":{"Status":{"State":"` + c.state + `"}}}`))
				case "StopQueryExecution":
					stops.Add(1)
					w.Write([]byte(`{}`))
				}
			}))
			defer srv.Close()

			conn := &AthenaConn{StagingLocation: "s3://b/stage"}
			conn.BaseConn.Type = dbio.TypeDbAthena
			conn.context = g.NewContext(context.Background())
			conn.properties = map[string]string{"connected": "true"}
			conn.Client = athena.New(athena.Options{
				Region:       "us-east-1",
				BaseEndpoint: aws.String(srv.URL),
				Credentials:  credentials.NewStaticCredentialsProvider("k", "s", ""),
			})
			instance := Connection(conn)
			conn.instance = &instance

			assert.Error(t, c.run(conn, ctx, c.sql))
			assert.Equal(t, c.stops, stops.Load(), "stop requests")
		})
	}
}
