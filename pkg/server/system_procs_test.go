package server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/ha1tch/aul/pkg/log"
	"github.com/ha1tch/aul/pkg/procedure"
	"github.com/ha1tch/aul/pkg/protocol"
	"github.com/ha1tch/aul/pkg/runtime"
	"github.com/ha1tch/aul/pkg/storage"
)

// testConn is a minimal protocol.Connection for handler tests.
type testConn struct{}

func (testConn) ReadRequest() (protocol.Request, error) { return protocol.Request{}, nil }
func (testConn) SendResult(protocol.Result) error       { return nil }
func (testConn) Close() error                           { return nil }
func (testConn) RemoteAddr() net.Addr                   { return &net.TCPAddr{IP: net.ParseIP("127.0.0.1")} }
func (testConn) SetDeadline(time.Time) error            { return nil }
func (testConn) Properties() map[string]string          { return nil }

func newTestHandler(t *testing.T) (*ConnectionHandler, *storage.SQLiteStorage) {
	t.Helper()

	st, err := storage.NewInMemorySQLiteStorage()
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	t.Cleanup(func() { st.Close() })

	reg := procedure.NewRegistry()
	st.SetRegistry(reg)

	logger := log.New(log.Config{DefaultLevel: log.LevelError})
	cfg := runtime.DefaultConfig()
	cfg.JITEnabled = false

	rt := runtime.New(cfg, reg, logger)
	rt.SetStorage(st)

	h := NewConnectionHandler(testConn{}, rt, reg, logger, false)
	h.currentDB = "master"
	return h, st
}

func TestSystemProcTables(t *testing.T) {
	h, st := newTestHandler(t)
	ctx := context.Background()

	if _, err := st.Exec(ctx, "CREATE TABLE demo_items (id INTEGER, name TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}

	res := h.handleExec(ctx, protocol.Request{ProcedureName: "sp_tables"})
	if res.Type != protocol.ResultRows || len(res.ResultSets) == 0 {
		t.Fatalf("unexpected result: type=%v sets=%d", res.Type, len(res.ResultSets))
	}

	wantCols := []string{"TABLE_QUALIFIER", "TABLE_OWNER", "TABLE_NAME", "TABLE_TYPE", "REMARKS"}
	for i, want := range wantCols {
		if got := res.ResultSets[0].Columns[i].Name; got != want {
			t.Errorf("column %d = %q, want %q", i, got, want)
		}
	}

	found := false
	for _, row := range res.ResultSets[0].Rows {
		if len(row) >= 4 && valueString(row[2]) == "demo_items" {
			found = true
			if got := valueString(row[3]); got != "TABLE" {
				t.Errorf("TABLE_TYPE = %q, want TABLE", got)
			}
		}
	}
	if !found {
		t.Fatalf("demo_items not in sp_tables rows: %v", res.ResultSets[0].Rows)
	}
}

func TestSystemProcColumns(t *testing.T) {
	h, st := newTestHandler(t)
	ctx := context.Background()

	if _, err := st.Exec(ctx, "CREATE TABLE demo_items (id INTEGER, name TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}

	res := h.handleExec(ctx, protocol.Request{ProcedureName: "sp_columns"})
	if res.Type != protocol.ResultRows || len(res.ResultSets) == 0 {
		t.Fatalf("unexpected result: type=%v sets=%d", res.Type, len(res.ResultSets))
	}

	names := map[string]bool{}
	for _, row := range res.ResultSets[0].Rows {
		if len(row) >= 4 && valueString(row[2]) == "demo_items" {
			names[valueString(row[3])] = true
		}
	}
	if !names["id"] || !names["name"] {
		t.Fatalf("columns not returned, got %v", names)
	}
}

func TestSystemProcMissingIsNotHandled(t *testing.T) {
	h, _ := newTestHandler(t)
	ctx := context.Background()

	if _, ok := h.handleSystemProcedure(ctx, protocol.Request{ProcedureName: "dbo.HelloWorld"}); ok {
		t.Fatal("handleSystemProcedure should not handle user procedures")
	}
}
