package tds

import (
	"testing"

	"github.com/ha1tch/aul/pkg/protocol"
	"github.com/ha1tch/aul/pkg/tds"
)

func TestNormalizeSystemProcID(t *testing.T) {
	tests := []struct {
		name string
		want uint16
	}{
		{"sp_executesql", tds.ProcIDExecuteSQL},
		{"sp_prepare", tds.ProcIDPrepare},
		{"sp_prepexec", tds.ProcIDPrepExec},
		{"sp_execute", tds.ProcIDExecute},
		{"sp_unprepare", tds.ProcIDUnprepare},
		{"SP_PREPEXEC", tds.ProcIDPrepExec},
		{"sp_help", 0},
	}

	for _, tt := range tests {
		req := &tds.RPCRequest{ProcName: tt.name}
		normalizeSystemProcID(req)
		if req.ProcID != tt.want {
			t.Errorf("normalizeSystemProcID(%q) = %d, want %d", tt.name, req.ProcID, tt.want)
		}
	}
}

func TestSubstitutePreparedParams(t *testing.T) {
	tests := []struct {
		name   string
		stmt   string
		values []interface{}
		want   string
	}{
		{
			name:   "two placeholders",
			stmt:   "SELECT ? AS n, ? AS s",
			values: []interface{}{int64(42), "hello"},
			want:   "SELECT 42 AS n, 'hello' AS s",
		},
		{
			name:   "question mark inside string literal",
			stmt:   "SELECT '?' AS q, ? AS n",
			values: []interface{}{1},
			want:   "SELECT '?' AS q, 1 AS n",
		},
		{
			name:   "escaped quote",
			stmt:   "SELECT ? AS s",
			values: []interface{}{"it's"},
			want:   "SELECT 'it''s' AS s",
		},
		{
			name:   "null value",
			stmt:   "SELECT ? AS v",
			values: []interface{}{nil},
			want:   "SELECT NULL AS v",
		},
		{
			name:   "missing value becomes null",
			stmt:   "SELECT ?, ?",
			values: []interface{}{1},
			want:   "SELECT 1, NULL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := substitutePreparedParams(tt.stmt, tt.values)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("substitutePreparedParams(%q) = %q, want %q", tt.stmt, got, tt.want)
			}
		})
	}
}

func TestParseSystemProcCall(t *testing.T) {
	tests := []struct {
		sql      string
		wantName string
		wantOK   bool
	}{
		{"exec sp_tables", "sp_tables", true},
		{"EXEC sp_tables @table_name = N'%'", "sp_tables", true},
		{"execute [dbo].[sp_columns] @table_name='demo'", "sp_columns", true},
		{"sp_pkeys @table_name = 'demo'", "sp_pkeys", true},
		{"select 1", "", false},
		{"exec dbo.MyProc", "", false},
	}

	for _, tt := range tests {
		name, _, ok := parseSystemProcCall(tt.sql)
		if ok != tt.wantOK || name != tt.wantName {
			t.Errorf("parseSystemProcCall(%q) = (%q, %v), want (%q, %v)", tt.sql, name, ok, tt.wantName, tt.wantOK)
		}
	}

	name, params, ok := parseSystemProcCall("EXEC sp_tables @table_name = N'%'")
	if !ok || name != "sp_tables" {
		t.Fatalf("unexpected: %q %v", name, ok)
	}
	if params["table_name"] != "%" {
		t.Errorf("table_name = %v, want %%", params["table_name"])
	}
}

func TestSystemProcRequest(t *testing.T) {
	req, ok := systemProcRequest("EXEC sp_tables @P0, @P1, @P2, @P3", []interface{}{nil, nil, nil, nil})
	if !ok {
		t.Fatal("EXEC sp_tables was not recognised")
	}
	if req.Type != protocol.RequestCall || req.ProcedureName != "sp_tables" {
		t.Fatalf("unexpected request: type=%v proc=%q", req.Type, req.ProcedureName)
	}
	if len(req.Parameters) != 4 {
		t.Errorf("parameters = %d, want 4", len(req.Parameters))
	}
}
