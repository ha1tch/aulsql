package tds

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ha1tch/aul/pkg/tds"
)

// Prepared statement RPC support (sp_prepare / sp_prepexec / sp_execute /
// sp_unprepare).
//
// JDBC-based clients (mssql-jdbc, used by DBX and others) do not send plain
// SQL batches for parameterised queries. They call sp_prepexec with a handle
// output parameter, a parameter definition string, the SQL text and the values.
// These helpers translate those RPC calls into ordinary SQL execution.

// extractPreparedCall pulls (stmt, paramDefs, values) out of sp_prepare /
// sp_prepexec. Parameter layout is:
//
//	@handle OUTPUT, @params, @stmt, @p1, @p2, ...
func extractPreparedCall(rpcReq *tds.RPCRequest, withValues bool) (string, string, []interface{}) {
	var stmt, paramDefs string

	for _, p := range rpcReq.Parameters {
		name := strings.ToLower(strings.TrimPrefix(p.Name, "@"))
		switch name {
		case "stmt", "statement":
			if s, ok := p.Value.(string); ok {
				stmt = s
			}
		case "params", "paramdefs":
			if s, ok := p.Value.(string); ok {
				paramDefs = s
			}
		}
	}

	if stmt == "" && len(rpcReq.Parameters) >= 3 {
		if s, ok := rpcReq.Parameters[2].Value.(string); ok {
			stmt = s
		}
		if s, ok := rpcReq.Parameters[1].Value.(string); ok {
			paramDefs = s
		}
	}

	var values []interface{}
	if withValues {
		for i := 3; i < len(rpcReq.Parameters); i++ {
			values = append(values, parameterValue(rpcReq.Parameters[i]))
		}
	}

	return stmt, paramDefs, values
}

// extractExecuteCall pulls (handle, values) out of sp_execute / sp_unprepare.
func extractExecuteCall(rpcReq *tds.RPCRequest) (int32, []interface{}) {
	if len(rpcReq.Parameters) == 0 {
		return 0, nil
	}

	var handle int32
	switch h := rpcReq.Parameters[0].Value.(type) {
	case int64:
		handle = int32(h)
	case int32:
		handle = h
	case int:
		handle = int32(h)
	}

	var values []interface{}
	for i := 1; i < len(rpcReq.Parameters); i++ {
		values = append(values, parameterValue(rpcReq.Parameters[i]))
	}
	return handle, values
}

// parameterValue returns the RPC parameter value, using nil for NULL.
func parameterValue(p tds.RPCParam) interface{} {
	if p.IsNull {
		return nil
	}
	return p.Value
}

// acquirePreparedHandle stores a prepared statement and returns its handle.
func (c *Connection) acquirePreparedHandle(stmt, paramDefs string, paramCount int) int32 {
	if c.phase3State == nil {
		c.phase3State = NewConnectionPhase3State()
	}

	handle := c.phase3State.stmtHandlePool.Acquire()
	c.phase3State.PreparedStatements[handle] = &tds.PreparedStatement{
		Handle:     handle,
		SQL:        stmt,
		ParamDefs:  paramDefs,
		ParamCount: paramCount,
		CreatedAt:  time.Now(),
	}
	return handle
}

// lookupPrepared returns the SQL text for a prepared statement handle.
func (c *Connection) lookupPrepared(handle int32) (string, bool) {
	if c.phase3State == nil {
		return "", false
	}
	ps, ok := c.phase3State.PreparedStatements[handle]
	if !ok {
		return "", false
	}
	return ps.SQL, true
}

// releasePrepared releases a prepared statement handle.
func (c *Connection) releasePrepared(handle int32) {
	if c.phase3State == nil {
		return
	}
	if _, ok := c.phase3State.PreparedStatements[handle]; ok {
		delete(c.phase3State.PreparedStatements, handle)
		c.phase3State.stmtHandlePool.Release(handle)
	}
}

// substitutePreparedParams replaces the ? placeholders in a statement with SQL
// literals. Placeholders inside single-quoted strings are left untouched.
func substitutePreparedParams(stmt string, values []interface{}) (string, error) {
	var b strings.Builder
	b.Grow(len(stmt) + 16*len(values))

	vi := 0
	inQuote := false

	for i := 0; i < len(stmt); i++ {
		ch := stmt[i]

		if inQuote {
			b.WriteByte(ch)
			if ch == '\'' {
				if i+1 < len(stmt) && stmt[i+1] == '\'' {
					b.WriteByte('\'')
					i++
				} else {
					inQuote = false
				}
			}
			continue
		}

		switch ch {
		case '\'':
			inQuote = true
			b.WriteByte(ch)
		case '?':
			if vi < len(values) {
				b.WriteString(sqlLiteral(values[vi]))
				vi++
			} else {
				b.WriteString("NULL")
			}
		default:
			b.WriteByte(ch)
		}
	}

	return b.String(), nil
}

// sqlLiteral renders a Go value as a SQL literal.
func sqlLiteral(v interface{}) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	case []byte:
		if len(x) == 0 {
			return "0x"
		}
		return "0x" + hex.EncodeToString(x)
	case time.Time:
		return "'" + x.Format("2006-01-02 15:04:05.9999999") + "'"
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float32:
		return strconv.FormatFloat(float64(x), 'f', -1, 32)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return "'" + strings.ReplaceAll(fmt.Sprintf("%v", x), "'", "''") + "'"
	}
}

// normalizeSystemProcID maps a system procedure name to its built-in procedure
// id. mssql-jdbc sends sp_prepare/sp_prepexec/sp_execute/sp_unprepare and
// sp_executesql by name (ProcID == 0), while go-mssqldb uses the numeric ids.
func normalizeSystemProcID(rpcReq *tds.RPCRequest) {
	if rpcReq.ProcID != 0 {
		return
	}

	name := strings.ToLower(strings.TrimSpace(rpcReq.ProcName))
	if idx := strings.LastIndex(name, "."); idx >= 0 {
		name = name[idx+1:]
	}

	switch name {
	case "sp_executesql":
		rpcReq.ProcID = tds.ProcIDExecuteSQL
	case "sp_prepare":
		rpcReq.ProcID = tds.ProcIDPrepare
	case "sp_prepexec":
		rpcReq.ProcID = tds.ProcIDPrepExec
	case "sp_execute":
		rpcReq.ProcID = tds.ProcIDExecute
	case "sp_unprepare":
		rpcReq.ProcID = tds.ProcIDUnprepare
	}
}

// knownSystemProcs are SQL Server metadata procedures answered by aul.
var knownSystemProcs = map[string]bool{
	"sp_tables":        true,
	"sp_columns":       true,
	"sp_columns_100":   true,
	"sp_columns_170":   true,
	"sp_pkeys":         true,
	"sp_statistics":    true,
	"sp_fkeys":         true,
	"sp_server_info":   true,
	"sp_datatype_info": true,
}

// parseSystemProcCall recognises an EXEC of a known metadata procedure, which
// some drivers wrap inside sp_executesql instead of sending a direct RPC.
func parseSystemProcCall(sql string) (string, map[string]interface{}, bool) {
	s := strings.TrimSpace(sql)
	lower := strings.ToLower(s)

	switch {
	case strings.HasPrefix(lower, "exec "):
		s = strings.TrimSpace(s[5:])
	case strings.HasPrefix(lower, "execute "):
		s = strings.TrimSpace(s[8:])
	case strings.HasPrefix(lower, "exec("):
		return "", nil, false
	}

	fields := strings.Fields(s)
	if len(fields) == 0 {
		return "", nil, false
	}

	name := strings.ToLower(fields[0])
	name = strings.ReplaceAll(name, "[", "")
	name = strings.ReplaceAll(name, "]", "")
	name = strings.Trim(name, "();")
	if idx := strings.LastIndex(name, "."); idx >= 0 {
		name = name[idx+1:]
	}
	if !knownSystemProcs[name] {
		return "", nil, false
	}

	return name, parseSystemProcArgs(s), true
}

// parseSystemProcArgs parses positional or @named arguments of a system
// procedure call.
func parseSystemProcArgs(sql string) map[string]interface{} {
	// Drop the procedure name.
	idx := strings.IndexAny(sql, " \t\r\n")
	if idx < 0 {
		return nil
	}
	rest := strings.TrimSpace(sql[idx:])
	if rest == "" {
		return nil
	}

	params := map[string]interface{}{}
	position := 0

	for _, part := range splitArgs(rest) {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name := ""
		valueText := part
		if strings.HasPrefix(part, "@") {
			if eq := strings.Index(part, "="); eq > 0 {
				name = strings.TrimPrefix(strings.TrimSpace(part[:eq]), "@")
				valueText = strings.TrimSpace(part[eq+1:])
			}
		}
		position++
		if name == "" {
			name = "p" + strconv.Itoa(position)
		}
		params[name] = parseSQLScalar(valueText)
	}

	return params
}

// splitArgs splits a procedure argument list on commas outside quotes.
func splitArgs(s string) []string {
	var parts []string
	var b strings.Builder
	inQuote := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inQuote {
			b.WriteByte(ch)
			if ch == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					b.WriteByte('\'')
					i++
				} else {
					inQuote = false
				}
			}
			continue
		}
		switch ch {
		case '\'':
			inQuote = true
			b.WriteByte(ch)
		case ',':
			parts = append(parts, b.String())
			b.Reset()
		default:
			b.WriteByte(ch)
		}
	}
	if b.Len() > 0 {
		parts = append(parts, b.String())
	}
	return parts
}

// parseSQLScalar decodes a simple SQL literal.
func parseSQLScalar(s string) interface{} {
	s = strings.TrimSpace(s)
	upper := strings.ToUpper(s)
	if upper == "NULL" {
		return nil
	}
	// N'...' or '...'
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
	}
	if len(s) >= 3 && (s[0] == 'N' || s[0] == 'n') && s[1] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[2:len(s)-1], "''", "'")
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f
	}
	return s
}

// findSystemProcCall recognises a system procedure call even when it is part of
// a larger SQL batch (for example "SET NOCOUNT ON; EXEC sp_tables ...").
func findSystemProcCall(sql string) (string, map[string]interface{}, bool) {
	if name, params, ok := parseSystemProcCall(sql); ok {
		return name, params, true
	}

	lower := strings.ToLower(sql)
	for _, prefix := range []string{"exec ", "execute "} {
		if idx := strings.LastIndex(lower, prefix); idx >= 0 {
			if name, params, ok := parseSystemProcCall(sql[idx:]); ok {
				return name, params, true
			}
		}
	}
	return "", nil, false
}
