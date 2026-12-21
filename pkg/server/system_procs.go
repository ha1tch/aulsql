package server

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ha1tch/aul/pkg/protocol"
	"github.com/ha1tch/aul/pkg/runtime"
)

// SQL Server system procedures that JDBC clients use for metadata discovery.
// aul does not implement them as stored procedures; they are answered from the
// system catalog so tools such as DBX can browse tables and columns.

// handleSystemProcedure returns a result if the request targets a supported
// SQL Server metadata procedure.
func (h *ConnectionHandler) handleSystemProcedure(ctx context.Context, req protocol.Request) (protocol.Result, bool) {
	name := strings.ToLower(strings.TrimSpace(req.ProcedureName))
	if idx := strings.LastIndex(name, "."); idx >= 0 {
		name = name[idx+1:]
	}

	switch name {
	case "sp_tables":
		return h.spTables(ctx, req), true
	case "sp_columns", "sp_columns_100":
		return h.spColumns(ctx, req), true
	case "sp_columns_170":
		return h.spColumnsJdbc(ctx, req), true
	case "sp_pkeys":
		return h.spPkeys(ctx, req), true
	case "sp_statistics":
		return h.spStatistics(ctx, req), true
	case "sp_fkeys":
		return h.spFkeys(ctx, req), true
	case "sp_server_info":
		return emptyProcedureResult(
			"attribute_id", "attribute_name", "attribute_value",
		), true
	case "sp_datatype_info":
		return emptyProcedureResult(
			"TYPE_NAME", "DATA_TYPE", "PRECISION", "LITERAL_PREFIX",
			"LITERAL_SUFFIX", "CREATE_PARAMS", "NULLABLE", "CASE_SENSITIVE",
			"SEARCHABLE", "UNSIGNED_ATTRIBUTE", "MONEY", "AUTO_INCREMENT",
			"LOCAL_TYPE_NAME", "MINIMUM_SCALE", "MAXIMUM_SCALE",
			"SQL_DATA_TYPE", "SQL_DATETIME_SUB", "NUM_PREC_RADIX",
			"INTERVAL_PRECISION", "US_DATA_TYPE",
		), true
	}

	return protocol.Result{}, false
}

// spTables implements sp_tables. The optional table name filter is honoured
// when present; otherwise all tables are returned.
func (h *ConnectionHandler) spTables(ctx context.Context, req protocol.Request) protocol.Result {
	rs := protocol.ResultSet{
		Columns: []protocol.ColumnInfo{
			{Name: "TABLE_QUALIFIER", Type: "nvarchar", Ordinal: 0},
			{Name: "TABLE_OWNER", Type: "nvarchar", Ordinal: 1},
			{Name: "TABLE_NAME", Type: "nvarchar", Ordinal: 2},
			{Name: "TABLE_TYPE", Type: "nvarchar", Ordinal: 3},
			{Name: "REMARKS", Type: "nvarchar", Ordinal: 4},
		},
	}

	filter := systemProcStringParam(req.Parameters, "table_name", 0)
	owner := systemProcStringParam(req.Parameters, "table_owner", 1)
	if owner == "" {
		owner = "dbo"
	}
	qualifier := systemProcStringParam(req.Parameters, "table_qualifier", 2)
	if qualifier == "" {
		qualifier = h.currentDB
	}

	result, err := h.runtime.ExecuteSQL(ctx,
		"SELECT name, object_id, type_desc FROM sys.tables", h.systemProcExecCtx())
	if err == nil {
		for _, set := range result.ResultSets {
			for _, row := range set.Rows {
				name := valueString(row[0])
				desc := ""
				if len(row) > 2 {
					desc = valueString(row[2])
				}
				if !matchesTableFilter(name, filter) {
					continue
				}
				tableType := "TABLE"
				if strings.Contains(strings.ToUpper(desc), "VIEW") {
					tableType = "VIEW"
				}
				rs.Rows = append(rs.Rows, []interface{}{
					qualifier, owner, name, tableType, "",
				})
			}
		}
	}

	return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
}

// spColumns implements sp_columns / sp_columns_100.
func (h *ConnectionHandler) spColumns(ctx context.Context, req protocol.Request) protocol.Result {
	rs := protocol.ResultSet{
		Columns: []protocol.ColumnInfo{
			{Name: "TABLE_QUALIFIER", Type: "nvarchar", Ordinal: 0},
			{Name: "TABLE_OWNER", Type: "nvarchar", Ordinal: 1},
			{Name: "TABLE_NAME", Type: "nvarchar", Ordinal: 2},
			{Name: "COLUMN_NAME", Type: "nvarchar", Ordinal: 3},
			{Name: "DATA_TYPE", Type: "int", Ordinal: 4},
			{Name: "TYPE_NAME", Type: "nvarchar", Ordinal: 5},
			{Name: "PRECISION", Type: "int", Ordinal: 6},
			{Name: "LENGTH", Type: "int", Ordinal: 7},
			{Name: "SCALE", Type: "int", Ordinal: 8},
			{Name: "RADIX", Type: "int", Ordinal: 9},
			{Name: "NULLABLE", Type: "int", Ordinal: 10},
			{Name: "REMARKS", Type: "nvarchar", Ordinal: 11},
			{Name: "COLUMN_DEF", Type: "nvarchar", Ordinal: 12},
			{Name: "SQL_DATA_TYPE", Type: "int", Ordinal: 13},
			{Name: "SQL_DATETIME_SUB", Type: "int", Ordinal: 14},
			{Name: "CHAR_OCTET_LENGTH", Type: "int", Ordinal: 15},
			{Name: "ORDINAL_POSITION", Type: "int", Ordinal: 16},
			{Name: "IS_NULLABLE", Type: "nvarchar", Ordinal: 17},
		},
	}

	tableFilter := systemProcStringParam(req.Parameters, "table_name", 0)

	// Map object_id -> table name.
	tables := map[int64]string{}
	if result, err := h.runtime.ExecuteSQL(ctx,
		"SELECT name, object_id FROM sys.tables", h.systemProcExecCtx()); err == nil {
		for _, set := range result.ResultSets {
			for _, row := range set.Rows {
				if len(row) >= 2 {
					tables[valueInt64(row[1])] = valueString(row[0])
				}
			}
		}
	}

	result, err := h.runtime.ExecuteSQL(ctx,
		"SELECT object_id, name, column_id, system_type_id, max_length, is_nullable FROM sys.columns",
		h.systemProcExecCtx())
	if err == nil {
		for _, set := range result.ResultSets {
			for _, row := range set.Rows {
				if len(row) < 6 {
					continue
				}
				objectID := valueInt64(row[0])
				tableName := tables[objectID]
				if tableName == "" {
					continue
				}
				if !matchesTableFilter(tableName, tableFilter) {
					continue
				}

				columnName := valueString(row[1])
				columnID := valueInt64(row[2])
				systemTypeID := int(valueInt64(row[3]))
				maxLength := int(valueInt64(row[4]))
				nullable := valueInt64(row[5])

				jdbcType, typeName, precision, length, charLen := systemTypeInfo(systemTypeID, maxLength)
				isNullable := "NO"
				if nullable != 0 {
					isNullable = "YES"
				}

				rs.Rows = append(rs.Rows, []interface{}{
					h.currentDB, // TABLE_QUALIFIER
					"dbo",       // TABLE_OWNER
					tableName,   // TABLE_NAME
					columnName,  // COLUMN_NAME
					jdbcType,    // DATA_TYPE
					typeName,    // TYPE_NAME
					precision,   // PRECISION
					length,      // LENGTH
					0,           // SCALE
					10,          // RADIX
					nullable,    // NULLABLE
					"",          // REMARKS
					nil,         // COLUMN_DEF
					jdbcType,    // SQL_DATA_TYPE
					0,           // SQL_DATETIME_SUB
					charLen,     // CHAR_OCTET_LENGTH
					columnID,    // ORDINAL_POSITION
					isNullable,  // IS_NULLABLE
				})
			}
		}
	}

	return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
}

// systemProcExecCtx builds an execution context for metadata queries.
func (h *ConnectionHandler) systemProcExecCtx() *runtime.ExecContext {
	return &runtime.ExecContext{
		SessionID:  h.sessionID,
		Database:   h.currentDB,
		Tenant:     h.tenant,
		Timeout:    30 * time.Second,
		InTxn:      h.inTxn,
		TxnContext: h.txnCtx,
	}
}

// emptyProcedureResult returns a result set with the given column names and no
// rows, so JDBC drivers get the shape they expect.
func emptyProcedureResult(columns ...string) protocol.Result {
	rs := protocol.ResultSet{Columns: make([]protocol.ColumnInfo, len(columns))}
	for i, name := range columns {
		rs.Columns[i] = protocol.ColumnInfo{Name: name, Type: "nvarchar", Ordinal: i}
	}
	return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
}

// systemProcStringParam returns a string parameter by name, falling back to the
// positional index.
func systemProcStringParam(params map[string]interface{}, name string, index int) string {
	if params == nil {
		return ""
	}
	for k, v := range params {
		key := strings.TrimPrefix(k, "@")
		if strings.EqualFold(key, name) || strings.EqualFold(key, "p"+fmt.Sprint(index+1)) {
			return valueString(v)
		}
	}
	// Positional parameters are stored as p1, p2, ... by the TDS layer.
	if v, ok := params[fmt.Sprintf("p%d", index+1)]; ok {
		return valueString(v)
	}
	return ""
}

// matchesTableFilter reports whether a table name matches the sp_tables filter.
func matchesTableFilter(name, filter string) bool {
	filter = strings.TrimSpace(filter)
	if filter == "" || filter == "%" {
		return true
	}
	if strings.HasSuffix(filter, "%") {
		return strings.HasPrefix(strings.ToLower(name), strings.ToLower(strings.TrimSuffix(filter, "%")))
	}
	return strings.EqualFold(name, filter)
}

// systemTypeInfo maps a SQL Server system_type_id to JDBC metadata fields:
// (DATA_TYPE, TYPE_NAME, PRECISION, LENGTH, CHAR_OCTET_LENGTH).
func systemTypeInfo(systemTypeID, maxLength int) (int, string, int, int, int) {
	switch systemTypeID {
	case 48: // tinyint
		return -6, "tinyint", 3, 1, 1
	case 52: // smallint
		return 5, "smallint", 5, 2, 2
	case 56: // int
		return 4, "int", 10, 4, 4
	case 127: // bigint
		return -5, "bigint", 19, 8, 8
	case 104: // bit
		return -7, "bit", 1, 1, 1
	case 106, 108: // decimal, numeric
		return 3, "decimal", 18, maxLength, maxLength
	case 62: // float
		return 6, "float", 15, 8, 8
	case 59: // real
		return 7, "real", 7, 4, 4
	case 61: // datetime
		return 93, "datetime", 23, 16, 16
	case 42: // datetime2
		return 93, "datetime2", 27, 16, 16
	case 40: // date
		return 91, "date", 10, 6, 6
	case 41: // time
		return 92, "time", 16, 5, 5
	case 231: // nvarchar
		n := maxLength / 2
		if n <= 0 {
			n = 4000
		}
		return -9, "nvarchar", n, maxLength, maxLength
	case 167: // varchar
		n := maxLength
		if n <= 0 {
			n = 8000
		}
		return 12, "varchar", n, maxLength, maxLength
	case 175: // char
		return 1, "char", maxLength, maxLength, maxLength
	case 239: // nchar
		return -15, "nchar", maxLength / 2, maxLength, maxLength
	case 35: // text
		return -1, "text", 2147483647, 2147483647, 2147483647
	case 99: // ntext
		return -16, "ntext", 1073741823, 1073741823, 1073741823
	case 34: // image
		return -4, "image", 2147483647, 2147483647, 2147483647
	case 165: // varbinary
		return -3, "varbinary", maxLength, maxLength, maxLength
	case 173: // binary
		return -2, "binary", maxLength, maxLength, maxLength
	case 36: // uniqueidentifier
		return 1, "uniqueidentifier", 36, 36, 36
	default:
		return -9, "nvarchar", maxLength, maxLength, maxLength
	}
}

// valueString converts a scanned value to a string.
func valueString(v interface{}) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprintf("%v", x)
	}
}

// valueInt64 converts a scanned value to an int64.
func valueInt64(v interface{}) int64 {
	switch x := v.(type) {
	case nil:
		return 0
	case int64:
		return x
	case int32:
		return int64(x)
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case []byte:
		return parseInt64(string(x))
	case string:
		return parseInt64(x)
	default:
		return 0
	}
}

func parseInt64(s string) int64 {
	var n int64
	fmt.Sscanf(s, "%d", &n)
	return n
}

// spColumnsJdbc implements sp_columns_170, the variant mssql-jdbc uses inside
// its DECLARE @temp TABLE / INSERT ... EXEC wrapper. It returns the column
// names the driver expects from its final SELECT.
func (h *ConnectionHandler) spColumnsJdbc(ctx context.Context, req protocol.Request) protocol.Result {
	base := h.spColumns(ctx, req)
	if len(base.ResultSets) == 0 {
		return base
	}

	type colSpec struct {
		name string
		typ  string
	}
	cols := []colSpec{
		{"TABLE_CAT", "nvarchar"},
		{"TABLE_SCHEM", "nvarchar"},
		{"TABLE_NAME", "nvarchar"},
		{"COLUMN_NAME", "nvarchar"},
		{"DATA_TYPE", "int"},
		{"TYPE_NAME", "nvarchar"},
		{"COLUMN_SIZE", "int"},
		{"BUFFER_LENGTH", "int"},
		{"DECIMAL_DIGITS", "int"},
		{"NUM_PREC_RADIX", "int"},
		{"NULLABLE", "int"},
		{"REMARKS", "nvarchar"},
		{"COLUMN_DEF", "nvarchar"},
		{"SQL_DATA_TYPE", "int"},
		{"SQL_DATETIME_SUB", "int"},
		{"CHAR_OCTET_LENGTH", "int"},
		{"ORDINAL_POSITION", "int"},
		{"IS_NULLABLE", "nvarchar"},
		{"SCOPE_CATALOG", "nvarchar"},
		{"SCOPE_SCHEMA", "nvarchar"},
		{"SCOPE_TABLE", "nvarchar"},
		{"SOURCE_DATA_TYPE", "smallint"},
		{"IS_AUTOINCREMENT", "nvarchar"},
		{"IS_GENERATEDCOLUMN", "nvarchar"},
		{"SS_IS_SPARSE", "smallint"},
		{"SS_IS_COLUMN_SET", "smallint"},
		{"SS_UDT_CATALOG_NAME", "nvarchar"},
		{"SS_UDT_SCHEMA_NAME", "nvarchar"},
		{"SS_UDT_ASSEMBLY_TYPE_NAME", "nvarchar"},
		{"SS_XML_SCHEMACOLLECTION_CATALOG_NAME", "nvarchar"},
		{"SS_XML_SCHEMACOLLECTION_SCHEMA_NAME", "nvarchar"},
		{"SS_XML_SCHEMACOLLECTION_NAME", "nvarchar"},
	}

	rs := protocol.ResultSet{Columns: make([]protocol.ColumnInfo, len(cols))}
	for i, c := range cols {
		rs.Columns[i] = protocol.ColumnInfo{Name: c.name, Type: c.typ, Ordinal: i}
	}

	for _, row := range base.ResultSets[0].Rows {
		if len(row) < 18 {
			continue
		}
		rs.Rows = append(rs.Rows, []interface{}{
			row[0],   // TABLE_CAT
			row[1],   // TABLE_SCHEM
			row[2],   // TABLE_NAME
			row[3],   // COLUMN_NAME
			row[4],   // DATA_TYPE
			row[5],   // TYPE_NAME
			row[6],   // COLUMN_SIZE
			row[7],   // BUFFER_LENGTH
			row[8],   // DECIMAL_DIGITS
			row[9],   // NUM_PREC_RADIX
			row[10],  // NULLABLE
			row[11],  // REMARKS
			row[12],  // COLUMN_DEF
			row[13],  // SQL_DATA_TYPE
			row[14],  // SQL_DATETIME_SUB
			row[15],  // CHAR_OCTET_LENGTH
			row[16],  // ORDINAL_POSITION
			row[17],  // IS_NULLABLE
			nil,      // SCOPE_CATALOG
			nil,      // SCOPE_SCHEMA
			nil,      // SCOPE_TABLE
			nil,      // SOURCE_DATA_TYPE
			"NO",     // IS_AUTOINCREMENT
			"NO",     // IS_GENERATEDCOLUMN
			int64(0), // SS_IS_SPARSE
			int64(0), // SS_IS_COLUMN_SET
			nil,      // SS_UDT_CATALOG_NAME
			nil,      // SS_UDT_SCHEMA_NAME
			nil,      // SS_UDT_ASSEMBLY_TYPE_NAME
			nil,      // SS_XML_SCHEMACOLLECTION_CATALOG_NAME
			nil,      // SS_XML_SCHEMACOLLECTION_SCHEMA_NAME
			nil,      // SS_XML_SCHEMACOLLECTION_NAME
		})
	}

	return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
}

// -----------------------------------------------------------------------------
// Key / index / foreign-key metadata procedures
// -----------------------------------------------------------------------------

// spPkeys implements sp_pkeys (primary key columns).
func (h *ConnectionHandler) spPkeys(ctx context.Context, req protocol.Request) protocol.Result {
	rs := protocol.ResultSet{Columns: []protocol.ColumnInfo{
		{Name: "TABLE_QUALIFIER", Type: "nvarchar", Ordinal: 0},
		{Name: "TABLE_OWNER", Type: "nvarchar", Ordinal: 1},
		{Name: "TABLE_NAME", Type: "nvarchar", Ordinal: 2},
		{Name: "COLUMN_NAME", Type: "nvarchar", Ordinal: 3},
		{Name: "KEY_SEQ", Type: "int", Ordinal: 4},
		{Name: "PK_NAME", Type: "nvarchar", Ordinal: 5},
	}}

	if h.storage == nil {
		return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
	}

	tableFilter := systemProcStringParam(req.Parameters, "table_name", 0)
	owner := systemProcStringParam(req.Parameters, "table_owner", 1)
	if owner == "" {
		owner = "dbo"
	}

	switch h.storage.Dialect() {
	case "mysql":
		results, err := h.storage.Query(ctx, `
			SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, CONSTRAINT_NAME
			FROM information_schema.KEY_COLUMN_USAGE
			WHERE TABLE_SCHEMA = DATABASE() AND CONSTRAINT_NAME = 'PRIMARY'
			ORDER BY TABLE_NAME, ORDINAL_POSITION`)
		if err == nil {
			for _, set := range results {
				for _, row := range set.Rows {
					if len(row) < 5 {
						continue
					}
					tableName := valueString(row[1])
					if !matchesTableFilter(tableName, tableFilter) {
						continue
					}
					rs.Rows = append(rs.Rows, []interface{}{
						valueString(row[0]), owner, tableName,
						valueString(row[2]), valueInt64(row[3]), valueString(row[4]),
					})
				}
			}
		}

	case "sqlite":
		tables, err := h.storage.Query(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
		if err == nil {
			for _, set := range tables {
				for _, row := range set.Rows {
					tableName := valueString(row[0])
					if !matchesTableFilter(tableName, tableFilter) {
						continue
					}
					safe := strings.ReplaceAll(tableName, "'", "''")
					info, err := h.storage.Query(ctx, fmt.Sprintf("PRAGMA table_info('%s')", safe))
					if err != nil {
						continue
					}
					for _, iset := range info {
						for _, irow := range iset.Rows {
							if len(irow) < 6 {
								continue
							}
							pk := valueInt64(irow[5])
							if pk > 0 {
								rs.Rows = append(rs.Rows, []interface{}{
									h.currentDB, owner, tableName, valueString(irow[1]), pk, "PRIMARY",
								})
							}
						}
					}
				}
			}
		}
	}

	return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
}

// spStatistics implements sp_statistics (index information).
func (h *ConnectionHandler) spStatistics(ctx context.Context, req protocol.Request) protocol.Result {
	rs := protocol.ResultSet{Columns: []protocol.ColumnInfo{
		{Name: "TABLE_QUALIFIER", Type: "nvarchar", Ordinal: 0},
		{Name: "TABLE_OWNER", Type: "nvarchar", Ordinal: 1},
		{Name: "TABLE_NAME", Type: "nvarchar", Ordinal: 2},
		{Name: "NON_UNIQUE", Type: "int", Ordinal: 3},
		{Name: "INDEX_QUALIFIER", Type: "nvarchar", Ordinal: 4},
		{Name: "INDEX_NAME", Type: "nvarchar", Ordinal: 5},
		{Name: "TYPE", Type: "int", Ordinal: 6},
		{Name: "ORDINAL_POSITION", Type: "int", Ordinal: 7},
		{Name: "COLUMN_NAME", Type: "nvarchar", Ordinal: 8},
		{Name: "ASC_OR_DESC", Type: "nvarchar", Ordinal: 9},
		{Name: "CARDINALITY", Type: "int", Ordinal: 10},
		{Name: "PAGES", Type: "int", Ordinal: 11},
		{Name: "FILTER_CONDITION", Type: "nvarchar", Ordinal: 12},
	}}

	if h.storage == nil {
		return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
	}

	tableFilter := systemProcStringParam(req.Parameters, "table_name", 0)
	owner := systemProcStringParam(req.Parameters, "table_owner", 1)
	if owner == "" {
		owner = "dbo"
	}

	switch h.storage.Dialect() {
	case "mysql":
		results, err := h.storage.Query(ctx, `
			SELECT TABLE_SCHEMA, TABLE_NAME, NON_UNIQUE, INDEX_NAME, SEQ_IN_INDEX, COLUMN_NAME, COLLATION
			FROM information_schema.STATISTICS
			WHERE TABLE_SCHEMA = DATABASE()
			ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX`)
		if err == nil {
			for _, set := range results {
				for _, row := range set.Rows {
					if len(row) < 7 {
						continue
					}
					tableName := valueString(row[1])
					if !matchesTableFilter(tableName, tableFilter) {
						continue
					}
					ascDesc := "A"
					if strings.EqualFold(valueString(row[6]), "D") {
						ascDesc = "D"
					}
					rs.Rows = append(rs.Rows, []interface{}{
						valueString(row[0]), owner, tableName,
						valueInt64(row[2]), valueString(row[0]), valueString(row[3]),
						int64(1), valueInt64(row[4]), valueString(row[5]),
						ascDesc, int64(0), int64(0), "",
					})
				}
			}
		}

	case "sqlite":
		indexes, err := h.storage.Query(ctx, `SELECT name, tbl_name, sql FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL ORDER BY tbl_name, name`)
		if err == nil {
			for _, set := range indexes {
				for _, row := range set.Rows {
					if len(row) < 3 {
						continue
					}
					indexName := valueString(row[0])
					tableName := valueString(row[1])
					if !matchesTableFilter(tableName, tableFilter) {
						continue
					}
					nonUnique := int64(1)
					if strings.Contains(strings.ToUpper(valueString(row[2])), "UNIQUE") {
						nonUnique = 0
					}
					safe := strings.ReplaceAll(indexName, "'", "''")
					info, err := h.storage.Query(ctx, fmt.Sprintf("PRAGMA index_info('%s')", safe))
					if err != nil {
						continue
					}
					for _, iset := range info {
						for _, irow := range iset.Rows {
							if len(irow) < 3 {
								continue
							}
							rs.Rows = append(rs.Rows, []interface{}{
								h.currentDB, owner, tableName,
								nonUnique, h.currentDB, indexName,
								int64(1), valueInt64(irow[0]) + 1, valueString(irow[2]),
								"A", int64(0), int64(0), "",
							})
						}
					}
				}
			}
		}
	}

	return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
}

// spFkeys implements sp_fkeys (imported foreign keys).
func (h *ConnectionHandler) spFkeys(ctx context.Context, req protocol.Request) protocol.Result {
	rs := protocol.ResultSet{Columns: []protocol.ColumnInfo{
		{Name: "PKTABLE_QUALIFIER", Type: "nvarchar", Ordinal: 0},
		{Name: "PKTABLE_OWNER", Type: "nvarchar", Ordinal: 1},
		{Name: "PKTABLE_NAME", Type: "nvarchar", Ordinal: 2},
		{Name: "PKCOLUMN_NAME", Type: "nvarchar", Ordinal: 3},
		{Name: "FKTABLE_QUALIFIER", Type: "nvarchar", Ordinal: 4},
		{Name: "FKTABLE_OWNER", Type: "nvarchar", Ordinal: 5},
		{Name: "FKTABLE_NAME", Type: "nvarchar", Ordinal: 6},
		{Name: "FKCOLUMN_NAME", Type: "nvarchar", Ordinal: 7},
		{Name: "KEY_SEQ", Type: "int", Ordinal: 8},
		{Name: "UPDATE_RULE", Type: "int", Ordinal: 9},
		{Name: "DELETE_RULE", Type: "int", Ordinal: 10},
		{Name: "FK_NAME", Type: "nvarchar", Ordinal: 11},
		{Name: "PK_NAME", Type: "nvarchar", Ordinal: 12},
		{Name: "DEFERRABILITY", Type: "int", Ordinal: 13},
	}}

	if h.storage == nil {
		return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
	}

	owner := systemProcStringParam(req.Parameters, "pktable_owner", 1)
	if owner == "" {
		owner = "dbo"
	}
	fkOwner := systemProcStringParam(req.Parameters, "fktable_owner", 4)
	if fkOwner == "" {
		fkOwner = owner
	}

	switch h.storage.Dialect() {
	case "mysql":
		results, err := h.storage.Query(ctx, `
			SELECT kcu.CONSTRAINT_NAME, kcu.TABLE_SCHEMA, kcu.TABLE_NAME, kcu.COLUMN_NAME,
			       kcu.REFERENCED_TABLE_SCHEMA, kcu.REFERENCED_TABLE_NAME,
			       kcu.REFERENCED_COLUMN_NAME, kcu.ORDINAL_POSITION,
			       COALESCE(rc.UPDATE_RULE, 'NO ACTION'), COALESCE(rc.DELETE_RULE, 'NO ACTION')
			FROM information_schema.KEY_COLUMN_USAGE kcu
			LEFT JOIN information_schema.REFERENTIAL_CONSTRAINTS rc
			  ON rc.CONSTRAINT_SCHEMA = kcu.CONSTRAINT_SCHEMA
			 AND rc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
			WHERE kcu.TABLE_SCHEMA = DATABASE() AND kcu.REFERENCED_TABLE_NAME IS NOT NULL
			ORDER BY kcu.TABLE_NAME, kcu.CONSTRAINT_NAME, kcu.ORDINAL_POSITION`)
		if err == nil {
			for _, set := range results {
				for _, row := range set.Rows {
					if len(row) < 10 {
						continue
					}
					fkName := valueString(row[0])
					rs.Rows = append(rs.Rows, []interface{}{
						valueString(row[4]), owner, valueString(row[5]), valueString(row[6]),
						valueString(row[1]), fkOwner, valueString(row[2]), valueString(row[3]),
						valueInt64(row[7]), jdbcRuleCode(valueString(row[8])), jdbcRuleCode(valueString(row[9])),
						fkName, "PRIMARY", int64(7),
					})
				}
			}
		}

	case "sqlite":
		tables, err := h.storage.Query(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
		if err == nil {
			for _, set := range tables {
				for _, row := range set.Rows {
					tableName := valueString(row[0])
					safe := strings.ReplaceAll(tableName, "'", "''")
					info, err := h.storage.Query(ctx, fmt.Sprintf("PRAGMA foreign_key_list('%s')", safe))
					if err != nil {
						continue
					}
					for _, iset := range info {
						for _, irow := range iset.Rows {
							if len(irow) < 8 {
								continue
							}
							rs.Rows = append(rs.Rows, []interface{}{
								h.currentDB, owner, valueString(irow[2]), valueString(irow[4]),
								h.currentDB, fkOwner, tableName, valueString(irow[3]),
								valueInt64(irow[1]) + 1, jdbcRuleCode(valueString(irow[5])), jdbcRuleCode(valueString(irow[6])),
								fmt.Sprintf("fk_%s_%d", tableName, valueInt64(irow[0])), "PRIMARY", int64(7),
							})
						}
					}
				}
			}
		}
	}

	return protocol.Result{Type: protocol.ResultRows, ResultSets: []protocol.ResultSet{rs}}
}

// jdbcRuleCode maps a SQL referential action to the JDBC DatabaseMetaData code.
func jdbcRuleCode(action string) int64 {
	switch strings.ToUpper(strings.TrimSpace(action)) {
	case "CASCADE":
		return 0
	case "RESTRICT":
		return 1
	case "SET NULL":
		return 2
	case "NO ACTION":
		return 3
	case "SET DEFAULT":
		return 4
	default:
		return 3
	}
}
