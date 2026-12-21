// Package storage provides storage backend implementations for aul.
// This file implements SQL Server-compatible system catalog views backed by
// MySQL's information_schema.

package storage

import (
	"context"
	"fmt"
	"strings"

	"github.com/ha1tch/aul/pkg/procedure"
	"github.com/ha1tch/aul/pkg/runtime"
)

// MySQLSystemCatalog provides SQL Server-compatible system views on top of
// MySQL. Queries against sys.* are answered from information_schema and the
// procedure registry so that SQL Server clients keep working.
//
// Static catalog views (sys.procedures, sys.schemas, sys.databases, sys.types,
// sys.sql_modules) are delegated to SystemCatalog, which does not depend on the
// SQLite storage layout.
type MySQLSystemCatalog struct {
	base *SystemCatalog
}

// NewMySQLSystemCatalog creates a new MySQL system catalog.
func NewMySQLSystemCatalog(registry *procedure.Registry) *MySQLSystemCatalog {
	return &MySQLSystemCatalog{base: NewSystemCatalog(registry)}
}

// IsSystemQuery checks if a query targets system catalog views.
// information_schema queries are passed straight through to MySQL, which
// provides those views natively.
func (c *MySQLSystemCatalog) IsSystemQuery(sql string) bool {
	normalized := strings.ToLower(strings.TrimSpace(sql))
	if strings.Contains(normalized, "information_schema.") {
		return false
	}
	return c.base.IsSystemQuery(sql)
}

// ExecuteSystemQuery handles queries against system catalog views.
func (c *MySQLSystemCatalog) ExecuteSystemQuery(
	ctx context.Context,
	db interface {
		Query(context.Context, string, ...interface{}) ([]runtime.ResultSet, error)
	},
	sql string,
) ([]runtime.ResultSet, error) {
	normalized := strings.ToLower(strings.TrimSpace(sql))

	// Order matters: all_objects/all_columns must be checked before the
	// non-"all_" variants because the names overlap.
	switch {
	case strings.Contains(normalized, "sys.all_objects"):
		return c.queryAllObjects(ctx, db)
	case strings.Contains(normalized, "sys.all_columns"):
		return c.queryAllColumns(ctx, db)
	case strings.Contains(normalized, "sys.tables"):
		return c.queryTables(ctx, db)
	case strings.Contains(normalized, "sys.procedures"):
		return c.base.queryProcedures(ctx, db, sql)
	case strings.Contains(normalized, "sys.schemas"):
		return c.base.querySchemas(ctx, db, sql)
	case strings.Contains(normalized, "sys.objects"):
		return c.queryObjects(ctx, db)
	case strings.Contains(normalized, "sys.columns"):
		return c.queryColumns(ctx, db)
	case strings.Contains(normalized, "sys.types"):
		return c.base.queryTypes(ctx, db, sql)
	case strings.Contains(normalized, "sys.databases"):
		return c.base.queryDatabases(ctx, db, sql)
	case strings.Contains(normalized, "sys.sql_modules"):
		return c.base.querySqlModules(ctx, db, sql)
	case strings.Contains(normalized, "sys.views"):
		return c.base.queryViews(ctx, db, sql)
	case strings.Contains(normalized, "sys.index_columns"),
		strings.Contains(normalized, "sys.indexes"),
		strings.Contains(normalized, "sys.key_constraints"),
		strings.Contains(normalized, "sys.foreign_keys"),
		strings.Contains(normalized, "sys.foreign_key_columns"),
		strings.Contains(normalized, "sys.check_constraints"),
		strings.Contains(normalized, "sys.default_constraints"),
		strings.Contains(normalized, "sys.computed_columns"),
		strings.Contains(normalized, "sys.identity_columns"),
		strings.Contains(normalized, "sys.extended_properties"),
		strings.Contains(normalized, "sys.parameters"),
		strings.Contains(normalized, "sys.triggers"),
		strings.Contains(normalized, "sys.trigger_events"),
		strings.Contains(normalized, "sys.partitions"),
		strings.Contains(normalized, "sys.allocation_units"),
		strings.Contains(normalized, "sys.master_files"),
		strings.Contains(normalized, "sys.server_principals"),
		strings.Contains(normalized, "sys.dm_exec_sessions"),
		strings.Contains(normalized, "sys.dm_exec_connections"),
		strings.Contains(normalized, "sys.table_types"):
		// Not modelled yet: return an empty, correctly named result instead of
		// letting the query reach MySQL, where sys.* does not exist.
		return emptySystemResult(sql), nil
	default:
		return emptySystemResult(sql), nil
	}
}

// emptySystemResult returns a result set with the requested column names and no
// rows. The column names are extracted from a simple SELECT list when possible.
func emptySystemResult(sql string) []runtime.ResultSet {
	return []runtime.ResultSet{{Columns: selectColumns(sql)}}
}

// selectColumns extracts the column names of a simple SELECT list.
func selectColumns(sql string) []runtime.ColumnInfo {
	upper := strings.ToUpper(strings.TrimSpace(sql))
	idx := strings.Index(upper, "SELECT")
	if idx < 0 {
		return nil
	}
	rest := sql[idx+len("SELECT"):]
	if from := strings.Index(strings.ToUpper(rest), " FROM "); from >= 0 {
		rest = rest[:from]
	}
	if strings.HasPrefix(strings.TrimSpace(strings.ToUpper(rest)), "*") {
		return nil
	}

	var cols []runtime.ColumnInfo
	for i, part := range strings.Split(rest, ",") {
		name := strings.TrimSpace(part)
		// Strip alias: "t.name AS name" / "t.name name"
		if as := strings.LastIndex(strings.ToUpper(name), " AS "); as >= 0 {
			name = strings.TrimSpace(name[as+4:])
		} else if fields := strings.Fields(name); len(fields) > 1 {
			name = fields[len(fields)-1]
		}
		if dot := strings.LastIndex(name, "."); dot >= 0 {
			name = name[dot+1:]
		}
		name = strings.Trim(name, "[]`\"")
		if name == "" {
			continue
		}
		cols = append(cols, runtime.ColumnInfo{Name: name, Type: "NVARCHAR", Ordinal: i})
	}
	return cols
}

// queryTables returns sys.tables data.
func (c *MySQLSystemCatalog) queryTables(ctx context.Context, db interface {
	Query(context.Context, string, ...interface{}) ([]runtime.ResultSet, error)
}) ([]runtime.ResultSet, error) {
	rs := runtime.ResultSet{
		Columns: []runtime.ColumnInfo{
			{Name: "name", Type: "NVARCHAR", Ordinal: 0},
			{Name: "object_id", Type: "INT", Ordinal: 1},
			{Name: "schema_id", Type: "INT", Ordinal: 2},
			{Name: "type", Type: "NVARCHAR", Ordinal: 3},
			{Name: "type_desc", Type: "NVARCHAR", Ordinal: 4},
			{Name: "create_date", Type: "NVARCHAR", Ordinal: 5},
			{Name: "modify_date", Type: "NVARCHAR", Ordinal: 6},
			{Name: "is_ms_shipped", Type: "INT", Ordinal: 7},
		},
	}

	results, err := db.Query(ctx, `
		SELECT TABLE_NAME, CREATE_TIME, UPDATE_TIME
		FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE'
		ORDER BY TABLE_NAME`)
	if err != nil {
		return nil, err
	}

	if len(results) > 0 {
		for _, row := range results[0].Rows {
			tableName := asString(row[0])
			if tableName == "" {
				continue
			}
			createDate := "2025-01-01"
			modifyDate := "2025-01-01"
			if len(row) > 1 && row[1] != nil {
				createDate = asString(row[1])
			}
			if len(row) > 2 && row[2] != nil {
				modifyDate = asString(row[2])
			}
			rs.Rows = append(rs.Rows, []interface{}{
				tableName,
				objectIDForName(tableName),
				int64(1), // schema_id (dbo)
				"U ",
				"USER_TABLE",
				createDate,
				modifyDate,
				int64(0),
			})
		}
	}

	return []runtime.ResultSet{rs}, nil
}

// queryColumns returns sys.columns data.
func (c *MySQLSystemCatalog) queryColumns(ctx context.Context, db interface {
	Query(context.Context, string, ...interface{}) ([]runtime.ResultSet, error)
}) ([]runtime.ResultSet, error) {
	rs := runtime.ResultSet{
		Columns: []runtime.ColumnInfo{
			{Name: "object_id", Type: "INT", Ordinal: 0},
			{Name: "name", Type: "NVARCHAR", Ordinal: 1},
			{Name: "column_id", Type: "INT", Ordinal: 2},
			{Name: "system_type_id", Type: "INT", Ordinal: 3},
			{Name: "max_length", Type: "SMALLINT", Ordinal: 4},
			{Name: "is_nullable", Type: "INT", Ordinal: 5},
		},
	}

	results, err := db.Query(ctx, `
		SELECT TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, DATA_TYPE,
		       CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE
		FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE()
		ORDER BY TABLE_NAME, ORDINAL_POSITION`)
	if err != nil {
		return nil, err
	}

	if len(results) > 0 {
		for _, row := range results[0].Rows {
			tableName := asString(row[0])
			colName := asString(row[1])
			dataType := asString(row[3])
			nullable := int64(0)
			if strings.EqualFold(asString(row[5]), "YES") {
				nullable = 1
			}
			rs.Rows = append(rs.Rows, []interface{}{
				objectIDForName(tableName),
				colName,
				asInt64(row[2]),
				int64(mapMySQLTypeToSystemTypeID(dataType)),
				int64(mapMySQLTypeToMaxLength(dataType, row[4])),
				nullable,
			})
		}
	}

	return []runtime.ResultSet{rs}, nil
}

// queryAllColumns returns sys.all_columns data (a superset of sys.columns).
func (c *MySQLSystemCatalog) queryAllColumns(ctx context.Context, db interface {
	Query(context.Context, string, ...interface{}) ([]runtime.ResultSet, error)
}) ([]runtime.ResultSet, error) {
	rs := runtime.ResultSet{
		Columns: []runtime.ColumnInfo{
			{Name: "object_id", Type: "INT", Ordinal: 0},
			{Name: "name", Type: "NVARCHAR", Ordinal: 1},
			{Name: "column_id", Type: "INT", Ordinal: 2},
			{Name: "system_type_id", Type: "TINYINT", Ordinal: 3},
			{Name: "user_type_id", Type: "INT", Ordinal: 4},
			{Name: "max_length", Type: "SMALLINT", Ordinal: 5},
			{Name: "precision", Type: "TINYINT", Ordinal: 6},
			{Name: "scale", Type: "TINYINT", Ordinal: 7},
			{Name: "collation_name", Type: "NVARCHAR", Ordinal: 8},
			{Name: "is_nullable", Type: "BIT", Ordinal: 9},
		},
	}

	results, err := db.Query(ctx, `
		SELECT TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, DATA_TYPE,
		       CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE,
		       COLLATION_NAME, IS_NULLABLE
		FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE()
		ORDER BY TABLE_NAME, ORDINAL_POSITION`)
	if err != nil {
		return nil, err
	}

	if len(results) > 0 {
		for _, row := range results[0].Rows {
			tableName := asString(row[0])
			dataType := asString(row[3])
			typeID := mapMySQLTypeToSystemTypeID(dataType)
			nullable := int64(0)
			if strings.EqualFold(asString(row[8]), "YES") {
				nullable = 1
			}
			rs.Rows = append(rs.Rows, []interface{}{
				objectIDForName(tableName),
				asString(row[1]),
				asInt64(row[2]),
				int64(typeID),
				int64(typeID),
				int64(mapMySQLTypeToMaxLength(dataType, row[4])),
				asInt64(row[5]),
				asInt64(row[6]),
				asString(row[7]),
				nullable,
			})
		}
	}

	return []runtime.ResultSet{rs}, nil
}

// queryObjects returns sys.objects data (tables + procedures).
func (c *MySQLSystemCatalog) queryObjects(ctx context.Context, db interface {
	Query(context.Context, string, ...interface{}) ([]runtime.ResultSet, error)
}) ([]runtime.ResultSet, error) {
	tables, err := c.queryTables(ctx, db)
	if err != nil {
		return nil, err
	}
	procs, err := c.base.queryProcedures(ctx, db, "")
	if err != nil {
		return nil, err
	}

	rs := runtime.ResultSet{
		Columns: []runtime.ColumnInfo{
			{Name: "name", Type: "NVARCHAR", Ordinal: 0},
			{Name: "object_id", Type: "INT", Ordinal: 1},
			{Name: "schema_id", Type: "INT", Ordinal: 2},
			{Name: "type", Type: "CHAR", Ordinal: 3},
			{Name: "type_desc", Type: "NVARCHAR", Ordinal: 4},
			{Name: "create_date", Type: "DATETIME", Ordinal: 5},
			{Name: "modify_date", Type: "DATETIME", Ordinal: 6},
			{Name: "is_ms_shipped", Type: "BIT", Ordinal: 7},
		},
	}
	if len(tables) > 0 {
		for _, row := range tables[0].Rows {
			rs.Rows = append(rs.Rows, []interface{}{
				row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7],
			})
		}
	}
	if len(procs) > 0 {
		for _, row := range procs[0].Rows {
			rs.Rows = append(rs.Rows, []interface{}{
				row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7],
			})
		}
	}

	return []runtime.ResultSet{rs}, nil
}

// queryAllObjects returns sys.all_objects data (tables + procedures).
func (c *MySQLSystemCatalog) queryAllObjects(ctx context.Context, db interface {
	Query(context.Context, string, ...interface{}) ([]runtime.ResultSet, error)
}) ([]runtime.ResultSet, error) {
	objects, err := c.queryObjects(ctx, db)
	if err != nil {
		return nil, err
	}

	rs := runtime.ResultSet{
		Columns: []runtime.ColumnInfo{
			{Name: "name", Type: "NVARCHAR", Ordinal: 0},
			{Name: "object_id", Type: "INT", Ordinal: 1},
			{Name: "principal_id", Type: "INT", Ordinal: 2},
			{Name: "schema_id", Type: "INT", Ordinal: 3},
			{Name: "parent_object_id", Type: "INT", Ordinal: 4},
			{Name: "type", Type: "CHAR", Ordinal: 5},
			{Name: "type_desc", Type: "NVARCHAR", Ordinal: 6},
			{Name: "create_date", Type: "DATETIME", Ordinal: 7},
			{Name: "modify_date", Type: "DATETIME", Ordinal: 8},
			{Name: "is_ms_shipped", Type: "BIT", Ordinal: 9},
			{Name: "is_published", Type: "BIT", Ordinal: 10},
			{Name: "is_schema_published", Type: "BIT", Ordinal: 11},
		},
	}
	if len(objects) > 0 {
		for _, row := range objects[0].Rows {
			rs.Rows = append(rs.Rows, []interface{}{
				row[0],   // name
				row[1],   // object_id
				int64(1), // principal_id
				row[2],   // schema_id
				int64(0), // parent_object_id
				row[3],   // type
				row[4],   // type_desc
				row[5],   // create_date
				row[6],   // modify_date
				row[7],   // is_ms_shipped
				int64(0), // is_published
				int64(0), // is_schema_published
			})
		}
	}

	return []runtime.ResultSet{rs}, nil
}

// mapMySQLTypeToSystemTypeID maps a MySQL data_type to a SQL Server system_type_id.
func mapMySQLTypeToSystemTypeID(dataType string) int {
	switch strings.ToLower(dataType) {
	case "tinyint":
		return 48
	case "smallint":
		return 52
	case "mediumint", "int", "integer":
		return 56
	case "bigint":
		return 127
	case "bit":
		return 104
	case "decimal", "numeric":
		return 106
	case "float":
		return 62
	case "double", "real":
		return 59
	case "date":
		return 40
	case "datetime", "timestamp":
		return 61
	case "time":
		return 41
	case "year":
		return 56
	case "char":
		return 175
	case "varchar":
		return 167
	case "tinytext", "text", "mediumtext", "longtext", "json", "enum", "set":
		return 231
	case "binary":
		return 173
	case "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return 165
	default:
		return 231
	}
}

// mapMySQLTypeToMaxLength maps a MySQL data_type to a SQL Server max_length.
func mapMySQLTypeToMaxLength(dataType string, charLength interface{}) int {
	switch strings.ToLower(dataType) {
	case "tinyint", "bit":
		return 1
	case "smallint":
		return 2
	case "mediumint", "int", "integer", "float", "year":
		return 4
	case "bigint", "double", "real", "datetime", "timestamp", "time":
		return 8
	case "date":
		return 3
	case "char", "varchar", "binary", "varbinary":
		if n := asInt64(charLength); n > 0 {
			return int(n) * 2 // UTF-8 byte length, SQL Server nvarchar style
		}
		return -1
	default:
		return -1
	}
}

// asString converts a scanned MySQL value to a string.
func asString(v interface{}) string {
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

// asInt64 converts a scanned MySQL value to an int64.
func asInt64(v interface{}) int64 {
	switch x := v.(type) {
	case nil:
		return 0
	case int64:
		return x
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
