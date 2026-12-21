package runtime

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	aulerrors "github.com/ha1tch/aul/pkg/errors"
	"github.com/ha1tch/aul/pkg/log"
	"github.com/ha1tch/aul/pkg/procedure"
	"github.com/ha1tch/aul/pkg/tsqlruntime"
)

// interpreter wraps tsqlruntime.Interpreter for procedure execution.
type interpreter struct {
	config   Config
	logger   *log.Logger
	db       *sql.DB
	registry *procedure.Registry // For nested EXEC resolution
}

// newInterpreter creates a new interpreter instance.
func newInterpreter(cfg Config, logger *log.Logger, registry *procedure.Registry) *interpreter {
	return &interpreter{
		config:   cfg,
		logger:   logger,
		registry: registry,
	}
}

// SetDB sets the database connection for the interpreter.
func (i *interpreter) SetDB(db *sql.DB) {
	i.db = db
}

// mapDialect converts aul dialect string to tsqlruntime.Dialect
func mapDialect(dialect string) tsqlruntime.Dialect {
	switch dialect {
	case "postgres":
		return tsqlruntime.DialectPostgres
	case "mysql":
		return tsqlruntime.DialectMySQL
	case "sqlite":
		return tsqlruntime.DialectSQLite
	case "sqlserver", "tsql":
		return tsqlruntime.DialectSQLServer
	default:
		return tsqlruntime.DialectGeneric
	}
}

// Execute runs a stored procedure using the tsqlruntime interpreter.
func (i *interpreter) Execute(ctx context.Context, proc *procedure.Procedure, execCtx *ExecContext, storage StorageBackend) (*ExecResult, error) {
	// Validate procedure
	if proc == nil {
		return nil, aulerrors.New(aulerrors.ErrCodeProcInvalidParam, "nil procedure").
			WithOp("interpreter.Execute").
			Err()
	}
	if proc.Source == "" {
		return nil, aulerrors.Newf(aulerrors.ErrCodeProcInvalidParam,
			"procedure has no source: %s", proc.Name).
			WithOp("interpreter.Execute").
			WithField("procedure", proc.Name).
			Err()
	}

	// Check nesting level
	if execCtx.NestingLevel > i.config.MaxNestingLevel {
		return nil, aulerrors.Newf(aulerrors.ErrCodeExecNestingLimit,
			"maximum nesting level exceeded (%d)", i.config.MaxNestingLevel).
			WithOp("interpreter.Execute").
			WithField("procedure", proc.Name).
			WithField("nesting_level", execCtx.NestingLevel).
			WithField("max_nesting", i.config.MaxNestingLevel).
			Err()
	}

	i.logger.Execution().Debug("executing procedure (interpreted)",
		"procedure", proc.QualifiedName(),
		"session_id", execCtx.SessionID,
		"tenant", execCtx.Tenant,
		"nesting_level", execCtx.NestingLevel,
	)

	// Get database connection from storage backend
	// For tenant-aware storage, use the tenant's database
	var db *sql.DB
	if tenantStorage, ok := storage.(TenantAwareStorageBackend); ok && execCtx.Tenant != "" {
		var err error
		db, err = tenantStorage.GetDBForTenant(execCtx.Tenant, execCtx.Database)
		if err != nil {
			i.logger.Execution().Warn("failed to get tenant database, falling back to default",
				"tenant", execCtx.Tenant,
				"database", execCtx.Database,
				"error", err.Error(),
			)
			db = storage.GetDB()
		}
	} else {
		db = storage.GetDB()
	}

	if db == nil {
		// Fall back to in-memory execution (no actual DB queries)
		i.logger.Execution().Debug("no database connection, using in-memory execution",
			"procedure", proc.QualifiedName(),
		)
	}

	// Create tsqlruntime interpreter
	// Use the storage backend's dialect for proper SQL translation
	dialect := mapDialect(storage.Dialect())
	if dialect == tsqlruntime.DialectGeneric {
		// Fall back to configured dialect if storage doesn't specify
		dialect = mapDialect(i.config.DefaultDialect)
	}
	interp := tsqlruntime.NewInterpreter(db, dialect)
	if execCtx.TempTables != nil {
		interp.SetTempTables(execCtx.TempTables)
	}
	interp.Debug = i.logger != nil && i.config.DefaultDialect == "debug"

	// Set up nested EXEC support with tenant context
	if i.registry != nil {
		interp.SetResolver(newTenantAwareResolver(i.registry, execCtx.Tenant))
	}
	interp.SetDatabase(execCtx.Database)
	interp.SetNestingLevel(execCtx.NestingLevel)

	// Set parameters as variables
	params := make(map[string]interface{})
	for name, value := range execCtx.Parameters {
		// Ensure parameter names have @ prefix for T-SQL
		paramName := name
		if len(paramName) > 0 && paramName[0] != '@' {
			paramName = "@" + paramName
		}
		params[paramName] = value
	}

	// Handle transaction context
	if execCtx.InTxn && execCtx.TxnContext != nil {
		// If we have a transaction, we'd need to pass it to the interpreter
		// For now, the interpreter will manage its own transactions
		i.logger.Execution().Debug("executing within transaction context",
			"txn_id", execCtx.TxnContext.ID,
		)
	}

	// Execute the procedure source
	result, err := interp.Execute(ctx, proc.Source, params)
	if err != nil {
		return nil, aulerrors.Wrap(err, aulerrors.ErrCodeExecFailed,
			"procedure execution failed").
			WithOp("interpreter.Execute").
			WithField("procedure", proc.QualifiedName()).
			Err()
	}

	// Convert tsqlruntime.ExecutionResult to runtime.ExecResult
	execResult := &ExecResult{
		RowsAffected: result.RowsAffected,
		OutputParams: make(map[string]interface{}),
	}

	// Convert return value
	if result.ReturnValue != nil {
		execResult.ReturnValue = *result.ReturnValue
	}

	// Convert result sets
	for _, rs := range result.ResultSets {
		resultSet := ResultSet{
			Columns: make([]ColumnInfo, len(rs.Columns)),
			Rows:    make([][]interface{}, len(rs.Rows)),
		}

		// Set column info
		for j, col := range rs.Columns {
			resultSet.Columns[j] = ColumnInfo{
				Name:    col,
				Type:    "varchar", // tsqlruntime doesn't expose type info in ResultSet
				Ordinal: j,
			}
		}

		// Convert rows (tsqlruntime.Value to interface{})
		for j, row := range rs.Rows {
			resultSet.Rows[j] = make([]interface{}, len(row))
			for k, val := range row {
				resultSet.Rows[j][k] = tsqlruntime.FromValue(val)
			}
		}

		execResult.ResultSets = append(execResult.ResultSets, resultSet)
	}

	// Extract output parameters from interpreter
	// Output params would be variables that were declared as OUTPUT
	// For now, we get them from the procedure's parameter definitions
	for _, param := range proc.Parameters {
		if param.Direction == procedure.ParamOut || param.Direction == procedure.ParamInOut {
			if val, ok := interp.GetVariable("@" + param.Name); ok {
				execResult.OutputParams[param.Name] = val
			}
		}
	}

	i.logger.Execution().Debug("procedure execution completed",
		"procedure", proc.QualifiedName(),
		"rows_affected", execResult.RowsAffected,
		"result_sets", len(execResult.ResultSets),
	)

	return execResult, nil
}

// ExecuteSQL runs ad-hoc SQL using the tsqlruntime interpreter.
func (i *interpreter) ExecuteSQL(ctx context.Context, sqlStr string, execCtx *ExecContext, storage StorageBackend) (*ExecResult, error) {
	if sqlStr == "" {
		return nil, aulerrors.New(aulerrors.ErrCodeExecSQLError, "empty SQL").
			WithOp("interpreter.ExecuteSQL").
			Err()
	}

	i.logger.Execution().Debug("executing ad-hoc SQL",
		"session_id", execCtx.SessionID,
		"tenant", execCtx.Tenant,
		"sql_length", len(sqlStr),
	)

	// Intercept common client handshake/session queries that tools like
	// the VS Code mssql extension send on connect. These use T-SQL syntax
	// (TOP, WITH (NOLOCK), OBJECT_ID, etc.) that our parser doesn't handle,
	// so we return sensible canned responses.
	normalizedSQL := strings.ToLower(strings.TrimSpace(sqlStr))

	if result := i.handleClientHandshake(normalizedSQL); result != nil {
		return result, nil
	}

	// UNION queries are executed by the storage backend directly: the T-SQL
	// parser only handles the first arm of a set operation.
	if isUnionQuery(normalizedSQL) {
		unionDialect := mapDialect(storage.Dialect())
		if unionDialect == tsqlruntime.DialectGeneric {
			unionDialect = mapDialect(i.config.DefaultDialect)
		}
		if fallback, ok := i.executeRawSQL(ctx, sqlStr, unionDialect, storage.GetDB()); ok {
			return fallback, nil
		}
	}

	// Check for system catalog queries - these are handled by the storage layer
	// which intercepts sys.* queries and returns SQL Server-compatible metadata
	if strings.Contains(normalizedSQL, "sys.") ||
		strings.Contains(normalizedSQL, "information_schema.") {
		// Route through storage layer which handles system catalog
		results, err := storage.Query(ctx, sqlStr)
		if err != nil {
			return nil, aulerrors.Wrap(err, aulerrors.ErrCodeExecSQLError,
				"SQL execution failed").
				WithOp("interpreter.ExecuteSQL").
				Err()
		}

		execResult := &ExecResult{}
		for _, rs := range results {
			execResult.ResultSets = append(execResult.ResultSets, rs)
		}
		return execResult, nil
	}

	// Get database connection from storage backend
	// For tenant-aware storage, use the tenant's database
	var db *sql.DB
	if tenantStorage, ok := storage.(TenantAwareStorageBackend); ok && execCtx.Tenant != "" {
		var err error
		db, err = tenantStorage.GetDBForTenant(execCtx.Tenant, execCtx.Database)
		if err != nil {
			i.logger.Execution().Warn("failed to get tenant database for SQL, falling back to default",
				"tenant", execCtx.Tenant,
				"database", execCtx.Database,
				"error", err.Error(),
			)
			db = storage.GetDB()
		}
	} else {
		db = storage.GetDB()
	}

	// Determine dialect from storage backend (auto-detect) or use configured default
	dialect := mapDialect(storage.Dialect())
	if dialect == tsqlruntime.DialectGeneric {
		// Fall back to configured dialect if storage doesn't specify
		dialect = mapDialect(i.config.DefaultDialect)
	}
	interp := tsqlruntime.NewInterpreter(db, dialect)
	if execCtx.TempTables != nil {
		interp.SetTempTables(execCtx.TempTables)
	}

	// Configure rewritten query logging
	if i.config.LogQueriesRewritten && i.logger != nil {
		interp.LogRewritten = true
		interp.LogFunc = func(format string, args ...interface{}) {
			i.logger.Execution().Info(fmt.Sprintf(format, args...),
				"session_id", execCtx.SessionID,
			)
		}
	}

	// Set database context for procedure resolution
	if execCtx.Database != "" {
		interp.SetDatabase(execCtx.Database)
	}

	// Set resolver for nested EXEC support
	if i.registry != nil {
		if execCtx.Tenant != "" {
			interp.SetResolver(newTenantAwareResolver(i.registry, execCtx.Tenant))
		} else {
			interp.SetResolver(newRegistryResolver(i.registry))
		}
	}

	// Set parameters
	params := make(map[string]interface{})
	for name, value := range execCtx.Parameters {
		paramName := name
		if len(paramName) > 0 && paramName[0] != '@' {
			paramName = "@" + paramName
		}
		params[paramName] = value
	}

	// Execute
	result, err := interp.Execute(ctx, sqlStr, params)
	if err != nil {
		// The T-SQL parser does not cover every construct clients send; some
		// metadata queries use UNION in ways it cannot parse. For plain
		// SELECT/WITH statements, fall back to executing the normalised SQL
		// directly against the storage backend.
		if fallback, ok := i.executeRawSQL(ctx, sqlStr, dialect, db); ok {
			return fallback, nil
		}
		return nil, aulerrors.Wrap(err, aulerrors.ErrCodeExecSQLError,
			"SQL execution failed").
			WithOp("interpreter.ExecuteSQL").
			Err()
	}

	// Convert result
	execResult := &ExecResult{
		RowsAffected: result.RowsAffected,
	}

	// Convert result sets
	for _, rs := range result.ResultSets {
		resultSet := ResultSet{
			Columns: make([]ColumnInfo, len(rs.Columns)),
			Rows:    make([][]interface{}, len(rs.Rows)),
		}

		for j, col := range rs.Columns {
			resultSet.Columns[j] = ColumnInfo{
				Name:    col,
				Type:    "varchar",
				Ordinal: j,
			}
		}

		for j, row := range rs.Rows {
			resultSet.Rows[j] = make([]interface{}, len(row))
			for k, val := range row {
				resultSet.Rows[j][k] = tsqlruntime.FromValue(val)
			}
		}

		execResult.ResultSets = append(execResult.ResultSets, resultSet)
	}

	return execResult, nil
}

// Reset clears the interpreter state for reuse.
func (i *interpreter) Reset() {
	// The interpreter is recreated for each execution, so nothing to reset
}

// registryResolver adapts procedure.Registry to tsqlruntime.ProcedureResolver.
type registryResolver struct {
	registry *procedure.Registry
}

// Resolve implements tsqlruntime.ProcedureResolver.
func (r *registryResolver) Resolve(ctx context.Context, name string, database string) (source string, params []tsqlruntime.ProcedureParam, err error) {
	// Try to lookup the procedure
	proc, err := r.registry.LookupInDatabase(name, database)
	if err != nil {
		return "", nil, err
	}

	// Convert procedure parameters
	params = make([]tsqlruntime.ProcedureParam, len(proc.Parameters))
	for i, p := range proc.Parameters {
		params[i] = tsqlruntime.ProcedureParam{
			Name:       p.Name,
			SQLType:    p.SQLType,
			IsOutput:   p.Direction == procedure.ParamOut || p.Direction == procedure.ParamInOut,
			HasDefault: p.HasDefault,
			Default:    p.Default,
		}
	}

	return proc.Source, params, nil
}

// newRegistryResolver creates a resolver that uses the procedure registry.
func newRegistryResolver(registry *procedure.Registry) tsqlruntime.ProcedureResolver {
	if registry == nil {
		return nil
	}
	return &registryResolver{registry: registry}
}

// tenantAwareResolver adapts procedure.Registry to tsqlruntime.ProcedureResolver with tenant support.
type tenantAwareResolver struct {
	registry *procedure.Registry
	tenant   string
}

// Resolve implements tsqlruntime.ProcedureResolver with tenant-aware lookup.
func (r *tenantAwareResolver) Resolve(ctx context.Context, name string, database string) (source string, params []tsqlruntime.ProcedureParam, err error) {
	// Use LookupForTenant to respect tenant overrides
	proc, err := r.registry.LookupForTenant(name, database, r.tenant)
	if err != nil {
		return "", nil, err
	}

	// Convert procedure parameters
	params = make([]tsqlruntime.ProcedureParam, len(proc.Parameters))
	for i, p := range proc.Parameters {
		params[i] = tsqlruntime.ProcedureParam{
			Name:       p.Name,
			SQLType:    p.SQLType,
			IsOutput:   p.Direction == procedure.ParamOut || p.Direction == procedure.ParamInOut,
			HasDefault: p.HasDefault,
			Default:    p.Default,
		}
	}

	return proc.Source, params, nil
}

// newTenantAwareResolver creates a resolver that uses the procedure registry with tenant context.
func newTenantAwareResolver(registry *procedure.Registry, tenant string) tsqlruntime.ProcedureResolver {
	if registry == nil {
		return nil
	}
	return &tenantAwareResolver{registry: registry, tenant: tenant}
}

// handleClientHandshake intercepts common client handshake and session queries
// that tools (VS Code mssql extension, SSMS, Azure Data Studio, etc.) send on
// connect. These queries use T-SQL syntax that our parser doesn't fully support
// (TOP, WITH (NOLOCK), OBJECT_ID(), etc.), so we return canned responses.
//
// Returns nil if the query is not a known handshake pattern.
func (i *interpreter) handleClientHandshake(normalizedSQL string) *ExecResult {
	// The VS Code mssql extension sends one SELECT with several SERVERPROPERTY
	// calls plus an SXI_PRESENT probe. Only that exact shape gets the canned
	// seven-column response; simpler SERVERPROPERTY queries are evaluated
	// normally so their column list matches what the client asked for.
	if strings.Contains(normalizedSQL, "serverproperty") {
		if strings.Contains(normalizedSQL, "engineedition") &&
			strings.Contains(normalizedSQL, "sxi_present") {
			return i.buildServerPropertyResult()
		}
		if prop := serverPropertyInQuery(normalizedSQL); prop != "" {
			return buildSingleServerPropertyResult(prop)
		}
		return nil
	}

	// @@SPID query
	if strings.Contains(normalizedSQL, "@@spid") {
		return &ExecResult{
			ResultSets: []ResultSet{{
				Columns: []ColumnInfo{{Name: "spid", Type: "int", Ordinal: 0}},
				Rows:    [][]interface{}{{1}},
			}},
		}
	}

	// Transaction capability probe (DBX, JDBC clients).
	if strings.Contains(normalizedSQL, "@@trancount") {
		columns := []ColumnInfo{{Name: "trancount", Type: "int", Ordinal: 0}}
		row := []interface{}{0}
		if strings.Contains(normalizedSQL, "xact_state") {
			columns = []ColumnInfo{
				{Name: "dbx_transaction_count", Type: "int", Ordinal: 0},
				{Name: "dbx_transaction_state", Type: "int", Ordinal: 1},
			}
			row = []interface{}{0, 0} // no transaction: 0 = XACT_STATE()
		}
		return &ExecResult{ResultSets: []ResultSet{{Columns: columns, Rows: [][]interface{}{row}}}}
	}

	// Default-schema probe sent by DBX/JDBC clients:
	//   SELECT TOP 1 u.name AS default_schema, 1 AS engine_edition
	//   FROM sysusers u WHERE u.name = USER_NAME()
	// sysusers is a SQL Server system view; return the current user instead of
	// letting the query reach the storage backend, where the table does not exist.
	if strings.Contains(normalizedSQL, "from sysusers") {
		return &ExecResult{
			ResultSets: []ResultSet{{
				Columns: []ColumnInfo{
					{Name: "default_schema", Type: "nvarchar", Ordinal: 0},
					{Name: "engine_edition", Type: "int", Ordinal: 1},
				},
				Rows: [][]interface{}{{"dbo", 1}},
			}},
		}
	}

	return nil
}

// serverPropertyInQuery returns the SERVERPROPERTY name used in a simple
// single-property query, or "" if the query is not that shape.
func serverPropertyInQuery(normalizedSQL string) string {
	props := []string{
		"productversion", "productlevel", "edition", "engineedition",
		"machinename", "servername", "instancename", "collation",
		"sqlcharsetname", "sqlsortordername", "processid", "lcid",
		"buildclrversion", "resourcelastupdatedatetime", "isclustered",
		"isfulltextinstalled", "isintegratedsecurityonly",
	}
	found := ""
	for _, p := range props {
		if strings.Contains(normalizedSQL, "serverproperty('"+p+"')") ||
			strings.Contains(normalizedSQL, `serverproperty("`+p+`")`) ||
			strings.Contains(normalizedSQL, "serverproperty(n'"+p+"')") {
			if found != "" {
				// More than one property: let the interpreter evaluate it.
				return ""
			}
			found = p
		}
	}
	return found
}

// buildSingleServerPropertyResult returns one column for a query such as
// SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)).
func buildSingleServerPropertyResult(prop string) *ExecResult {
	name := prop
	switch prop {
	case "productversion":
		name = "productversion"
	case "productlevel":
		name = "productlevel"
	case "edition":
		name = "edition"
	case "engineedition":
		name = "engineedition"
	}

	value, colType := serverPropertyValue(prop)
	return &ExecResult{
		ResultSets: []ResultSet{{
			Columns: []ColumnInfo{{Name: name, Type: colType, Ordinal: 0}},
			Rows:    [][]interface{}{{value}},
		}},
	}
}

// serverPropertyValue returns the canned value and column type for a property.
func serverPropertyValue(prop string) (interface{}, string) {
	switch prop {
	case "productversion":
		return "16.0.1000.6", "varchar"
	case "productlevel":
		return "RTM", "varchar"
	case "edition":
		return "aul (SQLite)", "varchar"
	case "engineedition":
		return 3, "int"
	case "machinename", "servername":
		return "aul", "varchar"
	case "instancename":
		return nil, "varchar"
	case "collation":
		return "SQL_Latin1_General_CP1_CI_AS", "varchar"
	case "sqlcharsetname":
		return "iso_1", "varchar"
	case "sqlsortordername":
		return "nocase_iso", "varchar"
	case "processid":
		return 1, "int"
	case "lcid":
		return 1033, "int"
	case "isclustered", "isfulltextinstalled", "isintegratedsecurityonly":
		return 0, "int"
	default:
		return nil, "varchar"
	}
}

// buildServerPropertyResult returns a canned response that satisfies the
// VS Code mssql extension's SERVERPROPERTY handshake query. The extension
// sends:
//
//	SELECT SERVERPROPERTY('EngineEdition'),
//	       SERVERPROPERTY('productversion'),
//	       SERVERPROPERTY('productlevel'),
//	       SERVERPROPERTY('edition'),
//	       SERVERPROPERTY('MachineName'),
//	       SERVERPROPERTY('ServerName'),
//	       (SELECT CASE WHEN EXISTS (...) THEN 1 ELSE 0 END AS SXI_PRESENT)
//
// We return values that identify as a SQL Server-compatible engine.
func (i *interpreter) buildServerPropertyResult() *ExecResult {
	return &ExecResult{
		ResultSets: []ResultSet{{
			Columns: []ColumnInfo{
				{Name: "EngineEdition", Type: "int", Ordinal: 0},
				{Name: "productversion", Type: "varchar", Ordinal: 1},
				{Name: "productlevel", Type: "varchar", Ordinal: 2},
				{Name: "edition", Type: "varchar", Ordinal: 3},
				{Name: "MachineName", Type: "varchar", Ordinal: 4},
				{Name: "ServerName", Type: "varchar", Ordinal: 5},
				{Name: "SXI_PRESENT", Type: "int", Ordinal: 6},
			},
			Rows: [][]interface{}{{
				3,              // EngineEdition: 3 = Enterprise (on-premises)
				"16.0.1000.6",  // productversion: SQL Server 2022-ish
				"RTM",          // productlevel
				"aul (SQLite)", // edition
				"aul",          // MachineName
				"aul",          // ServerName
				0,              // SXI_PRESENT: no xml_index_type column
			}},
		}},
	}
}

// executeRawSQL executes a SELECT/WITH statement directly against the storage
// backend, bypassing the T-SQL parser. It is used as a fallback when the parser
// rejects a construct it does not support (for example some UNION queries).
func (i *interpreter) executeRawSQL(ctx context.Context, sqlStr string, dialect tsqlruntime.Dialect, db *sql.DB) (*ExecResult, bool) {
	if db == nil {
		return nil, false
	}

	trimmed := strings.ToLower(strings.TrimSpace(sqlStr))
	if !strings.HasPrefix(trimmed, "select") && !strings.HasPrefix(trimmed, "with") {
		return nil, false
	}

	normalized := tsqlruntime.NewSQLNormalizer(dialect).Normalize(sqlStr)

	rows, err := db.QueryContext(ctx, normalized)
	if err != nil {
		return nil, false
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, false
	}
	colTypes, _ := rows.ColumnTypes()

	rs := ResultSet{Columns: make([]ColumnInfo, len(columns))}
	for j, name := range columns {
		rs.Columns[j] = ColumnInfo{Name: name, Type: "varchar", Ordinal: j}
	}

	for rows.Next() {
		values := make([]interface{}, len(columns))
		valuePtrs := make([]interface{}, len(columns))
		for j := range values {
			valuePtrs[j] = &values[j]
		}
		if err := rows.Scan(valuePtrs...); err != nil {
			return nil, false
		}
		for j, v := range values {
			values[j] = normalizeRawSQLValue(v, columnTypeName(colTypes, j))
		}
		rs.Rows = append(rs.Rows, values)
	}
	if err := rows.Err(); err != nil {
		return nil, false
	}

	return &ExecResult{ResultSets: []ResultSet{rs}}, true
}

// normalizeRawSQLValue converts driver values to portable Go values.
func normalizeRawSQLValue(v interface{}, typeName string) interface{} {
	switch x := v.(type) {
	case []byte:
		switch typeName {
		case "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB":
			return x
		case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "YEAR":
			var n int64
			if _, err := fmt.Sscanf(string(x), "%d", &n); err == nil {
				return n
			}
			return string(x)
		case "FLOAT", "DOUBLE", "REAL":
			var f float64
			if _, err := fmt.Sscanf(string(x), "%g", &f); err == nil {
				return f
			}
			return string(x)
		default:
			return string(x)
		}
	case time.Time:
		return x.Format("2006-01-02 15:04:05")
	default:
		return v
	}
}

// columnTypeName returns the database type name of column i, if known.
func columnTypeName(colTypes []*sql.ColumnType, i int) string {
	if i >= len(colTypes) {
		return ""
	}
	return strings.ToUpper(colTypes[i].DatabaseTypeName())
}

// isUnionQuery reports whether the statement contains a set operation. The
// parser currently only executes the first arm, so these are sent directly to
// the storage backend.
func isUnionQuery(lowerSQL string) bool {
	return strings.Contains(lowerSQL, " union ") ||
		strings.Contains(lowerSQL, " union(") ||
		strings.HasPrefix(lowerSQL, "union ")
}
