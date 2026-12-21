// Package storage provides storage backend implementations for aul.
package storage

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/ha1tch/aul/pkg/procedure"
	"github.com/ha1tch/aul/pkg/runtime"
)

// MySQLStorage provides a MySQL storage backend.
//
// It implements runtime.StorageBackend on top of an external MySQL server.
// T-SQL statements are translated by the tsqlruntime MySQL dialect before they
// reach this layer, so the SQL executed here is regular MySQL SQL.
type MySQLStorage struct {
	mu sync.RWMutex
	db *sql.DB

	// Active transactions (txnID -> *sql.Tx)
	transactions map[string]*sql.Tx

	// System catalog for SQL Server compatibility
	sysCatalog *MySQLSystemCatalog

	// Redacted connection information, for logging.
	addr     string
	database string
}

// MySQLConfig holds MySQL-specific configuration.
type MySQLConfig struct {
	// Connection settings. Host may be a hostname, an IP address or a
	// comma-separated list of hosts (the driver will try them in order).
	Host     string
	Port     int
	Database string
	Username string
	Password string

	// DSN, when set, is used verbatim instead of the fields above.
	DSN string

	// Connection pool
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration

	// Extra DSN parameters (charset, tls, ...).
	Params map[string]string
}

// DefaultMySQLConfig returns sensible defaults for MySQL.
func DefaultMySQLConfig() MySQLConfig {
	return MySQLConfig{
		Host:            "localhost",
		Port:            3306,
		MaxOpenConns:    25,
		MaxIdleConns:    5,
		ConnMaxLifetime: 30 * time.Minute,
	}
}

// NewMySQLStorage creates a new MySQL storage backend.
func NewMySQLStorage(cfg MySQLConfig) (*MySQLStorage, error) {
	dsn, err := buildMySQLDSN(cfg)
	if err != nil {
		return nil, err
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open MySQL database: %w", err)
	}

	if cfg.MaxOpenConns > 0 {
		db.SetMaxOpenConns(cfg.MaxOpenConns)
	}
	if cfg.MaxIdleConns > 0 {
		db.SetMaxIdleConns(cfg.MaxIdleConns)
	}
	if cfg.ConnMaxLifetime > 0 {
		db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	}

	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping MySQL database: %w", err)
	}

	addr := cfg.Host
	if cfg.Port > 0 && !strings.Contains(cfg.Host, ":") {
		addr = net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	}

	return &MySQLStorage{
		db:           db,
		transactions: make(map[string]*sql.Tx),
		sysCatalog:   NewMySQLSystemCatalog(nil), // Registry set later via SetRegistry
		addr:         addr,
		database:     cfg.Database,
	}, nil
}

// buildMySQLDSN builds a go-sql-driver DSN from the configuration.
func buildMySQLDSN(cfg MySQLConfig) (string, error) {
	if cfg.DSN != "" {
		return cfg.DSN, nil
	}

	port := cfg.Port
	if port == 0 {
		port = 3306
	}
	host := cfg.Host
	if host == "" {
		host = "localhost"
	}

	mc := mysql.NewConfig()
	mc.User = cfg.Username
	mc.Passwd = cfg.Password
	mc.Net = "tcp"
	mc.Addr = net.JoinHostPort(host, strconv.Itoa(port))
	mc.DBName = cfg.Database
	mc.ParseTime = true
	mc.Loc = time.UTC
	// Allow multiple statements per request: the HTTP API and the procedure
	// interpreter may submit more than one statement at once.
	mc.MultiStatements = true

	mc.Params = map[string]string{
		"charset": "utf8mb4",
	}
	for k, v := range cfg.Params {
		mc.Params[k] = v
	}

	return mc.FormatDSN(), nil
}

// Query executes a query and returns result sets.
func (s *MySQLStorage) Query(ctx context.Context, sqlStr string, args ...interface{}) ([]runtime.ResultSet, error) {
	// Check for system catalog queries
	if s.sysCatalog != nil && s.sysCatalog.IsSystemQuery(sqlStr) {
		return s.sysCatalog.ExecuteSystemQuery(ctx, s, sqlStr)
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	rows, err := s.db.QueryContext(ctx, sqlStr, args...)
	if err != nil {
		return nil, fmt.Errorf("query error: %w", err)
	}
	defer rows.Close()

	return scanMySQLResultSet(rows)
}

// QueryRow executes a query expecting a single row.
func (s *MySQLStorage) QueryRow(ctx context.Context, sqlStr string, args ...interface{}) ([]interface{}, error) {
	results, err := s.Query(ctx, sqlStr, args...)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 || len(results[0].Rows) == 0 {
		return nil, nil
	}
	return results[0].Rows[0], nil
}

// Exec executes a statement and returns rows affected.
func (s *MySQLStorage) Exec(ctx context.Context, sqlStr string, args ...interface{}) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	result, err := s.db.ExecContext(ctx, sqlStr, args...)
	if err != nil {
		return 0, fmt.Errorf("exec error: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}

	return rowsAffected, nil
}

// Begin starts a transaction.
func (s *MySQLStorage) Begin(ctx context.Context) (*runtime.TransactionContext, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}

	txnCtx := &runtime.TransactionContext{
		ID:           generateTxnID(),
		StartTime:    time.Now(),
		NestingLevel: 1,
		State:        runtime.TxnActive,
	}

	s.transactions[txnCtx.ID] = tx

	return txnCtx, nil
}

// Commit commits a transaction.
func (s *MySQLStorage) Commit(ctx context.Context, txn *runtime.TransactionContext) error {
	if txn == nil {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.transactions[txn.ID]
	if !ok {
		return fmt.Errorf("transaction not found: %s", txn.ID)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit failed: %w", err)
	}

	delete(s.transactions, txn.ID)
	txn.State = runtime.TxnCommitted

	return nil
}

// Rollback rolls back a transaction.
func (s *MySQLStorage) Rollback(ctx context.Context, txn *runtime.TransactionContext) error {
	if txn == nil {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.transactions[txn.ID]
	if !ok {
		return fmt.Errorf("transaction not found: %s", txn.ID)
	}

	if err := tx.Rollback(); err != nil {
		return fmt.Errorf("rollback failed: %w", err)
	}

	delete(s.transactions, txn.ID)
	txn.State = runtime.TxnRolledBack

	return nil
}

// Savepoint creates a savepoint.
func (s *MySQLStorage) Savepoint(ctx context.Context, txn *runtime.TransactionContext, name string) error {
	if txn == nil {
		return fmt.Errorf("no transaction active")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.transactions[txn.ID]
	if !ok {
		return fmt.Errorf("transaction not found: %s", txn.ID)
	}

	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SAVEPOINT %s", name)); err != nil {
		return fmt.Errorf("savepoint failed: %w", err)
	}

	txn.Savepoints = append(txn.Savepoints, name)
	return nil
}

// RollbackTo rolls back to a savepoint.
func (s *MySQLStorage) RollbackTo(ctx context.Context, txn *runtime.TransactionContext, name string) error {
	if txn == nil {
		return fmt.Errorf("no transaction active")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.transactions[txn.ID]
	if !ok {
		return fmt.Errorf("transaction not found: %s", txn.ID)
	}

	if _, err := tx.ExecContext(ctx, fmt.Sprintf("ROLLBACK TO SAVEPOINT %s", name)); err != nil {
		return fmt.Errorf("rollback to savepoint failed: %w", err)
	}

	for i, sp := range txn.Savepoints {
		if sp == name {
			txn.Savepoints = txn.Savepoints[:i+1]
			break
		}
	}

	return nil
}

// CreateTempTable creates a temporary table.
func (s *MySQLStorage) CreateTempTable(ctx context.Context, name string, columns []runtime.ColumnInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var colDefs []string
	for _, col := range columns {
		colDef := fmt.Sprintf("`%s` %s", col.Name, mapTypeToMySQL(col.Type))
		if !col.Nullable {
			colDef += " NOT NULL"
		}
		colDefs = append(colDefs, colDef)
	}

	stmt := fmt.Sprintf("CREATE TEMPORARY TABLE IF NOT EXISTS `%s` (%s)", name, strings.Join(colDefs, ", "))

	if _, err := s.db.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("create temp table failed: %w", err)
	}

	return nil
}

// DropTempTable drops a temporary table.
func (s *MySQLStorage) DropTempTable(ctx context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, err := s.db.ExecContext(ctx, fmt.Sprintf("DROP TEMPORARY TABLE IF EXISTS `%s`", name)); err != nil {
		return fmt.Errorf("drop temp table failed: %w", err)
	}

	return nil
}

// TempTableExists checks if a temp table exists.
//
// MySQL does not expose temporary tables through information_schema, so this
// probes the table instead. A temporary table only exists on the connection
// that created it.
func (s *MySQLStorage) TempTableExists(ctx context.Context, name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var one int
	err := s.db.QueryRowContext(ctx, fmt.Sprintf("SELECT 1 FROM `%s` LIMIT 1", name)).Scan(&one)
	if err == nil {
		return true
	}
	// A table that exists but is empty returns sql.ErrNoRows.
	return err == sql.ErrNoRows
}

// Dialect returns the storage dialect.
func (s *MySQLStorage) Dialect() string {
	return "mysql"
}

// Close closes the storage backend.
func (s *MySQLStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for id, tx := range s.transactions {
		tx.Rollback()
		delete(s.transactions, id)
	}

	return s.db.Close()
}

// GetDB returns the underlying database connection.
func (s *MySQLStorage) GetDB() *sql.DB {
	return s.db
}

// GetTx returns the transaction for a given id, if one exists.
func (s *MySQLStorage) GetTx(txnID string) *sql.Tx {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.transactions[txnID]
}

// SetRegistry sets the procedure registry for system catalog queries.
func (s *MySQLStorage) SetRegistry(registry *procedure.Registry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sysCatalog = NewMySQLSystemCatalog(registry)
}

// Address returns the (redacted) server address, for logging.
func (s *MySQLStorage) Address() string {
	return s.addr
}

// Database returns the configured database name.
func (s *MySQLStorage) Database() string {
	return s.database
}

// scanMySQLResultSet scans rows into a ResultSet.
//
// go-sql-driver/mysql returns most values as []byte in the text protocol. The
// values are converted back to their natural Go types so the protocol layer and
// the JSON API behave the same way they do with the SQLite backend.
func scanMySQLResultSet(rows *sql.Rows) ([]runtime.ResultSet, error) {
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}

	rs := runtime.ResultSet{
		Columns: make([]runtime.ColumnInfo, len(columns)),
	}
	typeNames := make([]string, len(columns))

	for i, col := range columns {
		typeNames[i] = strings.ToUpper(colTypes[i].DatabaseTypeName())
		rs.Columns[i] = runtime.ColumnInfo{
			Name:    col,
			Type:    mapMySQLColumnType(typeNames[i]),
			Ordinal: i,
		}
		if nullable, ok := colTypes[i].Nullable(); ok {
			rs.Columns[i].Nullable = nullable
		}
	}

	for rows.Next() {
		values := make([]interface{}, len(columns))
		valuePtrs := make([]interface{}, len(columns))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			return nil, err
		}

		for i, v := range values {
			values[i] = normalizeMySQLValue(v, typeNames[i])
		}

		rs.Rows = append(rs.Rows, values)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Multi-statement queries may produce further result sets; drain them so the
	// connection is left usable.
	for rows.NextResultSet() {
		// not exposed through StorageBackend
	}

	return []runtime.ResultSet{rs}, nil
}

// normalizeMySQLValue converts a driver value to a portable Go value.
func normalizeMySQLValue(v interface{}, typeName string) interface{} {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		switch typeName {
		case "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB":
			return x
		case "BIT":
			if len(x) == 1 {
				return int64(x[0])
			}
			return string(x)
		case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "YEAR":
			if n, err := strconv.ParseInt(string(x), 10, 64); err == nil {
				return n
			}
			return string(x)
		case "FLOAT", "DOUBLE", "REAL":
			if f, err := strconv.ParseFloat(string(x), 64); err == nil {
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

// mapMySQLColumnType maps a MySQL type name to a generic column type.
func mapMySQLColumnType(typeName string) string {
	switch strings.ToUpper(typeName) {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "YEAR":
		return "INT"
	case "FLOAT", "DOUBLE", "REAL":
		return "FLOAT"
	case "DECIMAL", "NUMERIC":
		return "DECIMAL"
	case "BIT":
		return "BIT"
	case "DATE":
		return "DATE"
	case "DATETIME", "TIMESTAMP":
		return "DATETIME"
	case "TIME":
		return "TIME"
	case "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB":
		return "VARBINARY"
	case "JSON":
		return "NVARCHAR"
	case "":
		return "NVARCHAR"
	default:
		return "NVARCHAR"
	}
}

// mapTypeToMySQL maps a generic SQL type to a MySQL type for temp tables.
func mapTypeToMySQL(sqlType string) string {
	switch strings.ToUpper(sqlType) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT":
		return "BIGINT"
	case "FLOAT", "REAL", "DOUBLE":
		return "DOUBLE"
	case "DECIMAL", "NUMERIC", "MONEY", "SMALLMONEY":
		return "DECIMAL(38,10)"
	case "BIT", "BOOLEAN":
		return "TINYINT(1)"
	case "VARBINARY", "BINARY", "IMAGE":
		return "LONGBLOB"
	case "DATE":
		return "DATE"
	case "DATETIME", "DATETIME2", "SMALLDATETIME":
		return "DATETIME(6)"
	case "TIME":
		return "TIME(6)"
	default:
		return "LONGTEXT"
	}
}
