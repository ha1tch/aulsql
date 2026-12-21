package tsqlruntime

import (
	"regexp"
	"strings"
)

// SQLNormalizer translates T-SQL specific syntax to target dialect.
type SQLNormalizer struct {
	dialect Dialect
}

// NewSQLNormalizer creates a normalizer for the given dialect.
func NewSQLNormalizer(dialect Dialect) *SQLNormalizer {
	return &SQLNormalizer{dialect: dialect}
}

// Normalize converts T-SQL syntax to the target dialect.
func (n *SQLNormalizer) Normalize(sql string) string {
	switch n.dialect {
	case DialectSQLite:
		return n.normalizeForSQLite(sql)
	case DialectPostgres:
		return n.normalizeForPostgres(sql)
	case DialectMySQL:
		return n.normalizeForMySQL(sql)
	case DialectSQLServer:
		// No normalization needed for SQL Server
		return sql
	default:
		// Generic: try SQLite-style normalization
		return n.normalizeForSQLite(sql)
	}
}

// normalizeForSQLite converts T-SQL to SQLite dialect.
func (n *SQLNormalizer) normalizeForSQLite(sql string) string {
	// Strip three-part names (database.schema.table -> table)
	// and two-part names (schema.table -> table) for user tables
	// SQLite doesn't support this syntax
	sql = stripQualifiedTableNames(sql)

	// Strip table hints like WITH(NOWAIT), WITH(NOLOCK), etc.
	sql = stripTableHints(sql)

	// GETDATE() -> datetime('now')
	sql = replaceFunction(sql, "GETDATE", "datetime('now')")
	sql = replaceFunction(sql, "SYSDATETIME", "datetime('now')")

	// GETUTCDATE() -> datetime('now', 'utc')
	sql = replaceFunction(sql, "GETUTCDATE", "datetime('now', 'utc')")
	sql = replaceFunction(sql, "SYSUTCDATETIME", "datetime('now', 'utc')")

	// ISNULL(a, b) -> IFNULL(a, b)
	sql = replaceFunctionName(sql, "ISNULL", "IFNULL")

	// LEN(s) -> LENGTH(s)
	sql = replaceFunctionName(sql, "LEN", "LENGTH")
	sql = replaceFunctionName(sql, "DATALENGTH", "LENGTH")

	// CHARINDEX(sub, str) -> INSTR(str, sub) - argument order swapped!
	sql = replaceCharIndex(sql)

	// SUBSTRING(str, start, len) -> SUBSTR(str, start, len)
	sql = replaceFunctionName(sql, "SUBSTRING", "SUBSTR")

	// CONVERT(type, value) -> CAST(value AS type) - complex, handle common cases
	sql = replaceConvert(sql)

	// NEWID() -> lower(hex(randomblob(16)))
	sql = replaceFunction(sql, "NEWID", "lower(hex(randomblob(16)))")

	// String concatenation: 'a' + 'b' -> 'a' || 'b'
	// This is tricky because + is also arithmetic. We handle simple cases.
	sql = replaceStringConcat(sql)

	// TOP N -> LIMIT N (handled separately in query building, but try basic case)
	sql = replaceTopWithLimit(sql)

	return sql
}

// normalizeForPostgres converts T-SQL to PostgreSQL dialect.
func (n *SQLNormalizer) normalizeForPostgres(sql string) string {
	// GETDATE() -> NOW()
	sql = replaceFunction(sql, "GETDATE", "NOW()")
	sql = replaceFunction(sql, "SYSDATETIME", "NOW()")

	// GETUTCDATE() -> NOW() AT TIME ZONE 'UTC'
	sql = replaceFunction(sql, "GETUTCDATE", "(NOW() AT TIME ZONE 'UTC')")
	sql = replaceFunction(sql, "SYSUTCDATETIME", "(NOW() AT TIME ZONE 'UTC')")

	// ISNULL(a, b) -> COALESCE(a, b)
	sql = replaceFunctionName(sql, "ISNULL", "COALESCE")

	// LEN(s) -> LENGTH(s)
	sql = replaceFunctionName(sql, "LEN", "LENGTH")
	sql = replaceFunctionName(sql, "DATALENGTH", "OCTET_LENGTH")

	// CHARINDEX(sub, str) -> POSITION(sub IN str)
	sql = replaceCharIndexPostgres(sql)

	// NEWID() -> gen_random_uuid()
	sql = replaceFunction(sql, "NEWID", "gen_random_uuid()")

	// TOP N -> LIMIT N
	sql = replaceTopWithLimit(sql)

	return sql
}

// normalizeForMySQL converts T-SQL to MySQL dialect.
func (n *SQLNormalizer) normalizeForMySQL(sql string) string {
	// Bracket quoting: [name] -> name (MySQL uses backticks).
	sql = stripBrackets(sql)

	// Schema qualification: dbo.customers -> customers (MySQL databases are
	// schemas, so a SQL Server schema prefix has no equivalent).
	sql = stripSQLServerSchema(sql)

	// Table hints have no MySQL equivalent.
	sql = stripTableHints(sql)

	// VARCHAR(MAX)/VARBINARY(MAX) are not valid in MySQL.
	sql = replaceMaxTypes(sql)

	// Type names that MySQL does not understand.
	sql = replaceMySQLTypes(sql)

	// IDENTITY(seed, increment) -> AUTO_INCREMENT.
	sql = replaceIdentity(sql)

	// GETDATE() -> NOW()
	sql = replaceFunction(sql, "GETDATE", "NOW()")
	sql = replaceFunction(sql, "SYSDATETIME", "NOW()")

	// GETUTCDATE() -> UTC_TIMESTAMP()
	sql = replaceFunction(sql, "GETUTCDATE", "UTC_TIMESTAMP()")
	sql = replaceFunction(sql, "SYSUTCDATETIME", "UTC_TIMESTAMP()")

	// ISNULL(a, b) -> IFNULL(a, b) or COALESCE(a, b)
	sql = replaceFunctionName(sql, "ISNULL", "IFNULL")

	// LEN(s) -> LENGTH(s) or CHAR_LENGTH(s)
	sql = replaceFunctionName(sql, "LEN", "CHAR_LENGTH")
	sql = replaceFunctionName(sql, "DATALENGTH", "LENGTH")

	// CHARINDEX(sub, str) -> LOCATE(sub, str)
	sql = replaceFunctionName(sql, "CHARINDEX", "LOCATE")

	// NEWID() -> UUID()
	sql = replaceFunction(sql, "NEWID", "UUID()")

	// TOP N -> LIMIT N
	sql = replaceTopWithLimit(sql)

	return sql
}

// stripBrackets removes SQL Server bracket quoting.
func stripBrackets(sql string) string {
	re := regexp.MustCompile(`\[([^\]]+)\]`)
	return re.ReplaceAllString(sql, "$1")
}

// stripSQLServerSchema removes SQL Server schema prefixes (dbo., guest.).
func stripSQLServerSchema(sql string) string {
	re := regexp.MustCompile(`(?i)\b(?:dbo|guest|sysadmin)\.`)
	return re.ReplaceAllString(sql, "")
}

// replaceMaxTypes maps unlimited T-SQL types to MySQL LOB types.
func replaceMaxTypes(sql string) string {
	textMax := regexp.MustCompile(`(?i)\b(?:N?VARCHAR|N?CHAR|TEXT|NTEXT)\s*\(\s*MAX\s*\)`)
	sql = textMax.ReplaceAllString(sql, "LONGTEXT")

	binMax := regexp.MustCompile(`(?i)\b(?:VARBINARY|BINARY|IMAGE)\s*\(\s*MAX\s*\)`)
	sql = binMax.ReplaceAllString(sql, "LONGBLOB")

	return sql
}

// replaceMySQLTypes maps T-SQL-only type names to MySQL equivalents.
func replaceMySQLTypes(sql string) string {
	replacements := []struct {
		pattern     string
		replacement string
	}{
		{`(?i)\bDATETIME2\b`, "DATETIME(6)"},
		{`(?i)\bDATETIMEOFFSET\b`, "DATETIME"},
		{`(?i)\bSMALLDATETIME\b`, "DATETIME"},
		{`(?i)\bUNIQUEIDENTIFIER\b`, "CHAR(36)"},
		{`(?i)\bSMALLMONEY\b`, "DECIMAL(10,4)"},
		{`(?i)\bMONEY\b`, "DECIMAL(19,4)"},
		{`(?i)\bNTEXT\b`, "LONGTEXT"},
		{`(?i)\bNVARCHAR\b`, "VARCHAR"},
		{`(?i)\bNCHAR\b`, "CHAR"},
		{`(?i)\bIMAGE\b`, "LONGBLOB"},
		// BIT is a column type in T-SQL and TINYINT(1) in MySQL.
		{`(?i)\bBIT\b`, "TINYINT(1)"},
	}

	for _, r := range replacements {
		re := regexp.MustCompile(r.pattern)
		sql = re.ReplaceAllString(sql, r.replacement)
	}

	return sql
}

// replaceIdentity converts T-SQL IDENTITY(seed, increment) to AUTO_INCREMENT.
func replaceIdentity(sql string) string {
	re := regexp.MustCompile(`(?i)\bIDENTITY\s*\(\s*\d+\s*,\s*\d+\s*\)`)
	return re.ReplaceAllString(sql, "AUTO_INCREMENT")
}

// replaceFunction replaces a parameterless function call.
func replaceFunction(sql, funcName, replacement string) string {
	// Match FUNCNAME() with optional whitespace
	pattern := `(?i)\b` + funcName + `\s*\(\s*\)`
	re := regexp.MustCompile(pattern)
	return re.ReplaceAllString(sql, replacement)
}

// replaceFunctionName replaces a function name, preserving arguments.
func replaceFunctionName(sql, oldName, newName string) string {
	// Match OLDNAME( preserving case-insensitivity
	pattern := `(?i)\b` + oldName + `\s*\(`
	re := regexp.MustCompile(pattern)
	return re.ReplaceAllString(sql, newName+"(")
}

// replaceCharIndex handles CHARINDEX(sub, str) -> INSTR(str, sub) for SQLite.
// Arguments are swapped!
func replaceCharIndex(sql string) string {
	pattern := `(?i)\bCHARINDEX\s*\(\s*([^,]+)\s*,\s*([^)]+)\s*\)`
	re := regexp.MustCompile(pattern)
	return re.ReplaceAllString(sql, "INSTR($2, $1)")
}

// replaceCharIndexPostgres handles CHARINDEX(sub, str) -> POSITION(sub IN str).
func replaceCharIndexPostgres(sql string) string {
	pattern := `(?i)\bCHARINDEX\s*\(\s*([^,]+)\s*,\s*([^)]+)\s*\)`
	re := regexp.MustCompile(pattern)
	return re.ReplaceAllString(sql, "POSITION($1 IN $2)")
}

// replaceConvert handles common CONVERT patterns.
func replaceConvert(sql string) string {
	// CONVERT(VARCHAR, x) -> CAST(x AS TEXT)
	// CONVERT(INT, x) -> CAST(x AS INTEGER)
	// This is a simplified handler for common cases

	patterns := []struct {
		pattern string
		replace string
	}{
		// CONVERT(VARCHAR(n), x) -> CAST(x AS TEXT)
		{`(?i)\bCONVERT\s*\(\s*VARCHAR\s*\([^)]*\)\s*,\s*([^)]+)\)`, "CAST($1 AS TEXT)"},
		// CONVERT(NVARCHAR(n), x) -> CAST(x AS TEXT)
		{`(?i)\bCONVERT\s*\(\s*NVARCHAR\s*\([^)]*\)\s*,\s*([^)]+)\)`, "CAST($1 AS TEXT)"},
		// CONVERT(VARCHAR, x) -> CAST(x AS TEXT)
		{`(?i)\bCONVERT\s*\(\s*VARCHAR\s*,\s*([^)]+)\)`, "CAST($1 AS TEXT)"},
		// CONVERT(INT, x) -> CAST(x AS INTEGER)
		{`(?i)\bCONVERT\s*\(\s*INT\s*,\s*([^)]+)\)`, "CAST($1 AS INTEGER)"},
		// CONVERT(BIGINT, x) -> CAST(x AS INTEGER)
		{`(?i)\bCONVERT\s*\(\s*BIGINT\s*,\s*([^)]+)\)`, "CAST($1 AS INTEGER)"},
		// CONVERT(FLOAT, x) -> CAST(x AS REAL)
		{`(?i)\bCONVERT\s*\(\s*FLOAT\s*,\s*([^)]+)\)`, "CAST($1 AS REAL)"},
		// CONVERT(DECIMAL(p,s), x) -> CAST(x AS REAL)
		{`(?i)\bCONVERT\s*\(\s*DECIMAL\s*\([^)]*\)\s*,\s*([^)]+)\)`, "CAST($1 AS REAL)"},
	}

	for _, p := range patterns {
		re := regexp.MustCompile(p.pattern)
		sql = re.ReplaceAllString(sql, p.replace)
	}

	return sql
}

// replaceTopWithLimit handles simple TOP N -> LIMIT N conversion.
// Note: This is a simplified handler - proper TOP handling should be in the AST.
func replaceTopWithLimit(sql string) string {
	// Only handle simple cases: SELECT TOP N ... -> SELECT ... LIMIT N
	// This won't handle all cases (e.g., TOP with ORDER BY, TOP PERCENT, etc.)

	pattern := `(?i)\bSELECT\s+TOP\s+(\d+)\s+`
	re := regexp.MustCompile(pattern)

	matches := re.FindStringSubmatch(sql)
	if len(matches) >= 2 {
		n := matches[1]
		// Remove TOP N from SELECT
		sql = re.ReplaceAllString(sql, "SELECT ")
		// Add LIMIT N at the end (if not already present)
		if !strings.Contains(strings.ToUpper(sql), "LIMIT") {
			sql = strings.TrimRight(sql, "; \t\n") + " LIMIT " + n
		}
	}

	return sql
}

// replaceStringConcat converts T-SQL string concatenation (+) to SQLite (||).
// This handles simple cases where strings are being concatenated.
func replaceStringConcat(sql string) string {
	// This is a heuristic approach - we look for patterns like:
	// 'string' + 'string' or 'string' + @var or @var + 'string'
	// We cannot reliably distinguish string + from numeric + without type info,
	// but we can handle obvious cases.

	// Pattern: 'literal' + followed by 'literal' or identifier
	// Replace 'a' + 'b' with 'a' || 'b'
	patterns := []struct {
		pattern string
		replace string
	}{
		// 'string' + 'string'
		{`'([^']*)'\s*\+\s*'`, "'$1' || '"},
		// 'string' + @var
		{`'([^']*)'\s*\+\s*@`, "'$1' || @"},
		// @var + 'string' (preceded by word boundary)
		{`(@\w+)\s*\+\s*'`, "$1 || '"},
		// ) + 'string' (result of expression + string literal)
		{`\)\s*\+\s*'`, ") || '"},
		// ? + 'string' (placeholder + string literal)
		{`\?\s*\+\s*'`, "? || '"},
		// 'string' + ? (string literal + placeholder)
		{`'([^']*)'\s*\+\s*\?`, "'$1' || ?"},
	}

	for _, p := range patterns {
		re := regexp.MustCompile(p.pattern)
		sql = re.ReplaceAllString(sql, p.replace)
	}

	return sql
}

// stripQualifiedTableNames removes database and schema prefixes from table names.
// Converts:
//   - database.schema.table -> table
//   - schema.table -> table (for user tables, not sys.*)
//   - [database].[schema].[table] -> table (bracketed form)
//
// Preserves sys.* and INFORMATION_SCHEMA.* references as they are handled
// specially by the storage layer's virtual table implementation.
func stripQualifiedTableNames(sql string) string {
	// Handle bracketed three-part names: [db].[schema].[table] -> table
	// This pattern matches bracketed identifiers
	bracketedThreePart := regexp.MustCompile(`\[([^\]]+)\]\.\[([^\]]+)\]\.\[([^\]]+)\]`)
	sql = bracketedThreePart.ReplaceAllStringFunc(sql, func(match string) string {
		parts := bracketedThreePart.FindStringSubmatch(match)
		if len(parts) == 4 {
			// parts[1]=db, parts[2]=schema, parts[3]=table
			return "[" + parts[3] + "]"
		}
		return match
	})

	// Handle unbracketed three-part names: db.schema.table -> table
	// Be careful not to match sys.columns, etc.
	// Pattern: word.word.word where first word is NOT sys/INFORMATION_SCHEMA
	unbrackThreePart := regexp.MustCompile(`\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b`)
	sql = unbrackThreePart.ReplaceAllStringFunc(sql, func(match string) string {
		parts := unbrackThreePart.FindStringSubmatch(match)
		if len(parts) == 4 {
			schema := strings.ToLower(parts[2])
			// Don't strip sys.* or INFORMATION_SCHEMA.* - these are special
			if schema == "sys" || strings.ToLower(parts[1]) == "information_schema" {
				return match
			}
			// Return just the table name
			return parts[3]
		}
		return match
	})

	// Handle bracketed two-part names: [schema].[table] -> table
	// (only for dbo and similar user schemas)
	bracketedTwoPart := regexp.MustCompile(`\[([^\]]+)\]\.\[([^\]]+)\]`)
	sql = bracketedTwoPart.ReplaceAllStringFunc(sql, func(match string) string {
		parts := bracketedTwoPart.FindStringSubmatch(match)
		if len(parts) == 3 {
			schema := strings.ToLower(parts[1])
			// Don't strip sys.* or INFORMATION_SCHEMA.*
			if schema == "sys" || schema == "information_schema" {
				return match
			}
			return "[" + parts[2] + "]"
		}
		return match
	})

	// Handle unbracketed two-part names: schema.table -> table
	// But preserve sys.* and INFORMATION_SCHEMA.*
	// Also preserve table aliases (short identifiers like o.ID, p.Name)
	unbrackTwoPart := regexp.MustCompile(`\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b`)
	sql = unbrackTwoPart.ReplaceAllStringFunc(sql, func(match string) string {
		parts := unbrackTwoPart.FindStringSubmatch(match)
		if len(parts) == 3 {
			prefix := strings.ToLower(parts[1])
			// Don't strip sys.* or INFORMATION_SCHEMA.*
			if prefix == "sys" || prefix == "information_schema" {
				return match
			}
			// Don't strip short aliases (1-3 chars) - these are likely table aliases, not schemas
			// e.g., o.ID, p.Name, tbl.Column should be preserved
			if len(parts[1]) <= 3 {
				return match
			}
			// For dbo, strip the schema prefix
			if prefix == "dbo" {
				return parts[2]
			}
			// For longer identifiers that look like schemas, strip them
			// But be conservative - only strip known schema patterns
			return match
		}
		return match
	})

	return sql
}

// stripTableHints removes SQL Server table hints like WITH(NOWAIT), WITH(NOLOCK), etc.
// These are not supported by SQLite.
func stripTableHints(sql string) string {
	// Match WITH followed by hint keywords in parentheses
	// Examples: WITH(NOWAIT), WITH(NOLOCK), WITH (READUNCOMMITTED), etc.
	pattern := regexp.MustCompile(`(?i)\s+WITH\s*\(\s*(NOWAIT|NOLOCK|READUNCOMMITTED|READCOMMITTED|REPEATABLEREAD|SERIALIZABLE|READPAST|ROWLOCK|PAGLOCK|TABLOCK|TABLOCKX|UPDLOCK|XLOCK|HOLDLOCK|FORCESEEK|FORCESCAN|INDEX\s*=\s*\w+|INDEX\s*\([^)]+\))(\s*,\s*(NOWAIT|NOLOCK|READUNCOMMITTED|READCOMMITTED|REPEATABLEREAD|SERIALIZABLE|READPAST|ROWLOCK|PAGLOCK|TABLOCK|TABLOCKX|UPDLOCK|XLOCK|HOLDLOCK|FORCESEEK|FORCESCAN|INDEX\s*=\s*\w+|INDEX\s*\([^)]+\)))*\s*\)`)
	return pattern.ReplaceAllString(sql, "")
}
