package tsqlruntime

import (
	"strings"
	"testing"
)

func TestNormalizeForMySQL(t *testing.T) {
	n := NewSQLNormalizer(DialectMySQL)

	tests := []struct {
		name string
		in   string
		want []string
		deny []string
	}{
		{
			name: "bracket and schema stripping",
			in:   "CREATE TABLE [dbo].[customers] (id INT)",
			want: []string{"CREATE TABLE customers"},
			deny: []string{"[dbo]", "dbo."},
		},
		{
			name: "identity to auto_increment",
			in:   "CREATE TABLE customers (id INT IDENTITY(1,1) PRIMARY KEY)",
			want: []string{"AUTO_INCREMENT"},
			deny: []string{"IDENTITY"},
		},
		{
			name: "nvarchar max to longtext",
			in:   "CREATE TABLE t (description NVARCHAR(MAX))",
			want: []string{"LONGTEXT"},
			deny: []string{"MAX"},
		},
		{
			name: "varbinary max to longblob",
			in:   "CREATE TABLE t (payload VARBINARY(MAX))",
			want: []string{"LONGBLOB"},
			deny: []string{"MAX"},
		},
		{
			name: "bit to tinyint",
			in:   "CREATE TABLE t (is_active BIT DEFAULT 1)",
			want: []string{"TINYINT(1)"},
			deny: []string{" BIT "},
		},
		{
			name: "datetime2",
			in:   "CREATE TABLE t (created_at DATETIME2)",
			want: []string{"DATETIME(6)"},
			deny: []string{"DATETIME2"},
		},
		{
			name: "getdate",
			in:   "SELECT GETDATE() AS now",
			want: []string{"NOW()"},
			deny: []string{"GETDATE"},
		},
		{
			name: "table hints",
			in:   "SELECT * FROM customers WITH(NOLOCK)",
			want: []string{"SELECT * FROM customers"},
			deny: []string{"NOLOCK"},
		},
		{
			name: "isnull",
			in:   "SELECT ISNULL(name, 'n/a') FROM customers",
			want: []string{"IFNULL("},
			deny: []string{"ISNULL("},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := n.Normalize(tt.in)
			for _, want := range tt.want {
				if !strings.Contains(got, want) {
					t.Errorf("Normalize(%q) = %q, want it to contain %q", tt.in, got, want)
				}
			}
			for _, deny := range tt.deny {
				if strings.Contains(got, deny) {
					t.Errorf("Normalize(%q) = %q, want it not to contain %q", tt.in, got, deny)
				}
			}
		})
	}
}
