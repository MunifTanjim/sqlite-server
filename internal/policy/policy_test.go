package policy

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

func TestCheck(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		readOnly bool
		blocked  bool
	}{
		{"vacuum into", "VACUUM INTO '/tmp/x'", false, true},
		{"vacuum comments", "/*a*/vacuum/**/into 'x'", false, true},
		{"explain vacuum", "EXPLAIN VACUUM INTO 'x'", false, true},
		{"explain query plan vacuum", "EXPLAIN QUERY PLAN VACUUM INTO 'x'", false, true},
		{"bare vacuum", "VACUUM", false, true},
		{"vacuum newline", "\n\t VACUUM\n\tINTO\t'x'", false, true},
		{"vacuum after line comment", "-- hi\nVACUUM", false, true},
		{"vacuum after unterminated-looking nested comment", "/* /* */ VACUUM INTO 'x'", false, true},
		{"vacuum quoted", `"VACUUM" INTO 'x'`, false, true},
		{"vacuum leading semicolon", "; VACUUM INTO 'x'", false, true},
		{"attach", "ATTACH 'x' AS y", false, true},
		{"attach database", "attach database 'x' as y", false, true},
		{"detach", "DETACH y", false, true},
		{"explain attach", "explain attach 'x' as y", false, true},

		{"journal_mode", "PRAGMA journal_mode=delete", false, true},
		{"schema journal_mode", "PRAGMA main.journal_mode = wal", false, true},
		{"writable_schema", "pragma WRITABLE_SCHEMA=1", false, true},
		{"query_only rw", "PRAGMA query_only = 0", false, true},
		{"query_only ro", "PRAGMA query_only = 0", true, true},
		{"query_only read", "PRAGMA query_only", true, true},
		{"mmap_size", "PRAGMA mmap_size=1", false, true},
		{"quoted journal_mode", `PRAGMA "journal_mode" = delete`, false, true},
		{"bracket query_only", "PRAGMA [query_only]=0", true, true},
		{"backtick query_only", "PRAGMA `query_only`=0", true, true},
		{"string pragma name", "PRAGMA 'query_only'=0", true, true},
		{"quoted schema", `PRAGMA "main"."journal_mode"=wal`, false, true},
		{"quoted schema bracket", `PRAGMA [main].[query_only](0)`, true, true},
		{"tabs newlines pragma", "PRAGMA\n\tquery_only\n=\t0", true, true},
		{"comment between pragma tokens", "PRAGMA/**/query_only/**/=/**/0", true, true},
		{"explain pragma", "EXPLAIN PRAGMA journal_mode=wal", false, true},
		{"explain qp pragma", "explain query plan pragma query_only=0", true, true},
		{"mixed case", "PrAgMa Query_Only = 0", true, true},
		{"call form blocked name", "PRAGMA query_only(0)", true, true},
		{"unknown pragma", "PRAGMA not_a_pragma", false, true},
		{"pragma no name", "PRAGMA", false, true},
		{"pragma only schema", "PRAGMA main.", false, true},
		{"pragma name is number", "PRAGMA 1=2", false, true},
		{"pragma unterminated quote", `PRAGMA "journal_mode`, false, true},
		{"pragma unterminated comment name", "PRAGMA /* journal_mode", false, true},
		{"page_size assignment", "PRAGMA page_size = 8192", false, true},
		{"page_size call", "PRAGMA page_size(8192)", false, true},
		{"schema_version assignment", "PRAGMA schema_version = 5", false, true},
		{"table_info assignment", "PRAGMA table_info = 1", false, true},
		{"trailing junk after read pragma", "PRAGMA user_version 5", false, true},
		{"pragma_ function unsafe", "SELECT * FROM pragma_journal_mode('wal')", false, true},
		{"pragma_ function quoted", `SELECT * FROM "pragma_query_only"`, false, true},

		{"pragma_ string table", "SELECT * FROM 'pragma_journal_mode'", false, true},
		{"pragma_ string table schema", "SELECT * FROM main.'pragma_journal_mode'", false, true},
		{"multi select vacuum", "SELECT 1; VACUUM INTO '/x'", false, true},
		{"multi pragma", "PRAGMA user_version; PRAGMA query_only=0", true, true},
		{"multi after semicolon only comment ok then stmt", "SELECT 1; /* c */ SELECT 2", false, true},
		{"journal_mode assign still blocked", "PRAGMA journal_mode=delete", true, true},
		{"journal_mode call blocked", "PRAGMA journal_mode(delete)", false, true},
		{"synchronous assign blocked", "PRAGMA synchronous=0", false, true},
		{"cache_size call blocked", "PRAGMA cache_size(1)", false, true},

		{"tcl variable hides pragma function", "SELECT $a('x) AS v, * FROM pragma_database_list --')", true, true},
		{"tcl variable at sigil", "SELECT @a('x) AS v, * FROM pragma_database_list --')", true, true},
		{"tcl variable colon sigil", "SELECT :a('x) AS v, * FROM pragma_database_list --')", true, true},
		{"tcl variable hash sigil", "SELECT #a('x) AS v, * FROM pragma_database_list --')", true, true},
		{"tcl variable hides second statement", "SELECT $a('x) ; VACUUM INTO '/tmp/x' --'", false, true},
		{"bom before vacuum", "\xEF\xBB\xBFVACUUM INTO '/tmp/x'", false, true},
		{"bom before pragma", "\xEF\xBB\xBFPRAGMA query_only=0", true, true},
		{"vertical tab in space run before vacuum", " \vVACUUM INTO '/tmp/x'", false, true},
		{"double equals pragma", "PRAGMA query_only == 0", true, true},
		{"double equals foreign_keys ro", "PRAGMA foreign_keys == 1", true, true},
		{"blob then string", "SELECT x'00'', * FROM pragma_database_list --'", true, false},

		{"journal_mode read", "PRAGMA journal_mode", false, false},
		{"synchronous read", "PRAGMA synchronous", true, false},
		{"busy_timeout read", "PRAGMA busy_timeout", true, false},
		{"cache_size read", "PRAGMA cache_size", true, false},
		{"encoding read", "PRAGMA encoding", true, false},
		{"auto_vacuum read", "PRAGMA main.auto_vacuum", true, false},
		{"trailing semicolon", "SELECT 1;", false, false},
		{"trailing semicolon comment", "SELECT 1; -- c", false, false},
		{"semicolon in string", "SELECT ';VACUUM'", false, false},
		{"semicolon in quoted ident", `SELECT 1 AS "a;b"`, false, false},
		{"semicolon in comment", "SELECT 1 /* ; x */", false, false},
		{"trigger body", "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO u VALUES (1); UPDATE u SET a = CASE WHEN 1 THEN 2 END; END", false, false},
		{"trigger body trailing semi", "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;", false, false},
		{"trigger begin identifier bypass", "CREATE TRIGGER t AFTER INSERT ON x BEGIN SELECT 1 AS begin; END; VACUUM INTO 'x'", false, true},
		{"trigger begin identifier", "CREATE TRIGGER t AFTER INSERT ON x BEGIN SELECT 1 AS begin; END;", false, false},
		{"trigger end column", `CREATE TRIGGER t AFTER INSERT ON x BEGIN UPDATE y SET "end" = 1; END`, false, false},
		{"trigger then select", "CREATE TRIGGER t AFTER INSERT ON x BEGIN SELECT 1; END; SELECT 2", false, true},
		{"trigger then select as end", "CREATE TRIGGER t AFTER INSERT ON x BEGIN SELECT 1; END; SELECT 1 AS end", false, true},
		{"ro begin immediate", "BEGIN IMMEDIATE", true, true},
		{"ro begin exclusive transaction", "begin /* x */ exclusive transaction", true, true},
		{"ro begin deferred", "BEGIN DEFERRED", true, false},
		{"ro plain begin", "BEGIN", true, false},
		{"rw begin immediate", "BEGIN IMMEDIATE", false, false},
		{"trigger body pragma", "CREATE TRIGGER t AFTER INSERT ON x BEGIN PRAGMA query_only=0; END", false, true},
		{"trigger then stmt", "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END; VACUUM", false, true},
		{"table_info", "PRAGMA table_info(t)", false, false},
		{"table_info ro", "PRAGMA table_info(t)", true, false},
		{"schema table_info", `PRAGMA "main".table_info("t")`, true, false},
		{"table_list", "PRAGMA table_list", true, false},
		{"integrity_check", "PRAGMA integrity_check;", true, false},
		{"integrity_check arg", "PRAGMA integrity_check(5)", true, false},
		{"foreign_keys on rw", "PRAGMA foreign_keys = ON", false, false},
		{"foreign_keys on ro", "PRAGMA foreign_keys = ON", true, true},
		{"foreign_keys call rw", "PRAGMA foreign_keys(1)", false, false},
		{"foreign_keys call ro", "PRAGMA foreign_keys(1)", true, true},
		{"foreign_keys read ro", "PRAGMA foreign_keys", true, false},
		{"defer_foreign_keys rw", "PRAGMA defer_foreign_keys=1", false, false},
		{"user_version", "PRAGMA user_version", false, false},
		{"user_version ro", "PRAGMA user_version", true, false},
		{"user_version set rw", "PRAGMA user_version = 3", false, false},
		{"user_version set ro", "PRAGMA user_version = 3", true, true},
		{"page_count", "PRAGMA page_count", true, false},
		{"explain table_info", "EXPLAIN PRAGMA table_info(t)", false, false},

		{"create temp table", "CREATE TEMP TABLE x(a)", false, true},
		{"create temporary table", "create temporary table x(a)", false, true},
		{"create temp table as", "CREATE TEMP TABLE x AS SELECT 1", false, true},
		{"create temp view", "CREATE TEMP VIEW v AS SELECT 1", false, true},
		{"create temporary view comments", "CREATE/**/TEMPORARY/**/VIEW v AS SELECT 1", false, true},
		{"create temp trigger", "CREATE TEMP TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;", false, true},
		{"create temporary trigger", "CREATE TEMPORARY TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END", false, true},
		{"create temp virtual table", "CREATE TEMP VIRTUAL TABLE v USING x", false, true},
		{"explain create temp table", "EXPLAIN CREATE TEMP TABLE x(a)", false, true},
		{"temp qualifier table", "CREATE TABLE temp.x(a)", false, true},
		{"temp qualifier upper", "CREATE TABLE TEMP.x(a)", false, true},
		{"temp qualifier double quoted", `CREATE TABLE "temp".x(a)`, false, true},
		{"temp qualifier bracket", "CREATE TABLE [temp].x(a)", false, true},
		{"temp qualifier backtick", "CREATE TABLE `temp`.x(a)", false, true},
		{"temp qualifier string", "CREATE TABLE 'temp'.x(a)", false, true},
		{"temp qualifier spaced", "CREATE TABLE temp . x(a)", false, true},
		{"temp qualifier comment", "CREATE TABLE temp/**/./**/x(a)", false, true},
		{"temp qualifier index", "CREATE INDEX temp.i ON t(a)", false, true},
		{"temp qualifier view", "CREATE VIEW Temp.v AS SELECT 1", false, true},
		{"temp qualifier insert", "INSERT INTO temp.x VALUES (1)", false, true},
		{"temp qualifier insert select", "INSERT INTO temp.x SELECT randomblob(1000000)", false, true},
		{"temp qualifier virtual", "CREATE VIRTUAL TABLE temp.v USING x", false, true},
		{"temp qualifier in trigger", "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO temp.x VALUES (1); END", false, true},
		{"temp qualifier quoted in trigger", `CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO "TEMP".x VALUES (1); END`, false, true},
		{"temp qualifier pragma", "PRAGMA temp.table_info(t)", false, true},

		{"temp column", "SELECT temp FROM t", false, false},
		{"temp table name", "CREATE TABLE temp(a)", false, false},
		{"temp string", "SELECT 'temp.x'", false, false},
		{"temp quoted ident", `SELECT "temp.x" FROM t`, false, false},
		{"temp column qualified", "SELECT t.temp FROM t", false, false},
		{"temp column comparison", "SELECT * FROM t WHERE temp > 1.5", false, false},
		{"temp_store word", "SELECT temperature FROM t", false, false},

		{"select string vacuum", "SELECT 'VACUUM INTO x'", false, false},
		{"select string comment opener", "SELECT '/*' , 1 -- */", false, false},
		{"line comment vacuum", "-- VACUUM\nSELECT 1", false, false},
		{"create table vacuum", "CREATE TABLE vacuum(a)", false, false},
		{"select", "SELECT 1", true, false},
		{"insert ro (engine handles)", "INSERT INTO t VALUES (1)", true, false},
		{"pragma_table_info function", "SELECT * FROM pragma_table_info('t')", true, false},
		{"empty", "", false, false},
		{"variables", "SELECT :name, @x, $y, ?1, ?, $a::b(c), #z", true, false},
		{"double equals foreign_keys rw", "PRAGMA foreign_keys == 1", false, false},
		{"number with exponent near temp", "SELECT temp FROM t WHERE temp > 1e+5", false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Check(tc.sql, tc.readOnly)
			if !tc.blocked {
				if err != nil {
					t.Fatalf("Check(%q, %v) = %v, want nil", tc.sql, tc.readOnly, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Check(%q, %v) = nil, want BLOCKED", tc.sql, tc.readOnly)
			}
			var ee *engine.Error
			if !errors.As(err, &ee) || ee.Code != "BLOCKED" || ee.Message == "" {
				t.Fatalf("Check(%q) = %#v, want *engine.Error BLOCKED", tc.sql, err)
			}
		})
	}
}

func TestCheckFTSCandidates(t *testing.T) {
	trigger := "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO ft(ft) VALUES('rebuild'); END"
	tests := []struct {
		sql  string
		want []string
	}{
		{"INSERT INTO ft(ft) VALUES('rebuild')", []string{"ft"}},
		{"INSERT INTO ft(ft) VALUES('merge')", []string{"ft"}},
		{"INSERT INTO ft(ft) VALUES('optimize')", []string{"ft"}},
		{"INSERT INTO ft(ft) VALUES('integrity-check')", []string{"ft"}},
		{"INSERT INTO ft(ft) VALUES('delete-all')", []string{"ft"}},
		{"INSERT INTO ft(ft, rank) VALUES('rank', 'bm25(10.0)')", []string{"ft"}},
		{`INSERT INTO "ft"("FT") VALUES('optimize')`, []string{"ft"}},
		{"INSERT INTO [Ft](`fT`) VALUES('optimize')", []string{"Ft"}},
		{"INSERT INTO main.ft(ft) VALUES('merge')", []string{"ft"}},
		{"REPLACE INTO ft(ft) VALUES('rebuild')", []string{"ft"}},
		{"INSERT OR IGNORE INTO ft(ft) VALUES('rebuild')", []string{"ft"}},
		{"WITH c AS (SELECT 1) INSERT INTO ft(ft) SELECT 'rebuild' FROM c", []string{"ft"}},
		{"INSERT INTO ft AS x(ft) VALUES('rebuild')", []string{"ft"}},
		{"INSERT INTO main.ft AS x(ft) VALUES('rebuild')", []string{"ft"}},
		{"INSERT INTO ft x(ft) VALUES('rebuild')", []string{"ft"}},
		// FTS5 treats a non-NULL value in the table-named column as a
		// command wherever that column is in the list.
		{"INSERT INTO ft(rank, ft) VALUES('bm25(10.0)', 'rank')", []string{"ft"}},
		{"INSERT INTO ft(a, ft) VALUES('x', 'optimize')", []string{"ft"}},
		{"INSERT \vINTO \vft(ft) VALUES('rebuild')", []string{"ft"}},
		{trigger, []string{"ft"}},
		{"INSERT INTO ft(a, b) VALUES('x', 'y')", nil},
		{"INSERT INTO ft VALUES('x', 'y')", nil},
		{"INSERT INTO ft VALUES('ft', 'y')", nil},
		{"INSERT INTO ft SELECT ft FROM g", nil},
		{"INSERT INTO ft(a) SELECT ft FROM ft2", nil},
		{"SELECT 'INSERT INTO ft(ft) VALUES(1)'", nil},
		{"SELECT 1 -- INSERT INTO ft(ft) VALUES(1)", nil},
	}
	for _, tt := range tests {
		res, err := Check(tt.sql, false)
		if err != nil {
			t.Errorf("Check(%q) = %v, want nil", tt.sql, err)
			continue
		}
		if !slices.Equal(res.FTSCandidates, tt.want) {
			t.Errorf("Check(%q).FTSCandidates = %q, want %q", tt.sql, res.FTSCandidates, tt.want)
		}
	}
}

func TestIsFTS5Schema(t *testing.T) {
	tests := []struct {
		sql  string
		want bool
	}{
		{"CREATE VIRTUAL TABLE ft USING fts5(a, b)", true},
		{`CREATE VIRTUAL TABLE "ft" USING FTS5(a)`, true},
		{"CREATE VIRTUAL TABLE main.ft USING \"fts5\"(a)", true},
		{"create virtual table ft using Fts5", true},
		// SQLite stores the text after the name as written.
		{"CREATE VIRTUAL TABLE ft /*c*/ USING [fts5] (a)", true},
		{"CREATE VIRTUAL TABLE IF NOT EXISTS ft USING fts5(a)", true},
		// A virtual table whose module cannot be identified counts as fts5.
		{"CREATE VIRTUAL TABLE ft", true},
		{"CREATE VIRTUAL TABLE ft USING (a)", true},
		{"CREATE VIRTUAL TABLE ft(a)", true},
		{"CREATE VIEW ft AS SELECT 1 AS ft", false},
		{"CREATE VIRTUAL TABLE ft USING fts5vocab(ft, row)", false},
		{"CREATE TABLE ft(ft)", false},
		{"CREATE TABLE fts5(a)", false},
		{"", false},
	}
	for _, tt := range tests {
		if got := IsFTS5Schema(tt.sql); got != tt.want {
			t.Errorf("IsFTS5Schema(%q) = %v, want %v", tt.sql, got, tt.want)
		}
	}
}

func TestCheckNewTable(t *testing.T) {
	tests := []struct{ sql, want string }{
		{"CREATE VIRTUAL TABLE ft USING fts5(a)", "ft"},
		{`create virtual table if not exists main."Ft" using fts5(a)`, "Ft"},
		{"EXPLAIN CREATE VIRTUAL TABLE ft USING fts5(a)", "ft"},
		{"ALTER TABLE x RENAME TO ft", "ft"},
		{"ALTER TABLE main.x RENAME TO [ft];", "ft"},
		{"ALTER TABLE x RENAME a TO ft", ""},
		{"ALTER TABLE x RENAME COLUMN a TO ft", ""},
		{"ALTER TABLE x RENAME to TO ft", ""},
		{"ALTER TABLE x ADD COLUMN ft", ""},
		{"CREATE TABLE ft(a)", ""},
		{"SELECT 1", ""},
	}
	for _, tt := range tests {
		res, err := Check(tt.sql, false)
		if err != nil {
			t.Errorf("Check(%q) = %v, want nil", tt.sql, err)
			continue
		}
		if res.NewTable != tt.want {
			t.Errorf("Check(%q).NewTable = %q, want %q", tt.sql, res.NewTable, tt.want)
		}
	}
}

func TestFTSCandidatesOfStoredTrigger(t *testing.T) {
	sql := "CREATE TRIGGER tr AFTER INSERT ON base BEGIN INSERT INTO ft(ft) VALUES('optimize'); SELECT 1; INSERT INTO g(a) VALUES(1); END"
	if got := FTSCandidates(sql); !slices.Equal(got, []string{"ft"}) {
		t.Fatalf("FTSCandidates = %q, want [ft]", got)
	}
}

func TestChangesConnection(t *testing.T) {
	tests := []struct {
		sql  string
		want bool
	}{
		{"PRAGMA foreign_keys = 1", true},
		{"pragma main.defer_foreign_keys=ON", true},
		{"PRAGMA foreign_keys(1)", true},
		{"EXPLAIN PRAGMA foreign_keys = 1", true},
		{"; PRAGMA \"foreign_keys\" = 0", true},
		{"PRAGMA foreign_keys == 0", true},
		{"\xEF\xBB\xBFPRAGMA foreign_keys = 0", true},
		{"PRAGMA foreign_keys", false},
		{"PRAGMA user_version = 3", false},
		{"SELECT 1", false},
		{"PRAGMA table_info(t)", false},
	}
	for _, tt := range tests {
		if got := ChangesConnection(tt.sql); got != tt.want {
			t.Errorf("ChangesConnection(%q) = %v, want %v", tt.sql, got, tt.want)
		}
	}
}

func TestAllowlistHelpers(t *testing.T) {
	for _, tc := range []struct {
		name             string
		hasArg, readOnly bool
		want             bool
	}{
		{"table_info", true, true, true},
		{"user_version", true, false, true},
		{"user_version", true, true, false},
		{"writable_schema", true, false, false},
		{"database_list", false, false, false},
	} {
		if got := PragmaAllowed(tc.name, tc.hasArg, tc.readOnly); got != tc.want {
			t.Errorf("PragmaAllowed(%q, %v, %v) = %v, want %v", tc.name, tc.hasArg, tc.readOnly, got, tc.want)
		}
	}
	if !PragmaFuncAllowed("TABLE_INFO") {
		t.Error(`PragmaFuncAllowed("TABLE_INFO") = false, want true`)
	}
	if PragmaFuncAllowed("database_list") {
		t.Error(`PragmaFuncAllowed("database_list") = true, want false`)
	}
}

func TestBlockedMessageClipsIdentifiers(t *testing.T) {
	long := strings.Repeat("x", 100000)
	for _, sql := range []string{
		"PRAGMA " + long,
		"PRAGMA " + long + " = 1",
		"PRAGMA " + long + " foo",
		"SELECT * FROM pragma_" + long + "()",
	} {
		_, err := Check(sql, false)
		var ee *engine.Error
		if !errors.As(err, &ee) || ee.Code != "BLOCKED" {
			t.Fatalf("%.40s: %v", sql, err)
		}
		if len(ee.Message) > 400 || !strings.Contains(ee.Message, "…") {
			t.Fatalf("%.40s: message of %d bytes", sql, len(ee.Message))
		}
	}
}
