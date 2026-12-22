package miracledb

import "testing"

func TestTransactionSQLPolicyRefusesControlStatements(t *testing.T) {
	for _, sql := range []string{
		"COMMIT", "commit work", "ROLLBACK", " -- c\n BEGIN", "/* x */ END", "SAVEPOINT a",
		"RELEASE SAVEPOINT a", "START TRANSACTION", "PREPARE TRANSACTION 'x'",
		"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
		"SET LOCAL transaction_isolation = 'serializable'",
		"SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY", "RESET ALL", "ABORT",
		"UPDATE t SET a = 1; COMMIT", "SELECT 1;",
	} {
		if transactionSQLRefusal(sql) == "" {
			t.Errorf("%q should be refused", sql)
		}
	}
}

func TestTransactionSQLPolicyAcceptsApplicationSQL(t *testing.T) {
	for _, sql := range []string{
		"SELECT 'COMMIT; ROLLBACK'", "INSERT INTO t (a) VALUES ($1)",
		"UPDATE t SET note = 'it''s; fine'", "SELECT $$;COMMIT;$$", "-- COMMIT\nSELECT 1",
		`SELECT "commit" FROM t`, "SET search_path = public", "SELECT pg_advisory_xact_lock(1)",
		"SELECT $tag$ é ; $tag$",
	} {
		if reason := transactionSQLRefusal(sql); reason != "" {
			t.Errorf("%q refused: %s", sql, reason)
		}
	}
}
