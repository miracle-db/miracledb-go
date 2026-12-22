package miracledb

// Tests unit pour les helpers Temporal MVCC (= helpers
// format-only, pas besoin de serveur).

import (
	"strings"
	"testing"
	"time"
)

func TestAsOfClauseProducesValidSQL(t *testing.T) {
	// Cas standard : timestamp UTC fixe → clause SQL exacte.
	ts := time.Date(2026, 5, 21, 14, 30, 45, 123456000, time.UTC)
	got := AsOfClause(ts)
	want := "FOR SYSTEM_TIME AS OF '2026-05-21T14:30:45.123456Z'"
	if got != want {
		t.Errorf("AsOfClause = %q, want %q", got, want)
	}
}

func TestAsOfClauseConvertsToUTC(t *testing.T) {
	// Si l'utilisateur passe un Time en local TZ, on convertit en
	// UTC avant formatage (= MDB stocke UTC implicite).
	// time.FixedZone au lieu de
	// LoadLocation("Europe/Paris") : ce dernier dépend de la base tz
	// système qui peut manquer sur des CI minimaux (= docker scratch,
	// alpine sans tzdata). FixedZone est déterministe et 100 % in-
	// memory, le test couvre la conversion sans dépendance externe.
	cest := time.FixedZone("CEST", 2*3600)
	ts := time.Date(2026, 5, 21, 16, 30, 0, 0, cest) // = 14:30 UTC
	got := AsOfClause(ts)
	// Le résultat doit contenir 14:30 (= UTC), pas 16:30 (= local).
	if !strings.Contains(got, "14:30:00") {
		t.Errorf("AsOfClause should convert to UTC; got %q", got)
	}
	if strings.Contains(got, "16:30:00") {
		t.Errorf("AsOfClause should not leak local TZ; got %q", got)
	}
}

func TestAsOfClauseHandlesZeroSubsecond(t *testing.T) {
	// Pas de fractionnel → format omet les zéros (`%09f` style),
	// pour rester compact et compatible PG.
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := AsOfClause(ts)
	want := "FOR SYSTEM_TIME AS OF '2026-01-01T00:00:00Z'"
	if got != want {
		t.Errorf("AsOfClause = %q, want %q", got, want)
	}
}

func TestBetweenClauseProducesValidSQL(t *testing.T) {
	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	got := BetweenClause(t1, t2)
	want := "FOR SYSTEM_TIME BETWEEN '2026-01-01T00:00:00Z' AND '2026-02-01T00:00:00Z'"
	if got != want {
		t.Errorf("BetweenClause = %q, want %q", got, want)
	}
}

func TestBetweenClausePreservesArgOrder(t *testing.T) {
	// La clause doit respecter l'ordre `from AND to` même si
	// from > to (= validation serveur side, on est juste un formatter).
	t1 := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := BetweenClause(t1, t2)
	if !strings.Contains(got, "'2026-12-31T00:00:00Z' AND '2026-01-01T00:00:00Z'") {
		t.Errorf("BetweenClause should preserve arg order even when inverted; got %q", got)
	}
}

func TestBetweenClauseConvertsBothBoundsToUTC(t *testing.T) {
	// FixedZone au lieu de LoadLocation
	// pour rester déterministe sans dépendre de tzdata système.
	cest := time.FixedZone("CEST", 2*3600)
	// Les deux dates en été Paris → décalage +2 → soustraire 2h.
	t1 := time.Date(2026, 6, 1, 10, 0, 0, 0, cest) // = 08:00 UTC
	t2 := time.Date(2026, 6, 1, 18, 0, 0, 0, cest) // = 16:00 UTC
	got := BetweenClause(t1, t2)
	if !strings.Contains(got, "08:00:00") || !strings.Contains(got, "16:00:00") {
		t.Errorf("BetweenClause should convert both bounds to UTC; got %q", got)
	}
}

// Tests pour RevertSQL.

func TestRevertSQLWithoutActor(t *testing.T) {
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	got, err := RevertSQL("wallets", from, to, nil)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	want := "REVERT FROM wallets BETWEEN '2026-01-01T00:00:00Z' AND '2026-01-01T01:00:00Z'"
	if got != want {
		t.Errorf("RevertSQL = %q, want %q", got, want)
	}
}

func TestRevertSQLWithActor(t *testing.T) {
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	actor := "admin@example.com"
	got, err := RevertSQL("wallets", from, to, &actor)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	want := "REVERT FROM wallets WHERE actor = 'admin@example.com' " +
		"BETWEEN '2026-01-01T00:00:00Z' AND '2026-01-01T01:00:00Z'"
	if got != want {
		t.Errorf("RevertSQL = %q, want %q", got, want)
	}
}

func TestRevertSQLDoublesQuotesInActor(t *testing.T) {
	// Garde-fou injection : `'` literal dans actor doit être doublé.
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	actor := "O'Brien"
	got, err := RevertSQL("wallets", from, to, &actor)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if !strings.Contains(got, "WHERE actor = 'O''Brien'") {
		t.Errorf("actor quote should be doubled; got %q", got)
	}
}

func TestRevertSQLRejectsInvalidEntity(t *testing.T) {
	// Garde-fou injection via entity name : doit refuser tout ce qui
	// n'est pas un ident SQL standard.
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	for _, bad := range []string{
		"wallets; DROP TABLE x",
		"my-table",
		"123start",
		"",
		`"quoted"`,
		"name with space",
	} {
		_, err := RevertSQL(bad, from, to, nil)
		if err == nil {
			t.Errorf("entity %q should be rejected", bad)
		}
	}
}

func TestRevertSQLConvertsTimestampsToUTC(t *testing.T) {
	// Cohérent avec AsOf/Between : conversion UTC explicite.
	cest := time.FixedZone("CEST", 2*3600)
	from := time.Date(2026, 6, 1, 10, 0, 0, 0, cest) // = 08:00 UTC
	to := time.Date(2026, 6, 1, 18, 0, 0, 0, cest)   // = 16:00 UTC
	got, err := RevertSQL("wallets", from, to, nil)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if !strings.Contains(got, "08:00:00") || !strings.Contains(got, "16:00:00") {
		t.Errorf("timestamps should be UTC; got %q", got)
	}
}

func TestAsOfClauseIsComposableInSQL(t *testing.T) {
	// Test d'intégration : la clause se compose proprement dans un
	// SELECT typique sans casser la syntaxe.
	ts := time.Date(2026, 5, 21, 0, 0, 0, 0, time.UTC)
	sql := "SELECT * FROM customers " + AsOfClause(ts) + " WHERE id = $1"
	want := "SELECT * FROM customers FOR SYSTEM_TIME AS OF '2026-05-21T00:00:00Z' WHERE id = $1"
	if sql != want {
		t.Errorf("composed SQL = %q, want %q", sql, want)
	}
}
