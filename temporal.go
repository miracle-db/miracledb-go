package miracledb

// Helpers Temporal MVCC pour le SDK Go.
//
// MiracleDB exposes le Temporal MVCC niveau 1 via la
// syntaxe SQL `FOR SYSTEM_TIME AS OF '<ts>'` et `FOR SYSTEM_TIME
// BETWEEN '<from>' AND '<to>'`. Ces helpers produisent juste la
// chaîne SQL correspondante — pas de magie d'injection, pas de
// builder lourd. L'utilisateur compose son SELECT lui-même :
//
//	sql := "SELECT * FROM customers " +
//	    miracledb.AsOfClause(time.Now().Add(-24*time.Hour)) +
//	    " WHERE id = $1"
//	res, err := db.Query(ctx, sql, "c-001")
//
// Pourquoi format-only plutôt que méthode `db.QueryAsOf(...)` qui
// injecterait la clause automatiquement :
//   - L'injection demanderait de parser le SQL pour trouver le `FROM
//     <table>` (fragile sur les JOINs, subqueries, CTEs).
//   - Le format-only est trivial à tester unitairement (= pure fn).
//   - L'utilisateur garde le contrôle total du SQL.
//   - Pattern cohérent avec le SDK PHP (= mais sans le QueryBuilder
//     fluent, qui demanderait beaucoup plus de code côté Go).
//
// Format de timestamp : ISO 8601 RFC 3339 en UTC. Toute `time.Time`
// non-UTC est convertie via `.UTC()` avant formatage — MiracleDB
// stocke en UTC implicite.
//
// précision : le format produit jusqu'à 6
// chiffres fractionnels (µs), mais la **résolution effective côté
// serveur est la milliseconde** (HLC.physical_ms). Le serveur tronque
// silencieusement les sous-ms à la lecture. Le formatter accepte donc
// du µs en entrée pour ne pas perdre l'info côté wire/log, mais le
// caller ne doit pas s'attendre à une discrimination < 1 ms.

import (
	"fmt"
	"regexp"
	"strings"
	"time"
)

// temporalTimestampLayout — format ISO 8601 RFC 3339 avec
// fractionnel µs (jusqu'à 6 chiffres ; `9` = zéros tronqués). Le
// serveur MDB tronque à la ms après parsing (= cf. note ci-dessus
// sur la résolution HLC).
const temporalTimestampLayout = "2006-01-02T15:04:05.999999Z07:00"

// AsOfClause produit la clause SQL `FOR SYSTEM_TIME AS OF '<ts>'`
// à insérer après `FROM <table>` dans un SELECT.
//
// Le timestamp est converti en UTC avant formatage (= MiracleDB
// stocke en UTC implicite). Format produit : ISO 8601 RFC 3339,
// précision microseconde.
//
// Exemple :
//
//	sql := "SELECT * FROM customers " +
//	    miracledb.AsOfClause(time.Now().Add(-24*time.Hour)) +
//	    " WHERE id = $1"
//	res, err := db.Query(ctx, sql, "c-001")
func AsOfClause(t time.Time) string {
	return fmt.Sprintf("FOR SYSTEM_TIME AS OF '%s'", t.UTC().Format(temporalTimestampLayout))
}

// BetweenClause produit la clause SQL `FOR SYSTEM_TIME BETWEEN
// '<from>' AND '<to>'` à insérer après `FROM <table>` dans un SELECT.
// Retourne toutes les versions tombant dans la fenêtre `[from, to]`
// (inclusif côté serveur). Une row peut apparaître N fois si elle a
// N versions dans la fenêtre.
//
// Les deux timestamps sont convertis en UTC avant formatage.
//
// Exemple :
//
//	t2 := time.Now()
//	t1 := t2.Add(-7 * 24 * time.Hour)
//	sql := "SELECT * FROM customers " +
//	    miracledb.BetweenClause(t1, t2) +
//	    " WHERE id = $1 ORDER BY id"
//	versions, err := db.Query(ctx, sql, "c-001")
func BetweenClause(from, to time.Time) string {
	return fmt.Sprintf(
		"FOR SYSTEM_TIME BETWEEN '%s' AND '%s'",
		from.UTC().Format(temporalTimestampLayout),
		to.UTC().Format(temporalTimestampLayout),
	)
}

// identRegex — pattern d'un identifier SQL standard : commence par
// lettre ou underscore, suivi de lettres/digits/underscores. C'est ce
// que le parser REVERT côté serveur attend pour le nom d'entité
// (= pas de quoting permis, juste un bare ident).
var identRegex = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// RevertSQL produit la commande SQL `REVERT FROM <entity> [WHERE
// actor = '<v>'] BETWEEN '<from>' AND '<to>'` (= rollback applicatif
// MiracleDB). À exécuter via `db.Exec(ctx, sql)`.
//
// pourquoi `RevertSQL` et pas `db.Revert(...)` direct :
// rester cohérent avec `AsOfClause` / `BetweenClause` (= helpers
// format-only, pas d'I/O). L'utilisateur garde le contrôle du
// contexte d'exécution (transaction, statement_timeout, etc.).
//
// Le nom d'entité est validé contre `[A-Za-z_][A-Za-z0-9_]*` ; un
// nom invalide retourne une erreur. Si `actor` est non-nil, il est
// inséré dans une clause `WHERE actor = '<v>'` avec quoting standard
// PG (= `'` internes doublés).
//
// Les timestamps sont convertis en UTC ISO 8601 avec précision µs
// (= tronquée à la ms côté serveur, cf. note sur la résolution HLC).
//
// Exemple :
//
//	from := time.Now().Add(-2 * time.Hour)
//	to := time.Now().Add(-1 * time.Hour)
//	actor := "admin@example.com"
//	sql, err := miracledb.RevertSQL("wallets", from, to, &actor)
//	if err != nil { return err }
//	if _, err := db.Exec(ctx, sql); err != nil { return err }
func RevertSQL(entity string, from, to time.Time, actor *string) (string, error) {
	if !identRegex.MatchString(entity) {
		return "", fmt.Errorf(
			"invalid REVERT entity name %q (must match [A-Za-z_][A-Za-z0-9_]*)",
			entity,
		)
	}
	fromIso := from.UTC().Format(temporalTimestampLayout)
	toIso := to.UTC().Format(temporalTimestampLayout)
	if actor == nil {
		return fmt.Sprintf(
			"REVERT FROM %s BETWEEN '%s' AND '%s'",
			entity, fromIso, toIso,
		), nil
	}
	// Quote SQL standard PG : entoure de `'` + double les `'` internes.
	escaped := strings.ReplaceAll(*actor, "'", "''")
	return fmt.Sprintf(
		"REVERT FROM %s WHERE actor = '%s' BETWEEN '%s' AND '%s'",
		entity, escaped, fromIso, toIso,
	), nil
}
