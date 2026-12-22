// Package miracledb is the official Go SDK for MiracleDB.
//
// Documentation: https://miracledb.app/docs/en/sdk-go
package miracledb

import "fmt"

// ConnectionConfig — configuration de connexion à un serveur
// MiracleDB. Soit via ConnectionString (= URI postgresql://),
// soit via champs individuels. Si les deux sont fournis,
// ConnectionString gagne, sauf StatementTimeoutMillis positif appliqué
// explicitement après connexion.
type ConnectionConfig struct {
	// URI de connexion au format `postgresql://user:pass@host:port/db`.
	ConnectionString string
	Host             string
	Port             uint16
	User             string
	Password         string
	Database         string
	// SSLMode — valeurs libpq : "disable", "prefer" (défaut),
	// "require", "verify-ca", "verify-full".
	SSLMode string
	// SSLRootCert is the PEM file of the certificate authorities to trust,
	// for a server whose certificate is not signed by a public authority.
	// Ignored, like every field but Protocol and the timeouts, when
	// ConnectionString is set: use its sslrootcert parameter.
	SSLRootCert string
	// ConnectionTimeoutSeconds — timeout d'établissement de
	// connexion. Défaut : 10s.
	ConnectionTimeoutSeconds int
	// StatementTimeoutMillis — timeout par requête
	// en ms, appliqué par SET après connexion et avant utilisation, sur
	// chaque connexion physique du client ou du pool. Positif : override
	// explicite des options DSN/serveur ; zéro : aucune override ; négatif
	// refusé avant connexion. Les autres options DSN sont conservées. C'est le
	// statement_timeout côté serveur (= défense en profondeur,
	// cohérent avec le flag CLI miracledbd --statement-timeout-ms).
	// Si dépassé, la query retourne SQLSTATE 57014 query_canceled.
	StatementTimeoutMillis int
	// Protocol — wire protocol. "" or "postgres": PostgreSQL protocol
	// (pgx), port 5432. "native": MiracleDB native protocol (`miracledb
	// serve --native-port`), port 7777 by default (or MDB_NATIVE_PORT).
	// Same API and same row values either way (pgx's types: time.Time,
	// pgtype.Numeric, [16]byte UUIDs…), errors with the same SQLSTATE.
	// Native specifics: one statement per call (no `;`-separated scripts),
	// no COPY, no PostgreSQL catalog queries; outside loopback the server
	// requires TLS (SSLMode with libpq/pgx meaning, ALPN miracledb/1);
	// SCRAM is bound to the server certificate (SCRAM-SHA-256-PLUS)
	// whenever offered, unless channel_binding=disable in the DSN.
	// Prepared statements are re-planned on each execution.
	Protocol string
}

func (config ConnectionConfig) native() (bool, error) {
	switch config.Protocol {
	case "", "postgres":
		return false, nil
	case "native":
		return true, nil
	}
	return false, &Error{Message: `Protocol must be "postgres" or "native"`}
}

// QueryResult — résultat d'une query SELECT/INSERT/UPDATE/DELETE/EXPLAIN.
type QueryResult struct {
	// Rows — lignes retournées (vide pour les statements sans output).
	// Chaque ligne est un map[string]any avec les colonnes comme clés.
	Rows []map[string]any
	// RowCount — count renvoyé par pgx pour la commande exécutée
	// (= `pgconn.CommandTag.RowsAffected()`). Pour
	// INSERT/UPDATE/DELETE c'est le nombre de lignes affectées, pour
	// SELECT c'est le nombre de lignes retournées. Pour les commandes
	// sans count (= ex CREATE, BEGIN), pgx retourne 0.
	RowCount int64
	// Command — nom du command PostgreSQL ("SELECT", "INSERT",
	// "UPDATE", "DELETE", "EXPLAIN"...). C'est uniquement le verb,
	// sans le `<oid> <count>` suffix que le wire pgwire envoie après
	// (= le count est dans RowCount).
	Command string
	// Fields — métadonnée des colonnes (nom + type OID).
	Fields []FieldInfo
}

// FieldInfo — métadonnée d'une colonne dans QueryResult.
type FieldInfo struct {
	Name string
	// TypeOID — OID PostgreSQL du type (= ex 25 = text, 20 = int8,
	// 16 = bool).
	TypeOID uint32
}

// Error — erreur typée renvoyée par les méthodes du client. Wrappe
// les *pgconn.PgError + nos propres erreurs (connexion, parse).
// Les apps peuvent matcher sur Code (= SQLSTATE PostgreSQL standard).
//
// Server errors carry the fields of docs/guide/sdk-errors-notify-copy.md:
// Code (SQLSTATE), ServerMessage, Detail, Hint, Severity, Retryable and,
// when the server sends them, Constraint, Table and Column. A field the
// server did not send is the empty string. Errors raised by the SDK itself
// (configuration, closed client, validation) leave them empty, except the
// COPY calls on the native protocol (Code "0A000").
type Error struct {
	Message       string
	Code          string // SQLSTATE PG (= "42P01", "57014", etc.) ou "" si erreur client.
	ServerMessage string // Message brut côté serveur.
	// Detail and Hint are the server's optional detail and hint lines.
	Detail string
	Hint   string
	// Severity is the server's severity ("ERROR", "FATAL", …).
	Severity string
	// Retryable reports a failure that may succeed if the whole operation
	// is run again: SQLSTATE 40001, 40P01, 55P03, 57014 raised by a
	// statement timeout, 53300 and 53400. On the native protocol it is the
	// value sent by the server in its ERROR frame.
	Retryable bool
	// Constraint, Table and Column name the object of a constraint error
	// when the server sends them (PostgreSQL protocol fields n, t, c).
	Constraint string
	Table      string
	Column     string
	cause      error
}

// SQLState returns the error's SQLSTATE (Code), "" for an SDK-side error.
func (e *Error) SQLState() string {
	return e.Code
}

// Error implémente l'interface error.
func (e *Error) Error() string {
	return e.Message
}

// Unwrap permet errors.Is/errors.As via la cause sous-jacente.
func (e *Error) Unwrap() error {
	return e.cause
}

// newConfigError hides driver parsing details that can include a complete DSN.
// The original cause remains available via Unwrap for explicit diagnostics.
func newConfigError(context string, cause error) *Error {
	return &Error{
		Message: context + ": invalid connection configuration",
		cause:   cause,
	}
}

// newError construit une *Error avec contexte + cause.
func newError(context string, cause error) *Error {
	return &Error{
		Message: fmt.Sprintf("%s: %v", context, cause),
		cause:   cause,
	}
}
