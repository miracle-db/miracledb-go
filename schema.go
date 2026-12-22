package miracledb

// Découverte de schéma par `SHOW ENTITIES` et `SHOW FIELDS [FROM <entity>]`.
//
// Pré-requis : serveur MiracleDB (support des commandes
// `SHOW ...`). Contre un serveur antérieur, ces méthodes retournent
// l'erreur SQL du serveur.

import (
	"context"
	"fmt"
)

// SchemaEntity — une entité du schéma (= ligne de `SHOW ENTITIES`).
type SchemaEntity struct {
	Entity       string
	Fields       int64
	PrimaryKey   string
	TenantScoped bool
}

// SchemaField — un champ d'entité (= ligne de `SHOW FIELDS`).
type SchemaField struct {
	Entity   string
	Field    string
	Type     string
	Required bool
	Primary  bool
	Unique   bool
}

// SchemaEntities liste les entités du schéma via `SHOW ENTITIES`.
// En mode auth non-anonyme, le serveur filtre aux entités lisibles.
func (c *Client) SchemaEntities(ctx context.Context) ([]SchemaEntity, error) {
	res, err := c.Query(ctx, "SHOW ENTITIES")
	if err != nil {
		return nil, err
	}
	return parseSchemaEntities(res.Rows), nil
}

// SchemaFields liste les champs d'une entité via `SHOW FIELDS FROM
// <entity>`. Si `entity` est vide, liste les champs de toutes les
// entités via `SHOW FIELDS`. Le nom d'entité est validé (= ident SQL)
// pour éviter toute injection ; un nom invalide retourne une erreur
// sans round-trip serveur.
func (c *Client) SchemaFields(ctx context.Context, entity string) ([]SchemaField, error) {
	sql := "SHOW FIELDS"
	if entity != "" {
		if !identRegex.MatchString(entity) {
			return nil, fmt.Errorf(
				"invalid entity name %q (must match [A-Za-z_][A-Za-z0-9_]*)",
				entity,
			)
		}
		sql = "SHOW FIELDS FROM " + entity
	}
	res, err := c.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	return parseSchemaFields(res.Rows), nil
}

// FindField retourne le champ `field` de `entity`, ou `nil` s'il
// n'existe pas (= helper de confort au-dessus de SchemaFields).
func (c *Client) FindField(ctx context.Context, entity, field string) (*SchemaField, error) {
	fields, err := c.SchemaFields(ctx, entity)
	if err != nil {
		return nil, err
	}
	for i := range fields {
		if fields[i].Field == field {
			return &fields[i], nil
		}
	}
	return nil, nil
}

// ---------------------------------------------------------------------------
// Parsing des rows (= pur, testable sans serveur)
// ---------------------------------------------------------------------------

func parseSchemaEntities(rows []map[string]any) []SchemaEntity {
	out := make([]SchemaEntity, 0, len(rows))
	for _, row := range rows {
		out = append(out, SchemaEntity{
			Entity:       rowString(row, "entity"),
			Fields:       rowInt64(row, "fields"),
			PrimaryKey:   rowString(row, "primary_key"),
			TenantScoped: rowBool(row, "tenant_scoped"),
		})
	}
	return out
}

func parseSchemaFields(rows []map[string]any) []SchemaField {
	out := make([]SchemaField, 0, len(rows))
	for _, row := range rows {
		out = append(out, SchemaField{
			Entity:   rowString(row, "entity"),
			Field:    rowString(row, "field"),
			Type:     rowString(row, "type"),
			Required: rowBool(row, "required"),
			Primary:  rowBool(row, "primary"),
			Unique:   rowBool(row, "unique"),
		})
	}
	return out
}

// rowString extrait une valeur string d'une row pgx (= "" si absente
// ou d'un autre type).
func rowString(row map[string]any, key string) string {
	if v, ok := row[key].(string); ok {
		return v
	}
	return ""
}

// rowInt64 extrait une valeur int64 — pgx peut renvoyer int8 PG comme
// int64, mais on tolère les variantes int32/int par robustesse.
func rowInt64(row map[string]any, key string) int64 {
	switch v := row[key].(type) {
	case int64:
		return v
	case int32:
		return int64(v)
	case int:
		return int64(v)
	default:
		return 0
	}
}

// rowBool extrait une valeur bool (= false si absente ou autre type).
func rowBool(row map[string]any, key string) bool {
	if v, ok := row[key].(bool); ok {
		return v
	}
	return false
}

// DescribeEntity returns the SHOW ENTITIES row of entity, or nil with no
// error when the user can read no entity of that name. The name is validated
// like SchemaFields before any SQL is sent.
func (c *Client) DescribeEntity(ctx context.Context, entity string) (*SchemaEntity, error) {
	return describeEntity(ctx, c, entity)
}

// FindFields returns every field named field across the readable entities
// (SHOW FIELDS), in server order; an empty slice when none.
func (c *Client) FindFields(ctx context.Context, field string) ([]SchemaField, error) {
	return findFields(ctx, c, field)
}

// DescribeEntity is Client.DescribeEntity on a pooled connection.
func (p *Pool) DescribeEntity(ctx context.Context, entity string) (*SchemaEntity, error) {
	return describeEntity(ctx, p, entity)
}

// FindFields is Client.FindFields on a pooled connection.
func (p *Pool) FindFields(ctx context.Context, field string) ([]SchemaField, error) {
	return findFields(ctx, p, field)
}

func describeEntity(ctx context.Context, executor builderQueryer, entity string) (*SchemaEntity, error) {
	if !identRegex.MatchString(entity) {
		return nil, fmt.Errorf(
			"invalid entity name %q (must match [A-Za-z_][A-Za-z0-9_]*)",
			entity,
		)
	}
	res, err := executor.Query(ctx, "SHOW ENTITIES")
	if err != nil {
		return nil, err
	}
	for _, e := range parseSchemaEntities(res.Rows) {
		if e.Entity == entity {
			found := e
			return &found, nil
		}
	}
	return nil, nil
}

func findFields(ctx context.Context, executor builderQueryer, field string) ([]SchemaField, error) {
	res, err := executor.Query(ctx, "SHOW FIELDS")
	if err != nil {
		return nil, err
	}
	out := []SchemaField{}
	for _, f := range parseSchemaFields(res.Rows) {
		if f.Field == field {
			out = append(out, f)
		}
	}
	return out, nil
}
