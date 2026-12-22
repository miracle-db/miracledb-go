package miracledb

import (
	"context"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
)

const maxBuilderRowCount = int(^uint32(0) >> 1)

var (
	errInvalidBuilderIdentifier = &Error{Message: "miracledb: identifier must match [a-z_][a-z0-9_]*"}
	errInvalidBuilderOperator   = &Error{Message: "miracledb: unsupported comparison operator"}
	errInvalidBuilderDirection  = &Error{Message: "miracledb: order direction must be ASC or DESC"}
	errInvalidBuilderRowCount   = &Error{Message: "miracledb: limit and offset must be nonnegative 32-bit integers"}
	errNilBuilderContext        = &Error{Message: "miracledb: query context must not be nil"}
	errEmptyBuilderValues       = &Error{Message: "miracledb: mutation values must not be empty"}
	errUnsafeBuilderMutation    = &Error{Message: "miracledb: update and delete require filters or AllRows"}
	errMutationBuilderClauses   = &Error{Message: "miracledb: mutation does not accept distinct, projection, aggregate, grouping, having, ordering, limit, or offset"}
	errInsertBuilderClauses     = &Error{Message: "miracledb: insert does not accept filters or AllRows"}
	errBuilderExecutor          = &Error{Message: "miracledb: query executor is unavailable"}
	errInvalidBuilderTimestamp  = &Error{Message: "miracledb: temporal timestamp must be a valid UTC instant in years 1970..9999"}
	errConflictingTemporal      = &Error{Message: "miracledb: builder accepts exactly one temporal clause"}
	errInvalidHistoryRange      = &Error{Message: "miracledb: history start must not be after end"}
	errTemporalBuilderMutation  = &Error{Message: "miracledb: temporal builders are read-only"}
	errInvalidBuilderAggregate  = &Error{Message: "miracledb: aggregate function must be COUNT, SUM, AVG, MIN, or MAX"}
	errInvalidBuilderGrouping   = &Error{Message: "miracledb: group by requires unique columns"}
	errInvalidBuilderHaving     = &Error{Message: "miracledb: having requires grouping or aggregates and must reference a grouped column or aggregate alias"}
	errInvalidBuilderProjection = &Error{Message: "miracledb: projected columns must be grouped and aggregate aliases must be unique"}
	errFindBuilderClauses       = &Error{Message: "miracledb: find does not accept aggregate, group by, or having clauses"}
	errInvalidBuilderNulls      = &Error{Message: "miracledb: nulls ordering must be FIRST or LAST"}
)

type builderQueryer interface {
	Query(context.Context, string, ...any) (*QueryResult, error)
}

type builderPredicate struct {
	connector string
	column    string
	op        string
	value     any
	isNull    bool
	// jsonPath, when set, compares column #>> ARRAY[jsonPath]::text[].
	jsonPath []string
}

type builderOrder struct {
	column    string
	direction string
	nulls     string
}

type builderAggregate struct {
	function string
	column   string
	alias    string
}

// Builder constructs parameter-bound CRUD statements for one entity.
//
// Every chain method returns an independent value. Values placed in parameter
// maps and slices are shallow-copied structurally; mutable objects stored as
// parameter values remain owned by the caller and must not be mutated while a
// terminal call is executing.
type Builder struct {
	distinct        bool
	findFilterCount int
	executor        builderQueryer
	entity          string
	primaryKey      string
	columns         []string
	aggregates      []builderAggregate
	groups          []string
	predicates      []builderPredicate
	having          []builderPredicate
	orders          []builderOrder
	limit           *int
	offset          *int
	allRows         bool
	temporal        string
	err             error
}

// Entity starts a query for entity. Entity names are strict lowercase ASCII.
func (c *Client) Entity(entity string) Builder { return newBuilder(c, entity) }

// Entity starts a query for entity using a pooled connection at execution.
func (p *Pool) Entity(entity string) Builder { return newBuilder(p, entity) }

// Entity starts a query on this transaction's pinned connection.
func (tx *Transaction) Entity(entity string) Builder { return newBuilder(tx, entity) }

func newBuilder(executor builderQueryer, entity string) Builder {
	b := Builder{executor: executor, entity: entity, primaryKey: "id"}
	if !validBuilderIdentifier(entity) {
		b.err = errInvalidBuilderIdentifier
	}
	return b
}

func validBuilderIdentifier(value string) bool {
	if value == "" || !((value[0] >= 'a' && value[0] <= 'z') || value[0] == '_') {
		return false
	}
	for i := 1; i < len(value); i++ {
		c := value[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

func quoteBuilderIdentifier(value string) string { return `"` + value + `"` }

func (b Builder) clone() Builder {
	b.columns = append([]string(nil), b.columns...)
	b.aggregates = append([]builderAggregate(nil), b.aggregates...)
	b.groups = append([]string(nil), b.groups...)
	b.predicates = append([]builderPredicate(nil), b.predicates...)
	b.having = append([]builderPredicate(nil), b.having...)
	b.orders = append([]builderOrder(nil), b.orders...)
	if b.limit != nil {
		v := *b.limit
		b.limit = &v
	}
	if b.offset != nil {
		v := *b.offset
		b.offset = &v
	}
	return b
}

func (b Builder) fail(err error) Builder {
	b = b.clone()
	if b.err == nil {
		b.err = err
	}
	return b
}

// PrimaryKey selects the identifier used by Find. Default is "id".
func (b Builder) PrimaryKey(column string) Builder {
	b = b.clone()
	if b.err == nil && !validBuilderIdentifier(column) {
		b.err = errInvalidBuilderIdentifier
	} else if b.err == nil {
		b.primaryKey = column
	}
	return b
}

// Select replaces the projected columns. An empty projection is rejected.
func (b Builder) Select(columns ...string) Builder {
	b = b.clone()
	if b.err != nil {
		return b
	}
	if len(columns) == 0 {
		b.err = &Error{Message: "miracledb: select requires at least one column"}
		return b
	}
	for _, column := range columns {
		if !validBuilderIdentifier(column) {
			b.err = errInvalidBuilderIdentifier
			return b
		}
	}
	b.columns = append([]string(nil), columns...)
	return b
}

// Distinct removes duplicate projected rows. Repeated calls are idempotent.
// Distinct builders are read-only, including when AllRows is set.
func (b Builder) Distinct() Builder {
	b = b.clone()
	b.distinct = true
	return b
}

// SelectAgg appends one allowlisted aggregate projection.
func (b Builder) SelectAgg(function, column, alias string) Builder {
	b = b.clone()
	if b.err != nil {
		return b
	}
	function = strings.ToUpper(strings.TrimSpace(function))
	switch function {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
	default:
		b.err = errInvalidBuilderAggregate
		return b
	}
	if (column == "*" && function != "COUNT") || (column != "*" && !validBuilderIdentifier(column)) || !validBuilderIdentifier(alias) {
		b.err = errInvalidBuilderIdentifier
		return b
	}
	b.aggregates = append(b.aggregates, builderAggregate{function: function, column: column, alias: alias})
	return b
}

// GroupBy replaces grouping columns. Columns must be unique identifiers.
func (b Builder) GroupBy(columns ...string) Builder {
	b = b.clone()
	if b.err != nil {
		return b
	}
	if len(columns) == 0 {
		b.err = errInvalidBuilderGrouping
		return b
	}
	seen := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		if !validBuilderIdentifier(column) {
			b.err = errInvalidBuilderIdentifier
			return b
		}
		if _, ok := seen[column]; ok {
			b.err = errInvalidBuilderGrouping
			return b
		}
		seen[column] = struct{}{}
	}
	b.groups = append([]string(nil), columns...)
	return b
}

// Having appends an allowlisted comparison predicate combined with AND.
func (b Builder) Having(column, operator string, value any) Builder {
	b = b.clone()
	if b.err != nil {
		return b
	}
	predicate, err := newBuilderPredicate(column, operator, value)
	if err != nil {
		b.err = err
		return b
	}
	b.having = append(b.having, predicate)
	return b
}

// Where adds an equality predicate. Predicates are combined with AND.
func (b Builder) Where(column string, value any) Builder { return b.WhereOp(column, "=", value) }

// And is an alias for Where and makes conjunction explicit at call sites.
func (b Builder) And(column string, value any) Builder { return b.Where(column, value) }

// WhereOp adds an allowlisted comparison predicate.
func (b Builder) WhereOp(column, operator string, value any) Builder {
	return b.whereConnector(column, operator, value, "AND")
}

// OrWhere adds an equality joined with OR. The first connector is ignored.
func (b Builder) OrWhere(column string, value any) Builder {
	return b.OrWhereOp(column, "=", value)
}

// OrWhereOp adds a bound comparison joined with OR. SQL AND precedence applies.
func (b Builder) OrWhereOp(column, operator string, value any) Builder {
	return b.whereConnector(column, operator, value, "OR")
}

func (b Builder) whereConnector(column, operator string, value any, connector string) Builder {
	b = b.clone()
	if b.err != nil {
		return b
	}
	predicate, err := newBuilderPredicate(column, operator, value)
	if err != nil {
		b.err = err
		return b
	}
	predicate.connector = connector
	b.predicates = append(b.predicates, predicate)
	return b
}

func newBuilderPredicate(column, operator string, value any) (builderPredicate, error) {
	if !validBuilderIdentifier(column) {
		return builderPredicate{}, errInvalidBuilderIdentifier
	}
	op := strings.ToUpper(strings.TrimSpace(operator))
	switch op {
	case "=", "!=", "<>", "<", "<=", ">", ">=", "LIKE", "ILIKE":
	default:
		return builderPredicate{}, errInvalidBuilderOperator
	}
	isNull := isNilBuilderValue(value)
	if isNull && op != "=" && op != "!=" && op != "<>" {
		return builderPredicate{}, errInvalidBuilderOperator
	}
	return builderPredicate{connector: "AND", column: column, op: op, value: value, isNull: isNull}, nil
}

func isNilBuilderValue(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	// A typed nil pointer represents missing scalar value. Nil maps and slices
	// may be encoded by pgx codecs, so preserve them as bound parameters.
	case reflect.Pointer:
		return v.IsNil()
	default:
		return false
	}
}

// OrderBy appends an ASC or DESC ordering term.
func (b Builder) OrderBy(column, direction string) Builder {
	b = b.clone()
	if b.err != nil {
		return b
	}
	if !validBuilderIdentifier(column) {
		b.err = errInvalidBuilderIdentifier
		return b
	}
	direction = strings.ToUpper(strings.TrimSpace(direction))
	if direction != "ASC" && direction != "DESC" {
		b.err = errInvalidBuilderDirection
		return b
	}
	b.orders = append(b.orders, builderOrder{column: column, direction: direction})
	return b
}

// OrderByNulls appends an ordering term with an explicit NULLS FIRST or
// NULLS LAST clause (nulls is case-insensitive). Without it (OrderBy), the
// server places nulls last with ASC and first with DESC.
func (b Builder) OrderByNulls(column, direction, nulls string) Builder {
	normalized := strings.ToUpper(strings.TrimSpace(nulls))
	if normalized != "FIRST" && normalized != "LAST" {
		return b.fail(errInvalidBuilderNulls)
	}
	b = b.OrderBy(column, direction)
	if b.err == nil {
		b.orders[len(b.orders)-1].nulls = normalized
	}
	return b
}

// Limit caps selected rows. Values must fit a signed 32-bit integer.
func (b Builder) Limit(limit int) Builder {
	b = b.clone()
	if b.err == nil && (limit < 0 || limit > maxBuilderRowCount) {
		b.err = errInvalidBuilderRowCount
	} else if b.err == nil {
		b.limit = &limit
	}
	return b
}

// Offset skips selected rows. Values must fit a signed 32-bit integer.
func (b Builder) Offset(offset int) Builder {
	b = b.clone()
	if b.err == nil && (offset < 0 || offset > maxBuilderRowCount) {
		b.err = errInvalidBuilderRowCount
	} else if b.err == nil {
		b.offset = &offset
	}
	return b
}

// AllRows explicitly authorizes an Update or Delete without predicates.
func (b Builder) AllRows() Builder {
	b = b.clone()
	b.allRows = true
	return b
}

// AsOf selects the entity snapshot at t. Timestamp text is captured now in
// UTC; effective server precision is milliseconds. Temporal modes cannot be
// combined or replaced on one builder chain.
func (b Builder) AsOf(t time.Time) Builder {
	b = b.clone()
	if b.err != nil {
		return b
	}
	if b.temporal != "" {
		b.err = errConflictingTemporal
		return b
	}
	formatted, err := builderTimestamp(t)
	if err != nil {
		b.err = err
		return b
	}
	b.temporal = "FOR SYSTEM_TIME AS OF '" + formatted + "'"
	return b
}

// History selects every entity version in inclusive range [from, to]. Bounds
// are captured now in UTC; effective server precision is milliseconds.
func (b Builder) History(from, to time.Time) Builder {
	b = b.clone()
	if b.err != nil {
		return b
	}
	if b.temporal != "" {
		b.err = errConflictingTemporal
		return b
	}
	fromUTC, err := builderTimestamp(from)
	if err != nil {
		b.err = err
		return b
	}
	toUTC, err := builderTimestamp(to)
	if err != nil {
		b.err = err
		return b
	}
	// SQL timestamps use wall time; UTC strips any monotonic-clock readings.
	if from.UTC().After(to.UTC()) {
		b.err = errInvalidHistoryRange
		return b
	}
	b.temporal = "FOR SYSTEM_TIME BETWEEN '" + fromUTC + "' AND '" + toUTC + "'"
	return b
}

// Get executes the SELECT represented by this builder.
func (b Builder) Get(ctx context.Context) (*QueryResult, error) {
	if err := b.terminalError(ctx); err != nil {
		return nil, err
	}
	if err := b.aggregateError(); err != nil {
		return nil, err
	}
	sql, args := b.selectSQL()
	return b.execute(ctx, sql, args)
}

// Plan returns the engine metric/value QueryResult produced by EXPLAIN for the
// exact SELECT represented by this builder. It does not run ANALYZE.
func (b Builder) Plan(ctx context.Context) (*QueryResult, error) {
	if err := b.terminalError(ctx); err != nil {
		return nil, err
	}
	if err := b.aggregateError(); err != nil {
		return nil, err
	}
	sql, args := b.selectSQL()
	return b.execute(ctx, "EXPLAIN "+sql, args)
}

// Find adds a primary-key equality without discarding existing predicates.
// Existing predicates are grouped before AND to prevent OR bypassing the key.
// Projection is retained; ordering and pagination are replaced with LIMIT 1.
func (b Builder) Find(ctx context.Context, value any) (*QueryResult, error) {
	if len(b.aggregates) != 0 || len(b.groups) != 0 || len(b.having) != 0 {
		b = b.fail(errFindBuilderClauses)
	}
	if isNilBuilderValue(value) {
		b = b.fail(&Error{Message: "miracledb: find requires a non-null primary key"})
		return b.Get(ctx)
	}
	b = b.clone()
	b.orders = nil
	b.offset = nil
	b.findFilterCount = len(b.predicates)
	b = b.Where(b.primaryKey, value)
	one := 1
	b.limit = &one
	return b.Get(ctx)
}

// Insert inserts one row. Map keys are sorted for deterministic SQL and args.
func (b Builder) Insert(ctx context.Context, values map[string]any) (*QueryResult, error) {
	if err := b.mutationError(ctx, false); err != nil {
		return nil, err
	}
	if len(b.predicates) != 0 || b.allRows {
		return nil, errInsertBuilderClauses
	}
	if len(values) == 0 {
		return nil, errEmptyBuilderValues
	}
	columns, args, err := sortedBuilderValues(values)
	if err != nil {
		return nil, err
	}
	quoted := make([]string, len(columns))
	params := make([]string, len(columns))
	for i, column := range columns {
		quoted[i] = quoteBuilderIdentifier(column)
		params[i] = "$" + strconv.Itoa(i+1)
	}
	sql := "INSERT INTO " + quoteBuilderIdentifier(b.entity) + " (" + strings.Join(quoted, ", ") + ") VALUES (" + strings.Join(params, ", ") + ")"
	return b.execute(ctx, sql, args)
}

// Update changes selected rows. Where predicates or AllRows are mandatory.
func (b Builder) Update(ctx context.Context, values map[string]any) (*QueryResult, error) {
	if err := b.mutationError(ctx, true); err != nil {
		return nil, err
	}
	if len(values) == 0 {
		return nil, errEmptyBuilderValues
	}
	columns, args, err := sortedBuilderValues(values)
	if err != nil {
		return nil, err
	}
	sets := make([]string, len(columns))
	for i, column := range columns {
		sets[i] = quoteBuilderIdentifier(column) + " = $" + strconv.Itoa(i+1)
	}
	whereSQL, whereArgs := b.whereSQL(len(args))
	args = append(args, whereArgs...)
	sql := "UPDATE " + quoteBuilderIdentifier(b.entity) + " SET " + strings.Join(sets, ", ") + whereSQL
	return b.execute(ctx, sql, args)
}

// Delete removes selected rows. Where predicates or AllRows are mandatory.
func (b Builder) Delete(ctx context.Context) (*QueryResult, error) {
	if err := b.mutationError(ctx, true); err != nil {
		return nil, err
	}
	whereSQL, args := b.whereSQL(0)
	return b.execute(ctx, "DELETE FROM "+quoteBuilderIdentifier(b.entity)+whereSQL, args)
}

func (b Builder) execute(ctx context.Context, sql string, args []any) (*QueryResult, error) {
	if len(args) > 65535 {
		return nil, &Error{Message: "miracledb: builder exceeds 65535 bound parameters"}
	}
	return b.executor.Query(ctx, sql, args...)
}

func (b Builder) terminalError(ctx context.Context) error {
	if ctx == nil {
		return errNilBuilderContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.err != nil {
		return b.err
	}
	if b.executor == nil {
		return errBuilderExecutor
	}
	return nil
}

func (b Builder) mutationError(ctx context.Context, requireScope bool) error {
	if err := b.terminalError(ctx); err != nil {
		return err
	}
	if b.temporal != "" {
		return errTemporalBuilderMutation
	}
	if b.distinct || len(b.columns) != 0 || len(b.aggregates) != 0 || len(b.groups) != 0 || len(b.having) != 0 || len(b.orders) != 0 || b.limit != nil || b.offset != nil {
		return errMutationBuilderClauses
	}
	if requireScope && len(b.predicates) == 0 && !b.allRows {
		return errUnsafeBuilderMutation
	}
	return nil
}

func builderTimestamp(t time.Time) (string, error) {
	utc := t.UTC()
	if t.IsZero() || utc.Year() < 1970 || utc.Year() > 9999 {
		return "", errInvalidBuilderTimestamp
	}
	return utc.Format(temporalTimestampLayout), nil
}

func sortedBuilderValues(values map[string]any) ([]string, []any, error) {
	columns := make([]string, 0, len(values))
	for column := range values {
		if !validBuilderIdentifier(column) {
			return nil, nil, errInvalidBuilderIdentifier
		}
		columns = append(columns, column)
	}
	sort.Strings(columns)
	args := make([]any, len(columns))
	for i, column := range columns {
		args[i] = values[column]
	}
	return columns, args, nil
}

func (b Builder) selectSQL() (string, []any) {
	projection := "*"
	columns := b.columns
	if len(columns) == 0 && len(b.groups) != 0 {
		columns = b.groups
	}
	if len(columns) != 0 || len(b.aggregates) != 0 {
		parts := make([]string, 0, len(columns)+len(b.aggregates))
		for _, column := range columns {
			parts = append(parts, quoteBuilderIdentifier(column))
		}
		for _, aggregate := range b.aggregates {
			column := aggregate.column
			if column != "*" {
				column = quoteBuilderIdentifier(column)
			}
			parts = append(parts, aggregate.function+"("+column+") AS "+quoteBuilderIdentifier(aggregate.alias))
		}
		projection = strings.Join(parts, ", ")
	}
	selectPrefix := "SELECT "
	if b.distinct {
		selectPrefix += "DISTINCT "
	}
	sql := selectPrefix + projection + " FROM " + quoteBuilderIdentifier(b.entity)
	if b.temporal != "" {
		sql += " " + b.temporal
	}
	whereSQL, args := b.whereSQL(0)
	sql += whereSQL
	if len(b.groups) != 0 {
		quoted := make([]string, len(b.groups))
		for i, column := range b.groups {
			quoted[i] = quoteBuilderIdentifier(column)
		}
		sql += " GROUP BY " + strings.Join(quoted, ", ")
	}
	havingSQL, havingArgs := builderPredicatesSQL(" HAVING ", b.having, len(args))
	sql += havingSQL
	args = append(args, havingArgs...)
	if len(b.orders) != 0 {
		parts := make([]string, len(b.orders))
		for i, order := range b.orders {
			parts[i] = quoteBuilderIdentifier(order.column) + " " + order.direction
			if order.nulls != "" {
				parts[i] += " NULLS " + order.nulls
			}
		}
		sql += " ORDER BY " + strings.Join(parts, ", ")
	}
	if b.limit != nil {
		args = append(args, *b.limit)
		sql += " LIMIT $" + strconv.Itoa(len(args))
	}
	if b.offset != nil {
		args = append(args, *b.offset)
		sql += " OFFSET $" + strconv.Itoa(len(args))
	}
	return sql, args
}

func (b Builder) whereSQL(start int) (string, []any) {
	if b.findFilterCount > 0 {
		filters, args := builderPredicatesSQL("", b.predicates[:b.findFilterCount], start)
		key, keyArgs := builderPredicatesSQL("", b.predicates[b.findFilterCount:], start+len(args))
		return " WHERE (" + filters + ") AND " + key, append(args, keyArgs...)
	}
	return builderPredicatesSQL(" WHERE ", b.predicates, start)
}

func builderPredicatesSQL(prefix string, predicates []builderPredicate, start int) (string, []any) {
	if len(predicates) == 0 {
		return "", nil
	}
	parts := make([]string, len(predicates))
	args := make([]any, 0, len(predicates))
	for i, predicate := range predicates {
		column := quoteBuilderIdentifier(predicate.column)
		if predicate.jsonPath != nil {
			column = "(" + column + " #>> ARRAY['" + strings.Join(predicate.jsonPath, "','") + "']::text[])"
		}
		if predicate.isNull {
			if predicate.op == "=" {
				parts[i] = column + " IS NULL"
			} else {
				parts[i] = column + " IS NOT NULL"
			}
			continue
		}
		args = append(args, predicate.value)
		parts[i] = column + " " + predicate.op + " $" + strconv.Itoa(start+len(args))
	}
	var joined strings.Builder
	for i, part := range parts {
		if i > 0 {
			joined.WriteString(" " + predicates[i].connector + " ")
		}
		joined.WriteString(part)
	}
	return prefix + joined.String(), args
}

func (b Builder) aggregateError() error {
	if len(b.having) != 0 && len(b.aggregates) == 0 && len(b.groups) == 0 {
		return errInvalidBuilderHaving
	}
	if len(b.aggregates) == 0 && len(b.groups) == 0 {
		return nil
	}
	grouped := make(map[string]struct{}, len(b.groups))
	for _, column := range b.groups {
		grouped[column] = struct{}{}
	}
	aliases := make(map[string]struct{}, len(b.aggregates))
	for _, aggregate := range b.aggregates {
		if _, exists := aliases[aggregate.alias]; exists {
			return errInvalidBuilderProjection
		}
		if _, exists := grouped[aggregate.alias]; exists {
			return errInvalidBuilderProjection
		}
		for _, column := range b.columns {
			if aggregate.alias == column {
				return errInvalidBuilderProjection
			}
		}
		aliases[aggregate.alias] = struct{}{}
	}
	if len(b.groups) != 0 || len(b.aggregates) != 0 {
		for _, column := range b.columns {
			if _, ok := grouped[column]; !ok {
				return errInvalidBuilderProjection
			}
		}
	}
	projectedColumns := b.columns
	if len(projectedColumns) == 0 {
		projectedColumns = b.groups
	}
	projected := make(map[string]struct{}, len(projectedColumns))
	for _, column := range projectedColumns {
		if _, duplicate := projected[column]; duplicate {
			return errInvalidBuilderProjection
		}
		projected[column] = struct{}{}
	}
	for _, predicate := range b.having {
		_, isGroup := projected[predicate.column]
		_, isAlias := aliases[predicate.column]
		if !isGroup && !isAlias {
			return errInvalidBuilderHaving
		}
	}
	for _, order := range b.orders {
		_, isGroup := projected[order.column]
		_, isAlias := aliases[order.column]
		if !isGroup && !isAlias {
			return errInvalidBuilderProjection
		}
	}
	return nil
}
