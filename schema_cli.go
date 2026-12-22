package miracledb

// Schema-as-code CLI wrapper (docs/guide/sdk-builder-schema-parity.md,
// section 8). It runs the local `miracledb schema plan | apply | apply-ddl`
// binary with an argument list (never a shell string) and reads or writes
// local schema files. It does not use the database connection.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// DefaultSchemaCLIBinary is the binary name NewSchemaCLIRunner callers
// usually pass; it is resolved through PATH.
const DefaultSchemaCLIBinary = "miracledb"

const maxSchemaCLIFileBytes = 10 * 1024 * 1024

// SchemaCLIResult is the outcome of one schema command. A non-zero exit is a
// result, not an error.
type SchemaCLIResult struct {
	ExitCode int
	Stdout   string
	Stderr   string
}

// Successful reports ExitCode == 0.
func (r SchemaCLIResult) Successful() bool { return r.ExitCode == 0 }

// SchemaPlanOptions selects the current schema of `schema plan`: exactly one
// of Current (a YAML file) or Catalog (the deployed catalog).
type SchemaPlanOptions struct {
	Current string
	Catalog string
}

// SchemaApplyOptions configures `schema apply` and `schema apply-ddl`.
// Exactly one of Current or Catalog is required. Catalog and Output cannot be
// combined; without Catalog, Output is required unless DryRun is set.
type SchemaApplyOptions struct {
	Current string
	Catalog string
	Output  string
	// AllowBackfill, ConfirmDestructive and AllowOffline accept the matching
	// change classes (--allow-backfill, --confirm-destructive,
	// --allow-offline); the CLI refuses them by default.
	AllowBackfill      bool
	ConfirmDestructive bool
	AllowOffline       bool
	// DryRun validates and prints the plan without writing any file.
	DryRun    bool
	Data      string
	KeyFile   string
	AsUser    string
	AuditFile string
}

// SchemaCLIRunner runs schema commands with one binary, an optional working
// directory and an optional environment. It is safe for concurrent use.
type SchemaCLIRunner struct {
	binary string
	dir    string
	env    []string
}

// NewSchemaCLIRunner returns a runner for binary (DefaultSchemaCLIBinary to
// resolve `miracledb` through PATH). An empty or blank path is refused.
func NewSchemaCLIRunner(binary string) (*SchemaCLIRunner, error) {
	if strings.TrimSpace(binary) == "" {
		return nil, &Error{Message: "miracledb: schema CLI binary path must not be empty"}
	}
	return &SchemaCLIRunner{binary: binary}, nil
}

// WithDir returns a copy running commands in dir ("" = current directory).
func (r *SchemaCLIRunner) WithDir(dir string) *SchemaCLIRunner {
	out := *r
	out.dir = dir
	return &out
}

// WithEnv returns a copy running commands with env ("KEY=value" entries) as
// their whole environment; nil inherits this process's environment and an
// empty non-nil slice gives an empty environment.
func (r *SchemaCLIRunner) WithEnv(env []string) *SchemaCLIRunner {
	out := *r
	out.env = nil
	if env != nil {
		// An empty non-nil env gives the child an empty environment.
		out.env = make([]string, len(env))
		copy(out.env, env)
	}
	return &out
}

// Binary returns the binary path given to NewSchemaCLIRunner.
func (r *SchemaCLIRunner) Binary() string { return r.binary }

// PlanCommand returns the argument list of Plan without running it; the
// first element is the binary.
func (r *SchemaCLIRunner) PlanCommand(desired string, options SchemaPlanOptions) ([]string, error) {
	desired, err := requiredSchemaPath(desired, "desired schema")
	if err != nil {
		return nil, err
	}
	command := []string{r.binary, "schema", "plan"}
	command, err = appendSchemaSource(command, options.Current, options.Catalog)
	if err != nil {
		return nil, err
	}
	return append(command, "--desired", desired), nil
}

// Plan runs `schema plan` and returns the diff it prints.
func (r *SchemaCLIRunner) Plan(ctx context.Context, desired string, options SchemaPlanOptions) (SchemaCLIResult, error) {
	command, err := r.PlanCommand(desired, options)
	if err != nil {
		return SchemaCLIResult{}, err
	}
	return r.Run(ctx, command)
}

// ApplyCommand returns the argument list of Apply without running it.
func (r *SchemaCLIRunner) ApplyCommand(desired string, options SchemaApplyOptions) ([]string, error) {
	desired, err := requiredSchemaPath(desired, "desired schema")
	if err != nil {
		return nil, err
	}
	return r.applyCommand("apply", "--desired", desired, options)
}

// Apply runs `schema apply`.
func (r *SchemaCLIRunner) Apply(ctx context.Context, desired string, options SchemaApplyOptions) (SchemaCLIResult, error) {
	command, err := r.ApplyCommand(desired, options)
	if err != nil {
		return SchemaCLIResult{}, err
	}
	return r.Run(ctx, command)
}

// ApplyDDLCommand returns the argument list of ApplyDDL without running it.
func (r *SchemaCLIRunner) ApplyDDLCommand(sqlPath string, options SchemaApplyOptions) ([]string, error) {
	sqlPath, err := requiredSchemaPath(sqlPath, "SQL DDL")
	if err != nil {
		return nil, err
	}
	return r.applyCommand("apply-ddl", "--sql", sqlPath, options)
}

// ApplyDDL runs `schema apply-ddl` with the DDL file sqlPath.
func (r *SchemaCLIRunner) ApplyDDL(ctx context.Context, sqlPath string, options SchemaApplyOptions) (SchemaCLIResult, error) {
	command, err := r.ApplyDDLCommand(sqlPath, options)
	if err != nil {
		return SchemaCLIResult{}, err
	}
	return r.Run(ctx, command)
}

func (r *SchemaCLIRunner) applyCommand(sub, inputFlag, input string, o SchemaApplyOptions) ([]string, error) {
	catalog := strings.TrimSpace(o.Catalog)
	output := strings.TrimSpace(o.Output)
	if catalog != "" && output != "" {
		return nil, &Error{Message: "miracledb: schema " + sub + " cannot combine catalog and output"}
	}
	if !o.DryRun && catalog == "" && output == "" {
		return nil, &Error{Message: "miracledb: schema " + sub + " requires output when catalog is not used"}
	}
	command := []string{r.binary, "schema", sub}
	command, err := appendSchemaSource(command, o.Current, o.Catalog)
	if err != nil {
		return nil, err
	}
	command = append(command, inputFlag, input)
	command = appendSchemaOptional(command, "--output", output)
	if o.AllowBackfill {
		command = append(command, "--allow-backfill")
	}
	if o.ConfirmDestructive {
		command = append(command, "--confirm-destructive")
	}
	if o.AllowOffline {
		command = append(command, "--allow-offline")
	}
	if o.DryRun {
		command = append(command, "--dry-run")
	}
	command = appendSchemaOptional(command, "--data", o.Data)
	command = appendSchemaOptional(command, "--key-file", o.KeyFile)
	command = appendSchemaOptional(command, "--as-user", o.AsUser)
	command = appendSchemaOptional(command, "--audit-file", o.AuditFile)
	return command, nil
}

// Run executes command (command[0] is the program) and captures its exit
// code, stdout and stderr. A program that cannot be started is an error; a
// non-zero exit is a result.
func (r *SchemaCLIRunner) Run(ctx context.Context, command []string) (SchemaCLIResult, error) {
	if ctx == nil {
		return SchemaCLIResult{}, errNilBuilderContext
	}
	if len(command) == 0 {
		return SchemaCLIResult{}, &Error{Message: "miracledb: schema command must not be empty"}
	}
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Dir = r.dir
	if r.env != nil {
		cmd.Env = make([]string, len(r.env))
		copy(cmd.Env, r.env)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	result := SchemaCLIResult{Stdout: stdout.String(), Stderr: stderr.String()}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() >= 0 {
			result.ExitCode = exitErr.ExitCode()
			return result, nil
		}
		return SchemaCLIResult{}, newError("running miracledb schema command", err)
	}
	return result, nil
}

// Adopt validates desired with `schema plan` against itself, then writes it to
// catalog atomically, as the local baseline. An existing catalog is refused
// (exit code 1) unless force is set. The database is not touched.
func (r *SchemaCLIRunner) Adopt(ctx context.Context, desired, catalog string, force bool) (SchemaCLIResult, error) {
	desired, err := requiredSchemaPath(desired, "desired schema")
	if err != nil {
		return SchemaCLIResult{}, err
	}
	catalog, err = requiredSchemaPath(catalog, "catalog schema")
	if err != nil {
		return SchemaCLIResult{}, err
	}
	if info, err := os.Stat(catalog); err == nil && info.Mode().IsRegular() && !force {
		return catalogExistsResult(catalog), nil
	}
	snapshot, err := readSchemaFile(desired)
	if err != nil {
		return SchemaCLIResult{}, err
	}
	validation, err := writeSchemaSibling(catalog, ".miracledb-schema-validate-*", snapshot)
	if err != nil {
		return SchemaCLIResult{}, err
	}
	result, err := r.Plan(ctx, validation, SchemaPlanOptions{Current: validation})
	_ = os.Remove(validation)
	if err != nil || !result.Successful() {
		return result, err
	}
	staged, err := writeSchemaSibling(catalog, ".miracledb-schema-adopt-*", snapshot)
	if err != nil {
		return SchemaCLIResult{}, err
	}
	defer os.Remove(staged)
	if err := keepSchemaMode(staged, catalog); err != nil {
		return SchemaCLIResult{}, err
	}
	if force {
		if err := os.Rename(staged, catalog); err != nil {
			return SchemaCLIResult{}, newError("replacing catalog "+catalog, err)
		}
	} else if err := os.Link(staged, catalog); err != nil {
		if _, statErr := os.Stat(catalog); statErr == nil {
			return catalogExistsResult(catalog), nil
		}
		return SchemaCLIResult{}, newError("publishing catalog "+catalog, err)
	}
	return SchemaCLIResult{
		Stdout: fmt.Sprintf("ADOPTED local schema baseline `%s` from `%s`; no database/runtime mutation\n", catalog, desired),
	}, nil
}

func catalogExistsResult(catalog string) SchemaCLIResult {
	return SchemaCLIResult{
		ExitCode: 1,
		Stderr:   fmt.Sprintf("schema adopt refused: catalog already exists at `%s`; re-run with force to overwrite\n", catalog),
	}
}

// SchemaPublishOptions configures SchemaDDLPublisher.Publish. With Lock, an
// exclusive file lock on that path is held for the whole publish.
type SchemaPublishOptions struct {
	Lock               string
	AllowBackfill      bool
	ConfirmDestructive bool
	AllowOffline       bool
	Data               string
	KeyFile            string
	AsUser             string
	AuditFile          string
}

// SchemaDDLPublisher applies DDL statements to a schema file all-or-nothing.
type SchemaDDLPublisher struct {
	runner *SchemaCLIRunner
}

// NewSchemaDDLPublisher returns a publisher running runner's binary.
func NewSchemaDDLPublisher(runner *SchemaCLIRunner) *SchemaDDLPublisher {
	return &SchemaDDLPublisher{runner: runner}
}

// Publish applies ddl one statement at a time with `schema apply-ddl` on a
// temporary copy of schema, then replaces schema with the copy by rename. If
// a statement fails, it stops, leaves schema unchanged and returns the
// failing result, whose Stderr starts with "schema hybrid apply-ddl failed at
// statement N" (N counts from 1 in ddl). Blank statements are skipped; an
// empty list returns success without running the binary. Each statement is
// limited to 10 MiB.
func (p *SchemaDDLPublisher) Publish(ctx context.Context, schema string, ddl []string, options SchemaPublishOptions) (SchemaCLIResult, error) {
	if p == nil || p.runner == nil {
		return SchemaCLIResult{}, &Error{Message: "miracledb: schema publisher has no runner"}
	}
	schema, err := requiredSchemaPath(schema, "schema")
	if err != nil {
		return SchemaCLIResult{}, err
	}
	type numbered struct {
		number int
		sql    string
	}
	var statements []numbered
	for i, statement := range ddl {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if len(statement) > maxSchemaCLIFileBytes {
			return SchemaCLIResult{}, &Error{Message: fmt.Sprintf("miracledb: SQL DDL statement %d too large: %d bytes (max %d)", i+1, len(statement), maxSchemaCLIFileBytes)}
		}
		statements = append(statements, numbered{number: i + 1, sql: statement})
	}
	if len(statements) == 0 {
		return SchemaCLIResult{Stdout: "HYBRID 0 DDL statement(s); no schema changes\n"}, nil
	}
	if lock := strings.TrimSpace(options.Lock); lock != "" {
		unlock, err := lockSchemaFile(lock)
		if err != nil {
			return SchemaCLIResult{}, err
		}
		defer unlock()
	}
	snapshot, err := readSchemaFile(schema)
	if err != nil {
		return SchemaCLIResult{}, err
	}
	work, err := writeSchemaSibling(schema, ".miracledb-schema-hybrid-*", snapshot)
	if err != nil {
		return SchemaCLIResult{}, err
	}
	published := false
	defer func() {
		if !published {
			_ = os.Remove(work)
		}
	}()
	var stdout, stderr strings.Builder
	for _, statement := range statements {
		sqlPath, err := writeSchemaSibling(schema, ".miracledb-ddl-*", []byte(statement.sql+"\n"))
		if err != nil {
			return SchemaCLIResult{}, err
		}
		result, err := p.runner.ApplyDDL(ctx, sqlPath, SchemaApplyOptions{
			Catalog:            work,
			AllowBackfill:      options.AllowBackfill,
			ConfirmDestructive: options.ConfirmDestructive,
			AllowOffline:       options.AllowOffline,
			Data:               options.Data,
			KeyFile:            options.KeyFile,
			AsUser:             options.AsUser,
			AuditFile:          options.AuditFile,
		})
		_ = os.Remove(sqlPath)
		if err != nil {
			return SchemaCLIResult{}, err
		}
		stdout.WriteString(result.Stdout)
		stderr.WriteString(result.Stderr)
		if !result.Successful() {
			return SchemaCLIResult{
				ExitCode: result.ExitCode,
				Stdout:   stdout.String(),
				Stderr:   fmt.Sprintf("schema hybrid apply-ddl failed at statement %d\n", statement.number) + stderr.String(),
			}, nil
		}
	}
	if err := keepSchemaMode(work, schema); err != nil {
		return SchemaCLIResult{}, err
	}
	if err := os.Rename(work, schema); err != nil {
		return SchemaCLIResult{}, newError("publishing schema "+schema, err)
	}
	published = true
	stdout.WriteString(fmt.Sprintf("HYBRID applied %d DDL statement(s) to `%s`\n", len(statements), schema))
	return SchemaCLIResult{Stdout: stdout.String(), Stderr: stderr.String()}, nil
}

func requiredSchemaPath(value, label string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", &Error{Message: "miracledb: " + label + " path must not be empty"}
	}
	return value, nil
}

func appendSchemaSource(command []string, current, catalog string) ([]string, error) {
	current, catalog = strings.TrimSpace(current), strings.TrimSpace(catalog)
	switch {
	case current != "" && catalog != "":
		return nil, &Error{Message: "miracledb: schema command cannot combine current and catalog"}
	case catalog != "":
		return append(command, "--catalog", catalog), nil
	case current != "":
		return append(command, "--current", current), nil
	}
	return nil, &Error{Message: "miracledb: schema command requires current or catalog"}
}

func appendSchemaOptional(command []string, flag, value string) []string {
	if value = strings.TrimSpace(value); value != "" {
		return append(command, flag, value)
	}
	return command
}

func readSchemaFile(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, newError("reading schema file "+path, err)
	}
	if info.Size() > maxSchemaCLIFileBytes {
		return nil, &Error{Message: fmt.Sprintf("miracledb: schema file %s too large: %d bytes (max %d)", path, info.Size(), maxSchemaCLIFileBytes)}
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, newError("reading schema file "+path, err)
	}
	return content, nil
}

// keepSchemaMode gives the temporary file the permissions of the file it is
// about to replace, or 0644 for a new file: temporary files are private to
// their owner, and the server may run as another user.
func keepSchemaMode(temporary, target string) error {
	mode := os.FileMode(0o644)
	if info, err := os.Stat(target); err == nil {
		mode = info.Mode().Perm()
	}
	if err := os.Chmod(temporary, mode); err != nil {
		return newError("setting the permissions of "+temporary, err)
	}
	return nil
}

// writeSchemaSibling writes content to a new temporary file in path's
// directory, so a later rename onto path stays on one file system.
func writeSchemaSibling(path, pattern string, content []byte) (string, error) {
	file, err := os.CreateTemp(filepath.Dir(path), pattern)
	if err != nil {
		return "", newError("creating temporary file beside "+path, err)
	}
	name := file.Name()
	if _, err := file.Write(content); err != nil {
		_ = file.Close()
		_ = os.Remove(name)
		return "", newError("writing temporary file "+name, err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(name)
		return "", newError("writing temporary file "+name, err)
	}
	return name, nil
}
