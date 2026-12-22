# MiracleDB client for Go

[MiracleDB](https://miracledb.app) is a SQL database that keeps every version of every row: read any past
instant, follow the history of a row, and undo the writes of one author without touching the rest.

This package talks to MiracleDB directly, over its native protocol. No PostgreSQL is involved.

## Install

```bash
go get github.com/miracle-db/miracledb-go
```

Go 1.22 or later.

## Quick start

Describe your data and start a server:

```yaml
# accounts.yaml
version: 1
entities:
  accounts:
    fields:
      id: { type: string, primary: true, required: true }
      balance: { type: int64, required: true }
```

```bash
miracledb serve --schema accounts.yaml --native-port 7777
```

Write, change, then read the past:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	miracledb "github.com/miracle-db/miracledb-go"
)

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}

func main() {
	ctx := context.Background()
	db := must(miracledb.NewPool(ctx, miracledb.ConnectionConfig{
		Protocol: "native",
		Host:     "127.0.0.1",
		User:     "app",
		Database: "miracledb",
	}))
	defer db.Close()
	accounts := db.Entity("accounts")

	must(accounts.Insert(ctx, map[string]any{"id": "ama", "balance": 1000}))
	time.Sleep(20 * time.Millisecond)
	before := time.Now()
	time.Sleep(20 * time.Millisecond)
	must(accounts.Where("id", "ama").Update(ctx, map[string]any{"balance": 0}))

	now := must(accounts.Find(ctx, "ama"))
	past := must(accounts.AsOf(before).Find(ctx, "ama"))
	fmt.Printf("now %v, before %v\n", now.Rows[0]["balance"], past.Rows[0]["balance"])
}
```

```text
now 0, before 1000
```

## What you get

- A query builder that sends values separately from the SQL text, and plain SQL when you want it.
- Transactions with retries on conflicts and savepoints.
- Past reads, row history, and `REVERT` with a preview.
- Notifications, session limits, schema discovery, and a query observer for your traces.
- The server's SQLSTATE on every error. A lost answer to `COMMIT` is reported as `08007`, never as a failure.

## Production

Outside the machine itself, the server requires TLS and an account: add `SSLMode: "verify-full"`, `SSLRootCert: "ca.pem"` and `Password`.
The [tutorial](https://miracledb.app/docs/en/construire-go) goes through accounts, certificates and error handling.

The PostgreSQL protocol is available too, for existing servers and tools; it uses `pgx` underneath.

## Documentation

- [Reference for this client](https://miracledb.app/docs/en/sdk-go)
- [MiracleDB without PostgreSQL](https://miracledb.app/docs/en/natif)
- [SQLSTATE codes](https://miracledb.app/docs/en/erreurs)

## License

Apache License 2.0, see `LICENSE`. The MiracleDB server is distributed under a separate license.
