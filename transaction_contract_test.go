package miracledb

// Transaction contract (docs/guide/sdk-transactions.md) against the real
// server binary (MDB_SERVER_BIN), through Protocol "postgres" and "native":
// BEGIN options, savepoints and retry of 40001. Skipped without the binary
// unless MDB_REQUIRE_E2E=1.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func transactionCode(err error) string {
	var mdbErr *Error
	if errors.As(err, &mdbErr) {
		return mdbErr.Code
	}
	return ""
}

func TestTransactionContract(t *testing.T) {
	s := startNativeServer(t, nil, "")
	for _, protocol := range []string{"postgres", "native"} {
		protocol := protocol
		t.Run(protocol, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			pool, err := NewPoolWithOptions(ctx, s.config(protocol), PoolOptions{MaxConns: 4})
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			id := func(name string) string { return protocol + "-" + name }
			count := func(t *testing.T, like string) int {
				t.Helper()
				r, err := pool.Query(ctx, "SELECT id FROM typed WHERE id LIKE $1", like)
				if err != nil {
					t.Fatal(err)
				}
				return len(r.Rows)
			}

			t.Run("1 isolation and read only", func(t *testing.T) {
				var isolation, readOnly any
				var writeErr error
				err := pool.WithTransactionOptions(ctx, TransactionOptions{Isolation: Serializable, ReadOnly: true}, func(tx *Transaction) error {
					r, err := tx.Query(ctx, "SHOW transaction_isolation")
					if err != nil {
						return err
					}
					isolation = r.Rows[0]["transaction_isolation"]
					r, err = tx.Query(ctx, "SHOW transaction_read_only")
					if err != nil {
						return err
					}
					readOnly = r.Rows[0]["transaction_read_only"]
					_, writeErr = tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("ro"))
					return writeErr
				})
				if isolation != "serializable" || readOnly != "on" {
					t.Errorf("BEGIN options not applied: isolation=%v read_only=%v", isolation, readOnly)
				}
				if transactionCode(writeErr) != "25006" || transactionCode(err) != "25006" {
					t.Fatalf("read-only write: %v / %v", writeErr, err)
				}
				if n := count(t, id("ro")); n != 0 {
					t.Fatalf("read-only write kept %d rows", n)
				}
				err = pool.WithTransactionOptions(ctx, TransactionOptions{Isolation: ReadCommitted}, func(tx *Transaction) error {
					r, err := tx.Query(ctx, "SHOW transaction_isolation")
					if err == nil {
						isolation = r.Rows[0]["transaction_isolation"]
					}
					return err
				})
				if err != nil || isolation != "repeatable read" {
					t.Fatalf("read committed reports %v: %v", isolation, err)
				}
			})

			t.Run("2 failed savepoint is rolled back", func(t *testing.T) {
				callbackErr := errors.New("callback failed")
				var savepointErr error
				err := pool.WithTransaction(ctx, func(tx *Transaction) error {
					if _, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("sp-before")); err != nil {
						return err
					}
					savepointErr = tx.Savepoint(ctx, func(tx *Transaction) error {
						if _, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("sp-inside")); err != nil {
							return err
						}
						return callbackErr
					})
					return nil
				})
				if err != nil || savepointErr != callbackErr {
					t.Fatalf("commit %v, savepoint error %v", err, savepointErr)
				}
				if count(t, id("sp-before")) != 1 || count(t, id("sp-inside")) != 0 {
					t.Fatal("savepoint rollback did not keep exactly the rows written before it")
				}
			})

			t.Run("3 failed statement inside savepoint then commit", func(t *testing.T) {
				var savepointErr error
				err := pool.WithTransaction(ctx, func(tx *Transaction) error {
					if _, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("dup")); err != nil {
						return err
					}
					savepointErr = tx.Savepoint(ctx, func(tx *Transaction) error {
						_, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("dup"))
						return err
					})
					_, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("dup-after"))
					return err
				})
				if err != nil || transactionCode(savepointErr) != "23505" {
					t.Fatalf("commit %v, savepoint error %v", err, savepointErr)
				}
				if count(t, id("dup")) != 1 || count(t, id("dup-after")) != 1 {
					t.Fatal("transaction did not commit after the caught savepoint failure")
				}
			})

			t.Run("4 nested savepoints", func(t *testing.T) {
				inner := errors.New("inner")
				err := pool.WithTransaction(ctx, func(tx *Transaction) error {
					return tx.Savepoint(ctx, func(tx *Transaction) error {
						if _, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("nest-outer")); err != nil {
							return err
						}
						if err := tx.Savepoint(ctx, func(tx *Transaction) error {
							_, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("nest-kept"))
							return err
						}); err != nil {
							return err
						}
						if err := tx.Savepoint(ctx, func(tx *Transaction) error {
							if _, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("nest-undone")); err != nil {
								return err
							}
							return inner
						}); err != inner {
							return fmt.Errorf("inner savepoint: %v", err)
						}
						return nil
					})
				})
				if err != nil {
					t.Fatal(err)
				}
				if count(t, id("nest-outer")) != 1 || count(t, id("nest-kept")) != 1 || count(t, id("nest-undone")) != 0 {
					t.Fatal("nested savepoints did not release in order")
				}
			})

			t.Run("4b caught inner failure keeps the outer savepoint", func(t *testing.T) {
				if _, err := pool.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("caught-dup")); err != nil {
					t.Fatal(err)
				}
				var innerErr, outerErr error
				err := pool.WithTransaction(ctx, func(tx *Transaction) error {
					outerErr = tx.Savepoint(ctx, func(tx *Transaction) error {
						innerErr = tx.Savepoint(ctx, func(tx *Transaction) error {
							if _, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("caught-inner")); err != nil {
								return err
							}
							_, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("caught-dup"))
							return err
						})
						_, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("caught-good"))
						return err
					})
					return nil
				})
				if err != nil || outerErr != nil || transactionCode(innerErr) != "23505" {
					t.Fatalf("commit %v, outer %v, inner %v", err, outerErr, innerErr)
				}
				if count(t, id("caught-good")) != 1 || count(t, id("caught-inner")) != 0 {
					t.Fatal("outer savepoint lost its row or inner row survived")
				}
			})

			// The loser reads the row, the winner changes it and commits, then
			// the loser updates what it read: 40001. Without that read the
			// loser would wait its turn and succeed.
			race := func(t *testing.T, row string, retries int) (winner, loser error, loserRuns int) {
				t.Helper()
				if _, err := pool.Exec(ctx, "INSERT INTO typed (id, i64) VALUES ($1, 0)", row); err != nil {
					t.Fatal(err)
				}
				bRead, aDone := make(chan struct{}), make(chan struct{})
				var once sync.Once
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					defer close(aDone)
					winner = pool.WithTransaction(ctx, func(tx *Transaction) error {
						select {
						case <-bRead:
						case <-ctx.Done():
						}
						_, err := tx.Exec(ctx, "UPDATE typed SET i64 = i64 + 1 WHERE id = $1", row)
						return err
					})
				}()
				go func() {
					defer wg.Done()
					loser = pool.WithTransactionOptions(ctx, TransactionOptions{Retries: retries}, func(tx *Transaction) error {
						loserRuns++
						_, err := tx.Query(ctx, "SELECT i64 FROM typed WHERE id = $1", row)
						if loserRuns == 1 {
							once.Do(func() { close(bRead) })
							<-aDone
						}
						if err != nil {
							return err
						}
						_, err = tx.Exec(ctx, "UPDATE typed SET i64 = i64 + 1 WHERE id = $1", row)
						return err
					})
				}()
				wg.Wait()
				return winner, loser, loserRuns
			}

			t.Run("5 conflict retried", func(t *testing.T) {
				row := id("race-retry")
				winner, loser, runs := race(t, row, 2)
				if winner != nil || loser != nil || runs != 2 {
					t.Fatalf("winner %v, loser %v after %d runs", winner, loser, runs)
				}
				r, err := pool.Query(ctx, "SELECT i64 FROM typed WHERE id = $1", row)
				if err != nil || len(r.Rows) != 1 || fmt.Sprint(r.Rows[0]["i64"]) != "2" {
					t.Fatalf("both increments not committed: %+v %v", r, err)
				}
			})

			t.Run("6 conflict without retry", func(t *testing.T) {
				row := id("race-once")
				winner, loser, runs := race(t, row, 0)
				if winner != nil || transactionCode(loser) != "40001" || runs != 1 {
					t.Fatalf("winner %v, loser %v after %d runs", winner, loser, runs)
				}
			})

			t.Run("7 unique violation is not retried", func(t *testing.T) {
				if _, err := pool.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("unique")); err != nil {
					t.Fatal(err)
				}
				runs := 0
				err := pool.WithTransactionOptions(ctx, TransactionOptions{Retries: 3}, func(tx *Transaction) error {
					runs++
					_, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ($1)", id("unique"))
					return err
				})
				if transactionCode(err) != "23505" || runs != 1 {
					t.Fatalf("%v after %d runs", err, runs)
				}
			})
		})
	}
}
