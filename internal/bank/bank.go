// Package bank is a test workload with a built-in correctness invariant.
//
// N accounts start with InitialBalance each. Every transaction moves money from
// one account to another inside ONE minidb transaction, so the total is always
// N*InitialBalance. A backup that captured half a transaction, or mixed two
// moments in time, would almost surely break that total. Check() is therefore a
// direct test of backup consistency.
package bank

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"

	"ckpt/internal/minidb"
)

const InitialBalance = 1000

func key(i int) string { return fmt.Sprintf("acct:%04d", i) }

// Setup creates the accounts in one transaction if the database has none yet.
func Setup(db *minidb.DB, accounts int) error {
	if accounts < 2 {
		return fmt.Errorf("need at least 2 accounts, got %d", accounts)
	}
	if _, ok := db.Get(key(0)); ok {
		return nil
	}
	ops := make([]minidb.Op, accounts)
	for i := range ops {
		ops[i] = minidb.Op{Key: key(i), Value: []byte(strconv.Itoa(InitialBalance))}
	}
	ops = append(ops, minidb.Op{Key: "meta:accounts", Value: []byte(strconv.Itoa(accounts))})
	_, err := db.Commit(ops)
	return err
}

// Result summarises a workload run.
type Result struct {
	Transfers   int `json:"transfers"`
	Checkpoints int `json:"checkpoints"`
	CkptErrors  int `json:"checkpointErrors"` // e.g. Windows refused a rename while a backup was reading
}

// Run performs random transfers until ctx is done or n transfers (n > 0) have run,
// checkpointing every ckptEvery transfers (0 = never).
func Run(ctx context.Context, db *minidb.DB, n, ckptEvery int, progress func(Result)) (Result, error) {
	var res Result
	accts, err := count(db)
	if err != nil {
		return res, err
	}
	for n <= 0 || res.Transfers < n {
		if ctx.Err() != nil {
			return res, nil
		}
		a, b := rand.IntN(accts), rand.IntN(accts)
		if a == b {
			continue
		}
		ba, bb := balance(db, a), balance(db, b)
		amt := rand.IntN(50) + 1
		if ba < amt {
			continue
		}
		if _, err := db.Commit([]minidb.Op{
			{Key: key(a), Value: []byte(strconv.Itoa(ba - amt))},
			{Key: key(b), Value: []byte(strconv.Itoa(bb + amt))},
		}); err != nil {
			return res, err
		}
		res.Transfers++
		if ckptEvery > 0 && res.Transfers%ckptEvery == 0 {
			if db.Checkpoint() == nil {
				res.Checkpoints++
			} else {
				res.CkptErrors++
			}
		}
		if progress != nil && res.Transfers%50 == 0 {
			progress(res)
		}
	}
	return res, nil
}

// Check verifies the invariant on a key/value map (e.g. db.Snapshot()).
func Check(m map[string][]byte) (accounts, total int, err error) {
	accounts, _ = strconv.Atoi(string(m["meta:accounts"]))
	if accounts == 0 {
		return 0, 0, fmt.Errorf("no bank workload in this database (meta:accounts missing)")
	}
	n := 0
	for k, v := range m {
		if !strings.HasPrefix(k, "acct:") {
			continue
		}
		b, err := strconv.Atoi(string(v))
		if err != nil || b < 0 {
			return accounts, total, fmt.Errorf("%s has invalid balance %q", k, v)
		}
		total += b
		n++
	}
	if n != accounts {
		return accounts, total, fmt.Errorf("found %d accounts, expected %d", n, accounts)
	}
	if want := accounts * InitialBalance; total != want {
		return accounts, total, fmt.Errorf("INCONSISTENT: total is %d, expected %d", total, want)
	}
	return accounts, total, nil
}

func count(db *minidb.DB) (int, error) {
	v, ok := db.Get("meta:accounts")
	if !ok {
		return 0, fmt.Errorf("run setup first (meta:accounts missing)")
	}
	return strconv.Atoi(string(v))
}

func balance(db *minidb.DB, i int) int {
	v, _ := db.Get(key(i))
	b, _ := strconv.Atoi(string(v))
	return b
}
