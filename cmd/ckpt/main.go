// Command ckpt is the Database Backup and Checkpoint Tool.
//
// Exit codes: 0 success, 1 operation failed, 2 bad usage, 3 verify found problems.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"time"

	"ckpt/internal/bank"
	"ckpt/internal/gui"
	"ckpt/internal/minidb"
	"ckpt/internal/repo"
)

const usage = `ckpt - consistent backups, verification and point-in-time restore for minidb

Repository:
  ckpt init     <repo>
  ckpt backup   -repo R -db D [-tag T]
  ckpt list     -repo R [-json]
  ckpt verify   -repo R [-snapshot ID]
  ckpt restore  -repo R -snapshot ID|latest -to DIR [-lsn N] [-force]
  ckpt prune    -repo R -keep N [-dry-run]
  ckpt stats    -repo R

Database:
  ckpt db put   -db D <key> <value>
  ckpt db get   -db D <key>
  ckpt db del   -db D <key>
  ckpt db list  -db D
  ckpt db stats -db D
  ckpt db checkpoint -db D

Consistency workload (bank transfers, total must never change):
  ckpt bank setup -db D [-accounts 100]
  ckpt bank run   -db D [-seconds 10] [-n 0] [-ckpt-every 200]
  ckpt bank check -db D

GUI:
  ckpt gui -repo R -db D [-addr 127.0.0.1:8090]
`

type usageErr struct{ msg string }

func (e usageErr) Error() string { return e.msg }

func main() {
	err := run(os.Args[1:])
	var ue usageErr
	switch {
	case err == nil:
	case errors.As(err, &ue):
		fmt.Fprintln(os.Stderr, "error:", err)
		fmt.Fprint(os.Stderr, "\n", usage)
		os.Exit(2)
	case errors.Is(err, errVerifyFailed):
		os.Exit(3)
	default:
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

var errVerifyFailed = errors.New("verify failed")

func run(args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "help" || args[0] == "--help" {
		fmt.Print(usage)
		return nil
	}
	cmd, args := args[0], args[1:]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	repoDir := fs.String("repo", "", "backup repository directory")
	dbDir := fs.String("db", "", "database directory")

	parse := func(need ...string) error {
		if err := fs.Parse(args); err != nil {
			return usageErr{err.Error()}
		}
		for _, n := range need {
			if f := fs.Lookup(n); f == nil || f.Value.String() == "" {
				return usageErr{"-" + n + " is required"}
			}
		}
		return nil
	}

	switch cmd {
	case "init":
		if len(args) != 1 {
			return usageErr{"init takes exactly one directory"}
		}
		if _, err := repo.Init(args[0]); err != nil {
			return err
		}
		fmt.Println("initialized empty repository in", args[0])
		return nil

	case "backup":
		tag := fs.String("tag", "", "label for this snapshot")
		if err := parse("repo", "db"); err != nil {
			return err
		}
		r, err := repo.Open(*repoDir)
		if err != nil {
			return err
		}
		s, err := r.Backup(*dbDir, *tag)
		if err != nil {
			return err
		}
		fmt.Printf("snapshot %s  LSN %d (checkpoint %d)  %d keys\n", s.ID, s.EndLSN, s.CheckpointLSN, s.Keys)
		fmt.Printf("  %s logical, %d new chunks (%s stored), %d reused, %d attempt(s), %d ms\n",
			human(s.Stats.LogicalBytes), s.Stats.NewChunks, human(s.Stats.StoredBytes), s.Stats.ReusedChunks, s.Stats.Attempts, s.Stats.DurationMs)
		fmt.Println("  merkle root", s.MerkleRoot)
		return nil

	case "list":
		asJSON := fs.Bool("json", false, "print JSON")
		if err := parse("repo"); err != nil {
			return err
		}
		r, err := repo.Open(*repoDir)
		if err != nil {
			return err
		}
		all, err := r.List()
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(all)
		}
		if len(all) == 0 {
			fmt.Println("no snapshots")
			return nil
		}
		fmt.Printf("%-24s %-20s %8s %8s %6s %10s  %s\n", "ID", "TIME (UTC)", "CKPT", "LSN", "KEYS", "SIZE", "TAG")
		for _, s := range all {
			fmt.Printf("%-24s %-20s %8d %8d %6d %10s  %s\n", s.ID, s.Time.Format("2006-01-02 15:04:05"),
				s.CheckpointLSN, s.EndLSN, s.Keys, human(s.Stats.LogicalBytes), s.Tag)
		}
		return nil

	case "verify":
		id := fs.String("snapshot", "", "snapshot id (default: all)")
		if err := parse("repo"); err != nil {
			return err
		}
		r, err := repo.Open(*repoDir)
		if err != nil {
			return err
		}
		rep, err := r.Verify(*id)
		if err != nil {
			return err
		}
		fmt.Printf("checked %d snapshot(s), %d unique chunk(s)\n", rep.Snapshots, rep.ChunksChecked)
		for _, p := range rep.Problems {
			fmt.Printf("  PROBLEM %s: %s\n", p.Snapshot, p.Error)
		}
		if !rep.OK {
			fmt.Println("RESULT: FAILED")
			return errVerifyFailed
		}
		fmt.Println("RESULT: OK")
		return nil

	case "restore":
		id := fs.String("snapshot", "", "snapshot id or 'latest'")
		to := fs.String("to", "", "target directory")
		lsn := fs.Uint64("lsn", 0, "point-in-time: restore up to this LSN (0 = whole snapshot)")
		force := fs.Bool("force", false, "move a non-empty target aside instead of failing")
		if err := parse("repo", "snapshot", "to"); err != nil {
			return err
		}
		r, err := repo.Open(*repoDir)
		if err != nil {
			return err
		}
		res, err := r.Restore(*id, *to, repo.RestoreOptions{UpToLSN: *lsn, Force: *force})
		if err != nil {
			return err
		}
		fmt.Printf("restored to %s at LSN %d (%d keys)\n", res.Target, res.LSN, res.Keys)
		if res.MovedOld != "" {
			fmt.Println("previous contents moved to", res.MovedOld)
		}
		return nil

	case "prune":
		keep := fs.Int("keep", 0, "number of newest snapshots to keep")
		dry := fs.Bool("dry-run", false, "only report what would be deleted")
		if err := parse("repo", "keep"); err != nil {
			return err
		}
		r, err := repo.Open(*repoDir)
		if err != nil {
			return err
		}
		rep, err := r.Prune(*keep, *dry)
		if err != nil {
			return err
		}
		verb := "removed"
		if rep.DryRun {
			verb = "would remove"
		}
		fmt.Printf("%s %d snapshot(s), kept %d; %s %d chunk(s), %s\n", verb, len(rep.Removed), rep.Kept, verb, rep.ChunksDeleted, human(rep.BytesFreed))
		return nil

	case "stats":
		if err := parse("repo"); err != nil {
			return err
		}
		r, err := repo.Open(*repoDir)
		if err != nil {
			return err
		}
		st, err := r.Stats()
		if err != nil {
			return err
		}
		fmt.Printf("%d snapshot(s), %d chunk(s)\nlogical %s, stored %s, dedup+compression ratio %.1fx\n",
			st.Snapshots, st.Chunks, human(st.LogicalBytes), human(st.StoredBytes), st.Ratio)
		return nil

	case "db":
		return dbCmd(args)
	case "bank":
		return bankCmd(args)

	case "gui":
		addr := fs.String("addr", "127.0.0.1:8090", "listen address")
		if err := parse("repo", "db"); err != nil {
			return err
		}
		return gui.Serve(*addr, *repoDir, *dbDir)
	}
	return usageErr{"unknown command " + cmd}
}

func dbCmd(args []string) error {
	if len(args) == 0 {
		return usageErr{"db needs a subcommand"}
	}
	sub := args[0]
	fs := flag.NewFlagSet("db "+sub, flag.ContinueOnError)
	dir := fs.String("db", "", "database directory")
	if err := fs.Parse(args[1:]); err != nil {
		return usageErr{err.Error()}
	}
	if *dir == "" {
		return usageErr{"-db is required"}
	}
	want := map[string]int{"put": 2, "get": 1, "del": 1, "list": 0, "stats": 0, "checkpoint": 0}
	n, ok := want[sub]
	if !ok {
		return usageErr{"unknown db subcommand " + sub}
	}
	if fs.NArg() != n {
		return usageErr{fmt.Sprintf("db %s takes %d argument(s)", sub, n)}
	}
	db, err := minidb.Open(*dir)
	if err != nil {
		return err
	}
	defer db.Close()
	a := fs.Args()
	switch sub {
	case "put":
		lsn, err := db.Put(a[0], []byte(a[1]))
		if err == nil {
			fmt.Println("ok, LSN", lsn)
		}
		return err
	case "del":
		if _, ok := db.Get(a[0]); !ok {
			return fmt.Errorf("key %q not found", a[0])
		}
		lsn, err := db.Delete(a[0])
		if err == nil {
			fmt.Println("deleted, LSN", lsn)
		}
		return err
	case "get":
		v, ok := db.Get(a[0])
		if !ok {
			return fmt.Errorf("key %q not found", a[0])
		}
		fmt.Println(string(v))
	case "list":
		m := db.Snapshot()
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Printf("%s = %s\n", k, m[k])
		}
	case "stats":
		return printJSON(db.Stats())
	case "checkpoint":
		if err := db.Checkpoint(); err != nil {
			return err
		}
		fmt.Println("checkpoint done at LSN", db.Stats().CheckpointLSN)
	}
	return nil
}

func bankCmd(args []string) error {
	if len(args) == 0 {
		return usageErr{"bank needs a subcommand"}
	}
	sub := args[0]
	fs := flag.NewFlagSet("bank "+sub, flag.ContinueOnError)
	dir := fs.String("db", "", "database directory")
	accounts := fs.Int("accounts", 100, "number of accounts (setup)")
	seconds := fs.Int("seconds", 10, "how long to run (run)")
	n := fs.Int("n", 0, "stop after N transfers (run, 0 = use -seconds)")
	every := fs.Int("ckpt-every", 200, "checkpoint every N transfers (run, 0 = never)")
	if err := fs.Parse(args[1:]); err != nil {
		return usageErr{err.Error()}
	}
	if *dir == "" {
		return usageErr{"-db is required"}
	}
	db, err := minidb.Open(*dir)
	if err != nil {
		return err
	}
	defer db.Close()
	switch sub {
	case "setup":
		if err := bank.Setup(db, *accounts); err != nil {
			return err
		}
		fmt.Println("bank ready")
	case "run":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		if *n == 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, time.Duration(*seconds)*time.Second)
			defer cancel()
		}
		res, err := bank.Run(ctx, db, *n, *every, nil)
		fmt.Printf("%d transfers, %d checkpoints (%d deferred), last LSN %d\n", res.Transfers, res.Checkpoints, res.CkptErrors, db.Stats().LastLSN)
		return err
	case "check":
		acc, total, err := bank.Check(db.Snapshot())
		if err != nil {
			return err
		}
		fmt.Printf("CONSISTENT: %d accounts, total %d\n", acc, total)
	default:
		return usageErr{"unknown bank subcommand " + sub}
	}
	return nil
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func human(n int64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}
