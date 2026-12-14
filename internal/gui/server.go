// Package gui serves a browser control panel for ckpt. It is a thin JSON layer
// over the same repo/minidb/bank packages the CLI uses; it adds no logic of its own.
package gui

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"

	"ckpt/internal/bank"
	"ckpt/internal/minidb"
	"ckpt/internal/repo"
)

//go:embed index.html
var page []byte

type server struct {
	repoDir, dbDir string
	db             *minidb.DB

	mu       sync.Mutex // guards the workload fields
	running  bool
	cancel   context.CancelFunc
	progress bank.Result
	lastErr  string
}

// Serve opens the database, creating the repository if it does not exist, and
// serves the panel. It refuses non-loopback addresses: the API can restore over
// directories and must not be reachable from the network.
func Serve(addr, repoDir, dbDir string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("bad -addr %q: %w", addr, err)
	}
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("refusing to listen on %s: the GUI only binds to localhost/127.0.0.1", addr)
	}
	if _, err := repo.Open(repoDir); errors.Is(err, repo.ErrNotRepo) {
		if _, err := repo.Init(repoDir); err != nil {
			return err
		}
	}
	db, err := minidb.Open(dbDir)
	if err != nil {
		return err
	}
	defer db.Close()
	s := &server{repoDir: repoDir, dbDir: dbDir, db: db}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	})
	mux.HandleFunc("GET /api/status", s.status)
	mux.HandleFunc("GET /api/snapshots", s.snapshots)
	mux.HandleFunc("POST /api/backup", s.backup)
	mux.HandleFunc("POST /api/verify", s.verify)
	mux.HandleFunc("POST /api/restore", s.restore)
	mux.HandleFunc("POST /api/prune", s.prune)
	mux.HandleFunc("POST /api/checkpoint", s.checkpoint)
	mux.HandleFunc("POST /api/put", s.put)
	mux.HandleFunc("POST /api/workload/start", s.startWorkload)
	mux.HandleFunc("POST /api/workload/stop", s.stopWorkload)

	log.Printf("ckpt GUI on http://%s  (repo=%s db=%s)", addr, repoDir, dbDir)
	return http.ListenAndServe(addr, mux)
}

func (s *server) repo() (*repo.Repo, error) { return repo.Open(s.repoDir) }

func reply(w http.ResponseWriter, v any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		code := http.StatusInternalServerError
		var bad badRequest
		if errors.As(err, &bad) {
			code = http.StatusBadRequest
		}
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	json.NewEncoder(w).Encode(v)
}

type badRequest struct{ msg string }

func (b badRequest) Error() string { return b.msg }

// decode reads a small JSON body into v and rejects unknown fields.
func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return badRequest{"invalid request: " + err.Error()}
	}
	return nil
}

func (s *server) status(w http.ResponseWriter, _ *http.Request) {
	out := map[string]any{"repo": abs(s.repoDir), "db": abs(s.dbDir), "dbStats": s.db.Stats()}
	if _, total, err := bank.Check(s.db.Snapshot()); err == nil {
		out["bank"] = map[string]any{"ok": true, "total": total}
	} else {
		out["bank"] = map[string]any{"ok": false, "error": err.Error()}
	}
	if r, err := s.repo(); err == nil {
		out["repoStats"], _ = r.Stats()
	}
	s.mu.Lock()
	out["workload"] = map[string]any{"running": s.running, "progress": s.progress, "error": s.lastErr}
	s.mu.Unlock()
	reply(w, out, nil)
}

func (s *server) snapshots(w http.ResponseWriter, _ *http.Request) {
	r, err := s.repo()
	if err != nil {
		reply(w, nil, err)
		return
	}
	all, err := r.List()
	if all == nil {
		all = []*repo.Snapshot{}
	}
	reply(w, all, err)
}

func (s *server) backup(w http.ResponseWriter, req *http.Request) {
	var in struct{ Tag string }
	if err := decode(req, &in); err != nil {
		reply(w, nil, err)
		return
	}
	if len(in.Tag) > 64 {
		reply(w, nil, badRequest{"tag must be at most 64 characters"})
		return
	}
	r, err := s.repo()
	if err != nil {
		reply(w, nil, err)
		return
	}
	snap, err := r.Backup(s.dbDir, in.Tag)
	reply(w, snap, err)
}

func (s *server) verify(w http.ResponseWriter, req *http.Request) {
	var in struct{ ID string }
	if err := decode(req, &in); err != nil {
		reply(w, nil, err)
		return
	}
	r, err := s.repo()
	if err != nil {
		reply(w, nil, err)
		return
	}
	rep, err := r.Verify(in.ID)
	reply(w, rep, err)
}

func (s *server) restore(w http.ResponseWriter, req *http.Request) {
	var in struct {
		ID    string
		To    string
		LSN   uint64
		Force bool
	}
	if err := decode(req, &in); err != nil {
		reply(w, nil, err)
		return
	}
	if in.ID == "" || strings.TrimSpace(in.To) == "" {
		reply(w, nil, badRequest{"snapshot and target directory are required"})
		return
	}
	// Restoring over the live database would yank files from under the open DB.
	if abs(in.To) == abs(s.dbDir) {
		reply(w, nil, badRequest{"target is the live database directory; restore somewhere else"})
		return
	}
	r, err := s.repo()
	if err != nil {
		reply(w, nil, err)
		return
	}
	res, err := r.Restore(in.ID, in.To, repo.RestoreOptions{UpToLSN: in.LSN, Force: in.Force})
	if err != nil {
		reply(w, nil, err)
		return
	}
	// Re-open the restored copy read-side to report the bank invariant.
	out := map[string]any{"result": res}
	if db, err := minidb.Open(res.Target); err == nil {
		if _, total, err := bank.Check(db.Snapshot()); err == nil {
			out["bank"] = fmt.Sprintf("CONSISTENT (total %d)", total)
		} else {
			out["bank"] = err.Error()
		}
		db.Close()
	}
	reply(w, out, nil)
}

func (s *server) prune(w http.ResponseWriter, req *http.Request) {
	var in struct {
		Keep   int
		DryRun bool
	}
	if err := decode(req, &in); err != nil {
		reply(w, nil, err)
		return
	}
	if in.Keep < 1 {
		reply(w, nil, badRequest{"keep must be at least 1"})
		return
	}
	r, err := s.repo()
	if err != nil {
		reply(w, nil, err)
		return
	}
	rep, err := r.Prune(in.Keep, in.DryRun)
	reply(w, rep, err)
}

func (s *server) checkpoint(w http.ResponseWriter, _ *http.Request) {
	err := s.db.Checkpoint()
	reply(w, s.db.Stats(), err)
}

func (s *server) put(w http.ResponseWriter, req *http.Request) {
	var in struct{ Key, Value string }
	if err := decode(req, &in); err != nil {
		reply(w, nil, err)
		return
	}
	if in.Key == "" || len(in.Key) > 256 {
		reply(w, nil, badRequest{"key must be 1-256 characters"})
		return
	}
	lsn, err := s.db.Put(in.Key, []byte(in.Value))
	reply(w, map[string]uint64{"lsn": lsn}, err)
}

func (s *server) startWorkload(w http.ResponseWriter, req *http.Request) {
	var in struct{ Accounts, CkptEvery int }
	if err := decode(req, &in); err != nil {
		reply(w, nil, err)
		return
	}
	if in.Accounts == 0 {
		in.Accounts = 100
	}
	if in.Accounts < 2 || in.Accounts > 100000 || in.CkptEvery < 0 {
		reply(w, nil, badRequest{"accounts must be 2..100000 and checkpoint interval >= 0"})
		return
	}
	if err := bank.Setup(s.db, in.Accounts); err != nil {
		reply(w, nil, err)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		reply(w, nil, badRequest{"workload is already running"})
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.running, s.cancel, s.lastErr, s.progress = true, cancel, "", bank.Result{}
	go func() {
		res, err := bank.Run(ctx, s.db, 0, in.CkptEvery, func(p bank.Result) {
			s.mu.Lock()
			s.progress = p
			s.mu.Unlock()
		})
		s.mu.Lock()
		s.running, s.progress = false, res
		if err != nil {
			s.lastErr = err.Error()
		}
		s.mu.Unlock()
	}()
	reply(w, map[string]bool{"started": true}, nil)
}

func (s *server) stopWorkload(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	if s.cancel != nil {
		s.cancel()
	}
	s.mu.Unlock()
	reply(w, map[string]bool{"stopping": true}, nil)
}

func abs(p string) string {
	a, err := filepath.Abs(p)
	if err != nil {
		return p
	}
	return filepath.Clean(a)
}
