// Command mutate measures whether the test suite can detect real bugs. Each
// mutation reintroduces one classic consensus or storage mistake into a copy
// of the source, using the go tool's -overlay so the tree is never modified,
// and runs the simulator and unit tests. A mutation that survives is a hole in
// the tests.
//
//	go run ./scripts/mutate [-seeds N] [-run substring]
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type mutation struct{ name, file, old, new string }

var mutations = []mutation{
	{"acknowledge writes before they commit", "internal/replica/core.go",
		"	c.waiting[index] = waiter{term, len(cmd), done}\n	c.pending += len(cmd)\n", "	done(kv.Result{Version: index}, nil)\n	_ = term\n"},
	{"serve reads without confirming leadership", "internal/replica/core.go",
		"	c.nextRead++\n", "	if c.raft.Status().Role == raft.Leader {\n		done(nil)\n		return\n	}\n	c.nextRead++\n"},
	{"read before the first commit of a term", "internal/raft/raft.go",
		"t != r.term {\n		// Until", "false && t != r.term {\n		// Until"},
	{"do not persist log entries", "internal/replica/core.go",
		"c.log.Save(s.Hard, s.Entries)", "c.log.Save(s.Hard, s.Entries[:0])"},
	{"do not persist votes", "internal/replica/core.go",
		"c.log.Save(s.Hard, s.Entries)", "c.log.Save(raft.HardState{Term: s.Hard.Term}, s.Entries)"},
	{"acknowledge appends before saving them", "internal/raft/raft.go",
		"		r.saving, r.after, r.restored = true, nil, nil\n", "		r.msgs, rd.Save.after = append(r.msgs, r.after...), nil\n		r.saving, r.after, r.restored = true, nil, nil\n"},
	{"count entries overwritten during a save as durable", "internal/raft/raft.go",
		"if e := s.Entries[i]; r.log.matches(e.Index, e.Term) {", "if e := s.Entries[i]; e.Index <= r.log.last() {"},
	{"skip the log's fsync", "internal/wal/wal.go",
		"	w.size += int64(len(rec))\n	return f.Sync()", "	w.size += int64(len(rec))\n	return nil"},
	{"commit entries of earlier terms by counting (Figure 8)", "internal/raft/raft.go",
		"!ok || t != r.term ||", "!ok || t == 0 ||"},
	{"grant votes to candidates with shorter logs", "internal/raft/raft.go",
		"grant := free && r.log.upToDate(m.LogIndex, m.LogTerm)", "grant := free"},
	{"vote more than once per term", "internal/raft/raft.go",
		"free := r.vote == m.From || (r.vote == 0 && r.lead == 0)", "free := true"},
	{"accept replies from earlier terms", "internal/raft/raft.go",
		"	case m.Term < r.term:\n		switch m.Type {", "	case m.Term < r.term && m.Type != MsgAppResp && m.Type != MsgVoteResp:\n		switch m.Type {"},
	{"skip the log consistency check", "internal/raft/raft.go",
		"if !r.log.matches(m.LogIndex, m.LogTerm) {", "if m.LogIndex > r.log.last() {"},
	{"commit with one vote too few", "internal/raft/raft.go",
		"return vals[len(vals)-r.quorum()]", "return vals[len(vals)-r.quorum()+1]"},
	{"truncate the log on every append", "internal/raft/raft.go",
		"		if !r.log.matches(e.Index, e.Term) {", "		if e.Index > r.log.committed {"},
	{"heartbeats advertise an unverified commit index", "internal/raft/raft.go",
		"Commit: min(r.log.committed, r.prs[p].match)", "Commit: r.log.committed"},
	{"report a truncated proposal as certainly lost", "internal/replica/core.go",
		"		old.done(kv.Result{}, ErrUnknown)", "		old.done(kv.Result{}, ErrLost)"},
	{"count learners as voters", "internal/raft/membership.go",
		"		if !x.Learner {\n			ids", "		if x.ID != 0 {\n			ids"},
	{"allow two membership changes at once", "internal/raft/membership.go",
		"cur.Index > r.log.committed || t != r.term {", "t != r.term {"},
	{"change membership before committing in this term", "internal/raft/membership.go",
		"cur.Index > r.log.committed || t != r.term {", "cur.Index > r.log.committed || t == 0 && false {"},
	{"keep a membership whose entry was truncated", "internal/raft/membership.go",
		"for len(r.confs) > 1 && r.conf().Index >= entries[0].Index {", "for false {"},
	{"forget the membership on restart", "internal/kv/kv.go",
		"		m.batch.Put([]byte(membersKey), e.Data)\n", ""},
	{"ignore nodes missing from an outdated membership", "internal/raft/raft.go",
		"if m.To != r.cfg.ID || m.From == r.cfg.ID || m.From == 0 {", "if m.To != r.cfg.ID || r.conf().Find(m.From) == nil {"},
	{"serve follower reads before applying the read point", "internal/raft/raft.go",
		"if p.index > r.log.committed {", "if false {"},
	{"accept read points meant for an earlier incarnation", "internal/raft/raft.go",
		"r.role != Leader && m.Rejected == r.inc {", "r.role != Leader {"},
	{"forget deduplication state", "internal/kv/kv.go",
		"		m.batch.Put(sessionKey(s.id), s.encode())\n	}\n	return res, err", "	}\n	return res, err"},
	{"re-execute retried commands", "internal/kv/kv.go",
		"if c.Seq == s.seq {", "if false {"},
	{"record a flush at the wrong log position", "internal/lsm/compact.go",
		"m.Applied = mem.applied", "m.Applied = db.applied\n		m.Applied.Index++"},
	{"drop tombstones that still hide data", "internal/lsm/compact.go",
		"				if len(overlapping(files, u, u)) > 0 {", "				if false && len(overlapping(files, u, u)) > 0 {"},
	{"compact only part of L0", "internal/lsm/compact.go",
		"c.in[0] = v.levels[0]", "c.in[0] = v.levels[0][:1]"},
	{"reset the log before installing the snapshot", "internal/replica/core.go",
		"	if err := in.Commit(); err != nil {\n		return err\n	}\n	if err := c.log.Reset(wal.Base(meta)); err != nil {\n		return err\n	}",
		"	if err := c.log.Reset(wal.Base(meta)); err != nil {\n		return err\n	}\n	if err := in.Commit(); err != nil {\n		return err\n	}"},
	{"publish a manifest without syncing the table", "internal/lsm/table.go",
		"	return w.f.Sync()", "	return nil"},
	{"publish a manifest without syncing the directory", "internal/vfs/vfs.go",
		"	return fs.SyncDir(filepath.Dir(name))", "	_ = filepath.Dir(name)\n	return nil"},
}

func main() {
	seeds := flag.Int("seeds", 300, "simulator seeds per scenario")
	only := flag.String("run", "", "only mutations whose name contains this")
	parallel := flag.Int("p", 3, "mutations tested at once")
	flag.Parse()
	root, err := os.Getwd()
	check(err)
	tmp, err := os.MkdirTemp("", "mutate")
	check(err)
	defer os.RemoveAll(tmp)

	// A failing baseline would make every mutation look caught.
	base := exec.Command("go", "test", "./internal/raft", "./internal/wal", "./internal/lsm", "./internal/kv", "./internal/replica", "./internal/sim", "-failfast")
	if out, err := base.CombinedOutput(); err != nil {
		check(fmt.Errorf("tests fail without any mutation:\n%s", out))
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, *parallel)
	survived, total := 0, 0
	for i, m := range mutations {
		if !strings.Contains(m.name, *only) {
			continue
		}
		total++
		path := filepath.Join(root, m.file)
		src, err := os.ReadFile(path)
		check(err)
		if n := strings.Count(string(src), m.old); n != 1 {
			check(fmt.Errorf("mutation %q matches %d places in %s", m.name, n, m.file))
		}
		mutated := filepath.Join(tmp, fmt.Sprintf("%d.go", i))
		check(os.WriteFile(mutated, []byte(strings.Replace(string(src), m.old, m.new, 1)), 0o644))
		overlay, err := json.Marshal(map[string]any{"Replace": map[string]string{path: mutated}})
		check(err)
		cfg := filepath.Join(tmp, fmt.Sprintf("%d.json", i))
		check(os.WriteFile(cfg, overlay, 0o644))

		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			vet := exec.Command("go", "build", "-overlay", cfg, "./internal/...")
			if out, err := vet.CombinedOutput(); err != nil {
				check(fmt.Errorf("mutation %q does not compile:\n%s", m.name, out))
			}
			start := time.Now()
			var by []string
			for _, tc := range []struct{ label, pkg, args string }{
				{"simulator", "./internal/sim", fmt.Sprintf("-run=TestScenarios -failfast -seeds=%d", *seeds)},
				{"unit tests", "./internal/raft ./internal/wal ./internal/lsm ./internal/kv ./internal/replica", "-failfast"},
			} {
				args := append([]string{"test", "-overlay", cfg}, strings.Fields(tc.pkg)...)
				if exec.Command("go", append(args, strings.Fields(tc.args)...)...).Run() != nil {
					by = append(by, tc.label)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			verdict := "caught by " + strings.Join(by, " and ")
			if len(by) == 0 {
				verdict = "SURVIVED"
				survived++
			}
			fmt.Printf("%-55s %s (%.0fs)\n", m.name, verdict, time.Since(start).Seconds())
		}()
	}
	wg.Wait()
	fmt.Printf("\n%d of %d mutations caught\n", total-survived, total)
	if survived > 0 {
		os.Exit(1)
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "mutate:", err)
		os.Exit(2)
	}
}
