package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
)

// Profiling a run so two runs can be compared.
//
// Every performance question on this fleet so far has been settled by the
// timing line, which says which phase of the pool held the time, and that is
// the right first question. It stops being enough as soon as the answer is a
// phase rather than a knob. The pool spending 55 percent of itself extracting
// says extraction is the cost and does not say which of the four passes inside
// it is, and a run holding 4.5 GB resident says nothing at all about where,
// since the timing line does not measure memory.
//
// So the run can be asked to write a CPU profile and a heap profile, into a
// directory, under a name the caller picks. The name is the point: pprof can
// diff two profiles with -base, and a diff is what a change is worth judging
// on, so the two runs being compared have to be told apart on disk. A single
// file that every run overwrites is a profile of the last thing anybody tried.
//
// The heap profile is taken at the end of the run and before anything is
// closed, because the encoders hold their buffers until they are sealed and a
// profile taken after that has already lost the thing it was opened to find.

// runProfile is the pair of profiles one run writes.
type runProfile struct {
	dir  string
	name string
	cpu  *os.File
}

// startProfile begins a CPU profile when a directory was asked for.
//
// An empty directory means no profiling and no files, which is every run the
// fleet does: profiling costs a few percent and writes tens of megabytes, and
// neither is something a unit that is up for months should be paying by
// default.
func startProfile(dir, name string) (*runProfile, error) {
	if dir == "" {
		return nil, nil
	}
	if name == "" {
		name = "run"
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("profile dir: %w", err)
	}
	p := &runProfile{dir: dir, name: profileSlug(name)}
	f, err := os.Create(filepath.Join(p.dir, p.name+".cpu.pprof"))
	if err != nil {
		return nil, fmt.Errorf("cpu profile: %w", err)
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("cpu profile: %w", err)
	}
	p.cpu = f
	return p, nil
}

// stop ends the CPU profile and writes the heap, and reports what it wrote so
// the run's own summary can say where to look.
//
// It runs a GC first. A heap profile is of what is reachable at the last
// collection, so without one it reports a heap that includes whatever the run
// finished with and had not yet dropped, and the question being asked is what
// the run was holding rather than what it had not got round to freeing.
func (p *runProfile) stop() string {
	if p == nil {
		return ""
	}
	pprof.StopCPUProfile()
	_ = p.cpu.Close()

	heap := filepath.Join(p.dir, p.name+".heap.pprof")
	f, err := os.Create(heap)
	if err != nil {
		return fmt.Sprintf("profiles: wrote the CPU profile to %s and could not write the heap: %v", p.cpu.Name(), err)
	}
	defer func() { _ = f.Close() }()
	runtime.GC()
	if err := pprof.WriteHeapProfile(f); err != nil {
		return fmt.Sprintf("profiles: wrote the CPU profile to %s and could not write the heap: %v", p.cpu.Name(), err)
	}
	return fmt.Sprintf("profiles: %s and %s, compare two runs with go tool pprof -base", p.cpu.Name(), heap)
}

// profileSlug keeps a caller's name usable as a file name, since it is going to
// be something like "288w-6writers" typed on a command line and a stray slash
// in it would write the profile somewhere nobody is looking for it.
func profileSlug(s string) string {
	keep := func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		case r == '-', r == '_', r == '.':
			return r
		default:
			return '-'
		}
	}
	out := strings.Map(keep, s)
	out = strings.Trim(out, "-.")
	if out == "" {
		return "run"
	}
	return out
}
