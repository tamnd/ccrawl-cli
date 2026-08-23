package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProfileOffWritesNothing(t *testing.T) {
	dir := t.TempDir()
	p, err := startProfile("", "whatever")
	if err != nil {
		t.Fatal(err)
	}
	if p != nil {
		t.Fatal("no directory was asked for and a profile was started anyway")
	}
	if line := p.stop(); line != "" {
		t.Fatalf("a run that was not profiling reports %q", line)
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 0 {
		t.Fatalf("a run that was not profiling left %d files behind", len(ents))
	}
}

func TestProfileWritesBothFilesUnderItsName(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "profiles")
	p, err := startProfile(dir, "288w-6writers")
	if err != nil {
		t.Fatal(err)
	}
	line := p.stop()

	for _, name := range []string{"288w-6writers.cpu.pprof", "288w-6writers.heap.pprof"} {
		st, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("the run did not write %s: %v", name, err)
		}
		if st.Size() == 0 {
			t.Fatalf("%s is empty, so there is nothing to compare", name)
		}
		if !strings.Contains(line, name) {
			t.Fatalf("the summary line does not name %s: %s", name, line)
		}
	}
}

func TestProfileSlugKeepsANameUsableAsAFileName(t *testing.T) {
	cases := map[string]string{
		"288w-6writers": "288w-6writers",
		"a/b":           "a-b",
		"../../etc":     "etc",
		"":              "run",
		"///":           "run",
		"no extract":    "no-extract",
	}
	for in, want := range cases {
		if got := profileSlug(in); got != want {
			t.Fatalf("%q slugs as %q and should slug as %q", in, got, want)
		}
	}
}

func TestProfileWithNoNameStillHasOne(t *testing.T) {
	dir := t.TempDir()
	p, err := startProfile(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	defer p.stop()
	if p.name != "run" {
		t.Fatalf("a profile with no name is called %q", p.name)
	}
}
