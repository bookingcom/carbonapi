package tests

import (
	"bufio"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The stock Graphite build enables the zlib-ng gzip decoder with the `zlibng` build tag.
func TestPerfNativeGzipBuildTag(t *testing.T) {
	makefile, err := os.ReadFile("../Makefile")
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`(?m)^TAGS\s*:=\s*-tags\s+([^\s]+)`).FindStringSubmatch(string(makefile))
	if len(match) != 2 {
		t.Fatal("no stock build tags in Makefile")
	}
	tags := strings.Split(match[1], ",")
	if !slices.Contains(tags, "nativegzip") || !slices.Contains(tags, "zlibng") {
		t.Errorf("stock build tags = %v, want nativegzip and zlibng", tags)
	}
}

func TestSpecPairing(t *testing.T) {
	root := ".."
	file, err := os.Open(filepath.Join(root, "docs", "spec", "performance.md"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rules := make(map[string]int)
	scanner := bufio.NewScanner(file)
	for line := 1; scanner.Scan(); line++ {
		rule, ok := strings.CutPrefix(scanner.Text(), "- ")
		if !ok {
			continue
		}
		if previous := rules[rule]; previous != 0 {
			t.Errorf("performance.md:%d: duplicate rule (also on line %d): %q", line, previous, rule)
		}
		rules[rule] = line
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if len(rules) == 0 {
		t.Fatal("performance.md contains no rules")
	}

	paired := make(map[string]token.Position)
	files := token.NewFileSet()
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && path != root && (entry.Name() == "vendor" || entry.Name() == "testdata" || strings.HasPrefix(entry.Name(), ".")) {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		source, err := parser.ParseFile(files, path, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, decl := range source.Decls {
			test, ok := decl.(*ast.FuncDecl)
			if !ok || test.Recv != nil || !strings.HasPrefix(test.Name.Name, "TestPerf") {
				continue
			}
			pos := files.Position(test.Pos())
			title, _, _ := strings.Cut(test.Doc.Text(), "\n")
			if rules[title] == 0 {
				t.Errorf("%s: %s has no matching performance rule: %q", pos, test.Name, title)
				continue
			}
			if previous, ok := paired[title]; ok {
				t.Errorf("%s: rule already paired at %s: %q", pos, previous, title)
			}
			paired[title] = pos
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for rule, line := range rules {
		if _, ok := paired[rule]; !ok {
			t.Errorf("performance.md:%d: rule has no test: %q", line, rule)
		}
	}
}
