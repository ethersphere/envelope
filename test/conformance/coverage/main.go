// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Command coverage reports which operations of bee's OpenAPI spec the
// conformance suite sends requests to. Run the suite with BEE_COVERAGE_FILE
// set, then:
//
//	go run ./test/conformance/coverage -requests <file> [-spec ../bee/openapi/Swarm.yaml] [-prefix /chunks,/soc]
//
// An operation counts as covered when the suite sent at least one request
// with its method to a path that matches its template, whatever the answer.
// Requests under /v1 count for the route without the prefix.
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
)

// operation is one method on one path template of the spec.
type operation struct {
	method, path string
	match        *regexp.Regexp
}

func main() {
	spec := flag.String("spec", "../bee/openapi/Swarm.yaml", "bee's OpenAPI spec")
	requests := flag.String("requests", "", "file the suite wrote with BEE_COVERAGE_FILE")
	prefix := flag.String("prefix", "", "comma-separated path prefixes to report on (default: all)")
	flag.Parse()
	if *requests == "" {
		fmt.Fprintln(os.Stderr, "need -requests: run the suite with BEE_COVERAGE_FILE=<file> first")
		os.Exit(2)
	}

	ops, err := readSpec(*spec)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	sent, err := readRequests(*requests)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	var prefixes []string
	if *prefix != "" {
		prefixes = strings.Split(*prefix, ",")
	}
	hit := coveredOps(ops, sent)
	var covered, uncovered []string
	for i, op := range ops {
		if !hasPrefix(op.path, prefixes) {
			continue
		}
		line := op.method + " " + op.path
		if hit[i] {
			covered = append(covered, line)
		} else {
			uncovered = append(uncovered, line)
		}
	}
	total := len(covered) + len(uncovered)
	out := os.Stdout
	fmt.Fprintf(out, "covered %d of %d operations\n\nuncovered:\n", len(covered), total)
	for _, l := range uncovered {
		fmt.Fprintln(out, "  "+l)
	}
	fmt.Fprintln(out, "\ncovered:")
	for _, l := range covered {
		fmt.Fprintln(out, "  "+l)
	}
}

// pathKey matches a path entry of the spec ("  /chunks/{address}:" or the
// quoted form); methodKey matches an operation under it.
var (
	pathKey   = regexp.MustCompile(`^  "?(/[^":]*)"?:\s*$`)
	methodKey = regexp.MustCompile(`^    (get|put|post|delete|head|patch|options):\s*$`)
)

// readSpec returns the spec's operations. It reads the paths section line
// by line: path keys at two spaces of indentation, methods at four.
func readSpec(path string) ([]operation, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open spec: %w", err)
	}
	defer f.Close()

	var (
		ops     []operation
		inPaths bool
		current string
	)
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "paths:":
			inPaths = true
		case inPaths && line != "" && !strings.HasPrefix(line, " ") && !strings.HasPrefix(line, "#"):
			inPaths = false
		case inPaths && pathKey.MatchString(line):
			current = pathKey.FindStringSubmatch(line)[1]
		case inPaths && current != "" && methodKey.MatchString(line):
			m := strings.ToUpper(methodKey.FindStringSubmatch(line)[1])
			ops = append(ops, operation{method: m, path: current, match: templateRegexp(current)})
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read spec: %w", err)
	}
	if len(ops) == 0 {
		return nil, errors.New("no operations found in the spec")
	}
	return ops, nil
}

// templateRegexp turns a path template into a regexp. A parameter matches
// one path segment, except a trailing {path}, which may hold slashes.
func templateRegexp(tmpl string) *regexp.Regexp {
	quoted := regexp.QuoteMeta(tmpl)
	// QuoteMeta escapes the braces; match the escaped form.
	escParam := regexp.MustCompile(`\\\{[^}]+\\\}`)
	locs := escParam.FindAllStringIndex(quoted, -1)
	var b strings.Builder
	last := 0
	for i, loc := range locs {
		b.WriteString(quoted[last:loc[0]])
		if i == len(locs)-1 && loc[1] == len(quoted) && strings.Contains(quoted[loc[0]:loc[1]], "path") {
			b.WriteString(`.*`)
		} else {
			b.WriteString(`[^/]+`)
		}
		last = loc[1]
	}
	b.WriteString(quoted[last:])
	return regexp.MustCompile(`^` + b.String() + `/?$`)
}

// readRequests returns the sent requests as "METHOD path" lines, sorted and
// without duplicates.
func readRequests(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read requests: %w", err)
	}
	seen := map[string]bool{}
	for _, l := range strings.Split(string(data), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			seen[l] = true
		}
	}
	out := make([]string, 0, len(seen))
	for l := range seen {
		out = append(out, l)
	}
	sort.Strings(out)
	return out, nil
}

// coveredOps reports, by index into ops, which operations the sent requests
// reach. A request counts for the operations whose template matches it; if
// one of them is a literal path (e.g. /chunks/stream), only that one counts,
// not the parameterized ones it also matches (e.g. /chunks/{address}).
func coveredOps(ops []operation, sent []string) map[int]bool {
	hit := map[int]bool{}
	for _, s := range sent {
		method, path, ok := strings.Cut(s, " ")
		if !ok {
			continue
		}
		path = strings.TrimPrefix(path, "/v1")
		var literal, templated []int
		for i, op := range ops {
			if op.method != method || !op.match.MatchString(path) {
				continue
			}
			if strings.Contains(op.path, "{") {
				templated = append(templated, i)
			} else {
				literal = append(literal, i)
			}
		}
		if len(literal) == 0 {
			literal = templated
		}
		for _, i := range literal {
			hit[i] = true
		}
	}
	return hit
}

func hasPrefix(path string, prefixes []string) bool {
	if len(prefixes) == 0 {
		return true
	}
	for _, p := range prefixes {
		if strings.HasPrefix(path, p) {
			return true
		}
	}
	return false
}
