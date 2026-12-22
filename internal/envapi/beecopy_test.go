// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// The envelope answers as bee's API does, so it copies bee's statuses and
// messages. These tests read bee's source at the commit the envelope is built
// with and fail when a copy no longer matches: after a bee upgrade, the
// failure names what bee changed.

// readGo returns a Go file's source with Windows line endings made Unix
// ones, so a checkout on Windows reads as one on Linux.
func readGo(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n"))
}

// beeDir returns the directory of the bee module the envelope is built with.
func beeDir(t *testing.T) string {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-m", "-f", "{{.Dir}}", "github.com/ethersphere/bee/v2").Output()
	if err != nil {
		t.Fatalf("find the bee module: %v", err)
	}
	dir := strings.TrimSpace(string(out))
	if dir == "" {
		t.Fatal("the bee module has no directory")
	}
	return dir
}

// jsonhttpStatus is the status of each jsonhttp helper the two APIs answer
// with.
var jsonhttpStatus = map[string]int{
	"OK":                    http.StatusOK,
	"Created":               http.StatusCreated,
	"Accepted":              http.StatusAccepted,
	"NoContent":             http.StatusNoContent,
	"BadRequest":            http.StatusBadRequest,
	"Unauthorized":          http.StatusUnauthorized,
	"PaymentRequired":       http.StatusPaymentRequired,
	"Forbidden":             http.StatusForbidden,
	"NotFound":              http.StatusNotFound,
	"MethodNotAllowed":      http.StatusMethodNotAllowed,
	"RequestTimeout":        http.StatusRequestTimeout,
	"Conflict":              http.StatusConflict,
	"Gone":                  http.StatusGone,
	"RequestEntityTooLarge": http.StatusRequestEntityTooLarge,
	"UnprocessableEntity":   http.StatusUnprocessableEntity,
	"TooManyRequests":       http.StatusTooManyRequests,
	"InternalServerError":   http.StatusInternalServerError,
	"BadGateway":            http.StatusBadGateway,
	"ServiceUnavailable":    http.StatusServiceUnavailable,
	"GatewayTimeout":        http.StatusGatewayTimeout,
}

// httpStatus is the code of each http.Status constant.
var httpStatus = func() map[string]int {
	m := make(map[string]int)
	for code := 100; code < 600; code++ {
		text := http.StatusText(code)
		if text == "" {
			continue
		}
		m[statusConstName(text)] = code
	}
	return m
}()

// statusConstName turns a status text into the name of its http constant:
// "Payment Required" is StatusPaymentRequired.
func statusConstName(text string) string {
	var b strings.Builder
	b.WriteString("Status")
	up := true
	for _, r := range text {
		switch {
		case r == ' ' || r == '-' || r == '\'':
			up = true
			continue
		case up:
			b.WriteString(strings.ToUpper(string(r)))
		default:
			b.WriteRune(r)
		}
		up = false
	}
	switch s := b.String(); s {
	case "StatusRequestUriTooLong":
		return "StatusRequestURITooLong"
	case "StatusHttpVersionNotSupported":
		return "StatusHTTPVersionNotSupported"
	default:
		return s
	}
}

// answer is a status and message an API answers with, and where.
type answer struct {
	status  int
	message string
	pos     string
}

func (a answer) key() string { return fmt.Sprintf("%d %q", a.status, a.message) }

// answers returns every status and message the Go files in dir answer with:
// jsonhttp.<Status>(w, "message"), jsonhttp.Respond(w, http.StatusX,
// "message") and return statements of http.StatusX, "message", with
// messages as string literals or the package's string constants. Messages
// made at run time are skipped.
func answers(t *testing.T, dir string) []answer {
	t.Helper()
	fset := token.NewFileSet()
	var files []*ast.File
	paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range paths {
		if strings.HasSuffix(p, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, p, readGo(t, p), 0)
		if err != nil {
			t.Fatalf("parse %s: %v", p, err)
		}
		files = append(files, f)
	}

	// The package's string constants, and its errors.New variables: bee
	// answers with some of its errors as messages.
	consts := make(map[string]string)
	for _, f := range files {
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok || (g.Tok != token.CONST && g.Tok != token.VAR) {
				continue
			}
			for _, s := range g.Specs {
				v, ok := s.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, name := range v.Names {
					if i >= len(v.Values) {
						continue
					}
					e := v.Values[i]
					if call, ok := e.(*ast.CallExpr); ok && g.Tok == token.VAR {
						sel, ok := call.Fun.(*ast.SelectorExpr)
						if !ok || len(call.Args) != 1 || sel.Sel.Name != "New" {
							continue
						}
						if x, ok := sel.X.(*ast.Ident); !ok || x.Name != "errors" {
							continue
						}
						e = call.Args[0]
					} else if g.Tok == token.VAR {
						continue
					}
					if lit, ok := e.(*ast.BasicLit); ok && lit.Kind == token.STRING {
						consts[name.Name], _ = strconv.Unquote(lit.Value)
					}
				}
			}
		}
	}
	status := func(e ast.Expr) (int, bool) {
		sel, ok := e.(*ast.SelectorExpr)
		if !ok {
			return 0, false
		}
		if x, ok := sel.X.(*ast.Ident); !ok || x.Name != "http" {
			return 0, false
		}
		code, ok := httpStatus[sel.Sel.Name]
		return code, ok
	}

	var out []answer
	for _, f := range files {
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			out = append(out, funcAnswers(fset, fn, consts, status)...)
		}
	}
	return out
}

// local is a variable a function declares with :=.
type local struct {
	value string
	isStr bool      // declared with a string literal
	pos   token.Pos // where it is declared
	scope ast.Node  // the statement it is visible in
	reset bool      // set again in its scope
}

// funcAnswers returns the answers of one function. Its messages are string
// literals, the package's constants, its errors (or their Error()), or the
// function's own variables declared with a string literal and never set
// again.
func funcAnswers(fset *token.FileSet, fn *ast.FuncDecl, consts map[string]string, status func(ast.Expr) (int, bool)) []answer {
	locals := make(map[string][]*local)
	type assign struct {
		name string
		pos  token.Pos
	}
	var assigns []assign
	var stack []ast.Node
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		stack = append(stack, n)
		a, ok := n.(*ast.AssignStmt)
		if !ok {
			return true
		}
		for i, l := range a.Lhs {
			id, ok := l.(*ast.Ident)
			if !ok {
				continue
			}
			if a.Tok != token.DEFINE {
				assigns = append(assigns, assign{id.Name, a.Pos()})
				continue
			}
			v := &local{pos: a.Pos(), scope: stack[len(stack)-2]}
			if len(a.Lhs) == len(a.Rhs) {
				if lit, ok := a.Rhs[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
					s, err := strconv.Unquote(lit.Value)
					v.value, v.isStr = s, err == nil
				}
			}
			locals[id.Name] = append(locals[id.Name], v)
		}
		return true
	})
	// visible returns the variable named id at its use, if the function
	// declares one there.
	visible := func(id *ast.Ident) *local {
		var found *local
		for _, v := range locals[id.Name] {
			if v.pos < id.Pos() && v.scope.Pos() <= id.Pos() && id.Pos() < v.scope.End() &&
				(found == nil || v.pos > found.pos) {
				found = v
			}
		}
		return found
	}
	for _, a := range assigns {
		for _, v := range locals[a.name] {
			if v.pos < a.pos && a.pos < v.scope.End() {
				v.reset = true
			}
		}
	}
	var message func(e ast.Expr) (string, bool)
	message = func(e ast.Expr) (string, bool) {
		switch e := e.(type) {
		case *ast.BasicLit:
			if e.Kind != token.STRING {
				return "", false
			}
			s, err := strconv.Unquote(e.Value)
			return s, err == nil
		case *ast.Ident:
			if v := visible(e); v != nil {
				return v.value, v.isStr && !v.reset
			}
			s, ok := consts[e.Name]
			return s, ok
		case *ast.CallExpr:
			// err.Error()
			sel, ok := e.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "Error" || len(e.Args) != 0 {
				return "", false
			}
			return message(sel.X)
		}
		return "", false
	}

	var out []answer
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			sel, ok := n.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if x, ok := sel.X.(*ast.Ident); !ok || x.Name != "jsonhttp" {
				return true
			}
			pos := fset.Position(n.Pos()).String()
			if sel.Sel.Name == "Respond" && len(n.Args) == 3 {
				code, ok1 := status(n.Args[1])
				msg, ok2 := message(n.Args[2])
				if ok1 && ok2 {
					out = append(out, answer{code, msg, pos})
				}
				return true
			}
			code, ok := jsonhttpStatus[sel.Sel.Name]
			if !ok || len(n.Args) != 2 {
				return true
			}
			if msg, ok := message(n.Args[1]); ok {
				out = append(out, answer{code, msg, pos})
			}
		case *ast.ReturnStmt:
			if len(n.Results) < 2 {
				return true
			}
			code, ok1 := status(n.Results[0])
			msg, ok2 := message(n.Results[1])
			if ok1 && ok2 {
				out = append(out, answer{code, msg, fset.Position(n.Pos()).String()})
			}
		}
		return true
	})
	return out
}

// envelopeOwnAnswers are the answers of the envelope's own: no bee route
// answers them, and each says why.
var envelopeOwnAnswers = map[string]string{
	`400 "invalid chunk address"`: "not reached: the router sends a malformed address to bee, which answers it",
	`400 "stamp is invalid"`:      "D7 in docs/differences.md: bee accepts the stamp, the network refuses the chunk",
}

// TestAnswersAreBees checks that every status and message the envelope's
// handlers answer with is one bee's API answers with, so a message bee
// changes, or a status it moves a message to, fails here instead of drifting.
func TestAnswersAreBees(t *testing.T) {
	bee := make(map[string]bool)
	for _, a := range answers(t, filepath.Join(beeDir(t), "pkg", "api")) {
		bee[a.key()] = true
	}
	if len(bee) < 100 {
		t.Fatalf("found %d answers in bee's API: the parser misses them", len(bee))
	}
	ours := answers(t, ".")
	if len(ours) < 50 {
		t.Fatalf("found %d answers in the envelope: the parser misses them", len(ours))
	}
	var missing []string
	for _, a := range ours {
		if bee[a.key()] {
			continue
		}
		if _, ok := envelopeOwnAnswers[a.key()]; ok {
			continue
		}
		missing = append(missing, fmt.Sprintf("%s: %s", a.pos, a.key()))
	}
	slices.Sort(missing)
	missing = slices.Compact(missing)
	for _, m := range missing {
		t.Errorf("bee's API never answers %s", m)
	}

	// An entry of envelopeOwnAnswers bee now answers, or the envelope no
	// longer does, is stale.
	answered := make(map[string]bool)
	for _, a := range ours {
		answered[a.key()] = true
	}
	for k := range envelopeOwnAnswers {
		if bee[k] {
			t.Errorf("bee's API now answers %s: drop it from envelopeOwnAnswers", k)
		}
		if !answered[k] {
			t.Errorf("the envelope no longer answers %s: drop it from envelopeOwnAnswers", k)
		}
	}
}

// sourceAfter returns the expression that follows the first prefix after
// anchor in a Go file: the text up to the comma or closing bracket that ends
// it, trimmed. After a prefix that opens a brace, it is the text up to the
// closing brace.
func sourceAfter(t *testing.T, path, anchor, prefix string) string {
	t.Helper()
	src := string(readGo(t, path))
	i := strings.Index(src, anchor)
	if i < 0 {
		t.Fatalf("%s: no %q", path, anchor)
	}
	j := strings.Index(src[i:], prefix)
	if j < 0 {
		t.Fatalf("%s: no %q after %q", path, prefix, anchor)
	}
	rest := src[i+j+len(prefix):]
	inBraces := strings.HasSuffix(prefix, "{")
	depth := 0
	for k, r := range rest {
		switch r {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth == 0 {
				return strings.TrimSpace(rest[:k])
			}
			depth--
		case ',':
			if depth == 0 && !inBraces {
				return strings.TrimSpace(rest[:k])
			}
		}
	}
	t.Fatalf("%s: %q after %q never ends", path, prefix, anchor)
	return ""
}

// TestValuesAreBees checks the limits and settings the envelope copies from
// bee against the code bee has them in: a value bee changes fails here.
func TestValuesAreBees(t *testing.T) {
	bee := beeDir(t)
	for _, tc := range []struct {
		name           string
		file, anchor   string
		prefix, want   string
		envelopeCopies bool
	}{{
		name: "PSS send body limit", file: "pkg/api/router.go",
		anchor: `handle("/pss/send/{topic}/{targets}"`, prefix: "NewMaxBodyBytesHandler(",
		want: "swarm.ChunkSize", envelopeCopies: pssBodyLimit == swarm.ChunkSize,
	}, {
		name: "POST /tags body limit", file: "pkg/api/router.go",
		anchor: `handle("/tags",`, prefix: "NewMaxBodyBytesHandler(",
		want: "1024", envelopeCopies: tagBodyLimit == 1024,
	}, {
		name: "PATCH /tags/{id} body limit", file: "pkg/api/router.go",
		anchor: `handle("/tags/{id}"`, prefix: "NewMaxBodyBytesHandler(",
		want: "1024", envelopeCopies: tagBodyLimit == 1024,
	}, {
		name: "GET /tags default limit", file: "pkg/api/tag.go",
		anchor: "func (s *Service) listTagsHandler", prefix: "Limit:",
		want: "100", envelopeCopies: defaultTagsLimit == 100,
	}, {
		name: "pin traversal concurrency", file: "pkg/api/pin.go",
		anchor: "func (s *Service) pinRootHash", prefix: "semaphore.NewWeighted(",
		want: "100", envelopeCopies: pinConcurrency == 100,
	}, {
		name: "API server idle timeout", file: "pkg/node/node.go",
		anchor: "apiServer := &http.Server{", prefix: "IdleTimeout:",
		want: "30 * time.Second", envelopeCopies: beeIdleTimeout == 30*time.Second,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			got := sourceAfter(t, filepath.Join(bee, tc.file), tc.anchor, tc.prefix)
			if got != tc.want {
				t.Errorf("bee's %s is now %s, was %s: update the envelope's copy and this test", tc.file, got, tc.want)
			}
			if !tc.envelopeCopies {
				t.Errorf("the envelope's copy is not bee's %s", tc.want)
			}
		})
	}

	t.Run("CORS allowed headers", func(t *testing.T) {
		list := func(s string) []string {
			var out []string
			for _, e := range strings.Split(s, ",") {
				if e = strings.TrimSpace(e); e != "" {
					out = append(out, e)
				}
			}
			return out
		}
		theirs := list(sourceAfter(t, filepath.Join(bee, "pkg/api/api.go"), "func (s *Service) corsHandler", "allowedHeaders := []string{"))
		ours := list(sourceAfter(t, "router.go", "var corsAllowedHeaders", "[]string{"))
		if !slices.Equal(theirs, ours) {
			t.Errorf("bee's CORS headers are now\n%v\nthe envelope's are\n%v", theirs, ours)
		}
		if len(ours) < 20 {
			t.Errorf("read %d CORS headers: the list was not found", len(ours))
		}
	})
}

// TestAnswersParser checks how answers reads messages from variables: each
// use reads the variable in scope, and a variable set again is skipped.
func TestAnswersParser(t *testing.T) {
	dir := t.TempDir()
	src := `package x

import "errors"

const (
	msgConst = "from a const"
	errorMsg = "outer"
)

var errVar = errors.New("from an error")

func h(w any, err error) {
	if err != nil {
		errorMsg := "first"
		jsonhttp.BadRequest(w, errorMsg)
	}
	if err == nil {
		errorMsg := "second"
		jsonhttp.NotFound(w, errorMsg)
	}
	jsonhttp.Forbidden(w, errorMsg)
	changed := "before"
	changed = "after"
	jsonhttp.Conflict(w, changed)
	jsonhttp.Gone(w, msgConst)
	jsonhttp.InternalServerError(w, errVar.Error())
	jsonhttp.BadGateway(w, errVar)
}

func g() (int, string) {
	return http.StatusAccepted, "from a return"
}
`
	if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	found := answers(t, dir)
	got := make([]string, 0, len(found))
	for _, a := range found {
		got = append(got, a.key())
	}
	want := []string{
		`400 "first"`,
		`404 "second"`,
		`403 "outer"`,
		`410 "from a const"`,
		`500 "from an error"`,
		`502 "from an error"`,
		`202 "from a return"`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// beeFuncs are the bee functions the envelope copies or mirrors, with the
// envelope code that follows each and a fingerprint of the function at the
// bee commit the envelope is built with (comments aside). When bee changes
// one, its fingerprint no longer matches: port the change, then pin the new
// fingerprint. Functions they call are not covered.
var beeFuncs = []struct {
	file, fn, copy, fingerprint string
}{
	{"pkg/api/accesscontrol.go", "actDecryptionHandler", "actDecrypt (act.go)", "cabfecfc63705bed"},
	{"pkg/api/accesscontrol.go", "actEncryptionHandler", "actEncrypt (act.go)", "e2abe93026fdc27f"},
	{"pkg/api/accesscontrol.go", "actListGranteesHandler", "granteeGetHandler (grantee.go)", "500eba806c6d0847"},
	{"pkg/api/accesscontrol.go", "actCreateGranteesHandler", "granteeWriteHandler (grantee.go)", "8e0e9c4fd7d98cc6"},
	{"pkg/api/accesscontrol.go", "actGrantRevokeHandler", "granteeWriteHandler (grantee.go)", "a85f0077524bea1b"},
	{"pkg/api/api.go", "corsHandler", "corsAllowedHeaders and the CORS middleware (router.go)", "64493d364e65de37"},
	{"pkg/api/bytes.go", "bytesUploadHandler", "bytesPostHandler (bytes_post.go)", "756700fd54ec6eb7"},
	{"pkg/api/bytes.go", "bytesGetHandler", "bytesGetHandler (bytes.go)", "8562f3e4404de642"},
	{"pkg/api/bzz.go", "bzzUploadHandler", "bzzPostHandler (bzz_post.go)", "30e859d6dffd8acb"},
	{"pkg/api/bzz.go", "fileUploadHandler", "bzzPostHandler (bzz_post.go)", "fa58cbd923a9d2ba"},
	{"pkg/api/chunk_stream.go", "chunkStreamHandler", "chunkStreamHandler (chunk_stream.go)", "34695c170a8a613e"},
	{"pkg/api/chunk_stream.go", "run", "chunkStream.run (chunk_stream.go)", "b760f033d39eac88"},
	{"pkg/api/chunk_stream.go", "serveQueue", "serveQueue (chunk_stream.go)", "bf1949ae0117af99"},
	{"pkg/api/chunk_stream.go", "watch", "chunkStream.watch (chunk_stream.go)", "0c82eecc8b98c169"},
	{"pkg/api/chunk_stream.go", "ping", "chunkStream.ping (chunk_stream.go)", "9550702dc3d48458"},
	{"pkg/api/chunk_stream.go", "keepaliveWriteFailed", "keepaliveWriteFailed (chunk_stream.go)", "b97f9d219d4aabe3"},
	{"pkg/api/chunk_stream.go", "setKeepaliveHandlers", "chunkStream.setKeepaliveHandlers (chunk_stream.go)", "c08530f0d09cccb7"},
	{"pkg/api/chunk_stream.go", "read", "chunkStream.read (chunk_stream.go)", "3962bc19e13cf95b"},
	{"pkg/api/chunk_stream.go", "enqueue", "enqueue (chunk_stream.go)", "41d32f28729750ff"},
	{"pkg/api/chunk_stream.go", "send", "chunkStream.send (chunk_stream.go)", "8045b257d47e659f"},
	{"pkg/api/chunk_stream.go", "handleGet", "chunkStream.handleGet (chunk_stream.go)", "397ab73018b702b6"},
	{"pkg/api/chunk_stream.go", "chunkForAddress", "chunkForAddress (chunk_stream.go)", "a5b7231510bd3d02"},
	{"pkg/api/chunk_stream.go", "handlePut", "chunkStream.handlePut (chunk_stream.go)", "37c9a89248e247cc"},
	{"pkg/api/chunk_stream.go", "stampErrorReply", "stampErrorReply (chunk_stream.go)", "2814b26c6c455c77"},
	{"pkg/api/chunk_stream.go", "stamp", "chunkStream.stamp (chunk_stream.go)", "321a9e2ac96d40e0"},
	{"pkg/api/chunk_stream.go", "presignedStamp", "chunkStream.presignedStamp (chunk_stream.go)", "ac2d680f3905426d"},
	{"pkg/api/chunk_stream.go", "nodeStamp", "chunkStream.nodeStamp (chunk_stream.go)", "1f99985a3db8d566"},
	{"pkg/api/dirs.go", "dirUploadHandler", "bzzDirPostHandler (bzz_dir.go)", "1c853c81320c0e40"},
	{"pkg/api/dirs.go", "storeDir", "storeDir (bzz_dir.go)", "90524a944b2b75e1"},
	{"pkg/api/bzz.go", "bzzDownloadHandler", "bzzGetHandler (bzz.go)", "26675eb1207bd96d"},
	{"pkg/api/bzz.go", "serveReference", "bzzGetHandler (bzz.go)", "5290c965afa052a3"},
	{"pkg/api/bzz.go", "resolveFeed", "resolveFeed (bzz.go)", "d6fbca1919982314"},
	{"pkg/api/bzz.go", "downloadHandler", "serveJoined (bytes.go)", "602c28444fb5f47a"},
	{"pkg/api/chunk.go", "chunkUploadHandler", "chunkPostHandler (router.go), storeChunk (chunk_stored.go)", "8ad1bf671f96889d"},
	{"pkg/api/chunk.go", "chunkGetHandler", "chunkGetHandler (router.go)", "d6434f12e6e3bedd"},
	{"pkg/api/feed.go", "feedPostHandler", "feedPostHandler (feeds.go)", "18496aa219ef323c"},
	{"pkg/api/soc.go", "socUploadHandler", "socPostHandler (soc.go)", "2c2ad4d790e56c04"},
	{"pkg/api/soc.go", "socGetHandler", "socGetHandler (soc.go)", "1b0c0c3f379ffb60"},
	{"pkg/api/pss.go", "pssPostHandler", "pssSendHandler (pss.go)", "2ad963f908304fc4"},
	{"pkg/api/pin.go", "pinRootHash", "pinHandler (pins.go)", "f524f93f2306a73d"},
	{"pkg/api/pin.go", "unpinRootHash", "unpinHandler (pins.go)", "d29393761329e6df"},
	{"pkg/api/pin.go", "getPinnedRootHash", "getPinHandler (pins.go)", "c59bff52180ea085"},
	{"pkg/api/pin.go", "listPinnedRootHashes", "listPinsHandler (pins.go)", "40a59228d957df38"},
	{"pkg/api/pin.go", "pinIntegrityHandler", "pinCheckHandler (pins.go)", "fabdd7de963f8d6e"},
	{"pkg/api/tag.go", "createTagHandler", "createTagHandler (tags.go)", "96469dd4e3b29d7e"},
	{"pkg/api/tag.go", "getTagHandler", "getTagHandler (tags.go)", "49902304e69f6329"},
	{"pkg/api/tag.go", "deleteTagHandler", "deleteTagHandler (tags.go)", "d330c3a1d26dc271"},
	{"pkg/api/tag.go", "doneSplitHandler", "doneSplitHandler (tags.go)", "2e02429c69e87eed"},
	{"pkg/api/tag.go", "listTagsHandler", "listTagsHandler (tags.go)", "23428d76f328e71a"},
	{"pkg/api/stewardship.go", "stewardshipGetHandler", "stewardshipGetHandler (stewardship.go)", "e597314a90df9be9"},
	{"pkg/api/stewardship.go", "stewardshipPutHandler", "stewardshipPutHandler (stewardship.go)", "4fbbd2d4a53ae8fa"},
	{"pkg/api/postage.go", "postageGetStampsHandler", "stampsHandler (stamps.go)", "d978770a9eda21a2"},
	{"pkg/api/postage.go", "postageGetStampHandler", "stampHandler (stamps.go)", "aab949e588e16154"},
	{"pkg/api/postage.go", "postageGetStampBucketsHandler", "stampBucketsHandler (stamps.go)", "3939646ab2330783"},
	{"pkg/api/postage.go", "postageUpdateLabelHandler", "stampLabelHandler (batches.go)", "cf973ac9c613b7be"},
	{"pkg/api/postage.go", "postageGetAllBatchesHandler", "batchesHandler (batches.go)", "76dbd7a3e6d2caf3"},
	{"pkg/api/postage.go", "postageGetBatchHandler", "batchHandler (batches.go)", "799b3d5694b87c5b"},
	{"pkg/api/postage.go", "estimateBatchTTL", "the TTL in stamps.go", "c62781a36f4db092"},
}

// TestBeeFuncsUnchanged checks that the bee functions the envelope copies
// are the ones it copied.
func TestBeeFuncsUnchanged(t *testing.T) {
	bee := beeDir(t)
	files := make(map[string]*ast.File)
	fset := token.NewFileSet()
	for _, f := range beeFuncs {
		file, ok := files[f.file]
		if !ok {
			var err error
			// Without parser.ParseComments: a comment bee rewords is no change.
			path := filepath.Join(bee, f.file)
			file, err = parser.ParseFile(fset, path, readGo(t, path), 0)
			if err != nil {
				t.Fatal(err)
			}
			files[f.file] = file
		}
		var decl *ast.FuncDecl
		for _, d := range file.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && fn.Name.Name == f.fn {
				decl = fn
			}
		}
		if decl == nil {
			t.Errorf("bee's %s no longer has %s: the envelope's %s copies it", f.file, f.fn, f.copy)
			continue
		}
		var b strings.Builder
		if err := printer.Fprint(&b, fset, decl); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256([]byte(b.String()))
		if got := hex.EncodeToString(sum[:8]); got != f.fingerprint {
			t.Errorf("bee's %s changed in %s: port the change to the envelope's %s, then set its fingerprint to %q", f.fn, f.file, f.copy, got)
		}
	}
}

const (
	beeModule      = "github.com/ethersphere/bee/v2/"
	envelopeModule = "github.com/ethersphere/envelope/"
)

// copiedImportPrefixes are the bee packages copied into the envelope. A
// copied file's imports of these packages are rewritten before the
// comparison. pkg/encryption itself is not copied: storer still reads its
// ReferenceSize, so the copies keep importing bee's encryption.
var copiedImportPrefixes = []string{
	"pkg/encryption/store",
	"pkg/encryption/elgamal",
	"pkg/file/redundancy/getter",
	"pkg/file/pipeline/builder",
	"pkg/file/pipeline/encryption",
	"pkg/file/pipeline/feeder",
	"pkg/file/pipeline/hashtrie",
	"pkg/file/pipeline/store",
	"pkg/file/pipeline/bmt",
	"pkg/file/pipeline/mock",
	"pkg/file/pipeline",
	"pkg/file/redundancy",
	"pkg/file/loadsave",
	"pkg/file/joiner",
	"pkg/file/testing",
	"pkg/file",
	"pkg/manifest/mantaray",
	"pkg/manifest/simple",
	"pkg/manifest",
	"pkg/feeds/factory",
	"pkg/feeds/sequence",
	"pkg/feeds/testing",
	"pkg/feeds",
	"pkg/replicas",
	"pkg/traversal",
	"pkg/resolver/client/ens",
	"pkg/resolver/client/mock",
	"pkg/resolver/client",
	"pkg/resolver/cidv1",
	"pkg/resolver/mock",
	"pkg/resolver/multiresolver",
	"pkg/resolver",
	"pkg/log/httpaccess",
	"pkg/bigint",
	"pkg/pss",
	"pkg/jsonhttp",
}

// copiedTrees are the bee package trees copied whole, tests included.
// pkg/file/splitter and pkg/file/addresses are left in bee: neither the
// envelope nor the copied packages import them.
var copiedTrees = []string{
	"pkg/bigint",
	"pkg/file",
	"pkg/manifest",
	"pkg/feeds",
	"pkg/replicas",
	"pkg/traversal",
	"pkg/resolver",
	"pkg/log/httpaccess",
	"pkg/encryption/store",
	"pkg/encryption/elgamal",
	"pkg/jsonhttp",
}

// copiedPSS are the trojan files of bee's pkg/pss. The service in pss.go
// sends through pushsync and stays in bee. Tests that construct that
// service are not copied.
var copiedPSS = []string{
	"trojan.go",
	"trojan_test.go",
	"recipient_fuzz_test.go",
	"mining_test.go",
	"export_test.go",
	"main_test.go",
}

// TestCopiedPackagesUnchanged checks that every envelope copy of a bee
// package is bee's at the local bee tree, comments and the copy note aside.
// A file bee adds or removes fails too.
func TestCopiedPackagesUnchanged(t *testing.T) {
	bee := beeDir(t)
	envelope := filepath.Join("..", "..")
	for _, tree := range copiedTrees {
		beeRoot := filepath.Join(bee, tree)
		for _, beePath := range goFiles(t, beeRoot) {
			rel, err := filepath.Rel(bee, beePath)
			if err != nil {
				t.Fatal(err)
			}
			if skipCopied(rel) {
				continue
			}
			t.Run(rel, func(t *testing.T) {
				theirs := printedGo(t, beePath)
				ours := printedGo(t, filepath.Join(envelope, rel))
				if theirs != ours {
					t.Errorf("bee's %s changed: port the change to the envelope's %s", rel, rel)
				}
			})
		}
		envRoot := filepath.Join(envelope, tree)
		for _, envPath := range goFiles(t, envRoot) {
			rel, err := filepath.Rel(envelope, envPath)
			if err != nil {
				t.Fatal(err)
			}
			if skipCopied(rel) {
				continue
			}
			if _, err := os.Stat(filepath.Join(bee, rel)); err != nil {
				t.Errorf("the envelope has %s, which bee no longer has: drop the copy", rel)
			}
		}
	}
	for _, name := range copiedPSS {
		rel := filepath.Join("pkg", "pss", name)
		t.Run(rel, func(t *testing.T) {
			theirs := printedGo(t, filepath.Join(bee, rel))
			ours := printedGo(t, filepath.Join(envelope, rel))
			if theirs != ours {
				t.Errorf("bee's %s changed: port the change to the envelope's %s", rel, rel)
			}
		})
	}
}

func skipCopied(rel string) bool {
	rel = filepath.ToSlash(rel)
	return strings.HasPrefix(rel, "pkg/file/splitter/") || strings.HasPrefix(rel, "pkg/file/addresses/")
}

// rewriteCopiedImports points bee imports of copied packages at the envelope
// copy, so a bee file can be compared with that copy.
func rewriteCopiedImports(src []byte) []byte {
	for _, prefix := range copiedImportPrefixes {
		src = bytes.ReplaceAll(src, []byte(beeModule+prefix), []byte(envelopeModule+prefix))
	}
	return src
}

// printedGo returns a Go file printed without comments. Imports of copied
// packages are rewritten from bee to the envelope, so a bee file and its
// copy print the same.
func printedGo(t *testing.T, path string) string {
	t.Helper()
	src := rewriteCopiedImports(readGo(t, path))
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	// gofumpt regroups imports once a bee path becomes an envelope path.
	// The comparison is of the code, not of that grouping.
	sortImports(file)
	var b strings.Builder
	if err := printer.Fprint(&b, fset, file); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func sortImports(file *ast.File) {
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.IMPORT {
			continue
		}
		slices.SortFunc(gen.Specs, func(a, b ast.Spec) int {
			return strings.Compare(a.(*ast.ImportSpec).Path.Value, b.(*ast.ImportSpec).Path.Value)
		})
	}
	// One import declaration, so a regrouped block prints like the original.
	var specs []ast.Spec
	var kept []ast.Decl
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if ok && gen.Tok == token.IMPORT {
			specs = append(specs, gen.Specs...)
			continue
		}
		kept = append(kept, decl)
	}
	if len(specs) > 0 {
		slices.SortFunc(specs, func(a, b ast.Spec) int {
			return strings.Compare(a.(*ast.ImportSpec).Path.Value, b.(*ast.ImportSpec).Path.Value)
		})
		// Drop source positions so printer does not keep the original
		// blank lines between import groups.
		for _, spec := range specs {
			imp := spec.(*ast.ImportSpec)
			imp.Path.ValuePos = token.NoPos
			imp.EndPos = token.NoPos
			if imp.Name != nil {
				imp.Name.NamePos = token.NoPos
			}
		}
		file.Decls = append([]ast.Decl{&ast.GenDecl{Tok: token.IMPORT, Lparen: 1, Specs: specs}}, kept...)
	}
}

// goFiles lists the Go files under dir, including subdirectories.
func goFiles(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(path, ".go") {
			out = append(out, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestCopiedHeaderConstantsUnchanged checks that every header-name constant
// in bee's pkg/api is the envelope's, with the same value. A name bee adds,
// drops or rewrites fails here.
func TestCopiedHeaderConstantsUnchanged(t *testing.T) {
	theirs := headerConstants(t, filepath.Join(beeDir(t), "pkg", "api", "api.go"))
	ours := headerConstants(t, "headers.go")
	if len(theirs) < 40 {
		t.Fatalf("found %d header constants in bee's pkg/api: the parser misses them", len(theirs))
	}
	for name, want := range theirs {
		got, ok := ours[name]
		if !ok {
			t.Errorf("bee's pkg/api has header constant %s = %q: copy it to headers.go", name, want)
			continue
		}
		if got != want {
			t.Errorf("bee's %s is now %q, the envelope's is %q: port the change to headers.go", name, want, got)
		}
	}
	for name := range ours {
		if _, ok := theirs[name]; !ok {
			t.Errorf("the envelope has header constant %s that bee's pkg/api no longer has: drop it from headers.go", name)
		}
	}
}

// headerConstants returns the exported string constants of a Go file whose
// names end in Header, plus SwarmOnlyRootChunk, which bee names without that
// suffix. Unexported names such as bee's secFetchSiteHeader are not part of
// the API surface the envelope copied.
func headerConstants(t *testing.T, path string) map[string]string {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, readGo(t, path), 0)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	out := make(map[string]string)
	for _, d := range file.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, s := range g.Specs {
			v, ok := s.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range v.Names {
				if !isHeaderConst(name.Name) || i >= len(v.Values) {
					continue
				}
				lit, ok := v.Values[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				val, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatalf("%s: %s: %v", path, name.Name, err)
				}
				out[name.Name] = val
			}
		}
	}
	return out
}

func isHeaderConst(name string) bool {
	if name == "" || name[0] < 'A' || name[0] > 'Z' {
		return false
	}
	return strings.HasSuffix(name, "Header") || name == "SwarmOnlyRootChunk"
}
