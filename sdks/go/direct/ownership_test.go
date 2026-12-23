package direct

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

func TestAutonomousEntryPointInventory(t *testing.T) {
	// Each entry has a lifecycle owner documented in docs/verification.md.
	expected := map[string]int{
		"runtime.go/register/context.AfterFunc":                              1,
		"runtime.go/runDedicated/go":                                         1,
		"internal/broker/receiver.go/run/go":                                 2,
		"internal/broker/receiver.go/runSelection/go":                        1,
		"internal/broker/persistence.go/updateBefore/time.After":             1,
		"internal/broker/push_settlement.go/updateSettlement/time.After":     1,
		"internal/broker/publish.go/bind/time.After":                         1,
		"internal/broker/lifecycle.go/waitPull/time.After":                   1,
		"internal/broker/handoff.go/handoffDelay/time.After":                 1,
		"internal/connectapi/api.go/call/context.AfterFunc":                  1,
		"runtime.go/Open/reader.SubscribeMany":                               1,
		"internal/hitchstore/receiver.go/SubscribeMany/reader.SubscribeMany": 1,
		"internal/hitchstore/batch.go/Controls/reader.WatchAssignments":      1,
		"internal/broker/receiver.go/run/reader.Watch":                       1,
		"internal/broker/receiver.go/start/reader.open":                      1,
	}
	found := map[string]int{}
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fn, func(node ast.Node) bool {
				kind := ""
				switch n := node.(type) {
				case *ast.GoStmt:
					kind = "go"
				case *ast.CallExpr:
					if selector, ok := n.Fun.(*ast.SelectorExpr); ok {
						switch selector.Sel.Name {
						case "SubscribeMany", "WatchAssignments", "Watch", "open":
							kind = "reader." + selector.Sel.Name
						}
						if pkg, ok := selector.X.(*ast.Ident); ok {
							name := pkg.Name + "." + selector.Sel.Name
							if pkg.Name == "time" {
								switch selector.Sel.Name {
								case "After", "AfterFunc", "NewTimer", "NewTicker", "Tick":
									kind = name
								}
							} else if name == "context.AfterFunc" {
								kind = name
							}
						}
					}
				}
				if kind != "" {
					key := filepath.ToSlash(path) + "/" + fn.Name.Name + "/" + kind
					found[key]++
					if found[key] > expected[key] {
						t.Errorf("unclassified lifecycle entry point: %s", key)
					}
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for key, count := range expected {
		if found[key] != count {
			t.Errorf("update lifecycle inventory for %s: found=%d expected=%d", key, found[key], count)
		}
	}
}
