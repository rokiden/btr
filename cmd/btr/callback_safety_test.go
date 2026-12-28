package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// TestCallbackBodiesCallNoTorrentOrClientMethods guards the rule that synchronous callbacks run while the library may
// hold its locks. A callback must not call torrent or client methods, which take those locks or read state that
// the library is changing. The check parses the callback code and fails on a forbidden selector. PeerClass is
// allowed: the fork documents it as safe in callbacks.
func TestCallbackBodiesCallNoTorrentOrClientMethods(t *testing.T) {
	forbidden := map[string]bool{
		"Torrent":      true,
		"InfoHash":     true,
		"NumPieces":    true,
		"GotInfo":      true,
		"Info":         true,
		"Closed":       true,
		"Close":        true,
		"Drop":         true,
		"SetInfoBytes": true,
	}
	// Each entry is a function whose body runs in a callback, or is called from one. Function literals inside a
	// listed function are checked with it.
	callbackCode := map[string][]string{
		"main.go":                {"newClientConfig", "peerDescription", "logPeerBitfield", "summarizeBitfield"},
		"master_availability.go": {"install", "onPeerConnAdded", "onPeerClosed", "onReadMessage", "claimFromMessage", "packBitfield", "push", "pushClaim", "enqueueLocked"},
		"metrics.go":             {"install", "onPeerConnAdded", "onPeerConnClosed", "onReadMessage"},
	}

	fset := token.NewFileSet()
	for file, names := range callbackCode {
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		want := make(map[string]bool, len(names))
		for _, n := range names {
			want[n] = true
		}
		found := make(map[string]bool)
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			if fn.Recv != nil && len(fn.Recv.List) == 1 {
				name = receiverName(fn.Recv.List[0].Type) + "." + name
			}
			short := fn.Name.Name
			if !want[short] {
				continue
			}
			found[short] = true
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				// Only calls: a type named in a signature, such as torrent.InfoHash, is not a method call.
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				if forbidden[sel.Sel.Name] {
					t.Errorf("%s: %s calls .%s at %s; callbacks must not call torrent or client methods",
						file, name, sel.Sel.Name, fset.Position(sel.Pos()))
				}
				return true
			})
		}
		for _, n := range names {
			if !found[n] {
				t.Errorf("%s: function %s not found; update the callback list", file, n)
			}
		}
	}
}

// receiverName returns the type name of a method receiver, without a pointer.
func receiverName(expr ast.Expr) string {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	if id, ok := expr.(*ast.Ident); ok {
		return id.Name
	}
	return "?"
}
