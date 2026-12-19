// Command fitness reads the `go list -json` stream on stdin and prints declaration facts per file.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
)

type listedPackage struct {
	Dir        string
	ImportPath string
	Name       string
	GoFiles    []string
}

type typeFact struct {
	Name     string `json:"name"`
	Exported bool   `json:"exported"`
	Kind     string `json:"kind"`
}

type funcFact struct {
	Name       string `json:"name"`
	Receiver   string `json:"receiver"`
	Exported   bool   `json:"exported"`
	Params     int    `json:"params"`
	Statements int    `json:"statements"`
	Complexity int    `json:"complexity"`
}

type fileFact struct {
	Package   string     `json:"package"`
	Name      string     `json:"name"`
	File      string     `json:"file"`
	Generated bool       `json:"generated"`
	Types     []typeFact `json:"types"`
	Funcs     []funcFact `json:"funcs"`
}

func main() {
	facts, err := run(os.Stdin)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fitness_go_failed error=%q\n", err)
		os.Exit(2)
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", " ")
	if err := encoder.Encode(facts); err != nil {
		fmt.Fprintf(os.Stderr, "fitness_go_failed error=%q\n", err)
		os.Exit(2)
	}
}

func run(input io.Reader) ([]fileFact, error) {
	decoder := json.NewDecoder(input)
	facts := []fileFact{}
	fset := token.NewFileSet()
	for {
		var pkg listedPackage
		err := decoder.Decode(&pkg)
		if errors.Is(err, io.EOF) {
			return facts, nil
		}
		if err != nil {
			return nil, err
		}
		for _, name := range pkg.GoFiles {
			fact, err := parseFile(fset, pkg, filepath.Join(pkg.Dir, name))
			if err != nil {
				return nil, err
			}
			facts = append(facts, fact)
		}
	}
}

func parseFile(fset *token.FileSet, pkg listedPackage, path string) (fileFact, error) {
	file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return fileFact{}, err
	}
	fact := fileFact{
		Package:   pkg.ImportPath,
		Name:      pkg.Name,
		File:      path,
		Generated: ast.IsGenerated(file),
		Types:     []typeFact{},
		Funcs:     []funcFact{},
	}
	for _, decl := range file.Decls {
		switch node := decl.(type) {
		case *ast.GenDecl:
			fact.Types = append(fact.Types, typeFacts(node)...)
		case *ast.FuncDecl:
			fact.Funcs = append(fact.Funcs, funcFacts(node))
		}
	}
	return fact, nil
}

func typeFacts(decl *ast.GenDecl) []typeFact {
	facts := []typeFact{}
	if decl.Tok != token.TYPE {
		return facts
	}
	for _, spec := range decl.Specs {
		typeSpec := spec.(*ast.TypeSpec)
		facts = append(facts, typeFact{
			Name:     typeSpec.Name.Name,
			Exported: typeSpec.Name.IsExported(),
			Kind:     typeKind(typeSpec),
		})
	}
	return facts
}

func typeKind(spec *ast.TypeSpec) string {
	if spec.Assign.IsValid() {
		return "alias"
	}
	switch spec.Type.(type) {
	case *ast.InterfaceType:
		return "interface"
	case *ast.StructType:
		return "struct"
	}
	return "other"
}

func funcFacts(decl *ast.FuncDecl) funcFact {
	fact := funcFact{
		Name:     decl.Name.Name,
		Receiver: receiverName(decl),
		Exported: decl.Name.IsExported(),
		Params:   paramCount(decl.Type.Params),
	}
	if decl.Body != nil {
		fact.Statements, fact.Complexity = bodyMetrics(decl.Body)
	}
	return fact
}

func receiverName(decl *ast.FuncDecl) string {
	if decl.Recv == nil || len(decl.Recv.List) == 0 {
		return ""
	}
	expr := decl.Recv.List[0].Type
	for {
		switch node := expr.(type) {
		case *ast.StarExpr:
			expr = node.X
		case *ast.IndexExpr:
			expr = node.X
		case *ast.IndexListExpr:
			expr = node.X
		case *ast.Ident:
			return node.Name
		default:
			return ""
		}
	}
}

func paramCount(fields *ast.FieldList) int {
	count := 0
	for _, field := range fields.List {
		count += max(len(field.Names), 1)
	}
	return count
}

func bodyMetrics(body *ast.BlockStmt) (int, int) {
	statements, complexity := 0, 1
	ast.Inspect(body, func(node ast.Node) bool {
		statements += boolToInt(isStatement(node))
		complexity += decisionPoints(node)
		return true
	})
	return statements, complexity
}

func isStatement(node ast.Node) bool {
	switch node.(type) {
	case *ast.BlockStmt, *ast.CaseClause, *ast.CommClause:
		return false
	}
	_, isStmt := node.(ast.Stmt)
	return isStmt
}

func decisionPoints(node ast.Node) int {
	switch typed := node.(type) {
	case *ast.IfStmt, *ast.ForStmt, *ast.RangeStmt:
		return 1
	case *ast.CaseClause:
		return boolToInt(typed.List != nil)
	case *ast.CommClause:
		return boolToInt(typed.Comm != nil)
	case *ast.BinaryExpr:
		return boolToInt(typed.Op == token.LAND || typed.Op == token.LOR)
	}
	return 0
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
