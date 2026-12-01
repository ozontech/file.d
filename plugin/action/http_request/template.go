package http_request

import (
	"net/url"
	"strings"
	"text/template"
	"text/template/parse"
)

func newAddressTemplate(address string) (*template.Template, error) {
	return template.New("").Funcs(template.FuncMap{
		"default": func(defaultValue string, value any) any {
			if value == nil || value == "" {
				return escapeURLValue(defaultValue)
			}
			return value
		},
	}).Parse(address)
}

// escapeURLValue percent-encodes the value so it can be safely embedded into
// a path segment or a query value without changing the URL structure.
func escapeURLValue(value string) string {
	return strings.ReplaceAll(url.QueryEscape(value), "+", "%20")
}

func getRequiredParams(tmpl *template.Template) map[string]struct{} {
	required := make(map[string]struct{})
	if tmpl == nil || tmpl.Tree == nil || tmpl.Tree.Root == nil {
		return required
	}
	collectRequiredParams(tmpl.Tree.Root, required)
	return required
}

func collectRequiredParams(node parse.Node, required map[string]struct{}) {
	switch n := node.(type) {
	case *parse.ListNode:
		if n == nil {
			return
		}
		for _, child := range n.Nodes {
			collectRequiredParams(child, required)
		}
	case *parse.ActionNode:
		collectPipeParams(n.Pipe, required)
	case *parse.IfNode:
		collectPipeParams(n.Pipe, required)
		collectRequiredParams(n.List, required)
		collectRequiredParams(n.ElseList, required)
	case *parse.RangeNode:
		collectPipeParams(n.Pipe, required)
		collectRequiredParams(n.List, required)
		collectRequiredParams(n.ElseList, required)
	case *parse.WithNode:
		collectPipeParams(n.Pipe, required)
		collectRequiredParams(n.List, required)
		collectRequiredParams(n.ElseList, required)
	case *parse.TemplateNode:
		collectPipeParams(n.Pipe, required)
	}
}

func collectPipeParams(pipe *parse.PipeNode, required map[string]struct{}) {
	if pipe == nil {
		return
	}
	for _, cmd := range pipe.Cmds {
		if len(cmd.Args) == 0 {
			continue
		}
		if ident, ok := cmd.Args[0].(*parse.IdentifierNode); ok && ident.Ident == "default" {
			return
		}
	}
	for _, cmd := range pipe.Cmds {
		for _, arg := range cmd.Args {
			collectNodeParams(arg, required)
		}
	}
}

func collectNodeParams(node parse.Node, required map[string]struct{}) {
	switch n := node.(type) {
	case *parse.FieldNode:
		if len(n.Ident) > 0 {
			required[n.Ident[0]] = struct{}{}
		}
	case *parse.ChainNode:
		collectNodeParams(n.Node, required)
	case *parse.PipeNode:
		collectPipeParams(n, required)
	case *parse.CommandNode:
		for _, arg := range n.Args {
			collectNodeParams(arg, required)
		}
	}
}
