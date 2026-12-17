// Package promqlcompat uses upstream Prometheus implementations with the
// function registry and syntax accepted by Mimir.
package promqlcompat

import (
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
)

const legacySmoothing = "holt_winters"
const smoothing = "double_exponential_smoothing"

// NewMimirParser accepts the experimental syntax recognized by Mimir 3.0.
// The frontend applies tenant policy to the successfully parsed expression.
func NewMimirParser() parser.Parser {
	functions := maps.Clone(parser.Functions)
	first := *functions["first_over_time"]
	first.Experimental = true
	functions[first.Name] = &first
	smooth := *functions[smoothing]
	smooth.Experimental = false
	functions[smooth.Name] = &smooth
	functions[legacySmoothing] = &smooth
	for _, name := range []string{"histogram_quantiles", "start_timestamp", "range", "max_of", "min_of"} {
		delete(functions, name)
	}
	return mimirParser{parser.NewParser(parser.Options{
		Functions: functions, EnableExperimentalFunctions: true, ExperimentalDurationExpr: true,
	})}
}

type mimirParser struct {
	parser.Parser
}

func (p mimirParser) ParseExpr(input string) (parser.Expr, error) {
	expr, err := p.Parser.ParseExpr(input)
	if expr == nil || !strings.Contains(input, "start") && !strings.Contains(input, "end") && !strings.Contains(input, "step") {
		return expr, err
	}
	// The newer grammar also accepts these names as scalar function calls.
	// Keep their Mimir meanings in @ modifiers and in selector durations.
	var syntaxErr *parser.ParseErr
	parser.Inspect(expr, func(node parser.Node, parents []parser.Node) error {
		call, ok := node.(*parser.Call)
		if !ok || call.Func == nil {
			return nil
		}
		pos := call.PosRange
		var cause error
		switch call.Func.Name {
		case "start", "end":
			offset := pos.Start + posrange.Pos(len(call.Func.Name))
			lexer := parser.Lex(input[offset:])
			var token parser.Item
			for lexer.NextItem(&token); token.Typ == parser.COMMENT; lexer.NextItem(&token) {
			}
			pos = posrange.PositionRange{Start: offset + token.Pos, End: offset + token.Pos + 1}
			cause = errors.New(`unexpected "("`)
			if slices.ContainsFunc(parents, func(parent parser.Node) bool {
				_, aggregate := parent.(*parser.AggregateExpr)
				return aggregate
			}) {
				cause = errors.New(`unexpected "(" in aggregation`)
			}
		case "step":
			cause = errors.New("unknown node type: *parser.DurationExpr")
		default:
			return nil
		}
		syntaxErr = &parser.ParseErr{PositionRange: pos, Err: cause, Query: input}
		return syntaxErr
	})
	if syntaxErr != nil {
		return nil, syntaxErr
	}
	return expr, err
}

// Reprint normalizes an expression for reparsing by the execution parser. The
// legacy function keeps its spelling when the frontend forwards the query.
// The caller owns expr. Function definitions shared by parsers are immutable.
func Reprint(input string, expr parser.Expr) string {
	if strings.Contains(input, legacySmoothing) {
		parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
			if call, ok := n.(*parser.Call); ok && call.Func.Name == smoothing &&
				strings.HasPrefix(input[call.PosRange.Start:], legacySmoothing) {
				legacy := *call.Func
				legacy.Name = legacySmoothing
				call.Func = &legacy
			}
			return nil
		})
	}
	return expr.String()
}
