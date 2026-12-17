package promapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/promqlcompat"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
)

var queryParser = promqlcompat.NewMimirParser()

// queryExpression validates the original input so syntax errors use the
// caller's positions. Frontend execution and its annotations use the printed
// expression, as they do when a frontend forwards the parsed query.
func (a *API) queryExpression(expression string, q queryable, frontend bool, span time.Duration) (string, error) {
	if err := a.limits.validateExpressionSize(expression); err != nil {
		return "", invalidParam("query", err)
	}
	if !frontend {
		return expression, nil
	}
	expr, err := a.parser.ParseExpr(expression)
	if err != nil {
		return "", invalidParam("query", err)
	}
	if err := a.limits.validateTotalLength(span); err != nil {
		return "", err
	}
	if err := a.validateExperimentalFunctions(expr, q); err != nil {
		return "", invalidParam("query", err)
	}
	return promqlcompat.Reprint(expression, expr), nil
}

func (a *API) validateExperimentalFunctions(expr parser.Expr, q queryable) error {
	tenants := q.sources
	if len(tenants) == 0 {
		tenants = []string{q.tenant}
	}
	// Mimir can report different disabled functions for the same query. AST
	// order gives a stable choice among the functions it can name.
	var denied error
	parser.Inspect(expr, func(node parser.Node, _ []parser.Node) error {
		var name string
		switch n := node.(type) {
		case *parser.Call:
			if n.Func.Experimental {
				name = n.Func.Name
			}
		case *parser.AggregateExpr:
			if n.Op.IsExperimentalAggregator() {
				name = n.Op.String()
			}
		}
		if name == "" {
			return nil
		}
		for _, tenant := range tenants {
			allowed := a.experimentalFunctions[tenant]
			if !slices.Contains(allowed, "all") && !slices.Contains(allowed, name) {
				denied = fmt.Errorf("function %q is not enabled for tenant %s", name, tenant)
				return denied
			}
		}
		return nil
	})
	return denied
}

func (a *API) formatQuery(w http.ResponseWriter, r *http.Request) {
	a.formatQueryRoute(w, r, false)
}

func (a *API) formatQueryRoute(w http.ResponseWriter, r *http.Request, frontend bool) {
	tenant, ok := a.formatTenantScope(w, r)
	if !ok {
		return
	}
	err := parseBoundedForm(w, r)
	var tooLarge *http.MaxBytesError
	if err != nil && (frontend || errors.As(err, &tooLarge)) {
		writeError(w, http.StatusBadRequest, "bad_data", err)
		return
	}
	// The native formatting handler uses the parsed values even if an
	// unrelated argument is malformed. The frontend rejects the whole form.
	expression := r.Form.Get("query")
	if err := a.limits.validateExpressionSize(expression); err != nil {
		writeInvalidParam(w, "query", err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.limits.Timeout)
	defer cancel()
	release, ok := a.admit(w, ctx, tenant, true)
	if !ok {
		return
	}
	defer release()
	expr, err := queryParser.ParseExpr(expression)
	if err != nil {
		writeInvalidParam(w, "query", formatParseError(expression, err))
		return
	}
	writeJSON(w, response{Status: "success", Data: parser.Prettify(expr)}, true)
}

func (a *API) formatTenantScope(w http.ResponseWriter, r *http.Request) (string, bool) {
	if a.discovery.TenantFederationMaxTenants == 0 {
		return a.controlTenant(w, r, http.StatusBadRequest)
	}
	tenants, ok := a.discoveryTenants(w, r)
	return strings.Join(tenants, "|"), ok
}

// Mimir 3.0 parses fill modifiers as unknown function calls. Keep the error
// position at the original token when the newer parser recognizes a modifier.
func formatParseError(query string, err error) error {
	if !strings.Contains(err.Error(), "fill") {
		return err
	}
	lexer := parser.Lex(query)
	for {
		var token parser.Item
		lexer.NextItem(&token)
		switch token.Typ {
		case parser.EOF, parser.ERROR:
			return err
		case parser.FILL, parser.FILL_LEFT, parser.FILL_RIGHT:
			return &parser.ParseErr{
				PositionRange: posrange.PositionRange{Start: token.Pos, End: token.Pos + posrange.Pos(len(token.Val))},
				Err:           fmt.Errorf("unknown function with name %q", token.Val),
				Query:         query,
			}
		}
	}
}

func (l QueryLimits) validateExpressionSize(expression string) error {
	if l.MaxExpressionBytes > 0 && len(expression) > l.MaxExpressionBytes {
		return fmt.Errorf("query expression exceeds the limit of %d bytes", l.MaxExpressionBytes)
	}
	return nil
}

func (a *API) rangeExpressionError(expression string, err error) error {
	if expr, parseErr := a.parser.ParseExpr(expression); parseErr == nil {
		switch typ := expr.Type(); typ {
		case parser.ValueTypeMatrix, parser.ValueTypeString:
			return fmt.Errorf("query expression produces a %s, but expression for range queries must produce an instant vector or scalar", parser.DocumentedType(typ))
		}
	}
	return err
}
