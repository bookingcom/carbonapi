package promqlcompat

import (
	"sync"
	"testing"

	"github.com/prometheus/prometheus/promql/parser"
)

func TestLegacyAliasIsScoped(t *testing.T) {
	p := NewMimirParser()
	e, err := p.ParseExpr(`holt_winters(up[5m],0.2,0.1)`)
	if err != nil {
		t.Fatal(err)
	}
	call := e.(*parser.Call)
	if call.Func.Name != "double_exponential_smoothing" || call.Func.Experimental {
		t.Fatal(call.Func)
	}
	if got := Reprint("holt_winters(up[5m],0.2,0.1)", e); got != "holt_winters(up[5m], 0.2, 0.1)" {
		t.Fatal(got)
	}
	again, err := p.ParseExpr("holt_winters(up[5m],0.2,0.1)")
	if err != nil || again.(*parser.Call).Func.Name != "double_exponential_smoothing" {
		t.Fatalf("printing alias changed the shared parser: %v", err)
	}
	for _, query := range []string{`double_exponential_smoothing(up[5m],0.2,0.1)`, `info(up)`} {
		if _, err = p.ParseExpr(query); err != nil {
			t.Fatalf("unexpected parse error for %s: %v", query, err)
		}
	}
	if _, err = parser.NewParser(parser.Options{}).ParseExpr(`holt_winters(up[5m],0.2,0.1)`); err == nil {
		t.Fatal("mutated global registry")
	}
	e, err = p.ParseExpr(`label_replace(up,"name","holt_winters()","id",".*")`)
	if err != nil {
		t.Fatal(err)
	}
	if got := e.(*parser.Call).Args[2].(*parser.StringLiteral).Val; got != "holt_winters()" {
		t.Fatal(got)
	}
}
func TestLegacyAliasConcurrentParsers(t *testing.T) {
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				if _, err := NewMimirParser().ParseExpr(`holt_winters(up[5m],0.2,0.1)`); err != nil {
					t.Error(err)
				}
				if _, err := parser.NewParser(parser.Options{}).ParseExpr(`holt_winters(up[5m],0.2,0.1)`); err == nil {
					t.Error("leaked registry")
				}
			}
		}()
	}
	wg.Wait()
}

func TestMimirExperimentalSyntax(t *testing.T) {
	p := NewMimirParser()
	for _, query := range []string{
		"first_over_time(up[1m])",
		"up @ start()",
		"up @ end()",
		"last_over_time(up[step() + 15s])",
	} {
		if _, err := p.ParseExpr(query); err != nil {
			t.Errorf("%s: %v", query, err)
		}
	}
	for _, row := range []struct{ query, want string }{
		{`start()`, `1:6: parse error: unexpected "("`},
		{`sum(vector(scalar(end())))`, `1:22: parse error: unexpected "(" in aggregation`},
		{`abs(step())`, `1:5: parse error: unknown node type: *parser.DurationExpr`},
		{`range()`, `1:1: parse error: unknown function with name "range"`},
		{`max_of(1, 2)`, `1:1: parse error: unknown function with name "max_of"`},
		{`min_of(1, 2)`, `1:1: parse error: unknown function with name "min_of"`},
		{`start_timestamp(up)`, `1:1: parse error: unknown function with name "start_timestamp"`},
	} {
		if _, err := p.ParseExpr(row.query); err == nil || err.Error() != row.want {
			t.Errorf("%s: got %v, want %s", row.query, err, row.want)
		}
	}
}
