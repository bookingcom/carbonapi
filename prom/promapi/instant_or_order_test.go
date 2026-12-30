package promapi

import (
	"net/http"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
)

func TestInstantOROrderWithEmptyBinaryOperand(t *testing.T) {
	data := []engineFixtureSeries{{
		metric: "demo_input",
		labels: []promwire.Label{{Name: "id", Value: "a"}},
		points: []promwire.Sample{{Timestamp: 11000, Value: 2}},
	}}
	mux := http.NewServeMux()
	engineRouteAPI(t, data, 24*time.Hour, "strict").RegisterQueries(mux, "")
	branch := func(expr, group string) string {
		return `count by (group) (label_replace((` + expr + `), "group", "` + group + `", "", ""))`
	}
	const right = `label_replace(demo_input, "aux", "x", "", "")`
	expression := func(binary string) string {
		return branch("demo_input", "first") + " or " + branch("demo_input", "second") + " or " +
			branch(binary, "middle") + " or " +
			branch("demo_input", "fourth") + " or " + branch("demo_input", "fifth")
	}
	const start = `{"status":"success","data":{"resultType":"vector","result":[`
	const fifth = `{"metric":{"group":"fifth"},"value":[11,"1"]},`
	const fourth = `{"metric":{"group":"fourth"},"value":[11,"1"]},`
	const middle = `{"metric":{"group":"middle"},"value":[11,"1"]},`
	const second = `{"metric":{"group":"second"},"value":[11,"1"]},`
	const first = `{"metric":{"group":"first"},"value":[11,"1"]}]}}`
	for _, tc := range []struct{ name, op string }{
		{"division", "/ on(id)"},
		{"and", "and on(id)"},
		{"unless", "unless on(id)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := expression("demo_missing " + tc.op + " " + right)
			checkInstantQueryJSON(t, mux, "/prometheus", query, "11", start+fifth+fourth+second+first)
		})
	}
	t.Run("nonempty_division", func(t *testing.T) {
		query := expression(`demo_input / on(id) ` + right)
		checkInstantQueryJSON(t, mux, "/prometheus", query, "11", start+fifth+fourth+middle+second+first)
	})
}
