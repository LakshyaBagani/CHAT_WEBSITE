package prom

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestWrite(t *testing.T) {
	var out strings.Builder
	err := Write(&out, []Sample{
		{"b", nil, 1}, {"a", Labels{"z": "1", "host": "x\"\\\n"}, 0.25}, {"b", Labels{"k": "v"}, math.Inf(1)},
	})
	want := "a{host=\"x\\\"\\\\\\n\",z=\"1\"} 0.25\nb 1\nb{k=\"v\"} +Inf\n"
	if err != nil || out.String() != want {
		t.Errorf("got %q, %v", out.String(), err)
	}
}

func TestClient(t *testing.T) {
	answer := ""
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("query") == "" || r.URL.Path == "/api/v1/query" && r.FormValue("time") != "1766700000.500" {
			t.Errorf("%s with %v", r.URL.Path, r.Form)
		}
		_, _ = w.Write([]byte(answer))
	}))
	defer server.Close()
	c := NewClient(server.URL + "/")
	at := time.UnixMilli(1766700000500)
	answer = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"host":"app-1"},"value":[1766700000.5,"0.93"]},{"metric":{},"value":[1766700000.5,"NaN"]}]}}`
	got, err := c.Query(context.Background(), "up", at)
	if err != nil || len(got) != 2 || got[0].Labels["host"] != "app-1" || got[0].Point.Value != 0.93 || !got[0].Point.Time.Equal(at) || !math.IsNaN(got[1].Point.Value) {
		t.Errorf("got %+v, %v", got, err)
	}
	answer = `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"a":"b"},"values":[[1,"1"],[11,"2"]]}]}}`
	if got, err = c.Range(context.Background(), "up", at, at.Add(time.Minute), 10*time.Second); err != nil || len(got) != 1 || len(got[0].Points) != 2 || got[0].Points[1].Value != 2 {
		t.Errorf("got %+v, %v", got, err)
	}
	for _, answer = range []string{`{"status":"error","error":"bad query"}`, `<html>`, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,2]}]}}`} {
		if _, err := c.Query(context.Background(), "up", at); err == nil {
			t.Errorf("%s was taken", answer)
		}
	}
}
