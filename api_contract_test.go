package kitebox

import (
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestOpenAPI(t *testing.T) {
	read := func(path string) map[string]any {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		return doc
	}
	doc := read("docs/openapi.yaml")
	if len(doc["security"].([]any)) == 0 {
		t.Fatal("missing global authentication")
	}
	handler := testManager(t).Handler(func(*http.Request) (Tenant, bool) { return Tenant{}, false })
	ids := map[string]bool{}
	for path, item := range doc["paths"].(map[string]any) {
		for method, op := range item.(map[string]any) {
			if method == "parameters" || method == "description" {
				continue
			}
			fields := op.(map[string]any)
			id, _ := fields["operationId"].(string)
			if id == "" || ids[id] || fields["responses"] == nil {
				t.Fatalf("invalid operation %q at %s %s", id, method, path)
			}
			ids[id] = true
			want := http.StatusUnauthorized
			if path == "/healthz" || path == "/readyz" {
				want = http.StatusOK
			}
			override, ok := fields["security"].([]any)
			out := httptest.NewRecorder()
			handler.ServeHTTP(out, httptest.NewRequest(strings.ToUpper(method), path, nil))
			if (ok && len(override) == 0) != (want == http.StatusOK) || out.Code != want {
				t.Errorf("%s %s: check authentication and route, anonymous status %d, want %d", method, path, out.Code, want)
			}
		}
	}
	if baseline := os.Getenv("KITEBOX_API_BASELINE"); baseline != "" {
		old := read(baseline)
		for _, key := range []string{"paths", "components", "security"} {
			checkContract(t, key, old[key], doc[key])
		}
	}
}

// Keep existing operations, status codes, types, constraints and required
// fields. Allow additions such as new optional properties and state values.
func checkContract(t *testing.T, path string, old, current any) {
	switch value := old.(type) {
	case map[string]any:
		fields, ok := current.(map[string]any)
		if !ok {
			t.Errorf("missing object at %s", path)
			return
		}
		for key, child := range value {
			if key != "description" && key != "summary" {
				checkContract(t, path+"/"+key, child, fields[key])
			}
		}
		if fields["required"] != nil && value["required"] == nil {
			t.Errorf("new requirement at %s", path)
		}
	case []any:
		values, _ := current.([]any)
		if strings.HasSuffix(path, "/enum") {
			for _, v := range value {
				if !slices.Contains(values, v) {
					t.Errorf("%s lost %v", path, v)
				}
			}
		} else if !reflect.DeepEqual(value, current) {
			t.Errorf("%s changed from %v to %v", path, value, current)
		}
	default:
		if !reflect.DeepEqual(old, current) {
			t.Errorf("%s changed from %v to %v", path, old, current)
		}
	}
}
