package webui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDashboardAssetsAndAPIRoutesShareOrigin(t *testing.T) {
	api := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-API-Route", r.Method+" "+r.URL.Path)
		w.WriteHeader(http.StatusAccepted)
	})
	handler := Mount(api)
	for _, test := range []struct {
		path, contentType, content string
	}{
		{"/ui/", "text/html", "New rule"},
		{"/ui/styles.css", "text/css", ".overview-grid"},
		{"/ui/app.js", "javascript", "loadAlerts"},
	} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, test.path, nil))
		if response.Code != http.StatusOK || !strings.Contains(response.Header().Get("Content-Type"), test.contentType) ||
			!strings.Contains(response.Body.String(), test.content) || response.Header().Get("Content-Security-Policy") == "" {
			t.Errorf("%s returned %d and %v", test.path, response.Code, response.Header())
		}
	}
	root := httptest.NewRecorder()
	handler.ServeHTTP(root, httptest.NewRequest(http.MethodGet, "/", nil))
	if root.Code != http.StatusTemporaryRedirect || root.Header().Get("Location") != "/ui/" {
		t.Fatalf("root returned %d and %v", root.Code, root.Header())
	}
	for _, route := range []string{"/users/desk/rules", "/eval/ticks", "/healthz"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, route, nil))
		if response.Code != http.StatusAccepted || response.Header().Get("X-API-Route") != "POST "+route {
			t.Errorf("API route %s returned %d and %v", route, response.Code, response.Header())
		}
	}
}
