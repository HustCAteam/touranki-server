package httpapi

import (
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

// newStaticServer 构造一个只挂了前端资源的最小处理器（不涉及房间与会话）。
func newStaticServer(t *testing.T, files fs.FS) http.Handler {
	t.Helper()
	return New(Deps{Static: files})
}

// TestStatic_ServesClient 校验前端调试客户端的托管行为：GET / 出 index.html、具体资源可取、
// 未知路径 404，且 /api/ 前缀下的未知路径与「没有静态资源时」一致（都是 404）。
func TestStatic_ServesClient(t *testing.T) {
	files := fstest.MapFS{
		"index.html": &fstest.MapFile{Data: []byte("<!doctype html><title>client</title>")},
		"app.js":     &fstest.MapFile{Data: []byte("console.log('client')")},
	}
	handler := newStaticServer(t, files)

	tests := []struct {
		path     string
		wantCode int
		wantBody string
	}{
		{path: "/", wantCode: http.StatusOK, wantBody: "<!doctype html>"},
		{path: "/index.html", wantCode: http.StatusMovedPermanently}, // net/http 的标准行为：重定向到 ./
		{path: "/app.js", wantCode: http.StatusOK, wantBody: "console.log"},
		{path: "/api/v1/nope", wantCode: http.StatusNotFound},
		{path: "/api/nope", wantCode: http.StatusNotFound},
		{path: "/not-found.html", wantCode: http.StatusNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, tt.path, nil))
			if response.Code != tt.wantCode {
				t.Fatalf("status = %d, want %d（body=%s）", response.Code, tt.wantCode, response.Body.String())
			}
			if tt.wantBody != "" && !strings.Contains(response.Body.String(), tt.wantBody) {
				t.Errorf("body = %q, want contains %q", response.Body.String(), tt.wantBody)
			}
			if tt.wantCode == http.StatusOK && response.Header().Get("Cache-Control") != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", response.Header().Get("Cache-Control"))
			}
		})
	}
}

// TestStatic_AbsentKeepsAPIBehaviour 校验没有注入静态资源时，根路径不会被误当作前端页面。
func TestStatic_AbsentKeepsAPIBehaviour(t *testing.T) {
	handler := newStaticServer(t, nil)

	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/", nil))
	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404（未注入静态资源时不应有前端）", response.Code)
	}
}
