package httpapi

import (
	"io/fs"
	"net/http"
	"strings"
)

// StaticPrefix 是前端调试客户端的挂载前缀。
const StaticPrefix = "/"

// staticHandler 把内嵌的前端资源挂到根路径。
//
// 参数：
//   - files fs.FS：资源根目录（须含 index.html）。
//
// 返回值：http.Handler；files 为 nil 时返回 nil，New 不注册该路由（只跑 REST 的场景）。
//
// 注意事项：
//   - 业务路由（/healthz、/api/v1/...）在 mux 里更具体，Go 1.22+ 的 mux 会优先匹配它们，
//     只有**未注册**的路径才会落到这里；因此本函数对 /api/ 前缀显式返回 404，保持与
//     没有静态资源时一致的行为（未知 API 路径不是前端页面）；
//   - 前端是本地调试工具：禁用缓存（改完刷新即生效），并靠 FileServer 的目录行为
//     自动把 "/" 解析到 index.html；不列目录。
func staticHandler(files fs.FS) http.Handler {
	if files == nil {
		return nil
	}
	server := http.FileServerFS(files)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		server.ServeHTTP(w, r)
	})
}
