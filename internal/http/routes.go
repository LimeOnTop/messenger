package http

import (
	stdhttp "net/http"

	"messenger2/internal/ws"

	"github.com/gorilla/websocket"
)

// RegisterRoutes wires HTTP endpoints: WebSocket upgrade at /ws and static UI at /.
func RegisterRoutes(mux *stdhttp.ServeMux, hub *ws.Hub, readBuf, writeBuf int) {
	upgrader := websocket.Upgrader{
		ReadBufferSize:  readBuf,
		WriteBufferSize: writeBuf,
		CheckOrigin: func(r *stdhttp.Request) bool {
			return true
		},
	}

	mux.HandleFunc("/ws", func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		ws.ServeWS(hub, upgrader, w, r)
	})

	// Serve static UI from local filesystem. Expects a `web` dir next to the binary's working dir.
	mux.Handle("/", stdhttp.FileServer(stdhttp.Dir("web")))
}
