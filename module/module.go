package module

import (
	"github.com/omoleen/trellis/events"
	"github.com/omoleen/trellis/httpx"
	"github.com/omoleen/trellis/jobs"
)

// Module is the base every domain module implements; it adds only the
// interfaces for the transports it uses. Optional modules define their own
// (rpcx.RPCModule, mcpx.Module), so the core never depends on ConnectRPC or the MCP SDK.
type Module interface {
	Name() string
}

type HTTPModule interface {
	Module
	MountHTTP(r httpx.Router)
}

// WorkerModule registers job handlers, periodic jobs and event subscriptions
// (transport/tasks). Both binaries call it: the API needs the subscriber list
// to publish, the worker also runs the handlers.
type WorkerModule interface {
	Module
	RegisterWorkers(reg *jobs.Registry, bus *events.Bus)
}
