# NativeWatch for Go

Report errors from a Go 1.25+ web service to a NativeWatch **Web** project. Use the project's **Server** key only on the server. The module is independent of PHP. Use the latest patched release of a supported Go toolchain for production.

## Install

Run this command in the directory containing your application's `go.mod`.

```sh
go get github.com/zinxan/native.go@v0.1.2
```

Import `"github.com/zinxan/native.go"` and use the package name `nativewatch`.

### Install from a source archive

If you downloaded the NativeWatch Go archive, use these commands instead. Keep the extracted directory in the project so builds can resolve the local module.

```sh
tar -xzf native-go-0.1.2.tar.gz
go mod edit -replace=github.com/zinxan/native.go=./native-go
go get github.com/zinxan/native.go@v0.1.2
```

## Configure the server

Set the environment of the server process before creating a client. The SDK reads the process environment directly. Unset or empty optional settings use `https://native.watch`, `production` and no release. The Server key is required.

```sh
export NATIVEWATCH_KEY=nw_your_server_key
export NATIVEWATCH_URL=https://native.watch
export NATIVEWATCH_RELEASE=2.4.0
export NATIVEWATCH_ENVIRONMENT=production
```

## Connect net/http

```go
package main

import (
    "context"
    "fmt"
    "log"
    "net/http"
    "time"

    "github.com/zinxan/native.go"
)

func main() {
    watch, err := nativewatch.FromEnv()
    if err != nil {
        log.Fatal(err)
    }
    mux := http.NewServeMux()
    mux.HandleFunc("GET /hello", func(w http.ResponseWriter, r *http.Request) {
        fmt.Fprintln(w, "Hello")
    })
    log.Print(http.ListenAndServe(":8080", watch.Middleware(mux)))
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    report, err := watch.Close(ctx)
    log.Print(report, err)
}
```

Create one client. Wrap the mux directly so the SDK sees the route template set by Go. Put middleware that calls `r.WithContext` outside the NativeWatch wrapper. Middleware reports unhandled 5xx responses and panics. A panic is reported with its stack and rethrown so the surrounding server keeps its normal recovery behavior. The net/http abort sentinel is ignored. Calling `CaptureError` with the handler's request suppresses its generic 5xx report, even when the queue is full.

```go
id, err := watch.CaptureError(r, checkoutErr)
```

For a one-off diagnostic in a development build, call the following after setup. Look up the returned event ID in your Web project after processing.

```go
id, err := watch.CaptureMessage(nil, "Go web diagnostic", nativewatch.Info)
```

The returned ID identifies a queued event. Use `watch.Flush(ctx)` to wait for outstanding delivery and inspect the cumulative accepted, rejected, failed and dropped counts. Use `Close` after shutting down the HTTP server. See [the runnable example](examples/server/main.go) for graceful shutdown.

## Run the local example

With the environment above set to a development project, run `go run ./examples/server` from the package directory. Visit `/checkout/42` on the printed loopback address for a handled timeout, or POST to `/message` to get an event ID. The example also provides `/unavailable` and a deliberate POST `/panic`. Stop it with Ctrl+C. Never mount these test routes in production.

## Privacy, usage and delivery

- Route templates come from the Go ServeMux. The SDK omits CONNECT redirect paths, unmatched paths, raw URLs, URL parameters, IP addresses, hostnames, request headers, cookies, bodies and absolute source paths. Error strings, panic values and messages can contain personal information. Use safe messages and apply your own consent policy before enabling reporting for a request.
- Set `NATIVEWATCH_CAPTURE_REQUESTS=true` to also record method, route template, status and duration for completed requests. This is off by default. Each request activity uses one additional event of the project's allowance.
- Set `NATIVEWATCH_URL` for a self-hosted API. Remote endpoints require HTTPS. The SDK permits HTTP on loopback and never follows redirects. You can also construct a client with `nativewatch.New(nativewatch.Config{Key: key})`.
- Errors and optional request tracking have separate 128-entry queues and retry timers. The SDK batches up to 64 activities over 100 ms. A flush sends partial batches immediately. If only part of a batch fits the monthly allowance, NativeWatch keeps the first requests that fit. The delivery report counts accepted and rejected requests individually.
- A full queue drops new work. A manual capture reports that failure to the caller. Each worker retries transient failures once using the original ID, honors Retry-After up to 24 hours and treats exhausted monthly quota as rejection. During backoff longer than two seconds, submissions to that worker count as failed. Queues are in memory only.
- Set `NATIVEWATCH_RELEASE` to your application's deploy ID or Git SHA to filter errors by release. Automatic 5xx reports group by HTTP status, method and registered route, keeping `/v1/orders/{id}` and `/v2/orders/{id}` separate.
- For JavaScript errors, install the hosted script separately with a **Browser** key and allowed origins. Never send a Server key to the browser.

MIT licensed.
