// Run with go run ./examples/server and visit the printed loopback address.
// These deliberate failures belong in a local development environment only.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/zinxan/native.go"
)

func main() {
	watch, err := nativewatch.FromEnv()
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /checkout/{id}", func(w http.ResponseWriter, r *http.Request) {
		watch.CaptureError(r, errors.New("Checkout timed out"))
		http.Error(w, "Try again", http.StatusGatewayTimeout)
	})
	mux.HandleFunc("POST /message", func(w http.ResponseWriter, r *http.Request) {
		id, err := watch.CaptureMessage(r, "Go web diagnostic", nativewatch.Info)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, id)
	})
	unavailable := func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "Unavailable", http.StatusServiceUnavailable)
	}
	mux.HandleFunc("GET /unavailable", unavailable)
	mux.HandleFunc("GET /v1/orders/{id}", unavailable)
	mux.HandleFunc("GET /v2/orders/{id}", unavailable)
	mux.HandleFunc("POST /panic", func(http.ResponseWriter, *http.Request) {
		panic("Checkout panic")
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Handler: watch.Middleware(mux), ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	fmt.Println("http://" + listener.Addr().String())
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Print(err)
			stop()
		}
	}()
	<-ctx.Done()
	timeout, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(timeout); err != nil {
		log.Print(err)
	}
	report, err := watch.Close(timeout)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("accepted=%d rejected=%d failed=%d dropped=%d\n", report.Accepted, report.Rejected, report.Failed, report.Dropped)
}
