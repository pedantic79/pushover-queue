package main

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"
)

// serve must not return while a request (e.g. an attachment upload) is
// still being handled, or main would exit and cut it off.
func TestServeWaitsForInFlightRequests(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.Write([]byte("ok"))
	})}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(ctx, srv, ln, 5*time.Second) }()
	reqDone := make(chan int, 1)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String())
		if err != nil {
			reqDone <- 0
			return
		}
		resp.Body.Close()
		reqDone <- resp.StatusCode
	}()
	<-started

	cancel() // SIGTERM

	select {
	case <-served:
		t.Fatal("serve returned while a request was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-served; err != nil {
		t.Fatalf("serve: %v", err)
	}
	if code := <-reqDone; code != 200 {
		t.Fatalf("in-flight request got %d", code)
	}
}

func TestRedactURL(t *testing.T) {
	got := redactURL("http://user:secret@hub:8080/pq/1/messages.json?key=secret#x")

	if got != "http://hub:8080/pq/1/messages.json" {
		t.Fatalf("got %q", got)
	}
}
