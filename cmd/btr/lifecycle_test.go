package main

import (
	"errors"
	"net"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestLifecycleClosesInReverseOrderOnce(t *testing.T) {
	var order []string
	life := &lifecycle{}
	for _, name := range []string{"first", "second", "third"} {
		life.add(name, func() error {
			order = append(order, name)
			return nil
		})
	}
	if errs := life.Close(); len(errs) != 0 {
		t.Fatalf("Close() = %v, want no errors", errs)
	}
	if want := []string{"third", "second", "first"}; !reflect.DeepEqual(order, want) {
		t.Fatalf("close order = %v, want %v", order, want)
	}
	if errs := life.Close(); errs != nil {
		t.Fatalf("second Close() = %v, want nil", errs)
	}
	if len(order) != 3 {
		t.Fatalf("resources closed %d times, want 3", len(order))
	}
}

func TestLifecycleContinuesAfterErrorAndWrapsIt(t *testing.T) {
	life := &lifecycle{}
	closedFirst := false
	life.add("first", func() error {
		closedFirst = true
		return nil
	})
	life.add("broken", func() error { return errors.New("boom") })
	life.add("last", func() error { return nil })

	errs := life.Close()
	if len(errs) != 1 {
		t.Fatalf("Close() returned %d errors, want 1: %v", len(errs), errs)
	}
	if !strings.Contains(errs[0].Error(), "broken: boom") {
		t.Fatalf("error = %q, want resource name and cause", errs[0])
	}
	if !closedFirst {
		t.Fatal("resource registered before the failing one was not closed")
	}
}

func TestLifecycleAddAfterClosePanics(t *testing.T) {
	life := &lifecycle{}
	life.Close()
	defer func() {
		if recover() == nil {
			t.Fatal("add after Close did not panic")
		}
	}()
	life.add("late", func() error { return nil })
}

func TestLifecycleShutsDownRegisteredHTTPServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	srv := &http.Server{Handler: http.NotFoundHandler()}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(ln) }()

	life := &lifecycle{}
	life.addHTTPServer("test server", srv)
	waitForListener(t, addr)

	if errs := life.Close(); len(errs) != 0 {
		t.Fatalf("Close() = %v, want no errors", errs)
	}
	select {
	case err := <-serveDone:
		if !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("Serve returned %v, want http.ErrServerClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after shutdown")
	}
	requireNotListening(t, addr)
}

func waitForListener(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("nothing listening on %s: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func requireNotListening(t *testing.T, addr string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	if err == nil {
		conn.Close()
		t.Fatalf("%s still accepts connections after shutdown", addr)
	}
}

func requireEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("%s not empty after shutdown: %v", dir, names)
	}
}

func TestLifecycleConcurrentCloseWaitsForCompletion(t *testing.T) {
	life := &lifecycle{}
	started := make(chan struct{})
	release := make(chan struct{})
	closes := 0
	life.add("slow", func() error {
		closes++
		close(started)
		<-release
		return nil
	})

	firstDone := make(chan []error, 1)
	go func() { firstDone <- life.Close() }()
	<-started

	secondDone := make(chan []error, 1)
	go func() { secondDone <- life.Close() }()
	select {
	case errs := <-secondDone:
		t.Fatalf("second Close() returned %v while the first Close was still closing", errs)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	if errs := <-firstDone; len(errs) != 0 {
		t.Fatalf("first Close() = %v, want no errors", errs)
	}
	select {
	case errs := <-secondDone:
		if errs != nil {
			t.Fatalf("second Close() = %v, want nil", errs)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second Close() did not return")
	}
	if closes != 1 {
		t.Fatalf("resource closed %d times, want 1", closes)
	}
}

// closerNames returns the registered resource names in acquisition order.
func closerNames(l *lifecycle) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	names := make([]string, 0, len(l.closers))
	for _, c := range l.closers {
		names = append(names, c.name)
	}
	return names
}
