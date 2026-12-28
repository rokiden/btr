package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

const httpShutdownTimeout = 5 * time.Second

type namedCloser struct {
	name  string
	close func() error
}

// lifecycle records acquired resources and closes them in reverse acquisition order. Close is
// idempotent and serialized: a call that overlaps an in-progress Close waits for it to finish. Resources
// registered after Close panic, because that is a programming error. Closer functions must not call
// add.
type lifecycle struct {
	mu      sync.Mutex
	closers []namedCloser
	closed  bool
}

func (l *lifecycle) add(name string, closeFn func() error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		panic(fmt.Sprintf("lifecycle: add %q after Close", name))
	}
	l.closers = append(l.closers, namedCloser{name: name, close: closeFn})
}

// addHTTPServer registers srv for graceful shutdown. It must be registered after the listener it
// serves on, so that it is shut down before that listener closes.
func (l *lifecycle) addHTTPServer(name string, srv *http.Server) {
	l.add(name, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), httpShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			return errors.Join(err, srv.Close())
		}
		return nil
	})
}

// Close closes every registered resource in reverse order and returns each failure, wrapped with
// the resource name. Subsequent calls return nil, but only after the first call has finished closing.
func (l *lifecycle) Close() []error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	closers := l.closers
	l.closers = nil

	var errs []error
	for i := len(closers) - 1; i >= 0; i-- {
		if err := closers[i].close(); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", closers[i].name, err))
		}
	}
	return errs
}
