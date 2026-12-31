package transport

import (
	"errors"
	"sync"
)

// errSharedClosed is returned by Acquire after Close.
var errSharedClosed = errors.New("transport: connection is closed")

// Shared gives one connection to many users, such as the streams or the
// unary calls of one SDK. Before each lease it asks stale whether the
// connection must be replaced, for example because TLS files changed since the
// dial. Then the lease and every later one get a new connection. A replaced
// connection closes when its last lease is released, so a call or stream
// already on it keeps it until it ends.
type Shared struct {
	dial  func() (*Conn, error)
	stale func() bool

	// dialMu lets one caller dial at a time. It is taken before mu.
	dialMu  sync.Mutex
	mu      sync.Mutex
	cur     *sharedConn
	retired map[*sharedConn]struct{}
	closed  bool
	// closing tracks replaced connections that are still closing.
	closing sync.WaitGroup
}

type sharedConn struct {
	conn *Conn
	refs int
}

// Lease is one use of a connection from Shared. Release it when the use ends.
type Lease struct {
	Conn   *Conn
	shared *Shared
	entry  *sharedConn
	once   sync.Once
}

// NewShared returns a Shared that starts with conn, or dials on the first
// Acquire if conn is nil. stale may be nil, and then the connection is
// replaced only after Discard.
func NewShared(conn *Conn, dial func() (*Conn, error), stale func() bool) *Shared {
	s := &Shared{dial: dial, stale: stale, retired: make(map[*sharedConn]struct{})}
	if conn != nil {
		s.cur = &sharedConn{conn: conn}
	}
	return s
}

// Acquire returns a lease on the current connection. It dials one if there is
// none yet, or if stale reports that the current one must be replaced. If that
// dial fails, a current connection is kept.
func (s *Shared) Acquire() (*Lease, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errSharedClosed
	}
	seen := s.cur
	if seen != nil && s.stale == nil {
		defer s.mu.Unlock()
		return s.leaseLocked(), nil
	}
	s.mu.Unlock()

	// stale and dial can read files, so they run without s.mu. A slow read then
	// does not block other leases, Release or Close.
	if seen != nil && !s.stale() {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, errSharedClosed
		}
		if s.cur != nil {
			defer s.mu.Unlock()
			return s.leaseLocked(), nil
		}
		s.mu.Unlock()
		seen = nil
	}
	return s.replace(seen)
}

// replace dials a connection to take the place of seen, which is nil if there
// is no current connection. One caller dials at a time; a caller that finds
// seen already replaced uses the new connection.
func (s *Shared) replace(seen *sharedConn) (*Lease, error) {
	s.dialMu.Lock()
	defer s.dialMu.Unlock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errSharedClosed
	}
	if s.cur != nil && s.cur != seen {
		defer s.mu.Unlock()
		return s.leaseLocked(), nil
	}
	s.mu.Unlock()
	if s.dial == nil {
		return nil, errors.New("transport: connection dialer is unavailable")
	}
	conn, err := s.dial()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return nil, errSharedClosed
	}
	defer s.mu.Unlock()
	if err != nil {
		if s.cur == nil {
			return nil, err
		}
		return s.leaseLocked(), nil
	}
	// Only replace installs a connection, and dialMu is held, so s.cur is
	// still seen, or nil after Discard.
	if s.cur != nil {
		s.retireLocked(s.cur)
	}
	s.cur = &sharedConn{conn: conn}
	return s.leaseLocked(), nil
}

func (s *Shared) leaseLocked() *Lease {
	s.cur.refs++
	return &Lease{Conn: s.cur.conn, shared: s, entry: s.cur}
}

// Release ends the lease. It closes a replaced connection when this was its
// last lease. Calls after the first do nothing.
func (l *Lease) Release() {
	l.once.Do(func() {
		s := l.shared
		s.mu.Lock()
		defer s.mu.Unlock()
		l.entry.refs--
		if _, ok := s.retired[l.entry]; ok && l.entry.refs == 0 {
			delete(s.retired, l.entry)
			s.closeAsyncLocked(l.entry.conn)
		}
	})
}

// Discard replaces conn on the next Acquire if it is still the current
// connection. It closes conn when no lease holds it.
func (s *Shared) Discard(conn *Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur == nil || s.cur.conn != conn {
		return
	}
	s.retireLocked(s.cur)
	s.cur = nil
}

func (s *Shared) retireLocked(entry *sharedConn) {
	if entry.refs == 0 {
		s.closeAsyncLocked(entry.conn)
		return
	}
	s.retired[entry] = struct{}{}
}

// closeAsyncLocked closes conn off the caller's path, because ClientConn.Close
// can wait on a stalled writer.
func (s *Shared) closeAsyncLocked(conn *Conn) {
	s.closing.Add(1)
	go func() {
		defer s.closing.Done()
		_ = conn.Close()
	}()
}

// Close closes the current connection and every replaced connection that a
// lease still holds, then waits for replaced connections to finish closing.
// Acquire fails after Close. It is idempotent.
func (s *Shared) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	conns := make([]*Conn, 0, len(s.retired)+1)
	if s.cur != nil {
		conns = append(conns, s.cur.conn)
		s.cur = nil
	}
	for entry := range s.retired {
		conns = append(conns, entry.conn)
	}
	clear(s.retired)
	s.mu.Unlock()

	errs := make([]error, len(conns))
	for i, conn := range conns {
		errs[i] = conn.Close()
	}
	s.closing.Wait()
	return errors.Join(errs...)
}
