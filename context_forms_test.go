package policypool

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

// formsDriver opens preparedOnlyDriver's connections behind wrap, which decides
// which context forms the pool sees; closes counts the wrapped connections closed.
type formsDriver struct {
	base   preparedOnlyDriver
	wrap   func(contextlessConn) driver.Conn
	closes atomic.Int32
}

func (d *formsDriver) Open(name string) (driver.Conn, error) {
	conn, err := d.base.Open(name)
	if err != nil {
		return nil, err
	}
	return d.wrap(contextlessConn{inner: conn, closes: &d.closes}), nil
}

// contextlessConn offers only driver.Conn's own methods, whatever the
// connection it wraps offers.
type contextlessConn struct {
	inner  driver.Conn
	closes *atomic.Int32
}

func (c contextlessConn) Prepare(query string) (driver.Stmt, error) { return c.inner.Prepare(query) }
func (c contextlessConn) Close() error                              { c.closes.Add(1); return c.inner.Close() }
func (c contextlessConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions unsupported")
}

type execOnlyConn struct{ contextlessConn }

func (execOnlyConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, driver.ErrSkip
}

type queryOnlyConn struct{ contextlessConn }

func (queryOnlyConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return nil, driver.ErrSkip
}

// A connection that does not offer both ExecerContext and QueryerContext is
// refused at open with ErrDriverFailed and closed, before the policy proof or
// any caller's statement runs on it, whichever of the two it lacks.
func TestOpenRefusesAConnectionWithoutBothContextForms(t *testing.T) {
	for _, tc := range []struct {
		name string
		wrap func(contextlessConn) driver.Conn
	}{
		{"neither", func(c contextlessConn) driver.Conn { return c }},
		{"exec only", func(c contextlessConn) driver.Conn { return execOnlyConn{c} }},
		{"query only", func(c contextlessConn) driver.Conn { return queryOnlyConn{c} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &formsDriver{wrap: tc.wrap}
			name := fmt.Sprintf("policypool_forms_%d", hostileDriverSequence.Add(1))
			sql.Register(name, d)
			db, err := Open(context.Background(), name, "ignored", ForeignKeysRequired)
			if err == nil {
				_ = db.Close()
				t.Fatal("Open accepted a connection without both context forms")
			}
			if !errors.Is(err, ErrDriverFailed) {
				t.Fatalf("Open = %v, want ErrDriverFailed", err)
			}
			if got := d.closes.Load(); got < 1 {
				t.Errorf("refused connection closed %d times, want at least 1", got)
			}
			d.base.mu.Lock()
			defer d.base.mu.Unlock()
			if d.base.queries != 0 || d.base.enables != 0 {
				t.Errorf("refused connection ran %d proof queries and %d enables, want none", d.base.queries, d.base.enables)
			}
		})
	}
}
