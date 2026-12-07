// Package database sizes a domain service's pool of connections to its own database by one rule,
// the budget of ADR 0036, so that every domain service reads the budget the same way.
package database

import (
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// Budget is the most connections that one instance of a domain service opens to its database
	// at once, the provisional budget of the shared cluster (ADR 0036). It counts every connection,
	// River's listening connection among them.
	Budget = 10
	// riverListener is the connection on which River listens for its jobs. River takes it out of
	// the pool for good, after which the pool may open another, so a pool beside River holds that
	// many fewer.
	riverListener = 1
	// poolSizeParameter is the parameter of a database address that sets the size of pgx's pool,
	// which the budget sets instead.
	poolSizeParameter = "pool_max_conns"
)

// River says whether the instance runs River beside its pool, whose listening connection the
// budget counts.
type River bool

const (
	// WithoutRiver is an instance that runs no River: its pool holds the whole budget.
	WithoutRiver River = false
	// WithRiver is an instance that runs River: its pool holds one connection fewer.
	WithRiver River = true
)

// errUnparsable refuses an address that pgx cannot parse, without repeating it.
var errUnparsable = errors.New("database: the address of the database cannot be parsed")

// PoolConfig parses url, the address of the domain service's database, into the configuration of
// its pool, sized so that the instance opens at most Budget connections: Budget WithoutRiver, and
// one fewer WithRiver, whose listening connection the budget counts. It refuses an address that
// sets pool_max_conns, because the budget sets the pool's size. Its errors never repeat the
// address, which may hold a password.
func PoolConfig(url string, river River) (*pgxpool.Config, error) {
	// pgxpool takes the pool's parameters out of what pgconn parses, from any form of the address
	// and from a service file alike, so pgconn's parameters are read first.
	parameters, err := pgconn.ParseConfig(url)
	if err != nil {
		return nil, errUnparsable
	}
	if _, set := parameters.RuntimeParams[poolSizeParameter]; set {
		return nil, fmt.Errorf("database: the address of the database sets %s: an instance opens %d connections at most (ADR 0036)",
			poolSizeParameter, Budget)
	}
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, errUnparsable
	}
	config.MaxConns = Budget
	if river == WithRiver {
		config.MaxConns -= riverListener
	}
	return config, nil
}
