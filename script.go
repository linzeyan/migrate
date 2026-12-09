package migrate

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"strings"
)

// PlanUp returns the migrations Up(ctx, steps) would apply now, in the order
// it would apply them. It reads the history table without creating it and
// takes no lock, so another runner may change the answer before you act on
// it. A missing history table means everything is pending.
func (m *Migrator) PlanUp(ctx context.Context, steps int) ([]*Migration, error) {
	if steps < 0 {
		return nil, fmt.Errorf("steps must be 0 (all) or positive, got %d", steps)
	}
	applied, err := m.peekApplied(ctx)
	if err != nil {
		return nil, err
	}
	return m.pending(applied, steps), nil
}

// PlanRollback returns the migrations Rollback(ctx, steps) would revert now,
// newest first, with the same caveats as PlanUp.
func (m *Migrator) PlanRollback(ctx context.Context, steps int) ([]*Migration, error) {
	if steps < 0 {
		return nil, fmt.Errorf("steps must be 0 (last batch) or positive, got %d", steps)
	}
	applied, err := m.peekApplied(ctx)
	if err != nil {
		return nil, err
	}
	return m.rollbackTargets(applied, steps, false)
}

func (m *Migrator) peekApplied(ctx context.Context) (map[int64]record, error) {
	var applied map[int64]record
	err := m.withConn(ctx, func(conn *sql.Conn) error {
		if err := conn.PingContext(ctx); err != nil {
			return err
		}
		probe, err := conn.QueryContext(ctx, `SELECT 1 FROM `+m.table+` WHERE 1 = 0`)
		if err != nil {
			applied = map[int64]record{}
			return nil
		}
		probe.Close()
		applied, err = m.applied(ctx, conn)
		return err
	})
	return applied, err
}

// WriteScript writes, as one SQL script, what running migs in direction dir
// would do: each migration's statements in its own transaction (unless the
// section is NoTransaction) followed by the history-table row it adds
// (up) or deletes (down). An up script first creates the history table if
// it is missing, and the migrations it records share one new batch.
//
// The script is meant for a database client that stops at the first error,
// such as psql -v ON_ERROR_STOP=1, sqlcmd -b, sqlite3 -bail, mysql or
// cockroach sql; MySQL-family bodies that contain semicolons are wrapped in
// DELIMITER lines, which only the mysql client understands. It takes no lock
// and does not check the history table first, so run it once, against a
// database at the state it was written for.
//
// A Go migration has no SQL until it runs; it appears as a comment only.
// Check Section.Func before handing a script to someone to run.
//
//	migs, _ := m.PlanUp(ctx, 0)
//	_ = m.WriteScript(os.Stdout, migs, migrate.DirUp)
func (m *Migrator) WriteScript(w io.Writer, migs []*Migration, dir Direction) error {
	if err := m.check(migs, dir); err != nil {
		return err
	}
	s := scriptWriter{d: m.d}
	s.comment("Written by migrate. Run it with a client that stops at the first error.")
	s.text("\n")
	if dir == DirUp {
		s.generated(m.d.createTableSQL(m.table))
		s.text("\n")
	}
	first := true
	for _, mig := range migs {
		sec := &mig.Up
		if dir == DirDown {
			if mig.Down == nil {
				return fmt.Errorf("cannot roll back %s: it has no \"-- +migrate Down\" section", mig.Source)
			}
			sec = mig.Down
		}
		s.comment(fmt.Sprintf("%s %d_%s", dir, mig.Version, mig.Name))
		if sec.Func != nil {
			s.comment("Go migration: its SQL is only known when it runs")
			s.text("\n")
			continue
		}
		if !sec.NoTransaction {
			s.generated(m.d.beginSQL())
		}
		for _, st := range sec.Statements {
			s.statement(st)
		}
		if dir == DirUp {
			next := ""
			if first {
				next = " + 1"
				first = false
			}
			s.generated(fmt.Sprintf(`INSERT INTO %s (version, name, batch, checksum, applied_at, duration_ms) SELECT %d, %s, COALESCE(MAX(batch), 0)%s, %s, CURRENT_TIMESTAMP, 0 FROM %s`,
				m.table, mig.Version, sqlString(mig.Name), next, sqlString(mig.Checksum), m.table))
		} else {
			s.generated(fmt.Sprintf(`DELETE FROM %s WHERE version = %d`, m.table, mig.Version))
		}
		if !sec.NoTransaction {
			s.generated("COMMIT")
		}
		s.text("\n")
	}
	_, err := io.WriteString(w, s.b.String())
	return err
}

func sqlString(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }

type scriptWriter struct {
	d Dialect
	b strings.Builder
}

func (s *scriptWriter) text(t string) { s.b.WriteString(t) }

func (s *scriptWriter) comment(c string) { s.b.WriteString("-- " + c + "\n") }

func (s *scriptWriter) generated(stmt string) {
	if s.d.splitsOnSemicolon() {
		s.b.WriteString(stmt + ";\n")
	} else {
		s.b.WriteString(stmt + "\nGO\n")
	}
}

func (s *scriptWriter) statement(stmt string) {
	stmt = strings.TrimSpace(stmt)
	if !s.d.splitsOnSemicolon() {
		s.b.WriteString(stmt + "\nGO\n")
		return
	}
	inner, last := semicolonLines(stmt, s.d)
	switch {
	case inner && s.d.Family() == "mysql":
		s.b.WriteString("DELIMITER $$\n" + strings.TrimSuffix(stmt, ";") + "\n$$\nDELIMITER ;\n")
	case last:
		s.b.WriteString(stmt + "\n")
	default:
		s.b.WriteString(stmt + ";\n")
	}
}

func semicolonLines(stmt string, d Dialect) (inner, last bool) {
	lex := lexer{dialect: d.Family()}
	for line := range strings.SplitSeq(stmt, "\n") {
		code, ends := lex.line(line)
		if !code {
			continue
		}
		inner = inner || last
		last = ends
	}
	return inner, last
}
