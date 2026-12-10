package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"sync"

	"github.com/linzeyan/migrate/datasync"
	"github.com/linzeyan/migrate/dburl"
)

// runSchemas runs the sync command once for each schema of --schemas, as
// job JOB/SCHEMA, at the same time when it follows changes.
func runSchemas(ctx context.Context, g globals, rest []string, stdout io.Writer) error {
	schemas := splitList(g.schemas)
	jobs := make([]globals, len(schemas))
	for i, s := range schemas {
		j, err := forSchema(g, s)
		if err != nil {
			return err
		}
		jobs[i] = j
	}
	if len(rest) == 0 {
		if err := createSchemas(ctx, g.target, schemas); err != nil {
			return err
		}
	}
	var mu sync.Mutex
	run := func(ctx context.Context, i int) error {
		w := &linePrefix{w: stdout, mu: &mu, prefix: schemas[i] + ": "}
		err := runSyncJob(ctx, jobs[i], rest, w)
		w.flush()
		if err != nil {
			return fmt.Errorf("%s: %w", schemas[i], err)
		}
		return nil
	}
	if len(rest) > 0 || g.once || g.copyOnly {
		var errs []error
		for i := range jobs {
			errs = append(errs, run(ctx, i))
		}
		return errors.Join(errs...)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make([]error, len(jobs))
	var wg sync.WaitGroup
	for i := range jobs {
		wg.Go(func() {
			if errs[i] = run(ctx, i); errs[i] != nil {
				cancel()
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// forSchema is the command for one schema: the source's URL picks it, the
// target's URL picks the schema or database of the same name, or, on SQLite
// and document stores, the target's tables get the schema's name before
// theirs.
func forSchema(g globals, schema string) (globals, error) {
	g.schemas = ""
	g.job += "/" + schema
	var err error
	if g.source != "" {
		if g.source, err = schemaURL(g.source, schema, "--source"); err != nil {
			return g, err
		}
	}
	family := "document"
	if !datasync.IsDocumentURL(g.target) {
		d, err := dburl.Dialect(g.target)
		if err != nil {
			return g, fmt.Errorf("target: %w", err)
		}
		family = d.Family()
	}
	switch family {
	case "sqlite", "document":
		g.prefix = schema + "_"
	default:
		if g.target, err = schemaURL(g.target, schema, "--target"); err != nil {
			return g, err
		}
	}
	return g, nil
}

// schemaURL picks schema in a PostgreSQL or MySQL URL.
func schemaURL(raw, schema, flagName string) (string, error) {
	d, err := dburl.Dialect(raw)
	if err != nil {
		return "", fmt.Errorf("%s: %w", flagName, err)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%s: invalid URL", flagName)
	}
	switch d.Family() {
	case "postgres":
		q := u.Query()
		q.Set("search_path", schema)
		u.RawQuery = q.Encode()
	case "mysql":
		u.Path = "/" + schema
	default:
		return "", usageError{fmt.Sprintf("--schemas needs a PostgreSQL or MySQL %s: SQL Server picks the schema by the login, and SQLite has none", flagName[2:])}
	}
	return u.String(), nil
}

// createSchemas creates on a PostgreSQL or MySQL target the schemas or
// databases it lacks.
func createSchemas(ctx context.Context, target string, schemas []string) error {
	if datasync.IsDocumentURL(target) {
		return nil
	}
	db, d, err := dburl.Open(target)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	defer db.Close()
	for _, s := range schemas {
		var q string
		switch d.Family() {
		case "postgres":
			q = `CREATE SCHEMA IF NOT EXISTS "` + strings.ReplaceAll(s, `"`, `""`) + `"`
		case "mysql":
			q = "CREATE DATABASE IF NOT EXISTS `" + strings.ReplaceAll(s, "`", "``") + "`"
		default:
			return nil
		}
		if _, err := db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("target: create %s: %w", s, err)
		}
	}
	return nil
}

// linePrefix writes whole lines to w, each after prefix, under mu.
type linePrefix struct {
	w      io.Writer
	mu     *sync.Mutex
	prefix string
	buf    []byte
}

func (p *linePrefix) Write(b []byte) (int, error) {
	p.buf = append(p.buf, b...)
	for {
		i := bytes.IndexByte(p.buf, '\n')
		if i < 0 {
			return len(b), nil
		}
		p.mu.Lock()
		_, err := fmt.Fprintf(p.w, "%s%s", p.prefix, p.buf[:i+1])
		p.mu.Unlock()
		p.buf = p.buf[i+1:]
		if err != nil {
			return len(b), err
		}
	}
}

func (p *linePrefix) flush() {
	if len(p.buf) > 0 {
		_, _ = p.Write([]byte("\n"))
	}
}
