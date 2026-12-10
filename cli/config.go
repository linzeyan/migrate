package cli

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/linzeyan/migrate/datasync"
	"github.com/linzeyan/migrate/dburl"
)

// DefaultConfig is the file read from the working directory when neither
// --config nor $MIGRATE_CONFIG names one.
const DefaultConfig = "migrate.toml"

type settings struct {
	Database string `toml:"database"`
	Dir      string `toml:"dir"`
	Table    string `toml:"table"`
	DevURL   string `toml:"dev_url"`
	Dialect  string `toml:"dialect"`
}

type syncSettings struct {
	Source   string              `toml:"source"`
	Target   string              `toml:"target"`
	Tables   []string            `toml:"tables"`
	Exclude  []string            `toml:"exclude"`
	Schemas  []string            `toml:"schemas"`
	Batch    int                 `toml:"batch"`
	Names    string              `toml:"names"`
	Once     bool                `toml:"once"`
	CopyOnly bool                `toml:"copy_only"`
	Indexes  bool                `toml:"indexes"`
	Types    map[string]string   `toml:"types"`
	Rename   map[string]string   `toml:"rename"`
	Columns  map[string][]string `toml:"columns"`
	Where    map[string]string   `toml:"where"`
	Add      map[string]computed `toml:"add"`
	// TargetWhere, TargetAdd and OnDelete are the rules the target runs.
	TargetWhere map[string]string   `toml:"target_where"`
	TargetAdd   map[string]computed `toml:"target_add"`
	OnDelete    map[string]string   `toml:"on_delete"`
}

type computed struct {
	Type string `toml:"type"`
	Expr string `toml:"expr"`
}

type fileConfig struct {
	settings
	Env  map[string]settings     `toml:"env"`
	Sync map[string]syncSettings `toml:"sync"`
}

// config is what a config file sets for one run: the top level overlaid
// with the chosen [env.NAME], and the [sync.JOB] tables.
type config struct {
	path string
	settings
	sync map[string]syncSettings
}

// loadConfig reads the config file named by --config, $MIGRATE_CONFIG or,
// when it exists, migrate.toml, and applies [env.NAME] for --env or
// $MIGRATE_ENV. No file and no env gives an empty config.
func loadConfig(path, env string) (config, error) {
	if path == "" {
		path = os.Getenv("MIGRATE_CONFIG")
	}
	if env == "" {
		env = os.Getenv("MIGRATE_ENV")
	}
	if path == "" {
		if _, err := os.Stat(DefaultConfig); err == nil {
			path = DefaultConfig
		}
	}
	if path == "" {
		if env != "" {
			return config{}, usageError{fmt.Sprintf("--env %s needs a config file, and there is no %s here; pass --config", env, DefaultConfig)}
		}
		return config{}, nil
	}
	var f fileConfig
	md, err := toml.DecodeFile(path, &f)
	if err != nil {
		return config{}, fmt.Errorf("config: %w", err)
	}
	if extra := md.Undecoded(); len(extra) > 0 {
		keys := make([]string, len(extra))
		for i, k := range extra {
			keys[i] = k.String()
		}
		return config{}, fmt.Errorf("config %s: unknown keys %s", path, strings.Join(keys, ", "))
	}
	c := config{path: path, settings: f.settings, sync: f.Sync}
	if env != "" {
		e, ok := f.Env[env]
		if !ok {
			names := make([]string, 0, len(f.Env))
			for n := range f.Env {
				names = append(names, n)
			}
			slices.Sort(names)
			return config{}, usageError{fmt.Sprintf("config %s has no [env.%s]; it has: %s", path, env, strings.Join(names, ", "))}
		}
		overlay(&c.Database, e.Database)
		overlay(&c.Dir, e.Dir)
		overlay(&c.Table, e.Table)
		overlay(&c.DevURL, e.DevURL)
		overlay(&c.Dialect, e.Dialect)
	}
	if err := c.expand(); err != nil {
		return config{}, fmt.Errorf("config %s: %w", path, err)
	}
	if problems := c.check(); len(problems) > 0 {
		return config{}, fmt.Errorf("config %s:\n  %s", path, strings.Join(problems, "\n  "))
	}
	if c.Dir != "" && !filepath.IsAbs(c.Dir) {
		c.Dir = filepath.Join(filepath.Dir(path), c.Dir)
	}
	return c, nil
}

func overlay(dst *string, v string) {
	if v != "" {
		*dst = v
	}
}

var varRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// expand replaces ${NAME} in every value with the environment variable
// NAME, so secrets stay out of the file. An unset variable is an error.
func (c *config) expand() error {
	var errs []error
	ex := func(s *string) {
		*s = varRe.ReplaceAllStringFunc(*s, func(m string) string {
			name := varRe.FindStringSubmatch(m)[1]
			v, ok := os.LookupEnv(name)
			if !ok {
				errs = append(errs, fmt.Errorf("${%s} is not set", name))
			}
			return v
		})
	}
	for _, s := range []*string{&c.Database, &c.Dir, &c.Table, &c.DevURL, &c.Dialect} {
		ex(s)
	}
	for job, s := range c.sync {
		for _, p := range []*string{&s.Source, &s.Target, &s.Names} {
			ex(p)
		}
		c.sync[job] = s
	}
	return errors.Join(errs...)
}

// check lists the values of the file that cannot work, before anything
// connects: URLs, name styles and the shape of each sync rule.
func (c *config) check() []string {
	var problems []string
	url := func(where, u string) {
		if u == "" || datasync.IsDocumentURL(u) {
			return
		}
		if _, err := dburl.Dialect(u); err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", where, err))
		}
	}
	url("database", c.Database)
	url("dev_url", c.DevURL)
	jobs := slices.Sorted(maps.Keys(c.sync))
	for _, job := range jobs {
		s := c.sync[job]
		at := func(key string) string { return "sync." + job + "." + key }
		url(at("source"), s.Source)
		url(at("target"), s.Target)
		if _, err := datasync.ParseNames(s.Names); err != nil {
			problems = append(problems, at("names")+": "+err.Error())
		}
		column := func(key, spec string) {
			if tbl, col, ok := strings.Cut(spec, "."); !ok || tbl == "" || col == "" {
				problems = append(problems, fmt.Sprintf("%s: %q is not table.column", at(key), spec))
			}
		}
		for spec := range s.Types {
			column("types", spec)
		}
		for spec, a := range s.Add {
			column("add", spec)
			if a.Type == "" || a.Expr == "" {
				problems = append(problems, fmt.Sprintf("%s: %q needs type and expr", at("add"), spec))
			}
		}
		for spec, a := range s.TargetAdd {
			column("target_add", spec)
			if a.Expr == "" {
				problems = append(problems, fmt.Sprintf("%s: %q needs expr", at("target_add"), spec))
			}
		}
		for tbl, cols := range s.Columns {
			if len(cols) == 0 {
				problems = append(problems, fmt.Sprintf("%s: %q lists no columns", at("columns"), tbl))
			}
		}
		for key, m := range map[string]map[string]string{"rename": s.Rename, "where": s.Where, "target_where": s.TargetWhere, "on_delete": s.OnDelete} {
			for k, v := range m {
				if strings.TrimSpace(v) == "" {
					problems = append(problems, fmt.Sprintf("%s: %q is empty", at(key), k))
				}
			}
		}
	}
	slices.Sort(problems)
	return problems
}
