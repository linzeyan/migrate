package dburl

import (
	"strings"
	"testing"

	mysqldrv "github.com/go-sql-driver/mysql"
)

func TestOpenRejectsUnknownScheme(t *testing.T) {
	for _, u := range []string{"oracle://x", "no-scheme", "sqlite://"} {
		if _, _, err := Open(u); err == nil {
			t.Errorf("%q: expected error", u)
		}
	}
}

func TestMySQLURLBecomesDriverDSN(t *testing.T) {
	dsn, err := mysqlDSN("mysql://app:p%40ss%2Fw@db.local/shop?tls=skip-verify")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := mysqldrv.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.User != "app" || cfg.Passwd != "p@ss/w" || cfg.Addr != "db.local:3306" || cfg.DBName != "shop" {
		t.Fatalf("got %+v", cfg)
	}
	if !cfg.ParseTime {
		t.Error("parseTime must be on so applied_at scans into time.Time")
	}
	if cfg.TLSConfig != "skip-verify" {
		t.Errorf("query parameters must pass through: %q", cfg.TLSConfig)
	}
	if strings.Contains(dsn, "multiStatements") {
		t.Error("statements are sent one by one; multiStatements must stay off")
	}
}
