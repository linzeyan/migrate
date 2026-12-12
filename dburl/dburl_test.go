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

func TestErrorsDoNotLeakPasswords(t *testing.T) {
	for _, u := range []string{
		"mysql://app:s3cretpw@db.local:notaport/shop",
		"mysql://app:s3cretpw@db.local/shop?tls=%zz",
		"postgres://app:s3cretpw@db.local:notaport/shop",
		"sqlserver://app:s3cretpw@db.local:notaport?database=x",
	} {
		db, _, err := Open(u)
		if err == nil {
			err = db.Ping()
			db.Close()
		}
		if err != nil && strings.Contains(err.Error(), "s3cretpw") {
			t.Errorf("%s: error leaks the password: %v", u[:strings.Index(u, ":")], err)
		}
	}
}

func TestSQLServerPacketSizeDefaultsToTheLargest(t *testing.T) {
	for in, want := range map[string]string{
		"//sa:pw@h:1433?database=x":                  "sqlserver://sa:pw@h:1433?database=x&packet+size=32767",
		"//sa:pw@h:1433?database=x&packet+size=4096": "sqlserver://sa:pw@h:1433?database=x&packet+size=4096",
	} {
		if got := sqlServerDSN(in); got != want {
			t.Errorf("%s: got %s, want %s; 4 KB packets cost a read syscall each and made verify on SQL Server 1.7x slower on an amd64 runner", in, got, want)
		}
	}
}
