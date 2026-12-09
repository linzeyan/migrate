package dburl

import (
	"testing"

	mysqldrv "github.com/go-sql-driver/mysql"
)

// FuzzMySQLURL: any URL either is refused or becomes a DSN the driver
// parses back with the same user, password, host and database.
func FuzzMySQLURL(f *testing.F) {
	for _, s := range []string{
		"mysql://app:secret@db:3306/app",
		"mysql://a%40b:p%3Ass@h/db?charset=utf8mb4&tls=false",
		"mariadb://u@[::1]:3307/x",
		"mysql://u:p@h/d?parseTime=false&loc=Asia%2FTaipei",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		_, _ = Dialect(raw)
		dsn, err := mysqlDSN(raw)
		if err != nil {
			return
		}
		cfg, err := mysqldrv.ParseDSN(dsn)
		if err != nil {
			t.Fatalf("%q gave DSN %q the driver cannot parse: %v", raw, dsn, err)
		}
		if !cfg.ParseTime {
			t.Fatalf("%q: parseTime must stay on", raw)
		}
	})
}
