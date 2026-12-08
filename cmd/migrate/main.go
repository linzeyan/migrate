package main

import (
	"os"

	"github.com/linzeyan/migrate/cli"
)

func main() {
	os.Exit(cli.Main(cli.Options{}))
}
