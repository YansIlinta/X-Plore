package main

import (
	"github.com/YansIlinta/X-Plore/internal/lab"
	"os"
)

func main() {
	os.Exit(lab.Run("roomd", os.Args[1:], os.Stdout, os.Stderr))
}
