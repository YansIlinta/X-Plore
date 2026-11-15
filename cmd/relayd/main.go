package main

import (
	"github.com/YansIlinta/X-Plore/internal/command"
	"os"
)

func main() {
	os.Exit(command.Run("relayd", os.Args[1:], os.Stdout, os.Stderr))
}
