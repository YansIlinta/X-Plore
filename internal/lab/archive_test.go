package lab

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/YansIlinta/X-Plore/api"
)

func TestArchiveRuntimeConfig(t *testing.T) {
	valid := ArchiveConfig{Brokers: []string{"127.0.0.1:19092"}, Topic: "xplore.events.v1", Partitions: 12, DSNEnv: "XPLORE_TEST_DSN", Consumer: "archive-mysql-v1", Generation: 1}
	if err := valid.validate("archived"); err != nil {
		t.Fatal(err)
	}
	if valid.Store != "mysql" || valid.Engine != "kafka" || valid.MaxBytes != 1<<20 {
		t.Fatalf("defaults: %+v", valid)
	}
	for _, change := range []func(*ArchiveConfig){func(c *ArchiveConfig) { c.Store = "memory" }, func(c *ArchiveConfig) { c.Engine = "redpanda" }, func(c *ArchiveConfig) { c.MaxBytes = 2 << 20 }, func(c *ArchiveConfig) { c.Generation = 0 }, func(c *ArchiveConfig) { c.Partitions = 0 }} {
		c := valid
		change(&c)
		if err := c.validate("archived"); err == nil {
			t.Fatalf("accepted invalid config: %+v", c)
		}
	}
	t.Setenv("XPLORE_TEST_DSN", "")
	if _, _, err := openHistory(valid); err == nil {
		t.Fatal("missing DSN accepted")
	}
}
func TestArchiveRuntimeRejectsUnsharedMemory(t *testing.T) {
	err := Serve(context.Background(), "archived", Config{Listen: "127.0.0.1:0", Archive: &ArchiveConfig{Engine: "memory", Store: "memory"}})
	var status *api.StatusError
	if !errors.As(err, &status) || status.Code != api.CodeUnsupported {
		t.Fatalf("got %v", err)
	}
	var out, errout bytes.Buffer
	if code := Run("archived", []string{"-h"}, &out, &errout); code != 0 {
		t.Fatalf("help exit %d: %s", code, &errout)
	}
}
func TestArchiveWaitCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if pauseArchive(ctx) {
		t.Fatal("canceled retry continued")
	}
}
