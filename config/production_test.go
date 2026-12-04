package config

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestEnvironmentOnlyAndMissingFileFields(t *testing.T) {
	type Nested struct {
		Port int `mapstructure:"port"`
	}
	type App struct {
		Name   string  `mapstructure:"name"`
		Server *Nested `mapstructure:"server"`
	}
	t.Setenv("REVIEW_NAME", "service")
	t.Setenv("REVIEW_SERVER_PORT", "8081")
	opts := DefaultOptions()
	opts.EnvPrefix = "REVIEW"
	var got App
	if err := Load(opts, &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "service" || got.Server == nil || got.Server.Port != 8081 {
		t.Fatalf("env fields missing: %+v", got)
	}
	opts.Path = filepath.Join(t.TempDir(), "partial.yaml")
	if err := os.WriteFile(opts.Path, []byte("name: file\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Load(opts, &got); err != nil || got.Server.Port != 8081 {
		t.Fatalf("partial file: %+v %v", got, err)
	}
}

func TestWatcherKeepsLastGoodAndCloses(t *testing.T) {
	type App struct {
		Port int `mapstructure:"port"`
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("port: 10\n")
	opts := DefaultOptions()
	opts.Path = path
	opts.Validate = func(v any) error {
		if v.(*App).Port <= 0 {
			return errors.New("port required")
		}
		return nil
	}
	changes := make(chan int, 8)
	failures := make(chan error, 8)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := Watch(ctx, opts, func() any { return &App{} }, func(v any) { changes <- v.(*App).Port }, func(err error) { failures <- err })
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if n := <-changes; n != 10 {
		t.Fatal(n)
	}
	write("port: 0\n")
	select {
	case <-failures:
	case <-time.After(3 * time.Second):
		t.Fatal("invalid reload not reported")
	}
	select {
	case n := <-changes:
		t.Fatalf("invalid config published: %d", n)
	default:
	}
	write("port: 20\n")
	select {
	case n := <-changes:
		if n != 20 {
			t.Fatal(n)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reload timeout")
	}
	cancel()
	select {
	case <-w.Done():
	case <-time.After(time.Second):
		t.Fatal("watcher did not stop")
	}
}

func TestNestedDotenvAndValidationAtomicity(t *testing.T) {
	type App struct {
		Server struct {
			Port int `mapstructure:"port"`
		} `mapstructure:"server"`
	}
	path := filepath.Join(t.TempDir(), ".env")
	if err := os.WriteFile(path, []byte("SERVER_PORT=8181\n"), 0600); err != nil {
		t.Fatal(err)
	}
	opts := DefaultOptions()
	opts.Path = path
	var got App
	if err := Load(opts, &got); err != nil || got.Server.Port != 8181 {
		t.Fatalf("nested dotenv: %+v %v", got, err)
	}
	opts.Validate = func(any) error { return errors.New("reject") }
	if err := Load(opts, &got); err == nil || got.Server.Port != 8181 {
		t.Fatal("validation changed target", got, err)
	}
}

func FuzzLoadConfiguration(f *testing.F) {
	f.Add([]byte(`{"name":"service","server":{"port":8080}}`))
	f.Add([]byte(`{"server":`))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			t.Skip()
		}
		type App struct {
			Name   string `mapstructure:"name"`
			Server struct {
				Port int `mapstructure:"port"`
			} `mapstructure:"server"`
		}
		t.Setenv("CONFIGFUZZ_NAME", "env-service")
		path := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		opts := DefaultOptions()
		opts.Path = path
		opts.EnvPrefix = "CONFIGFUZZ"
		cfg := App{Name: "unchanged"}
		err := Load(opts, &cfg)
		if err != nil && cfg.Name != "unchanged" {
			t.Fatal("failed load partially changed caller")
		}
		if err == nil && cfg.Name != "env-service" {
			t.Fatal("environment binding lost")
		}
	})
}

func TestInitializedDefaultsAndFailedDecodeIsolation(t *testing.T) {
	type DB struct {
		Port   int               `mapstructure:"port"`
		Labels map[string]string `mapstructure:"labels"`
	}
	type App struct {
		Name string   `mapstructure:"name"`
		DB   *DB      `mapstructure:"database"`
		Tags []string `mapstructure:"tags"`
	}
	opts := DefaultOptions()
	opts.EnvPrefix = "DEFAULTTEST"
	opts.Path = filepath.Join(t.TempDir(), "config.yaml")
	initial := func() App {
		return App{Name: "default", DB: &DB{Port: 5432, Labels: map[string]string{"region": "old"}}, Tags: []string{"existing"}}
	}
	cfg := initial()
	if err := os.WriteFile(opts.Path, []byte("name: configured\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Load(opts, &cfg); err != nil || cfg.Name != "configured" || cfg.DB.Port != 5432 || cfg.Tags[0] != "existing" {
		t.Fatal("defaults lost", cfg, err)
	}
	cfg = initial()
	originalDB := cfg.DB
	if err := os.WriteFile(opts.Path, []byte("database:\n  labels:\n    region: changed\ntags: [changed]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DEFAULTTEST_DATABASE_PORT", "invalid-port")
	if err := Load(opts, &cfg); err == nil {
		t.Fatal("malformed env accepted")
	}
	if cfg.DB != originalDB || cfg.DB.Labels["region"] != "old" || cfg.Tags[0] != "existing" || cfg.Name != "default" {
		t.Fatalf("failed decode mutated defaults: %+v", cfg)
	}
}

func TestExplicitEmptyEnvironmentOverridesDefault(t *testing.T) {
	type App struct {
		Name string `mapstructure:"name"`
	}
	cfg := App{Name: "default"}
	opts := DefaultOptions()
	opts.EnvPrefix = "EMPTYTEST"
	t.Setenv("EMPTYTEST_NAME", "")
	if err := Load(opts, &cfg); err != nil || cfg.Name != "" {
		t.Fatal("explicit empty env ignored", cfg, err)
	}
}

func TestDotenvHonorsEnvPrefix(t *testing.T) {
	type App struct {
		Name   string `mapstructure:"name"`
		Server struct {
			Port int `mapstructure:"port"`
		} `mapstructure:"server"`
	}
	path := filepath.Join(t.TempDir(), ".env")
	if err := os.WriteFile(path, []byte("SERVER_PORT=8\nDOTP_SERVER_PORT=9\nDOTP_NAME=x\n"), 0600); err != nil {
		t.Fatal(err)
	}
	opts := DefaultOptions()
	opts.Path, opts.EnvPrefix = path, "DOTP"
	var got App
	if err := Load(opts, &got); err != nil || got.Name != "x" || got.Server.Port != 9 {
		t.Fatalf("prefixed dotenv ignored: %+v %v", got, err)
	}
	t.Setenv("DOTP_SERVER_PORT", "10") // real environment still beats the file
	if err := Load(opts, &got); err != nil || got.Server.Port != 10 {
		t.Fatalf("env must override dotenv: %+v %v", got, err)
	}
}

func TestEnvTypesAndNoValueInErrors(t *testing.T) {
	type App struct {
		Hosts []string      `mapstructure:"hosts"`
		TTL   time.Duration `mapstructure:"ttl"`
		Port  *int          `mapstructure:"port"`
	}
	opts := DefaultOptions()
	opts.EnvPrefix = "TYPES"
	t.Setenv("TYPES_HOSTS", "a,b")
	t.Setenv("TYPES_TTL", "5s")
	t.Setenv("TYPES_PORT", "7")
	var got App
	if err := Load(opts, &got); err != nil || len(got.Hosts) != 2 || got.TTL != 5*time.Second || got.Port == nil || *got.Port != 7 {
		t.Fatalf("typed env: %+v %v", got, err)
	}
	const secret = "s3cr3t-value"
	for _, name := range []string{"TYPES_TTL", "TYPES_PORT"} {
		t.Setenv(name, secret)
		if err := Load(opts, &App{}); err == nil || strings.Contains(err.Error(), secret) {
			t.Fatalf("%s: want an error without the value, got %v", name, err)
		}
		t.Setenv(name, "1")
	}
}

func TestWatcherIgnoresUnrelatedFiles(t *testing.T) {
	type App struct {
		Port int `mapstructure:"port"`
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("port: 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var loads atomic.Int32
	opts := DefaultOptions()
	opts.Path = path
	opts.Validate = func(any) error { loads.Add(1); return nil }
	w, err := Watch(context.Background(), opts, func() any { return &App{} }, func(any) {}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err = os.WriteFile(filepath.Join(dir, "noise.log"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if n := loads.Load(); n != 1 {
		t.Fatalf("unrelated file triggered reload: %d loads", n)
	}
	if err = os.WriteFile(path, []byte("port: 2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for i := 0; loads.Load() < 2; i++ {
		if i > 60 {
			t.Fatal("config change not reloaded")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestWatcherSymlinkReplacement(t *testing.T) {
	type App struct {
		Port int `mapstructure:"port"`
	}
	dir := t.TempDir()
	first := filepath.Join(dir, "v1.yaml")
	second := filepath.Join(dir, "v2.yaml")
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(first, []byte("port: 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(second, []byte("port: 2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(first, path); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	opts := DefaultOptions()
	opts.Path = path
	changes := make(chan int, 4)
	watcher, err := Watch(context.Background(), opts, func() any { return &App{} }, func(value any) { changes <- value.(*App).Port }, func(err error) { t.Errorf("watch reload: %v", err) })
	if err != nil {
		t.Fatal(err)
	}
	defer watcher.Close()
	if got := <-changes; got != 1 {
		t.Fatal(got)
	}
	replacement := filepath.Join(dir, "replacement")
	if err = os.Symlink(second, replacement); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-changes:
		if got != 2 {
			t.Fatal(got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("symlink swap was not reloaded")
	}
}
