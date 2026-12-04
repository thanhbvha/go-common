package main

// Run from the repository root: go run ./examples/config
//
// Every scenario works in its own temporary directory and uses a unique
// environment prefix, so the example is repeatable and leaves nothing behind.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/thanhbvha/go-common/v2/config"
)

// Always use `mapstructure` tags (not json/yaml): they name the file key and,
// uppercased and joined with "_", the environment variable.
type ServerConfig struct {
	Host         string        `mapstructure:"host"`
	Port         int           `mapstructure:"port"`
	ReadTimeout  time.Duration `mapstructure:"read_timeout"`  // "5s", "1m30s"
	AllowOrigins []string      `mapstructure:"allow_origins"` // "a.com,b.com" from env
}

type DatabaseConfig struct {
	DSN      string `mapstructure:"dsn"`
	PoolSize int    `mapstructure:"pool_size"`
}

// Meta is embedded with `,squash`, so its fields live at the top level
// (name, mode) instead of under a "meta" key.
type Meta struct {
	Name string `mapstructure:"name"`
	Mode string `mapstructure:"mode"`
}

type AppConfig struct {
	Meta     `mapstructure:",squash"`
	Server   ServerConfig    `mapstructure:"server"`
	Database DatabaseConfig  `mapstructure:"database"`
	Cache    *DatabaseConfig `mapstructure:"cache"` // pointer structs are bound too
}

func main() {
	dir, err := os.MkdirTemp("", "config-example-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	for _, step := range []struct {
		title string
		run   func(dir string) error
	}{
		{"1. YAML file + environment override", yamlWithEnvOverride},
		{"2. .env file, with and without prefix", dotenvFile},
		{"3. Environment only (no file, e.g. containers)", environmentOnly},
		{"4. Defaults, typed values and validation", defaultsAndValidation},
		{"5. Failed loads never touch the previous config", failedLoadIsTransactional},
		{"6. Hot reload with Watch", hotReload},
	} {
		fmt.Printf("\n--- %s ---\n", step.title)
		if err := step.run(dir); err != nil {
			log.Fatalf("%s: %v", step.title, err)
		}
	}
}

// 1. File values are the base layer; real environment variables win.
func yamlWithEnvOverride(dir string) error {
	path := write(dir, "config.yaml", `
name: GoCommonExample
mode: development
server:
  host: 127.0.0.1
  port: 8080
  read_timeout: 5s
  allow_origins: [https://a.example, https://b.example]
database:
  dsn: postgres://user:secret@localhost:5432/db
  pool_size: 10
`)
	// APP_SERVER_PORT maps to server.port ("." and "-" become "_").
	defer setenv("APP_SERVER_PORT", "9999")()

	opts := config.DefaultOptions() // enables environment binding; Options{} does not
	opts.Path = path
	opts.EnvPrefix = "APP"

	var cfg AppConfig
	if err := config.Load(opts, &cfg); err != nil {
		return err
	}
	fmt.Printf("name=%s mode=%s\n", cfg.Name, cfg.Mode)
	fmt.Printf("port=%d (file says 8080, APP_SERVER_PORT wins)\n", cfg.Server.Port)
	fmt.Printf("read_timeout=%s origins=%v\n", cfg.Server.ReadTimeout, cfg.Server.AllowOrigins)
	fmt.Printf("database=%s pool=%d\n", redact(cfg.Database.DSN), cfg.Database.PoolSize)
	return nil
}

// 2. dotenv files use flat names. With an EnvPrefix, PREFIX_SERVER_PORT in the
// file is preferred over SERVER_PORT, matching the real variable name. Real
// environment variables still beat the file.
func dotenvFile(dir string) error {
	path := write(dir, ".env", `
NAME=DotEnvExample
SERVER_PORT=3000
DATABASE_POOL_SIZE=50
`)
	var plain AppConfig
	// LoadEnv ignores only a missing file; parse and permission errors are returned.
	if err := config.LoadEnv(path, &plain); err != nil {
		return err
	}
	fmt.Printf("no prefix:   name=%s port=%d pool=%d\n", plain.Name, plain.Server.Port, plain.Database.PoolSize)

	path = write(dir, ".env", `
SERVER_PORT=3000
APP_SERVER_PORT=4000
APP_NAME=PrefixedExample
`)
	opts := config.DefaultOptions()
	opts.Path, opts.EnvPrefix = path, "APP"
	var prefixed AppConfig
	if err := config.Load(opts, &prefixed); err != nil {
		return err
	}
	fmt.Printf("APP prefix:  name=%s port=%d (APP_SERVER_PORT beats SERVER_PORT)\n", prefixed.Name, prefixed.Server.Port)

	defer setenv("APP_SERVER_PORT", "5000")()
	if err := config.Load(opts, &prefixed); err != nil {
		return err
	}
	fmt.Printf("real env:    port=%d (process environment beats the file)\n", prefixed.Server.Port)

	if err := config.LoadEnv(filepath.Join(dir, "missing.env"), &plain); err != nil {
		return err
	}
	fmt.Println("missing .env file: ignored by LoadEnv")
	return nil
}

// 3. Path == "" reads the environment only; nested and pointer structs are
// bound even though no file declares them.
func environmentOnly(string) error {
	defer setenv("ENVONLY_NAME", "from-env")()
	defer setenv("ENVONLY_SERVER_READ_TIMEOUT", "1m30s")()
	defer setenv("ENVONLY_SERVER_ALLOW_ORIGINS", "https://a.example,https://b.example")()
	defer setenv("ENVONLY_CACHE_POOL_SIZE", "4")()

	opts := config.DefaultOptions()
	opts.EnvPrefix = "ENVONLY"
	var cfg AppConfig
	if err := config.Load(opts, &cfg); err != nil {
		return err
	}
	fmt.Printf("name=%s timeout=%s origins=%v cache=%+v\n",
		cfg.Name, cfg.Server.ReadTimeout, cfg.Server.AllowOrigins, *cfg.Cache)
	return nil
}

// 4. Anything already set on the target is a default: fields missing from
// every source keep it. Validate runs after decoding and rejects the result.
func defaultsAndValidation(dir string) error {
	path := write(dir, "partial.yaml", "name: Partial\nserver:\n  port: 70000\n")
	opts := config.DefaultOptions()
	opts.Path = path
	opts.EnvPrefix = "DEFAULTS"
	opts.Validate = func(v any) error {
		c := v.(*AppConfig)
		var errs []error
		if c.Server.Port < 1 || c.Server.Port > 65535 {
			errs = append(errs, fmt.Errorf("server.port %d out of range", c.Server.Port))
		}
		if c.Database.PoolSize <= 0 {
			errs = append(errs, errors.New("database.pool_size must be positive"))
		}
		return errors.Join(errs...)
	}
	cfg := AppConfig{Meta: Meta{Mode: "production"}, Database: DatabaseConfig{PoolSize: 20}}

	err := config.Load(opts, &cfg)
	fmt.Printf("invalid port rejected: %v\n", strings.ReplaceAll(fmt.Sprint(err), "\n", "; "))

	defer setenv("DEFAULTS_SERVER_PORT", "8080")() // env fixes the bad file value
	if err := config.Load(opts, &cfg); err != nil {
		return err
	}
	fmt.Printf("name=%s mode=%s (default kept) port=%d pool=%d (default kept)\n",
		cfg.Name, cfg.Mode, cfg.Server.Port, cfg.Database.PoolSize)
	return nil
}

// 5. Load decodes into a copy and only replaces the target after validation,
// so a malformed value cannot leave a half-updated configuration behind.
// Errors from decoding do not echo the offending value (it may be a secret).
func failedLoadIsTransactional(string) error {
	const secret = "s3cr3t-not-a-number"
	defer setenv("ATOMIC_SERVER_PORT", secret)()

	opts := config.DefaultOptions()
	opts.EnvPrefix = "ATOMIC"
	cfg := AppConfig{Meta: Meta{Name: "last-good"}}
	err := config.Load(opts, &cfg)
	if err == nil {
		return errors.New("malformed port was accepted")
	}
	fmt.Printf("load failed, leaked value: %t\n", strings.Contains(err.Error(), secret))
	fmt.Printf("target unchanged: name=%s\n", cfg.Name)

	fmt.Printf("nil target: %v\n", config.Load(opts, nil))
	return nil
}

// 6. Watch publishes the first valid snapshot immediately, then a new one for
// each valid change. Invalid edits go to onError and the last good snapshot
// stays live. Snapshots are immutable: swap the pointer, never mutate.
func hotReload(dir string) error {
	path := write(dir, "live.yaml", "name: v1\nserver:\n  port: 8080\n")
	var current atomic.Pointer[AppConfig]
	changed, rejected := make(chan struct{}, 4), make(chan error, 4)

	opts := config.DefaultOptions()
	opts.Path = path
	opts.Validate = func(v any) error {
		if v.(*AppConfig).Server.Port <= 0 {
			return errors.New("server.port must be positive")
		}
		return nil
	}
	w, err := config.Watch(context.Background(), opts,
		func() any { return &AppConfig{} },
		func(v any) { current.Store(v.(*AppConfig)); changed <- struct{}{} },
		func(err error) { rejected <- err },
	)
	if err != nil {
		return err
	}
	defer w.Close() // register with your app lifecycle (foundation) in real services

	<-changed
	fmt.Printf("initial: name=%s port=%d\n", current.Load().Name, current.Load().Server.Port)

	// Editors and Kubernetes replace files atomically; write a temp file and rename.
	replace(dir, path, "name: v2\nserver:\n  port: 9090\n")
	if !wait(changed) {
		return errors.New("reload not observed")
	}
	fmt.Printf("reloaded: name=%s port=%d\n", current.Load().Name, current.Load().Server.Port)

	replace(dir, path, "name: broken\nserver:\n  port: 0\n")
	select {
	case err := <-rejected:
		fmt.Printf("rejected: %v\n", err)
	case <-time.After(3 * time.Second):
		return errors.New("rejection not observed")
	}
	fmt.Printf("still serving: name=%s port=%d\n", current.Load().Name, current.Load().Server.Port)
	return nil
}

// ---------------------------- helpers ----------------------------

func write(dir, name, content string) string {
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(strings.TrimLeft(content, "\n")), 0o600); err != nil {
		log.Fatal(err)
	}
	return path
}

func replace(dir, path, content string) {
	tmp := write(dir, "live.tmp", content)
	if err := os.Rename(tmp, path); err != nil {
		log.Fatal(err)
	}
}

func setenv(key, value string) (restore func()) {
	prev, had := os.LookupEnv(key)
	_ = os.Setenv(key, value)
	return func() {
		if had {
			_ = os.Setenv(key, prev)
		} else {
			_ = os.Unsetenv(key)
		}
	}
}

func wait(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	case <-time.After(3 * time.Second):
		return false
	}
}

// redact hides the password so examples never print credentials.
func redact(dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return "<unparseable>"
	}
	return u.Redacted()
}
