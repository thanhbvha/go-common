//go:build integration

package chaos

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	gonats "github.com/nats-io/nats.go"
)

// Fixtures are brand-new containers and networks created by this run and
// labelled with its run ID. Every docker call uses a fixed argument list (never
// a shell) and a container name this run created; cleanup removes only those.
const labelKey = "go-common.eventbus.chaos"

type docker struct {
	t     *testing.T
	run   string
	mu    sync.Mutex
	owned map[string]bool // container names
	nets  []string
}

func newDocker(t *testing.T) *docker {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker is not installed")
	}
	if out, err := exec.Command("docker", "version", "--format", "{{.Server.Version}}").CombinedOutput(); err != nil {
		t.Skipf("docker daemon unavailable: %s", strings.TrimSpace(string(out)))
	}
	d := &docker{t: t, run: fmt.Sprintf("%d", time.Now().UnixNano()), owned: map[string]bool{}}
	t.Cleanup(d.cleanup)
	return d
}

func (d *docker) cmd(timeout time.Duration, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (d *docker) must(timeout time.Duration, args ...string) string {
	d.t.Helper()
	out, err := d.cmd(timeout, args...)
	if err != nil {
		d.t.Fatalf("docker %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return out
}

func (d *docker) cleanup() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for name := range d.owned {
		_, _ = d.cmd(60*time.Second, "rm", "-f", "-v", name) // -v: the images declare anonymous volumes
	}
	// Sweep anything this run labelled (a container whose start failed halfway).
	if ids, err := d.cmd(30*time.Second, "ps", "-aq", "--filter", "label="+labelKey+"="+d.run); err == nil && ids != "" {
		_, _ = d.cmd(60*time.Second, append([]string{"rm", "-f", "-v"}, strings.Fields(ids)...)...)
	}
	for _, n := range d.nets {
		_, _ = d.cmd(30*time.Second, "network", "rm", n)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// fixture is one single-node broker container.
type fixture struct {
	d       *docker
	driver  string
	variant string
	name    string
	network string
	addr    string // 127.0.0.1:port on the host
}

// start creates a broker. variant selects persistence for Redis:
// "aof-everysec" (default), "aof-always" or "none" (the unsafe default).
func (d *docker) start(driver, variant string) *fixture {
	d.t.Helper()
	port := freePort(d.t)
	f := &fixture{d: d, driver: driver, variant: variant, addr: fmt.Sprintf("127.0.0.1:%d", port)}
	f.name = fmt.Sprintf("eb-chaos-%s-%s-%d", driver, d.run, port)
	f.network = "eb-chaos-net-" + f.name
	label := labelKey + "=" + d.run

	d.must(30*time.Second, "network", "create", "--label", label, f.network)
	d.mu.Lock()
	d.nets = append(d.nets, f.network)
	d.owned[f.name] = true
	d.mu.Unlock()

	args := []string{"run", "-d", "--name", f.name, "--label", label, "--network", f.network}
	switch driver {
	case "redis":
		args = append(args, "-p", fmt.Sprintf("127.0.0.1:%d:6379", port), "redis:7.4.7-alpine", "redis-server", "--save", "")
		switch variant {
		case "none":
			args = append(args, "--appendonly", "no")
		case "aof-always":
			args = append(args, "--appendonly", "yes", "--appendfsync", "always")
		default:
			args = append(args, "--appendonly", "yes", "--appendfsync", "everysec")
		}
	case "nats":
		args = append(args, "-p", fmt.Sprintf("127.0.0.1:%d:4222", port), "nats:2.11-alpine", "-js", "-sd", "/data/jetstream")
	case "kafka":
		args = append(args, "-p", fmt.Sprintf("127.0.0.1:%d:9092", port),
			"-e", "KAFKA_NODE_ID=1", "-e", "KAFKA_PROCESS_ROLES=broker,controller",
			"-e", "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
			"-e", fmt.Sprintf("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:%d", port),
			"-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
			"-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
			"-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
			"-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
			"-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
			"-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
			"-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
			"-e", "KAFKA_HEAP_OPTS=-Xms256m -Xmx512m",
			"apache/kafka:3.9.1")
	default:
		d.t.Fatalf("unknown driver %q", driver)
	}
	d.must(120*time.Second, args...)
	if err := f.waitReady(90 * time.Second); err != nil {
		out, _ := d.cmd(15*time.Second, "logs", "--tail", "20", f.name)
		d.t.Fatalf("%s did not become ready: %v\n%s", driver, err, out)
	}
	return f
}

func (f *fixture) own() {
	f.d.t.Helper()
	f.d.mu.Lock()
	ok := f.d.owned[f.name]
	f.d.mu.Unlock()
	if !ok || !strings.HasPrefix(f.name, "eb-chaos-") {
		f.d.t.Fatalf("refusing to touch container %q: not created by this run", f.name)
	}
}

func (f *fixture) do(timeout time.Duration, verb string, extra ...string) {
	f.d.t.Helper()
	f.own()
	f.d.must(timeout, append([]string{verb}, append(extra, f.name)...)...)
}

// Faults. restart is a graceful stop and start (SIGTERM), kill a crash of the
// broker process (SIGKILL), stop/start a full outage, pause a black hole (the
// socket stays open and nothing answers), disconnect a lost network (connections
// are refused or reset). None of them models a host power loss: the kernel page
// cache survives a killed process, so these cannot expose a missing fsync.
func (f *fixture) restart()    { f.do(90*time.Second, "restart", "-t", "20") }
func (f *fixture) kill()       { f.do(30*time.Second, "kill") }
func (f *fixture) stop()       { f.do(60*time.Second, "stop", "-t", "20") }
func (f *fixture) startAgain() { f.do(60*time.Second, "start") }
func (f *fixture) pause()      { f.do(30*time.Second, "pause") }
func (f *fixture) unpause()    { f.do(30*time.Second, "unpause") }
func (f *fixture) disconnect() {
	f.own()
	f.d.must(30*time.Second, "network", "disconnect", f.network, f.name)
}
func (f *fixture) connect() {
	f.own()
	f.d.must(30*time.Second, "network", "connect", f.network, f.name)
}

func (f *fixture) waitReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if f.ready() {
			return nil
		}
		time.Sleep(250 * time.Millisecond)
	}
	return fmt.Errorf("not ready after %v", timeout)
}

func (f *fixture) ready() bool {
	switch f.driver {
	case "redis":
		c, err := net.DialTimeout("tcp", f.addr, time.Second)
		if err != nil {
			return false
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(time.Second))
		if _, err := c.Write([]byte("PING\r\n")); err != nil {
			return false
		}
		buf := make([]byte, 16)
		n, _ := c.Read(buf)
		return strings.HasPrefix(string(buf[:n]), "+PONG") // -LOADING while the AOF replays
	case "nats":
		nc, err := gonats.Connect("nats://"+f.addr, gonats.Timeout(time.Second), gonats.MaxReconnects(0))
		if err != nil {
			return false
		}
		defer nc.Close()
		js, err := nc.JetStream()
		if err != nil {
			return false
		}
		_, err = js.AccountInfo()
		return err == nil
	default: // kafka
		_, err := f.d.cmd(15*time.Second, "exec", f.name, "/opt/kafka/bin/kafka-broker-api-versions.sh", "--bootstrap-server", "localhost:9092")
		return err == nil
	}
}
