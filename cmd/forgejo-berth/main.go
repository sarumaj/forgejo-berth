// SPDX-License-Identifier: GPL-3.0-or-later

// Command forgejo-berth gives each waiting Forgejo Actions job an ephemeral runner on a
// container slot of a fixed host where its learned memory peak fits.
//
//	forgejo-berth run [--config FILE] [--shadow]        the broker
//	forgejo-berth check [--config FILE]                 checks the configuration and the secrets
//	forgejo-berth slot [--settings-dir DIR] [--] [REQUEST]  the slot's forced SSH command
//	forgejo-berth cycle [--settings-dir DIR] CONTAINER  one slot's reset cycle
//	forgejo-berth pause [--config FILE] [--stop] HOST/SLOT  holds a slot out of service
//	forgejo-berth resume [--config FILE] HOST/SLOT      puts it back
//	forgejo-berth run-now [--config FILE] [--make-room] [--cancel] JOB  a waiting job ahead of the others
//	forgejo-berth version
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"git.ciepiela.org/dawid/forgejo-berth/internal/broker"
	"git.ciepiela.org/dawid/forgejo-berth/internal/config"
	"git.ciepiela.org/dawid/forgejo-berth/internal/forgejo"
	"git.ciepiela.org/dawid/forgejo-berth/internal/history"
	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
	"git.ciepiela.org/dawid/forgejo-berth/internal/provider/docker"
	"git.ciepiela.org/dawid/forgejo-berth/internal/provider/incus"
	"git.ciepiela.org/dawid/forgejo-berth/internal/slot"
	"git.ciepiela.org/dawid/forgejo-berth/internal/web"
)

// version is set at build time (-ldflags "-X main.version=v1.2.3").
var version = "dev"

const (
	defaultConfig      = "/etc/forgejo-berth/config.yml"
	defaultSettingsDir = "/etc/forgejo-berth/slots"
	usage              = `usage: forgejo-berth run [--config FILE] [--shadow]
       forgejo-berth check [--config FILE]
       forgejo-berth slot [--settings-dir DIR] [--] [REQUEST]
       forgejo-berth cycle [--settings-dir DIR] [--log-format text|json] CONTAINER
       forgejo-berth pause [--config FILE] [--stop] HOST/SLOT
       forgejo-berth resume [--config FILE] HOST/SLOT
       forgejo-berth run-now [--config FILE] [--make-room] [--cancel] JOB
       forgejo-berth version`
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	switch args[0] {
	case "version", "--version":
		fmt.Fprintln(stdout, version)
		return 0
	case "run":
		return runBroker(args[1:], stderr)
	case "check":
		return check(args[1:], stdout, stderr)
	case "slot":
		return runSlot(args[1:], stdin, stdout, stderr)
	case "cycle":
		return runCycle(args[1:], stdout, stderr)
	case "pause", "resume":
		return runPause(args[0], args[1:], stdout, stderr)
	case "run-now":
		return runNow(args[1:], stdout, stderr)
	}
	fmt.Fprintln(stderr, usage)
	return 2
}

func loadConfig(name string, args []string, stderr io.Writer, extra func(*flag.FlagSet)) (*config.Config, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", defaultConfig, "the configuration file")
	if extra != nil {
		extra(fs)
	}
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	return config.Load(*path)
}

func logger(cfg *config.Config, w io.Writer) *slog.Logger {
	var level slog.Level
	_ = level.UnmarshalText([]byte(cfg.Log.Level))
	opts := &slog.HandlerOptions{Level: level}
	if cfg.Log.Format == "json" {
		return slog.New(slog.NewJSONHandler(w, opts))
	}
	return slog.New(slog.NewTextHandler(w, opts))
}

// tokens reads the admin token and the trusted owners' tokens.
func tokens(cfg *config.Config) (string, map[string]string, error) {
	admin, err := config.ReadSecret(cfg.Forgejo.AdminTokenFile)
	if err != nil {
		return "", nil, fmt.Errorf("the admin token: %w", err)
	}
	owners := map[string]string{}
	for owner, file := range cfg.Trusted.Owners {
		if owners[owner], err = config.ReadSecret(file); err != nil {
			return "", nil, fmt.Errorf("the token of %s: %w", owner, err)
		}
	}
	return admin, owners, nil
}

func check(args []string, stdout, stderr io.Writer) int {
	cfg, err := loadConfig("check", args, stderr, nil)
	if err == nil {
		_, _, err = tokens(cfg)
	}
	if err == nil {
		err = checkFiles(cfg)
	}
	if err == nil && cfg.Control.TokenFile != "" {
		if _, err = config.ReadSecret(cfg.Control.TokenFile); err != nil {
			err = fmt.Errorf("control.token_file: %w", err)
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "the configuration is valid: %d hosts, %d trusted owners\n", len(cfg.Hosts), len(cfg.Trusted.Owners))
	return 0
}

// checkFiles checks that the provider's files are there: the SSH key, or the TLS files
// and the runner's configuration templates, each host's own included.
func checkFiles(cfg *config.Config) error {
	var files, secrets []string
	p := cfg.Provider
	switch p.Type {
	case config.ProviderSSH:
		secrets = []string{p.SSH.KeyFile}
	case config.ProviderDocker, config.ProviderIncus:
		for _, h := range cfg.Hosts {
			t := cfg.HostTLS(h)
			files = append(files, t.CAFile, t.CertFile, cfg.HostSlots(h).ConfigTemplate)
			secrets = append(secrets, t.KeyFile)
		}
	}
	for _, f := range secrets {
		if f != "" {
			files = append(files, config.Secret(f))
		}
	}
	for _, f := range files {
		if f == "" {
			continue
		}
		if _, err := os.Stat(f); err != nil {
			return err
		}
	}
	return nil
}

func runBroker(args []string, stderr io.Writer) int {
	var shadow bool
	cfg, err := loadConfig("run", args, stderr, func(fs *flag.FlagSet) {
		fs.BoolVar(&shadow, "shadow", false, "compute and log decisions without acting on them")
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	cfg.Shadow = cfg.Shadow || shadow
	log := logger(cfg, stderr)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := serve(ctx, cfg, log); err != nil {
		log.Error("cannot run", "error", err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	admin, owners, err := tokens(cfg)
	if err != nil {
		return err
	}
	if !cfg.Shadow {
		if err := os.MkdirAll(filepath.Dir(cfg.History.Path), 0o700); err != nil {
			return err
		}
	}
	hist, err := history.Open(cfg.History.Path, cfg.Shadow)
	if err != nil {
		return err
	}
	defer hist.Close()
	slots, stopSlots, err := newProvider(cfg, log)
	if err != nil {
		return err
	}
	defer stopSlots()
	b, err := broker.New(cfg, broker.Options{
		Forge:    forgejo.New(cfg.Forgejo.URL, admin, owners, nil).WithLog(log),
		Provider: slots,
		History:  hist,
		Log:      log,
		Version:  version,
	})
	if err != nil {
		return err
	}
	if cfg.Listen != "" {
		listener, err := net.Listen("tcp", cfg.Listen)
		if err != nil {
			return err
		}
		ctl := &web.Control{Broker: b, UserHeader: cfg.Control.UserHeader, Users: cfg.Control.Users}
		if cfg.Control.TokenFile != "" {
			if ctl.Token, err = config.ReadSecret(cfg.Control.TokenFile); err != nil {
				return fmt.Errorf("control.token_file: %w", err)
			}
		}
		server := &http.Server{Handler: web.HandlerWith(b, ctl), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("the HTTP server stopped", "error", err)
			}
		}()
		defer server.Close()
	}
	log.Info("started", "version", version, "hosts", len(cfg.Hosts), "shadow", b.Shadow())
	if err := b.Sweep(ctx); err != nil {
		log.Warn("the sweep of leftover runners failed", "error", err)
	}
	interval := time.Duration(cfg.IntervalSeconds * float64(time.Second))
	for {
		looked := time.Now()
		look(ctx, b, cfg, log)
		done := time.Now()
		select {
		case <-ctx.Done():
			log.Info("stopped")
			return nil
		case <-time.After(interval):
		case <-b.Wake():
			// A job asked to run now (or taken back): the next look soon, at most one each
			// wakeGap however often people ask, never later than the interval's.
			wait := min(max(time.Second, wakeGap-time.Since(looked)), interval-time.Since(done))
			select {
			case <-ctx.Done():
				log.Info("stopped")
				return nil
			case <-time.After(wait):
			}
		}
	}
}

// wakeGap is the least time between two looks when requests wake the loop.
const wakeGap = 5 * time.Second

// newProvider makes the configuration's provider, and what stops it: the docker and incus
// providers run the slots' cycles in this process.
func newProvider(cfg *config.Config, log *slog.Logger) (provider.Provider, func(), error) {
	switch cfg.Provider.Type {
	case config.ProviderDocker:
		hosted, err := docker.New(cfg, log)
		if err != nil {
			return nil, nil, err
		}
		return hosted, hosted.Stop, nil
	case config.ProviderIncus:
		hosted, err := incus.New(cfg, log)
		if err != nil {
			return nil, nil, err
		}
		return hosted, hosted.Stop, nil
	}
	return provider.NewSSH(cfg.Provider.SSH, nil), func() {}, nil
}

// look runs one tick; a failure (or a panic) is logged and the next look may succeed.
func look(ctx context.Context, b *broker.Broker, cfg *config.Config, log *slog.Logger) {
	defer func() {
		if r := recover(); r != nil {
			log.Error("this look failed", "panic", fmt.Sprint(r))
		}
	}()
	if err := b.Tick(ctx); err != nil && ctx.Err() == nil {
		log.Error("this look failed", "error", err)
	}
	if cfg.MetricsFile != "" {
		if err := broker.WriteFile(cfg.MetricsFile, []byte(b.Snapshot().Metrics()), 0o644); err != nil {
			log.Error("the metrics file was not written", "error", err)
		}
	}
	if cfg.StateFile != "" {
		data, _ := json.MarshalIndent(b.Snapshot(), "", "  ")
		if err := broker.WriteFile(cfg.StateFile, append(data, '\n'), 0o644); err != nil {
			log.Error("the state file was not written", "error", err)
		}
	}
}

// runSlot is the slot's forced command. The request is one argument, after the flags; after
// "--" it is never taken for a flag, whatever it begins with, so a forced command of the form
// slot -- "$SSH_ORIGINAL_COMMAND" cannot be given flags by the request.
func runSlot(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("slot", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("settings-dir", defaultSettingsDir, "the slots' settings")
	if err := fs.Parse(args); err != nil {
		fmt.Fprintln(stderr, "usage: forgejo-berth slot [--settings-dir DIR] [--] [REQUEST]")
		return 2
	}
	request := os.Getenv("SSH_ORIGINAL_COMMAND")
	if fs.NArg() > 0 {
		request = fs.Arg(0)
	}
	if fs.NArg() > 1 {
		fmt.Fprintln(stderr, "the request is one argument")
		return 1
	}
	return slot.Command(request, *dir, stdin, stdout, stderr)
}

// runPause pauses or resumes a slot of the configuration: through the slot command for an
// SSH host, in the broker's state directory for the docker and incus providers (whose running
// broker's cycles see it there).
func runPause(name string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", defaultConfig, "the configuration file")
	var stop bool
	if name == "pause" {
		fs.BoolVar(&stop, "stop", false, "stop the slot's job at once rather than let it end")
	}
	if err := fs.Parse(args); err != nil || fs.NArg() != 1 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	hostName, container, _ := strings.Cut(fs.Arg(0), "/")
	if !config.Name.MatchString(hostName) || !config.Name.MatchString(container) {
		fmt.Fprintf(stderr, "%q is not HOST/SLOT\n", fs.Arg(0))
		return 2
	}
	cfg, err := config.Load(*path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	err = func() error {
		host, ok := cfg.Host(hostName)
		if !ok {
			return fmt.Errorf("no host %s in the configuration", hostName)
		}
		var slots provider.Pauser
		switch cfg.Provider.Type {
		case config.ProviderDocker, config.ProviderIncus:
			if !slices.Contains(host.Slots, container) {
				return fmt.Errorf("no slot %s on %s", container, hostName)
			}
			if cfg.Provider.Type == config.ProviderDocker {
				slots, err = docker.Slots(cfg)
			} else {
				slots, err = incus.Slots(cfg)
			}
			if err != nil {
				return err
			}
		default:
			slots = provider.NewSSH(cfg.Provider.SSH, nil)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		var state string
		if name == "pause" {
			state, err = slots.Pause(ctx, host, container, stop)
		} else {
			state, err = slots.Resume(ctx, host, container)
		}
		if err != nil {
			return err
		}
		done := map[bool]string{true: "paused", false: "resumed"}[name == "pause"]
		fmt.Fprintf(stdout, "%s/%s: %s; the slot is %s\n", hostName, container, done, state)
		return nil
	}()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func runCycle(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cycle", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("settings-dir", defaultSettingsDir, "the slots' settings")
	format := fs.String("log-format", "text", "text or json")
	if err := fs.Parse(args); err != nil || fs.NArg() != 1 || !config.Name.MatchString(fs.Arg(0)) {
		fmt.Fprintln(stderr, "usage: forgejo-berth cycle [--settings-dir DIR] [--log-format text|json] CONTAINER")
		return 2
	}
	s := slot.LoadSlots(*dir)[fs.Arg(0)]
	if s == nil {
		fmt.Fprintf(stderr, "no slot %s in %s\n", fs.Arg(0), *dir)
		return 1
	}
	log := slog.New(slog.NewTextHandler(stdout, nil))
	if *format == "json" {
		log = slog.New(slog.NewJSONHandler(stdout, nil))
	}
	// A stop ends the cycle after the step in progress.
	var stopping atomic.Bool
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, os.Interrupt)
	go func() {
		<-sig
		stopping.Store(true)
	}()
	system := slot.NewIncus(s)
	system.Out = stdout
	slot.NewCycle(s, system, slot.CycleOptions{Log: log, Stopping: stopping.Load}).Run()
	return 0
}

// runNow asks the running broker (at its listen address, with control.token_file's token)
// for a waiting job to run now, or no longer (--cancel).
func runNow(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("run-now", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", defaultConfig, "the configuration file")
	makeRoom := fs.Bool("make-room", false, "stop running jobs if no host fits it (they run again from their start)")
	cancel := fs.Bool("cancel", false, "take the request back")
	if err := fs.Parse(args); err != nil || fs.NArg() != 1 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	var job int64
	if _, err := fmt.Sscan(fs.Arg(0), &job); err != nil || job <= 0 {
		fmt.Fprintf(stderr, "%q is not a job's id\n", fs.Arg(0))
		return 2
	}
	cfg, err := config.Load(*path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if cfg.Listen == "" || cfg.Control.TokenFile == "" {
		fmt.Fprintln(stderr, "run-now needs listen and control.token_file in the configuration")
		return 1
	}
	token, err := config.ReadSecret(cfg.Control.TokenFile)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	host, port, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		fmt.Fprintf(stderr, "listen %q: %v\n", cfg.Listen, err)
		return 1
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	address := "http://" + net.JoinHostPort(host, port) + "/run-now"
	if *cancel {
		address += "/cancel"
	}
	body, _ := json.Marshal(map[string]any{"job": job, "make_room": *makeRoom})
	req, err := http.NewRequest(http.MethodPost, address, strings.NewReader(string(body)))
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		text, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		fmt.Fprintf(stderr, "the broker refused: %s %s\n", resp.Status, strings.TrimSpace(string(text)))
		return 1
	}
	if *cancel {
		fmt.Fprintf(stdout, "job %d: no longer to run now\n", job)
	} else {
		fmt.Fprintf(stdout, "job %d: runs now%s; the broker's next look takes it\n", job,
			map[bool]string{true: ", making room", false: ""}[*makeRoom])
	}
	return 0
}
