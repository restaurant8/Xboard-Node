package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"github.com/cedar2025/xboard-node/internal/buildinfo"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/machine"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/service"
	"github.com/cedar2025/xboard-node/internal/systune"
)

func main() {
	configPath := flag.String("c", "config.yml", "config file path")
	showVersion := flag.Bool("v", false, "show version")
	flag.Parse()

	if *showVersion {
		fmt.Printf("xboard-node %s (built %s)\n", buildinfo.Version, buildinfo.BuildTime)
		os.Exit(0)
	}

	rootCfg, err := config.LoadRoot(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	instances, err := rootCfg.NormalizeInstances()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to normalize config: %v\n", err)
		os.Exit(1)
	}
	config.InitLogger(instances[0].Log)

	captureRuntimeBaseline()
	applyRuntimeConfig(instances[0].Runtime)
	systune.ApplyProfile(instances[0].Runtime.SysctlTuneEnabled(), instances[0].Runtime.SysctlProfile)

	runWithReload(rootCfg, *configPath)
}

// The caller drains the error channel only after every worker exits.
func recordFailure(first chan<- error, cancel context.CancelFunc, err error) {
	select {
	case first <- err:
	default:
	}
	cancel()
}

type readiness struct {
	mu       sync.Mutex
	ctx      context.Context
	expected int
	checks   []func() bool
}

func (r *readiness) start(ctx context.Context, instances []*config.Config) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ctx = ctx
	r.checks = nil
	r.expected = 0
	for _, instance := range instances {
		if instance.IsMachineMode() {
			r.expected++
		} else {
			r.expected += len(instance.ExpandNodes())
		}
	}
}

func (r *readiness) register(check func() bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks = append(r.checks, check)
}

func (r *readiness) ready() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx == nil || r.ctx.Err() != nil || len(r.checks) != r.expected || r.expected == 0 {
		return false
	}
	for _, check := range r.checks {
		if !check() {
			return false
		}
	}
	return true
}

func (r *readiness) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if !r.ready() {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"status":"starting"}`))
		return
	}
	w.Write([]byte(`{"status":"ready"}`))
}

// runWithReload restarts all node services when the config file changes.
func runWithReload(initialRoot *config.RootConfig, configPath string) {
	var healthSrv *http.Server
	var ready readiness
	var healthPort int
	startHealth := func(port int) {
		if port <= 0 {
			return
		}
		ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
		if err != nil {
			nlog.Core().Error("failed to start health check listener", "port", port, "error", err)
			os.Exit(1)
		}
		mux := http.NewServeMux()
		mux.Handle("/readyz", &ready)
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"status":"ok"}`))
		})
		healthSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		srv := healthSrv
		healthPort = port
		go func() {
			nlog.Core().Debug(fmt.Sprintf("health check listening on :%d", port))
			if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
				nlog.Core().Warn("health check server stopped", "error", err)
			}
		}()
	}

	initialInstances, err := initialRoot.NormalizeInstances()
	if err != nil {
		nlog.Core().Error("failed to normalize initial config", "error", err)
		os.Exit(1)
	}
	startHealth(initialInstances[0].HealthPort)
	defer func() {
		if healthSrv != nil {
			healthSrv.Close()
		}
	}()

	for root := initialRoot; ; {
		ctx, cancel := context.WithCancel(context.Background())

		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

		reloadCh := make(chan *config.RootConfig, 1)

		watcher, err := config.WatchConfigRoot(ctx, configPath, func(newCfg *config.RootConfig) {
			select {
			case reloadCh <- newCfg:
			default:
			}
		})
		if err != nil {
			nlog.Core().Warn("config watcher unavailable, hot-reload disabled", "error", err)
		}

		go func() {
			select {
			case sig := <-sigCh:
				nlog.Core().Info(fmt.Sprintf("received %v, shutting down...", sig))
				cancel()

				select {
				case sig = <-sigCh:
					nlog.Core().Warn("received second signal, forcing exit", "signal", sig)
					os.Exit(1)
				case <-time.After(15 * time.Second):
					nlog.Core().Error("shutdown timed out after 15s, forcing exit")
					os.Exit(2)
				}
			case <-ctx.Done():
			}
		}()

		instances, err := root.NormalizeInstances()
		if err != nil {
			nlog.Core().Error("failed to normalize config", "error", err)
			os.Exit(1)
		}
		if err := config.ValidateStartupLayout(instances); err != nil {
			nlog.Core().Error("startup layout validation failed", "error", err)
			os.Exit(1)
		}

		if instances[0].HealthPort != healthPort {
			if healthSrv != nil {
				healthSrv.Close()
				healthSrv = nil
			}
			startHealth(instances[0].HealthPort)
		}

		if configPath == "/etc/xboard-node/config.yml" && os.Geteuid() == 0 {
			if err := config.WriteStatus(config.StatusPath, buildinfo.Version, instances); err != nil {
				nlog.Core().Warn("cannot publish local instance status", "error", err)
			}
		}
		ready.start(ctx, instances)
		errCh := make(chan error, 1)
		doneCh := make(chan struct{})
		var wg sync.WaitGroup
		for _, instanceCfg := range instances {
			instanceCfg := instanceCfg
			wg.Add(1)
			go func() {
				defer wg.Done()
				if instanceCfg.IsMachineMode() {
					nlog.Core().Info("starting machine instance", "instance", instanceCfg.InstanceID, "machine_id", instanceCfg.Machine.MachineID, "panel_url", instanceCfg.Panel.URL)
					orch := machine.New(instanceCfg)
					ready.register(orch.Ready)
					if err := orch.Run(ctx); err != nil && ctx.Err() == nil {
						nlog.Core().Error("machine instance exited with error", "instance", instanceCfg.InstanceID, "error", err)
						recordFailure(errCh, cancel, err)
					}
					return
				}
				nodes := instanceCfg.ExpandNodes()
				nlog.Core().Info("starting node instance", "instance", instanceCfg.InstanceID, "nodes", len(nodes), "panel_url", instanceCfg.Panel.URL)
				var instanceWG sync.WaitGroup
				for idx, nodeCfg := range nodes {
					nodeCfg := nodeCfg
					instanceWG.Add(1)
					go func(idx int) {
						defer instanceWG.Done()
						if idx > 0 {
							delay := time.Duration(idx) * 250 * time.Millisecond
							if delay > 2*time.Second {
								delay = 2 * time.Second
							}
							select {
							case <-time.After(delay):
							case <-ctx.Done():
								return
							}
						}
						svc := service.New(nodeCfg)
						ready.register(svc.Ready)
						if err := svc.Run(ctx); err != nil && ctx.Err() == nil {
							nlog.Core().Error("node service exited with error", "instance", nodeCfg.InstanceID, "node_id", nodeCfg.Panel.NodeID, "error", err)
							recordFailure(errCh, cancel, err)
						}
					}(idx)
				}
				instanceWG.Wait()
			}()
		}
		go func() { wg.Wait(); close(doneCh) }()

		var newRoot *config.RootConfig
		select {
		case newRoot = <-reloadCh:
			nlog.Core().Info("config changed, restarting all services...")
			cancel()
			<-doneCh
		case <-doneCh:
		}

		signal.Stop(sigCh)
		if watcher != nil {
			watcher.Stop()
		}

		if newRoot == nil {
			close(errCh)
			if err := <-errCh; err != nil {
				os.Exit(1)
			}
			nlog.Core().Info("stopped")
			return
		}

		newInstances, err := newRoot.NormalizeInstances()
		if err != nil {
			nlog.Core().Error("failed to normalize reloaded config", "error", err)
			os.Exit(1)
		}
		config.InitLogger(newInstances[0].Log)
		applyRuntimeConfig(newInstances[0].Runtime)
		systune.ApplyProfile(newInstances[0].Runtime.SysctlTuneEnabled(), newInstances[0].Runtime.SysctlProfile)
		root = newRoot
		nlog.Core().Info("reload complete, services restarting with new config")
	}
}

var (
	initGOGC           = 100
	initMemLimit int64 = math.MaxInt64
)

// Capture the runtime's environment-derived settings once, before applying
// any file overrides. Reloads must never capture the previous profile.
func captureRuntimeBaseline() {
	initGOGC = debug.SetGCPercent(100)
	debug.SetGCPercent(initGOGC)
	if os.Getenv("GOGC") == "" {
		initGOGC = 100
	}
	initMemLimit = debug.SetMemoryLimit(math.MaxInt64)
	debug.SetMemoryLimit(initMemLimit)
}

// Removing a file override restores the process's startup setting.
func applyRuntimeConfig(rt config.RuntimeConfig) {
	gc := rt.GoGCPercent
	if gc <= 0 {
		gc = initGOGC
	}
	if prev := debug.SetGCPercent(gc); prev != gc {
		nlog.Core().Info("runtime: GOGC set", "gogc", gc, "prev", prev)
	}

	limit, label := initMemLimit, "startup"
	if rt.GoMemLimit != "" {
		var err error
		limit, err = config.ParseMemLimit(rt.GoMemLimit)
		if err != nil {
			nlog.Core().Warn("runtime: invalid gomemlimit, ignoring", "value", rt.GoMemLimit, "error", err)
			return
		}
		label = rt.GoMemLimit
	}
	if prev := debug.SetMemoryLimit(limit); prev != limit {
		nlog.Core().Info("runtime: GOMEMLIMIT set", "limit", label, "bytes", limit, "prev_bytes", prev)
	}
}
