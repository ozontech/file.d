package main

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/alecthomas/kingpin"
	"github.com/ozontech/file.d/buildinfo"
	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/fd"
	"github.com/ozontech/file.d/logger"
	"github.com/ozontech/file.d/pipeline"
	_ "github.com/ozontech/file.d/plugin/action/add_file_name"
	_ "github.com/ozontech/file.d/plugin/action/add_host"
	_ "github.com/ozontech/file.d/plugin/action/cardinality"
	_ "github.com/ozontech/file.d/plugin/action/convert_date"
	_ "github.com/ozontech/file.d/plugin/action/convert_log_level"
	_ "github.com/ozontech/file.d/plugin/action/convert_utf8_bytes"
	_ "github.com/ozontech/file.d/plugin/action/debug"
	_ "github.com/ozontech/file.d/plugin/action/decode"
	_ "github.com/ozontech/file.d/plugin/action/discard"
	_ "github.com/ozontech/file.d/plugin/action/event_to_metrics"
	_ "github.com/ozontech/file.d/plugin/action/flatten"
	_ "github.com/ozontech/file.d/plugin/action/hash"
	_ "github.com/ozontech/file.d/plugin/action/http_request"
	_ "github.com/ozontech/file.d/plugin/action/join"
	_ "github.com/ozontech/file.d/plugin/action/join_template"
	_ "github.com/ozontech/file.d/plugin/action/json_decode"
	_ "github.com/ozontech/file.d/plugin/action/json_encode"
	_ "github.com/ozontech/file.d/plugin/action/json_extract"
	_ "github.com/ozontech/file.d/plugin/action/keep_fields"
	_ "github.com/ozontech/file.d/plugin/action/mask"
	_ "github.com/ozontech/file.d/plugin/action/modify"
	_ "github.com/ozontech/file.d/plugin/action/move"
	_ "github.com/ozontech/file.d/plugin/action/parse_es"
	_ "github.com/ozontech/file.d/plugin/action/parse_re2"
	_ "github.com/ozontech/file.d/plugin/action/remove_fields"
	_ "github.com/ozontech/file.d/plugin/action/rename"
	_ "github.com/ozontech/file.d/plugin/action/set_time"
	_ "github.com/ozontech/file.d/plugin/action/split"
	_ "github.com/ozontech/file.d/plugin/action/throttle"
	_ "github.com/ozontech/file.d/plugin/action/transform"
	_ "github.com/ozontech/file.d/plugin/input/dmesg"
	_ "github.com/ozontech/file.d/plugin/input/fake"
	_ "github.com/ozontech/file.d/plugin/input/file"
	_ "github.com/ozontech/file.d/plugin/input/http"
	_ "github.com/ozontech/file.d/plugin/input/journalctl"
	_ "github.com/ozontech/file.d/plugin/input/k8s"
	_ "github.com/ozontech/file.d/plugin/input/kafka"
	_ "github.com/ozontech/file.d/plugin/input/socket"
	_ "github.com/ozontech/file.d/plugin/output/clickhouse"
	_ "github.com/ozontech/file.d/plugin/output/devnull"
	_ "github.com/ozontech/file.d/plugin/output/elasticsearch"
	_ "github.com/ozontech/file.d/plugin/output/file"
	_ "github.com/ozontech/file.d/plugin/output/gelf"
	_ "github.com/ozontech/file.d/plugin/output/http"
	_ "github.com/ozontech/file.d/plugin/output/kafka"
	_ "github.com/ozontech/file.d/plugin/output/loki"
	_ "github.com/ozontech/file.d/plugin/output/postgres"
	_ "github.com/ozontech/file.d/plugin/output/prometheus"
	_ "github.com/ozontech/file.d/plugin/output/s3"
	_ "github.com/ozontech/file.d/plugin/output/socket"
	_ "github.com/ozontech/file.d/plugin/output/splunk"
	_ "github.com/ozontech/file.d/plugin/output/stdout"
	insaneJSON "github.com/ozontech/insane-json"
	"go.uber.org/automaxprocs/maxprocs"
)

var (
	config        = kingpin.Flag("config", `Config file name (to add a config file you can repeat the argument)`).Required().ExistingFiles()
	http          = kingpin.Flag("http", `HTTP listen addr eg. ":9000", "off" to disable`).Default(":9000").String()
	memLimitRatio = kingpin.Flag(
		"mem-limit-ratio",
		`Value to set GOMEMLIMIT (https://pkg.go.dev/runtime) with the value from the cgroup's memory limit and given ratio. `+
			`If there is a need to reduce the load GC, it is recommended to set 0.9. Default is disabled`,
	).Default("0").Float64()
	disableFieldsCaching = kingpin.Flag("disable-fields-caching", "Disable field caching when accessing fields. "+
		"Disabling can reduce memory consumption and CPU, but can increase CPU consumption if you frequently access fields (for example, you have many actions)").
		Default("false").
		Bool()
)

func main() {
	kingpin.Version(buildinfo.Version)
	kingpin.Parse()

	logger.Infof("Hi! I'm file.d version=%s", buildinfo.Version)

	if err := setRuntimeSettings(); err != nil {
		logger.Error(err)
		os.Exit(1)
	}
	insaneJSON.DisableBeautifulErrors = true
	insaneJSON.StartNodePoolSize = pipeline.DefaultJSONNodePoolSize
	if *disableFieldsCaching {
		// Disable iterating over map when .Dig().
		// Check the MapUseThreshold usage for details.
		insaneJSON.MapUseThreshold = math.MaxInt
	}

	_, _ = maxprocs.Set(maxprocs.Logger(logger.Debugf))

	if err := run(); err != nil {
		logger.Error(err)
		os.Exit(1)
	}
	logger.Infof("see you soon...")
}

func run() error {
	signalCh := make(chan os.Signal, 1)
	signal.Notify(signalCh, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM)
	defer func() {
		signal.Stop(signalCh)
	}()

	gracefulShutdownDuration := time.Second * 3
	var fileD *fd.FileD
	interrupted := false
	reloadRequired := false

	for {
		if fileD == nil {
			// acquiring file.d instance
			startResultCh := start()
			for {
				select {
				case sig := <-signalCh:
					logger.Infof("%s received", sig)
					switch sig {
					case syscall.SIGHUP:
						reloadRequired = true
					case syscall.SIGINT, syscall.SIGTERM:
						if interrupted {
							return fmt.Errorf("force exit")
						}
						interrupted = true
					default:
						logger.Infof("%s ignored", sig)
						continue
					}
				case startResult := <-startResultCh:
					if startResult.err != nil {
						return startResult.err
					}
					fileD = startResult.fileD
				}

				// fileD instance acquired, so we can exit loop
				if fileD != nil {
					break
				}
			}
		}

		if interrupted {
			return stop(fileD, gracefulShutdownDuration)
		}

		if reloadRequired {
			reloadRequired = false
			if err := stop(fileD, gracefulShutdownDuration); err != nil {
				return err
			}
			fileD = nil
			logger.Info("reloading")
			continue
		}

		select {
		case sig := <-signalCh:
			logger.Infof("%s received", sig)

			switch sig {
			case syscall.SIGHUP:
				if err := stop(fileD, gracefulShutdownDuration); err != nil {
					return err
				}
				fileD = nil
				logger.Info("reloading")
			case syscall.SIGINT, syscall.SIGTERM:
				return stop(fileD, gracefulShutdownDuration)
			default:
				logger.Infof("%s ignored", sig)
			}
		case err := <-fileD.CriticalErrors():
			logger.Errorf("critical error received, graceful shutdown: %s", err)
			if stopErr := stop(fileD, gracefulShutdownDuration); stopErr != nil {
				return fmt.Errorf("critical error: %v; shutdown error: %w", err, stopErr)
			}
			return fmt.Errorf("critical error: %w", err)
		}
	}
}

type startResult struct {
	fileD *fd.FileD
	err   error
}

func start() <-chan startResult {
	resultCh := make(chan startResult)
	go func() {
		appCfg, err := cfg.NewConfigFromFiles(*config)
		if err != nil {
			resultCh <- startResult{err: err}
			return
		}

		fileD := fd.New(appCfg, *http)
		if err := fileD.Start(); err != nil {
			resultCh <- startResult{err: err}
			return
		}

		resultCh <- startResult{fileD: fileD}
	}()
	return resultCh
}

func stop(fileD *fd.FileD, timeout time.Duration) error { //nolint:unparam
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return fileD.Stop(ctx)
}

func setRuntimeSettings() error {
	if err := setGOMEMLIMIT(); err != nil {
		return err
	}
	setGOGC()
	return nil
}

func setGOMEMLIMIT() error {
	if *memLimitRatio == 0 {
		return nil
	}

	memLimit, err := memlimit.SetGoMemLimit(*memLimitRatio)
	if err != nil {
		return fmt.Errorf("can't set GOMEMLIMIT: %w", err)
	}
	logger.Warnf("GOMEMLIMIT=%v", memLimit)
	return nil
}

// setGOGC initializes GOGC with the value from the environment variable.
//
// If GOGC env is not set, it will default 30 to reduce memory usage.
func setGOGC() {
	const defaultGOGC = 30
	v := os.Getenv("GOGC")
	if v == "" {
		debug.SetGCPercent(defaultGOGC)
		return
	}

	n, err := strconv.Atoi(v)
	if err != nil {
		logger.Errorf("invalid GOGC value: %s", v)
		n = defaultGOGC
	}
	debug.SetGCPercent(n)
}
