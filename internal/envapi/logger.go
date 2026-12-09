// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"fmt"
	"os"
	"strings"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/spf13/viper"
)

const (
	// loggerName is the envelope's name in bee's logger registry.
	loggerName = "envelope"

	// optionVerbosity is bee's --verbosity option, read from the shared config
	// so one flag sets the level for both bee and the envelope.
	optionVerbosity  = "verbosity"
	defaultVerbosity = "info"
)

// newLogger returns the envelope's logger. It uses bee's log package, so its
// output has the same format as bee's, and it is registered in bee's logger
// registry, so bee's /loggers API lists it and can change its verbosity at
// runtime.
func newLogger(cfg *viper.Viper) (log.Logger, error) {
	verbosity := defaultVerbosity
	if cfg != nil {
		if v := cfg.GetString(optionVerbosity); v != "" {
			verbosity = strings.ToLower(v)
		}
	}

	level, silent, err := parseVerbosity(verbosity)
	if err != nil {
		return nil, err
	}
	if silent {
		return log.Noop, nil
	}
	// Register returns the existing instance if the envelope's logger was
	// already created in this process.
	return log.NewLogger(loggerName, log.WithSink(os.Stdout), log.WithVerbosity(level)).Register(), nil
}

// parseVerbosity maps bee's --verbosity values to a log level. silent reports
// that nothing should be logged.
func parseVerbosity(v string) (level log.Level, silent bool, err error) {
	switch v {
	case "0", "silent":
		return log.VerbosityNone, true, nil
	case "1", "error":
		return log.VerbosityError, false, nil
	case "2", "warn":
		return log.VerbosityWarning, false, nil
	case "3", "info":
		return log.VerbosityInfo, false, nil
	case "4", "debug":
		return log.VerbosityDebug, false, nil
	case "5", "trace":
		return log.VerbosityDebug + 1, false, nil
	default:
		return log.VerbosityNone, false, fmt.Errorf("unknown verbosity level %q", v)
	}
}
