package cluster

import (
	"context"
	"io"
	"log/slog"

	"github.com/hashicorp/go-hclog"
)

type slogSink struct {
	logger *slog.Logger
}

func newRaftLogger(logger *slog.Logger) hclog.Logger {
	raftLogger := hclog.NewInterceptLogger(&hclog.LoggerOptions{Output: io.Discard, Level: hclog.Off})
	raftLogger.RegisterSink(slogSink{logger: logger.With("component", "raft")})
	return raftLogger
}

func (s slogSink) Accept(_ string, level hclog.Level, message string, args ...any) {
	var slogLevel slog.Level
	switch level {
	case hclog.Error:
		slogLevel = slog.LevelError
	case hclog.Warn:
		slogLevel = slog.LevelWarn
	case hclog.Info:
		slogLevel = slog.LevelInfo
	default:
		slogLevel = slog.LevelDebug
	}
	for i, arg := range args {
		if format, ok := arg.(hclog.Format); ok && len(format) > 0 {
			args[i] = format[0]
		}
	}
	s.logger.Log(context.Background(), slogLevel, message, args...)
}
