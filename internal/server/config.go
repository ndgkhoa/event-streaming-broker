package server

import (
	"log/slog"
	"time"
)

type Config struct {
	MaxBatchBytes        int
	MaxFetchBytes        int
	MaxFetchWait         time.Duration
	MaxConnections       int
	MaxRequestsPerConn   int
	MaxRequestMemory     int64
	MaxResponseMemory    int64
	IdleTimeout          time.Duration
	ReadTimeout          time.Duration
	WriteTimeout         time.Duration
	TLSHandshakeTimeout  time.Duration
	Logger               *slog.Logger
	Observe              func(api, outcome string, elapsed time.Duration)
	ObserveConnection    func(delta int)
	ObserveProducedBytes func(bytes int)
	ObserveFetchedBytes  func(bytes int)
}

const requestOverhead = 64 << 10

func DefaultConfig() Config {
	return Config{
		MaxBatchBytes:        1 << 20,
		MaxFetchBytes:        4 << 20,
		MaxFetchWait:         30 * time.Second,
		MaxConnections:       1024,
		MaxRequestsPerConn:   256,
		MaxRequestMemory:     256 << 20,
		MaxResponseMemory:    256 << 20,
		IdleTimeout:          5 * time.Minute,
		ReadTimeout:          30 * time.Second,
		WriteTimeout:         30 * time.Second,
		TLSHandshakeTimeout:  10 * time.Second,
		Logger:               slog.New(slog.DiscardHandler),
		Observe:              func(string, string, time.Duration) {},
		ObserveConnection:    func(int) {},
		ObserveProducedBytes: func(int) {},
		ObserveFetchedBytes:  func(int) {},
	}
}

func (c Config) maxFrameBytes() int { return c.MaxBatchBytes + requestOverhead }
