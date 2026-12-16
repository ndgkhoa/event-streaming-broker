package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/alecthomas/kong"
)

var version = "dev"

type cli struct {
	Serve       serveCommand       `cmd:"" help:"Run a broker node."`
	Topic       topicCommand       `cmd:"" help:"Manage topics."`
	Produce     produceCommand     `cmd:"" help:"Send each line of standard input as a message."`
	Consume     consumeCommand     `cmd:"" help:"Print messages as a member of a consumer group."`
	Bench       benchCommand       `cmd:"" help:"Measure produce throughput and latency."`
	Healthcheck healthcheckCommand `cmd:"" help:"Exit with an error unless the local node is ready."`
	Version     kong.VersionFlag   `help:"Print the version."`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	parsed := kong.Parse(&cli{},
		kong.Name("broker"), kong.Description("A replicated message broker."), kong.UsageOnError(),
		kong.Vars{"version": version}, kong.BindTo(ctx, (*context.Context)(nil)),
	)
	parsed.FatalIfErrorf(parsed.Run())
}
