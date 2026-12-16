package client

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestRequestOnReplacedConnectionIsRetried(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	conn, err := dial(t.Context(), listener.Addr().String(), Config{DialTimeout: time.Second, RequestTimeout: time.Second})
	require.NoError(t, err)

	conn.retire()
	err = conn.roundTrip(t.Context(), &wire.ListTopicsRequest{}, &wire.ListTopicsResponse{})

	require.ErrorIs(t, err, errConnectionGone)
	require.True(t, retriable(err), "the request must be retried")
}
