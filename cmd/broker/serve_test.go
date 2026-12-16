package main

import (
	"testing"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/require"
)

func TestServeFlags(t *testing.T) {
	tests := []struct {
		name      string
		arguments []string
		valid     bool
	}{
		{"defaults", nil, true},
		{"three peers", []string{"--peers", "n1=a:1/a:2,n2=b:1/b:2,n3=c:1/c:2"}, true},
		{"peer without client address", []string{"--peers", "n1=a:1"}, false},
		{"batch larger than a segment", []string{"--segment-bytes", "2048", "--max-batch-bytes", "4096"}, false},
		{"batch over the limit", []string{"--max-batch-bytes", "33554432"}, false},
		{"election timeout too short", []string{"--election-timeout", "1ms"}, false},
		{"no connections", []string{"--max-connections", "0"}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			parser, err := kong.New(&cli{}, kong.Vars{"version": "test"})
			require.NoError(t, err)
			_, err = parser.Parse(append([]string{"serve"}, test.arguments...))
			if test.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
