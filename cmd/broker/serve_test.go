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
		wantErr   string
	}{
		{name: "defaults"},
		{name: "three peers", arguments: []string{"--peers", "n1=a:1/a:2,n2=b:1/b:2,n3=c:1/c:2"}},
		{
			name: "peer without client address", arguments: []string{"--peers", "n1=a:1"},
			wantErr: "is not in the form",
		},
		{
			name: "batch larger than a segment", arguments: []string{"--segment-bytes", "2048", "--max-batch-bytes", "4096"},
			wantErr: "--segment-bytes must not be smaller",
		},
		{
			name: "batch over the limit", arguments: []string{"--max-batch-bytes", "33554432"},
			wantErr: "--max-batch-bytes must be between",
		},
		{
			name: "election timeout too short", arguments: []string{"--election-timeout", "1ms"},
			wantErr: "--election-timeout must be at least",
		},
		{
			name: "no connections", arguments: []string{"--max-connections", "0"},
			wantErr: "--max-connections must be positive",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			parser, err := kong.New(&cli{}, options(t.Context(), streams{})...)
			require.NoError(t, err)

			_, err = parser.Parse(append([]string{"serve"}, test.arguments...))

			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}
