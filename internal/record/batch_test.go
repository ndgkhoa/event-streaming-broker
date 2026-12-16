package record

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBatchRoundTrip(t *testing.T) {
	records := []Record{
		{Key: []byte("k"), Value: []byte("v"), Timestamp: 100, Headers: []Header{{Key: "trace", Value: []byte("1")}}},
		{Value: []byte{}, Timestamp: 90},
		{Timestamp: 110},
	}
	data, err := Encode(5, 6, records)
	require.NoError(t, err)
	batch, err := Decode(data)
	require.NoError(t, err)

	require.Equal(t, Info{ProducerID: 5, Sequence: 6, Timestamp: 110, Count: 3}, batch.Info)
	require.Equal(t, records, batch.Records)
}

func TestDecodeRejectsEveryTruncation(t *testing.T) {
	data, err := Encode(1, 1, []Record{{Key: []byte("key"), Value: []byte("value")}})
	require.NoError(t, err)
	for size := range data {
		_, err = Decode(data[:size])
		require.ErrorIs(t, err, ErrInvalidBatch, "accepted %d of %d bytes", size, len(data))
	}
}

func FuzzDecode(f *testing.F) {
	seed, err := Encode(1, 2, []Record{{Key: []byte("k"), Headers: []Header{{Key: "h"}}}})
	require.NoError(f, err)
	f.Add(seed)
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = Decode(data)
	})
}
