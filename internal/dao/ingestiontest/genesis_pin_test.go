package ingestiontest

import (
	"context"
	"testing"

	"github.com/itering/subscan/internal/dao"
	"github.com/stretchr/testify/require"
)

// The first hash stays, whoever asks next.
func TestPinGenesis(t *testing.T) {
	d, _, _, conn := storageFixture(t)
	t.Cleanup(func() { _, _ = conn.Do("DEL", dao.RedisGenesisKey) })
	for _, hash := range []string{"0xaa", "0xbb", "0xaa"} {
		pinned, err := d.PinGenesis(context.Background(), hash)
		require.NoError(t, err)
		require.Equal(t, "0xaa", pinned)
	}
}
