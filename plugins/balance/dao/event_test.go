package dao

import (
	"testing"

	"github.com/itering/subscan/model"
	"github.com/stretchr/testify/require"
)

func TestTransferExtrinsicIndex(t *testing.T) {
	caused := model.ChainEvent{BlockNum: 42, ExtrinsicIdx: 0, ExtrinsicIndex: "42-0"}
	require.Equal(t, "42-0", extrinsicIndex(caused.AsPlugin()))
	late := model.ChainEvent{BlockNum: 42, ExtrinsicIdx: 3}
	require.Empty(t, extrinsicIndex(late.AsPlugin()))
}
