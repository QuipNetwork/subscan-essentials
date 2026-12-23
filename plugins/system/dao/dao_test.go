package dao

import (
	"testing"

	"github.com/itering/scale.go/types"
	"github.com/itering/subscan/plugins/system/model"
	"github.com/stretchr/testify/require"
)

// Pallet indexes 1-2 and error indexes 0 and 2 are unused, as in aglais, where
// pallets 6-7 are skipped and Revive's errors start at 1.
func TestFindModuleErrorUsesDeclaredIndexes(t *testing.T) {
	modules := []types.MetadataModules{
		{Name: "System", Index: 0, Errors: []types.MetadataModuleError{{Name: "InvalidSpecName", Index: 0}}},
		{Name: "MinerRegistry", Index: 3, Errors: []types.MetadataModuleError{
			{Name: "NotRegistered", Index: 1},
			{Name: "DescriptorRequired", Index: 3, Doc: []string{"doc"}},
		}},
		{Name: "NoErrors", Index: 4},
		{Name: "Other", Index: 5, Errors: []types.MetadataModuleError{{Name: "Wrong", Index: 3}}},
	}
	require.Equal(t, &model.MetadataModuleError{Module: "MinerRegistry", Name: "DescriptorRequired", Doc: []string{"doc"}}, findModuleError(modules, 3, 3))
	require.Equal(t, "NotRegistered", findModuleError(modules, 3, 1).Name)
	require.Equal(t, "InvalidSpecName", findModuleError(modules, 0, 0).Name)
	for _, missing := range [][2]int{{1, 0}, {3, 0}, {3, 2}, {4, 0}, {9, 0}} {
		require.Nil(t, findModuleError(modules, missing[0], missing[1]), "%v", missing)
	}
}
