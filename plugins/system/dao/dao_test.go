package dao

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"testing"

	"github.com/itering/scale.go/types"
	"github.com/itering/subscan/plugins/system/model"
	"github.com/itering/substrate-api-rpc/metadata"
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
	require.Equal(t, &model.MetadataModuleError{Module: "MinerRegistry", Name: "DescriptorRequired", Doc: []string{"doc"}}, findModuleError(14, modules, 3, 3))
	require.Equal(t, "NotRegistered", findModuleError(14, modules, 3, 1).Name)
	require.Equal(t, "InvalidSpecName", findModuleError(14, modules, 0, 0).Name)
	for _, missing := range [][2]int{{1, 0}, {3, 0}, {3, 2}, {4, 0}, {9, 0}} {
		require.Nil(t, findModuleError(14, modules, missing[0], missing[1]), "%v", missing)
	}
}

// moduleErrorMetadata encodes two pallets, the second with the errors First and
// Second. The pallet indexes are written only for versions that declare them.
func moduleErrorMetadata(version byte, indexes ...byte) string {
	data := append([]byte("meta"), version, 2<<2)
	str := func(s string) { data = append(append(data, byte(len(s)<<2)), s...) }
	for i, errors := range [][]string{nil, {"First", "Second"}} {
		str(fmt.Sprintf("Pallet%d", i))
		data = append(data, 0, 0, 0, 0, byte(len(errors)<<2)) // no storage, calls, events or constants
		for _, name := range errors {
			str(name)
			data = append(data, 0) // no docs
		}
		if len(indexes) > 0 {
			data = append(data, indexes[i])
		}
	}
	return "0x" + hex.EncodeToString(append(data, 4, 0)) // extrinsic version, no extensions
}

func checkModuleErrors(t *testing.T, spec int, raw string) func(moduleIndex, errorIndex int) string {
	t.Helper()
	t.Cleanup(func() { delete(metadata.RuntimeMetadata, spec) })
	return func(moduleIndex, errorIndex int) string {
		if found := CheckExtrinsicError(spec, raw, moduleIndex, errorIndex); found != nil {
			return found.Module + "." + found.Name
		}
		return ""
	}
}

// V11 declares neither index, so both are positions.
func TestCheckExtrinsicErrorV11(t *testing.T) {
	name := checkModuleErrors(t, 900511, moduleErrorMetadata(11))
	require.Equal(t, "Pallet1.First", name(1, 0))
	require.Equal(t, "Pallet1.Second", name(1, 1))
	for _, missing := range [][2]int{{0, 0}, {1, 2}, {2, 0}} {
		require.Empty(t, name(missing[0], missing[1]), "%v", missing)
	}
}

// V13 declares the pallet's index only, so the error's is still a position.
func TestCheckExtrinsicErrorV13(t *testing.T) {
	name := checkModuleErrors(t, 900513, moduleErrorMetadata(13, 1, 7))
	require.Equal(t, "Pallet1.First", name(7, 0))
	require.Equal(t, "Pallet1.Second", name(7, 1))
	for _, missing := range [][2]int{{1, 0}, {1, 1}, {7, 2}} { // 1 is Pallet1's position and Pallet0's index
		require.Empty(t, name(missing[0], missing[1]), "%v", missing)
	}
}

// Every pallet and error number of aglais's runtime, against names decoded by
// polkadot-js. Numbers that the runtime skips must find nothing.
func TestCheckExtrinsicErrorAglais(t *testing.T) {
	dir := "../../../testdata/quip-module-errors/"
	var manifest struct {
		SpecVersion    int    `json:"specVersion"`
		MetadataSha256 string `json:"metadataSha256"`
	}
	raw, err := os.ReadFile(dir + "manifest.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &manifest))

	raw, err = os.ReadFile(dir + "metadata-121.scale.gz")
	require.NoError(t, err)
	unzip, err := gzip.NewReader(bytes.NewReader(raw))
	require.NoError(t, err)
	raw, err = io.ReadAll(unzip)
	require.NoError(t, err)
	require.Equal(t, manifest.MetadataSha256, fmt.Sprintf("%x", sha256.Sum256(raw)))
	name := checkModuleErrors(t, manifest.SpecVersion, "0x"+hex.EncodeToString(raw))

	raw, err = os.ReadFile(dir + "errors-121.json")
	require.NoError(t, err)
	var rows [][4]interface{}
	require.NoError(t, json.Unmarshal(raw, &rows))
	require.Len(t, rows, 349)
	want := map[[2]int]string{}
	for _, row := range rows {
		want[[2]int{int(row[0].(float64)), int(row[1].(float64))}] = fmt.Sprintf("%s.%s", row[2], row[3])
	}
	for moduleIndex := 0; moduleIndex < 256; moduleIndex++ {
		for errorIndex := 0; errorIndex < 256; errorIndex++ {
			if got := name(moduleIndex, errorIndex); got != want[[2]int{moduleIndex, errorIndex}] {
				t.Errorf("pallet %d error %d: got %q, want %q", moduleIndex, errorIndex, got, want[[2]int{moduleIndex, errorIndex}])
			}
		}
	}
}
