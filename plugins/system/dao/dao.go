package dao

import (
	"fmt"
	"github.com/itering/scale.go/types"
	"github.com/itering/subscan-plugin/storage"
	"github.com/itering/subscan/plugins/system/model"
	"github.com/itering/substrate-api-rpc/metadata"
	"strings"
)

func CreateExtrinsicError(db storage.DB, extrinsicIndex string, moduleError *model.MetadataModuleError) error {
	if moduleError == nil {
		return fmt.Errorf("dispatch error metadata unavailable for %s", extrinsicIndex)
	}
	err := db.Create(&model.ExtrinsicError{
		ExtrinsicIndex: extrinsicIndex,
		Module:         moduleError.Module,
		Name:           moduleError.Name,
		Doc:            strings.Join(moduleError.Doc, ","),
	})
	return err
}

func ExtrinsicError(db storage.DB, hash string) *model.ExtrinsicError {
	var e model.ExtrinsicError
	db.FindBy(&e, map[string]interface{}{"extrinsic_hash": hash}, nil)
	return &e
}

func CheckExtrinsicError(spec int, raw string, moduleIndex, errorIndex int) *model.MetadataModuleError {

	modules := metadata.Process(&metadata.RuntimeRaw{Raw: raw, Spec: spec})
	return findModuleError(modules.MetadataVersion, modules.Metadata.Modules, moduleIndex, errorIndex)
}

// A DispatchError carries the declared pallet and error indexes. Runtimes skip
// numbers in both, so neither is a position in the metadata's lists. Metadata
// declares the pallet's index since V12 and the error's since V14; before that,
// the position is the index.
func findModuleError(version int, modules []types.MetadataModules, moduleIndex, errorIndex int) *model.MetadataModuleError {
	for position, module := range modules {
		if version >= 12 {
			position = module.Index
		}
		if position != moduleIndex {
			continue
		}
		for position, err := range module.Errors {
			if version >= 14 {
				position = err.Index
			}
			if position == errorIndex {
				return &model.MetadataModuleError{Module: module.Name, Name: err.Name, Doc: err.Doc}
			}
		}
		return nil
	}
	return nil
}
