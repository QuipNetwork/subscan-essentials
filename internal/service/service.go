package service

import (
	"fmt"
	"github.com/itering/scale.go/source"
	"github.com/itering/scale.go/types"
	"os"
	"strings"
	"sync/atomic"

	"github.com/itering/subscan/internal/dao"
	"github.com/itering/subscan/util"
	"github.com/itering/substrate-api-rpc"
	"github.com/itering/substrate-api-rpc/metadata"
	"github.com/itering/substrate-api-rpc/websocket"
)

// Service
type Service struct {
	dao       dao.IDao
	dbStorage *dao.DbStorage
	genesis   atomic.Pointer[string] // see indexedGenesis
}

// metadataAttempts is how often a start on an empty database asks for the chain
// metadata, each time from the next node if there is one.
const metadataAttempts = 5

// New  a service and return.
func New() (s *Service) {
	if err := websocket.SetEndpoint(util.WSEndPoint); err != nil {
		panic(fmt.Errorf("CHAIN_WS_ENDPOINT: %w", err))
	}
	d, dbStorage, pool := dao.New()
	s = &Service{dao: d, dbStorage: dbStorage}
	websocket.SetEndpointCheck(func(c websocket.WsConn) error { return s.checkGenesis(c) })
	s.initSubRuntimeLatest()
	s.unknownToken()
	pluginRegister(dbStorage, pool)
	return s
}

func (s *Service) GetDao() dao.IDao {
	return s.dao
}

func (s *Service) GetDbStorage() *dao.DbStorage {
	return s.dbStorage
}

// Close close the resource.
func (s *Service) Close() {
	s.dao.Close()
}

func (s *Service) initSubRuntimeLatest() {
	// reg network custom type
	defer func() {
		if data, err := readTypeRegistry(); err == nil {
			substrate.RegCustomTypes(data)
		}
		types.RegCustomTypes(map[string]source.TypeStruct{
			"WeightV2":              {Type: "struct", TypeMapping: [][]string{{"ref_time", "Compact<u64>"}, {"proofSize", "Compact<u64>"}}},
			"RuntimeDispatchInfo":   {Type: "struct", TypeMapping: [][]string{{"weight", "WeightV2"}, {"class", "DispatchClass"}, {"partialFee", "Balance"}}},
			"RuntimeDispatchInfoV1": {Type: "struct", TypeMapping: [][]string{{"weight", "Weight"}, {"class", "DispatchClass"}, {"partialFee", "Balance"}}},
		})
	}()

	// find db
	if recent := s.dao.RuntimeVersionRecent(); recent != nil && strings.HasPrefix(recent.RawData, "0x") {
		metadata.Latest(&metadata.RuntimeRaw{Spec: recent.SpecVersion, Raw: recent.RawData})
		return
	}
	// find metadata for blockChain. One node without an answer is not enough to
	// give up: after a restart, the same one would be asked first again.
	for range metadataAttempts {
		endpoint := websocket.Endpoint()
		if raw := s.regCodecMetadata(); strings.HasPrefix(raw, "0x") {
			metadata.Latest(&metadata.RuntimeRaw{Spec: 1, Raw: raw})
			return
		}
		websocket.EndpointFailed(endpoint, websocket.Reason("no chain metadata"))
	}
	panic("Can not find chain metadata, please check network")
}

// read custom registry from local or remote
func readTypeRegistry() ([]byte, error) {
	return os.ReadFile(fmt.Sprintf(util.ConfDir+"/source/%s.json", util.NetworkNode))
}
