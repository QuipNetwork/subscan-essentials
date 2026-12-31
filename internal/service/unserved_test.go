package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/itering/subscan/model"
	"github.com/itering/substrate-api-rpc/metadata"
	pool "github.com/itering/substrate-api-rpc/websocket"
	"github.com/stretchr/testify/require"
)

// unservedDao has no blocks but the genesis, and no metadata for new runtimes.
type unservedDao struct{ *MockDao }

func (unservedDao) GetBlockByNum(_ context.Context, num uint) *model.ChainBlock {
	if num == 0 {
		return &model.ChainBlock{Hash: genesisA}
	}
	return &model.ChainBlock{BlockNum: num}
}

func (d unservedDao) RuntimeVersionRaw(spec int) *metadata.RuntimeRaw {
	if spec != 4 {
		return nil
	}
	return d.MockDao.RuntimeVersionRaw(spec)
}

// blockNode serves block 7, with the given answers in place of its own, and
// counts the requests for blocks.
func blockNode(t *testing.T, other map[string]string) (string, *atomic.Int32) {
	answers := map[string]string{
		"chain_getBlockHash":      `"result":"` + "0x" + strings.Repeat("07", 32) + `"`,
		"chain_getBlock":          `"result":{"block":{"extrinsics":[],"header":{"number":"0x7","parentHash":"0x` + strings.Repeat("06", 32) + `","digest":{"logs":[]}}}}`,
		"state_getStorage":        `"result":"0x00"`,
		"state_getStorageAt":      `"result":"0x00"`,
		"state_getRuntimeVersion": `"result":{"specVersion":4,"implName":"test"}`,
		"chain_getRuntimeVersion": `"result":{"specVersion":4,"implName":"test"}`,
		"state_getMetadata":       `"result":"0x00"`,
	}
	for method, answer := range other {
		require.Contains(t, answers, method)
		answers[method] = answer
	}
	asked := &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			var request struct {
				Id     int
				Method string
				Params []interface{}
			}
			_, message, err := c.ReadMessage()
			if err != nil || json.Unmarshal(message, &request) != nil {
				return
			}
			answer := answers[request.Method]
			if request.Method == "chain_getBlockHash" {
				if request.Params[0] == float64(0) {
					answer = `"result":"` + genesisA + `"`
				} else {
					asked.Add(1)
				}
			}
			if answer, set := other[request.Method]; set && answer == "" {
				return // hangs up
			}
			if answer == "" {
				answer = `"error":{"code":-32601,"message":"no ` + request.Method + `"}`
			}
			_ = c.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0",`+answer+`}`))
		}
	}))
	t.Cleanup(srv.CloseClientConnections)
	return "ws" + strings.TrimPrefix(srv.URL, "http"), asked
}

func fillFrom(t *testing.T, nodes ...string) *Service {
	s := &Service{dao: unservedDao{&MockDao{}}}
	usePool(t, s, nodes...)
	lastUnserved.time = time.Time{}
	return s
}

const (
	pruned     = `"error":{"code":4003,"message":"Client error: Api called for an unknown Block: State already discarded"}`
	null       = `"result":null`
	newRuntime = `"result":{"specVersion":999,"implName":"test"}`
)

// Every way a connected node can fail to serve a block. The next attempt must
// reach the node that has it.
func TestFillBlockLeavesNodeWithoutTheData(t *testing.T) {
	for name, answers := range map[string]map[string]string{
		"block hash: error":        {"chain_getBlockHash": pruned},
		"block hash: null":         {"chain_getBlockHash": null},
		"block hash: not a string": {"chain_getBlockHash": `"result":7`},
		"block: error":             {"chain_getBlock": pruned},
		"block: null":              {"chain_getBlock": null},
		"block: not an object":     {"chain_getBlock": `"result":"0x"`},
		"events: pruned":           {"state_getStorage": pruned, "state_getStorageAt": pruned},
		"events: null":             {"state_getStorage": null, "state_getStorageAt": null},
		"events: not a string":     {"state_getStorage": `"result":[]`, "state_getStorageAt": `"result":[]`},
		"runtime: pruned":          {"state_getRuntimeVersion": pruned, "chain_getRuntimeVersion": pruned},
		"runtime: null":            {"state_getRuntimeVersion": null, "chain_getRuntimeVersion": null},
		"metadata: pruned":         {"state_getRuntimeVersion": newRuntime, "chain_getRuntimeVersion": newRuntime, "state_getMetadata": pruned},
		"metadata: null":           {"state_getRuntimeVersion": newRuntime, "chain_getRuntimeVersion": newRuntime, "state_getMetadata": null},
	} {
		t.Run(name, func(t *testing.T) {
			bad, _ := blockNode(t, answers)
			good, asked := blockNode(t, nil)
			s := fillFrom(t, bad, good)
			require.Error(t, s.FillBlockData(context.Background(), 7, false))
			require.NoError(t, s.FillBlockData(context.Background(), 7, false))
			require.EqualValues(t, 1, asked.Load())
		})
	}
}

// Data that arrived but doesn't fit is no reason to leave the node: another one
// would send the same.
func TestFillBlockStaysWithNodeThatServedTheData(t *testing.T) {
	block := func(number, parent string) string {
		return `"result":{"block":{"extrinsics":[],"header":{"number":"` + number + `","parentHash":"` + parent + `","digest":{"logs":[]}}}}`
	}
	parent := "0x" + strings.Repeat("06", 32)
	for name, answers := range map[string]map[string]string{
		"header of another block": {"chain_getBlock": block("0x8", parent)},
		"unreadable block number": {"chain_getBlock": block("seven", parent)},
		"invalid parent hash":     {"chain_getBlock": block("0x7", "0x06")},
		"undecodable events":      {"state_getStorage": `"result":"0x04ff"`, "state_getStorageAt": `"result":"0x04ff"`},
		"runtime without a spec":  {"state_getRuntimeVersion": `"result":{"implName":"test"}`, "chain_getRuntimeVersion": `"result":{"implName":"test"}`},
		"undecodable metadata":    {"state_getRuntimeVersion": newRuntime, "chain_getRuntimeVersion": newRuntime, "state_getMetadata": `"result":"0x00"`},
	} {
		t.Run(name, func(t *testing.T) {
			node, _ := blockNode(t, answers)
			next, asked := blockNode(t, nil)
			s := fillFrom(t, node, next)
			for range 3 {
				require.Error(t, s.FillBlockData(context.Background(), 7, false))
			}
			require.Equal(t, node, pool.Endpoint())
			require.Zero(t, asked.Load())
		})
	}
}

// A block that no node can serve must not make every worker reconnect on each
// attempt, but it must not hold on to one node for good either.
func TestUnservedBlockMovesOnOncePerPause(t *testing.T) {
	a, _ := blockNode(t, map[string]string{"chain_getBlock": null})
	b, _ := blockNode(t, map[string]string{"chain_getBlock": null})
	c, _ := blockNode(t, nil)
	s := fillFrom(t, a, b, c)
	for range 4 {
		require.Error(t, s.FillBlockData(context.Background(), 7, false))
	}
	require.Equal(t, b, pool.Endpoint())

	lastUnserved.time = time.Now().Add(-unservedPause - time.Second)
	require.Error(t, s.FillBlockData(context.Background(), 7, false))
	require.NoError(t, s.FillBlockData(context.Background(), 7, false))
	require.Equal(t, c, pool.Endpoint())
}

type emptyDao struct{ unservedDao }

func (emptyDao) RuntimeVersionRecent() *model.RuntimeVersion { return nil }

// On an empty database the start needs the metadata from a node. It used to ask
// one node once and stop, and a restart began at the same node.
func TestStartFindsNodeWithMetadata(t *testing.T) {
	good, _ := blockNode(t, map[string]string{"state_getMetadata": `"result":"` + defaultMetadata + `"`})
	for name, bad := range map[string]string{"error": pruned, "null": null, "hangs up": ""} {
		t.Run(name, func(t *testing.T) {
			first, _ := blockNode(t, map[string]string{"state_getMetadata": bad})
			s := fillFrom(t, first, good)
			s.dao = emptyDao{unservedDao{&MockDao{}}}
			require.NotPanics(t, s.initSubRuntimeLatest)
			require.Equal(t, good, pool.Endpoint())
		})
	}
	t.Run("no node has it", func(t *testing.T) {
		first, _ := blockNode(t, map[string]string{"state_getMetadata": null})
		s := fillFrom(t, first)
		s.dao = emptyDao{unservedDao{&MockDao{}}}
		require.Panics(t, s.initSubRuntimeLatest)
	})
}
