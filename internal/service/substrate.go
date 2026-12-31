package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/itering/subscan/share/metrics"
	"github.com/itering/subscan/share/state"
	"github.com/itering/subscan/util/mq"
	"github.com/itering/substrate-api-rpc/model"
	"sync"
	"sync/atomic"
	"time"

	"log"

	"github.com/itering/subscan/util"
	"github.com/itering/substrate-api-rpc/pkg/recws"
	"github.com/itering/substrate-api-rpc/rpc"
	"github.com/itering/substrate-api-rpc/websocket"
)

const (
	FinalizedWaitingBlockCount = 2
	BlockTime                  = 6
	ChainFinalizedHead         = "chain_finalizedHead"
	StateRuntimeVersion        = "state_runtimeVersion"
)

var (
	onceFinHead sync.Once
)

type SubscribeService struct {
	*Service
	newFinHead        chan bool
	lastBlock         int64
	finalizedBlockNum atomic.Int64
}

func (s *Service) initSubscribeService() *SubscribeService {
	return &SubscribeService{
		Service:    s,
		newFinHead: make(chan bool, 1),
	}
}

func (s *SubscribeService) parser(message []byte) (err error) {
	var j model.JsonRpcResult
	if err = json.Unmarshal(message, &j); err != nil {
		return err
	}
	switch j.Method {
	case ChainFinalizedHead:
		r := j.ToNewHead()
		num := util.U256(r.Number).Int64()
		if num < s.finalizedBlockNum.Load() {
			return // another node, still catching up
		}
		_ = s.updateChainMetadata(map[string]interface{}{"finalized_blockNum": util.HexToNumStr(r.Number)})
		s.finalizedBlockNum.Store(num)
		select {
		case s.newFinHead <- true:
		default: // the waiting signal covers this head too
		}
	case StateRuntimeVersion:
		r := j.ToRuntimeVersion()
		// _ = s.regRuntimeVersion(r.ImplName, r.SpecVersion)
		_ = s.updateChainMetadata(map[string]interface{}{"implName": r.ImplName, "specVersion": r.SpecVersion})
		util.CurrentRuntimeSpecVersion = r.SpecVersion
	default:
		return
	}
	return
}

func (s *SubscribeService) subscribeFetchBlock(ctx context.Context) {
	for {
		select {
		case <-s.newFinHead:

			finalized := s.finalizedBlockNum.Load()
			if finalized == 0 {
				continue // a new chain, before its first finality
			}

			lastNum, _ := s.dao.GetFillFinalizedBlockNum(ctx)
			metrics.SubBlockGauge("finalized", uint64(finalized))
			metrics.SubBlockGauge("fill-finalized", uint64(lastNum))
			startBlock := int64(lastNum)
			if s.lastBlock > 0 {
				startBlock = s.lastBlock + 1
			}
			for i := startBlock; i <= finalized-FinalizedWaitingBlockCount; i++ {
				_ = mq.Instant.Publish("block", "block", map[string]interface{}{"block_num": i})
				util.Logger().Info(fmt.Sprintf("Publish block num %d", i))
				s.lastBlock = i
			}
		case <-ctx.Done():
			return
		}
	}
}

// unservedPause is how long a process stays with the next node after leaving one
// that could not serve a block. Without it, a block that no node can serve would
// make every worker reconnect without end.
var unservedPause = 30 * time.Second

var lastUnserved struct {
	sync.Mutex
	time time.Time
}

// notServed leaves the node of conn, because it answered without the data that
// was asked for, for example with an error or because it has pruned that state.
// It returns err.
func notServed(conn *recws.RecConn, blockNum uint, err error) error {
	lastUnserved.Lock()
	defer lastUnserved.Unlock()
	if conn.GetURL() == websocket.Endpoint() && time.Since(lastUnserved.time) > unservedPause {
		lastUnserved.time = time.Now()
		websocket.EndpointFailed(conn.GetURL(), websocket.Reason(fmt.Sprintf("can't serve block %d", blockNum)))
	}
	return err
}

const (
	wsBlockHash = iota + 1
	wsBlock
	wsEvent
	wsSpec
)

func (s *Service) FillBlockData(ctx context.Context, blockNum uint, force bool) (err error) {
	defer func() {
		if err != nil {
			metrics.SubBlockFillError.Inc()
		}
	}()
	block := s.dao.GetBlockByNum(ctx, blockNum)
	if block != nil && block.Finalized && !block.CodecError && !force {
		// Recover publication after a crash, lost Redis reply, or ambiguous commit.
		return s.completeCoreBlock(ctx, blockNum)
	}

	connection, err := websocket.Init()
	if err != nil {
		return fmt.Errorf("block RPC connection: %w", err)
	}
	defer func() {
		if connection != nil {
			_ = connection.Close()
		}
	}()
	conn := connection.Conn
	now := time.Now()
	v := &model.JsonRpcResult{}

	// Block Hash
	if err = websocket.SendWsRequest(conn, v, rpc.ChainGetBlockHash(wsBlockHash, int(blockNum))); err != nil {
		return fmt.Errorf("websocket send error: %v", err)
	}
	blockHash, err := v.ToString()
	if err != nil {
		return notServed(conn, blockNum, fmt.Errorf("ChainGetBlockHash get error %v", err))
	}
	if blockHash == "" {
		// Only finalized blocks are requested, so this node is behind the one
		// that announced the block, for example because it has just restarted.
		return notServed(conn, blockNum, fmt.Errorf("block %d not found", blockNum))
	}
	util.Logger().Info(fmt.Sprintf("Block num %d hash %s", blockNum, blockHash))

	// block
	if err = websocket.SendWsRequest(conn, v, rpc.ChainGetBlock(wsBlock, blockHash)); err != nil {
		return fmt.Errorf("websocket send error: %v", err)
	}
	rpcBlock := v.ToBlock()
	if rpcBlock == nil {
		return notServed(conn, blockNum, errors.New("nil block data"))
	}
	executionHash, headerNum, err := executionStateHash(blockHash, &rpcBlock.Block)
	if err != nil {
		return err
	}
	if headerNum != blockNum {
		return fmt.Errorf("requested block %d, received header %d", blockNum, headerNum)
	}

	// event
	if err = websocket.SendWsRequest(conn, v, rpc.StateGetStorage(wsEvent, util.EventStorageKey, blockHash)); err != nil {
		return fmt.Errorf("websocket send error: %v", err)
	}
	event, err := v.ToString()
	if err != nil {
		return notServed(conn, blockNum, fmt.Errorf("block %d event storage: %w", blockNum, err))
	}
	if event == "" {
		if blockNum != 0 || len(rpcBlock.Block.Extrinsics) != 0 {
			return notServed(conn, blockNum, errors.New("nil event data"))
		}
		// Genesis has no executed body or events; absent event storage is the
		// empty vector, not a request to decode with a zero parent hash.
		event = "0x00"
	}

	execution, err := s.registerBlockRuntimes(ctx, conn, blockNum, blockHash, executionHash)
	if errors.Is(err, state.ErrNotServed) {
		return notServed(conn, blockNum, err)
	}
	if err != nil {
		return err
	}

	// Return the loader connection before enrichment borrows from the same
	// bounded pool. Keeping it would deadlock when all workers hold one slot.
	_ = connection.Close()
	connection = nil

	// for Create
	if err = s.CreateChainBlock(ctx, blockHash, &rpcBlock.Block, event, execution.SpecVersion, 0); err == nil {
		util.Logger().Debug(fmt.Sprintf("Fill Block num %d hash %s use %d ms", blockNum, blockHash, time.Since(now).Milliseconds()))
	} else {
		log.Printf("Create chain block error %v", err)
	}
	return
}

func (s *Service) updateChainMetadata(metadata map[string]interface{}) (err error) {
	c := context.TODO()
	err = s.dao.SetMetadata(c, metadata)
	return
}
