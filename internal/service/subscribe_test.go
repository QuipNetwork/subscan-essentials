package service

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/itering/subscan/model"
	"github.com/itering/subscan/util"
	"github.com/itering/subscan/util/mq"
	pool "github.com/itering/substrate-api-rpc/websocket"
	"github.com/stretchr/testify/require"
)

type subscribeDao struct {
	*MockDao
	genesis string
}

func (d subscribeDao) GetBlockByNum(_ context.Context, num uint) *model.ChainBlock {
	return &model.ChainBlock{BlockNum: num, Hash: d.genesis}
}
func (subscribeDao) SetMetadata(context.Context, map[string]interface{}) error { return nil }
func (subscribeDao) GetFillFinalizedBlockNum(context.Context) (int, error)     { return 1, nil }

type publishedBlocks struct {
	mq.IJob
	sync.Mutex
	nums []int64
}

func (p *publishedBlocks) Publish(_, _ string, args interface{}) error {
	p.Lock()
	defer p.Unlock()
	p.nums = append(p.nums, args.(map[string]interface{})["block_num"].(int64))
	return nil
}

func (p *publishedBlocks) list() []int64 {
	p.Lock()
	defer p.Unlock()
	return append([]int64(nil), p.nums...)
}

// chainNode serves a genesis hash and, once subscribed to, the given finalized
// heads. After the last one it stays connected and says nothing more.
func chainNode(t *testing.T, genesis string, heads ...int) string {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			_, message, err := c.ReadMessage()
			if err != nil {
				return
			}
			switch {
			case strings.Contains(string(message), "chain_getBlockHash"):
				_ = c.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":4,"result":"%s"}`, genesis)))
			case strings.Contains(string(message), "chain_subscribeFinalizedHeads"):
				for _, n := range heads {
					_ = c.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"jsonrpc":"2.0","method":"chain_finalizedHead","params":{"result":{"number":"0x%x"},"subscription":1}}`, n)))
				}
			}
		}
	}))
	t.Cleanup(srv.CloseClientConnections)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func TestCheckGenesis(t *testing.T) {
	endpoint := chainNode(t, "0xAA")
	for indexed, ok := range map[string]bool{"0xaa": true, "": true, "0xbb": false} {
		s := &Service{dao: subscribeDao{genesis: indexed}}
		c, err := s.dial(endpoint)
		if ok {
			require.NoError(t, err)
			safeClose(c)
		} else {
			require.ErrorContains(t, err, "genesis")
		}
	}
}

// Every way a node can fail the subscription, one after the other. No block may
// be skipped or published twice on the way to the node that works.
func TestSubscribeMovesToWorkingNode(t *testing.T) {
	jobs, timeout, delay := &publishedBlocks{}, headTimeout, redialDelay
	mq.Instant, headTimeout, redialDelay = jobs, 300*time.Millisecond, 10*time.Millisecond
	onceFinHead = sync.Once{} // a second run in the same process starts it again
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		time.Sleep(50 * time.Millisecond)
		setConn(nil)
		mq.Instant, headTimeout, redialDelay = nil, timeout, delay
		pool.SetEndpoint(util.WSEndPoint)
	})
	pool.SetEndpoint(strings.Join([]string{
		chainNode(t, "0xaa", 5, 6),      // goes silent
		"ws://127.0.0.1:1",              // is down
		chainNode(t, "0xbb", 90, 91),    // serves another chain
		chainNode(t, "0xaa", 2, 3, 4),   // is still catching up
		chainNode(t, "0xaa", 9, 10, 11), // works
	}, ","))

	go (&Service{dao: subscribeDao{genesis: "0xaa"}}).Subscribe(ctx)

	want := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9}
	require.Eventually(t, func() bool { return len(jobs.list()) >= len(want) }, 20*time.Second, 20*time.Millisecond)
	require.Equal(t, want, jobs.list())
}
