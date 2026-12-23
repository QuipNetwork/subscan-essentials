package service

import (
	"context"
	"errors"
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
	down    bool
}

func (d subscribeDao) GetBlockByNum(_ context.Context, num uint) *model.ChainBlock {
	if d.down {
		return nil // what the real one returns on a query error
	}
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

// In a list of heads, hangUp makes the node close the connection, and wait gives
// the subscriber time to act on the heads before it.
const (
	hangUp = -1
	wait   = -2
)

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
					switch n {
					case hangUp:
						return
					case wait:
						time.Sleep(100 * time.Millisecond)
						continue
					}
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
		c, err := s.dial(context.Background(), endpoint)
		if ok {
			require.NoError(t, err)
			safeClose(c)
		} else {
			require.ErrorContains(t, err, "genesis")
		}
	}
}

// A database that can't be read is not an empty one: the check must not be
// skipped. Once the hash is known, the check no longer needs the database.
func TestCheckGenesisWithoutDatabase(t *testing.T) {
	ctx, right, wrong := context.Background(), chainNode(t, "0xaa"), chainNode(t, "0xbb")
	s := &Service{dao: subscribeDao{down: true}}
	_, err := s.dial(ctx, right)
	require.ErrorContains(t, err, "genesis lookup")

	s.dao = subscribeDao{genesis: "0xaa"}
	c, err := s.dial(ctx, right)
	require.NoError(t, err)
	safeClose(c)

	s.dao = subscribeDao{down: true}
	c, err = s.dial(ctx, right)
	require.NoError(t, err)
	safeClose(c)
	_, err = s.dial(ctx, wrong)
	require.ErrorContains(t, err, "genesis block is 0xbb")
}

type failingWrites struct {
	*websocket.Conn
	results []error
}

func (c *failingWrites) WriteMessage(int, []byte) error {
	err := c.results[0]
	c.results = c.results[1:]
	return err
}

func TestSubscribeFromChainReportsEveryFailedWrite(t *testing.T) {
	lost := errors.New("lost")
	require.NoError(t, subscribeFromChain(&failingWrites{results: []error{nil, nil, nil}}))
	for i := range 3 {
		results := []error{nil, nil, nil}
		results[i] = lost
		require.ErrorIs(t, subscribeFromChain(&failingWrites{results: results}), lost, "write %d", i)
	}
}

// startSubscribe subscribes to the given nodes and returns what it publishes.
func startSubscribe(t *testing.T, nodes ...string) *publishedBlocks {
	t.Helper()
	jobs, timeout, delay := &publishedBlocks{}, headTimeout, redialDelay
	mq.Instant, headTimeout, redialDelay = jobs, 300*time.Millisecond, 10*time.Millisecond
	onceFinHead = sync.Once{} // a second run in the same process starts it again
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		<-done
		setConn(nil)
		mq.Instant, headTimeout, redialDelay = nil, timeout, delay
		pool.SetEndpoint(util.WSEndPoint)
	})
	pool.SetEndpoint(strings.Join(nodes, ","))
	go func() {
		defer close(done)
		(&Service{dao: subscribeDao{genesis: "0xaa"}}).Subscribe(ctx)
	}()
	return jobs
}

func requirePublished(t *testing.T, jobs *publishedBlocks, want ...int64) {
	t.Helper()
	require.Eventually(t, func() bool { return len(jobs.list()) >= len(want) }, 10*time.Second, 20*time.Millisecond)
	require.Equal(t, want, jobs.list())
}

// Every way a node can fail the subscription, one after the other. No block may
// be skipped or published twice on the way to the node that works.
func TestSubscribeMovesToWorkingNode(t *testing.T) {
	jobs := startSubscribe(t,
		chainNode(t, "0xaa", 5, 6),      // goes silent
		"ws://127.0.0.1:1",              // is down
		chainNode(t, "0xbb", 90, 91),    // serves another chain
		chainNode(t, "0xaa", 2, 3, 4),   // is still catching up
		chainNode(t, "0xaa", 9, 10, 11), // works
	)
	requirePublished(t, jobs, 1, 2, 3, 4, 5, 6, 7, 8, 9)
}

// This node passes every check when it is dialed, and drops each connection.
func TestSubscribeLeavesNodeThatHangsUp(t *testing.T) {
	jobs := startSubscribe(t, chainNode(t, "0xaa", 5, hangUp), chainNode(t, "0xaa", 6, 7, 8))
	requirePublished(t, jobs, 1, 2, 3, 4, 5, 6)
}

func TestSubscribeStaysWithOnlyNode(t *testing.T) {
	jobs := startSubscribe(t, chainNode(t, "0xaa", 5, hangUp))
	requirePublished(t, jobs, 1, 2, 3)
	require.Never(t, func() bool { return len(jobs.list()) != 3 }, 200*time.Millisecond, 20*time.Millisecond)
}

// A new chain reports block 0 as finalized until its first finality.
func TestSubscribeStartsBeforeFirstFinality(t *testing.T) {
	requirePublished(t, startSubscribe(t, chainNode(t, "0xaa", 0, wait, 1, 2, 3, 4)), 1, 2)
}

func TestSubscribeStopsWhileEveryNodeIsDown(t *testing.T) {
	pool.SetEndpoint("ws://127.0.0.1:1,ws://127.0.0.1:2")
	t.Cleanup(func() { pool.SetEndpoint(util.WSEndPoint) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&Service{dao: subscribeDao{genesis: "0xaa"}}).Subscribe(ctx)
	}()
	time.Sleep(100 * time.Millisecond) // into the retries
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Subscribe did not return")
	}
}
