package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/itering/subscan/model"
	"github.com/itering/subscan/util"
	"github.com/itering/subscan/util/mq"
	pool "github.com/itering/substrate-api-rpc/websocket"
	"github.com/stretchr/testify/require"
)

// Hashes of the first block of two chains.
var (
	genesisA = "0x" + strings.Repeat("aa", 32)
	genesisB = "0x" + strings.Repeat("bb", 32)
)

// sharedPin is the genesis hash that all processes share in Redis.
type sharedPin struct {
	sync.Mutex
	hash string
	down bool
}

type subscribeDao struct {
	*MockDao
	genesis string // of block 0 in the database
	down    bool
	pin     *sharedPin
}

func (d subscribeDao) PinGenesis(_ context.Context, hash string) (string, error) {
	d.pin.Lock()
	defer d.pin.Unlock()
	if d.pin.down {
		return "", errors.New("redis is down")
	}
	if d.pin.hash == "" {
		d.pin.hash = hash
	}
	return d.pin.hash, nil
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

// chainNode serves a genesis hash, or any other JSON value in its place, and, once subscribed to, the given finalized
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
				_ = c.WriteMessage(websocket.TextMessage, []byte(genesisAnswer(genesis)))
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

// genesisAnswer is the answer to a request for a hash: genesis is the hash, or a
// whole answer that starts with a brace.
func genesisAnswer(genesis string) string {
	if strings.HasPrefix(genesis, "{") {
		return genesis
	}
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":4,"result":"%s"}`, genesis)
}

func TestCheckGenesis(t *testing.T) {
	endpoint := chainNode(t, strings.ToUpper(genesisA[2:]))
	for indexed, ok := range map[string]bool{genesisA[2:]: true, "": true, genesisB: false} {
		s := &Service{dao: subscribeDao{genesis: indexed, pin: &sharedPin{}}}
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
	ctx, right, wrong := context.Background(), chainNode(t, genesisA), chainNode(t, genesisB)
	s := &Service{dao: subscribeDao{down: true}}
	_, err := s.dial(ctx, right)
	require.ErrorContains(t, err, "genesis lookup")

	s.dao = subscribeDao{pin: &sharedPin{down: true}}
	_, err = s.dial(ctx, right)
	require.ErrorContains(t, err, "genesis lookup in Redis")

	s.dao = subscribeDao{genesis: genesisA}
	c, err := s.dial(ctx, right)
	require.NoError(t, err)
	safeClose(c)

	s.dao = subscribeDao{down: true}
	c, err = s.dial(ctx, right)
	require.NoError(t, err)
	safeClose(c)
	_, err = s.dial(ctx, wrong)
	require.ErrorContains(t, err, "genesis block is "+genesisB)
}

// An answer that is not a block hash refuses the node. It must not panic, and it
// must not become the genesis of a new chain.
func TestCheckGenesisRejectsOtherAnswers(t *testing.T) {
	good := chainNode(t, genesisA, 3)
	for name, answer := range map[string]string{
		"number":    `{"id":4,"result":12}`,
		"object":    `{"id":4,"result":{"hash":"0xaa"}}`,
		"list":      `{"id":4,"result":["0xaa"]}`,
		"null":      `{"id":4,"result":null}`,
		"empty":     `{"id":4,"result":""}`,
		"short":     `{"id":4,"result":"0xaa"}`,
		"not hex":   `{"id":4,"result":"` + strings.Repeat("z", 64) + `"}`,
		"RPC error": `{"id":4,"error":{"code":-32000,"message":"no"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			pin := &sharedPin{}
			bad := chainNode(t, answer, 90)
			_, err := (&Service{dao: subscribeDao{pin: pin}}).dial(context.Background(), bad)
			require.ErrorContains(t, err, "no genesis hash")
			require.Empty(t, pin.hash)
			requirePublished(t, startSubscribe(t, bad, good), 1)
		})
	}
}

// Before the first block is stored, there is no block 0 to compare with. The
// processes still have to agree on one chain, whichever connects first.
func TestProcessesAgreeOnChainBeforeFirstBlock(t *testing.T) {
	first := func(t *testing.T) subscribeDao { // another process, on chain A
		d := subscribeDao{pin: &sharedPin{}}
		c, err := (&Service{dao: d}).dial(context.Background(), chainNode(t, genesisA))
		require.NoError(t, err)
		safeClose(c)
		return d
	}
	t.Run("subscriber", func(t *testing.T) {
		jobs := startSubscribeWith(t, first(t), chainNode(t, genesisB, 90, 91), chainNode(t, genesisA, 3, 4, 5))
		requirePublished(t, jobs, 1, 2, 3)
	})
	t.Run("idle pooled connection", func(t *testing.T) {
		wrong, right := chainNode(t, genesisB), chainNode(t, genesisA)
		worker := &Service{dao: first(t)}
		usePool(t, worker, wrong, right)
		c, err := pool.Init()
		require.NoError(t, err)
		require.True(t, c.Conn.IsConnected())
		require.Equal(t, right, c.Conn.GetURL())
		require.NoError(t, c.Close()) // now idle in the pool

		worker.dao = subscribeDao{genesis: genesisA} // block 0 gets stored
		c, err = pool.Init()
		require.NoError(t, err)
		defer func() { _ = c.Close() }()
		require.NoError(t, worker.checkGenesis(c.Conn))
	})
}

// usePool points the connection pool at the given nodes, as New does for s.
func usePool(t *testing.T, s *Service, nodes ...string) {
	t.Helper()
	pool.Close()
	require.NoError(t, pool.SetEndpoint(strings.Join(nodes, ",")))
	pool.SetEndpointCheck(func(c pool.WsConn) error { return s.checkGenesis(c) })
	t.Cleanup(func() {
		pool.Close()
		pool.SetEndpointCheck(nil)
		_ = pool.SetEndpoint(util.WSEndPoint)
	})
	c, err := pool.Init(pool.WithHandshakeTimeout(50*time.Millisecond), pool.WithReadTimeoutTimeout(time.Second))
	require.NoError(t, err)
	require.NoError(t, c.Close())
}

// The proxy is read from the environment once per process and is never used for
// an address on this machine, so the test runs in a process of its own and dials
// a name that only the proxy knows.
func TestDialUsesProxyFromEnvironment(t *testing.T) {
	node := strings.TrimPrefix(chainNode(t, genesisA), "ws://")
	var asked atomic.Value
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Store(r.Method + " " + r.Host)
		up, err := net.Dial("tcp", node)
		if err != nil {
			return
		}
		down, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		_, _ = down.Write([]byte("HTTP/1.1 200 OK\r\n\r\n"))
		go func() { _, _ = io.Copy(up, down); _ = up.Close() }()
		_, _ = io.Copy(down, up)
		_ = down.Close()
	}))
	t.Cleanup(proxy.Close)

	_, child := runAlone(t, "HTTP_PROXY="+proxy.URL, "http_proxy="+proxy.URL, "NO_PROXY=", "no_proxy=")
	if child {
		c, err := (&Service{dao: subscribeDao{genesis: genesisA}}).dial(context.Background(), "ws://node.invalid/")
		require.NoError(t, err)
		safeClose(c)
		return
	}
	require.Equal(t, "CONNECT node.invalid:80", asked.Load())
}

// The path of an address can hold a key. The logger writes straight to the
// output of the process, so this runs in a process of its own as well.
func TestSubscribeLogNamesNodesWithoutAddress(t *testing.T) {
	output, child := runAlone(t)
	if child {
		requirePublished(t, startSubscribe(t,
			"ws://127.0.0.1:1/secret",
			chainNode(t, genesisA, 3, hangUp)+"/?key=secret",
			chainNode(t, genesisA, 4)+"/secret",
		), 1, 2)
		return
	}
	require.NotContains(t, output, "secret")
	require.Contains(t, output, "dial error: endpoint 1 of 3 (127.0.0.1:1): connection refused")
	require.Regexp(t, `read error: endpoint 2 of 3 \(127\.0\.0\.1:\d+\): connection closed`, output)
	require.Regexp(t, `subscribe from chain success! endpoint 3 of 3 \(127\.0\.0\.1:\d+\)`, output)
}

// runAlone runs the calling test again in a process of its own, with env added,
// and returns its output. In that process it returns true instead.
func runAlone(t *testing.T, env ...string) (string, bool) {
	t.Helper()
	if os.Getenv("SUBSCAN_TEST_ALONE") != "" {
		return "", true
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.count=1")
	cmd.Env = append(append(os.Environ(), "SUBSCAN_TEST_ALONE=1"), env...)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
	return string(output), false
}

func TestInvalidEndpointStopsStartup(t *testing.T) {
	old := util.WSEndPoint
	util.WSEndPoint = "wss://a.example,https://b.example/secret"
	t.Cleanup(func() { util.WSEndPoint = old; _ = pool.SetEndpoint(old) })
	defer func() {
		message := fmt.Sprint(recover())
		require.Contains(t, message, "CHAIN_WS_ENDPOINT: endpoint 2 of 2")
		require.NotContains(t, message, "secret")
	}()
	New()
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
	return startSubscribeWith(t, subscribeDao{genesis: genesisA}, nodes...)
}

func startSubscribeWith(t *testing.T, d subscribeDao, nodes ...string) *publishedBlocks {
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
		(&Service{dao: d}).Subscribe(ctx)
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
		chainNode(t, genesisA, 5, 6),      // goes silent
		"ws://127.0.0.1:1",                // is down
		chainNode(t, genesisB, 90, 91),    // serves another chain
		chainNode(t, genesisA, 2, 3, 4),   // is still catching up
		chainNode(t, genesisA, 9, 10, 11), // works
	)
	requirePublished(t, jobs, 1, 2, 3, 4, 5, 6, 7, 8, 9)
}

// This node passes every check when it is dialed, and drops each connection.
func TestSubscribeLeavesNodeThatHangsUp(t *testing.T) {
	jobs := startSubscribe(t, chainNode(t, genesisA, 5, hangUp), chainNode(t, genesisA, 6, 7, 8))
	requirePublished(t, jobs, 1, 2, 3, 4, 5, 6)
}

func TestSubscribeStaysWithOnlyNode(t *testing.T) {
	jobs := startSubscribe(t, chainNode(t, genesisA, 5, hangUp))
	requirePublished(t, jobs, 1, 2, 3)
	require.Never(t, func() bool { return len(jobs.list()) != 3 }, 200*time.Millisecond, 20*time.Millisecond)
}

// A new chain reports block 0 as finalized until its first finality.
func TestSubscribeStartsBeforeFirstFinality(t *testing.T) {
	requirePublished(t, startSubscribe(t, chainNode(t, genesisA, 0, wait, 1, 2, 3, 4)), 1, 2)
}

func TestSubscribeStopsWhileEveryNodeIsDown(t *testing.T) {
	pool.SetEndpoint("ws://127.0.0.1:1,ws://127.0.0.1:2")
	t.Cleanup(func() { pool.SetEndpoint(util.WSEndPoint) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&Service{dao: subscribeDao{genesis: genesisA}}).Subscribe(ctx)
	}()
	time.Sleep(100 * time.Millisecond) // into the retries
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Subscribe did not return")
	}
}
