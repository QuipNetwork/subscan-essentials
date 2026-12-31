package service

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/itering/subscan/util"
	"github.com/itering/substrate-api-rpc/model"
	"github.com/itering/substrate-api-rpc/rpc"
	pool "github.com/itering/substrate-api-rpc/websocket"
)

const (
	runtimeVersion = iota + 1
	finalizeHeader
	newHeader
	genesisHash
)

var (
	// headTimeout is how long a node may go without a new finalized block before
	// another one is used. It covers a node that hangs, that is cut off from its
	// peers, and that is still catching up after a restart.
	headTimeout = 10 * BlockTime * time.Second
	// redialDelay is the pause after a node failed, before the next connection.
	redialDelay = 2 * time.Second

	dialer = &websocket.Dialer{Proxy: http.ProxyFromEnvironment, HandshakeTimeout: 10 * time.Second}
)

// chainConn is what a connection needs to be checked and subscribed.
type chainConn interface {
	WriteMessage(messageType int, data []byte) error
	ReadJSON(v interface{}) error
}

func subscribeFromChain(c chainConn) error {
	for _, message := range [][]byte{
		rpc.ChainGetRuntimeVersion(runtimeVersion),
		rpc.ChainSubscribeFinalizedHeads(finalizeHeader),
		rpc.ChainSubscribeNewHead(newHeader),
	} {
		if err := c.WriteMessage(websocket.TextMessage, message); err != nil {
			return fmt.Errorf("subscribe from chain failed: %w", err)
		}
	}
	return nil
}

var (
	conn      *websocket.Conn
	connMutex sync.RWMutex
)

func getConn() *websocket.Conn {
	connMutex.RLock()
	defer connMutex.RUnlock()
	return conn
}

func setConn(newConn *websocket.Conn) {
	connMutex.Lock()
	defer connMutex.Unlock()
	if conn != nil {
		safeClose(conn)
	}
	conn = newConn
}

func safeClose(c *websocket.Conn) {
	if c != nil {
		msg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "bye")
		_ = c.WriteControl(websocket.CloseMessage, msg, time.Now().Add(time.Second))
		_ = c.Close()
	}
}

// indexedGenesis returns the genesis hash of the chain to index: that of block 0
// in the database or, until it is there, the one all processes agreed on, which
// is offered if none did yet. It never changes, so it is read only once.
func (s *Service) indexedGenesis(offered string) (string, error) {
	if hash := s.genesis.Load(); hash != nil {
		return *hash, nil
	}
	block := s.dao.GetBlockByNum(context.TODO(), 0)
	if block == nil {
		return "", pool.Reason("genesis lookup in the database failed")
	}
	hash := block.Hash
	if hash == "" {
		var err error
		if hash, err = s.dao.PinGenesis(context.TODO(), offered); err != nil {
			util.Logger().Error(fmt.Errorf("genesis lookup in Redis: %w", err))
			return "", pool.Reason("genesis lookup in Redis failed")
		}
	}
	s.genesis.Store(&hash)
	return hash, nil
}

// checkGenesis rejects a node that serves another chain than the indexed one. No
// connection is used without this check, not even before the first block is
// stored: it would stay in use after another process has indexed another chain.
func (s *Service) checkGenesis(c chainConn) error {
	if err := c.WriteMessage(websocket.TextMessage, rpc.ChainGetBlockHash(genesisHash, 0)); err != nil {
		return err
	}
	v := &model.JsonRpcResult{}
	if err := c.ReadJSON(v); err != nil {
		return err
	}
	hash, err := v.ToString()
	if err != nil {
		return pool.Reason("no genesis hash: the node answered with an error or not with a string")
	}
	if raw, err := hex.DecodeString(strings.TrimPrefix(hash, "0x")); err != nil || len(raw) != 32 {
		return pool.Reason("no genesis hash: the answer is not a block hash")
	}
	indexed, err := s.indexedGenesis(hash)
	if err != nil {
		return err
	}
	if !strings.EqualFold(hash, indexed) {
		return pool.Reason(fmt.Sprintf("genesis block is %s, the indexed chain has %s", hash, indexed))
	}
	return nil
}

// dial connects to a node, checks its chain and subscribes to its heads.
func (s *Service) dial(ctx context.Context, endpoint string) (*websocket.Conn, error) {
	c, _, err := dialer.DialContext(ctx, endpoint, nil)
	if err != nil {
		return nil, err
	}
	defer context.AfterFunc(ctx, func() { _ = c.Close() })()
	_ = c.SetReadDeadline(time.Now().Add(dialer.HandshakeTimeout))
	if err = s.checkGenesis(c); err == nil {
		err = subscribeFromChain(c)
	}
	if err != nil {
		safeClose(c)
		return nil, err
	}
	return c, nil
}

// pause waits for d. It returns false if ctx ends first.
func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// reSubscribeFromChain subscribes to the current node, or to the next one that
// works, and returns the endpoint it is subscribed to. It returns false if ctx
// ends first.
func (s *Service) reSubscribeFromChain(ctx context.Context) (string, bool) {
	setConn(nil) // close old connection
	for {
		endpoint := pool.Endpoint()
		newConn, err := s.dial(ctx, endpoint)
		if err == nil {
			setConn(newConn)
			util.Logger().Info("subscribe from chain success! " + pool.EndpointName(endpoint))
			return endpoint, true
		}
		if ctx.Err() != nil {
			return "", false
		}
		util.Logger().Error(fmt.Errorf("dial error: %s: %s", pool.EndpointName(endpoint), pool.FailureKind(err)))
		pool.EndpointFailed(endpoint, err)
		if !pause(ctx, redialDelay) {
			return "", false
		}
	}
}

func (s *Service) Subscribe(ctx context.Context) {
	endpoint, ok := s.reSubscribeFromChain(ctx)
	if !ok {
		return
	}
	done := make(chan struct{}) // closed when the reader has ended
	defer func() {
		safeClose(getConn())
		<-done
	}()

	subscribeSrv := s.initSubscribeService()
	onceFinHead.Do(func() {
		go subscribeSrv.subscribeFetchBlock(ctx)
	})

	go func() {
		defer close(done)
		deadline := time.Now().Add(headTimeout)
		for ctx.Err() == nil {
			c := getConn()
			if c == nil {
				continue
			}

			_ = c.SetReadDeadline(deadline)
			_, message, err := c.ReadMessage()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				var timeout net.Error
				if errors.As(err, &timeout) && timeout.Timeout() {
					err = pool.Reason(fmt.Sprintf("no new finalized block in %s", headTimeout))
				}
				util.Logger().Error(fmt.Errorf("read error: %s: %s", pool.EndpointName(endpoint), pool.FailureKind(err)))
				// A node that keeps dropping its connections passes every
				// check when it is dialed, so a drop has to count as well.
				pool.EndpointFailed(endpoint, err)
				if !pause(ctx, redialDelay) {
					return
				}
				if endpoint, ok = s.reSubscribeFromChain(ctx); !ok {
					return
				}
				deadline = time.Now().Add(headTimeout)
				continue
			}
			finalized := subscribeSrv.finalizedBlockNum.Load()
			_ = subscribeSrv.parser(message)
			if subscribeSrv.finalizedBlockNum.Load() > finalized {
				deadline = time.Now().Add(headTimeout)
			}
		}
	}()

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c := getConn()
			if c == nil {
				continue
			}
			_ = c.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := c.WriteMessage(websocket.PingMessage, nil); err != nil {
				util.Logger().Error(fmt.Errorf("ping error: %s", pool.FailureKind(err)))
			}
		}
	}
}
