package service

import (
	"context"
	"errors"
	"fmt"
	"net"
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

	dialer = &websocket.Dialer{HandshakeTimeout: 10 * time.Second}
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
	util.Logger().Info("subscribe from chain success!")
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

// indexedGenesis returns the genesis hash of the indexed chain, or "" while
// nothing is indexed. It never changes once it is known, so it is read only once.
func (s *Service) indexedGenesis() (string, error) {
	if hash := s.genesis.Load(); hash != nil {
		return *hash, nil
	}
	block := s.dao.GetBlockByNum(context.TODO(), 0)
	if block == nil {
		return "", errors.New("genesis lookup in the database failed")
	}
	if block.Hash != "" {
		s.genesis.Store(&block.Hash)
	}
	return block.Hash, nil
}

// checkGenesis rejects a node that serves another chain than the indexed one.
func (s *Service) checkGenesis(c chainConn) error {
	indexed, err := s.indexedGenesis()
	if err != nil {
		return err
	}
	if indexed == "" {
		return nil // nothing to compare with yet
	}
	if err = c.WriteMessage(websocket.TextMessage, rpc.ChainGetBlockHash(genesisHash, 0)); err != nil {
		return err
	}
	v := &model.JsonRpcResult{}
	if err = c.ReadJSON(v); err != nil {
		return err
	}
	hash, err := v.ToString()
	if err != nil {
		return err
	}
	if !strings.EqualFold(hash, indexed) {
		return fmt.Errorf("genesis block is %s, the indexed chain has %s", hash, indexed)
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
			return endpoint, true
		}
		if ctx.Err() != nil {
			return "", false
		}
		util.Logger().Error(fmt.Errorf("dial error: %v", err))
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
				util.Logger().Error(fmt.Errorf("read error: %v", err))
				var timeout net.Error
				if errors.As(err, &timeout) && timeout.Timeout() {
					err = fmt.Errorf("no new finalized block in %s", headTimeout)
				}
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
				util.Logger().Error(fmt.Errorf("ping error: %v", err))
			}
		}
	}
}
