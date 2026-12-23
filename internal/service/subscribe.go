package service

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"log"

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
	// redialDelay is the pause before a lost connection is opened again.
	redialDelay = 5 * time.Second

	dialer = &websocket.Dialer{HandshakeTimeout: 10 * time.Second}
)

func subscribeFromChain() (err error) {
	if conn != nil {
		defer func() {
			if err == nil {
				util.Logger().Info("subscribe from chain success!")
			} else {
				util.Logger().Error(fmt.Errorf("subscribe from chain failed: %v", err))
			}
		}()
		if err = conn.WriteMessage(websocket.TextMessage, rpc.ChainGetRuntimeVersion(runtimeVersion)); err != nil {
			log.Printf("write: %s", err)
		}
		if err = conn.WriteMessage(websocket.TextMessage, rpc.ChainSubscribeFinalizedHeads(finalizeHeader)); err != nil {
			log.Printf("write: %s", err)
		}
		if err = conn.WriteMessage(websocket.TextMessage, rpc.ChainSubscribeNewHead(newHeader)); err != nil {
			log.Printf("write: %s", err)
		}
	}
	return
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

// checkGenesis rejects a node that serves another chain than the indexed one.
func (s *Service) checkGenesis(c interface {
	WriteMessage(messageType int, data []byte) error
	ReadJSON(v interface{}) error
}) error {
	indexed := s.dao.GetBlockByNum(context.TODO(), 0)
	if indexed == nil || indexed.Hash == "" {
		return nil // nothing to compare with yet
	}
	if err := c.WriteMessage(websocket.TextMessage, rpc.ChainGetBlockHash(genesisHash, 0)); err != nil {
		return err
	}
	v := &model.JsonRpcResult{}
	if err := c.ReadJSON(v); err != nil {
		return err
	}
	hash, err := v.ToString()
	if err != nil {
		return err
	}
	if !strings.EqualFold(hash, indexed.Hash) {
		return fmt.Errorf("genesis block is %s, the indexed chain has %s", hash, indexed.Hash)
	}
	return nil
}

func (s *Service) dial(endpoint string) (*websocket.Conn, error) {
	c, _, err := dialer.Dial(endpoint, nil)
	if err != nil {
		return nil, err
	}
	_ = c.SetReadDeadline(time.Now().Add(dialer.HandshakeTimeout))
	if err = s.checkGenesis(c); err != nil {
		safeClose(c)
		return nil, err
	}
	return c, nil
}

// reSubscribeFromChain subscribes to the current node, or to the next one that
// works, and returns the endpoint it is subscribed to.
func (s *Service) reSubscribeFromChain() string {
	for {
		setConn(nil) // close old connection

		endpoint := pool.Endpoint()
		newConn, err := s.dial(endpoint)
		if err != nil {
			util.Logger().Error(fmt.Errorf("dial error: %v", err))
			pool.EndpointFailed(endpoint, err)
			time.Sleep(time.Second * 2)
			continue
		}

		setConn(newConn)

		if err = subscribeFromChain(); err != nil {
			util.Logger().Error(fmt.Errorf("subscribe error: %v", err))
			continue
		}
		return endpoint
	}
}

func (s *Service) Subscribe(ctx context.Context) {
	endpoint := s.reSubscribeFromChain()
	defer func() { safeClose(getConn()) }()

	subscribeSrv := s.initSubscribeService()
	onceFinHead.Do(func() {
		go subscribeSrv.subscribeFetchBlock(ctx)
	})

	go func() {
		deadline := time.Now().Add(headTimeout)
		for {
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
					pool.EndpointFailed(endpoint, fmt.Errorf("no new finalized block in %s", headTimeout))
				} else {
					time.Sleep(redialDelay)
				}
				endpoint = s.reSubscribeFromChain()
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
