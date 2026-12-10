// Copyright 2026 The frp Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package proxy

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	v1 "github.com/fatedier/frp/pkg/config/v1"
	"github.com/fatedier/frp/pkg/msg"
	"github.com/fatedier/frp/pkg/util/xlog"
	"github.com/fatedier/frp/server/metrics"
)

type countingMetrics struct {
	opened     atomic.Int64
	closed     atomic.Int64
	trafficIn  atomic.Int64
	trafficOut atomic.Int64
}

func (m *countingMetrics) NewClient()                              {}
func (m *countingMetrics) CloseClient()                            {}
func (m *countingMetrics) NewProxy(string, string, string, string) {}
func (m *countingMetrics) CloseProxy(string, string)               {}
func (m *countingMetrics) OpenConnection(string, string)           { m.opened.Add(1) }
func (m *countingMetrics) CloseConnection(string, string)          { m.closed.Add(1) }
func (m *countingMetrics) AddTrafficIn(_, _ string, n int64)       { m.trafficIn.Add(n) }
func (m *countingMetrics) AddTrafficOut(_, _ string, n int64)      { m.trafficOut.Add(n) }

// 回归测试：HTTP 代理一条连接正常开关后，OpenConnection/CloseConnection 必须配平。
// 历史 bug：周期流量回调复用 updateStatsAfterClosedConn（内含 CloseConnection），
// 且关闭时 flush(true) 与 closeFunc 双重递减，导致节点连接计数负漂移、面板恒 0。
func TestHTTPGetRealConnConnectionCountBalanced(t *testing.T) {
	cm := &countingMetrics{}
	old := metrics.Server
	metrics.Server = cm
	t.Cleanup(func() { metrics.Server = old })

	client, server := net.Pipe()
	t.Cleanup(func() {
		client.Close()
		server.Close()
	})
	serverMsgConn := msg.NewConn(server, msg.NewV2ReadWriter(server))
	clientMsgConn := msg.NewConn(client, msg.NewV2ReadWriter(client))

	cfg := &v1.HTTPProxyConfig{
		ProxyBaseConfig: v1.ProxyBaseConfig{Name: "web", Type: string(v1.ProxyTypeHTTP)},
	}
	base := &BaseProxy{
		name:       cfg.Name,
		configurer: cfg,
		ctx:        context.Background(),
		xl:         xlog.New(),
		getWorkConnFn: func() (*WorkConn, error) {
			return NewWorkConn(serverMsgConn), nil
		},
	}
	pxy := &HTTPProxy{BaseProxy: base, cfg: cfg}

	// frpc 侧：读掉 StartWorkConn，然后持续丢弃负载字节
	go func() {
		var start msg.StartWorkConn
		if err := clientMsgConn.ReadMsgInto(&start); err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, client)
	}()

	wc, err := pxy.GetRealConn("127.0.0.1:80")
	require.NoError(t, err)
	require.EqualValues(t, 1, cm.opened.Load(), "OpenConnection 应恰好一次")

	_, err = wc.Write([]byte("hello"))
	require.NoError(t, err)
	require.NoError(t, wc.Close())

	require.EqualValues(t, 1, cm.closed.Load(), "CloseConnection 应恰好一次（关闭时不得双重递减）")
	require.EqualValues(t, 5, cm.trafficIn.Load(), "关闭前未 flush 的流量增量应补报")
}
