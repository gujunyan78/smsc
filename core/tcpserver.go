package core

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io/ioutil"
	"log"
	"net"
	"time"
)

// UpChannelConfig 上游通道配置（连接外部SMSC）
type UpChannelConfig struct {
	ServerIP string `json:"serverip"`
	SystemID string `json:"systemid"`
	Password string `json:"password"`
	Role     string `json:"role"` // "transmitter" / "transceiver"
}

type Config struct {
	TCPAddr      string           `json:"tcp_addr"`
	TLSAddr      string           `json:"tls_addr"`
	TLSCertFile  string           `json:"tls_cert_file"`
	TLSKeyFile   string           `json:"tls_key_file"`
	TLSCAFile    string           `json:"tls_ca_file"`
	SystemID     string           `json:"system_id"`
	SqlConn      string           `json:"sql_conn"`
	UpChannel    *UpChannelConfig `json:"upchannel"`
	DbBufferSize int              `json:"db_buffer_size"`
	DbBatchSize  int              `json:"db_batch_size"`
	RouteEnabled bool             `json:"route_enabled"` // ROUTE前缀校验开关 (默认true, 关闭后所有号码放行)
	MockEnabled  bool             `json:"mock_enabled"`  // MOCK号码清单开关 (默认true, 关闭后所有号码走本地模拟)
}

type TcpServer struct {
	config      Config
	tcpListener net.Listener
	tlsListener net.Listener
}

// 新建 SMPP 服务器
func NewTcpServer(config Config) (*TcpServer, error) {
	sim := &TcpServer{
		//Sessions: make(map[net.Conn]*Session),
		config: config,
	}

	// 启动TCP监听
	if config.TCPAddr != "" {

		tcpListener, err := net.Listen("tcp", config.TCPAddr)
		if err != nil {
			return nil, fmt.Errorf("TCP listen error: %v", err)
		}
		sim.tcpListener = tcpListener
	}

	// 启动TLS监听
	if config.TLSAddr != "" {
		// 加载证书和密钥
		cert, err := tls.LoadX509KeyPair(config.TLSCertFile, config.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("TLS certificate error: %v", err)
		}

		// 配置TLS
		tlsConfig := &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		}

		// 如果配置了CA证书，启用客户端验证
		if config.TLSCAFile != "" {
			caCert, err := ioutil.ReadFile(config.TLSCAFile)
			if err != nil {
				return nil, fmt.Errorf("read CA cert error: %v", err)
			}
			caCertPool := x509.NewCertPool()
			caCertPool.AppendCertsFromPEM(caCert)
			tlsConfig.ClientCAs = caCertPool
			tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
		}

		tlsListener, err := tls.Listen("tcp", config.TLSAddr, tlsConfig)
		if err != nil {
			return nil, fmt.Errorf("TLS listen error: %v", err)
		}
		sim.tlsListener = tlsListener
	}

	return sim, nil
}

// 启动服务器
func (s *TcpServer) Start() {
	if s.tcpListener != nil {
		log.Printf("SMPP SIM TCP started on %s", s.tcpListener.Addr().String())
		go s.acceptConnections(s.tcpListener, false)
	}

	if s.tlsListener != nil {
		log.Printf("SMPP SIM TLS started on %s", s.tlsListener.Addr().String())
		go s.acceptConnections(s.tlsListener, true)
	}
}

func (s *TcpServer) acceptConnections(listener net.Listener, isTLS bool) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			log.Printf("Accept error: %v", err)
			return
		}

		// 对于TLS连接，执行握手以验证客户端
		if isTLS {
			tlsConn, ok := conn.(*tls.Conn)
			if !ok {
				log.Printf("Expected TLS connection, got %T", conn)
				conn.Close()
				continue
			}

			// 设置握手超时
			err = tlsConn.SetDeadline(time.Now().Add(30 * time.Second))
			if err != nil {
				log.Printf("Set deadline error: %v", err)
				conn.Close()
				continue
			}

			// 执行TLS握手
			err = tlsConn.Handshake()
			if err != nil {
				log.Printf("TLS handshake error: %v", err)
				conn.Close()
				continue
			}

			// 重置deadline
			err = tlsConn.SetDeadline(time.Time{})
			if err != nil {
				log.Printf("Reset deadline error: %v", err)
				conn.Close()
				continue
			}

			// 验证客户端证书（如果配置了）
			if s.config.TLSCAFile != "" {
				state := tlsConn.ConnectionState()
				if len(state.PeerCertificates) == 0 {
					log.Printf("No client certificate provided")
					conn.Close()
					continue
				}
				// 这里可以添加额外的客户端证书验证逻辑
			}
		}

		s := NewSession(conn, s.config)
		s.ID = MessageID("s")
		go s.Run()
	}
}

func (m *TcpServer) Close() {

	if m.tcpListener != nil {
		m.tcpListener.Close()
	}
	if m.tlsListener != nil {
		m.tlsListener.Close()
	}

}
