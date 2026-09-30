package core

import (
	"io"
	"log"
	"net"
	"smsc/logic"
	"sync"
	"time"
)

// GlobalAsyncDBWriter 全局异步数据库写入器
var GlobalAsyncDBWriter *AsyncDBWriter

type Session struct {
	Active         bool
	ID             string // 唯一会话ID
	UserName       string
	BindType       int // -1 not bind BindReceiver,BindTransmitter,BindTransceiver
	Conn           net.Conn
	ConnectionType string    // 连接类型(TX/RX/TRX)
	BindTime       time.Time // 绑定时间
	LastActivity   time.Time // 最后活动时间
	RemoteAddr     string    // 客户端地址(IP:Port)
	config         Config
	doneCh         chan struct{} // 关闭通知，用于通知所有子goroutine退出

	// 心跳保活：追踪最后收到PDU的时间
	lastActivityMu sync.Mutex

	// 写锁：保护 Conn 的并发写，防止多 goroutine 并发 WritePDU 导致 PDU 字节流交错
	writeMu sync.Mutex
}

func NewSession(conn net.Conn, config Config) *Session {
	return &Session{Conn: conn, config: config, BindType: -1, doneCh: make(chan struct{})}
}

// WritePDU 线程安全地向本会话连接写入 PDU
// 所有需要写 m.Conn 的地方都应调用此方法，避免多 goroutine 并发写导致字节流交错
func (m *Session) WritePDU(pdu PDU) error {
	data, err := pdu.Marshal()
	if err != nil {
		return err
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	_, err = m.Conn.Write(data)
	return err
}

func (m *Session) respondToEnquireLink() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	const heartbeatTimeout = 90 * time.Second

	for {
		select {
		case <-m.doneCh:
			return

		case <-ticker.C:
			if !m.Active {
				return
			}

			// 检查最后活动时间是否超时
			m.lastActivityMu.Lock()
			elapsed := time.Since(m.LastActivity)
			m.lastActivityMu.Unlock()
			if elapsed > heartbeatTimeout {
				log.Printf("Session %s: heartbeat timeout, no activity for %v, closing", m.ID, elapsed)
				m.Close()
				return
			}

			// 发送 EnquireLink
			enquireLink := &EnquireLinkPDU{
				Header: PDUHeader{
					CommandID:      EnquireLink,
					SequenceNumber: Seq.Next(),
				},
			}
			if err := m.WritePDU(enquireLink); err != nil {
				if !m.Active {
					return // 连接已被主动关闭，忽略错误
				}
				log.Printf("Error sending EnquireLink: %v", err)
				return
			}
		}
	}
}

func (m *Session) Run() {
	m.Active = true
	defer m.Close()
	go m.respondToEnquireLink()

	for {
		p, err := ReadPDU(m.Conn)
		if err != nil {
			m.Active = false
			if err == io.EOF {
				log.Println("Connection closed by client")
				return
			}
			log.Printf("Error reading PDU: %v\n", err)
			return
		}

		// 更新最后活动时间（任何PDU到达都表示对方存活）
		m.lastActivityMu.Lock()
		m.LastActivity = time.Now()
		m.lastActivityMu.Unlock()

		commandid := p.GetCommandID()
		switch commandid {
		case EnquireLinkResp:
			// 心跳响应已在主循环中更新 lastActivity，无需额外处理
		case BindReceiver:
			pdu := p.(*BindReceiverPDU)
			// 发送响应
			// add sessions
			m.UserName = pdu.SystemID
			m.BindType = 1
			m.BindTime = time.Now()
			m.lastActivityMu.Lock()
			m.LastActivity = time.Now()
			m.lastActivityMu.Unlock()
			m.RemoteAddr = m.Conn.RemoteAddr().String()
			ret := logic.CheckSmeSystemid(m.UserName, pdu.Password, logic.Rx)
			if ret == uint32(0) {
				err := Manager.AddSession(m)
				if err != nil {
					log.Printf("[SessionDebug] ❌ AddSession 失败 - SessionID: %s, Error: %v", m.ID, err)
				} else {
				}
			} else {
				log.Printf("[SessionDebug] ❌ 认证失败 - SystemID: %s, ErrorCode: 0x%08X", pdu.SystemID, ret)
			}

			resp := &BindReceiverRespPDU{
				Header: PDUHeader{
					CommandID:      BindReceiverResp,
					CommandStatus:  ret, // ESME_ROK
					SequenceNumber: pdu.GetSequenceNumber(),
				},
				SystemID: m.config.SystemID,
				TLVs: map[uint16][]byte{
					0x0210: {0x34}, // sc_interface_version: SMPP 3.4
				},
			}
			if err := m.WritePDU(resp); err != nil {
				log.Printf("Error sending BindReceiverResp: %v", err)
				return
			}

		case BindTransceiver:
			pdu := p.(*BindTransceiverPDU)
			// 发送响应

			m.UserName = pdu.SystemID
			m.BindType = 2
			m.BindTime = time.Now()
			m.lastActivityMu.Lock()
			m.LastActivity = time.Now()
			m.lastActivityMu.Unlock()
			m.RemoteAddr = m.Conn.RemoteAddr().String()
			ret := logic.CheckSmeSystemid(m.UserName, pdu.Password, logic.Trx)
			if ret == uint32(0) {
				err := Manager.AddSession(m)
				if err != nil {
					log.Printf("[SessionDebug] ❌ AddSession 失败 - SessionID: %s, Error: %v", m.ID, err)
				} else {
				}
			} else {
				log.Printf("[SessionDebug] ❌ 认证失败 - SystemID: %s, ErrorCode: 0x%08X", pdu.SystemID, ret)
			}

			resp := &BindTransceiverRespPDU{
				Header: PDUHeader{
					CommandID:      BindTransceiverResp,
					CommandStatus:  ret, // ESME_ROK
					SequenceNumber: pdu.GetSequenceNumber(),
				},
				SystemID: m.config.SystemID,
				TLVs: map[uint16][]byte{
					0x0210: {0x34}, // sc_interface_version: SMPP 3.4
				},
			}
			if err := m.WritePDU(resp); err != nil {
				log.Printf("Error sending BindTransceiverResp: %v", err)
				return
			}

		case BindTransmitter:
			pdu := p.(*BindTransmitterPDU)
			// 发送响应

			m.UserName = pdu.SystemID
			m.BindType = 0
			m.BindTime = time.Now()
			m.lastActivityMu.Lock()
			m.LastActivity = time.Now()
			m.lastActivityMu.Unlock()
			m.RemoteAddr = m.Conn.RemoteAddr().String()
			ret := logic.CheckSmeSystemid(m.UserName, pdu.Password, logic.Tx)
			if ret == uint32(0) {
				err := Manager.AddSession(m)
				if err != nil {
					log.Printf("[SessionDebug] ❌ AddSession 失败 - SessionID: %s, Error: %v", m.ID, err)
				} else {
				}
			} else {
				log.Printf("[SessionDebug] ❌ 认证失败 - SystemID: %s, ErrorCode: 0x%08X", pdu.SystemID, ret)
			}
			resp := &BindTransmitterRespPDU{
				Header: PDUHeader{
					CommandID:      BindTransmitterResp,
					CommandStatus:  ret,
					SequenceNumber: pdu.GetSequenceNumber(),
				},
				SystemID: m.config.SystemID,
				TLVs: map[uint16][]byte{
					0x0210: {0x34}, // sc_interface_version: SMPP 3.4
				},
			}
			if err := m.WritePDU(resp); err != nil {
				log.Printf("Error sending BindTransmitterResp: %v", err)
				return
			}

		case EnquireLink:
			pdu := p.(*EnquireLinkPDU)
			resp := NewEnquireLinkResp(pdu.GetSequenceNumber())
			if err := m.WritePDU(resp); err != nil {
				log.Printf("Error sending EnquireLinkResp: %v", err)
			}

		case DeliverSM:
			pdu := p.(*DeliverSMPDU)
			// 发送 DeliverSMResp 确认收到
			resp := &DeliverSMRespPDU{
				Header: PDUHeader{
					CommandID:      DeliverSMResp,
					CommandStatus:  ESME_ROK,
					SequenceNumber: pdu.GetSequenceNumber(),
				},
			}
			if err := m.WritePDU(resp); err != nil {
				log.Printf("Error sending DeliverSMResp: %v", err)
			}

		case DeliverSMResp:
			_ = p.(*DeliverSMRespPDU)

		case Unbind:
			pdu := p.(*UnbindPDU)
			resp := NewUnbindResp(pdu.GetSequenceNumber())
			if err := m.WritePDU(resp); err != nil {
				log.Printf("Error sending UnbindResp: %v", err)
			}
			Manager.RemoveSession(m.ID)
			return // SMPP规范: Unbind/UnbindResp后关闭连接

		case SubmitSM:
			pdu, ok := p.(*SubmitSMPDU)
			if !ok || pdu == nil {
				log.Printf("SubmitSM type assertion failed, seq=%d", p.GetSequenceNumber())
				resp := NewSubmitSMRespPDU(p.GetSequenceNumber(), ESME_RINVCMDLEN, "")
				if err := m.WritePDU(resp); err != nil {
					log.Printf("Error sending SubmitSMResp(RINVCMDLEN): %v", err)
				}
				continue
			}
			GlobalDLRStats.RecordSubmitSM()
			if m.BindType < 0 {
				//not bind
				resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_RINVBNDSTS, "")
				if err := m.WritePDU(resp); err != nil {
					log.Printf("Error sending SubmitSMResp(RINVBNDSTS): %v", err)
				}
				continue
			}
			messageid := MessageID(m.config.SystemID)

			pdu.SMEUsername = m.UserName
			pdu.MessageID = messageid
			pdu.NextSMSCSystemID = ""

			// ===== 路由校验: destination_addr 前缀必须在 route.txt =====
			// 可通过 smsc.json 中 route_enabled=false 关闭路由校验
			if m.config.RouteEnabled && (GlobalRouteChecker == nil || !GlobalRouteChecker.Allowed(pdu.DestinationAddr)) {
				log.Printf("[ROUTE] reject seq=%d dest=%s src=%s not in route list",
					pdu.GetSequenceNumber(), pdu.DestinationAddr, pdu.SourceAddr)
				resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_RINVDSTADR, "")
				if err := m.WritePDU(resp); err != nil {
					log.Printf("Error sending SubmitSMResp(RINVDSTADR): %v", err)
				}
				continue // 拒绝此条，保持连接存活继续读取PDU
			}

			// ===== 是否模拟号码 =====
			// mock_enabled=true:  所有号码走本地模拟路径（无需mocklist）
			// mock_enabled=false: 只有mocklist.txt中的号码走模拟，其余外发
			isMock := m.config.MockEnabled || (GlobalMockList != nil && GlobalMockList.Contains(pdu.DestinationAddr))

			if !isMock {
				// ===== 外部 SMSC 路径: 入库 + 通过UpChannel转发到外部SMSC =====
				// 入库保存记录
				var dbErr error
				if GlobalAsyncDBWriter != nil {
					dbErr = GlobalAsyncDBWriter.Submit(pdu)
				} else {
					dbErr = SaveSubmitSM(pdu)
				}
				if dbErr != nil {
					log.Printf("[ERROR] Failed to save SubmitSM: %v", dbErr)
					resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_RSYSERR, "")
					if err := m.WritePDU(resp); err != nil {
						log.Printf("Error sending SubmitSMResp(RSYSERR): %v", err)
					}
					// continue: session保持存活，继续读取下一个PDU
				} else if GlobalUpChannel != nil {
					// 通过UpChannel转发到外部SMSC
					if err := GlobalUpChannel.ForwardSubmitSM(pdu, m.ID); err != nil {
						log.Printf("[UPCHANNEL] ForwardSubmitSM failed: %v, falling back to local OK", err)
						// 转发失败时返回本地OK作为降级（避免客户端超时）
						resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_ROK, messageid)
						if err := m.WritePDU(resp); err != nil {
							log.Printf("Error sending SubmitSMResp: %v", err)
						}
					}
					// 转发成功时不立即返回SubmitSMResp，等待外部SMSC的响应后通过映射回传
				} else {
					log.Printf("[EXTERNAL] seq=%d dest=%s src=%s msgid=%s -> UpChannel未配置",
						pdu.GetSequenceNumber(), pdu.DestinationAddr, pdu.SourceAddr, messageid)
					resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_RSYSERR, messageid)
					if err := m.WritePDU(resp); err != nil {
						log.Printf("Error sending SubmitSMResp: %v", err)
					}
				}
			} else {
				// ===== 模拟号码路径: 原有完整流程(入库/长短信/OK/模拟DLR) =====
				// 使用异步批量写入替代同步写入
				var dbErr2 error
				if GlobalAsyncDBWriter != nil {
					dbErr2 = GlobalAsyncDBWriter.Submit(pdu)
				} else {
					// 降级为同步写入（兼容未启用异步写入的情况）
					dbErr2 = SaveSubmitSM(pdu)
				}
				if dbErr2 != nil {
					log.Printf("[ERROR] Failed to save SubmitSM(mock): %v", dbErr2)
					resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_RSYSERR, "")
					if err := m.WritePDU(resp); err != nil {
						log.Printf("Error sending SubmitSMResp(RSYSERR): %v", err)
					}
				} else {
					if pdu.SarTotalSegments > 1 {
						fullMessage, complete := LongSMSservice.ProcessFragment(pdu)
						if complete {
							// 保存完整的长短信
							if err := LongSMSservice.SaveCompleteMessage(
								pdu.SarMsgRefNum,
								pdu.DestinationAddr,
								fullMessage,
							); err != nil {
								log.Printf("Failed to save complete long SMS: %v", err)
							}
						}
					}

					resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_ROK, messageid)
					if err := m.WritePDU(resp); err != nil {
						log.Printf("Error sending SubmitSMResp: %v", err)
					}

					if pdu.RegisteredDelivery != 0x00 {
						// 使用状态决策器决定回执状态
						status := GlobalDLRStatusDecider.Decide()
						// 实时流程传零值：submit date=now-2min, done date=now
						Deliversmpdu := ConvertToDeliverySM(pdu, status, messageid, time.Time{})
						DevliverManager.PutDevliverTask(m.ID, m.UserName, *Deliversmpdu)
					}
				}
			}

		case QuerySM:
			pdu, ok := p.(*QuerySMPDU)
			if !ok || pdu == nil {
				log.Printf("QuerySM type assertion failed, seq=%d", p.GetSequenceNumber())
				continue
			}

			// 从 submit_sm 表中查询消息记录
			result, err := QuerySubmitSMByMessageID(pdu.MessageID)
			if err != nil {
				log.Printf("QuerySM DB error for msgid=%s: %v", pdu.MessageID, err)
				resp := NewQuerySMRespPDU(pdu.GetSequenceNumber(), ESME_RSYSERR, pdu.MessageID, "", SM_STATE_EXPIRED, 0x01)
				m.WritePDU(resp)
				continue
			}

			if !result.Found {
				// 未找到记录，返回查询失败
				log.Printf("QuerySM: message_id=%s not found in submit_sm tables", pdu.MessageID)
				resp := NewQuerySMRespPDU(pdu.GetSequenceNumber(), ESME_RQUERYFAIL, pdu.MessageID, "", SM_STATE_EXPIRED, 0x00)
				m.WritePDU(resp)
				continue
			}

			// 找到记录，根据是否为mock号码决定状态
			state := SM_STATE_ACCEPTED
			if GlobalMockList != nil && GlobalMockList.Contains(result.DestinationAddr) {
				state = SM_STATE_DELIVERED // mock号码的DLR总是DELIVRD
			}

			finalDate := result.CreatedAt.Format("060102150405")
			resp := NewQuerySMRespPDU(pdu.GetSequenceNumber(), ESME_ROK, pdu.MessageID, finalDate, state, 0x00)
			if err := m.WritePDU(resp); err != nil {
				log.Printf("Error sending QuerySMResp: %v", err)
			}

		default:

			log.Printf("Received unsupported PDU type: 0x%x\n", p.GetCommandID())
		}
	}
}

func (m *Session) Close() {
	// 先通知所有子goroutine退出
	select {
	case <-m.doneCh:
		// 已关闭
	default:
		close(m.doneCh)
	}
	m.Active = false
	m.Conn.Close()
	Manager.RemoveSession(m.ID)
}
