package core

import (
	"io"
	"log"
	"net"
	"smsc/logic"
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
}

func NewSession(conn net.Conn, config Config) *Session {
	return &Session{Conn: conn, config: config, BindType: -1}
}

func (m *Session) respondToEnquireLink() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if !m.Active {
				return
			}
			// 发送 EnquireLink
			enquireLink := &EnquireLinkPDU{
				Header: PDUHeader{
					CommandID:      EnquireLink,
					SequenceNumber: Seq.Next(),
				},
			}
			if err := WritePDU(m.Conn, enquireLink); err != nil {
				log.Printf("Error sending EnquireLink: %v", err)
				return
			}

		case <-time.After(90 * time.Second):
			// 超时处理
			log.Println("EnquireLink timeout, closing connection")
			//conn.Close()
			m.Close()
			return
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
		commandid := p.GetCommandID()
		switch commandid {
		case EnquireLinkResp:
		case BindReceiver:
			pdu := p.(*BindReceiverPDU)
			// 发送响应
			// add sessions
			m.UserName = pdu.SystemID
			m.BindType = 1
			m.BindTime = time.Now()
			m.LastActivity = time.Now()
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
			}
			if err := WritePDU(m.Conn, resp); err != nil {
				log.Printf("Error sending BindReceiverResp: %v", err)
				return
			}

		case BindTransceiver:
			pdu := p.(*BindTransceiverPDU)
			// 发送响应

			m.UserName = pdu.SystemID
			m.BindType = 2
			m.BindTime = time.Now()
			m.LastActivity = time.Now()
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
			}
			if err := WritePDU(m.Conn, resp); err != nil {
				log.Printf("Error sending BindTransceiverResp: %v", err)
				return
			}

		case BindTransmitter:
			pdu := p.(*BindTransmitterPDU)
			// 发送响应

			m.UserName = pdu.SystemID
			m.BindType = 0
			m.BindTime = time.Now()
			m.LastActivity = time.Now()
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
			resp := NewBindTransmitterResp(
				pdu.GetSequenceNumber(), // 使用相同的序列号
				ret,                     // ESME_ROK (成功)
				m.config.SystemID,       // 服务器标识
			)
			if err := WritePDU(m.Conn, resp); err != nil {
				log.Printf("Error sending BindTransmitterResp: %v", err)
				return
			}

		case EnquireLink:
			pdu := p.(*EnquireLinkPDU)
			// 通常在这里不需要做任何事，因为协程会处理响应
			resp := NewEnquireLinkResp(pdu.GetSequenceNumber())
			if err := WritePDU(m.Conn, resp); err != nil {
				log.Printf("Error sending EnquireLinkResp: %v", err)
			}
			Manager.UpdateActivity(m.ID)

		case DeliverSM:
			_ = p.(*DeliverSMPDU)

		case DeliverSMResp:
			_ = p.(*DeliverSMRespPDU)

		case Unbind:
			pdu := p.(*UnbindPDU)
			resp := NewUnbindResp(pdu.GetSequenceNumber())
			if err := WritePDU(m.Conn, resp); err != nil {
				log.Printf("Error sending EnquireLinkResp: %v", err)
			}
			Manager.RemoveSession(m.ID)

		case SubmitSM:
			pdu, ok := p.(*SubmitSMPDU)
			if !ok {
				//error
				log.Printf("SubmitSM received Seq error: %d\n", pdu.GetSequenceNumber())
				resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_RINVCMDLEN, "")
				if err := WritePDU(m.Conn, resp); err != nil {
					log.Printf("Error sending EnquireLinkResp: %v", err)
				}
				return
			}
			if m.BindType < 0 {
				//not bind
				resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_RINVBNDSTS, "")
				if err := WritePDU(m.Conn, resp); err != nil {
					log.Printf("Error sending EnquireLinkResp: %v", err)
				}
				return
			}
			messageid := MessageID(m.config.SystemID)

			pdu.SMEUsername = m.UserName
			pdu.MessageID = messageid
			pdu.NextSMSCSystemID = ""

			// 使用异步批量写入替代同步写入
			if GlobalAsyncDBWriter != nil {
				if err := GlobalAsyncDBWriter.Submit(pdu); err != nil {
					log.Printf("[ERROR] Failed to submit to async writer: %v", err)
				}
			} else {
				// 降级为同步写入（兼容未启用异步写入的情况）
				if err := SaveSubmitSM(pdu); err != nil {
					log.Printf("[ERROR] Failed to save SubmitSM: %v", err)
				}
			}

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
			if err := WritePDU(m.Conn, resp); err != nil {
				log.Printf("Error sending SubmitSMResp: %v", err)
			}

			if pdu.RegisteredDelivery != 0x00 {
				// 使用状态决策器决定回执状态
				status := GlobalDLRStatusDecider.Decide()
				Deliversmpdu := ConvertToDeliverySM(pdu, status, messageid)
				DevliverManager.PutDevliverTask(m.UserName, *Deliversmpdu)
			}

		case QuerySM:
			pdu, ok := p.(*QuerySMPDU)
			if !ok {
				//error
			}
			deliveredResp := NewQuerySMRespPDU(
				pdu.GetSequenceNumber(), // 匹配请求的序列号
				pdu.MessageID,           // 原始MessageID
				"230515143000",          // 2023-05-15 14:30:00
				SM_STATE_DELIVERED,      // 状态: 已送达
				0,                       // 错误码: 无错误
			)
			if err := WritePDU(m.Conn, deliveredResp); err != nil {
				log.Printf("Error sending Deliversmpdu: %v", err)
			}

		default:

			log.Printf("Received unsupported PDU type: 0x%x\n", p.GetCommandID())
		}
	}
}

func (m *Session) Close() {
	m.Conn.Close()
	Manager.RemoveSession(m.ID)
}
