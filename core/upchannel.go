package core

import (
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"
)

// GlobalUpChannel 全局上游通道实例
var GlobalUpChannel *UpChannel

// MappingEntry 消息映射条目
type MappingEntry struct {
	ExternalSeqNum    uint32    // 外部连接上的序列号
	OriginalSessionID string    // 原始SME会话ID
	OriginalSeqNum    uint32    // 原始SubmitSM序号
	OriginalMessageID string    // 原始消息ID
	ExternalMessageID string    // 外部SMSC分配的MessageID (SubmitSMResp返回后设置)
	CreatedAt         time.Time // 创建时间
}

// UpChannel 上游SMPP客户端通道，连接外部SMSC
type UpChannel struct {
	config   UpChannelConfig
	conn     net.Conn
	active   bool
	bound    bool
	bindType int    // 0=TX, 2=TRX
	systemID string // 本端system_id

	// 消息映射: 外部seq -> 原始消息信息
	mappings   map[uint32]*MappingEntry
	mappingsMu sync.RWMutex

	// 心跳超时检测
	lastActivity time.Time
	activityMu   sync.Mutex

	// 连接关闭通知
	closeCh chan struct{}
}

// NewUpChannel 创建上游通道
func NewUpChannel(cfg UpChannelConfig, systemID string) *UpChannel {
	uc := &UpChannel{
		config:   cfg,
		systemID: systemID,
		mappings: make(map[uint32]*MappingEntry),
		closeCh:  make(chan struct{}),
	}
	// 确定bind类型
	switch strings.ToLower(cfg.Role) {
	case "transceiver":
		uc.bindType = 2
	default:
		uc.bindType = 0 // transmitter
	}
	return uc
}

// Close 优雅关闭UpChannel，停止所有goroutine并断开连接
func (uc *UpChannel) Close() {
	select {
	case <-uc.closeCh:
		// 已关闭
		return
	default:
		close(uc.closeCh)
	}
	uc.active = false
	uc.bound = false
	if uc.conn != nil {
		uc.conn.Close()
		uc.conn = nil
	}
	log.Printf("[UPCHANNEL] Closed")
}

// Start 启动通道：连接并保持重连
func (uc *UpChannel) Start() {
	log.Printf("[UPCHANNEL] Starting upchannel to %s as %s (role=%s)",
		uc.config.ServerIP, uc.config.SystemID, uc.config.Role)

	// 启动映射清理goroutine
	go uc.cleanupMappings()

	// 主重连循环
	backoff := 1 * time.Second
	maxBackoff := 30 * time.Second

	for {
		select {
		case <-uc.closeCh:
			return
		default:
		}

		uc.active = false
		uc.bound = false

		// 清除旧连接上未完成的映射（防止内存泄漏）
		uc.mappingsMu.Lock()
		if len(uc.mappings) > 0 {
			log.Printf("[UPCHANNEL] Clearing %d stale mappings from previous connection", len(uc.mappings))
			uc.mappings = make(map[uint32]*MappingEntry)
		}
		uc.mappingsMu.Unlock()

		err := uc.connectAndBind()
		if err != nil {
			log.Printf("[UPCHANNEL] Connection failed: %v, retrying in %v", err, backoff)
			time.Sleep(backoff)
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}

		backoff = 1 * time.Second
		uc.active = true
		uc.bound = true
		log.Printf("[UPCHANNEL] Bound successfully to %s", uc.config.ServerIP)

		// 启动心跳
		heartbeatDone := make(chan struct{})
		go uc.heartbeatLoop(heartbeatDone)

		// 读循环（阻塞直到断开）
		uc.readLoop()

		// 断开后清理
		close(heartbeatDone)
		uc.bound = false
		uc.active = false
		if uc.conn != nil {
			uc.conn.Close()
			uc.conn = nil
		}
		log.Printf("[UPCHANNEL] Disconnected from %s, reconnecting in %v",
			uc.config.ServerIP, backoff)
		time.Sleep(backoff)
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// connectAndBind 建立TCP连接并发送Bind请求
func (uc *UpChannel) connectAndBind() error {
	conn, err := net.DialTimeout("tcp", uc.config.ServerIP, 10*time.Second)
	if err != nil {
		return fmt.Errorf("dial failed: %v", err)
	}
	uc.conn = conn

	// 发送Bind请求
	seq := Seq.Next()
	var bindPDU PDU
	if uc.bindType == 2 {
		bindPDU = &BindTransceiverPDU{
			Header: PDUHeader{
				CommandID:      BindTransceiver,
				SequenceNumber: seq,
			},
			BaseBindPDU: BaseBindPDU{
				SystemID:         uc.config.SystemID,
				Password:         uc.config.Password,
				SystemType:       "VMA",
				InterfaceVersion: 0x34,
				AddrTon:          0,
				AddrNpi:          0,
				AddressRange:     "",
			},
		}
	} else {
		bindPDU = &BindTransmitterPDU{
			Header: PDUHeader{
				CommandID:      BindTransmitter,
				SequenceNumber: seq,
			},
			BaseBindPDU: BaseBindPDU{
				SystemID:         uc.config.SystemID,
				Password:         uc.config.Password,
				SystemType:       "VMA",
				InterfaceVersion: 0x34,
				AddrTon:          0,
				AddrNpi:          0,
				AddressRange:     "",
			},
		}
	}

	if err := WritePDU(conn, bindPDU); err != nil {
		conn.Close()
		return fmt.Errorf("bind write failed: %v", err)
	}

	// 读取Bind响应（10秒超时）
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	resp, err := ReadPDU(conn)
	conn.SetReadDeadline(time.Time{})
	if err != nil {
		conn.Close()
		return fmt.Errorf("bind resp read failed: %v", err)
	}

	if resp.GetStatus() != ESME_ROK {
		conn.Close()
		return fmt.Errorf("bind rejected, status=0x%08X", resp.GetStatus())
	}

	log.Printf("[UPCHANNEL] Bind OK from %s (seq=%d)", uc.config.ServerIP, seq)
	// 初始化最后活动时间戳
	uc.activityMu.Lock()
	uc.lastActivity = time.Now()
	uc.activityMu.Unlock()
	return nil
}

// heartbeatLoop 定期发送EnquireLink保持心跳，并检测超时
func (uc *UpChannel) heartbeatLoop(done chan struct{}) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	const heartbeatTimeout = 90 * time.Second

	for {
		select {
		case <-ticker.C:
			if !uc.active || !uc.bound || uc.conn == nil {
				return
			}

			// 检查最后活动时间是否超时
			uc.activityMu.Lock()
			elapsed := time.Since(uc.lastActivity)
			uc.activityMu.Unlock()
			if elapsed > heartbeatTimeout {
				log.Printf("[UPCHANNEL] Heartbeat timeout: no activity for %v, closing connection", elapsed)
				uc.active = false
				if uc.conn != nil {
					uc.conn.Close()
				}
				return
			}

			seq := Seq.Next()
			el := &EnquireLinkPDU{
				Header: PDUHeader{
					CommandID:      EnquireLink,
					SequenceNumber: seq,
				},
			}
			if err := WritePDU(uc.conn, el); err != nil {
				log.Printf("[UPCHANNEL] Heartbeat send failed: %v", err)
				uc.active = false
				return
			}

		case <-done:
			return
		}
	}
}

// readLoop 读取外部SMSC发来的PDU
func (uc *UpChannel) readLoop() {
	for {
		if !uc.active {
			return
		}

		pdu, err := ReadPDU(uc.conn)
		if err != nil {
			if err == io.EOF {
				log.Printf("[UPCHANNEL] Connection closed by external SMSC")
			} else {
				log.Printf("[UPCHANNEL] Read error: %v", err)
			}
			return
		}

		uc.handlePDU(pdu)
	}
}

// handlePDU 分发处理从外部SMSC收到的PDU
// 任何PDU到达都表示外部SMSC存活，更新lastActivity
func (uc *UpChannel) handlePDU(p PDU) {
	// 更新最后活动时间（任何PDU到达都表示对方存活）
	uc.activityMu.Lock()
	uc.lastActivity = time.Now()
	uc.activityMu.Unlock()

	switch p.GetCommandID() {
	case EnquireLink:
		resp := NewEnquireLinkResp(p.GetSequenceNumber())
		if err := WritePDU(uc.conn, resp); err != nil {
			log.Printf("[UPCHANNEL] EnquireLinkResp write failed: %v", err)
		}

	case EnquireLinkResp:
		// 心跳响应（lastActivity已在上面更新）

	case SubmitSMResp:
		uc.handleSubmitSMResp(p)

	case DeliverSM:
		uc.handleDeliverSM(p)

	case Unbind:
		log.Printf("[UPCHANNEL] Received Unbind from external SMSC")
		resp := NewUnbindResp(p.GetSequenceNumber())
		WritePDU(uc.conn, resp)
		uc.active = false

	default:
		log.Printf("[UPCHANNEL] Unhandled PDU type: 0x%08X from external", p.GetCommandID())
	}
}

// ForwardSubmitSM 转发SubmitSM到外部SMSC
// 返回error表示转发失败；成功后外部SMSC的SubmitSMResp会通过映射回传给原始会话
func (uc *UpChannel) ForwardSubmitSM(pdu *SubmitSMPDU, sessionID string) error {
	if !uc.bound || uc.conn == nil {
		return fmt.Errorf("upchannel not bound")
	}

	seq := Seq.Next()

	// 创建映射条目
	entry := &MappingEntry{
		ExternalSeqNum:    seq,
		OriginalSessionID: sessionID,
		OriginalSeqNum:    pdu.GetSequenceNumber(),
		OriginalMessageID: pdu.MessageID,
		CreatedAt:         time.Now(),
	}
	uc.mappingsMu.Lock()
	uc.mappings[seq] = entry
	uc.mappingsMu.Unlock()

	// 构建转发PDU（复制所有字段，使用新的序列号）
	fwd := &SubmitSMPDU{
		Header: PDUHeader{
			CommandID:      SubmitSM,
			SequenceNumber: seq,
		},
		ServiceType:          pdu.ServiceType,
		SourceAddrTon:        pdu.SourceAddrTon,
		SourceAddrNpi:        pdu.SourceAddrNpi,
		SourceAddr:           pdu.SourceAddr,
		DestAddrTon:          pdu.DestAddrTon,
		DestAddrNpi:          pdu.DestAddrNpi,
		DestinationAddr:      pdu.DestinationAddr,
		EsmClass:             pdu.EsmClass,
		ProtocolID:           pdu.ProtocolID,
		PriorityFlag:         pdu.PriorityFlag,
		ScheduleDeliveryTime: pdu.ScheduleDeliveryTime,
		ValidityPeriod:       pdu.ValidityPeriod,
		RegisteredDelivery:   pdu.RegisteredDelivery,
		ReplaceIfPresent:     pdu.ReplaceIfPresent,
		DataCoding:           pdu.DataCoding,
		SmDefaultMsgID:       pdu.SmDefaultMsgID,
		SmLength:             pdu.SmLength,
		ShortMessage:         pdu.ShortMessage,
		TLVs:                 pdu.TLVs,
	}

	if err := WritePDU(uc.conn, fwd); err != nil {
		// 转发失败，删除映射
		uc.mappingsMu.Lock()
		delete(uc.mappings, seq)
		uc.mappingsMu.Unlock()
		return fmt.Errorf("write SubmitSM to external failed: %v", err)
	}

	log.Printf("[UPCHANNEL] Forwarded SubmitSM seq=%d, orig_msgid=%s, session=%s, dest=%s",
		seq, pdu.MessageID, sessionID, pdu.DestinationAddr)
	return nil
}

// handleSubmitSMResp 处理外部SMSC返回的SubmitSMResp，映射回原始会话
func (uc *UpChannel) handleSubmitSMResp(p PDU) {
	resp := p.(*SubmitSMRespPDU)
	seq := resp.GetSequenceNumber()

	uc.mappingsMu.Lock()
	entry, ok := uc.mappings[seq]
	if !ok {
		uc.mappingsMu.Unlock()
		log.Printf("[UPCHANNEL] SubmitSMResp seq=%d: no mapping found", seq)
		return
	}
	// 保存外部SMSC分配的MessageID（后续DLR会用到）
	entry.ExternalMessageID = resp.MessageID
	// 注意：不立即删除mapping，保留给后续DLR查找
	uc.mappingsMu.Unlock()

	// 查找原始会话
	session, ok := Manager.GetSession(entry.OriginalSessionID)
	if !ok || !session.Active {
		log.Printf("[UPCHANNEL] SubmitSMResp: original session %s not found or inactive",
			entry.OriginalSessionID)
		uc.mappingsMu.Lock()
		delete(uc.mappings, seq)
		uc.mappingsMu.Unlock()
		return
	}

	// 使用原始序号和原始MessageID重新组装SubmitSMResp
	origResp := NewSubmitSMRespPDU(entry.OriginalSeqNum, resp.GetStatus(), entry.OriginalMessageID)
	if err := WritePDU(session.Conn, origResp); err != nil {
		log.Printf("[UPCHANNEL] SubmitSMResp forward to session %s failed: %v",
			entry.OriginalSessionID, err)
	}

	log.Printf("[UPCHANNEL] SubmitSMResp seq=%d -> orig_session=%s, orig_seq=%d, orig_msgid=%s, ext_msgid=%s, status=0x%08X",
		seq, entry.OriginalSessionID, entry.OriginalSeqNum, entry.OriginalMessageID,
		entry.ExternalMessageID, resp.GetStatus())
}

// handleDeliverSM 处理外部SMSC发来的DeliverSM（主要为DLR回执），映射回原始会话
func (uc *UpChannel) handleDeliverSM(p PDU) {
	deliver := p.(*DeliverSMPDU)

	// 先发送DeliverSMResp给外部SMSC确认收到
	ack := &DeliverSMRespPDU{
		Header: PDUHeader{
			CommandID:      DeliverSMResp,
			CommandStatus:  ESME_ROK,
			SequenceNumber: deliver.GetSequenceNumber(),
		},
		MessageID: "",
	}
	WritePDU(uc.conn, ack)

	// 解析回执中的message_id
	receiptText := string(deliver.ShortMessage)
	extMsgID := parseReceiptMessageID(receiptText)

	if extMsgID == "" {
		log.Printf("[UPCHANNEL] DeliverSM: cannot parse message_id from receipt: %s", receiptText)
		return
	}

	// 通过外部MessageID查找映射
	uc.mappingsMu.RLock()
	var entry *MappingEntry
	var entrySeq uint32
	for seq, ent := range uc.mappings {
		if ent.ExternalMessageID == extMsgID {
			entry = ent
			entrySeq = seq
			break
		}
	}
	uc.mappingsMu.RUnlock()

	if entry == nil {
		log.Printf("[UPCHANNEL] DeliverSM: no mapping for ext_msgid=%s", extMsgID)
		return
	}

	// 查找原始会话
	session, ok := Manager.GetSession(entry.OriginalSessionID)
	if !ok || !session.Active {
		log.Printf("[UPCHANNEL] DeliverSM: original session %s not found or inactive",
			entry.OriginalSessionID)
		uc.mappingsMu.Lock()
		delete(uc.mappings, entrySeq)
		uc.mappingsMu.Unlock()
		return
	}

	// 将回执中的外部message_id替换为原始message_id后转发
	origReceipt := strings.Replace(receiptText, extMsgID, entry.OriginalMessageID, 1)
	fwdDeliver := &DeliverSMPDU{
		Header: PDUHeader{
			CommandID:      DeliverSM,
			CommandStatus:  ESME_ROK,
			SequenceNumber: Seq.Next(),
		},
		ServiceType:          deliver.ServiceType,
		SourceAddrTon:        deliver.SourceAddrTon,
		SourceAddrNpi:        deliver.SourceAddrNpi,
		SourceAddr:           deliver.SourceAddr,
		DestAddrTon:          deliver.DestAddrTon,
		DestAddrNpi:          deliver.DestAddrNpi,
		DestinationAddr:      deliver.DestinationAddr,
		EsmClass:             deliver.EsmClass,
		ProtocolID:           deliver.ProtocolID,
		PriorityFlag:         deliver.PriorityFlag,
		ScheduleDeliveryTime: deliver.ScheduleDeliveryTime,
		ValidityPeriod:       deliver.ValidityPeriod,
		RegisteredDelivery:   deliver.RegisteredDelivery,
		ReplaceIfPresent:     deliver.ReplaceIfPresent,
		DataCoding:           deliver.DataCoding,
		SmDefaultMsgID:       deliver.SmDefaultMsgID,
		SmLength:             byte(len(origReceipt)),
		ShortMessage:         []byte(origReceipt),
		TLVs:                 deliver.TLVs,
	}

	log.Printf("[DLR] Forwarding DeliverSM from external to SystemID=%s SessionID=%s DestAddr=%s MsgContent=%s",
		session.UserName, entry.OriginalSessionID, fwdDeliver.DestinationAddr, string(fwdDeliver.ShortMessage))
	if err := WritePDU(session.Conn, fwdDeliver); err != nil {
		log.Printf("[UPCHANNEL] DeliverSM forward to session %s failed: %v",
			entry.OriginalSessionID, err)
	} else {
		log.Printf("[DLR] DeliverSM forwarded successfully to SystemID=%s SessionID=%s",
			session.UserName, entry.OriginalSessionID)
		GlobalDLRStats.RecordDLR(ParseDLRStatusFromReceipt(string(fwdDeliver.ShortMessage)))
	}

	log.Printf("[UPCHANNEL] DeliverSM forwarded: ext_msgid=%s -> orig_msgid=%s, session=%s",
		extMsgID, entry.OriginalMessageID, entry.OriginalSessionID)

	// DLR处理完毕，清理映射
	uc.mappingsMu.Lock()
	delete(uc.mappings, entrySeq)
	uc.mappingsMu.Unlock()
}

// parseReceiptMessageID 从DLR回执文本中解析message_id
// SMPP DLR回执格式: "id:{message_id} sub:001 dlvrd:001 submit date:... done date:... stat:... err:..."
func parseReceiptMessageID(receipt string) string {
	idx := strings.Index(receipt, "id:")
	if idx < 0 {
		return ""
	}
	rest := receipt[idx+3:] // 跳过"id:"
	end := strings.Index(rest, " ")
	if end < 0 {
		return rest
	}
	return rest[:end]
}

// cleanupMappings 定期清理过期映射（防止内存泄漏）
func (uc *UpChannel) cleanupMappings() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-uc.closeCh:
			return
		case <-ticker.C:
			uc.mappingsMu.Lock()
			threshold := time.Now().Add(-5 * time.Minute)
			for seq, entry := range uc.mappings {
				if entry.CreatedAt.Before(threshold) {
					log.Printf("[UPCHANNEL] Cleaning expired mapping seq=%d, orig_msgid=%s",
						seq, entry.OriginalMessageID)
					delete(uc.mappings, seq)
				}
			}
			uc.mappingsMu.Unlock()
		}
	}
}
