package core

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

//字段说明：
//
//id：原始 SubmitSM 的 MessageID
//
//stat：最终状态（DELIVRD, EXPIRED, DELETED, UNDELIV, ACCEPTD, UNKNOWN, REJECTD）
//
//err：错误代码
//
//submit/done date：时间戳
// ================ DeliverSMPDU ================

type DeliveryReceiptStatus string

// DLRProcessor DLR处理器接口
type DLRProcessor interface {
	PutDevliverTask(sessionID, systemid string, pdu DeliverSMPDU)
	Start()
	Close()
}

var DevliverManager DLRProcessor

func CreateDevliverProcess() *DevliverProcess {
	item := &DevliverProcess{
		NotifyChan: make(chan DeliveryTask, 1000),
	}
	return item
}

func (m *DevliverProcess) PutDevliverTask(sessionID, systemid string, pdu DeliverSMPDU) {
	m.NotifyChan <- DeliveryTask{pdu, sessionID, systemid, time.Now().Add(30 * time.Second), 0, ParseDLRStatusFromReceipt(string(pdu.ShortMessage))}
}

func (m *DevliverProcess) Start() {
	for {
		task, ok := <-m.NotifyChan
		if !ok {
			//save to db
			return
		}

		// 等待到指定执行时间
		waitDuration := time.Until(task.ExecTime)
		if waitDuration > 0 {
			time.Sleep(waitDuration)
		}

		var sendSession *Session

		// 1. 优先按 sessionID 精确查找
		if task.SessionID != "" {
			if sess, ok := Manager.GetSession(task.SessionID); ok {
				if sess.BindType == 1 || sess.BindType == 2 {
					sendSession = sess
				}
			}
		}

		// 2. sessionID 未命中，回退按 systemID 查找
		if sendSession == nil {
			sessions := Manager.GetSessionsBySystemID(task.Systemid)
			for _, s := range sessions {
				if s.BindType == 1 || s.BindType == 2 {
					sendSession = s
					break
				}
			}
		}

		// 3. 都找不到可接收的客户端，重新排队等待重试
		if sendSession == nil {
			task.Retries++
			if task.Retries > 3 {
				GlobalDLRStats.RecordDLRDrop()
				log.Printf("[ERROR] DLR max retries exceeded, dropping task for SystemID:%s SessionID:%s",
					task.Systemid, task.SessionID)
				continue
			}
			task.ExecTime = time.Now().Add(5 * time.Second)
			select {
			case m.NotifyChan <- task:
			default:
				GlobalDLRStats.RecordDLRDrop()
				log.Printf("[ERROR] DLR re-queue failed, dropping task for SystemID:%s SessionID:%s",
					task.Systemid, task.SessionID)
			}
			continue
		}

		// 发送 DeliverSM（通过 Session 的线程安全写方法，避免并发写导致 PDU 字节流交错）
		err := sendSession.WritePDU(&task.Deliver)
		if err != nil {
			log.Printf("[ERROR] DLR send failed to %s: %v", task.Systemid, err)
			task.ExecTime = time.Now().Add(5 * time.Second)
			select {
			case m.NotifyChan <- task:
			default:
				GlobalDLRStats.RecordDLRDrop()
			}
		} else {
			GlobalDLRStats.RecordDLR(task.Status)
		}
	}
}

type DevliverProcess struct {
	NotifyChan chan DeliveryTask
}

// Close 关闭 DevliverProcess（实现 DLRProcessor 接口）
func (m *DevliverProcess) Close() {
	close(m.NotifyChan)
}

type DeliveryTask struct {
	Deliver   DeliverSMPDU
	SessionID string
	Systemid  string
	ExecTime  time.Time
	Retries   int                   // 当前重试次数
	Status    DeliveryReceiptStatus // DLR回执状态，用于统计
}

const (
	DELIVRD DeliveryReceiptStatus = "DELIVRD" // 消息已送达
	EXPIRED DeliveryReceiptStatus = "EXPIRED" // 消息已过期
	UNDELIV DeliveryReceiptStatus = "UNDELIV" // 消息无法送达
	REJECTD DeliveryReceiptStatus = "REJECTD" // 消息被拒绝
)

// DLRStatusDecider 送达回执状态决策器
type DLRStatusDecider struct {
	mu  sync.Mutex
	rng *rand.Rand // 独立随机数生成器，避免全局 math/rand 锁竞争
}

// GlobalDLRStatusDecider 全局送达回执状态决策器
var GlobalDLRStatusDecider = &DLRStatusDecider{
	rng: rand.New(rand.NewSource(time.Now().UnixNano())),
}

// Decide 决定回执状态: 95%送达, 5%未送达（并发安全）
func (d *DLRStatusDecider) Decide() DeliveryReceiptStatus {
	d.mu.Lock()
	n := d.rng.Intn(100)
	d.mu.Unlock()
	if n < 95 {
		return DELIVRD
	}
	return UNDELIV
}

// ===== DLR 统计 =====

// DLRStats 送达回执统计器
type DLRStats struct {
	dlrTotal   atomic.Int64 // 累计发送回执总数
	dlrSuccess atomic.Int64 // 累计成功(DELIVRD)
	dlrFail    atomic.Int64 // 累计失败(UNDELIV等)
	dlrDropped atomic.Int64 // 累计丢弃(队列满/重排队失败)
	submit10s  atomic.Int64 // 当前10秒窗口内的SubmitSM数
}

// GlobalDLRStats 全局送达回执统计器
var GlobalDLRStats = &DLRStats{}

// RecordDLR 记录一条送达回执
func (s *DLRStats) RecordDLR(status DeliveryReceiptStatus) {
	s.dlrTotal.Add(1)
	if status == DELIVRD {
		s.dlrSuccess.Add(1)
	} else {
		s.dlrFail.Add(1)
	}
}

// RecordDLRDrop 记录一条被丢弃的回执
func (s *DLRStats) RecordDLRDrop() {
	s.dlrDropped.Add(1)
}

// ParseDLRStatusFromReceipt 从回执文本中解析status字段
func ParseDLRStatusFromReceipt(receipt string) DeliveryReceiptStatus {
	idx := strings.Index(receipt, "stat:")
	if idx < 0 {
		return UNDELIV
	}
	rest := receipt[idx+5:]
	end := strings.Index(rest, " ")
	if end < 0 {
		end = len(rest)
	}
	return DeliveryReceiptStatus(rest[:end])
}

// RecordSubmitSM 记录一条SubmitSM（用于计算发送速率）
func (s *DLRStats) RecordSubmitSM() {
	s.submit10s.Add(1)
}

// Reset 清零所有统计计数器
func (s *DLRStats) Reset() {
	s.dlrTotal.Store(0)
	s.dlrSuccess.Store(0)
	s.dlrFail.Store(0)
	s.dlrDropped.Store(0)
	s.submit10s.Store(0)
}

// Snapshot 返回当前统计快照
func (s *DLRStats) Snapshot() (total, success, fail, dropped, submit10s int64) {
	return s.dlrTotal.Load(), s.dlrSuccess.Load(), s.dlrFail.Load(), s.dlrDropped.Load(), s.submit10s.Load()
}

// StartReport 启动定时统计输出（每10秒）
func (s *DLRStats) StartReport() {
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			total := s.dlrTotal.Load()
			success := s.dlrSuccess.Load()
			fail := s.dlrFail.Load()
			dropped := s.dlrDropped.Load()

			// 获取并重置10秒窗口内的SubmitSM数
			submit10s := s.submit10s.Swap(0)
			sendRate := float64(submit10s) / 10.0 // 每秒速率

			log.Printf("[STATS] DLR total=%d success=%d fail=%d dropped=%d | SMS速率=%.1f条/秒",
				total, success, fail, dropped, sendRate)
		}
	}()
}

type DeliverSMPDU struct {
	Header               PDUHeader
	ServiceType          string
	SourceAddrTon        byte
	SourceAddrNpi        byte
	SourceAddr           string
	DestAddrTon          byte
	DestAddrNpi          byte
	DestinationAddr      string
	EsmClass             byte
	ProtocolID           byte
	PriorityFlag         byte
	ScheduleDeliveryTime string
	ValidityPeriod       string
	RegisteredDelivery   byte
	ReplaceIfPresent     byte
	DataCoding           byte
	SmDefaultMsgID       byte
	SmLength             byte
	ShortMessage         []byte
	TLVs                 map[uint16][]byte
}

func (p *DeliverSMPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *DeliverSMPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *DeliverSMPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *DeliverSMPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	headerPos := buf.Len()
	p.Header.CommandID = DeliverSM
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	writeCString(buf, p.ServiceType)
	buf.WriteByte(p.SourceAddrTon)
	buf.WriteByte(p.SourceAddrNpi)
	writeCString(buf, p.SourceAddr)
	buf.WriteByte(p.DestAddrTon)
	buf.WriteByte(p.DestAddrNpi)
	writeCString(buf, p.DestinationAddr)
	buf.WriteByte(p.EsmClass)
	buf.WriteByte(p.ProtocolID)
	buf.WriteByte(p.PriorityFlag)
	writeCString(buf, p.ScheduleDeliveryTime)
	writeCString(buf, p.ValidityPeriod)
	buf.WriteByte(p.RegisteredDelivery)
	buf.WriteByte(p.ReplaceIfPresent)
	buf.WriteByte(p.DataCoding)
	buf.WriteByte(p.SmDefaultMsgID)
	buf.WriteByte(p.SmLength)
	if p.SmLength > 0 {
		buf.Write(p.ShortMessage[:p.SmLength])
	}

	for tag, value := range p.TLVs {
		binary.Write(buf, binary.BigEndian, tag)
		binary.Write(buf, binary.BigEndian, uint16(len(value)))
		buf.Write(value)
	}

	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[headerPos:], uint32(len(data)))

	return data, nil
}

func (p *DeliverSMPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return fmt.Errorf("failed to read header: %v", err)
	}

	if p.Header.CommandID != DeliverSM {
		return fmt.Errorf("invalid command ID for DeliverSM: 0x%x", p.Header.CommandID)
	}

	p.ServiceType, err = readCString(buf)
	if err != nil {
		return fmt.Errorf("failed to read ServiceType: %v", err)
	}

	p.SourceAddrTon, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read SourceAddrTon: %v", err)
	}

	p.SourceAddrNpi, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read SourceAddrNpi: %v", err)
	}

	p.SourceAddr, err = readCString(buf)
	if err != nil {
		return fmt.Errorf("failed to read SourceAddr: %v", err)
	}

	p.DestAddrTon, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read DestAddrTon: %v", err)
	}

	p.DestAddrNpi, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read DestAddrNpi: %v", err)
	}

	p.DestinationAddr, err = readCString(buf)
	if err != nil {
		return fmt.Errorf("failed to read DestinationAddr: %v", err)
	}

	p.EsmClass, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read EsmClass: %v", err)
	}

	p.ProtocolID, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read ProtocolID: %v", err)
	}

	p.PriorityFlag, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read PriorityFlag: %v", err)
	}

	p.ScheduleDeliveryTime, err = readCString(buf)
	if err != nil {
		return fmt.Errorf("failed to read ScheduleDeliveryTime: %v", err)
	}

	p.ValidityPeriod, err = readCString(buf)
	if err != nil {
		return fmt.Errorf("failed to read ValidityPeriod: %v", err)
	}

	p.RegisteredDelivery, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read RegisteredDelivery: %v", err)
	}

	p.ReplaceIfPresent, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read ReplaceIfPresent: %v", err)
	}

	p.DataCoding, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read DataCoding: %v", err)
	}

	p.SmDefaultMsgID, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read SmDefaultMsgID: %v", err)
	}

	p.SmLength, err = buf.ReadByte()
	if err != nil {
		return fmt.Errorf("failed to read SmLength: %v", err)
	}

	if p.SmLength > 0 {
		p.ShortMessage = make([]byte, p.SmLength)
		_, err = buf.Read(p.ShortMessage)
		if err != nil {
			return fmt.Errorf("failed to read ShortMessage: %v", err)
		}
	}

	// 解析可选TLVs
	p.TLVs = make(map[uint16][]byte)
	for buf.Len() > 0 {
		var tag uint16
		var length uint16

		if err := binary.Read(buf, binary.BigEndian, &tag); err != nil {
			if err.Error() == "EOF" {
				break
			}
			return fmt.Errorf("failed to read TLV tag: %v", err)
		}

		if err := binary.Read(buf, binary.BigEndian, &length); err != nil {
			return fmt.Errorf("failed to read TLV length: %v", err)
		}

		if length > uint16(buf.Len()) {
			return fmt.Errorf("TLV 0x%04x length %d exceeds buffer size %d", tag, length, buf.Len())
		}

		value := make([]byte, length)
		if _, err := buf.Read(value); err != nil {
			return fmt.Errorf("failed to read TLV value: %v", err)
		}

		p.TLVs[tag] = value
	}

	return nil
}

// DeliverSMRespPDU 投递短信响应
type DeliverSMRespPDU struct {
	Header    PDUHeader
	MessageID string
}

func (p *DeliverSMRespPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *DeliverSMRespPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *DeliverSMRespPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *DeliverSMRespPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)
	p.Header.CommandID = DeliverSMResp

	headerPos := buf.Len()
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	writeCString(buf, p.MessageID)

	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[headerPos:], uint32(len(data)))

	return data, nil
}

func (p *DeliverSMRespPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return err
	}

	p.MessageID, err = readCString(buf)
	return err
}

// ConvertToDeliverySM 将 SubmitSM 转换为 DeliverSM（状态报告）
// submitTime 为原始提交时间：零值时按"当前时间前推2分钟"生成（实时流程）；
// 非零值（如 Replay 路径传入的数据库 created_at）时以该时间为 submit date，
// done date 向后推 2 分钟，使回执时间反映历史真实提交时刻。
func ConvertToDeliverySM(submit *SubmitSMPDU, status DeliveryReceiptStatus, messageid string, submitTime time.Time) *DeliverSMPDU {
	// 1. 创建基础DeliverSM结构
	deliver := &DeliverSMPDU{
		Header: PDUHeader{
			CommandID:      DeliverSM,
			CommandStatus:  ESME_ROK,
			SequenceNumber: generateNewSequenceNumber(),
		},
		ServiceType:        submit.ServiceType,
		SourceAddrTon:      submit.DestAddrTon, // 收发方向相反
		SourceAddrNpi:      submit.DestAddrNpi,
		SourceAddr:         submit.DestinationAddr,
		DestAddrTon:        submit.SourceAddrTon,
		DestAddrNpi:        submit.SourceAddrNpi,
		DestinationAddr:    submit.SourceAddr,
		EsmClass:           0x04, // 标记为状态报告
		ProtocolID:         submit.ProtocolID,
		PriorityFlag:       submit.PriorityFlag,
		RegisteredDelivery: 0x00, // 状态报告本身不需要再请求报告
		DataCoding:         submit.DataCoding,
		TLVs:               make(map[uint16][]byte),
	}

	// 2. 生成状态报告内容
	//messageID := fmt.Sprintf("%d", submit.Header.SequenceNumber)
	setDeliveryReceiptContent(deliver, messageid, status, submitTime)

	// 3. 复制相关TLV参数
	copyRelevantTLVs(submit, deliver)

	return deliver
}

// setDeliveryReceiptContent 设置状态报告内容
// 格式遵循 SMPP 3.4 Appendix B Delivery Receipt Format
// submitTime 为零值时退回实时行为（submit=now-2min, done=now）；
// 非零值时 submit=submitTime, done=submitTime+2min，保持"2分钟送达耗时"语义。
func setDeliveryReceiptContent(d *DeliverSMPDU, messageID string, status DeliveryReceiptStatus, submitTime time.Time) {
	var submitDate, doneDate time.Time
	if submitTime.IsZero() {
		// 实时流程：模拟2分钟前提交，当前时刻完成
		doneDate = time.Now()
		submitDate = doneDate.Add(-2 * time.Minute)
	} else {
		// Replay 流程：以数据库原始提交时间为准，向后推2分钟作为送达完成时间
		submitDate = submitTime
		doneDate = submitTime.Add(2 * time.Minute)
	}

	// dlvrd: 仅DELIVRD时为001，其余为000
	dlvrd := "000"
	if status == DELIVRD {
		dlvrd = "001"
	}

	// SMPP 3.4 标准回执格式: text: 使用小写
	receipt := fmt.Sprintf(
		"id:%s sub:001 dlvrd:%s submit date:%s done date:%s stat:%s err:000 text:",
		messageID,
		dlvrd,
		submitDate.Format("0601021504"), // YYMMDDhhmm
		doneDate.Format("0601021504"),
		status,
	)

	d.ShortMessage = []byte(receipt)
	d.SmLength = uint8(len(d.ShortMessage))

	// receipted_message_id TLV (0x001E): C-Octet字符串，写入原始message_id
	d.TLVs[0x001E] = append([]byte(messageID), 0x00)

	// message_state TLV (0x0427): SMPP 3.4 可选参数，显式标识消息状态
	d.TLVs[0x0427] = []byte{messageStateValue(status)}
}

// messageStateValue 将回执状态映射为 SMPP 3.4 message_state 值
// 1=ENROUTE 2=DELIVERED 3=EXPIRED 4=DELETED 5=UNDELIVERABLE 6=ACCEPTED 7=UNKNOWN 8=REJECTED
func messageStateValue(status DeliveryReceiptStatus) byte {
	switch status {
	case DELIVRD:
		return 2 // DELIVERED
	case EXPIRED:
		return 3 // EXPIRED
	case UNDELIV:
		return 5 // UNDELIVERABLE
	case REJECTD:
		return 8 // REJECTED
	default:
		return 7 // UNKNOWN
	}
}

// copyRelevantTLVs 复制相关的TLV参数
func copyRelevantTLVs(src *SubmitSMPDU, dst *DeliverSMPDU) {
	if src.TLVs == nil {
		return
	}

	// 保留用户自定义的参考ID
	if val, exists := src.TLVs[0x0204]; exists { // user_message_reference
		dst.TLVs[0x0204] = val
	}

	// 保留消息负载（如果存在）
	if val, exists := src.TLVs[0x0424]; exists { // message_payload
		dst.TLVs[0x0424] = val
	}
}

// generateNewSequenceNumber 生成新的序列号（使用全局原子计数器）
func generateNewSequenceNumber() uint32 {
	return Seq.Next()
}
