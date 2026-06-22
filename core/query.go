package core

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"time"
)

// ================ QuerySMPDU ================

type QuerySMPDU struct {
	Header        PDUHeader
	MessageID     string
	SourceAddrTon byte
	SourceAddrNpi byte
	SourceAddr    string
}

func (p *QuerySMPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *QuerySMPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *QuerySMPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *QuerySMPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)
	p.Header.CommandID = QuerySM

	headerPos := buf.Len()
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	writeCString(buf, p.MessageID)
	buf.WriteByte(p.SourceAddrTon)
	buf.WriteByte(p.SourceAddrNpi)
	writeCString(buf, p.SourceAddr)

	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[headerPos:], uint32(len(data)))

	return data, nil
}

func (p *QuerySMPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return err
	}

	p.MessageID, err = readCString(buf)
	if err != nil {
		return err
	}

	p.SourceAddrTon, err = buf.ReadByte()
	if err != nil {
		return err
	}

	p.SourceAddrNpi, err = buf.ReadByte()
	if err != nil {
		return err
	}

	p.SourceAddr, err = readCString(buf)
	return err
}

// QuerySMRespPDU 查询短信响应
type QuerySMRespPDU struct {
	Header       PDUHeader
	MessageID    string
	FinalDate    string
	MessageState byte
	ErrorCode    byte
}

func (p *QuerySMRespPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *QuerySMRespPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *QuerySMRespPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

// 消息状态常量
const (
	SM_STATE_ENROUTE       byte = 1 // 消息在传输中
	SM_STATE_DELIVERED     byte = 2 // 消息已送达
	SM_STATE_EXPIRED       byte = 3 // 消息已过期
	SM_STATE_DELETED       byte = 4 // 消息已删除
	SM_STATE_UNDELIVERABLE byte = 5 // 消息无法送达
	SM_STATE_ACCEPTED      byte = 6 // 消息已被接受
)

// NewQuerySMRespPDU 创建新的QuerySMRespPDU
// sequenceNumber: 必须匹配QuerySM请求的序列号
// commandStatus: 命令状态码(ESME_ROK=成功, ESME_RQUERYFAIL=查询失败)
// messageID: 原始消息ID
// finalDate: 最终状态时间字符串(格式YYMMDDhhmmss)，空字符串表示使用当前时间
// state: 消息状态(使用上述常量)
// errCode: 错误代码(通常0表示无错误)
func NewQuerySMRespPDU(sequenceNumber uint32, commandStatus uint32, messageID, finalDate string, state, errCode byte) *QuerySMRespPDU {
	if finalDate == "" {
		finalDate = time.Now().Format("060102150405")
	}

	return &QuerySMRespPDU{
		Header: PDUHeader{
			CommandID:      QuerySMResp,
			CommandStatus:  commandStatus,
			SequenceNumber: sequenceNumber,
		},
		MessageID:    messageID,
		FinalDate:    finalDate,
		MessageState: state,
		ErrorCode:    errCode,
	}
}

// Marshal 序列化为字节
func (p *QuerySMRespPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	// 1. 写入头部占位
	headerPos := buf.Len()
	if err := binary.Write(buf, binary.BigEndian, p.Header); err != nil {
		return nil, fmt.Errorf("write header failed: %v", err)
	}

	// 2. 写入固定字段
	if err := writeCString2(buf, p.MessageID); err != nil {
		return nil, fmt.Errorf("write message_id failed: %v", err)
	}

	// 写入最终日期(格式: YYMMDDhhmmss + 时区)
	finalDateWithTz := p.FinalDate + "080+" // 添加时区信息(CST UTC+8)
	if err := writeCString2(buf, finalDateWithTz); err != nil {
		return nil, fmt.Errorf("write final_date failed: %v", err)
	}

	if err := buf.WriteByte(p.MessageState); err != nil {
		return nil, fmt.Errorf("write message_state failed: %v", err)
	}

	if err := buf.WriteByte(p.ErrorCode); err != nil {
		return nil, fmt.Errorf("write error_code failed: %v", err)
	}

	// 3. 更新头部长度
	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[headerPos:], uint32(len(data)))

	return data, nil
}

// Unmarshal 从字节解析
func (p *QuerySMRespPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)

	// 1. 解析头部
	if err := binary.Read(buf, binary.BigEndian, &p.Header); err != nil {
		return fmt.Errorf("read header failed: %v", err)
	}

	// 2. 解析固定字段
	var err error
	if p.MessageID, err = readCString(buf); err != nil {
		return fmt.Errorf("read message_id failed: %v", err)
	}

	// 解析最终日期(去除时区部分)
	if dateWithTz, err := readCString(buf); err != nil {
		return fmt.Errorf("read final_date failed: %v", err)
	} else if len(dateWithTz) >= 12 { // YYMMDDhhmmss
		p.FinalDate = dateWithTz[:12]
	}

	if p.MessageState, err = buf.ReadByte(); err != nil {
		return fmt.Errorf("read message_state failed: %v", err)
	}

	if p.ErrorCode, err = buf.ReadByte(); err != nil {
		return fmt.Errorf("read error_code failed: %v", err)
	}

	return nil
}
