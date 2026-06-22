package core

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

const (
	PDUHeaderLength = 16     // 4 bytes length + 4 bytes command ID + 4 bytes status + 4 bytes sequence
	MaxPDULength    = 131072 // SMPP v3.4 建议最大PDU长度 128KB
)

// SMPP 命令ID (v3.4)
const (
	GenericNACK         uint32 = 0x00000000
	BindReceiver        uint32 = 0x00000001
	BindReceiverResp    uint32 = 0x80000001
	BindTransmitter     uint32 = 0x00000002
	BindTransmitterResp uint32 = 0x80000002
	BindTransceiver     uint32 = 0x00000009
	BindTransceiverResp uint32 = 0x80000009
	Unbind              uint32 = 0x00000006
	UnbindResp          uint32 = 0x80000006
	Outbind             uint32 = 0x0000000B
	EnquireLink         uint32 = 0x00000015
	EnquireLinkResp     uint32 = 0x80000015
	SubmitSM            uint32 = 0x00000004
	SubmitSMResp        uint32 = 0x80000004
	DeliverSM           uint32 = 0x00000005
	DeliverSMResp       uint32 = 0x80000005
	DataSM              uint32 = 0x00000103
	DataSMResp          uint32 = 0x00000103
	QuerySM             uint32 = 0x00000003
	QuerySMResp         uint32 = 0x80000003
	CancelSM            uint32 = 0x00000008
	CancelSMResp        uint32 = 0x00000008
	ReplaceSM           uint32 = 0x00000007
	ReplaceSMResp       uint32 = 0x00000007
)

func ReadPDU(conn net.Conn) (PDU, error) {
	// 设置读取超时
	conn.SetReadDeadline(time.Now().Add(50 * time.Second))
	defer conn.SetReadDeadline(time.Time{}) // 重置超时

	// 首先读取头部 (16字节)
	headerBytes := make([]byte, PDUHeaderLength)
	_, err := io.ReadFull(conn, headerBytes)
	if err != nil {
		return nil, err
	}

	// 解析头部
	header, err := parsePDUHeader(headerBytes)
	if err != nil {

		return nil, err
	}

	// 检查长度是否合理
	if header.CommandLength < PDUHeaderLength {
		return nil, errors.New("invalid PDU length: too short")
	}
	if header.CommandLength > MaxPDULength {
		return nil, fmt.Errorf("PDU length %d exceeds maximum %d", header.CommandLength, MaxPDULength)
	}

	// 读取剩余部分
	bodyLength := header.CommandLength - PDUHeaderLength
	bodyBytes := make([]byte, bodyLength)
	if bodyLength > 0 {
		_, err = io.ReadFull(conn, bodyBytes)
		if err != nil {
			return nil, err
		}
	}

	// 合并头部和体部
	fullPDU := append(headerBytes, bodyBytes...)

	// 根据 CommandID 创建具体的 PDU 实例
	pdu, err := createPDUByCommandID(header.CommandID)
	if err != nil {
		return nil, err
	}

	// 解析完整 PDU
	err = pdu.Unmarshal(fullPDU)
	if err != nil {
		return nil, err
	}

	return pdu, nil
}

// 写入 PDU 到连接
func WritePDU(conn net.Conn, pdu PDU) error {
	data, err := pdu.Marshal()
	if err != nil {
		return err
	}

	_, err = conn.Write(data)
	return err
}

// 解析 PDU 头部
func parsePDUHeader(data []byte) (*PDUHeader, error) {
	if len(data) < PDUHeaderLength {
		return nil, errors.New("insufficient data for PDU header")
	}
	header := &PDUHeader{}
	buf := bytes.NewReader(data)

	// SMPP 使用网络字节序(大端)
	err := binary.Read(buf, binary.BigEndian, &header.CommandLength)
	if err != nil {
		return nil, err
	}

	err = binary.Read(buf, binary.BigEndian, &header.CommandID)
	if err != nil {
		return nil, err
	}

	err = binary.Read(buf, binary.BigEndian, &header.CommandStatus)
	if err != nil {
		return nil, err
	}

	err = binary.Read(buf, binary.BigEndian, &header.SequenceNumber)
	if err != nil {
		return nil, err
	}
	return header, nil
}

// 根据 CommandID 创建具体的 PDU 实例
func createPDUByCommandID(commandID uint32) (PDU, error) {
	switch commandID {
	case BindReceiver:
		return &BindReceiverPDU{}, nil
	case BindReceiverResp:
		return &BindReceiverRespPDU{}, nil
	case BindTransmitter:
		return &BindTransmitterPDU{}, nil
	case BindTransmitterResp:
		return &BindTransmitterRespPDU{}, nil
	case BindTransceiver:
		return &BindTransceiverPDU{}, nil
	case BindTransceiverResp:
		return &BindTransceiverRespPDU{}, nil
	case Unbind:
		return &UnbindPDU{}, nil
	case EnquireLink:
		return &EnquireLinkPDU{}, nil
	case EnquireLinkResp:
		return &EnquireLinkRespPDU{}, nil
	case DeliverSM:
		return &DeliverSMPDU{}, nil
	case DeliverSMResp:
		return &DeliverSMRespPDU{}, nil
	case SubmitSM:
		return &SubmitSMPDU{}, nil
	case SubmitSMResp:
		return &SubmitSMRespPDU{}, nil
	case QuerySM:
		return &QuerySMPDU{}, nil
	case QuerySMResp:
		return &QuerySMRespPDU{}, nil
	default:
		return nil, fmt.Errorf("unknown command ID: 0x%x", commandID)
	}
}

// ================ EnquireLink PDU ================

// EnquireLinkPDU 心跳检测请求
type EnquireLinkPDU struct {
	Header PDUHeader
}

func (p *EnquireLinkPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *EnquireLinkPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *EnquireLinkPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *EnquireLinkPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)
	p.Header.CommandLength = PDUHeaderLength
	p.Header.CommandID = EnquireLink

	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func (p *EnquireLinkPDU) Unmarshal(data []byte) error {
	buf := bytes.NewReader(data)
	return binary.Read(buf, binary.BigEndian, &p.Header)
}

// EnquireLinkRespPDU 心跳检测响应
type EnquireLinkRespPDU struct {
	Header PDUHeader
}

func (p *EnquireLinkRespPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *EnquireLinkRespPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *EnquireLinkRespPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *EnquireLinkRespPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)
	p.Header.CommandLength = PDUHeaderLength
	p.Header.CommandID = EnquireLinkResp

	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func (p *EnquireLinkRespPDU) Unmarshal(data []byte) error {
	buf := bytes.NewReader(data)
	return binary.Read(buf, binary.BigEndian, &p.Header)
}

// BindReceiverRespPDU 绑定接收器响应
type BindReceiverRespPDU struct {
	Header   PDUHeader
	SystemID string
	TLVs     map[uint16][]byte // 可选TLV参数 (如sc_interface_version)
}

func (p *BindReceiverRespPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *BindReceiverRespPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *BindReceiverRespPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *BindReceiverRespPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	// 设置命令ID
	p.Header.CommandID = BindReceiverResp

	// 先预留头部位置，后面再写
	headerPos := buf.Len()
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	writeCString(buf, p.SystemID)

	// 写入可选TLVs
	for tag, value := range p.TLVs {
		binary.Write(buf, binary.BigEndian, tag)
		binary.Write(buf, binary.BigEndian, uint16(len(value)))
		buf.Write(value)
	}

	// 更新头部长度
	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[headerPos:], uint32(len(data)))

	return data, nil
}

func (p *BindReceiverRespPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return err
	}

	p.SystemID, err = readCString(buf)
	return err
}

// NewEnquireLinkResp 创建 EnquireLink 响应
func NewEnquireLinkResp(sequenceNum uint32) *EnquireLinkRespPDU {
	return &EnquireLinkRespPDU{
		Header: PDUHeader{
			CommandLength:  PDUHeaderLength,
			CommandID:      EnquireLinkResp,
			CommandStatus:  0, // ESME_ROK
			SequenceNumber: sequenceNum,
		},
	}
}
