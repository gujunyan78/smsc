package core

import (
	"bytes"
	"encoding/binary"
	"errors"
)

type BaseBindPDU struct {
	SystemID         string
	Password         string
	SystemType       string
	InterfaceVersion byte
	AddrTon          byte
	AddrNpi          byte
	AddressRange     string
}

// BindReceiverPDU 绑定接收器
type BindReceiverPDU struct {
	Header PDUHeader
	BaseBindPDU
}

// BindTransmitterPDU 绑定发射器
type BindTransmitterPDU struct {
	Header PDUHeader
	BaseBindPDU
}

// BindTransceiverPDU 绑定收发器
type BindTransceiverPDU struct {
	Header PDUHeader
	BaseBindPDU
}

// ================ BindReceiverPDU ================

func (p *BindReceiverPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *BindReceiverPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *BindReceiverPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *BindReceiverPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	// 先预留头部位置，后面再写
	headerPos := buf.Len()
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	// 写入公共字段
	p.marshalBaseFields(buf)

	// 更新头部长度
	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[headerPos:], uint32(len(data)))

	return data, nil
}

func (p *BindReceiverPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return err
	}

	return p.unmarshalBaseFields(buf)
}

// ================ BindTransmitterPDU ================

func (p *BindTransmitterPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *BindTransmitterPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *BindTransmitterPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *BindTransmitterPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	// 先预留头部位置，后面再写
	headerPos := buf.Len()
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	// 写入公共字段
	p.marshalBaseFields(buf)

	// 更新头部长度
	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[headerPos:], uint32(len(data)))

	return data, nil
}

func (p *BindTransmitterPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return err
	}

	return p.unmarshalBaseFields(buf)
}

// ================ BindTransceiverPDU ================

func (p *BindTransceiverPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *BindTransceiverPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *BindTransceiverPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *BindTransceiverPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	// 先预留头部位置，后面再写
	headerPos := buf.Len()
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	// 写入公共字段
	p.marshalBaseFields(buf)

	// 更新头部长度
	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[headerPos:], uint32(len(data)))

	return data, nil
}

func (p *BindTransceiverPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return err
	}

	return p.unmarshalBaseFields(buf)
}

// ================ UnbindPDU ================

type UnbindPDU struct {
	Header PDUHeader
}

func (p *UnbindPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *UnbindPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *UnbindPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *UnbindPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)
	p.Header.CommandID = Unbind
	p.Header.CommandLength = PDUHeaderLength

	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func (p *UnbindPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	return binary.Read(buf, binary.BigEndian, &p.Header)
}

// UnbindRespPDU 解绑响应
type UnbindRespPDU struct {
	Header PDUHeader
}

func (p *UnbindRespPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *UnbindRespPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *UnbindRespPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *UnbindRespPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)
	p.Header.CommandID = UnbindResp
	p.Header.CommandLength = PDUHeaderLength

	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func (p *UnbindRespPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	return binary.Read(buf, binary.BigEndian, &p.Header)
}

type BindTransceiverRespPDU struct {
	Header   PDUHeader
	SystemID string            // 服务器标识
	TLVs     map[uint16][]byte // 可选TLV参数 (如sc_interface_version)
}

// GetCommandID 返回 PDU 类型
func (p *BindTransceiverRespPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

// GetSequenceNumber 返回序列号
func (p *BindTransceiverRespPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

// GetStatus 返回状态码
func (p *BindTransceiverRespPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

// Marshal 将 PDU 序列化为字节流
func (p *BindTransceiverRespPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	// 设置命令ID
	p.Header.CommandID = BindTransceiverResp

	// 先写入头部占位，后面再更新长度
	headerPos := buf.Len()
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	// 写入SystemID (C-String)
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

// Unmarshal 从字节流解析 PDU
func (p *BindTransceiverRespPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)

	// 解析头部
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return err
	}

	// 验证命令ID
	if p.Header.CommandID != BindTransceiverResp {
		return errors.New("invalid command ID for BindTransceiverResp")
	}

	// 解析SystemID
	p.SystemID, err = readCString(buf)
	if err != nil {
		return err
	}

	return nil
}

// BindTransmitterRespPDU 绑定发射器响应
type BindTransmitterRespPDU struct {
	Header   PDUHeader
	SystemID string            // 服务器系统标识
	TLVs     map[uint16][]byte // 可选TLV参数 (如sc_interface_version)
}

// GetCommandID 返回 PDU 类型
func (p *BindTransmitterRespPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

// GetSequenceNumber 返回序列号
func (p *BindTransmitterRespPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

// GetStatus 返回状态码
func (p *BindTransmitterRespPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

// Marshal 将 PDU 序列化为字节流
func (p *BindTransmitterRespPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	// 设置命令ID
	p.Header.CommandID = BindTransmitterResp

	// 先写入头部占位，后面再更新长度
	headerPos := buf.Len()
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	// 写入SystemID (C-String)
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

// Unmarshal 从字节流解析 PDU
func (p *BindTransmitterRespPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)

	// 解析头部
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return err
	}

	// 验证命令ID
	if p.Header.CommandID != BindTransmitterResp {
		return errors.New("invalid command ID for BindTransmitterResp")
	}

	// 解析SystemID
	p.SystemID, err = readCString(buf)
	if err != nil {
		return err
	}

	return nil
}

// NewBindTransmitterResp 创建 BindTransmitter 响应
func NewBindTransmitterResp(sequenceNum uint32, status uint32, systemID string) *BindTransmitterRespPDU {
	return &BindTransmitterRespPDU{
		Header: PDUHeader{
			CommandID:      BindTransmitterResp,
			CommandStatus:  status,
			SequenceNumber: sequenceNum,
		},
		SystemID: systemID,
	}
}

// NewBindTransceiverResp 创建一个新的 BindTransceiverRespPDU
func NewBindTransceiverResp(sequenceNum uint32, status uint32, systemID string) *BindTransceiverRespPDU {
	return &BindTransceiverRespPDU{
		Header: PDUHeader{
			CommandID:      BindTransceiverResp,
			CommandStatus:  status,
			SequenceNumber: sequenceNum,
		},
		SystemID: systemID,
	}
}

func createBindResponse(p PDU) (PDU, error) {
	commandid := p.GetCommandID()
	switch commandid {
	case BindReceiver:
		return &BindReceiverRespPDU{
			Header: PDUHeader{
				CommandID:      BindReceiverResp,
				CommandStatus:  0, // ESME_ROK
				SequenceNumber: p.GetSequenceNumber(),
			},
			SystemID: "SERVER_ID",
		}, nil

	case BindTransmitter:
		return &BindTransmitterRespPDU{
			Header: PDUHeader{
				CommandID:      BindTransmitterResp,
				CommandStatus:  0,
				SequenceNumber: p.GetSequenceNumber(),
			},
			SystemID: "SERVER_ID",
		}, nil

	case BindTransceiver:
		return &BindTransceiverRespPDU{
			Header: PDUHeader{
				CommandID:      BindTransceiverResp,
				CommandStatus:  0,
				SequenceNumber: p.GetSequenceNumber(),
			},
			SystemID: "SERVER_ID",
		}, nil

	default:
		return nil, errors.New("unsupported PDU type")
	}
}

// NewUnbindResp 创建 Unbind 响应
func NewUnbindResp(sequenceNum uint32) *UnbindRespPDU {
	return &UnbindRespPDU{
		Header: PDUHeader{
			CommandLength:  PDUHeaderLength,
			CommandID:      UnbindResp,
			CommandStatus:  0, // ESME_ROK
			SequenceNumber: sequenceNum,
		},
	}
}
