package core

import "bytes"

// PDUHeader SMPP PDU 头部 (16字节)
type PDU interface {
	GetCommandID() uint32
	GetSequenceNumber() uint32
	GetStatus() uint32
	Marshal() ([]byte, error)
	Unmarshal([]byte) error
}

// PDUHeader SMPP PDU 头部
type PDUHeader struct {
	CommandLength  uint32
	CommandID      uint32
	CommandStatus  uint32
	SequenceNumber uint32
}

// TLV (Tag-Length-Value) 可选参数
type TLV struct {
	Tag    uint16
	Length uint16
	Value  []byte
}

func (b *BaseBindPDU) marshalBaseFields(buf *bytes.Buffer) {
	writeCString(buf, b.SystemID)
	writeCString(buf, b.Password)
	writeCString(buf, b.SystemType)
	buf.WriteByte(b.InterfaceVersion)
	buf.WriteByte(b.AddrTon)
	buf.WriteByte(b.AddrNpi)
	writeCString(buf, b.AddressRange)
}

// unmarshalBaseFields 反序列化公共字段
func (b *BaseBindPDU) unmarshalBaseFields(buf *bytes.Buffer) error {
	var err error

	b.SystemID, err = readCString(buf)
	if err != nil {
		return err
	}

	b.Password, err = readCString(buf)
	if err != nil {
		return err
	}

	b.SystemType, err = readCString(buf)
	if err != nil {
		return err
	}

	b.InterfaceVersion, err = buf.ReadByte()
	if err != nil {
		return err
	}

	b.AddrTon, err = buf.ReadByte()
	if err != nil {
		return err
	}

	b.AddrNpi, err = buf.ReadByte()
	if err != nil {
		return err
	}

	b.AddressRange, err = readCString(buf)
	return err
}

// 读取 C-String (以null结尾的字符串)
func readCString(buf *bytes.Buffer) (string, error) {
	// 查找下一个null终止符的位置
	data := buf.Bytes()
	nullIndex := bytes.IndexByte(data, 0)

	if nullIndex == -1 {
		// 没有找到null终止符，返回整个剩余缓冲区
		result := string(data)
		buf.Next(len(data))
		return result, nil
	}

	// 提取字符串并更新缓冲区
	result := string(data[:nullIndex])
	buf.Next(nullIndex + 1) // 跳过字符串和null终止符

	return result, nil
}

// 写入 C-String
func writeCString(buf *bytes.Buffer, s string) {
	buf.WriteString(s)
	buf.WriteByte(0)
}
