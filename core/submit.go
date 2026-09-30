package core

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"smsc/bean"
	"strings"
	"time"
)

const (
	ESME_ROK        uint32 = 0x00000000 // 成功
	ESME_RINVMSGLEN uint32 = 0x00000001 // 无效消息长度
	ESME_RINVCMDLEN uint32 = 0x00000002 // 无效命令长度
	ESME_RINVCMDID  uint32 = 0x00000003 // 无效命令ID
	ESME_RINVBNDSTS uint32 = 0x00000004 // 无效绑定状态
	// ... 其他状态常量
	ESME_RINVDSTADR uint32 = 0x0000000B // 无效目标地址(号码格式错误/长度无效/不在本SMSC路由范围)
	ESME_RQUERYFAIL uint32 = 0x00000067 // 查询失败(SMPP 3.4)
	ESME_RSYSERR    uint32 = 0x00000008 // 系统错误
)

func (p *SubmitSMPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	p.TLVs = make(map[uint16][]byte)
	if err != nil {
		return fmt.Errorf("failed to read header: %v", err)
	}

	if p.Header.CommandID != SubmitSM {
		return fmt.Errorf("invalid command ID for SubmitSM: 0x%x", p.Header.CommandID)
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

		// 根据DataCoding转换编码
		switch p.DataCoding {
		case GSM7BitEncoding:
			decoded, err := DecodeGSM7Bit(p.ShortMessage)
			if err != nil {
				return fmt.Errorf("failed to decode GSM7Bit: %v", err)
			}
			p.ShortMessage = decoded
		case UCS2Encoding:
			decoded, err := DecodeUCS2(p.ShortMessage)
			if err != nil {
				return fmt.Errorf("failed to decode UCS2: %v", err)
			}
			p.ShortMessage = decoded
		case Latin1Encoding:
			// Latin1可以直接使用
		default:
			// 其他编码处理或保留原始数据
		}
	}

	// 解析可选TLVs
	p.TLVs = make(map[uint16][]byte)

	// 关键修复：确保在解析TLV前缓冲区还有数据
	if buf.Len() > 0 {
		for buf.Len() > 0 {
			var tag uint16
			var length uint16

			if err := binary.Read(buf, binary.BigEndian, &tag); err != nil {
				// 特殊处理：当读取到文件结尾时退出循环
				if err == io.EOF {
					break
				}
				return fmt.Errorf("failed to read TLV tag: %v", err)
			}

			if err := binary.Read(buf, binary.BigEndian, &length); err != nil {
				return fmt.Errorf("failed to read TLV length for tag 0x%04x: %v", tag, err)
			}

			// 增强长度校验
			if length > uint16(buf.Len()) {
				return fmt.Errorf("TLV 0x%04x length %d exceeds buffer size %d",
					tag, length, buf.Len())
			}

			value := make([]byte, length)
			if _, err := buf.Read(value); err != nil {
				return fmt.Errorf("failed to read TLV value for tag 0x%04x: %v", tag, err)
			}

			p.TLVs[tag] = value
		}
	}

	parseLongSMSInfo(p)
	return nil
}

func encodeTLVsToJSON(tlvs map[uint16][]byte) ([]byte, error) {
	if tlvs == nil {
		return nil, nil
	}

	tlvMap := make(map[string]string)
	for tag, value := range tlvs {
		// 特殊处理长短信相关TLV
		if tag == 0x0424 && len(value) > 100 {
			tlvMap[fmt.Sprintf("0x%04X", tag)] = fmt.Sprintf("<BINARY_DATA_LEN_%d>", len(value))
		} else {
			tlvMap[fmt.Sprintf("0x%04X", tag)] = base64.StdEncoding.EncodeToString(value)
		}
	}
	return json.Marshal(tlvMap)
}

// decodeTLVsFromJSON 将 encodeTLVsToJSON 写入的 JSON 还原为 map[uint16][]byte。
// 编码时 tag 0x0424 超过100字节的值被存为占位符 "<BINARY_DATA_LEN_N>"，无法恢复，跳过。
func decodeTLVsFromJSON(data []byte) (map[uint16][]byte, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var tlvMap map[string]string
	if err := json.Unmarshal(data, &tlvMap); err != nil {
		return nil, err
	}
	result := make(map[uint16][]byte, len(tlvMap))
	for tagStr, valStr := range tlvMap {
		var tag uint16
		n, err := fmt.Sscanf(tagStr, "0x%04X", &tag)
		if err != nil || n != 1 {
			continue
		}
		// 占位符无法恢复
		if strings.HasPrefix(valStr, "<BINARY_DATA_LEN_") {
			continue
		}
		decoded, err := base64.StdEncoding.DecodeString(valStr)
		if err != nil {
			continue
		}
		result[tag] = decoded
	}
	if len(result) == 0 {
		return nil, nil
	}
	return result, nil
}

// GetTLVString 获取TLV参数作为字符串
func (p *SubmitSMPDU) GetTLVString(tag uint16) (string, error) {
	if data, ok := p.TLVs[tag]; ok {
		// 根据TLV的tag判断编码
		switch tag {
		case 0x0001: // 特定TLV使用UCS2编码
			decoded, err := DecodeUCS2(data)
			if err != nil {
				return "", err
			}
			return string(decoded), nil
		default:
			return string(data), nil
		}
	}
	return "", fmt.Errorf("TLV 0x%04x not found", tag)
}

// AddTLVString 添加字符串TLV参数
func (p *SubmitSMPDU) AddTLVString(tag uint16, value string, encoding byte) error {
	var data []byte
	var err error

	switch encoding {
	case UCS2Encoding:
		data, err = EncodeUCS2(value)
	default:
		data = []byte(value)
	}

	if err != nil {
		return err
	}

	if p.TLVs == nil {
		p.TLVs = make(map[uint16][]byte)
	}

	// 检查长度是否超过最大值
	if len(data) > 0xFFFF {
		return fmt.Errorf("TLV value too long for tag 0x%04x", tag)
	}

	p.TLVs[tag] = data
	return nil
}

// ================ SubmitSMPDU ================

type SubmitSMPDU struct {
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
	TLVs                 map[uint16][]byte // 可选参数
	//  field
	SMEUsername      string    // SME用户名
	MessageID        string    // 消息ID
	NextSMSCSystemID string    // 下级SMSC系统ID
	CreatedAt        time.Time // 创建时间
	NextSeqid        uint32    // 下级序列号

	//long short message
	SarMsgRefNum     int    // 长短信参考号
	SarTotalSegments int    // 总片段数
	SarSegmentSeqnum int    // 当前片段序号
	MessagePayload   string // 完整的长短信内容
}

func (p *SubmitSMPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *SubmitSMPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *SubmitSMPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *SubmitSMPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	// 先写入头部占位
	headerPos := buf.Len()
	p.Header.CommandID = SubmitSM
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, err
	}

	// 写入固定字段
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
		//buf.Write(p.ShortMessage[:p.SmLength])
		buf.Write(p.ShortMessage[:min(int(p.SmLength), len(p.ShortMessage))])
	}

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

func NewSubmitSMRespPDU(sequenceNumber uint32, status uint32, messageID string) *SubmitSMRespPDU {
	return &SubmitSMRespPDU{
		Header: PDUHeader{
			CommandLength:  0, // 将在Marshal时计算
			CommandID:      SubmitSMResp,
			CommandStatus:  status,
			SequenceNumber: sequenceNumber,
		},
		MessageID: messageID,
	}
}

// SubmitSMRespPDU 提交短信响应
type SubmitSMRespPDU struct {
	Header    PDUHeader
	MessageID string
}

func (p *SubmitSMRespPDU) GetCommandID() uint32 {
	return p.Header.CommandID
}

func (p *SubmitSMRespPDU) GetSequenceNumber() uint32 {
	return p.Header.SequenceNumber
}

func (p *SubmitSMRespPDU) GetStatus() uint32 {
	return p.Header.CommandStatus
}

func (p *SubmitSMRespPDU) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)
	p.Header.CommandID = SubmitSMResp

	// 写入头部占位
	headerPos := buf.Len()
	err := binary.Write(buf, binary.BigEndian, p.Header)
	if err != nil {
		return nil, fmt.Errorf("failed to write header: %v", err)
	}

	// 写入MessageID
	err = writeCString2(buf, p.MessageID)
	if err != nil {
		return nil, fmt.Errorf("failed to write MessageID: %v", err)
	}

	// 更新头部长度
	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[headerPos:], uint32(len(data)))

	return data, nil
}

func (p *SubmitSMRespPDU) Unmarshal(data []byte) error {
	buf := bytes.NewBuffer(data)
	err := binary.Read(buf, binary.BigEndian, &p.Header)
	if err != nil {
		return fmt.Errorf("failed to read header: %v", err)
	}

	if p.Header.CommandID != SubmitSMResp {
		return fmt.Errorf("invalid command ID for SubmitSMResp: 0x%x", p.Header.CommandID)
	}

	p.MessageID, err = readCString(buf)
	if err != nil {
		return fmt.Errorf("failed to read MessageID: %v", err)
	}

	return nil
}

// writeCString 写入C风格字符串(以null结尾)
func writeCString2(buf *bytes.Buffer, s string) error {
	_, err := buf.WriteString(s)
	if err != nil {
		return err
	}
	return buf.WriteByte(0) // null终止符
}

// readCString 读取C风格字符串(以null结尾)
func readCString2(buf *bytes.Buffer) (string, error) {
	var str bytes.Buffer
	for {
		b, err := buf.ReadByte()
		if err != nil {
			return "", err
		}
		if b == 0 {
			break
		}
		str.WriteByte(b)
	}
	return str.String(), nil
}

func SaveSubmitSM(pdu *SubmitSMPDU) error {
	// 将TLVs转换为JSON
	tlvsJSON, err := encodeTLVsToJSON(pdu.TLVs)
	if err != nil {
		return fmt.Errorf("failed to encode TLVs: %w", err)
	}

	// 处理空时间字段
	if pdu.ScheduleDeliveryTime == "" {
		pdu.ScheduleDeliveryTime = "000000000000000+"
	}
	if pdu.ValidityPeriod == "" {
		pdu.ValidityPeriod = "000000000000000+"
	}

	// 确保当日表存在
	if err := EnsureDailyTable(); err != nil {
		return fmt.Errorf("ensure daily table failed: %w", err)
	}

	// 使用动态表名: submit_sm_MMDD
	tableName := dailyTableName()
	query := fmt.Sprintf(`
		INSERT INTO %s (
			sequence_number, service_type, source_addr_ton, source_addr_npi, source_addr,
			dest_addr_ton, dest_addr_npi, destination_addr, esm_class, protocol_id,
			priority_flag, schedule_delivery_time, validity_period, registered_delivery,
			replace_if_present, data_coding, sm_default_msg_id, sm_length, short_message,
			message_payload, sar_msg_ref_num, sar_total_segments, sar_segment_seqnum,
			tlvs, sme_username, message_id, next_smsc_system_id, created_at, next_seqid
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, tableName)

	// 执行数据库插入 - 确保参数数量与SQL中的占位符数量一致
	_, err = bean.DB.ExecContext(
		context.Background(),
		query,
		pdu.Header.SequenceNumber,
		pdu.ServiceType,
		pdu.SourceAddrTon,
		pdu.SourceAddrNpi,
		pdu.SourceAddr,
		pdu.DestAddrTon,
		pdu.DestAddrNpi,
		pdu.DestinationAddr,
		pdu.EsmClass,
		pdu.ProtocolID,
		pdu.PriorityFlag,
		pdu.ScheduleDeliveryTime,
		pdu.ValidityPeriod,
		pdu.RegisteredDelivery,
		pdu.ReplaceIfPresent,
		pdu.DataCoding,
		pdu.SmDefaultMsgID,
		len(pdu.ShortMessage),    // 实际消息长度
		string(pdu.ShortMessage), // 原始短消息
		pdu.MessagePayload,       // 完整的长短信内容
		pdu.SarMsgRefNum,         // 长短信参考号
		pdu.SarTotalSegments,     // 总片段数
		pdu.SarSegmentSeqnum,     // 当前片段序号
		tlvsJSON,
		pdu.SMEUsername,
		pdu.MessageID,
		pdu.NextSMSCSystemID,
		time.Now(),
		pdu.NextSeqid,
	)

	if err != nil {
		return fmt.Errorf("database insert failed: %w", err)
	}
	return nil
}

func parseLongSMSInfo(pdu *SubmitSMPDU) {
	// 总是初始化这些字段
	pdu.SarMsgRefNum = 0
	pdu.SarTotalSegments = 0
	pdu.SarSegmentSeqnum = 0
	pdu.MessagePayload = "" // 清空完整消息负载

	// 检查是否包含长短信参数
	hasSarParams := false

	// 解析长短信参数（无论 esm_class 如何设置）
	if data, ok := pdu.TLVs[0x020C]; ok && len(data) >= 2 { // sar_msg_ref_num
		pdu.SarMsgRefNum = int(binary.BigEndian.Uint16(data))
		hasSarParams = true
	}
	if data, ok := pdu.TLVs[0x020E]; ok && len(data) >= 1 { // sar_segment_seqnum
		pdu.SarSegmentSeqnum = int(data[0])
		hasSarParams = true
	}
	if data, ok := pdu.TLVs[0x020D]; ok && len(data) >= 1 { // sar_total_segments
		pdu.SarTotalSegments = int(data[0])
		hasSarParams = true
	}

	// 检查是否有完整的消息负载
	if payload, ok := pdu.TLVs[0x0424]; ok { // message_payload
		var decoded []byte
		var err error

		switch pdu.DataCoding {
		case GSM7BitEncoding:
			decoded, err = DecodeGSM7Bit(payload)
		case UCS2Encoding:
			decoded, err = DecodeUCS2(payload)
		case Latin1Encoding:
			decoded = payload
		default:
			decoded = payload
		}

		if err == nil {
			pdu.MessagePayload = string(decoded)
		}
	}

	if !hasSarParams && pdu.EsmClass&0x40 != 0 && len(pdu.ShortMessage) > 0 {
		// UDH解析 (用户数据头)
		udhLen := int(pdu.ShortMessage[0])
		if udhLen > 0 && len(pdu.ShortMessage) > udhLen {
			udh := pdu.ShortMessage[1 : 1+udhLen]
			// 解析UDH中的长短信信息
			if len(udh) >= 5 && udh[0] == 0x00 && udh[1] == 0x03 {
				// 标准UDH格式
				pdu.SarMsgRefNum = int(udh[2])
				pdu.SarTotalSegments = int(udh[3])
				pdu.SarSegmentSeqnum = int(udh[4])
				hasSarParams = true

				// 移除UDH获取真实消息内容
				realMsg := pdu.ShortMessage[1+udhLen:]
				pdu.ShortMessage = realMsg
				pdu.SmLength = byte(len(realMsg))
			}
		}
	}

}

// QuerySubmitSMResult QuerySM 查询结果
type QuerySubmitSMResult struct {
	Found           bool      // 是否找到记录
	CreatedAt       time.Time // 提交时间
	DestinationAddr string    // 目标号码（用于判断是否mock）
}

// QuerySubmitSMByMessageID 根据message_id查询submit_sm表中的记录
// 先查今天的表，没找到再查昨天的表
func QuerySubmitSMByMessageID(messageID string) (*QuerySubmitSMResult, error) {
	// 尝试查询今天和昨天的表
	tableNames := []string{
		dailyTableName(), // 今天
		time.Now().AddDate(0, 0, -1).Format("submit_sm_0102"), // 昨天 — 用正确格式
	}

	// 修正昨天的表名格式
	yesterday := time.Now().AddDate(0, 0, -1)
	tableNames[1] = fmt.Sprintf("submit_sm_%02d%02d", yesterday.Month(), yesterday.Day())

	for _, tableName := range tableNames {
		// 先检查表是否存在
		var count int
		err := bean.DB.QueryRow(
			"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
			tableName,
		).Scan(&count)
		if err != nil || count == 0 {
			continue // 表不存在，跳过
		}

		query := fmt.Sprintf(
			"SELECT created_at, destination_addr FROM `%s` WHERE message_id = ? LIMIT 1",
			tableName,
		)

		var createdAt time.Time
		var destAddr string
		err = bean.DB.QueryRow(query, messageID).Scan(&createdAt, &destAddr)
		if err != nil {
			continue // 没找到，试下一张表
		}

		return &QuerySubmitSMResult{
			Found:           true,
			CreatedAt:       createdAt,
			DestinationAddr: destAddr,
		}, nil
	}

	// 两张表都没找到
	return &QuerySubmitSMResult{Found: false}, nil
}

// ReplayRecord 从数据库查询出的 SubmitSM 记录（用于重发 DeliverSM）
type ReplayRecord struct {
	ID                 int64
	SequenceNumber     uint32
	ServiceType        string
	SourceAddrTon      byte
	SourceAddrNpi      byte
	SourceAddr         string
	DestAddrTon        byte
	DestAddrNpi        byte
	DestinationAddr    string
	EsmClass           byte
	ProtocolID         byte
	PriorityFlag       byte
	RegisteredDelivery byte
	ReplaceIfPresent   byte
	DataCoding         byte
	SmLength           int
	ShortMessage       string
	SMEUsername        string
	MessageID          string
	TLVsJSON           sql.NullString
	CreatedAt          time.Time // 原始提交时间，用于 Replay 生成回执时间
}

// QuerySubmitSMByIDRange 按ID范围查询指定表中的 SubmitSM 记录（用于重发 DeliverSM）
func QuerySubmitSMByIDRange(tableName string, startID, endID int64) ([]ReplayRecord, error) {
	query := fmt.Sprintf(
		"SELECT id, sequence_number, service_type, source_addr_ton, source_addr_npi, source_addr, "+
			"dest_addr_ton, dest_addr_npi, destination_addr, esm_class, protocol_id, priority_flag, "+
			"registered_delivery, replace_if_present, data_coding, sm_length, short_message, "+
			"sme_username, message_id, tlvs, created_at FROM `%s` WHERE id BETWEEN ? AND ? ORDER BY id",
		tableName,
	)

	rows, err := bean.DB.QueryContext(context.Background(), query, startID, endID)
	if err != nil {
		return nil, fmt.Errorf("query %s failed: %w", tableName, err)
	}
	defer rows.Close()

	var records []ReplayRecord
	for rows.Next() {
		var r ReplayRecord
		err := rows.Scan(
			&r.ID, &r.SequenceNumber, &r.ServiceType, &r.SourceAddrTon, &r.SourceAddrNpi,
			&r.SourceAddr, &r.DestAddrTon, &r.DestAddrNpi, &r.DestinationAddr,
			&r.EsmClass, &r.ProtocolID, &r.PriorityFlag, &r.RegisteredDelivery,
			&r.ReplaceIfPresent, &r.DataCoding, &r.SmLength, &r.ShortMessage,
			&r.SMEUsername, &r.MessageID, &r.TLVsJSON, &r.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("scan row failed: %w", err)
		}
		records = append(records, r)
	}
	return records, rows.Err()
}

// ListSubmitSMTables 列出数据库中所有 submit_sm_ 前缀的表
func ListSubmitSMTables() ([]string, error) {
	rows, err := bean.DB.QueryContext(
		context.Background(),
		"SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name LIKE 'submit_sm%' ORDER BY table_name",
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		tables = append(tables, name)
	}
	return tables, rows.Err()
}
