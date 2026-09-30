package core

import (
	"context"
	"fmt"
	"log"
	"smsc/bean"
	"sync"
	"time"
)

// AsyncDBWriter 异步批量数据库写入器
// 表名按日期分表: submit_sm_MMDD，写入前自动创建不存在的表
type AsyncDBWriter struct {
	buffer        chan *SubmitSMPDU
	batchSize     int
	flushInterval time.Duration
	wg            sync.WaitGroup
	closeChan     chan struct{}

	// 当前已确认存在的表名缓存，避免每次写入都查表
	currentTable string
	tableMu      sync.Mutex
}

// NewAsyncDBWriter 创建异步数据库写入器
func NewAsyncDBWriter(bufferSize int, batchSize int, flushInterval time.Duration) *AsyncDBWriter {
	w := &AsyncDBWriter{
		buffer:        make(chan *SubmitSMPDU, bufferSize),
		batchSize:     batchSize,
		flushInterval: flushInterval,
		closeChan:     make(chan struct{}),
	}
	w.wg.Add(1)
	go w.worker()
	return w
}

// Submit 提交消息到异步写入队列
func (w *AsyncDBWriter) Submit(pdu *SubmitSMPDU) error {
	select {
	case w.buffer <- pdu:
		return nil
	case <-w.closeChan:
		return ErrWriterClosed
	default:
		// buffer 满时，降级为同步写入（保证不丢消息）
		log.Printf("[WARN] async buffer full, fallback to sync write")
		return SaveSubmitSM(pdu)
	}
}

// BufferLen 返回当前缓冲区中待写入消息数
func (w *AsyncDBWriter) BufferLen() int {
	return len(w.buffer)
}

// BufferCap 返回缓冲区容量
func (w *AsyncDBWriter) BufferCap() int {
	return cap(w.buffer)
}

// worker 后台批量写入 goroutine
func (w *AsyncDBWriter) worker() {
	defer w.wg.Done()

	batch := make([]*SubmitSMPDU, 0, w.batchSize)
	ticker := time.NewTicker(w.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case pdu, ok := <-w.buffer:
			if !ok {
				// channel 已关闭，flush 剩余数据
				if len(batch) > 0 {
					w.flushBatch(batch)
				}
				return
			}

			batch = append(batch, pdu)
			if len(batch) >= w.batchSize {
				w.flushBatch(batch)
				batch = batch[:0]
			}

		case <-ticker.C:
			if len(batch) > 0 {
				w.flushBatch(batch)
				batch = batch[:0]
			}

		case <-w.closeChan:
			// 优雅关闭：flush 剩余数据
			if len(batch) > 0 {
				w.flushBatch(batch)
			}
			return
		}
	}
}

// flushBatch 批量写入数据库（按日期分表）
func (w *AsyncDBWriter) flushBatch(batch []*SubmitSMPDU) {
	if len(batch) == 0 {
		return
	}

	// 确保当日表存在
	tableName := dailyTableName()
	if err := w.ensureTable(tableName); err != nil {
		log.Printf("[ERROR] ensure table %s failed: %v", tableName, err)
		w.fallbackInsert(batch)
		return
	}

	startTime := time.Now()
	successCount := 0

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 使用事务批量插入
	tx, err := bean.DB.BeginTx(ctx, nil)
	if err != nil {
		log.Printf("[ERROR] begin transaction failed: %v", err)
		w.fallbackInsert(batch)
		return
	}

	// 准备 prepared statement（使用动态表名）
	sql := fmt.Sprintf(`
		INSERT INTO %s (
			sequence_number, service_type, source_addr_ton, source_addr_npi, source_addr,
			dest_addr_ton, dest_addr_npi, destination_addr, esm_class, protocol_id,
			priority_flag, schedule_delivery_time, validity_period, registered_delivery,
			replace_if_present, data_coding, sm_default_msg_id, sm_length, short_message,
			message_payload, sar_msg_ref_num, sar_total_segments, sar_segment_seqnum,
			tlvs, sme_username, message_id, next_smsc_system_id, created_at, next_seqid
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, tableName)

	stmt, err := tx.PrepareContext(ctx, sql)
	if err != nil {
		tx.Rollback()
		log.Printf("[ERROR] prepare statement failed: %v", err)
		w.fallbackInsert(batch)
		return
	}
	defer stmt.Close()

	// 批量执行插入
	for _, pdu := range batch {
		// 将 TLVs 转换为 JSON
		tlvsJSON, err := encodeTLVsToJSON(pdu.TLVs)
		if err != nil {
			log.Printf("[ERROR] encode TLVs failed: %v", err)
			continue
		}

		// 处理空时间字段
		scheduleTime := pdu.ScheduleDeliveryTime
		if scheduleTime == "" {
			scheduleTime = "000000000000000+"
		}
		validityPeriod := pdu.ValidityPeriod
		if validityPeriod == "" {
			validityPeriod = "000000000000000+"
		}

		_, err = stmt.ExecContext(ctx,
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
			scheduleTime,
			validityPeriod,
			pdu.RegisteredDelivery,
			pdu.ReplaceIfPresent,
			pdu.DataCoding,
			pdu.SmDefaultMsgID,
			len(pdu.ShortMessage),
			string(pdu.ShortMessage),
			pdu.MessagePayload,
			pdu.SarMsgRefNum,
			pdu.SarTotalSegments,
			pdu.SarSegmentSeqnum,
			tlvsJSON,
			pdu.SMEUsername,
			pdu.MessageID,
			pdu.NextSMSCSystemID,
			time.Now(),
			pdu.NextSeqid,
		)

		if err != nil {
			log.Printf("[ERROR] insert failed for MessageID %s: %v", pdu.MessageID, err)
		} else {
			successCount++
		}
	}

	// 提交事务
	if err := tx.Commit(); err != nil {
		log.Printf("[ERROR] commit transaction failed: %v", err)
		w.fallbackInsert(batch)
		return
	}

	elapsed := time.Since(startTime)
	// 只在批量较大或耗时较长时输出日志
	if len(batch) >= 50 || elapsed > 100*time.Millisecond {
		log.Printf("[INFO] DB batch: %d msgs into %s in %v (%.0f msg/s)",
			successCount, tableName, elapsed, float64(successCount)/elapsed.Seconds())
	}
}

// ensureTable 确保表存在，不存在则基于 submit_sm 模板创建
func (w *AsyncDBWriter) ensureTable(tableName string) error {
	w.tableMu.Lock()
	defer w.tableMu.Unlock()

	// 如果缓存的表名相同，说明已经确认过存在，跳过检查
	if w.currentTable == tableName {
		return nil
	}

	// 检查表是否存在
	var count int
	err := bean.DB.QueryRow(
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
		tableName,
	).Scan(&count)
	if err != nil {
		return fmt.Errorf("check table existence failed: %v", err)
	}

	if count == 0 {
		// 表不存在，基于 submit_sm 模板创建
		createSQL := fmt.Sprintf("CREATE TABLE `%s` LIKE `submit_sm`", tableName)
		if _, err := bean.DB.Exec(createSQL); err != nil {
			return fmt.Errorf("create table %s failed: %v", tableName, err)
		}
		log.Printf("[INFO] Created table %s from submit_sm template", tableName)
	}

	w.currentTable = tableName
	return nil
}

// fallbackInsert 降级为逐条插入（当批量插入失败时）
func (w *AsyncDBWriter) fallbackInsert(batch []*SubmitSMPDU) {
	log.Printf("[WARN] fallback to individual insert for %d messages", len(batch))
	for _, pdu := range batch {
		if err := SaveSubmitSM(pdu); err != nil {
			log.Printf("[ERROR] fallback insert failed for MessageID %s: %v", pdu.MessageID, err)
		}
	}
}

// Close 优雅关闭写入器
func (w *AsyncDBWriter) Close() {
	close(w.closeChan)
	close(w.buffer)
	w.wg.Wait()
}

// ===== 公用函数 =====

// dailyTableName 返回当天的分表名称，格式: submit_sm_MMDD
func dailyTableName() string {
	now := time.Now()
	return fmt.Sprintf("submit_sm_%02d%02d", now.Month(), now.Day())
}

// EnsureDailyTable 公开的外部调用入口，确保当日表存在
func EnsureDailyTable() error {
	tableName := dailyTableName()
	var count int
	err := bean.DB.QueryRow(
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
		tableName,
	).Scan(&count)
	if err != nil {
		return fmt.Errorf("check table %s failed: %v", tableName, err)
	}
	if count == 0 {
		createSQL := fmt.Sprintf("CREATE TABLE `%s` LIKE `submit_sm`", tableName)
		if _, err := bean.DB.Exec(createSQL); err != nil {
			return fmt.Errorf("create table %s failed: %v", tableName, err)
		}
		log.Printf("[INFO] Created table %s from submit_sm template", tableName)
	}
	return nil
}

// ErrWriterClosed 写入器已关闭错误
var ErrWriterClosed = &WriterClosedError{}

type WriterClosedError struct{}

func (e *WriterClosedError) Error() string {
	return "async writer is closed"
}
