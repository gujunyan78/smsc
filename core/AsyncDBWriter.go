package core

import (
	"context"
	"log"
	"smsc/bean"
	"sync"
	"time"
)

// AsyncDBWriter 异步批量数据库写入器
type AsyncDBWriter struct {
	buffer        chan *SubmitSMPDU
	batchSize     int
	flushInterval time.Duration
	wg            sync.WaitGroup
	closeChan     chan struct{}
}

// NewAsyncDBWriter 创建异步数据库写入器
func NewAsyncDBWriter(batchSize int, flushInterval time.Duration) *AsyncDBWriter {
	w := &AsyncDBWriter{
		buffer:        make(chan *SubmitSMPDU, 10000),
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

// flushBatch 批量写入数据库
func (w *AsyncDBWriter) flushBatch(batch []*SubmitSMPDU) {
	if len(batch) == 0 {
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
		// 失败时降级为逐条插入
		w.fallbackInsert(batch)
		return
	}

	// 准备 prepared statement
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO submit_sm (
			sequence_number, service_type, source_addr_ton, source_addr_npi, source_addr,
			dest_addr_ton, dest_addr_npi, destination_addr, esm_class, protocol_id,
			priority_flag, schedule_delivery_time, validity_period, registered_delivery,
			replace_if_present, data_coding, sm_default_msg_id, sm_length, short_message,
			message_payload, sar_msg_ref_num, sar_total_segments, sar_segment_seqnum,
			tlvs, sme_username, message_id, next_smsc_system_id, created_at, next_seqid
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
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
		// 提交失败时降级为逐条插入
		w.fallbackInsert(batch)
		return
	}

	elapsed := time.Since(startTime)
	// 只在批量较大或耗时较长时输出日志
	if len(batch) >= 50 || elapsed > 100*time.Millisecond {
		log.Printf("[INFO] DB batch: %d msgs in %v (%.0f msg/s)",
			successCount, elapsed, float64(successCount)/elapsed.Seconds())
	}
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

// ErrWriterClosed 写入器已关闭错误
var ErrWriterClosed = &WriterClosedError{}

type WriterClosedError struct{}

func (e *WriterClosedError) Error() string {
	return "async writer is closed"
}
