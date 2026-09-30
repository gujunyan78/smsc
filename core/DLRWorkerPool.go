package core

import (
	"log"
	"sync"
	"time"
)

// DLRWorkerPool DLR 并行处理工作池
type DLRWorkerPool struct {
	tasks       chan DeliveryTask
	workerCount int
	wg          sync.WaitGroup
}

// NewDLRWorkerPool 创建 DLR 工作池
func NewDLRWorkerPool(workerCount int, bufferSize int) *DLRWorkerPool {
	pool := &DLRWorkerPool{
		tasks:       make(chan DeliveryTask, bufferSize),
		workerCount: workerCount,
	}

	// 启动 worker goroutines
	for i := 0; i < workerCount; i++ {
		pool.wg.Add(1)
		go pool.worker(i)
	}

	return pool
}

// PutDevliverTask 提交 DLR 任务（兼容原有接口）
func (p *DLRWorkerPool) PutDevliverTask(sessionID, systemid string, pdu DeliverSMPDU) {
	task := DeliveryTask{
		Deliver:   pdu,
		SessionID: sessionID,
		Systemid:  systemid,
		ExecTime:  time.Now().Add(30 * time.Second),
		Status:    ParseDLRStatusFromReceipt(string(pdu.ShortMessage)),
	}

	select {
	case p.tasks <- task:
		// 静默提交，不输出日志
	default:
		GlobalDLRStats.RecordDLRDrop()
		log.Printf("[ERROR] DLR queue full, dropping task for SystemID: %s", systemid)
	}
}

// Submit 提交 DLR 任务（新接口）
func (p *DLRWorkerPool) Submit(task DeliveryTask) {
	select {
	case p.tasks <- task:
	default:
		GlobalDLRStats.RecordDLRDrop()
		log.Printf("[ERROR] DLR task queue full, dropping task for SystemID: %s", task.Systemid)
	}
}

// worker 工作 goroutine
func (p *DLRWorkerPool) worker(id int) {
	defer p.wg.Done()

	for task := range p.tasks {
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
			case p.tasks <- task:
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
			case p.tasks <- task:
			default:
				GlobalDLRStats.RecordDLRDrop()
			}
		} else {
			GlobalDLRStats.RecordDLR(task.Status)
		}
	}
}

// Start 启动处理（兼容原有接口，实际在 NewDLRWorkerPool 时已启动）
func (p *DLRWorkerPool) Start() {
}

// Close 关闭工作池
func (p *DLRWorkerPool) Close() {
	close(p.tasks)
	p.wg.Wait()
}

// QueueLen 返回当前队列中待处理任务数
func (p *DLRWorkerPool) QueueLen() int {
	return len(p.tasks)
}

// QueueCap 返回队列容量
func (p *DLRWorkerPool) QueueCap() int {
	return cap(p.tasks)
}
