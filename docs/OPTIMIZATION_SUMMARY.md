# SMSC 性能优化 - 执行摘要

## 一、核心问题

当前 SMSC 服务端的**理论最大 TPS 约为 100-200**，主要受限于：

### 🔴 致命瓶颈（必须解决）

1. **同步数据库写入** - 每条消息阻塞等待数据库写入完成
   - 位置：`Session.go:236` - `SaveSubmitSM(pdu)`
   - 影响：**单连接 TPS 被限制在 1/数据库延迟**
   - 数据库延迟 5ms → 最大 200 TPS
   - 数据库延迟 50ms → 最大 20 TPS

2. **DLR 单线程处理** - 所有送达报告串行处理，每个等待 10 秒
   - 位置：`deliver.go:37` - `DevliverProcess.Start()`
   - 影响：**DLR 吞吐约 0.1/s**，Channel 很快填满导致系统阻塞
   - 当 TPS > 100 时，系统在 10 秒内完全阻塞

---

## 二、优化方案优先级

### 🚀 P0 - 立即实施（1-2 周）

#### 方案 1：批量异步数据库写入

**改动点：**
- 创建 `AsyncDBWriter` 结构，使用 channel 缓冲消息
- 每 50ms 或积累 100 条消息时，批量写入数据库
- `Session.Run()` 中将 `SaveSubmitSM(pdu)` 改为异步 `asyncWriter.Submit(pdu)`

**效果：**
- TPS 提升 **5-10 倍**（500-2000 TPS）
- 数据库操作次数减少 **50-100 倍**

**风险：**
- 程序崩溃时可能丢失缓冲区中的消息（需要 WAL 持久化）

---

#### 方案 2：DLR Worker Pool

**改动点：**
- 将 `DevliverProcess.Start()` 改为多 worker 并行处理
- 每个 worker 从 channel 取任务，独立等待和发送
- 设置 worker 数量为 50-100

**效果：**
- DLR 吞吐从 **0.1/s** 提升到 **5-10/s**
- 消除 Channel 阻塞问题

**风险：**
- 增加 goroutine 数量（每个约 2KB 内存）

---

#### 方案 3：数据库连接池优化

**改动点：**
```go
db.SetMaxOpenConns(100)
db.SetMaxIdleConns(50)
db.SetConnMaxLifetime(time.Hour)
```

**效果：**
- TPS 提升 **20-30%**

---

### 📊 预期结果（P0 完成后）

| 指标 | 当前 | 优化后 | 提升 |
|------|------|--------|------|
| TPS | 100-200 | 1000-2000 | **5-10x** |
| 数据库 QPS | 100-200 | 10-20 | **10x 减少** |
| DLR 处理能力 | 0.1/s | 5-10/s | **50-100x** |
| P95 响应延迟 | 50-100ms | 5-10ms | **5-10x 更快** |

---

## 三、实施计划

### 第 1 周：批量数据库写入

**任务：**
1. 实现 `AsyncDBWriter` 结构（`core/async_db_writer.go`）
2. 修改 `Session.Run()` 调用异步写入
3. 添加配置参数（batch_size, flush_interval）
4. 实现优雅关闭（flush 剩余数据）

**测试：**
- 单元测试：批量写入逻辑
- 集成测试：1000 TPS 压测
- 验证数据一致性

---

### 第 2 周：DLR Worker Pool

**任务：**
1. 实现 `DLRWorkerPool` 结构（`core/dlr_worker_pool.go`）
2. 替换 `DevliverProcess.Start()` 为 worker pool
3. 添加配置参数（worker_count）
4. 监控 goroutine 数量

**测试：**
- 压测：同时发送 1000 条需要 DLR 的消息
- 验证 DLR 及时发送（不阻塞）
- 监控内存使用

---

### 第 3 周：连接池优化 + 压测

**任务：**
1. 调整数据库连接池参数
2. 全面压力测试（多客户端并发）
3. 性能监控和调优

**测试：**
- 10 个客户端，每个 100 TPS
- 持续 10 分钟
- 监控 CPU、内存、数据库负载

---

## 四、快速实施代码框架

### 框架 1：AsyncDBWriter

```go
// core/async_db_writer.go
package core

type AsyncDBWriter struct {
    buffer chan *SubmitSMPDU
    batchSize int
    flushInterval time.Duration
    db *sql.DB
    wg sync.WaitGroup
}

func NewAsyncDBWriter(db *sql.DB, batchSize int, flushInterval time.Duration) *AsyncDBWriter {
    w := &AsyncDBWriter{
        buffer: make(chan *SubmitSMPDU, 10000),
        batchSize: batchSize,
        flushInterval: flushInterval,
        db: db,
    }
    w.wg.Add(1)
    go w.worker()
    return w
}

func (w *AsyncDBWriter) Submit(pdu *SubmitSMPDU) error {
    select {
    case w.buffer <- pdu:
        return nil
    default:
        return errors.New("buffer full")
    }
}

func (w *AsyncDBWriter) worker() {
    defer w.wg.Done()
    batch := make([]*SubmitSMPDU, 0, w.batchSize)
    ticker := time.NewTicker(w.flushInterval)
    defer ticker.Stop()
    
    for {
        select {
        case pdu, ok := <-w.buffer:
            if !ok {
                w.flushBatch(batch)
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
        }
    }
}

func (w *AsyncDBWriter) flushBatch(batch []*SubmitSMPDU) {
    if len(batch) == 0 {
        return
    }
    
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    
    tx, err := w.db.BeginTx(ctx, nil)
    if err != nil {
        log.Printf("[ERROR] begin transaction failed: %v", err)
        return
    }
    
    stmt, err := tx.PrepareContext(ctx, `
        INSERT INTO submit_sm (...) VALUES (?, ?, ...)
    `)
    if err != nil {
        tx.Rollback()
        log.Printf("[ERROR] prepare statement failed: %v", err)
        return
    }
    defer stmt.Close()
    
    for _, pdu := range batch {
        _, err := stmt.ExecContext(ctx, /* parameters */)
        if err != nil {
            log.Printf("[ERROR] insert failed: %v", err)
            // 继续处理其他消息
        }
    }
    
    if err := tx.Commit(); err != nil {
        log.Printf("[ERROR] commit transaction failed: %v", err)
    } else {
        log.Printf("[DEBUG] flushed %d messages to database", len(batch))
    }
}

func (w *AsyncDBWriter) Close() {
    close(w.buffer)
    w.wg.Wait()
}
```

---

### 框架 2：DLRWorkerPool

```go
// core/dlr_worker_pool.go
package core

type DLRWorkerPool struct {
    tasks chan DeliveryTask
    workerCount int
    wg sync.WaitGroup
}

func NewDLRWorkerPool(workerCount int, bufferSize int) *DLRWorkerPool {
    pool := &DLRWorkerPool{
        tasks: make(chan DeliveryTask, bufferSize),
        workerCount: workerCount,
    }
    
    for i := 0; i < workerCount; i++ {
        pool.wg.Add(1)
        go pool.worker(i)
    }
    
    return pool
}

func (p *DLRWorkerPool) Submit(task DeliveryTask) {
    p.tasks <- task
}

func (p *DLRWorkerPool) worker(id int) {
    defer p.wg.Done()
    
    for task := range p.tasks {
        // 等待到指定执行时间
        waitDuration := time.Until(task.ExecTime)
        if waitDuration > 0 {
            time.Sleep(waitDuration)
        }
        
        // 发送 DLR
        sessions := Manager.GetSessionsBySystemID(task.Systemid)
        if len(sessions) == 0 {
            log.Printf("[WARN] no session found for SystemID: %s", task.Systemid)
            continue
        }
        
        selectedSession := sessions[0]
        err := WritePDU(selectedSession.Conn, &task.Deliver)
        if err != nil {
            log.Printf("[ERROR] worker %d failed to send DLR: %v", id, err)
        } else {
            log.Printf("[DEBUG] worker %d sent DLR for SystemID: %s", id, task.Systemid)
        }
    }
}

func (p *DLRWorkerPool) Close() {
    close(p.tasks)
    p.wg.Wait()
}
```

---

### 修改点：Session.go

```go
// 在 Session.go 顶部添加全局变量
var asyncWriter *AsyncDBWriter

// 在 main.go 中初始化
func main() {
    // ... 现有代码
    asyncWriter = core.NewAsyncDBWriter(bean.DB, 100, 50*time.Millisecond)
    defer asyncWriter.Close()
    
    // 替换 DevliverManager
    core.DevliverManager = core.NewDLRWorkerPool(50, 10000)
    defer core.DevliverManager.Close()
    
    // ... 现有代码
}

// 在 Session.Run() 的 SubmitSM 处理中
case SubmitSM:
    // ... 现有代码
    
    // 改为异步写入
    if err := asyncWriter.Submit(pdu); err != nil {
        log.Printf("[ERROR] async submit failed: %v", err)
    }
    
    // 立即返回响应（不等待数据库写入）
    resp := NewSubmitSMRespPDU(pdu.GetSequenceNumber(), ESME_ROK, messageid)
    if err := WritePDU(m.Conn, resp); err != nil {
        log.Printf("Error sending SubmitSMResp: %v", err)
    }
    
    // DLR 处理不变
    if pdu.RegisteredDelivery != 0x00 {
        Deliversmpdu := ConvertToDeliverySM(pdu, DELIVRD, messageid)
        DevliverManager.Submit(DeliveryTask{
            Deliver: *Deliversmpdu,
            Systemid: m.UserName,
            ExecTime: time.Now().Add(10 * time.Second),
        })
    }
```

---

## 五、验收标准

### 功能验收
- ✅ 所有消息正确保存到数据库
- ✅ SubmitSMResp 及时返回（<10ms）
- ✅ DLR 在 10-12 秒内发送
- ✅ 无消息丢失（对比发送和数据库记录数）

### 性能验收
- ✅ 单客户端 TPS ≥ 500
- ✅ 10 客户端并发 TPS ≥ 1000
- ✅ P95 响应延迟 < 10ms
- ✅ CPU 使用率 < 70%
- ✅ 内存使用 < 2GB

### 稳定性验收
- ✅ 持续运行 1 小时无崩溃
- ✅ 优雅关闭不丢失数据
- ✅ 数据库重启后自动恢复

---

## 六、监控指标

在实施后，需要监控以下指标：

```go
// 添加 Prometheus metrics
var (
    submitCounter = prometheus.NewCounter(prometheus.CounterOpts{
        Name: "smsc_submit_total",
        Help: "Total number of SubmitSM received",
    })
    
    dbBatchSize = prometheus.NewHistogram(prometheus.HistogramOpts{
        Name: "smsc_db_batch_size",
        Help: "Database batch size",
        Buckets: []float64{10, 50, 100, 200, 500},
    })
    
    dlrLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
        Name: "smsc_dlr_latency_seconds",
        Help: "DLR send latency",
        Buckets: []float64{10, 11, 12, 13, 15, 20},
    })
    
    responseLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
        Name: "smsc_response_latency_ms",
        Help: "SubmitSMResp latency",
        Buckets: []float64{1, 5, 10, 20, 50, 100},
    })
)
```

---

## 七、回滚方案

如果优化后出现问题，快速回滚：

1. **保留旧代码分支**：`git checkout -b pre-optimization`
2. **配置开关**：通过配置文件控制是否启用优化
   ```json
   {
     "enable_async_db": true,
     "enable_worker_pool": true,
     "batch_size": 100,
     "worker_count": 50
   }
   ```
3. **逐步上线**：先在测试环境验证，再灰度到生产环境

---

## 八、联系与支持

如有问题，请参考：
- 详细分析文档：`docs/PERFORMANCE_ANALYSIS.md`
- 代码位置：
  - `core/Session.go:236` - 数据库写入点
  - `core/deliver.go:37` - DLR 处理点
  - `core/submit.go:457` - SaveSubmitSM 函数

---

**文档版本：** v1.0  
**更新时间：** 2026-06-03  
**预计实施周期：** 2-3 周  
**预期 TPS 提升：** 5-10 倍（100-200 → 1000-2000）
