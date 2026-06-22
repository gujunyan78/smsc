package core

import (
	"bufio"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

// textList 是一个通用的、可热重载的文本清单管理器。
// 它被 route.txt(国家区号前缀)和 mocklist.txt(模拟号码)复用。
//
// 文件格式约定:
//   - 每行一个条目
//   - 自动去除行首尾空白
//   - 自动去除逗号(允许 "86,1,852" 或 "86," 这类写法)
//   - 空行与以 '#' 开头的行视为注释/忽略
//   - 加载时对每个条目做号码归一化(去 '+' 和开头 '00')，保证与
//     运行期 destination_addr 归一化后比较一致
type textList struct {
	mu      sync.RWMutex
	entries map[string]struct{} // 归一化后的条目集合
	path    string
	name    string // 日志标识, 如 "route" / "mocklist"
	lastMod time.Time
	loaded  bool // 是否成功加载过至少一次
}

// newTextList 创建一个清单管理器(不立即加载)。
func newTextList(path, name string) *textList {
	return &textList{
		path:    path,
		name:    name,
		entries: make(map[string]struct{}),
	}
}

// Load 读取文件并替换内存中的条目集合。
// 文件缺失时视为空清单(不报错，返回 nil，仅记 WARN)。
func (t *textList) Load() error {
	f, err := os.Open(t.path)
	if err != nil {
		// 文件缺失: 视为空清单(fail-open，运行期可由热重载补载)
		if os.IsNotExist(err) {
			t.mu.Lock()
			t.entries = make(map[string]struct{})
			t.loaded = true
			t.mu.Unlock()
			log.Printf("[%s] file not found %s, treating as empty list", t.name, t.path)
			return nil
		}
		return err
	}
	defer f.Close()

	next := make(map[string]struct{})
	scanner := bufio.NewScanner(f)
	// 允许单行较长(支持超长号码列表场景)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	for scanner.Scan() {
		line := scanner.Text()
		// 去空白
		line = strings.TrimSpace(line)
		// 跳过空行/注释
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// 去逗号(允许 "86," 或 "86,1,852" 这类写法)
		line = strings.ReplaceAll(line, ",", "")
		if line == "" {
			continue
		}
		// 归一化(去 '+' 和开头 '00')
		line = normalizeAddr(line)
		next[line] = struct{}{}
	}
	if err := scanner.Err(); err != nil {
		return err
	}

	// 原子替换
	t.mu.Lock()
	t.entries = next
	t.loaded = true
	t.mu.Unlock()

	log.Printf("[%s] loaded %d entries from %s", t.name, len(next), t.path)
	return nil
}

// reloadIfChanged 检查文件 mtime，变化时重新加载。
func (t *textList) reloadIfChanged() {
	fi, err := os.Stat(t.path)
	if err != nil {
		// 文件缺失: 不动现有内存表(避免误清空)，仅首次缺失时 Load 已处理
		return
	}
	if !fi.ModTime().Equal(t.lastMod) {
		if err := t.Load(); err != nil {
			log.Printf("[%s] reload failed: %v", t.name, err)
			return
		}
		t.mu.Lock()
		t.lastMod = fi.ModTime()
		t.mu.Unlock()
		log.Printf("[%s] reloaded, mtime=%s", t.name, fi.ModTime().Format(time.RFC3339))
	}
}

// StartReload 启动后台 goroutine，定期检查并热重载。
func (t *textList) StartReload(interval time.Duration) {
	// 启动时立即加载一次
	if err := t.Load(); err != nil {
		log.Printf("[%s] initial load failed: %v", t.name, err)
	}
	if fi, err := os.Stat(t.path); err == nil {
		t.mu.Lock()
		t.lastMod = fi.ModTime()
		t.mu.Unlock()
	}

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for range ticker.C {
			t.reloadIfChanged()
		}
	}()
}

// Contains 判断(归一化后的)号码是否在清单中。
func (t *textList) Contains(addr string) bool {
	norm := normalizeAddr(addr)
	t.mu.RLock()
	_, ok := t.entries[norm]
	t.mu.RUnlock()
	return ok
}

// Size 返回当前条目数(主要供测试/日志用)。
func (t *textList) Size() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.entries)
}

// ===== 号码归一化 =====

// normalizeAddr 去除号码开头的 '+' 或 '00' 国际前缀，
// 使 destination_addr 与清单条目可以一致比较。
//
// 例: "+8613800138000" / "008613800138000" / "8613800138000" 均归一化为 "8613800138000"
func normalizeAddr(addr string) string {
	addr = strings.TrimSpace(addr)
	for {
		switch {
		case strings.HasPrefix(addr, "+"):
			addr = addr[1:]
		case strings.HasPrefix(addr, "00"):
			addr = addr[2:]
		default:
			return addr
		}
	}
}

// ===== RouteChecker: route.txt 高层封装 =====

// RouteChecker 封装 route.txt 的前缀白名单匹配。
// 与 mocklist(精确匹配)不同，route 对 destination_addr 归一化后，
// 判断是否以清单中任一前缀开头。
type RouteChecker struct {
	prefixes *textList
}

// NewRouteChecker 创建路由检查器(不立即加载)。
func NewRouteChecker(path string) *RouteChecker {
	return &RouteChecker{prefixes: newTextList(path, "route")}
}

// StartReload 启动加载与热重载。
func (r *RouteChecker) StartReload(interval time.Duration) {
	r.prefixes.StartReload(interval)
}

// Allowed 判断目标号码是否被允许(命中任一前缀)。
//
// fail-closed 策略: 当 route.txt 缺失或为空(从未成功加载到条目)时，
// 返回 false(拒绝所有)，避免误放行不可路由的号码。
func (r *RouteChecker) Allowed(destAddr string) bool {
	r.prefixes.mu.RLock()
	entries := r.prefixes.entries
	loaded := r.prefixes.loaded
	r.prefixes.mu.RUnlock()

	// 未加载或为空 → 拒绝(fail-closed)
	if !loaded || len(entries) == 0 {
		return false
	}

	norm := normalizeAddr(destAddr)
	if norm == "" {
		return false
	}

	r.prefixes.mu.RLock()
	defer r.prefixes.mu.RUnlock()
	for p := range r.prefixes.entries {
		if p != "" && strings.HasPrefix(norm, p) {
			return true
		}
	}
	return false
}

// ===== MockList: mocklist.txt 封装 =====

// NewMockList 创建模拟号码清单(精确匹配，不立即加载)。
func NewMockList(path string) *textList {
	return newTextList(path, "mocklist")
}

// ===== 全局变量(在 smpps.go 中初始化) =====

var (
	GlobalRouteChecker *RouteChecker
	GlobalMockList     *textList
)
