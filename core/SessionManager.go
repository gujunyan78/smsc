package core

import (
	"fmt"
	"sync"
	"time"
)

var Manager *SessionManager

type SessionManager struct {
	sessions map[string]*Session // key为sessionID
	lock     sync.RWMutex
}

// NewSessionManager 创建新的会话管理器
func NewSessionManager() *SessionManager {
	return &SessionManager{
		sessions: make(map[string]*Session),
	}
}

// AddSession 添加新会话
func (sm *SessionManager) AddSession(session *Session) error {
	sm.lock.Lock()
	defer sm.lock.Unlock()

	if _, exists := sm.sessions[session.ID]; exists {
		return fmt.Errorf("session ID %s already exists", session.ID)
	}

	session.BindTime = time.Now()
	session.LastActivity = time.Now()
	sm.sessions[session.ID] = session

	return nil
}

// RemoveSession 移除会话
func (sm *SessionManager) RemoveSession(sessionID string) {
	sm.lock.Lock()
	defer sm.lock.Unlock()

	delete(sm.sessions, sessionID)
}

// GetSession 获取会话
func (sm *SessionManager) GetSession(sessionID string) (*Session, bool) {
	sm.lock.RLock()
	defer sm.lock.RUnlock()

	session, exists := sm.sessions[sessionID]
	return session, exists
}

// UpdateActivity 更新会话活动时间
func (sm *SessionManager) UpdateActivity(sessionID string) {
	sm.lock.Lock()
	defer sm.lock.Unlock()

	if session, exists := sm.sessions[sessionID]; exists {
		session.LastActivity = time.Now()
	}
}

// GetSessionsBySystemID 获取特定SystemID的所有会话
func (sm *SessionManager) GetSessionsBySystemID(systemID string) []*Session {
	sm.lock.RLock()
	defer sm.lock.RUnlock()

	var result []*Session
	for _, session := range sm.sessions {
		if session.UserName == systemID {
			result = append(result, session)
		}
	}
	return result
}

// GetActiveSessions 获取活跃会话(最近X分钟内有活动)
func (sm *SessionManager) GetActiveSessions(minutes int) []*Session {
	sm.lock.RLock()
	defer sm.lock.RUnlock()

	var result []*Session
	threshold := time.Now().Add(-time.Duration(minutes) * time.Minute)

	for _, session := range sm.sessions {
		if session.LastActivity.After(threshold) {
			result = append(result, session)
		}
	}
	return result
}

// CountSessionsByType 统计各类型会话数量
func (sm *SessionManager) CountSessionsByType() map[string]int {
	sm.lock.RLock()
	defer sm.lock.RUnlock()

	counts := make(map[string]int)
	for _, session := range sm.sessions {
		counts[session.ConnectionType]++
	}
	return counts
}

// CheckInactiveSessions 检查不活跃会话
func (sm *SessionManager) CheckInactiveSessions(timeout time.Duration) []string {
	sm.lock.Lock()
	defer sm.lock.Unlock()

	var inactive []string
	now := time.Now()

	for id, session := range sm.sessions {
		if now.Sub(session.LastActivity) > timeout {
			inactive = append(inactive, id)
		}
	}
	return inactive
}

// CleanupInactiveSessions 清理不活跃会话
func (sm *SessionManager) CleanupInactiveSessions(timeout time.Duration) int {
	sm.lock.Lock()
	defer sm.lock.Unlock()

	now := time.Now()
	count := 0
	for id, session := range sm.sessions {
		if now.Sub(session.LastActivity) > timeout {
			delete(sm.sessions, id)
			count++
		}
	}
	return count
}

// GetAllSessions 返回所有会话的摘要信息（用于仪表盘展示）
func (sm *SessionManager) GetAllSessions() []SessionInfo {
	sm.lock.RLock()
	defer sm.lock.RUnlock()

	result := make([]SessionInfo, 0, len(sm.sessions))
	for _, s := range sm.sessions {
		bindTypeStr := "UNKNOWN"
		switch s.BindType {
		case 0:
			bindTypeStr = "TX"
		case 1:
			bindTypeStr = "RX"
		case 2:
			bindTypeStr = "TRX"
		}
		result = append(result, SessionInfo{
			SessionID:    s.ID,
			SystemID:     s.UserName,
			BindType:     bindTypeStr,
			RemoteAddr:   s.RemoteAddr,
			BindTime:     s.BindTime.Format("2006-01-02 15:04:05"),
			LastActivity: s.LastActivity.Format("2006-01-02 15:04:05"),
			Active:       s.Active,
		})
	}
	return result
}

// SessionInfo 会话摘要信息（用于仪表盘）
type SessionInfo struct {
	SessionID    string `json:"session_id"`
	SystemID     string `json:"system_id"`
	BindType     string `json:"bind_type"`
	RemoteAddr   string `json:"remote_addr"`
	BindTime     string `json:"bind_time"`
	LastActivity string `json:"last_activity"`
	Active       bool   `json:"active"`
}
