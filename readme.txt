├── core/
│   ├── config.go        # 配置结构
│   ├── constants.go     # 常量和错误码
│   ├── types.go         # 基本类型定义
│   ├── auth/
│   │   └── manager.go   # 认证管理
│   ├── pdu/
│   │   ├── pdu.go       # PDU基础结构
│   │   └── parser.go    # PDU解析器
│   ├── session/
│   │   └── manager.go   # 会话管理
│   ├── server.go        # 主服务器实现
│   └── handlers/
│       ├── bind.go      # 绑定处理器
│       ├── enquire.go   # 心跳处理器
│       └── submit.go    # 提交处理器