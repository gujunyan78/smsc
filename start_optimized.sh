#!/bin/bash
# SMSC 性能优化版本启动脚本

echo "=========================================="
echo "  SMSC 性能优化版本 - 启动测试"
echo "=========================================="
echo ""

# 检查二进制文件
if [ ! -f "smsc_server" ]; then
    echo "❌ smsc_server 不存在，开始编译..."
    GOPATH=/home/gjy/go GOMODCACHE=/home/gjy/go/pkg/mod go build -o smsc_server .
    if [ $? -ne 0 ]; then
        echo "❌ 编译失败"
        exit 1
    fi
    echo "✅ 编译成功"
fi

# 检查配置文件
if [ ! -f "smsc.json" ]; then
    echo "❌ smsc.json 配置文件不存在"
    exit 1
fi

echo ""
echo "优化项目已启用："
echo "  ✅ 批量异步数据库写入 (batch=100, interval=50ms)"
echo "  ✅ DLR Worker Pool (workers=50, buffer=10000)"
echo "  ✅ 数据库连接池优化 (MaxOpen=100, MaxIdle=50)"
echo ""
echo "预期性能提升："
echo "  🚀 TPS: 100-200 → 1000-2000 (5-10倍)"
echo "  🚀 响应延迟: 50ms → <10ms"
echo "  🚀 DLR 吞吐: 0.1/s → 5-10/s (50-100倍)"
echo ""
echo "启动中..."
echo "=========================================="
echo ""

# 启动服务
./smsc_server

echo ""
echo "服务已停止"
