#!/bin/bash
set -e

echo "=== Redis集群深度诊断 ==="

# 1. 检查集群基本信息
echo "1. 集群状态检查:"
redis-cli -h 127.0.0.1 -p 7001 -a test cluster info

echo -e "\n2. 集群节点拓扑:"
redis-cli -h 127.0.0.1 -p 7001 -a test cluster nodes

echo -e "\n3. 槽位分配状态:"
redis-cli -h 127.0.0.1 -p 7001 -a test cluster slots

echo -e "\n4. 检查所有节点集群状态:"
for port in {7001..7009}; do
    echo "节点 $port 集群状态:"
    redis-cli -h 127.0.0.1 -p $port -a test cluster info 2>/dev/null | grep -E "cluster_state|cluster_slots_assigned" || echo "连接失败"
done

echo -e "\n5. 测试集群数据操作:"
redis-cli -h 127.0.0.1 -p 7001 -a test -c set cluster_diagnose "test_value"
redis-cli -h 127.0.0.1 -p 7001 -a test -c get cluster_diagnose

echo -e "\n6. 检查集群健康度:"
redis-cli -h 127.0.0.1 -p 7001 -a test --cluster check 127.0.0.1:7001