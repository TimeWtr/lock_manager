#!/bin/bash

set -e  # 遇到错误立即退出

# 颜色输出函数
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

echo "开始生成Redis配置文件..."

# Redis节点端口配置
PORTS=(7001 7002 7003 7004 7005 7006 7007 7008 7009)
USERNAME="test"
PASSWORD="test"
CONFIG_DIR="./config"

# 接收通IP，如果接受不到就使用回环地址
ANNOUNCE_IP="${1:-127.0.0.1}"

# 创建配置目录
mkdir -p ${CONFIG_DIR}

# 检查模板文件是否存在
if [ ! -f "${CONFIG_DIR}/redis-template.conf" ]; then
    log_warn "错误: 找不到模板文件 config/redis-template.conf"
    echo "正在创建默认模板..."

    # 创建默认模板
    cat > ${CONFIG_DIR}/redis-template.conf << 'TEMPLATE'
port ${PORT}
cluster-enabled yes
cluster-config-file nodes.conf
cluster-node-timeout 15000
appendonly yes
appendfilename "appendonly-${PORT}.aof"
dbfilename dump-${PORT}.rdb
dir /data
pidfile /var/run/redis_${PORT}.pid
requirepass test
masterauth test
protected-mode no
daemonize no
loglevel notice
bind 0.0.0.0
cluster-announce-ip ${ANNOUNCE_IP}
cluster-announce-port ${PORT}
cluster-announce-bus-port 1${PORT}
TEMPLATE
    log_info "默认模板创建完成"
fi

echo "正在为以下端口生成配置文件: ${PORTS[*]}"

# 为每个端口生成配置文件
for port in "${PORTS[@]}"; do
    config_file="${CONFIG_DIR}/redis-${port}.conf"

    if sed -e "s/\${PORT}/${port}/g" -e "s/\${USERNAME}/${USERNAME}/g" -e "s/\${PASSWORD}/${PASSWORD}/g" \
        -e "s/\${ANNOUNCE_IP}/${ANNOUNCE_IP}/g" \
        "${CONFIG_DIR}/redis-template.conf" > "$config_file"; then

        log_info "✓ 生成配置文件: $config_file"

        # 验证端口是否正确写入
        if grep -q "port ${port}" "$config_file"; then
            log_info "  ✓ 端口配置正确: port ${port}"
        else
            log_error "  ✗ 端口配置失败"
            # 显示文件内容用于调试
            log_error "文件内容:"
            head -5 "$config_file"
        fi

        # 验证密码配置
        if grep -q "requirepass ${PASSWORD}" "$config_file"; then
            log_info "  ✓ 密码配置正确"
        else
            log_error "  ✗ 密码配置失败"
        fi
    else
        log_error "✗ 生成配置文件失败: $config_file"
        exit 1
    fi
done

log_info "配置文件生成完成！"
echo "生成的配置文件列表:"
ls -la ${CONFIG_DIR}/redis-*.conf

# 验证生成的配置文件
log_info -e "\n=== 验证生成的配置 ==="
for port in "${PORTS[@]:0:3}"; do  # 只检查前3个文件
    config_file="config/redis-${port}.conf"
    if [ -f "${config_file}" ]; then
        log_info "文件: ${config_file}"
        log_info "前5行内容:"
        head -5 "${config_file}"
        echo "---"
    fi
done