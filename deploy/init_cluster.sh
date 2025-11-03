#!/bin/bash

set -e  # 遇到错误立即退出

# 配置参数
CLUSTER_NAME="redis-cluster-3m6s"
REDIS_PASSWORD="test"
NODE_PORTS=(7001 7002 7003 7004 7005 7006 7007 7008 7009)
# shellcheck disable=SC2054
CLUSTER_NODES=(
  "redis-7001:7001"
  "redis-7002:7002"
  "redis-7003:7003"
  "redis-7004:7004"
  "redis-7005:7005"
  "redis-7006:7006"
  "redis-7007:7007"
  "redis-7008:7008"
  "redis-7009:7009"
)
DOCKER_COMPOSE_FILE="docker-compose.yml"

# 颜色输出函数
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

# 显示使用帮助
show_help() {
    cat << EOF
Redis集群管理脚本

用法: $0 [命令]

可用命令:
    start       启动Redis集群服务
    stop        停止Redis集群服务
    restart     重启Redis集群服务
    status      查看集群状态
    init        初始化集群（首次使用）
    clean       清理数据和容器
    volumes     管理数据卷
    test        测试集群连接
    help        显示此帮助信息

示例:
    $0 start    启动集群
    $0 init     初始化集群配置
    $0 status   查看集群状态
EOF
}

# 检查Docker服务状态
check_docker() {
    if ! command -v docker &> /dev/null; then
        log_error "Docker未安装或未在PATH中"
        exit 1
    fi

    if ! docker info &> /dev/null; then
        log_error "Docker服务未运行"
        exit 1
    fi
    log_info "Docker服务状态正常"
}

# 检查Docker Compose
check_docker_compose() {
    if ! command -v docker-compose &> /dev/null; then
        log_error "Docker Compose未安装"
        exit 1
    fi
    log_info "Docker Compose可用"
}

# 启动Redis集群服务
start_cluster() {
    log_info "启动Redis集群服务..."
    check_docker
    check_docker_compose

    if [ ! -f "$DOCKER_COMPOSE_FILE" ]; then
        log_error "找不到docker-compose.yml文件"
        exit 1
    fi

    docker-compose up -d
    log_info "等待容器启动..."
    sleep 15

    # 检查容器状态
    running_containers=$(docker-compose ps | grep "Up" | wc -l)
    if [ "$running_containers" -eq "${#NODE_PORTS[@]}" ]; then
        log_info "所有Redis容器启动成功"
    else
        log_warn "部分容器可能启动异常，请检查日志"
        docker-compose logs --tail=10
    fi
}

# 停止集群服务
stop_cluster() {
    log_info "停止Redis集群服务..."
    docker-compose down
    log_info "集群服务已停止"
}

# 重启集群服务
restart_cluster() {
    log_info "重启Redis集群服务..."
    stop_cluster
    sleep 5
    start_cluster
}

# 查看集群状态
check_cluster_status() {
    log_info "检查Redis集群状态..."

    # 检查容器状态
    echo "=== 容器状态 ==="
    docker-compose ps

    # 检查数据卷
    echo -e "\n=== 数据卷状态 ==="
    docker volume ls | grep redis-data

    # 尝试连接集群
    echo -e "\n=== 集群信息 ==="
    if docker exec redis-7001 redis-cli -a "$REDIS_PASSWORD" -p 7001 ping &> /dev/null; then
        echo "集群节点连接测试:"
        for port in "${NODE_PORTS[@]}"; do
            if docker exec "redis-$port" redis-cli -a "$REDIS_PASSWORD" -p "$port" ping &> /dev/null; then
                echo -e "  redis-$port: ${GREEN}正常${NC}"
            else
                echo -e "  redis-$port: ${RED}异常${NC}"
            fi
        done

        # 获取集群信息
        echo -e "\n=== 集群详细信息 ==="
        docker exec redis-7001 redis-cli -a "$REDIS_PASSWORD" -p 7001 cluster info

        echo -e "\n=== 节点信息 ==="
        docker exec redis-7001 redis-cli -a "$REDIS_PASSWORD" -p 7001 cluster nodes
    else
        log_warn "集群未初始化或连接失败"
    fi
}

# 初始化Redis集群
init_cluster() {
    log_info "开始初始化Redis集群..."

    # 确保服务已启动
    start_cluster

    # 等待所有节点完全启动
    log_info "等待节点准备..."
    sleep 10

    # 检查节点连通性
    log_info "检查节点连通性..."
    for port in "${NODE_PORTS[@]}"; do
        if docker exec "redis-$port" redis-cli -a "$REDIS_PASSWORD" -p "$port" ping &> /dev/null; then
            log_info "节点 redis-$port 连接正常"
        else
            log_error "节点 redis-$port 连接失败"
            return 1
        fi
    done

    # 创建集群（3主6从）
    log_info "创建Redis集群（3主6从）..."
    docker exec redis-7001 redis-cli -a "$REDIS_PASSWORD" --cluster create \
        "${CLUSTER_NODES[@]}" \
        --cluster-replicas 2 --cluster-yes

    if [ $? -eq 0 ]; then
        log_info "集群创建成功！"

        # 验证集群状态
        sleep 5
        check_cluster_status
    else
        log_error "集群创建失败"
        return 1
    fi
}

# 管理数据卷
manage_volumes() {
    echo "=== Redis数据卷管理 ==="

    # 查看现有数据卷
    echo -e "\n现有数据卷:"
    docker volume ls | grep redis-data

    # 数据卷操作选项
    echo -e "\n可选操作:"
    echo "1. 查看数据卷详情"
    echo "2. 备份数据卷"
    echo "3. 清理未使用数据卷"
    echo "4. 返回主菜单"

    read -p "请选择操作 (1-4): " volume_choice

    case $volume_choice in
        1)
            for volume in $(docker volume ls | grep redis-data | awk '{print $2}'); do
                echo -e "\n数据卷: $volume"
                docker volume inspect "$volume" | grep -E '(Mountpoint|CreatedAt)'
            done
            ;;
        2)
            log_info "备份数据卷功能待实现"
            ;;
        3)
            log_warn "即将清理未使用的数据卷..."
            docker volume prune
            ;;
        4)
            return
            ;;
        *)
            log_error "无效选择"
            ;;
    esac
}

# 清理数据和容器
clean_cluster() {
    log_warn "此操作将删除所有Redis数据和容器！"
    read -p "确认继续？(y/N): " confirm

    if [ "$confirm" != "y" ] && [ "$confirm" != "Y" ]; then
        log_info "操作取消"
        return
    fi

    log_info "开始清理..."

    # 停止并删除容器
    docker-compose down

    # 删除数据卷
    log_info "删除数据卷..."
    for volume in $(docker volume ls | grep redis-data | awk '{print $2}'); do
        docker volume rm "$volume"
    done

    # 清理网络（如果有）
    docker network prune -f

    log_info "清理完成"
}

# 测试集群功能
test_cluster() {
    log_info "测试集群功能..."

    if ! docker exec redis-7001 redis-cli -a "$REDIS_PASSWORD" -p 7001 ping &> /dev/null; then
        log_error "集群未就绪，请先初始化"
        return 1
    fi

    # 基本读写测试
    log_info "执行基本读写测试..."
    docker exec redis-7001 redis-cli -a "$REDIS_PASSWORD" -p 7001 -c set test_key "hello_cluster"
    docker exec redis-7001 redis-cli -a "$REDIS_PASSWORD" -p 7001 -c get test_key

    # 测试数据分片
    log_info "测试数据分片..."
    for i in {1..10}; do
        key="user:$i"
        value="data_$i"
        docker exec redis-7001 redis-cli -a "$REDIS_PASSWORD" -p 7001 -c set "$key" "$value"
    done

    log_info "测试完成"
}

# 主程序
main() {
    case "${1:-help}" in
        start)
            start_cluster
            ;;
        stop)
            stop_cluster
            ;;
        restart)
            restart_cluster
            ;;
        status)
            check_cluster_status
            ;;
        init)
            init_cluster
            ;;
        clean)
            clean_cluster
            ;;
        volumes)
            manage_volumes
            ;;
        test)
            test_cluster
            ;;
        help|*)
            show_help
            ;;
    esac
}

# 脚本入口
if [ $# -eq 0 ]; then
    show_help
else
    main "$1"
fi