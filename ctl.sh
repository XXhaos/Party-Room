#!/bin/sh
set -e
cd "$(dirname "$0")"

ensure_link() {
  ip link show jbl-br >/dev/null 2>&1 || ip link add jbl-br type veth peer name jbl-nic
  ip link set jbl-br master br-lan up
  ip link set jbl-nic promisc on up
}

case "${1:-status}" in
  up|start)
    ensure_link
    docker compose up -d
    ;;
  rebuild|upgrade)
    ensure_link
    if nc -z -w 1 10.11.30.131 6152 2>/dev/null; then
      BUILD_PROXY="http://10.11.30.131:6152" docker compose up -d --build
    else
      BUILD_PROXY="" docker compose up -d --build
    fi
    docker image prune -f >/dev/null 2>&1 || true
    ;;
  restart)
    ensure_link
    docker compose restart
    ;;
  stop)
    docker compose down
    ;;
  status)
    docker compose ps
    ;;
  logs)
    docker compose logs --tail=80 -f
    ;;
  *)
    echo "Usage: $0 {up|rebuild|restart|stop|status|logs}"
    exit 1
    ;;
esac
