#!/bin/sh
set -eu

usage() {
	echo "usage: $0 loss <node> <percent>"
	echo "       $0 delay <node> <ms>"
	echo "       $0 clear <node>"
	exit 1
}

[ $# -ge 2 ] || usage
cd "$(dirname "$0")"
container=$(docker compose ps -q "$2")
[ -n "$container" ] || { echo "no running container for $2"; exit 1; }

tc() {
	docker run --rm -q --net "container:$container" --cap-add NET_ADMIN nicolaka/netshoot tc "$@"
}

case "$1" in
	loss)  [ $# -eq 3 ] || usage; tc qdisc replace dev eth0 root netem loss "$3%" ;;
	delay) [ $# -eq 3 ] || usage; tc qdisc replace dev eth0 root netem delay "${3}ms" ;;
	clear) tc qdisc del dev eth0 root 2>/dev/null || true ;;
	*)     usage ;;
esac
