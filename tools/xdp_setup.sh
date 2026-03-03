#!/bin/bash
#
# xdp_setup.sh — Create/destroy a veth pair for AF_XDP testing.
#
# Usage:
#   sudo tools/xdp_setup.sh up      # create veth pair + namespace
#   sudo tools/xdp_setup.sh down    # tear down
#   sudo tools/xdp_setup.sh status  # show state
#
# Creates:
#   Namespace:  monterey-xdp
#   Host veth:  xdp0  (10.99.0.1/24)
#   Peer veth:  xdp1  (10.99.0.2/24, inside namespace)
#
# Test with:
#   sudo cargo run --example xdp_recv -- xdp0
#   sudo ip netns exec monterey-xdp ping -c 5 10.99.0.1

set -euo pipefail

NS="monterey-xdp"
VETH_HOST="xdp0"
VETH_PEER="xdp1"
ADDR_HOST="10.99.0.1/24"
ADDR_PEER="10.99.0.2/24"

die() { echo "error: $*" >&2; exit 1; }

check_root() {
    [ "$(id -u)" -eq 0 ] || die "must be run as root"
}

cmd_up() {
    check_root

    # Bail if namespace already exists.
    if ip netns list | grep -qw "$NS"; then
        die "namespace '$NS' already exists (run '$0 down' first)"
    fi

    echo "Creating namespace '$NS'..."
    ip netns add "$NS"

    echo "Creating veth pair: $VETH_HOST <-> $VETH_PEER..."
    ip link add "$VETH_HOST" type veth peer name "$VETH_PEER"
    ip link set "$VETH_PEER" netns "$NS"

    # Configure host side.
    ip addr add "$ADDR_HOST" dev "$VETH_HOST"
    ip link set "$VETH_HOST" up

    # Configure namespace side.
    ip netns exec "$NS" ip addr add "$ADDR_PEER" dev "$VETH_PEER"
    ip netns exec "$NS" ip link set "$VETH_PEER" up
    ip netns exec "$NS" ip link set lo up

    # Disable offloads — required for XDP on veth.
    ethtool -K "$VETH_HOST" rx off tx off gso off gro off tso off 2>/dev/null || true
    ip netns exec "$NS" ethtool -K "$VETH_PEER" rx off tx off gso off gro off tso off 2>/dev/null || true

    echo "Ready."
    echo "  Host:  $VETH_HOST  ${ADDR_HOST%/*}"
    echo "  Peer:  $VETH_PEER  ${ADDR_PEER%/*}  (in namespace '$NS')"
    echo ""
    echo "Test:  sudo ip netns exec $NS ping -c 3 ${ADDR_HOST%/*}"
}

cmd_down() {
    check_root

    if ! ip netns list | grep -qw "$NS"; then
        echo "Namespace '$NS' does not exist — nothing to do."
        return
    fi

    echo "Deleting namespace '$NS' (destroys veth pair)..."
    ip netns delete "$NS"
    # Deleting the namespace auto-destroys the veth pair and its peer.

    echo "Done."
}

cmd_status() {
    check_root

    if ! ip netns list | grep -qw "$NS"; then
        echo "Namespace '$NS' does not exist."
        return
    fi

    echo "=== Host: $VETH_HOST ==="
    ip -br addr show "$VETH_HOST" 2>/dev/null || echo "  (not found)"
    echo ""
    echo "=== Namespace '$NS': $VETH_PEER ==="
    ip netns exec "$NS" ip -br addr show "$VETH_PEER" 2>/dev/null || echo "  (not found)"
}

case "${1:-}" in
    up)     cmd_up ;;
    down)   cmd_down ;;
    status) cmd_status ;;
    *)
        echo "Usage: sudo $0 {up|down|status}" >&2
        exit 1
        ;;
esac
