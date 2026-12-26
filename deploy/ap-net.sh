#!/usr/bin/env bash
# enable|disable: rules shared by all clients. up|down <octet>: one client's TUN pair.
set -euo pipefail
UP=${UP:-eth0}        # internet side
AP=${AP:-wlan0}       # hotspot side
NET=${NET:-10.42.0}   # first three numbers of the hotspot network
SUBNET=$NET.0/24
FORWARD_RULES=(
  "-i $AP -o pppin+ -j ACCEPT"
  "-i pppin+ -o $AP -j ACCEPT"
  "-i pppout+ -o $UP -j ACCEPT"
  "-i $UP -o pppout+ -m conntrack --ctstate RELATED,ESTABLISHED -j ACCEPT"
)

has_rule() { local out; out=$(ip rule show pref "$1"); [[ $out == *"$2"* ]] && [ -n "$out" ]; }
drop_rules() { while ip rule del "$@" 2>/dev/null; do :; done; }

enable() {
  local r
  has_rule 5100 "" || ip rule add pref 5100 iif "$AP" to "$SUBNET" lookup main
  has_rule 5130 "" || ip rule add pref 5130 iif "$AP" prohibit
  # without notrack the first crossing fixes "no NAT" for the flow, so MASQUERADE is skipped
  nft -f - <<EOF
table ip ap_relay {}
delete table ip ap_relay
table ip ap_relay {
  chain prerouting {
    type filter hook prerouting priority raw; policy accept;
    iifname "pppin*" notrack
    iifname "$AP" ip saddr $SUBNET ip daddr != $SUBNET fib daddr type unicast notrack
  }
}
EOF
  for r in "${FORWARD_RULES[@]}"; do
    iptables -C FORWARD $r 2>/dev/null || iptables -I FORWARD 1 $r
  done
}

disable() {
  local r dev pref
  systemctl stop 'ap-relay@*' 2>/dev/null || true
  for pref in 5100 5110 5120 5130; do drop_rules pref "$pref"; done
  for dev in $(ip -br link | awk '$1 ~ /^ppp(in|out)[0-9]+$/ {print $1}'); do
    ip link del "$dev"
  done
  for r in "${FORWARD_RULES[@]}"; do
    while iptables -D FORWARD $r 2>/dev/null; do :; done
  done
  nft delete table ip ap_relay 2>/dev/null || true
}

up() {
  local o=$1 dev
  for dev in "pppin$o" "pppout$o"; do
    ip link show "$dev" >/dev/null 2>&1 || ip tuntap add dev "$dev" mode tun user root
    ip link set "$dev" addrgenmode none
    ip link set "$dev" txqueuelen 50 up
  done
  ip route replace default dev "pppin$o" table $((1000 + o))
  ip route replace default dev "pppout$o" table $((2000 + o))
  has_rule 5110 "from $NET.$o " || ip rule add pref 5110 iif "$AP" from "$NET.$o" lookup $((1000 + o))
  has_rule 5120 "to $NET.$o " || ip rule add pref 5120 iif "$UP" to "$NET.$o" lookup $((2000 + o))
  ap-relay topics create "$o"
}

down() {
  local o=$1 dev
  drop_rules pref 5110 from "$NET.$o"
  drop_rules pref 5120 to "$NET.$o"
  for dev in "pppin$o" "pppout$o"; do
    ip link del "$dev" 2>/dev/null || true
  done
  ap-relay topics remove "$o" || echo "topics for $o left on the broker" >&2
}

octet() {
  [[ ${1:-} =~ ^[0-9]+$ ]] && [ "$1" -ge 2 ] && [ "$1" -le 254 ] || { echo "bad octet: ${1:-}" >&2; exit 2; }
}

case ${1:-} in
  enable) enable ;;
  disable) disable ;;
  up) octet "${2:-}"; up "$2" ;;
  down) octet "${2:-}"; down "$2" ;;
  *) echo "usage: ap-net.sh enable|disable|up <octet>|down <octet>" >&2; exit 2 ;;
esac
