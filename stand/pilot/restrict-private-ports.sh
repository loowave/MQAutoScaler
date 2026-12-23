#!/usr/bin/env bash
# Stand-only nodes: keep Kubernetes and host metrics off the public interface.
set -euo pipefail
CHAIN=MQ-PILOT-IN
iptables -N "$CHAIN" 2>/dev/null || true
# Create rules only once, without flushing Kubernetes or unrelated firewall chains.
for cidr in 10.128.0.0/24 10.42.0.0/16 127.0.0.0/8; do
  iptables -C "$CHAIN" -s "$cidr" -j RETURN 2>/dev/null ||
    iptables -I "$CHAIN" 1 -s "$cidr" -j RETURN
done
iptables -C "$CHAIN" -j DROP 2>/dev/null || iptables -A "$CHAIN" -j DROP
iptables -C INPUT -p tcp -m multiport --dports 6443,6444,10250,2379,2380,9100 -j "$CHAIN" 2>/dev/null ||
  iptables -I INPUT 1 -p tcp -m multiport --dports 6443,6444,10250,2379,2380,9100 -j "$CHAIN"
iptables -C INPUT -p udp --dport 8472 -j "$CHAIN" 2>/dev/null ||
  iptables -I INPUT 1 -p udp --dport 8472 -j "$CHAIN"
