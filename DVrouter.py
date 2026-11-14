####################################################
# DVrouter.py
# Name:
# HUID:
#####################################################

import json

from packet import Packet
from router import Router


class DVrouter(Router):
    """Distributed Bellman-Ford with poisoned reverse and periodic updates."""

    INFINITY = 16

    def __init__(self, addr, heartbeat_time):
        super().__init__(addr)
        self.heartbeat_time = heartbeat_time
        self.last_time = 0
        self.neighbors = {}
        self.received = {}
        self.routes = {}
        self.sequence = 0

    def handle_packet(self, port, packet):
        """Forward a traceroute or apply the latest vector from this link."""
        if packet.is_traceroute:
            route = self.routes.get(packet.dst_addr)
            if route is not None:
                self.send(route[1], packet)
            return

        if not packet.is_routing or port not in self.neighbors:
            return

        neighbor, _ = self.neighbors[port]
        if packet.src_addr != neighbor or packet.dst_addr != self.addr:
            return

        sequence, vector = json.loads(packet.content)
        previous = self.received.get(port)
        if previous is not None and sequence <= previous[0]:
            return

        self.received[port] = sequence, vector
        if self._recompute_routes():
            self._advertise()

    def handle_new_link(self, port, endpoint, cost):
        """Consider the new direct route and exchange updated distances."""
        self.neighbors[port] = endpoint, cost
        self.received.pop(port, None)
        self._recompute_routes()
        self._advertise()

    def handle_remove_link(self, port):
        """Discard distances learned on the removed link."""
        self.neighbors.pop(port, None)
        self.received.pop(port, None)
        if self._recompute_routes():
            self._advertise()

    def handle_time(self, time_ms):
        """Refresh neighboring routers even when distances are unchanged."""
        if time_ms - self.last_time >= self.heartbeat_time:
            self.last_time = time_ms
            self._advertise()

    def _recompute_routes(self):
        # Rebuild from every current neighbor so cost increases and lost
        # destinations can replace routes learned from an older advertisement.
        best = {}
        for port, (neighbor, link_cost) in self.neighbors.items():
            _, vector = self.received.get(port, (0, {}))
            distances = dict(vector)
            distances[neighbor] = 0

            for destination, distance in distances.items():
                cost = link_cost + distance
                if destination == self.addr or cost >= self.INFINITY:
                    continue

                candidate = cost, port
                if destination not in best or candidate < best[destination]:
                    best[destination] = candidate

        changed = best != self.routes
        self.routes = best
        return changed

    def _advertise(self):
        self.sequence += 1
        for port, (neighbor, _) in self.neighbors.items():
            # A neighbor must not use this router to reach destinations
            # that this router already reaches through that same neighbor.
            vector = {
                destination: (
                    self.INFINITY
                    if self.neighbors[next_port][0] == neighbor
                    else cost
                )
                for destination, (cost, next_port) in self.routes.items()
            }
            vector[self.addr] = 0
            content = json.dumps([self.sequence, vector], separators=(",", ":"))
            self.send(port, Packet(Packet.ROUTING, self.addr, neighbor, content))

    def __repr__(self):
        """Show destinations and their costs and outgoing ports."""
        return f"DVrouter(addr={self.addr}, routes={self.routes})"
