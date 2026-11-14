from heapq import heapify, heappop, heappush
from json import dumps, loads

from packet import Packet
from router import Router


class LSrouter(Router):
    """Flood outgoing link costs and compute routes with Dijkstra's algorithm."""

    def __init__(self, addr, heartbeat_time):
        super().__init__(addr)
        self.heartbeat_time = heartbeat_time
        self.last_time = 0
        self.neighbors = {}
        self.link_states = {addr: (0, {})}
        self.forwarding = {}

    def handle_packet(self, port, packet):
        if packet.is_traceroute:
            outgoing = self.forwarding.get(packet.dst_addr)
            if outgoing is not None:
                self.send(outgoing, packet)
            return

        if not packet.is_routing or port not in self.neighbors:
            return
        origin, sequence, edges = loads(packet.content)
        if origin == self.addr:
            return
        previous_sequence, previous_edges = self.link_states.get(origin, (-1, {}))
        if sequence <= previous_sequence:
            return

        self.link_states[origin] = (sequence, edges)
        if edges != previous_edges:
            self._update_forwarding()
        self._flood(origin, sequence, edges, incoming=port)

    def handle_new_link(self, port, endpoint, cost):
        self.neighbors[port] = (endpoint, cost)
        self._publish_local_state()

        # A newly connected router may have missed earlier advertisements.
        for origin, (sequence, edges) in self.link_states.items():
            if origin != self.addr:
                content = dumps([origin, sequence, edges])
                self.send(port, Packet(Packet.ROUTING, self.addr, endpoint, content))

    def handle_remove_link(self, port):
        if port in self.neighbors:
            del self.neighbors[port]
            self._publish_local_state()

    def handle_time(self, time_ms):
        if time_ms - self.last_time >= self.heartbeat_time:
            self.last_time = time_ms
            sequence, edges = self.link_states[self.addr]
            self.link_states[self.addr] = (sequence + 1, edges)
            self._flood(self.addr, sequence + 1, edges)

    def _publish_local_state(self):
        edges = {}
        for endpoint, cost in self.neighbors.values():
            if endpoint not in edges or cost < edges[endpoint]:
                edges[endpoint] = cost
        sequence = self.link_states[self.addr][0] + 1
        self.link_states[self.addr] = (sequence, edges)
        self._update_forwarding()
        self._flood(self.addr, sequence, edges)

    def _flood(self, origin, sequence, edges, incoming=None):
        content = dumps([origin, sequence, edges])
        for port, (endpoint, _) in self.neighbors.items():
            if port != incoming:
                self.send(port, Packet(Packet.ROUTING, self.addr, endpoint, content))

    def _update_forwarding(self):
        # Seed the heap with the actual local ports. Each subsequent hop
        # carries the same first port along its candidate path.
        pending = [
            (cost, port, endpoint)
            for port, (endpoint, cost) in self.neighbors.items()
        ]
        heapify(pending)
        settled = {self.addr}
        forwarding = {}
        while pending:
            distance, first_port, node = heappop(pending)
            if node in settled:
                continue
            settled.add(node)
            forwarding[node] = first_port

            _, edges = self.link_states.get(node, (0, {}))
            for neighbor, cost in edges.items():
                if neighbor not in settled:
                    heappush(pending, (distance + cost, first_port, neighbor))
        self.forwarding = forwarding
