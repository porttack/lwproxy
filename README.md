# lwproxy
Luanti-wasm proxy

## Reaching a real Luanti server (classroom branch)

The proxy was built to join browsers to each other, and it refuses to connect a browser
to an ordinary server. This branch adds an `[[upstream]]` entry for that case. A browser
that dials `port` on the proxy is bridged over UDP to `target`, a Luanti server whose address is in
the settings file. The browser cannot choose the destination, and a dial to any other port is
refused, so the proxy cannot be used to reach other machines on the network.

    [[upstream]]
    port = 30000
    target = "127.0.0.1:30000"

At most 1024 bridged links are open at once. Tested against a real Luanti 5.15 server: a connection
request sent through the bridge got the server's reply, and a dial to an unconfigured port
was refused. `cargo test` has unit tests for the bridge.

The client side (the web page) must dial the proxy's own address and the upstream port, not
the server's.

### One connection per Luanti channel (experimental)

A browser can open three connections for one player instead of one, so that a backlog of map blocks
(channel 2) on one TCP connection cannot delay chat and movement (channel 0) on another. Each connection
says which channel it carries and which player it belongs to, by a random token:

    DIALCH <port> <token> <channel>      ->  DIALCH OK

The token is 16 to 64 letters and digits that the client makes up. The first connection with a token opens
the player's UDP socket to the upstream server, and the others share it. The proxy sends each datagram
from the server to the connection that owns its channel (the byte at offset 6 of every Luanti packet),
or to any attached connection if the owner is not there. The proxy's web client does not do this yet.
`tools/synth` in luanti-classroom has a client that does (`--ws3`).


### Acknowledging at the proxy (experimental)

Luanti resends a reliable packet when the client has not acknowledged it quickly. A WebSocket is already
reliable, so over a slow link the resends are copies of data that is on its way, and they queue behind it.

    [[upstream]]
    port = 30000
    target = "127.0.0.1:30000"
    local_acks = true

With `local_acks`, the proxy acknowledges the server's reliable packets itself, passes on the first copy of
each and drops later copies, and drops the browser's own acknowledgement of anything it has already
acknowledged. Use it only when every browser connects over WebSocket. WebTransport datagrams can be lost, and
this would then lose packets for good. Off by default.

Known gap: with nothing slowing the server down, a slow link builds a long queue inside the proxy. In a
test with 40 clients at 1 Mbit/s each, resends fell from 122,000 to none and the bytes sent fell by 40%,
but the latency of a chat reply was worse than before once the queue formed. It needs a limit on the queue,
where the proxy holds back its acknowledgements and drops stale updates while the link is behind.
