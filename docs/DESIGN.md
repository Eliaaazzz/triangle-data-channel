# Design

This document is the source of truth for the system. The README summarizes it. Code comments point back to sections here.

## 1. What the system does

Three programs form a direct pub/sub mesh for each robot session.

- **Robot**: edge software. It registers with the cloud at startup, sends heartbeats, publishes sensor data, and executes commands through a JetBot style SDK.
- **User**: operator CLI. It lists robots, connects to one, sends commands, and prints everything it receives.
- **Cloud Service**: control plane server. It tracks robots, sets up sessions, and spawns one **Player** process per session.
- **Player**: the cloud corner of the triangle. It receives sensor data, classifies it, and republishes the result.

Each entity runs its own pub/sub server. The three servers connect pairwise. A message travels straight from its publisher to each subscriber. The cloud service process never carries topic data.

## 2. Two planes

```mermaid
flowchart LR
    subgraph CP["Control plane: WebSocket + JSON, sets sessions up"]
        direction LR
        R1(["<b>Robot</b>"]):::robot -- "register<br/>heartbeat" --> CS["<b>Cloud Service</b><br/>registry · sessions<br/>Player supervisor"]:::cloud
        U1(["<b>User CLI</b>"]):::user -- "list_robots<br/>connect_robot" --> CS
        CS -- "spawns one<br/>per session" --> P1(["<b>Player</b>"]):::player
    end
    subgraph DP["Data plane: ZeroMQ + CURVE, direct links"]
        direction LR
        R2(["<b>Robot</b>"]):::robot <==> P2(["<b>Player</b>"]):::player
        P2 <==> U2(["<b>User CLI</b>"]):::user
        R2 <==> U2
    end
    CP ~~~ DP
    classDef cloud fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#78350f
    classDef robot fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d
    classDef user fill:#dbeafe,stroke:#2563eb,stroke-width:2px,color:#1e3a8a
    classDef player fill:#ede9fe,stroke:#7c3aed,stroke-width:2px,color:#4c1d95
    style CP fill:transparent,stroke:#94a3b8,stroke-width:1.5px,stroke-dasharray:6 4
    style DP fill:transparent,stroke:#0ea5e9,stroke-width:2px
    linkStyle 0,1,2 stroke:#94a3b8,stroke-width:1.5px,stroke-dasharray:4 4
    linkStyle 3,4,5 stroke:#0ea5e9,stroke-width:3px
```

- **Control plane** (dashed gray): low rate, request and response plus server push. Robot, User and Player each hold one WebSocket to the Cloud Service and speak the same JSON protocol.
- **Data plane** (solid blue): the triangle. Every edge is two TCP connections, one per direction, each encrypted and mutually authenticated with CurveZMQ.

Both planes run over TCP. Above it they differ in framing and in how each end proves who it is:

```mermaid
flowchart TB
    subgraph CPS["Control plane: each member to the Cloud Service"]
        direction TB
        CA["<b>Messages</b><br/>register · heartbeat · session_offer · ..."]
        CF["<b>Framing</b>: WebSocket<br/>one JSON text message, at most 64 KiB"]
        CS["<b>Security</b>: TLS (wss://) proves the server<br/>an HMAC token in the first message proves the client"]
        CA --> CF --> CS
    end
    subgraph DPS["Data plane: member to member"]
        direction TB
        DA["<b>Messages</b><br/>{#quot;command#quot;: #quot;forward#quot;, #quot;epoch#quot;: 0}"]
        DF["<b>Framing</b>: ZeroMQ<br/>three frames: topic · header · payload, each at most 64 KiB"]
        DS["<b>Security</b>: CurveZMQ<br/>both ends prove their Curve25519 key<br/>every message is encrypted"]
        DA --> DF --> DS
    end
    TCP["<b>TCP over IP</b><br/>the demo uses 127.0.0.1, so the bytes stay inside the kernel"]
    CS --> TCP
    DS --> TCP
    style CPS fill:transparent,stroke:#94a3b8,stroke-width:1.5px,stroke-dasharray:6 4
    style DPS fill:transparent,stroke:#0ea5e9,stroke-width:2px
```

With `--dev` the control plane runs plain `ws://` without tokens and listens on loopback only. CurveZMQ stays on.

Session setup can be slow, auditable and firewall friendly. Topic traffic stays on the shortest path with no broker in the middle, and data volume never loads the control plane.

The control plane is the authority on session membership. If a member loses its control connection, its session ends and the robot stops (section 7). Sessions that survive a control plane restart are listed as future work.

## 3. Components

The packages and their dependencies. Robot, User and Player share the session side of the mesh through `participant`. The Cloud Service imports no data plane module, so topic data cannot pass through it.

```mermaid
flowchart TB
    subgraph PROGRAMS["Programs"]
        direction LR
        robot["<b>robot/</b><br/>agent · safety · jetbot"]:::robot
        user["<b>user/</b><br/>cli · client · session"]:::user
        player["<b>cloud_service/player/</b><br/>runtime · processing"]:::player
        cloud["<b>cloud_service/</b><br/>server · sessions<br/>registry · supervisor"]:::cloud
    end
    subgraph COMMON["common/"]
        participant["<b>participant</b><br/>joins a session"]:::all
        mesh["<b>mesh</b><br/>topic rules · heartbeats · liveness"]:::all
        topics["<b>topics</b><br/>publish and subscribe matrix"]:::all
        pubsub["<b>pubsub</b><br/>PubSubNode interface"]:::all
        memory["<b>memory</b><br/>in process, for tests"]:::all
        zmq["<b>zmq_node</b><br/>ZeroMQ + CURVE"]:::all
        control["<b>control</b><br/>WebSocket channel"]:::all
        protocol["<b>protocol</b><br/>typed JSON messages"]:::all
    end
    robot & user & player --> participant
    participant --> mesh
    mesh --> topics
    mesh --> pubsub
    pubsub --> memory
    pubsub --> zmq
    participant --> control
    cloud --> control
    control --> protocol
    classDef cloud fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#78350f
    classDef robot fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d
    classDef user fill:#dbeafe,stroke:#2563eb,stroke-width:2px,color:#1e3a8a
    classDef player fill:#ede9fe,stroke:#7c3aed,stroke-width:2px,color:#4c1d95
    classDef all fill:#f1f5f9,stroke:#64748b,stroke-width:2px,color:#0f172a
    style PROGRAMS fill:transparent,stroke:#cbd5e1
    style COMMON fill:transparent,stroke:#cbd5e1
```

### 3.1 Shared library: `common/`

- `topics.py`: the four topics and the publish and subscribe matrix, stored as data.
- `protocol.py`: every control plane message as a typed dataclass, with one codec and one validator.
- `teleop.py`: the command and robot status payload contract shared by Robot and User.
- `pubsub/base.py`: `PubSubNode` and `Transport`, the transport interface. One node is one entity's pub/sub server.
- `pubsub/zmq_node.py`: the ZeroMQ implementation. One bound PUB socket, one SUB socket per peer, CURVE on every link.
- `pubsub/memory.py`: an in process implementation used by unit tests.
- `hosts.py`: the rules for the bind and advertise hosts of the data plane. The Cloud Service applies them to its Players' hosts at startup. The module lies outside `pubsub/`, so the Cloud Service still loads no data plane module.
- `mesh.py`: `MeshSession`. Role based topic rules, message envelopes, status heartbeats, peer liveness and readiness. It is transport agnostic.
- `participant.py`: `MeshParticipant`. The entity side of the session handshake. Robot, User and Player all reuse it.
- `control.py`: the control channel (WebSocket or in memory) and request and response correlation.
- `tasks.py`: `TaskSet`, `wait_for`, `Teardown` and `abandon`, the four shutdown rules of section 9.1.
- `auth.py`, `config.py`, `errors.py`, `limits.py`, `logging_utils.py`, `text.py`, `signals.py`: small helpers. `limits.py` raises the limit on open files (section 9). `text.py` makes text from a peer safe for one log line. `signals.py` holds the Windows signal handling of section 9.3.

### 3.2 `cloud_service/`

- `registry.py`: `RobotRegistry`. Registration, duplicate detection, heartbeats, online and offline status. Pure logic with an injected clock.
- `sessions.py`: `SessionManager` and the `Session` state machine. Owns setup, timeouts and teardown.
- `supervisor.py`: `PlayerLauncher` and the subprocess implementation. Process lifecycle only: spawn, watch, stop.
- `connection.py`: `Connection`, the state of one authenticated peer, and its close.
- `server.py`: `CloudServer`. Authenticates each connection and routes messages to the registry and the session manager. It serves any `ControlChannel`, so tests drive it without sockets.
- `app.py`: binds the WebSocket listener, builds the TLS context and wires the subprocess launcher.
- `config.py`: `CloudConfig`. Every flag, its `MESH_*` environment variable and the startup rules of section 10.
- `tokens.py`: prints a new server secret, or the token of one robot or user id.
- `player/`: the Player process. `runtime.py` connects back to the Cloud Service and runs the mesh session. `processing.py` holds the pure sensor classifier. `__main__.py` holds the lifeline watcher of section 9.

### 3.3 `robot/`

- `jetbot.py`: `FakeJetBot` and `Motor`, a hardware free copy of the JetBot `Robot` API (`forward`, `backward`, `left`, `right`, `stop`, `set_motors`), plus the `RobotDriver` protocol. A real `jetbot.Robot` satisfies the protocol unchanged.
- `safety.py`: `MotionGuard`. The only code that sends commands to the driver. Enforces arming, the fencing epoch and the motion lease, with a watchdog thread.
- `sensor.py`: `SimulatedSensor`.
- `agent.py`: `RobotAgent`. Control connection, heartbeats, reconnect, session handling.
- `config.py`: `RobotConfig` and the reconnect backoff policy.

### 3.4 `user/`

- `client.py`: `UserClient`, usable as a library: list robots, connect, disconnect. `start()` runs once. A second call raises `MeshError`, also while the first is still connecting, and a start whose connection could not be opened can be tried again.
- `session.py`: `UserSession`. Holds the motion lease renewal, the confirmed stop and the link verification report.
- `cli.py`: the operator terminal built on the client, interactive or scripted.
- `config.py`: `UserConfig`, the client's flags and `MESH_*` variables.

### 3.5 Seams

Four interfaces separate the logic from the outside world. Each has a production implementation and an in memory one. The system tests and most unit tests run on the in memory ones. The integration tests use the production ones.

- `Transport` and `PubSubNode`: ZeroMQ, or an in process network.
- `ControlChannel` and `Connector`: a WebSocket, or a pair of queues.
- `PlayerLauncher`: a subprocess, or a task on the same event loop.
- Clocks: the registry, the session manager, the mesh liveness check, the Robot agent and `MotionGuard` read an injected clock. A timeout around one awaited call reads the event loop's clock.

`MeshParticipant` gives the three entities one lifecycle contract: `on_end(reason, detail)` runs exactly once for every session that `configure` saw, including a session that fails during setup. Each entity hangs its cleanup on that one hook.

## 4. Session setup

### 4.1 Identities

Every process creates one Curve25519 key pair at startup. This is its mesh identity. The secret key never leaves the process. The public key is announced on the control plane: the Robot sends it in `register`, the User in `hello`, the Player in `player_hello`.

The Cloud Service is the introducer. It tells each session member which public keys to trust. WebRTC signaling uses the same trust model when it relays DTLS fingerprints.

Identity keys last for the life of the process. Each TCP connection still negotiates fresh ephemeral keys, so recorded traffic stays private if an identity key leaks later.

### 4.2 Sequence

```mermaid
sequenceDiagram
    autonumber
    participant R as Robot
    box transparent Cloud host
        participant C as Cloud Service
        participant P as Player
    end
    participant U as User
    rect rgba(22, 163, 74, 0.12)
        Note over R,C: The robot starts
        R->>C: register (robot_id, public key)
        C-->>R: registered
        loop every second
            R->>C: heartbeat
            C-->>R: heartbeat_ack
        end
    end
    rect rgba(37, 99, 235, 0.12)
        Note over C,U: The operator picks a robot
        U->>C: hello (user_id, public key)
        C-->>U: welcome
        U->>C: list_robots
        C-->>U: robot_list
        U->>C: connect_robot (robot_id)
    end
    rect rgba(124, 58, 237, 0.12)
        Note over C,P: The cloud pub/sub server comes up first
        C->>P: spawn the process
        P->>C: player_hello (one time token)
        C->>P: session_offer (Robot and User keys)
        P->>C: session_ready (Player endpoint)
    end
    rect rgba(217, 119, 6, 0.12)
        Note over R,U: Robot and User start theirs, and the triangle closes
        par
            C->>R: session_offer (Player endpoint, keys)
            R->>C: session_ready (Robot endpoint)
        and
            C->>U: session_offer (Player endpoint, keys)
            U->>C: session_ready (User endpoint)
        end
        C->>P: session_peers (Robot and User endpoints)
        C->>R: session_peers (User endpoint)
        C->>U: session_peers (Robot endpoint)
    end
    rect rgba(100, 116, 139, 0.12)
        Note over R,U: Status heartbeats prove all six directed links
        R->>C: mesh_ready
        P->>C: mesh_ready
        U->>C: mesh_ready
        C->>R: session_active (the robot arms its motors)
        C->>P: session_active
        C->>U: session_active (the reply to connect_robot, sent last)
    end
    Note over R,U: From here on, topic data goes straight between the three members
```

This follows the brief step by step. The cloud side pub/sub server comes up first. After it succeeds, the Robot and the User are directed to start theirs and are given the cloud server's endpoint and key. The last step exchanges the Robot and User endpoints, which closes the triangle.

### 4.3 Ordering invariant

**A node's allowlist is fixed before any peer can learn its endpoint.**

A node binds with the public keys of its two peers already installed, and only then reports its endpoint. Nobody can dial a node whose allowlist is incomplete.

libzmq does not retry a connection whose CURVE handshake was rejected. A spike confirmed it: a subscriber that dialed before its key was authorized stayed silent forever, even after the key was added. With the invariant, a rejected handshake can only mean a real authorization failure. The node logs every rejection.

### 4.4 Readiness

ZeroMQ PUB sockets drop messages for subscribers that have not finished subscribing (the slow joiner problem). The mesh proves each link end to end before the session is declared active.

- Each node publishes a status heartbeat that includes `hears`, the list of peers it currently receives from.
- A node is ready when it has heard both peers and both peers list it in `hears`. That covers all four directed links touching the node.
- Heartbeats go out every `handshake_interval` (0.1 s) until the node is ready, then every `status_interval` (1 s).
- Each node reports `mesh_ready`. Together the three reports cover all six directed links. The Cloud Service then sends `session_active` to the Robot and the Player, and the session becomes `ACTIVE` once both copies went out. The User's copy goes last, since it is the reply to `connect_robot`. If any of the three copies cannot be sent, the session closes with `setup_failed`, the User gets `PEER_SETUP_FAILED`, and the User can connect again at once.
- A member that loses a peer after reporting `mesh_ready` and before `session_active` reports `session_failed`, and setup aborts.
- Once the session is `ACTIVE`, a `session_failed` report is logged and changes nothing. From then on each member watches its own links (section 6.5) and the Robot's safety rules apply (section 7). A `session_active` that crosses a member's `session_failed` on the wire still activates that member: the Cloud Service decides, and the member is in the state of a link that dropped right after activation.
- The Cloud Service counts a report only when the order of the handshake makes it possible: `session_ready` from a member that was sent an offer, `mesh_ready` from a member that reported its endpoint and was told the endpoints of both peers. Any other report about the current session is ignored with a warning, so no member can talk a session into `ACTIVE` early. A report about another session is stale and is dropped with a debug line.
- If the mesh does not converge within `session_setup_timeout`, the session fails with `SESSION_SETUP_TIMEOUT` and names the members that did not report.

All subscriptions on a link are set before the socket connects. libzmq sends them in one batch in byte order, so `status` is the last filter to arrive. A status heartbeat on a link therefore implies the other filters on that link are installed.

The protocol also tolerates a lost first message: sensor data is periodic, motion commands are renewed, and stop is repeated until the robot confirms it or `stop_confirm_timeout` passes (section 7.1).

Phases:

- Before `session_active`, the members publish only status. The Robot rejects motion commands.
- At `session_active` the Robot arms and starts publishing sensor data. The User enables motion commands once it has seen an armed status from the Robot.

The Player answers every sample, also one that arrives before its own copy of `session_active`. The Cloud Service sends the copies of the Robot and the Player at once, and the Robot publishes its first sample as soon as its copy arrives, so that sample can reach the Player first. A review proposed to drop such samples. That would drop the first sample of an honest Robot, and a Robot that publishes early gains nothing from the answer.

### 4.5 When the Player starts

The brief can be read two ways. The overview says the cloud component is spawned when the robot turns on. The functional requirements say the cloud pub/sub server is spawned when a user requests a connection.

This design follows the functional requirements: the Player process is spawned by `connect_robot` and lives exactly as long as the session. One session, one Player process, one lifetime. No process idles for a robot nobody is operating, and a Player crash can only affect its own session.

The cost is one interpreter start on the connect path, which the benchmark reports. A warm pool of idle Players behind the same `PlayerLauncher` interface removes that cost if it matters.

## 5. Control plane protocol

JSON text frames. Every message has a `type`. Requests from the User carry a `req_id` of at most 64 characters, which the reply echoes. Robot, User and Player use the same session messages.

Robot to Cloud:

- `register {v, robot_id, instance_id, public_key, token?}`
- `heartbeat {seq}`

User to Cloud:

- `hello {v, user_id, public_key, token?}`
- `list_robots {req_id}`
- `connect_robot {req_id, robot_id}`
- `disconnect_robot {req_id, session_id}`

Player to Cloud:

- `player_hello {v, session_id, token, public_key}`

Session member to Cloud (Robot, User, Player):

- `session_ready {session_id, endpoint}`
- `session_failed {session_id, reason}`
- `mesh_ready {session_id}`

Cloud to Robot:

- `registered {robot_id, heartbeat_interval, heartbeat_timeout}`
- `heartbeat_ack {seq}`

Cloud to User:

- `welcome {user_id}`
- `robot_list {req_id, robots[], omitted}`: `omitted` counts the robots left out to keep the message within 64 KiB.
- `disconnected {req_id, session_id}`

Cloud to session member:

- `session_offer {session_id, robot_id, role, peers{role: {public_key, endpoint?}}, status_interval, handshake_interval, peer_timeout, command_ttl}`
- `session_peers {session_id, peers{role: {public_key, endpoint}}}`
- `session_active {session_id, req_id?}`
- `session_closed {session_id, reason, detail}`

Cloud to anyone:

- `error {code, message, req_id?}`

Rules:

- The first message on a connection must be `register`, `hello` or `player_hello`, and must arrive within `auth_timeout`.
- Every `connect_robot` gets exactly one terminal reply: `session_active` or `error`, both carrying its `req_id`. If setup fails after the User received its offer, the User first gets the `session_closed` push for that session and then the `error` reply. There is one exception. When the User's own `session_active` cannot be sent within `member_send_timeout`, the session closes and the `error` follows. A WebSocket send that timed out has already written its frame, so that `session_active` can still arrive, late and first. The client then ends the session at `session_closed` and drops the `error`, since its request is already answered.
- A member ignores `session_peers`, `session_active` and `session_closed` for any session other than its current one. A `session_offer` that arrives while it has a session is answered with `session_failed` ("member already has a session"), and the running session goes on.
- An advertised endpoint must match `tcp://<host>:<port>` with a concrete host and a port from 1 to 65535. The Cloud Service rejects anything else, so a member cannot make its peers dial other schemes or wildcard addresses. A loopback or link local address is accepted only when every member of the session has its control connection over loopback. Otherwise such an address would point a peer on another host at a port on its own host.
- The Cloud Service never blocks a connection's reader on session setup. Setup runs as its own task.
- One timeout covers a request of the User: the send and the wait for its reply. A request whose send is unfinished at the deadline may still reach the Cloud Service, so the User closes its control connection, and the Cloud Service ends the session of that connection whatever the request did.
- `disconnect_robot` ends an active session that belongs to the calling connection. An unknown session and another user's session get the same answer, `SESSION_NOT_FOUND`. During setup the answer is `BAD_REQUEST`: a user cancels a setup by closing its connection.
- A control message is at most 64 KiB and nests at most 32 levels deep. Client and server both enforce it on what they receive, and the Cloud Service also on what it sends: a robot list that would not fit is cut, and any other reply that would not fit becomes an `INTERNAL_ERROR` with the same `req_id`. The limit on the `req_id` keeps that error within 64 KiB: a request with a longer one is refused with `BAD_REQUEST` before it takes effect. The JSON parser's own depth limit follows the C stack: on Linux and macOS, Python 3.14 parses 20 000 levels, and on Windows it stops much earlier. The explicit limit gives every platform the same rule. The mesh applies the same depth limit to the header and the payload of a topic message.
- Eight malformed messages in a row close the connection. A request with a malformed field, such as a robot id with a slash, counts as a malformed message.
- A robot or a user beyond `max_connections` is refused with `CAPACITY_EXCEEDED` and WebSocket close code 1013. Players do not count against it, because `max_sessions` bounds them. All connections together, unidentified ones included, are capped at `max_connections + max_sessions` in the same way.
- A WebSocket handshake that carries an `Origin` header is refused with HTTP status 403 (section 10).
- Once shutdown has begun, `connect_robot` is answered with `SERVER_SHUTDOWN`.

Error codes: `BAD_REQUEST`, `UNAUTHORIZED`, `UNSUPPORTED_VERSION`, `DUPLICATE_ROBOT_ID`, `ROBOT_NOT_FOUND`, `ROBOT_OFFLINE`, `ROBOT_BUSY`, `USER_BUSY`, `PLAYER_SPAWN_FAILED`, `PEER_SETUP_FAILED`, `SESSION_SETUP_TIMEOUT`, `SESSION_NOT_FOUND`, `CAPACITY_EXCEEDED`, `SERVER_SHUTDOWN`, `INTERNAL_ERROR`.

Session close reasons: `user_requested`, `user_disconnected`, `robot_disconnected`, `robot_heartbeat_timeout`, `player_exited`, `setup_failed`, `server_shutdown`.

By default Players dial back to the control plane at the `--host` address, or on loopback when `--host` is a wildcard address. With `--port 0` every listening socket gets a port of its own, and the empty host listens on IPv4 and IPv6: the service reports, and its Players dial, the port of the listener that loopback reaches. `--player-cloud-url` overrides the address for Players that run on another host, or when the server certificate does not cover a loopback name.

## 6. Data plane

### 6.1 Topics

- `robot/{robot_id}/sensor`: published by Robot. Subscribed by Player and User.
- `robot/{robot_id}/command`: published by User. Subscribed by Robot.
- `robot/{robot_id}/processed`: published by Player. Subscribed by User.
- `robot/{robot_id}/status`: published by all three. Subscribed by all three.

```mermaid
flowchart LR
    RP(["<b>Robot</b>"]):::robot --> S["<b>sensor</b><br/><i>state: 25.5</i>"]:::topic
    UP(["<b>User</b>"]):::user --> C["<b>command</b><br/><i>command: forward</i>"]:::topic
    PP(["<b>Player</b>"]):::player --> PR["<b>processed</b><br/><i>state: 25.5, status: normal</i>"]:::topic
    AP(["<b>all three</b>"]):::all --> ST["<b>status</b><br/><i>heartbeats and events</i>"]:::topic
    S --> PS(["<b>Player</b>"]):::player
    S --> US(["<b>User</b>"]):::user
    C --> RS(["<b>Robot</b>"]):::robot
    PR --> US
    ST --> AS(["<b>all three</b>"]):::all
    classDef robot fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d
    classDef user fill:#dbeafe,stroke:#2563eb,stroke-width:2px,color:#1e3a8a
    classDef player fill:#ede9fe,stroke:#7c3aed,stroke-width:2px,color:#4c1d95
    classDef all fill:#f1f5f9,stroke:#64748b,stroke-width:2px,color:#0f172a
    classDef topic fill:#ffffff,stroke:#64748b,stroke-width:1.5px,color:#0f172a
    linkStyle 0,4,5 stroke:#16a34a,stroke-width:2.5px
    linkStyle 1,6 stroke:#2563eb,stroke-width:2.5px
    linkStyle 2,7 stroke:#7c3aed,stroke-width:2.5px
    linkStyle 3,8 stroke:#64748b,stroke-width:2.5px
```

The matrix lives in `common/topics.py` as data. Three places read it:

- Subscribe: a node subscribes on each peer link only to the topics that peer may publish to it.
- Publish: `MeshSession.publish` raises if the role may not publish the topic.
- Receive: a message is dropped if the peer it arrived from may not publish that topic.

### 6.2 What a pub/sub server is here

A `PubSubNode` binds one publishing endpoint and accepts subscriptions from authorized peers. It holds one outgoing subscription link to every peer. In the ZeroMQ implementation that is one PUB socket and one SUB socket per peer.

Every node owns its ZeroMQ context, and with it its own authenticator thread and allowlist under the ZAP domain `mesh`. Several nodes in one process, as in the tests and the benchmark, cannot see each other's allowlists.

One SUB socket per peer gives sender attribution that cannot be forged. A frame that arrives on the link to the User's endpoint was produced by the holder of the User's secret key. The Robot accepts `command` only from that link. A compromised Player cannot inject motion commands.

### 6.3 Wire format

Three frames per message:

1. Topic, UTF-8. ZeroMQ filters on this frame at the publisher. The receiver also requires an exact match.
2. Header, JSON: `{"sender", "session", "seq", "ts_ns", "ref"?}`.
3. Payload, JSON object, as the brief shows it. Example: `{"state": 25.5}`.

Metadata stays in the header so the sensor and processed payloads match the brief exactly. `seq` counts per sender and topic, so receivers can count gaps. `ts_ns` is the wall clock at publish time. `ref` is the `seq` of the message this one answers: a processed message refers to its sensor sample, which lets a benchmark pair them without clock sync.

A receiver drops any frame whose `session` differs from its current session or whose `sender` differs from the peer bound to that link.

### 6.4 Delivery semantics

Pub/sub here is best effort and favors fresh data.

- A subscriber that is disconnected misses messages. Nothing is replayed when it returns.
- On a live connection ZeroMQ and TCP buffer briefly. Queues are capped at 100 messages per link (`ZMQ_SNDHWM`, `ZMQ_RCVHWM`). `ZMQ_MAXMSGSIZE` caps inbound frames. A SUB socket accepts 64 KiB plus a margin of 256 bytes for the encryption overhead. A PUB socket accepts 1024 bytes, which is enough for a subscription and the CURVE handshake.
- A publisher refuses to send a frame above 64 KiB and raises `MessageTooLarge`. libzmq drops the whole connection of a peer that sends an oversized frame, so the sender checks first. The receiver's limit stays as the defense against a hostile peer. The Player's answer to a sample is a few bytes longer than the sample. When that takes it past the limit, the Player skips the sample with one warning and keeps serving.
- The 64 KiB limit holds per frame. libzmq delivers a multipart message only when all its frames have arrived, so a member that bypasses its publisher can make a peer buffer one message of many frames, which the node then drops. Only the three keys of the session can connect, so this takes a member that misbehaves on purpose.
- ZMTP heartbeats (0.5 s interval, 1.5 s timeout) detect half open TCP connections, so a silent link is torn down and redialed.

Buffered data can still arrive late. Late sensor data is harmless. Late motion commands are handled by the lease and the fencing epoch in section 7, which do not depend on synchronized clocks.

### 6.5 Status and liveness

Each entity publishes a status heartbeat every `status_interval`:

- `entity`: `robot`, `user` or `player`
- `state`: for example `online`, `idle`, `moving`, `offline`
- `hears`: peers heard within `peer_timeout`
- entity specific fields. The Robot adds `armed`, `epoch`, `command` and `motors`, and `fault` while a stop is pending (section 7.3).

Events use the same topic with an `event` field: `command_executed`, `command_rejected`, `safety_stop`. The User can publish a free text `note`, which is how the demo shows the Player receiving data from the User.

A peer is lost when nothing has arrived from it for `peer_timeout` (3 s), or when it publishes `state: offline` on a clean exit. It recovers on the next message.

Every entity logs each message it receives. Three entities that each send one heartbeat per second fill a terminal quickly, so `--quiet` or `MESH_QUIET_HEARTBEATS=1` moves the plain heartbeats to DEBUG, and `--no-quiet` keeps them at INFO even when the variable is set. Sensor, processed and command messages always print at INFO, and so does every status message that carries an event, a note or a goodbye.

## 7. Safety

The stated pain point of the product is a robot that keeps moving after the link to its controller degrades. Pub/sub can drop a `stop`, and buffers can deliver a `forward` late. The Robot therefore never trusts a single message to keep it safe.

`MotionGuard` holds the motors in one of these states. A stop that the driver does not confirm stays pending in any of them (section 7.3).

```mermaid
stateDiagram-v2
    [*] --> Disarmed
    Disarmed --> Armed: session_active
    state Armed {
        [*] --> Idle
        Idle --> Moving: motion command<br/>with the current epoch
        Moving --> Idle: stop command
        Moving --> Idle: safety stop, epoch + 1<br/>lease expired, User lost<br/>or driver error
    }
    Armed --> Disarmed: disarm, epoch + 1<br/>session closed or control lost
    Disarmed: Disarmed
    Disarmed: refuses every motion command
    Idle: Idle
    Idle: motion needs the current epoch
    Moving: Moving
    Moving: each renewal restarts the lease
    classDef off fill:#f1f5f9,stroke:#64748b,color:#0f172a
    classDef safe fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef moving fill:#dbeafe,stroke:#2563eb,color:#1e3a8a
    class Disarmed off
    class Idle safe
    class Moving moving
```

### 7.1 Motion lease

A motion command grants motion for `command_ttl` seconds (3 s in the demo). The User's client renews the lease by resending the command every `command_ttl / 3` while the operator wants motion. When renewals stop for any reason, the lease expires and the Robot stops.

A renewal carries `"renewal": true`, and the Robot accepts one only while it runs the motion that the renewal names. The first command of a motion can be lost in an outage shorter than `peer_timeout`, which the Robot never notices. Its renewals would then reach the Robot once the link returns and start the motion long after the operator asked for it. The Robot rejects such a renewal with `not_running`, and the client ends the intent. The client sends the first command only after a recent status of the Robot says that it is armed and that it hears this operator. It waits up to `arm_wait_timeout` (2 s) for that status and then names what was missing.

This is the same idea as the velocity command timeout on a mobile base. It bounds the damage of every failure on the command path: lost `stop`, frozen operator process, broken link, crashed client.

`stop` needs no lease, no epoch and no arming. The Robot reads no other field of a stop payload, so nothing in the payload can cause a rejection. The one stop the Robot rejects is a stop its motor driver failed to carry out: it answers `command_rejected` with reason `driver_error`, keeps `state: moving` with `fault: stop_failed`, and keeps calling the driver. The client repeats `stop` every `stop_retry_interval` (0.2 s), for at most `stop_confirm_timeout` (3 s), until the Robot confirms one of these commands. A `drive` that comes meanwhile is a newer order, and no repeat goes out while its motion lasts: a late `stop` would end it. A stop already sent can still be confirmed. The confirmation is the Robot's `command_executed` event that carries the sequence number of a stop of this call, with `state: idle`. A plain `idle` status proves nothing: the Robot may have published it before the motion began, and a review found a stop that was confirmed that way while the robot was driving. Without a confirmation the CLI prints `STOP NOT CONFIRMED` together with the time the lease can still run.

The client also remembers that a stop is owed. Commands on the command topic are numbered in the order they leave: a pub/sub node sends in the order of the publish calls, and the transport contract tests hold both transports to that. A stop is owed from the first motion command until the Robot confirms a stop with a higher number. A motion command whose send was cancelled half way counts as sent under its own number, so the next confirmed stop answers for it. A `drive` that follows a stop is a new order and owes a stop again. When the operator leaves, the client sends a stop once more if one is owed, whatever the last status said. The CLI exits with code 4 if that stop stays unconfirmed, also when the request that ends the session fails at the same time. A session that the other side ends first leaves nobody to ask. An end before the operator's last line exits with code 3. An end after it, also one that comes while the request to end the session is under way, exits with code 0, or with code 4 when a stop is still owed. Ctrl+C follows the same rule: the client sends the stop while it closes, and the CLI exits with code 4 when that stop stays unconfirmed. A Ctrl+C that cuts short the wait for the confirmation leads to code 4 as well, also when the session ended during the wait. The Robot program ranks its own code 4 above an interrupt in the same way. A robot last seen moving gets the stop as well, also when no order of this session moved it and also after its loss, because the link towards it may still work. The Robot's goodbye, a status with `state: offline`, changes nothing the client knows about the wheels. `disconnect()` reports a stop as confirmed only when no motion command of the session went out after it.

The Robot refuses a session whose `command_ttl` is longer than its own `max_command_ttl` (10 s). The lease bounds how long the Robot moves without hearing from its operator, so the Robot owns the upper limit and the Cloud Service cannot raise it.

### 7.2 Fencing epoch

The Robot keeps an `epoch` counter and publishes it in every status message. A motion command must carry the current epoch. Every safety stop increments the epoch.

A `forward` that was buffered before a safety stop carries the old epoch and is rejected when it finally arrives. A motion command that arrives after the lease has run out, before the watchdog's next tick, causes that safety stop itself and is rejected as `stale_epoch`, whatever epoch it names. After a safety stop the client clears the operator's intent and waits for a new command. The Robot never resumes motion by itself.

Fencing tokens solve the same problem for distributed locks: a holder that paused must not act on an expired lease.

Lease, liveness and epoch together, when the operator's link drops while the robot drives. The lease and the User's liveness are checked independently, and each safety stop raises the epoch:

```mermaid
sequenceDiagram
    participant U as User
    participant R as Robot
    participant W as Watchdog thread
    participant M as Motors
    rect rgba(22, 163, 74, 0.12)
        Note over U,M: Normal driving
        U->>R: forward, epoch 3
        R->>M: drive
        loop every second while the operator holds forward
            U->>R: forward, epoch 3 (renews the 3 s lease)
        end
    end
    rect rgba(220, 38, 38, 0.12)
        Note over U,M: The link drops. Two independent checks stop the motors
        U-xR: forward, epoch 3 (lost)
        W->>W: no renewal for 3 s, the lease expires
        W->>M: stop
        Note over R,W: safety stop lease_expired, epoch 4
        R->>R: no status from the User for 3 s
        R->>M: stop
        Note over R,W: safety stop user_lost, epoch 5
    end
    rect rgba(100, 116, 139, 0.12)
        Note over U,M: The link returns
        U--)R: a forward from epoch 3, delayed in a buffer
        R--)U: command_rejected: stale_epoch
        R--)U: status: idle, epoch 5
        U->>R: forward, epoch 5 (a new decision of the operator)
        R->>M: drive
    end
```

### 7.3 Watchdog thread

`MotionGuard` is the only code that sends commands to the driver. The Robot agent only closes a driver it created itself, after the guard has closed. Lease expiry is enforced by a small thread inside it, independent of the asyncio loop. If the Robot's event loop freezes while the motors are running, renewals stop being processed and the thread stops the motors at the deadline.

A stop that the driver did not carry out is never reported as a stop. The guard keeps the stop pending, reports `state: moving` with `fault: stop_failed`, rejects motion commands, and calls the driver again on every watchdog tick until the call succeeds. Until then the status keeps the command and motor values of the last motion, because the wheels may still run them. The operator's `stop` gets no false confirmation in the meantime.

The same holds when the Robot program shuts down. The watchdog thread ends with the guard, so `close()` itself keeps calling the driver on every tick, for 2 s. If the driver never confirms, the guard logs that the motors may still be running and the program exits with code 4, so a supervisor or a script can tell this exit from a clean one. The rest of the shutdown fits in the time a service manager allows (Docker: 10 s). Closing a control connection waits at most 1 s for the other side's half of the closing handshake, where the WebSocket library would wait 10 s. The guard's close runs in a task of its own, so cancelling the task that runs the Robot does not drop it.

A process crash is outside the reach of software in that process. Real hardware needs a motor controller watchdog for that case. `FakeJetBot` stops its motors at interpreter exit, as the real SDK does. The guard assumes that driver calls return promptly, because it holds its lock while it talks to the motors.

The guard also logs while it holds its lock, and `FakeJetBot` logs inside every driver call. A write to stderr blocks while the terminal is paused with Ctrl+S, while a console window has a text selection, or while the reader of a pipe has stalled, and a write made under the lock keeps the lock that long. The Robot therefore writes its log from a thread of its own (`BackgroundHandler` in `common/logging_utils.py`). A thread that logs puts the formatted line on a queue, which never blocks. A stderr that takes no output then holds back only the log, and the watchdog stops the motors at the deadline. Up to 10,000 lines, about 9 MB, wait in memory meanwhile. Later lines are dropped, and a line in the log says how many. At exit the Robot waits at most 2 s for the lines still queued. The interpreter's own exit would wait for a stalled stderr without end, so the program then leaves with `os._exit` and keeps its exit code. A Ctrl+C during that wait leaves the same way. The other programs write stderr directly: none of them holds a lock that a safety thread needs, and the Player's forced exit (`os._exit`) would lose the lines still in a queue.

### 7.4 Triggers

Each of these stops the motors and increments the epoch:

- Lease expired.
- User peer lost: heartbeats silent for `peer_timeout`, or `state: offline` received.
- Session closed by the Cloud Service.
- Control connection lost, or `heartbeat_ack` missing for `heartbeat_timeout`. The motors stop first and the dead connection is closed afterwards, because closing a half open connection can take seconds.
- Driver error while applying a command.
- The Robot program shuts down. The guard also disarms, so no command moves the motors during the shutdown.

Worst case time to stop after the operator's commands stop arriving is `command_ttl` plus one watchdog tick (50 ms). The common cases are faster: a crashed operator process closes its WebSocket and the Cloud Service notifies the Robot at once, and a clean exit publishes `state: offline`.

If the Robot to User direction fails while User to Robot still works, the operator is blind. The client marks the Robot lost after `peer_timeout`, stops renewing, and the lease expires. Any message keeps a peer alive in the mesh, and yet only a status says what the wheels do. The client therefore treats a Robot status older than `peer_timeout` as none, also while sensor data still arrives: it stops renewing, the CLI shows the Robot's state as unknown, and a new `drive` waits for a fresh status.

### 7.5 Command validation

A command is `{"command": name, "speed"?: number, "epoch"?: int, "renewal"?: bool}`. Names: `forward`, `backward`, `left`, `right`, `stop`. `speed` is optional, defaults to the Robot's configured speed, and must be a number in (0, 1]. `renewal` must be `true` or `false` when present (section 7.1). NaN, infinity and an integer too large for a float are refused like any other value outside the range. Anything else is rejected with a `command_rejected` event and the motors are left unchanged. The client ends the operator's intent when the Robot rejects one of its commands. The commands of an intent are numbered from its first command on, so the client knows them by number, also when the rejection comes back before the publish call of the command has returned.

The event names the reason: `invalid_command`, `invalid_speed`, `not_armed`, `missing_epoch`, `stale_epoch`, `not_running` or `driver_error`. A motion command without an epoch is refused, so a client that ignores the fencing protocol cannot move the robot.

### 7.6 One forward command, end to end

The operator types `forward`. This is where each step runs:

```mermaid
sequenceDiagram
    autonumber
    box rgba(37, 99, 235, 0.12) User process
        participant IN as stdin thread
        participant UL as event loop<br/>UserSession
    end
    box rgba(22, 163, 74, 0.12) Robot process
        participant RL as event loop<br/>MeshSession, RobotAgent
        participant G as MotionGuard<br/>(one lock)
        participant W as watchdog thread
        participant D as driver
    end
    IN->>UL: the line "forward", via call_soon_threadsafe
    Note over UL: drive() waits for a recent status that says the Robot is armed<br/>and hears the User, then copies the epoch from it
    UL->>RL: topic command, header, payload {"command": "forward", "epoch": 0}<br/>encrypted by CurveZMQ, carried by TCP
    Note over RL: MeshSession keeps the message only if the session matches,<br/>it came on the link to the User's endpoint,<br/>and the topic table lets the User publish command
    RL->>G: RobotAgent calls execute(command)
    Note over G: armed and epoch current?<br/>deadline = now + command_ttl (3 s)
    G->>D: forward(0.5), the Robot's default speed
    RL-->>UL: status with event command_executed and command_seq
    par renewals from the User
        loop every command_ttl / 3 (1 s) while the operator wants motion
            UL->>RL: the same command, with "renewal": true
            RL->>G: execute(command)
            Note over G: same motion and speed: no driver call,<br/>the deadline moves to now + 3 s.<br/>A renewal of a motion that does not run is rejected
        end
    and the watchdog
        loop every 50 ms
            W->>G: check(): stop if now >= deadline
        end
    end
```

Two Robot threads reach the motors: the event loop through `execute()` and the watchdog through `check()`. Both hold the guard's lock while they do, so a renewal and an expiry never overlap. The diagram in section 7.2 shows what happens when the renewals stop.

## 8. Failure handling

Control plane errors returned to the caller:

- Unknown robot: `ROBOT_NOT_FOUND`.
- Known robot whose connection is gone or whose heartbeat expired: `ROBOT_OFFLINE`.
- Robot already in a session: `ROBOT_BUSY`. One operator at a time is a safety rule.
- User connection that already has a session: `USER_BUSY`.
- Second live registration of the same `robot_id` from a different process: `DUPLICATE_ROBOT_ID`. The same process reconnecting (same `instance_id`) replaces its stale connection, and the session of the stale connection is closed.
- A robot that is refused as a duplicate retries for `duplicate_grace` (5 s), and its last attempt happens when that time ends. That covers a restarted robot whose old connection the Cloud Service has not timed out yet. If the id is still taken after that, the robot exits with code 3.
- Player process fails to start, exits early, or does not report its pub/sub server within `player_start_timeout`: `PLAYER_SPAWN_FAILED`.
- A member cannot start its node: `PEER_SETUP_FAILED`. A member whose own shutdown ended the session first reports nothing more: the Cloud Service learns of the end from the request or the closed connection that follows.
- Mesh does not converge: `SESSION_SETUP_TIMEOUT`.
- Session limit reached: `CAPACITY_EXCEEDED`.
- `connect_robot` after shutdown began: `SERVER_SHUTDOWN`.
- Malformed or unexpected messages: `BAD_REQUEST`, and the connection survives. Before authentication a malformed first message gets `BAD_REQUEST`, any other first message than `register`, `hello` or `player_hello` gets `UNAUTHORIZED`, and both close the connection with code 1008. A message over 64 KiB closes the WebSocket with code 1009 and gets no `error`.

A session moves through four states. Setup failure and normal close end in the same teardown:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> SETUP: connect_robot accepted<br/>robot reserved
    SETUP --> ACTIVE: all three members<br/>report mesh_ready,<br/>Robot and Player told
    SETUP --> CLOSING: setup_failed
    ACTIVE --> CLOSING: user_requested<br/>user_disconnected<br/>robot_disconnected<br/>robot_heartbeat_timeout<br/>player_exited<br/>server_shutdown<br/>setup_failed, if the<br/>reply to the User fails
    CLOSING --> CLOSED
    CLOSED --> [*]
    SETUP: SETUP
    SETUP: Player spawned
    SETUP: endpoints exchanged
    CLOSING: CLOSING
    CLOSING: robot released at once
    CLOSING: members told session_closed
    CLOSING: Player stopped in the background
    classDef setup fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef active fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef closing fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef closed fill:#f1f5f9,stroke:#64748b,color:#0f172a
    class SETUP setup
    class ACTIVE active
    class CLOSING closing
    class CLOSED closed
```

Failures during a session:

- User exits or its WebSocket drops: session closes, Robot stops, Player exits.
- Robot WebSocket drops or heartbeats time out: session closes, User is notified, Player exits.
- Player exits: session closes with `player_exited`. Robot and User are notified.
- Cloud Service exits: the Player's lifeline pipe closes and the Player exits, so no orphan processes remain. The Robot stops, closes its node and reconnects with exponential backoff and jitter. The User CLI reports the loss and exits.
- One direct link breaks while the control plane is up: peers mark each other lost, the Robot stops if the lost peer is the User, ZeroMQ redials in the background, and heartbeats restore the peer when the link returns.

Invariants in the Cloud Service:

- A robot is reserved for a session synchronously, before the first `await` of setup. Two concurrent connects cannot both pass the busy check.
- Cleanup for a closed connection only touches state that still belongs to that connection. A late disconnect of a replaced connection cannot remove the new registration.
- Session teardown is idempotent and runs the same path for setup failure and normal close. `session_closed` goes to every member that received an offer, concurrently and with a send timeout, so a stalled member cannot delay the Robot's notification. A member whose `session_closed` could not be sent loses its control connection: the Cloud Service cannot tell whether that member still holds the session, and every member ends its session when its control connection closes. The Robot then registers again. A connection that has joined a newer session in the meantime stays open.
- Teardown does its bookkeeping before its first `await`: the session leaves the table, the robot's reservation is released and the capacity count is updated. Then the members are notified, then the Player is stopped in a tracked background task. A user that receives `session_closed` can connect again at once, and a Player that is still exiting keeps counting against `max_sessions`.
- Every setup step has a timeout.
- A session that fails does not wait for a slow Player launch. The launch is raced against the session's failure and cancelled when the failure wins. A Player that came up in the meantime is stopped, also when the setup is cancelled in the very turn of the loop in which the launch completed.
- A setup step that writes to several members at once waits for both sends to end before it fails. No offer leaves after the user was told that the setup failed.
- A robot that registers again receives `registered` before any session message. The session of the connection it replaced is ended right after that, on every path.
- A Robot that has begun to shut down handles no further control message. An offer that arrives in that moment starts no session, and the shutdown does not wait for a Cloud Service that has stopped reading.
- A cancelled setup still closes its session. On Python 3.10 Ctrl+C cancels every task at once (section 9.1), and the robot's reservation, the members and the Player must be released on that path too.
- The heartbeat sweep expires robots concurrently and survives a failed pass. One stalled session cannot delay the others, and one error cannot end liveness checking.
- The registry decides whether a robot is online by one rule, at the moment of each question: the record is marked online and its last heartbeat is at most `heartbeat_timeout` old. The robot list, `connect_robot` and the duplicate check of `register` therefore see a silent robot go offline at the same instant, also before the sweep runs. The sweep still does the cleanup: it marks the record offline, closes the connection and ends the session.

## 9. Resource management

- Every component that holds resources has an idempotent `close()`. `CloudServer`, `MeshSession` and `UserClient` are async context managers, and `serve()` wraps a whole Cloud Service in one.
- Long running background loops belong to a `TaskSet`, which cancels and awaits them on close and logs unexpected exceptions. A one shot task, such as a session's setup or a Player launch, is awaited or cancelled by the code that created it.
- Each `PubSubNode` owns one ZeroMQ context. Close order: publish `state: offline`, cancel receive tasks, close sockets (the PUB socket lingers up to 100 ms so the goodbye is flushed), stop the authenticator thread, destroy the context.
- Nodes bind ephemeral ports chosen by the OS, so sessions never collide on ports.
- Sessions, and therefore Player processes, are capped by `max_sessions`. A Player that is still exiting counts against the cap. Robots and users are capped by `max_connections`, and all connections together by the sum of the two caps.
- Open files: a pub/sub node holds about twenty, and libzmq aborts the process when it cannot open one. macOS starts a process with a limit of 256. The Cloud Service raises its limit at start to what `max_connections` and `max_sessions` need and warns if it cannot. The benchmark, which keeps two nodes per session in one process, does the same and refuses to run when the limit stays too low (`common/limits.py`).

### 9.1 Shutdown rules

Four rules live in `common/tasks.py`. Each one exists because a test run or a review found the failure it prevents.

- **A cleanup runs once and to its end** (`Teardown`). Closing a node, a mesh session, a participant's session, a Player handle, a connection of the Cloud Service, the Cloud Service itself or the operator's client starts the cleanup in a task of its own. Every caller waits for that task with `asyncio.wait`, which leaves the task running when the caller is cancelled. A caller that is cancelled stops waiting, and the cleanup carries on. A later caller waits for the same run and returns when everything is released. A run that was cancelled before its first step released nothing, so every caller that was not cancelled itself starts a new one, and so does the next call: `asyncio.run` cancels every task left at its end, a cleanup task that has just been created among them. A run cancelled after its first step is not repeated, because part of it already happened. Sockets and threads are released in a `finally` block, so even a cancelled cleanup task lets go of them.
- **A timeout never loses a cancellation** (`wait_for`). Before Python 3.12, `asyncio.wait_for` returns normally when its caller is cancelled in the same loop iteration in which the awaited future completes. A loop around such a call then runs forever, and whoever awaits that task hangs. On those versions every timeout in this project goes through a wrapper built on `asyncio.wait`.
- **A lost cancellation is visible** (`TaskSet.close`). A task that still runs 5 s after its cancellation is named in the log and cancelled again. A library that swallows one cancellation can delay a shutdown by 5 s. It cannot hang it silently.
- **A future that nothing awaits leaves no unread failure** (`abandon`). A request whose send timed out and a start that gave up on its welcome leave a future that nobody awaits, and the close that follows can fail it. They cancel that future or read the failure it holds, so asyncio does not log it as never retrieved.

Ctrl+C differs between Python versions. From 3.11 on, the first Ctrl+C cancels only the main task, and cleanup runs in order. On 3.10, `asyncio.run` cancels every task at once. Code that waits for another task's cleanup is itself cancelled at that moment. This is why cleanups are shielded and why a cancelled session setup closes its own session (section 8).

Shutdown of the Cloud Service: it stops accepting sessions, closes every session (each Robot stops, each Player exits), then closes the connections and the listener.

### 9.2 The Player process

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Running: the supervisor spawns it<br/>stdin is the lifeline pipe
    state Running {
        direction LR
        Starting --> Joining: player_hello<br/>with a one time token
        Joining --> Serving: session_active
    }
    Running --> Stopping: lifeline pipe closed<br/>also when the Cloud<br/>Service dies
    Running --> [*]: exits on its own<br/>the session ends
    Stopping --> [*]: exits within<br/>player_stop_timeout
    Stopping --> Forced: still alive after<br/>player_stop_timeout
    Forced --> [*]: terminate, and kill<br/>after 1 s more
    state "Forced stop" as Forced
    Serving: Serving
    Serving: classifies sensor data
    Serving: publishes processed
    classDef run fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef stop fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef kill fill:#fee2e2,stroke:#dc2626,color:#7f1d1d
    class Starting,Joining,Serving run
    class Stopping stop
    class Forced kill
```

- Each Player holds a lifeline: its stdin is a pipe from the Cloud Service that carries no data. When the pipe closes, the Player shuts down, and a thread forces the exit if the event loop does not finish in time. Closing the pipe is also the graceful stop signal, which works the same on Windows and Linux. `terminate` and `kill` follow after timeouts. A Player that is still alive when the stop sequence ends for any reason, a cancellation included, is killed.
- A stop request wins inside the Player: it ends a connect that is still under way without a `player_hello`, and it is handled before a control message that is ready at the same moment. A control connection that opened and is no longer needed is closed on every path, a cancellation included.
- The lifeline watcher is a daemon thread that reads the raw descriptor with `os.read`. At end of file it wakes the event loop, waits 2 s, gives its last log line at most 0.1 s, and then calls `os._exit(70)`. The operating system closes the pipe when the Cloud Service dies in any way, including `kill -9`, so the Player needs no polling of its parent.
- The Player ignores SIGINT and, on Windows, Ctrl+Break. Ctrl+C in the Cloud Service terminal reaches every process of the terminal, and the Player must leave through the orderly path that the Cloud Service drives.
- Player exit codes: 0 clean, 2 bad configuration, 3 control connection lost, 4 rejected by the Cloud Service, 70 forced exit.
- The Player inherits the Cloud Service's stdout and stderr, so it has no log pipe of its own to drain. A write to that stderr still blocks while the stderr takes no output. The lifeline watcher therefore asks the runtime to stop and starts its 2 s clock before it logs, and it writes its two lines from threads of their own. Once the Cloud Service is gone, a stalled stderr can delay the Player's orderly shutdown, and the forced exit still comes on time.
- Of the Cloud Service's `MESH_*` variables only the Player's own settings reach a Player (section 10).

### 9.3 Windows

- asyncio's default event loop on Windows (Proactor) has no `add_reader`, which pyzmq's asyncio sockets need. pyzmq closes the gap with a selector thread from tornado, which calls `select()` on a copy of the loop's sockets. That copy can still hold a socket that libzmq has just closed. Tornado recovers from the error, but in a process with strict handle checks the invalid handle ends the process with 0xC0000008.
- The Robot, the User and the Player therefore run a selector loop on Windows (`common/event_loop.py`), and so do the tests and pyzmq's authenticator thread. A selector loop on Windows sleeps through Ctrl+C until its next timer, so `run` installs a signal wakeup socket. The Cloud Service loads no ZeroMQ and keeps the default loop. It starts Players with `subprocess.Popen` and a thread that waits for the exit, which works on both loops.
- The benchmark keeps the default loop, so `requirements.txt` still lists tornado for Windows. The transport checks for it when it starts on a Proactor loop and fails with a message that names the fix.
- A supervisor on Windows cannot send Ctrl+C to one child of a shared console. `demo.py` and the tests start each program in its own process group and send Ctrl+Break. The entry points treat Ctrl+Break as Ctrl+C (`common/signals.py`), so the same orderly shutdown runs on both platforms.

## 10. Security

Threats covered:

- **Eavesdropping or tampering on a data link**: every link uses CurveZMQ (Curve25519, XSalsa20, Poly1305) with ephemeral keys per connection.
- **Unauthorized subscriber**: each node's ZAP handler accepts exactly the two peer keys of the session.
- **Impersonating a publisher**: subscribers pin the publisher's public key received from the cloud.
- **A session member publishing outside its role**: the receive side topic check combined with per link attribution.
- **Unauthenticated control clients**: every robot and user has its own token, derived as `HMAC-SHA256(secret, "role:id")`. The Cloud Service stores one secret and no token table. A robot's token cannot register another robot's id. Tokens are read from the environment, never from the command line. The secret must have at least 32 characters, and `python -m cloud_service.tokens secret` prints a new random one. The server refuses to start without a secret unless `--dev` is given.
- **A development server that is reachable by accident**: `--dev` turns authentication off. The server accepts it only on a loopback listener and never together with a secret, so one stray flag cannot remove the authentication of a production configuration.
- **A token sent in clear text**: a robot or a user refuses `ws://` to another machine unless `--allow-insecure` is given, with or without a token. The same rule covers the URL a Player dials back to: the Cloud Service checks it before it starts a Player, and the Player checks it again at its own start.
- **A web page that opens the control channel** (cross site WebSocket hijacking): the server refuses every WebSocket handshake that carries an `Origin` header. Browsers always send one. The three programs never do.
- **Player impersonation**: each Player gets a random one time token through its environment, bound to its session. The token is accepted once, and only while that session is in setup. The Player removes it from its environment after reading it. Of all `MESH_*` variables of the Cloud Service only the three Player settings pass. The launcher adds the Player's own configuration and its token. The server secret, client tokens and `MESH_DEV` never reach it. Variables of other programs pass through unchanged: keeping those from a Player takes a separate account or a container.
- **Control plane MITM**: the server accepts `--tls-cert` and `--tls-key`, clients accept `wss://` URLs and `--tls-ca`. The server refuses to bind a non loopback address without TLS unless `--allow-insecure` is given. `--tls-ca` with a `ws://` URL is a configuration error, so the Cloud Service refuses its own `--tls-ca` at startup when its Players would dial back over `ws://`. A robot, a user and a Player dial a loopback URL directly. For other hosts they honour the proxy settings of the environment, `NO_PROXY` included.
- **Topic injection**: `robot_id` and `user_id` must match `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`.
- **Dial target injection**: advertised endpoints are validated (section 5). Loopback and link local addresses are accepted only when all three members connect from the Cloud Service's own host. A name counts as loopback, in any letter case, when common hosts files map it there (`localhost`, `localhost.localdomain`, `localhost4`, `localhost4.localdomain4`, `localhost6`, `localhost6.localdomain6`, `ip6-localhost`, `ip6-loopback`) or when it lies below `.localhost` or `.localhost.localdomain`. An IPv4 mapped IPv6 peer address is judged by the IPv4 address inside it. No address in `0.0.0.0/8` is accepted from anyone. Other host names are not resolved, so the rule covers literal addresses and these reserved names.
- **Numbers that are no numbers**: a float in a control message must be finite. `NaN`, `Infinity` and an integer too large for a float are answered with `BAD_REQUEST`. A review found that a number of 400 digits ended the handler of its connection with an `OverflowError` before this rule existed.
- **Forged log lines and terminal escape sequences**: text that came from a peer (an id, a note, an error message, a failure reason) is written on one line with its control characters escaped, in every log and on the operator's terminal. A failure reason that the Cloud Service relays to other members is cut to 300 characters, counted after the escaping. A value from a peer that an error message quotes is cut to its first 40 characters. Everything else is bounded by the 64 KiB limit of a message, which counts UTF-8 bytes.
- **Secrets in logs**: the secret and every token are excluded from `repr`, so a logged configuration object or message cannot reveal them.
- **Acting on another user's session**: `disconnect_robot` is honored only from the connection that owns the session.

Boundaries stated plainly:

- The three members of a session can read all of that session's traffic. ZeroMQ lets an admitted subscriber choose its own filters, so the matrix restricts who may publish a topic, and honest nodes subscribe only to what they need. The Player is trusted to observe the session.
- The Cloud Service is the trust anchor. A compromised Cloud Service can introduce any key.
- A TLS terminating proxy on the Cloud Service's host makes every member's connection look local, so the loopback endpoint rule can no longer tell members apart. TLS ends in the Cloud Service itself, or the proxy runs on another host.
- Out of scope: denial of service, per user authorization of specific robots, token rotation and expiry.

## 11. Scaling

- Sessions are isolated: own Player process, own nodes on own ports, own allowlists, topics namespaced by `robot_id`.
- The control plane is one asyncio process. It holds one idle WebSocket per robot and user and handles a few messages per second per robot.
- The data plane is peer to peer, so adding sessions adds no load to the Cloud Service. Each session costs six TCP connections in total.
- Player processes are the main cost. Their number equals the number of active sessions and is bounded by `max_sessions`.
- Next steps for a real fleet: run Players as containers behind the same `PlayerLauncher` interface, keep the registry and the sessions in a shared store with TTL leases so several Cloud Service replicas can serve them, and add read only observer roles for multi user sessions. Players already dial back to the control plane over the network. A container still needs a lifeline: the launcher keeps a pipe open to the container's stdin, as `docker run -i` does, or gives the Player another one. With several replicas, a robot and its operator can connect to different replicas, so the replicas need a message bus between them, and each replica gives its Players its own dial-back URL.

## 12. Decisions

**ZeroMQ PUB/SUB for the data plane.** It is brokerless, so each entity really is its own pub/sub server and the triangle is literal. CURVE gives encryption and mutual authentication with no certificate authority. It installs with pip on every OS.

- Zenoh was the closest alternative. It is built for robot to cloud meshes and adds discovery, routing through peers and QoS. It hides the mesh formation that this exercise asks to design, and its Python API is younger. It is the transport I would evaluate first for production, behind the same `PubSubNode` interface. The control plane would then have to accept Zenoh's endpoints, because today it admits only `tcp://<host>:<port>`.
- A NATS cluster of three servers matches the words "three pub/sub servers form a mesh" and needs an external binary per entity.
- MQTT brokers bridged in a triangle loop messages.
- Redis and a single broker are hub and spoke, which breaks the direct requirement.
- WebRTC data channels solve NAT traversal and are not a pub/sub server.

**WebSocket and JSON for the control plane.** Setup needs server push (the cloud directs the Robot to start a node), which rules out plain REST. Throughput is irrelevant here, and JSON over WebSocket is easy to debug and passes through proxies.

**Player as a subprocess that dials back.** A crash or a blocked loop in one Player cannot affect other sessions or the control plane. The OS reclaims everything on exit. The Player speaks the same control protocol as the Robot and the User over the same WebSocket endpoint, so there is one protocol and one code path for all three members, and the launcher can become "start a container" with no protocol change.

**Keys generated where they are used.** Secret keys never travel. The cloud only relays public keys.

**Leases and epochs for motion.** Best effort pub/sub is the right transport for teleoperation only if the robot enforces freshness itself.

**One operator per robot.** Two operators sending conflicting motion commands is a safety hazard.

**asyncio for I/O.** Every component is I/O bound. One event loop thread per process keeps application code free of locks. The one lock is inside `MotionGuard`, which shares its state with the watchdog thread. Three narrow exceptions use a thread of their own. The motion watchdog and the Player lifeline must work when the loop is stuck. The operator CLI reads the terminal on a thread, because a blocking console read has no portable asyncio form. Two blocking calls of a shutdown (the guard's close and the end of a ZeroMQ context) run on the default executor, and pyzmq runs its ZAP and I/O threads.

## 13. Assumptions

- The ping that the robot sends to the cloud at start is the `register` request and its acknowledgment. Heartbeats follow.
- The list of connected robots also shows a robot that went offline less than `offline_retention` (30 s) ago, marked `offline`. A connect to it gets `ROBOT_OFFLINE`. After that the registry forgets it, and a connect gets `ROBOT_NOT_FOUND`.
- The Player is spawned when a user requests a connection (section 4.5).
- The Robot and the User start their pub/sub servers inside their own process when the offer arrives. Only the cloud side starts a new process, the Player, so the Cloud Service never carries topic data (sections 4.2 and 6.2).
- The requirement that the Player receives data from the User is met by the `status` topic, the only topic where the matrix lets the Player hear the User. The CLI command `say <text>` publishes a note there.
- Only the User commands the Robot. The goal section of the brief has the Robot exchange data with both the User and the Player and apply the commands it gets. The topic table names only the User as publisher of `command`, and this design follows the table (section 6.2). The Robot hears the Player on `status`.
- `state` in the sensor payload is a scalar reading. The simulator defaults to a constant `25.5` and accepts noise. The Player classifies it against two thresholds into `normal`, `warning` or `critical`, and a reading that is missing or no finite number into `invalid`.
- Motion commands carry an `epoch` field next to `command`. `{"command": "stop"}` is sent exactly as the brief shows it.
- The brief does not say how long `forward` drives. A motion command is a lease of `command_ttl` seconds that the User's client renews while the operator wants motion (section 7.1).
- Each entity prints received data through its logger. The Player's lines appear in the Cloud Service terminal with a `player` prefix.
- Advertised hosts are hostnames or IPv4 addresses. IPv6 literals are rejected because the data plane sockets are not configured for IPv6. The Robot, the User and the Cloud Service check their data plane hosts at startup: an IPv6 bind address is refused, and a wildcard bind address (`0.0.0.0`, `::`, `*` or the empty string) binds every IPv4 interface and needs an advertise host. Any other bind address must pass the endpoint rule of section 5, also when an advertise host is set. That bind address never goes on the wire, so it may end in the dot of an absolute name, as `localhost.` does.
- All three hosts can reach each other's advertised addresses. This holds on one machine, a LAN or a VPN.
- The five points that the evaluation criteria refer to are read as both the five functional requirements and the five bonus topics. The README addresses each list explicitly.

Three more assumptions belong to the design itself:

- Tokens do not expire. Rotation means changing the secret (section 10).
- A robot id belongs to one process at a time. A reconnect of the same process replaces its stale connection, and a second live process with that id gets `DUPLICATE_ROBOT_ID` (section 8).
- Motor driver calls return promptly, because the motion guard holds its lock while it calls the driver (section 7.3).

## 14. Limits and next steps

- **NAT traversal**: every node binds a port, so every edge needs one inbound connection per direction. ZeroMQ separates socket type from connection direction, so the Player could bind both ends of its two edges and let Robot and User dial out only. That fixes the two cloud edges with no protocol change. The Robot to User edge still needs an overlay network such as WireGuard, ICE with STUN and TURN, or a relay through the Player.
- **Control plane availability**: the registry is in memory. A restart ends sessions, and robots re-register within one backoff interval.
- **Clock sync**: `ts_ns` is comparable only between hosts with synchronized clocks. The benchmark pairs each message with its answer and reads one monotonic clock at both ends.
- **Authorization**: any authenticated user can connect to any idle robot.
- **Blind operator enforcement**: the client stops renewing when it cannot see the Robot. A stricter Robot would require each renewal to echo the latest status `seq` it received.

## 15. Verification

Tests, in three layers:

- **Unit, no sockets**: topic matrix, protocol codec, registry with a fake clock, session state machine, Player classifier, command parsing, `MotionGuard` with a fake clock, mesh logic on the in memory transport, configuration rules, the lifeline watcher, the shutdown rules of section 9.1, the benchmark's arithmetic. One contract suite runs against both transport implementations. The in memory transport leaves out endpoint checks and reconnects, and queues up to 1000 messages per link.
- **System, in one process**: the real `CloudServer`, `RobotAgent`, `UserClient` and Player runtime wired with in memory channels and transport. Fast and deterministic, used for most failure cases: unknown robot, busy robot, spawn failure, each member vanishing, a Player crash, cloud shutdown.
- **Integration, real sockets and processes**: ZeroMQ nodes with CURVE (authorized, missing from the allowlist, wrong server key, no CURVE at all, an oversized frame, thread release on close, a cancelled close that still frees its port and threads), the full triangle with a real Player subprocess, Player spawn failures, a killed Player, cloud shutdown with an orphan check, repeated connect and disconnect with a thread leak check, concurrent sessions, a robot that registers again after a cloud restart, TLS with tokens, a handshake with an `Origin` header. The command line tests start the three programs as a person would, run `demo.py`, run a short pass of the benchmark program, and kill the Cloud Service in the middle of a session.

The test configuration turns three kinds of warning into failures: a coroutine that was never awaited, an exception lost in a thread, and an exception lost in a finalizer.

Platforms: the suite runs on Windows and Linux, on Python 3.10 to 3.14. Running every version matters here. Two shutdown bugs appeared only on 3.10 and 3.11 (section 9.1), and one dependency gap appeared only on Windows (section 9.3). macOS is covered by CI only. Its limit of 256 open files per process was applied to a Linux run to see what it does: libzmq aborted the benchmark's scale scenario, which led to the rule on open files in section 9.

Benchmarks (`python -m benchmarks.latency`). Each scenario reports the median, the maximum, the percentiles its sample count supports (p95 from 20 samples, p99 from 100), and the messages sent, delivered and lost. "Sent" is counted where messages are produced. Both ends of every sample are read from one monotonic clock. The first messages of each scenario are sent and thrown away. The rate of a link, pipeline or command scenario is the number of messages delivered, divided by the time from the first publish to the last delivery, so the burst figure is end to end throughput. The scale scenario divides by the measured length of its window. The setup scenarios report sessions and the time until all are active. On a CPU with performance and efficiency cores, Windows moved the benchmark to the efficiency cores about a second after its start, which doubled every median. The Windows figures in the README are therefore taken with the processes pinned to the performance cores, and the README gives the command.

- **Link**: one hop from publish to receive over loopback TCP, with CURVE on and off, paced and as an unpaced burst.
- **Pipeline**: sensor to processed at the User. Once with all three nodes in one process, paired by `ref`. Once through real Player processes: the benchmark's sensor reports the number of each sample, and the Player's answer carries that number back.
- **Command round trip**: command publish to `command_executed` at the User, paired by command `seq`, through the real `MotionGuard`.
- **Session setup**: `connect_robot` to `session_active`, including the Player process start, one at a time and with several users connecting at the same moment.
- **Scale**: several sessions side by side, each with its own Player process.
