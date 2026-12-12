# Triangle Data Channel

A real time data channel between a Robot, a cloud side Player and a User. The cloud service sets up each session over a control plane. From then on the three members publish and subscribe to each other directly over an encrypted pub/sub triangle, and the robot stops by itself whenever the operator's program goes silent.

- Python 3.10 or newer. Two runtime dependencies: `pyzmq` and `websockets`. On Windows the programs run asyncio's selector loop, which pyzmq needs. The benchmark keeps asyncio's default loop there and needs a third package, `tornado`, which `requirements.txt` installs on Windows.
- Runs on Windows and Linux. The test suite passes on Windows 11 with Python 3.10, 3.11, 3.13 and 3.14, and on Ubuntu with Python 3.10 and 3.12.
- 1319 tests with 100% coverage of lines and branches. CI adds up the coverage of its Windows, Linux and macOS jobs and fails below 100%. The whole suite takes about 80 s, and most failure cases run without a socket.
- The full design, with every protocol message and failure case, is in [docs/DESIGN.md](docs/DESIGN.md).

## Quick start

```bash
python -m pip install -r requirements.txt
python demo.py
```

`demo.py` starts the cloud service and one robot, lists the connected robots with `python -m user list`, and then starts a scripted operator. Each is a separate program, and the demo relays their output with a prefix. The Player is one more process: the cloud service spawns it when the operator connects. The run takes about ten seconds and exits with code 0.

The lines below are from one run, in the order of the assignment's Demonstration section. Timestamps and log levels are cut, most lines are left out, and the lines that start with `#` are comments added for this page. Nothing else is changed.

```text
 cloud | [cloud] robot jetbot-01 registered (127.0.0.1:50422)

# The operator lists the connected robots and connects to one. The Cloud Service spawns a Player.
  user | jetbot-01  online  idle  operator=-  last_seen=0.3s
 cloud | [cloud.sessions] session 1b5fa575a13b695d: setup started, robot=jetbot-01 user=operator
 cloud | [cloud.supervisor] session 1b5fa575a13b695d: started player pid 50644 for robot jetbot-01
player | [player:1b5fa575a13b695d] session 1b5fa575a13b695d: pub/sub server listening on tcp://127.0.0.1:50496
 robot | [robot:jetbot-01] session 1b5fa575a13b695d: pub/sub server listening on tcp://127.0.0.1:50529
  user | [user:operator] session 1b5fa575a13b695d: pub/sub server listening on tcp://127.0.0.1:50533

# The three members hear each other directly, for example the Robot hears the Player.
 robot | [robot:jetbot-01] RECV robot/jetbot-01/status from=player seq=2 {"entity": "player", "state": "online", "processed": 0, "hears": []}
player | [player:1b5fa575a13b695d] mesh ready: links to and from robot, user verified
 cloud | [cloud.sessions] session 1b5fa575a13b695d: active after 0.399 s

# Robot publishes sensor data every second. Player and User both receive it.
player | [player:1b5fa575a13b695d] RECV robot/jetbot-01/sensor from=robot seq=1 {"state": 25.5}
  user | [user:operator] RECV robot/jetbot-01/sensor from=robot seq=1 {"state": 25.5}

# Player processes each sample and republishes it. User receives the result.
  user | [user:operator] RECV robot/jetbot-01/processed from=player seq=1 {"state": 25.5, "status": "normal"}

# User publishes data. Player and Robot receive it.
 robot | [robot:jetbot-01] RECV robot/jetbot-01/status from=user seq=4 {"entity": "user", "state": "online", "note": "hello from the operator", "hears": ["player", "robot"]}
player | [player:1b5fa575a13b695d] RECV robot/jetbot-01/status from=user seq=4 {"entity": "user", "state": "online", "note": "hello from the operator", "hears": ["player", "robot"]}

# User publishes commands. Robot receives them and calls the JetBot style API.
 robot | [robot:jetbot-01] RECV robot/jetbot-01/command from=user seq=1 {"command": "forward", "epoch": 0}
 robot | [jetbot] forward(speed=0.50) -> motors left=+0.50 right=+0.50
 robot | [robot:jetbot-01] RECV robot/jetbot-01/command from=user seq=6 {"command": "stop"}
 robot | [jetbot] stop() -> motors left=+0.00 right=+0.00
  user | Stopped (confirmed idle).

# The session ends and the Player process leaves.
 cloud | [cloud.sessions] session 1b5fa575a13b695d: closed (user_requested)
 cloud | [cloud.supervisor] session 1b5fa575a13b695d: player pid 50644 exited with code 0
```

- By default each entity shows the first status message from each of its two peers, and the later heartbeats stay hidden. `python demo.py --all` shows every heartbeat.
- `python demo.py --script "forward; sleep 2; stop; quit"` runs another operator script. A line that fails, such as `forward 2` with its speed out of range, prints its error, and the script goes on with the next line. The exit code says how the session ended: 0 means it ended normally, and it can be 0 after a failed line.
- `python demo.py --kill-operator` kills the operator program while the robot drives, with no goodbye, and shows the robot stop by itself. It exits with code 0 when the robot stopped within 5 s.
- `--host` takes a loopback IPv4 address or host name. The demo runs the cloud service with `--dev`, which has no authentication and serves loopback only.

## Run it by hand

Three terminals on one machine:

```bash
# Terminal 1: cloud service. --dev means no authentication, loopback only.
python -m cloud_service --dev

# Terminal 2: robot
python -m robot --robot-id jetbot-01

# Terminal 3: operator
python -m user list
python -m user connect jetbot-01
```

The Player has no terminal of its own. The Cloud Service spawns it, so its lines appear in terminal 1 under the logger name `player:<session id>`. Every entity also prints the status heartbeat that each peer sends once a second. `--quiet` on the robot and on `connect` hides them, and `MESH_QUIET_HEARTBEATS=1` in the environment does the same for any of the three programs. `--no-quiet` shows them even when the variable is set.

Operator commands inside `connect`:

- `forward`, `backward`, `left`, `right`, each with an optional speed in (0, 1]. A motion holds until the next command or `stop`, because the CLI renews its lease every second.
- `stop` stops the robot and waits until the robot reports that it executed this stop. If no confirmation arrives within 3 s, it prints `STOP NOT CONFIRMED` and the time the motion lease can still run. Extra words are ignored, so `stop now` stops.
- `say <text>` publishes a note on the status topic. The Player and the Robot print it.
- `status` shows the robot state, the operator's current intent and the six directed links.
- `sleep <seconds>`, `help`, `quit` or `exit`.

Failure cases to try while a session is running:

- Close the operator terminal while the robot drives. The robot logs a safety stop at once.
- Kill the cloud service. The Player exits by itself, the robot stops and keeps reconnecting, and the operator CLI exits with code 3.
- Start a second robot with the same id. It is refused with `DUPLICATE_ROBOT_ID`, keeps trying for 5 s in case the first registration is a stale one, and then exits with code 3.
- `python -m user connect no-such-robot` prints `ROBOT_NOT_FOUND` and exits with code 1.
- Connect a second operator to the same robot. It is refused with `ROBOT_BUSY`.

## Architecture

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

Two planes:

- **Control plane** (dashed gray): one WebSocket per robot, user and Player to the Cloud Service, with JSON messages. It carries registration, heartbeats, the robot list and the session handshake.
- **Data plane** (solid blue): the triangle. Every entity runs its own pub/sub server, a ZeroMQ PUB socket, and subscribes to the other two. A message goes straight from its publisher to each subscriber. The Cloud Service process never carries topic data.

The data plane carries four topics, each named `robot/<robot_id>/<topic>`. Each row is one topic, with its publisher on the left and its subscribers on the right:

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

Session setup, which covers functional requirements 4 and 5:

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

- **The robot starts**: it registers with its id and public key, then sends a heartbeat every second.
- **The operator picks a robot**: the User says `hello`, lists the robots and sends `connect_robot`. The Cloud Service reserves the robot and spawns a Player process.
- **The cloud pub/sub server comes up first**: the Player dials back with a one time token, starts its pub/sub server and reports the endpoint.
- **The triangle closes**: the Cloud Service directs the Robot and the User to start their pub/sub servers. The offer carries the Player's endpoint and public key, and the public key of the third member. Robot and User report their endpoints, and each member receives the endpoints it is still missing.
- **Every link is proven**: each member proves its links with status heartbeats and reports `mesh_ready`. All six directed links are verified before the Cloud Service declares the session active. At `session_active` the Robot arms its motors and starts publishing sensor data.

The reason for each step is in [docs/DESIGN.md](docs/DESIGN.md) section 4.

How the packages depend on each other. Robot, User and Player join a session through the same `participant` module. The Cloud Service imports no data plane module.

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

Repository layout:

- `cloud_service/`: the control plane server. `registry.py` (robots and their status), `sessions.py` (session state machine), `supervisor.py` (Player process lifecycle), `server.py` (authentication and routing), `player/` (the Player process).
- `robot/`: the edge software. `jetbot.py` (a hardware free copy of the JetBot `Robot` API), `safety.py` (the motion guard), `agent.py` (control connection, heartbeats, reconnect).
- `user/`: the operator client. `client.py` and `session.py` form a library, `cli.py` is the terminal on top of it.
- `common/`: what all three share. `topics.py` (the topic matrix as data), `protocol.py` (control messages), `mesh.py` (one entity's membership in a session), `participant.py` (the entity side of the handshake), `pubsub/` (the transport interface with a ZeroMQ and an in memory implementation).
- `tests/`, `benchmarks/`, `demo.py`, `docs/DESIGN.md`.

## Requirement traceability

### Functional requirements

1. **The robot pings the cloud at start and sends heartbeats.** `RobotAgent._register` sends `register` and waits for `registered`. `RobotAgent._heartbeat` then sends a heartbeat at the interval the server announced, and treats a missing `heartbeat_ack` as a lost connection.
2. **The cloud maintains the connection and status of each robot.** `RobotRegistry` records every robot with the age of its last heartbeat, and a robot is online while that age is at most `heartbeat_timeout`. The robot list and `connect_robot` ask the same rule, so they agree at every instant. `CloudServer._sweep` then marks a silent robot offline, closes its connection and ends its session.
3. **The user lists connected robots and connects to one.** `python -m user list` and `python -m user connect <robot_id>`, served by `list_robots` and `connect_robot` in `CloudServer._dispatch`.
4. **On connect, the cloud spawns a pub/sub server, then directs user and robot to spawn theirs with the cloud server's information.** `SessionManager._bring_up` does exactly this, in this order. The offer to Robot and User is only sent after the Player has reported its endpoint.
5. **The three pub/sub servers form a triangle, and each entity publishes and subscribes directly.** `MeshParticipant` starts a `PubSubNode` per entity and connects it to both peers. `MeshSession` proves all six directed links before the session becomes active. `status` in the operator CLI prints the six links.

### Topics

The matrix is data in `common/topics.py`. It is enforced when a node subscribes, when it publishes and when it receives.

- `robot/{robot_id}/sensor`: Robot publishes. Player and User subscribe.
- `robot/{robot_id}/command`: User publishes. Robot subscribes.
- `robot/{robot_id}/processed`: Player publishes. User subscribes.
- `robot/{robot_id}/status`: everyone publishes, everyone subscribes.

### Edge cases named in the assignment

- **Robot not found**: `ROBOT_NOT_FOUND`. A known robot that is disconnected gets `ROBOT_OFFLINE`.
- **Duplicate registration**: a second live process with the same robot id gets `DUPLICATE_ROBOT_ID`. The same process reconnecting replaces its own stale connection.
- **Player spawn failure**: the executable cannot start, the process exits early, or it never reports its pub/sub server. The user gets `PLAYER_SPAWN_FAILED`, the robot is released, and the next connect works.
- **Connection failure**: every member of a session can vanish at any step. The other two are told, the robot stops, the Player process exits, and the robot's reservation is released. The full list is under [Failure handling](#failure-handling-and-resource-management).

### Bonus topics

1. Security: [Security](#security).
2. Scalability: [Scaling to many robots and users](#scaling-to-many-robots-and-users).
3. Error handling and resource management: [Failure handling](#failure-handling-and-resource-management).
4. Latency benchmark: [Benchmarks](#benchmarks).
5. Testing: [Testing](#testing).

## Design decisions

Each entry states the decision, the reason, and what it costs.

**Two planes.** Session setup needs request and response, server push and an audit trail, at a few messages per second. Topic data needs the shortest path. Splitting them keeps data volume off the control plane and keeps the control plane simple. The cost is two protocols.

**ZeroMQ PUB/SUB for the data plane.** It is brokerless, so each entity really is its own pub/sub server and the triangle is literal: three bound PUB sockets, six subscriptions. CURVE gives encryption and mutual authentication with no certificate authority, and `pip` installs it on every OS.

- Zenoh is the closest alternative and the one I would evaluate first for production. It adds discovery, routing and QoS, and it hides the mesh formation that this exercise asks me to design.
- Three NATS servers in a cluster match the wording "three pub/sub servers form a mesh" and need an external binary on every entity.
- MQTT brokers bridged in a triangle loop messages.
- Redis or any single broker is hub and spoke, which breaks the "directly" requirement.
- The cost of ZeroMQ: delivery is best effort, there is no discovery, and every node needs a reachable address.

**One SUB socket per peer.** The socket a frame arrives on identifies its sender, and CURVE makes that identification unforgeable. The Robot accepts `command` only from the link to the User's key. A compromised Player cannot inject motion commands.

**The Player is a subprocess that dials back.** A crash or a stuck loop in one Player cannot touch another session or the control plane, and the OS reclaims everything when it exits. The Player speaks the same control protocol as the Robot and the User, so there is one handshake implementation for all three, and "start a subprocess" can become "start a container" behind the same `PlayerLauncher` interface. The cost is one interpreter start per connect: on Windows a session takes about 0.4 s to set up, and about 0.26 s of that is the Player's interpreter start with its imports. Both numbers are under [Benchmarks](#benchmarks). A warm pool behind the same interface removes it.

**The Player is spawned on the user's request.** The assignment's overview spawns the cloud component when the robot turns on, and its functional requirements spawn it when a user connects. I followed the functional requirements: one session, one Player, one lifetime. No process idles for a robot nobody operates.

**The allowlist is fixed before the endpoint exists.** A node binds with both peer keys installed and only then reports its endpoint. I found the reason in a spike: libzmq does not retry a connection whose CURVE handshake was rejected, so a subscriber that dials too early stays silent forever. With this ordering a rejected handshake can only mean a real authorization failure.

**Readiness is proven, link by link.** A ZeroMQ PUB socket drops messages for subscribers that have not finished subscribing. Each node publishes which peers it hears, and a session becomes active only when all six directed links carry traffic. The first sensor sample and the first command are never lost to a slow joiner.

**The robot enforces freshness itself.** Best effort pub/sub can drop a `stop` and can deliver a `forward` late. A motion command is a lease that the operator's client must renew, and every safety stop raises an epoch that makes older commands invalid. See [Safety](#safety-when-the-link-drops).

**The control plane decides who is in a session.** If a member loses its control connection the session ends and the robot stops. This is strict, and it is the safe default for teleoperation. Sessions that survive a control plane restart are future work.

**Per identity tokens derived from one secret.** A token is `HMAC-SHA256(secret, "role:id")`. The server stores one secret and no token table, and a robot's token cannot register another robot's id.

**Seams for testing.** The transport, the control channel, the Player launcher and the clock are interfaces with an in memory implementation. The whole system runs in one process in milliseconds, which is why most failure cases have a deterministic test.

**asyncio, with three threads of its own on purpose.** Every component is I/O bound, and one event loop per process keeps the application code free of locks. The motion watchdog and the Player's lifeline are threads because they must work when the event loop is stuck, and `MotionGuard` holds the one lock, which it shares with its watchdog. The operator CLI reads the terminal on a thread. Two blocking calls of a shutdown run on the default executor, and pyzmq runs threads of its own.

**Shutdown is a tested path.** A cleanup runs once and to its end even when its caller is cancelled. Every timeout passes a cancellation on. A task that outlives its cancellation is named in the log and cancelled again. A future that nothing awaits any more is cancelled or read, so asyncio logs no failure that nobody retrieved. Each rule comes from a failure that the Python version matrix or a review found: `asyncio.wait_for` can lose a cancellation before Python 3.12, and Python 3.10 cancels every task at once on Ctrl+C. See [docs/DESIGN.md](docs/DESIGN.md) section 9.1.

## Safety when the link drops

The robot never trusts one message to keep it safe. This is what happens when the operator's link drops while the robot drives. Every safety stop raises the epoch, so this one raises it twice:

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

- **Motion lease**: a motion command grants motion for `command_ttl` (3 s). The operator's client renews it every second while the operator wants motion. When renewals stop for any reason, the lease expires and the motors stop. A renewal extends a motion that runs and starts none, so the renewals of a lost first command cannot move the robot once the link returns. The client sends a motion command only after a recent status says the robot is armed and hears the operator, and it stops renewing when the robot's status stops arriving, also while sensor data still flows.
- **Fencing epoch**: the robot publishes an epoch and raises it on every safety stop. A motion command must carry the current epoch, so a `forward` that sat in a buffer during a stop is rejected when it arrives. The robot never resumes by itself.
- **Watchdog thread**: lease expiry runs on a thread inside `MotionGuard`, independent of the event loop. A robot whose event loop is stuck still stops its motors, unless it is stuck inside a motor driver call. The Robot writes its log from a thread of its own, so a terminal or a pipe that takes no output cannot hold the guard's lock. A suspended or crashed robot process stops nothing, so real hardware also needs a motor controller watchdog (docs/DESIGN.md section 7.3).
- **Stop is special**: it needs no lease and no epoch, no field of its payload can cause a rejection, and the client repeats it until the robot reports that it executed one of these stop commands and stands still. An `idle` status alone confirms nothing, because the robot may have sent it before the motion began. If the robot does not confirm within 3 s the CLI says so. A motion without a confirmed stop is remembered: when the operator leaves or presses Ctrl+C, the client sends a stop once more, and the CLI exits with code 4 if that one stays unconfirmed too.
- **A failed stop is never reported as a stop**: if the motor driver raises during a stop, the robot reports `moving` with `fault: stop_failed` and calls the driver again every 50 ms until it succeeds. Until then the status keeps the command and motor values of the last motion, because the wheels may still run them. A robot program that shuts down keeps calling the driver for 2 s more. If the driver never confirms, the program says that the motors may still be running and exits with code 4.
- **The robot owns the upper limit of the lease**: it refuses a session whose `command_ttl` is longer than its own `--max-command-ttl` (10 s).

What triggers a safety stop: the lease expires, the User goes silent or says goodbye, the Cloud Service closes the session, the control connection drops, the driver raises an error, or the robot program shuts down. The lease counts from the last motion command or renewal the robot accepted. When the renewals stop arriving, the motors stop within `command_ttl` plus one watchdog tick of 50 ms, provided the watchdog thread gets to run and the driver's stop call returns. The common cases are much faster, because a closed operator process is reported by the Cloud Service at once.

## Failure handling and resource management

Errors returned to the caller, each with its own code: `ROBOT_NOT_FOUND`, `ROBOT_OFFLINE`, `ROBOT_BUSY`, `USER_BUSY`, `DUPLICATE_ROBOT_ID`, `PLAYER_SPAWN_FAILED`, `PEER_SETUP_FAILED`, `SESSION_SETUP_TIMEOUT`, `CAPACITY_EXCEEDED`, `SERVER_SHUTDOWN`, `UNAUTHORIZED`, `BAD_REQUEST`.

Failures during a session:

- **User exits or its connection drops**: the session closes, the robot stops, the Player exits.
- **Robot connection drops or its heartbeats time out**: the session closes, the user is told, the Player exits. The robot reconnects with exponential backoff and jitter.
- **Player crashes**: the session closes with `player_exited`, the robot stops, the user is told.
- **Cloud Service dies, even with `kill -9`**: the Player notices through its lifeline pipe and exits, so no orphan process stays behind. The robot stops and reconnects. The operator CLI exits with code 3.
- **One direct link breaks while the control plane is up**: the peers mark each other lost, the robot stops if the lost peer is the User, ZeroMQ redials in the background, and heartbeats restore the peer when the link returns.

Resource rules:

- Every component that holds resources has an idempotent `close()`. Background loops belong to a `TaskSet` that cancels and awaits them. A cleanup that has begun runs to its end even when its caller is cancelled, so a Ctrl+C in the middle of a session setup still releases every socket, thread and Player process.
- Every setup step has a timeout. A robot is reserved before the first `await` of setup, so two simultaneous connects cannot both win, and teardown releases the reservation before it notifies anyone.
- Each pub/sub node owns its ZeroMQ context and binds an ephemeral port, so sessions never collide on ports and a closed session returns its sockets and threads. A test opens and closes sessions in a loop and compares thread counts.
- Sessions, and so Player processes, are capped by `--max-sessions`. Robots and users are capped by `--max-connections`, and all connections together, Players and unidentified ones included, by the sum of the two caps. Queues are capped at 100 messages per link. A control message and a data plane frame are capped at 64 KiB each. At start the Cloud Service raises its limit on open files to what the two caps need. If the operating system refuses, it warns and names the hard limit that has to rise. macOS gives a process 256.
- The Player's lifeline is its stdin, a pipe that carries no data. Closing it is the graceful stop signal, and it works the same on Windows and Linux. `terminate` and `kill` follow after timeouts.

## Security

- **Data plane**: every link is encrypted and mutually authenticated with CurveZMQ. Each process creates its key pair at start, and secret keys never leave the process. A node accepts exactly the two peer keys of its session, and a subscriber pins the publisher's key.
- **Control plane authentication**: each robot and user has its own token. The server refuses to start without a secret of at least 32 characters unless `--dev` is given. `--dev` is accepted only on a loopback address and never together with a secret.
- **Control plane transport**: TLS with `--tls-cert` and `--tls-key`. The server refuses to listen on a non loopback address without TLS unless `--allow-insecure` is given. Under the same rule a robot or a user refuses `ws://` to another machine, with or without a token, and `--tls-ca` with a `ws://` URL is a configuration error.
- **Browsers**: the server refuses every WebSocket handshake that carries an `Origin` header, so a web page in an operator's browser cannot open the control channel.
- **Player authentication**: a random one time token per session, passed through the Player's environment and removed from it once read. Of the Cloud Service's own `MESH_*` variables only the three Player settings pass. The launcher adds the Player's own configuration and its token, so the server secret never reaches a Player.
- **Authorization**: the topic matrix is checked on receive, together with the unforgeable sender of each link. A user can only end its own session. Messages are checked against the sender's role.
- **Input validation**: ids must match `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`, which keeps them safe inside topic names. Advertised endpoints must be `tcp://<host>:<port>` with a concrete host, so a member cannot make its peers dial other schemes or wildcard addresses. A loopback or link local endpoint is accepted only when all three members of the session connect from the Cloud Service's own host. The names that common hosts files map to loopback (`localhost`, `localhost.localdomain`, `ip6-localhost` and the rest) count as loopback, and so does every name below `.localhost`. Other host names are not resolved. A number in a control message must be finite, the 64 KiB limit counts the bytes of a message, and JSON may nest at most 32 levels deep. Text from a peer is printed on one line with its control characters escaped, in every log and on the operator's terminal.
- **Secrets**: the secret and the tokens are read from the environment only, never from the command line. They are never logged and are excluded from every `repr`.

Running with authentication and TLS:

```bash
# On the cloud host. The secret stays here. Tokens are derived from it, one per identity.
export MESH_AUTH_SECRET="$(python -m cloud_service.tokens secret)"
python -m cloud_service.tokens robot jetbot-01     # prints the token for the robot
python -m cloud_service.tokens user alice          # prints the token for the operator
python -m cloud_service --host 0.0.0.0 --tls-cert cert.pem --tls-key key.pem \
    --player-bind-host 0.0.0.0 --player-advertise-host cloud.example \
    --player-cloud-url wss://cloud.example:8765

# On the robot
export MESH_TOKEN="<token for robot jetbot-01>"
python -m robot --robot-id jetbot-01 --cloud-url wss://cloud.example:8765 \
    --bind-host 0.0.0.0 --advertise-host robot.example

# On the operator's machine
export MESH_TOKEN="<token for user alice>"
python -m user --user-id alice --cloud-url wss://cloud.example:8765 \
    --bind-host 0.0.0.0 --advertise-host laptop.example connect jetbot-01
```

With a private certificate authority, pass `--tls-ca ca.pem` to all three programs. The robot and the user verify the Cloud Service with it, and the Cloud Service hands it to its Players, which dial back over the same `wss://` URL.

The commands are written for a POSIX shell. In PowerShell, `export NAME="value"` is `$env:NAME = "value"`, and each command goes on one line.

Stated limits: the three members of a session can read all of that session's traffic, the Cloud Service is the trust anchor, and any authenticated user may connect to any idle robot. Denial of service, token expiry and per robot authorization are out of scope.

## Scaling to many robots and users

- **Sessions are isolated.** Each has its own Player process, its own nodes on their own ports, its own key allowlists, and topics namespaced by `robot_id`. A test runs two sessions side by side and checks that nothing crosses.
- **The control plane is light.** One asyncio process holds one idle WebSocket per robot and user and handles a few messages per second per robot.
- **The data plane is peer to peer.** The Cloud Service carries no topic traffic. A session costs it a Player process, a few control messages, and the work of supervising and cleaning up, and nothing per sample. One session costs six TCP connections in total.
- **Player processes are the main cost**, one per active session, bounded by `--max-sessions`.
- **Measured**: with 8 sessions side by side, each with its own Player process and a 20 Hz sensor, the sensor to processed pipeline has a median of 0.5 ms and a p99 of 0.7 ms on Linux, and 1.0 ms and 1.9 ms on Windows. All 800 samples arrive on both. 8 users that connect at the same moment are all active after 0.22 s on Linux and 0.69 s on Windows. One Player process holds about 36 MB. Details under [Benchmarks](#benchmarks).

Next steps for a real fleet:

- Run Players as containers behind the `PlayerLauncher` interface. They already dial back over the network, so the protocol does not change. A Player stops when its stdin reaches end of file, so a container launcher keeps a pipe open to the container's stdin, as `docker run -i` does, or gives the Player another lifeline.
- Keep the registry and the sessions in a shared store with TTL leases, so several Cloud Service replicas can serve them. A robot and its operator can then connect to different replicas, so the replicas also need a message bus between them, and each replica gives its Players its own dial-back URL.
- Add a read only observer role for several users on one robot. Motion stays with one operator.
- NAT traversal: let Robot and User dial out to the Player for the two cloud edges, and use an overlay network or a relay for the Robot to User edge. See [docs/DESIGN.md](docs/DESIGN.md) section 14.

## Benchmarks

```bash
python -m benchmarks.latency
```

One run on each of two systems on the same machine, an Intel Core i5-14600KF with 6 performance and 8 efficiency cores. Both use libzmq 4.3.5, and everything runs on loopback. Latencies are in milliseconds.

- **Linux**: Ubuntu 24.04 under WSL2, Python 3.12.3, pyzmq 27.3.0.
- **Windows**: Windows 11, Python 3.13.5, pyzmq 27.1.0, pinned to the performance cores. "How to read the numbers" gives the reason.

Data plane, three nodes in one process, 2000 messages at 200 Hz per scenario:

- **One hop, Robot to User, CURVE on**: Linux p50 0.19, p95 0.32, p99 0.40. Windows p50 0.26, p95 0.41, p99 0.53. No loss.
- **One hop, CURVE off**: Linux p50 0.15, p95 0.28, p99 0.35. Windows p50 0.26, p95 0.39, p99 0.44. The gap to CURVE on is within the noise between runs.
- **Sensor to processed at the User, two hops through the Player**: Linux p50 0.28, p95 0.46, p99 0.54. Windows p50 0.49, p95 0.70, p99 0.81.
- **Command round trip, User to Robot to User, through the real `MotionGuard`**: Linux p50 0.31, p95 0.46, p99 0.53. Windows p50 0.43, p95 0.63, p99 0.71.
- **Unpaced burst of 5000 messages on one hop**: Linux delivers 11557 messages per second with p50 0.20 and p99 0.38. Windows delivers 7775 per second with p50 0.23 and p99 0.50. No loss on either.

Whole system, with real Player processes:

- **Session setup, `connect_robot` to `session_active`, one at a time**: Linux p50 179, max 182 over 10 sessions. Windows p50 394, max 407.
- **Setup when several users connect at the same moment**: on Linux 4 sessions are all active after 0.19 s and 8 sessions after 0.22 s. On Windows after 0.53 s and 0.69 s.
- **Sensor to processed through a Player in its own process, 20 Hz per robot**: Linux p50 0.57 and p99 0.71 with 1 session, 0.55 and 0.82 with 4 sessions, 0.48 and 0.71 with 8 sessions. Windows p50 0.73 and p99 0.91 with 1 session, 0.84 and 1.30 with 4, 0.99 and 1.94 with 8. No loss in any run.

Measured by hand on the three running programs on Windows, outside the benchmark program:

- **Stop after the operator's process is killed**: the robot logs its safety stop about 5 ms after the kill call (three runs: 5, 5 and 4 ms). The Cloud Service sees the dead process's socket close and ends the session at once.
- **Stop after the operator goes silent**: the operator's process is frozen with `psutil.Process(pid).suspend()` while the robot drives. Its sockets stay open, so the Cloud Service sees no disconnect. The robot stopped by itself 3.05, 3.01 and 3.01 s after the freeze, each time with `lease_expired`. The Cloud Service closed the session 10.4 to 10.6 s after the freeze, when its WebSocket keepalive gave up. The robot stops at most `command_ttl` plus one 50 ms watchdog tick after the last renewal it received, whatever the cloud knows.
- **Interpreter start**: 29 ms for a bare interpreter and 257 ms with the Player's imports, the median of 15 starts of `python -c "import cloud_service.player.__main__"`. This is most of the session setup time.
- **Memory per process** (working set): Cloud Service 29 MB, Player 36 MB, Robot 37 MB, User 37 MB.

How to read the numbers:

- **The Windows run is pinned** with `cmd /c "start /b /wait /affinity FFF python -m benchmarks.latency"`. The mask `FFF` selects the performance cores of this CPU, and the Player processes inherit it. Left alone, Windows moved the benchmark to the efficiency cores about a second after its start: it ran from a shell without a visible window. Recording the processor number of the event loop thread at every publish showed the move, with 99% of the later samples on efficiency cores. The medians then doubled (one hop 0.50, pipeline 1.20). The burst fell to 2366 messages per second and lost up to 26 of its 5000 messages at the queue limit of 100. A run pinned to the efficiency cores measured the same figures. The Linux run is not pinned.
- Between runs the medians moved by up to 0.04 ms on Linux and by about 0.1 ms on Windows with pinning. On Windows every socket event of the benchmark also passes through pyzmq's selector thread (docs/DESIGN.md section 9.3). The programs run a selector loop and have no such thread.
- In the first group all three nodes share one event loop, so every sample includes Python scheduling for both ends. Read those numbers as an upper bound for the loopback path.
- "Sent" is counted where messages are produced, "delivered" where the last hop ends. Both ends of a sample read one monotonic clock. The first messages of a scenario are sent and thrown away. A percentile is printed only when enough samples support it.
- The rate of a link, pipeline or command scenario is the number of messages delivered, divided by the time from the first publish to the last delivery. For the burst that is end to end throughput. The scale scenario divides by the measured length of its window. The setup scenarios report sessions and the time until all of them are active.
- Everything runs on loopback. A real network adds its own latency on top of these numbers.

`--help` lists the knobs. `--json results.json` writes the raw results.

The last scenario keeps two pub/sub nodes per session in the benchmark process: 368 open files with 8 sessions on Linux. The program raises its own limit on open files first, and it exits with a message when the operating system refuses. Without that step libzmq aborts the process on macOS, where a process starts with a limit of 256.

## Testing

```bash
python -m pip install -r requirements-dev.txt
python -m pytest                      # everything
python -m pytest tests/unit           # no sockets, about 30 s
python -m pytest tests/integration    # real sockets and processes
python -m pytest --cov                # with coverage
```

Three layers:

- **Unit tests, no sockets**: the topic matrix, the protocol codec, the registry and the motion guard on fake clocks, the session state machine, the Player's classifier, the user client and CLI, the shutdown rules. One contract suite runs against both transport implementations. The in memory transport leaves out endpoint checks and reconnects, and queues up to 1000 messages per link.
- **System tests in one process**: the real `CloudServer`, `RobotAgent`, `UserClient` and Player runtime wired together with in memory channels. They cover the demo scenario and the failure cases (unknown robot, busy robot, spawn failure, each member vanishing, cloud shutdown) in milliseconds and without flakiness.
- **Integration tests with real sockets and processes**: CURVE authorization on real ZeroMQ sockets, the full triangle with a real Player process, a killed Player, spawn failures, cloud shutdown with an orphan check, repeated sessions with a thread leak check, two sessions at once, TLS with tokens, a short pass of the benchmark program, and the three command line programs driven as a user would drive them, including a killed cloud service.

Warnings that hide bugs are errors in this test suite: a coroutine that was never awaited, or an exception lost in a thread or a finalizer, fails the test that caused it.

CI runs `ruff` and the full suite on Linux, Windows and macOS: [.github/workflows/ci.yml](.github/workflows/ci.yml). I developed on Windows and Linux. macOS is covered by CI only.

Coverage counts lines and branches, including the programs the tests start as processes. Some lines run on one platform only, so CI combines the data of all its test jobs and fails below 100%. A run on one machine reports its own share: `python -m pytest --cov` gives 100% on Windows with Python 3.13, and 99.5% on Linux, which skips the 30 lines that run only on Windows. Three `pragma: no cover` comments mark code that runs only on Linux and macOS or only on Python 3.10, and each names its platform.

## Configuration

Settings come from flags and from environment variables with the prefix `MESH_`: `--cloud-url` is `MESH_CLOUD_URL`. A flag wins over the environment, the environment wins over the default, and a variable is read only when its flag is absent. A malformed variable without its flag stops the program with exit code 2 and names the variable. Each boolean flag with a variable has a `--no-` form, so `--no-dev`, `--no-allow-insecure` and `--no-quiet` turn a variable off. `--help` on each program lists its flags with their variables and built-in defaults, and then the settings that exist only as variables. Three flags break the naming rule: `--quiet` is `MESH_QUIET_HEARTBEATS`, and `--script` and `--json` describe one run and have no variable.

- `python -m cloud_service`: `--host`, `--port` (8765), `--log-level`, `--dev`, `--allow-insecure`, `--tls-cert`, `--tls-key`, `--tls-ca`, `--max-sessions` (16), `--max-connections` (256), the timing flags (`--heartbeat-interval`, `--heartbeat-timeout`, `--offline-retention`, `--auth-timeout`, `--session-setup-timeout`, `--player-start-timeout`, `--player-stop-timeout`, `--status-interval`, `--handshake-interval`, `--peer-timeout`, `--command-ttl`), and the Player placement flags (`--player-bind-host`, `--player-advertise-host`, `--player-cloud-url`). Variables only, passed on to every Player: `MESH_PLAYER_WARNING_THRESHOLD` (30), `MESH_PLAYER_CRITICAL_THRESHOLD` (40) and `MESH_QUIET_HEARTBEATS`.
- `python -m robot`: `--robot-id` (required), `--cloud-url`, `--bind-host`, `--advertise-host`, `--tls-ca`, `--allow-insecure`, `--log-level`, `--sensor-interval`, `--sensor-value`, `--sensor-noise`, `--default-speed`, `--max-command-ttl`, `--duplicate-grace`, `--quiet`.
- `python -m user`: `--user-id`, `--cloud-url`, `--bind-host`, `--advertise-host`, `--tls-ca`, `--allow-insecure`, `--log-level`, then `list [--json]` or `connect <robot_id> [--script "..."] [--quiet]`. Variables only: `MESH_REQUEST_TIMEOUT`, `MESH_CONNECT_TIMEOUT`, `MESH_ARM_WAIT_TIMEOUT`, `MESH_STOP_RETRY_INTERVAL` and `MESH_STOP_CONFIRM_TIMEOUT`.
- Secrets: `MESH_AUTH_SECRET` for the server, `MESH_TOKEN` for a robot or a user. `python -m cloud_service.tokens secret` prints a new secret, and `python -m cloud_service.tokens robot <id>` or `user <id>` prints a token.

Exit codes of the operator CLI and the robot: 0 success, 1 the cloud service refused the request, did not answer within `MESH_REQUEST_TIMEOUT` or sent a reply of the wrong kind, 2 bad configuration, 3 connection lost or registration rejected, 4 a stop that nobody confirmed (the operator left or pressed Ctrl+C before the robot confirmed one, or the robot's motor driver never confirmed the last stop of a shutdown), 130 interrupted with no stop in doubt. The Player has codes of its own, listed in `docs/DESIGN.md` section 9.2.

## Assumptions

The assignment leaves these open. Each one is also stated in the code where it applies.

- "Pings the cloud server" means the `register` request and its answer. Heartbeats follow.
- "List connected robots" also shows a robot that went offline less than 30 s ago (`--offline-retention`), marked `offline`. A connect to it gets `ROBOT_OFFLINE`. After that time the Cloud Service forgets the robot, and a connect gets `ROBOT_NOT_FOUND`.
- The Player is spawned when a user requests a connection and lives as long as the session.
- "Spawn up pub/sub server" means start one. The Robot and the User start theirs inside their own process. Only the cloud side starts a new process, the Player, so the Cloud Service never carries topic data.
- "User publishes data, player receives data" uses the `status` topic, the only topic on which the matrix lets the Player hear the User. The CLI command `say` publishes a note there.
- Only the User commands the Robot. The goal section of the assignment lets the Robot "send/receive data to/from User and Player, and apply those commands to robot". Its topic table names only the User as publisher of `command`, and the code follows the table. The Robot hears the Player on `status`.
- `state` in the sensor payload is one scalar reading. The Player classifies it against two thresholds: below 30 is `normal`, from 30 on `warning`, from 40 on `critical`. Both are settings of the Cloud Service. A reading that is missing or no finite number is answered with `invalid`, so the User still sees that the pipeline is alive.
- A motion command carries an `epoch` next to `command`. `{"command": "stop"}` travels exactly as the assignment shows it.
- The assignment does not say how long `forward` drives. A motion command is a lease of `--command-ttl` seconds (3 by default), and the operator's client renews it while the operator wants motion. When the renewals stop, the Robot stops by itself.
- "Print all data it receives" means one log line per received message. The Player's lines appear on the output of the Cloud Service that spawned it.
- One operator per robot at a time.
- All three hosts can reach each other's advertised addresses: one machine, a LAN or a VPN. Hosts are names or IPv4 addresses. A wildcard bind host (`0.0.0.0`, `::`, `*` or empty) binds every IPv4 interface and needs an advertise host. All three programs check their hosts at startup.
- The evaluation table of the assignment asks for a README "with all the 5 points mentioned above". I read that as the five functional requirements and the five bonus topics. Both lists are answered under [Requirement traceability](#requirement-traceability).

Three more assumptions belong to the design itself, and the code states them too:

- Tokens do not expire. Rotation means changing the secret.
- A robot id belongs to one process at a time. The same process may reconnect, and a second live process with that id gets `DUPLICATE_ROBOT_ID`.
- Motor driver calls return promptly. The motion guard holds its lock while it calls the driver, so a call that never returns blocks it.

## Limits and next steps

- **NAT traversal**: every node binds a port, so every edge needs one inbound connection per direction.
- **Control plane availability**: the registry is in memory. A restart ends sessions, and robots register again within one backoff interval.
- **Delivery**: pub/sub is best effort. A subscriber that was disconnected does not get a replay.
- **Authorization**: any authenticated user may connect to any idle robot.
- **Player placement**: Players run on the Cloud Service host.
- **A proxy in front of the Cloud Service**: a TLS terminating proxy on the Cloud Service's host makes every member's connection look local, so the loopback endpoint rule can no longer tell members apart. Terminate TLS in the Cloud Service itself (`--tls-cert`), or run the proxy on another host.

## AI assistance

The written brief says nothing about AI tools. On the screening call I was told that I need not write the code myself, as long as I understand every design decision and how it works. I used AI tools throughout: Claude Code as the lead, with Codex and Antigravity as workers and reviewers. The design document came first and every module was written against it. Every decision above is one I made or accepted on purpose, and I can explain each of them.
