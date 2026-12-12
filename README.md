# Triangle Data Channel

This project lets an operator drive a robot remotely and see its sensor readings live. Three programs take part:

- The **Robot** publishes sensor readings and carries out motion commands.
- The **Player** runs in the cloud. It classifies each sensor reading and publishes the result.
- The **User** is the operator's program. It sends motion commands and shows what the other two publish.

A fourth program, the **Cloud Service**, introduces the three to each other and manages their session. From then on they send data straight to each other over encrypted links. If the operator's program goes quiet, the robot stops by itself, provided its motor driver carries out the stop. The demo uses a simulated JetBot motor driver, so no physical robot is needed.

Terms used on this page:

- **Control plane**: the messages that register robots, find them, and set sessions up and close them. Each Robot, User and Player keeps one WebSocket connection to the Cloud Service and sends small JSON messages over it.
- **Data plane**: the messages that carry sensor readings, motion commands, processed readings and status. They travel directly between the three members of a session. The Cloud Service never carries them.
- **Pub/sub** (publish and subscribe): a program publishes a message on a named topic, and every program that subscribed to that topic receives it. Each member runs its own pub/sub server with **ZeroMQ**, a messaging library that needs no central server (broker). Delivery is best effort: a message can be lost.
- **CURVE** (CurveZMQ): the encryption and public key authentication that ZeroMQ uses on every data link. Each member accepts connections only from the two peer keys of its session.
- **Heartbeat**: a small periodic message that shows a peer was reachable a moment ago. On the control plane the Robot sends one to the Cloud Service every second. On the data plane each member publishes a status heartbeat every 0.1 s until its links are proven, then every second.
- **Motion lease**: permission to move for a short time, 3 s by default (`command_ttl`). While the operator wants motion, the operator's client renews it every `command_ttl / 3`, which is every second by default.
- **Epoch**: a counter that the robot keeps. Every safety stop raises it, and a motion command must carry the current value. A command sent before a safety stop therefore cannot start the robot again.

At a glance:

- **Runtime**: Python 3.10 or newer, with two runtime dependencies: `pyzmq` and `websockets`. On Windows the Robot, the User and the Player run asyncio's selector loop, which pyzmq needs. The Cloud Service loads no ZeroMQ and keeps asyncio's default loop. So does the benchmark, which therefore needs `tornado` on Windows, and `requirements.txt` installs it there.
- **Platforms**: runs on Windows and Linux. The test suite passes on Windows 11 with Python 3.10, 3.11, 3.13 and 3.14, and on Ubuntu with Python 3.10 and 3.12. CI also runs it on macOS.
- **Tests**: 1319 tests with 100% coverage of lines and branches. The whole suite takes about 80 s.
- **Stop times**: measured on Windows with the simulated driver, the robot stops about 5 ms after the operator's process is killed. When the operator's process is frozen, the robot stops by itself 3.05, 3.01 and 3.01 s later (three runs), when the 3 s lease runs out.
- **Design**: the Cloud Service carries no topic data, ZeroMQ needs no broker, and each session has its own Player process, so a crash stays inside one session ([Design decisions](#design-decisions)). The full protocol, safety rules and failure handling are in [docs/DESIGN.md](docs/DESIGN.md).

```mermaid
flowchart LR
    subgraph CP["Control plane: WebSocket + JSON, sets sessions up"]
        direction LR
        R1(["<b>Robot</b>"]):::robot -- "register<br/>heartbeat" --> CS["<b>Cloud Service</b><br/>registry · sessions<br/>Player supervisor"]:::cloud
        U1(["<b>User CLI</b>"]):::user -- "list_robots<br/>connect_robot" --> CS
        CS -- "spawns one<br/>per session" --> P1(["<b>Player</b>"]):::player
        P1 -- "dials back<br/>player_hello" --> CS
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
    linkStyle 0,1,2,3 stroke:#94a3b8,stroke-width:1.5px,stroke-dasharray:4 4
    linkStyle 4,5,6 stroke:#0ea5e9,stroke-width:3px
```

How to read this page: [Quick start](#quick-start) runs everything with one command. [How it works](#how-it-works) shows the topics and how a session starts. [Safety when the link drops](#safety-when-the-link-drops) explains how the robot stops by itself. [Design decisions](#design-decisions) gives the reason and the cost of each choice, and [Requirement traceability](#requirement-traceability) maps each point of the assignment to the code. Collapsed sections hold the detail.

## Quick start

```bash
python -m pip install -r requirements.txt
python demo.py
```

`demo.py` starts the Cloud Service (`--dev`: no authentication, loopback only), one Robot, `python -m user list`, and a scripted operator. The Cloud Service spawns the Player as a fourth process on connect. Output is relayed with a prefix; the demo takes about ten seconds and exits with code 0.

Other demo modes:

- `python demo.py --kill-operator`: kills the operator process while the robot drives, with no goodbye, and shows the robot stop by itself. It exits with code 0 when the robot stopped within 5 s for one of its own stop reasons (`session_closed`, `user_lost` or `lease_expired`) and the session closed.
- `python demo.py --all`: prints every periodic heartbeat. By default the demo shows the first status message on each of the six directed links and hides the later heartbeats. Every other message stays visible.
- `python demo.py --script "forward; sleep 2; stop; quit"`: runs another operator script. A line that fails, such as `forward 2` with its speed out of range, prints its error and the script continues. The exit code reports how the session ended and can be 0 after a failed line.
- `--host`: takes a loopback IPv4 address or host name.

<details>
<summary>Sample output from python demo.py</summary>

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

# Robot sends a sensor reading once a second. Player and User both receive it.
player | [player:1b5fa575a13b695d] RECV robot/jetbot-01/sensor from=robot seq=1 {"state": 25.5}
  user | [user:operator] RECV robot/jetbot-01/sensor from=robot seq=1 {"state": 25.5}

# Player processes each sample and republishes it. User receives the result.
  user | [user:operator] RECV robot/jetbot-01/processed from=player seq=1 {"state": 25.5, "status": "normal"}

# User sends a note on the status topic. Player and Robot receive it.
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

</details>

## Run it by hand

Open three terminals on one machine:

```bash
# Terminal 1: cloud service. --dev means no authentication, loopback only.
python -m cloud_service --dev

# Terminal 2: robot
python -m robot --robot-id jetbot-01

# Terminal 3: operator
python -m user list
python -m user connect jetbot-01
```

The Cloud Service spawns the Player, so the Player's output appears in terminal 1 under the logger name `player:<session id>`. Every program also prints the status heartbeat that each peer sends once a second. To hide those, pass `--quiet` on the robot or on `connect`, or set `MESH_QUIET_HEARTBEATS=1` for any of the three programs. `--no-quiet` overrides the variable. Events, notes and goodbyes stay visible.

Operator commands inside `connect`:

- `forward`, `backward`, `left`, `right`: drive with an optional speed in `(0, 1]`. The motion holds until the next command or `stop`, because the client renews its lease every second. A safety stop also ends it.
- `stop`: stops the robot and waits until the robot reports that it executed this stop. If no confirmation arrives within 3 s, it prints `STOP NOT CONFIRMED` and the time the motion lease can still run. Extra words are ignored, so `stop now` stops.
- `say <text>`: publishes a note on `status` that the Player and Robot print.
- `status`: shows robot state, operator intent, and the six directed links.
- `sleep <seconds>`, `help`, `quit`, or `exit`.

Failure cases to try while a session runs:

- Close the operator terminal while driving: the robot logs a safety stop at once.
- Kill the Cloud Service: the Player exits by itself, the robot stops and keeps reconnecting, and the operator CLI exits with code 3.
- Start a second robot with the same id: refused with `DUPLICATE_ROBOT_ID`, retries for 5 s in case the old registration is stale, then exits with code 3.
- Run `python -m user connect no-such-robot`: prints `ROBOT_NOT_FOUND` and exits with code 1.
- Connect a second operator to the same robot: refused with `ROBOT_BUSY`.

## How it works

### Topics

The data plane carries four topics named `robot/{robot_id}/{topic}`. The matrix lives as data in [common/topics.py](common/topics.py) and is enforced on subscribe, publish, and receive:

- `robot/{robot_id}/sensor`: the Robot publishes a reading every second. The Player and the User subscribe.
- `robot/{robot_id}/command`: the User publishes `stop` and motion commands, which carry the current epoch. Only the Robot subscribes.
- `robot/{robot_id}/processed`: the Player classifies each reading as `normal`, `warning`, `critical` or `invalid` and publishes the result. The User subscribes.
- `robot/{robot_id}/status`: all three publish heartbeats and events, and each subscribes to the other two.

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

### Session setup

Every session starts in the same order:

1. The Robot registers with its id and public key, then sends a heartbeat every second.
2. The operator lists the robots and asks to connect to one. The Cloud Service reserves that robot and starts a Player process for the session.
3. The Player connects back to the Cloud Service with a one time token. It starts its pub/sub server with the public keys of its two peers already installed, and reports its address.
4. The Cloud Service sends the Robot and the User the Player's address and the keys they need. They start their own servers the same way and report their addresses, and the Cloud Service tells each member the addresses it still misses.
5. Each member publishes status heartbeats until it hears both peers and both peers report hearing it. Then it reports `mesh_ready`. When all three have, all six directed links are proven, and the Cloud Service sends `session_active`. The Robot arms its motion guard, which lets it accept motion commands, and starts publishing sensor data.

The reason for each step is in [docs/DESIGN.md, section 4](docs/DESIGN.md#4-session-setup).

<details>
<summary>The same handshake, message by message</summary>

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
        loop every second by default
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
        par
            C->>P: session_peers (Robot and User endpoints)
        and
            C->>R: session_peers (User endpoint)
        and
            C->>U: session_peers (Robot endpoint)
        end
    end
    rect rgba(100, 116, 139, 0.12)
        Note over R,U: Status heartbeats prove all six directed links
        R->>C: mesh_ready
        P->>C: mesh_ready
        U->>C: mesh_ready
        par
            C->>R: session_active (the robot arms its motion guard)
        and
            C->>P: session_active
        end
        C->>U: session_active (the reply to connect_robot, sent last)
    end
    Note over R,U: From here on, topic data goes straight between the three members
```

</details>

### Code layout

- `cloud_service/`: control plane server (`registry.py`, `sessions.py`, `supervisor.py`, `server.py`) and `player/` (the Player process and sensor classifier). Imports no data plane module.
- `robot/`: edge software (`jetbot.py` hardware free copy of the JetBot `Robot` API, `safety.py` motion guard, `agent.py` control connection, heartbeats, and reconnect).
- `user/`: operator library (`client.py`, `session.py`) and terminal (`cli.py`).
- `common/`: shared modules (`topics.py`, `protocol.py`, `mesh.py`, `participant.py`, and `pubsub/` with ZeroMQ and in memory transports). Robot, User, and Player all join sessions through `participant.py`.
- `tests/`, `benchmarks/`, `demo.py`, [docs/DESIGN.md](docs/DESIGN.md).

<details>
<summary>Component map</summary>

The map shows the main links between the components and the two transport implementations. It leaves out some imports.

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

</details>

## Safety when the link drops

A network can lose a `stop` or deliver an old `forward` late. So the robot never relies on a single message to stay safe: it combines a motion lease, an epoch and a watchdog thread of its own. Every motor call goes through `MotionGuard` in [robot/safety.py](robot/safety.py). The guard assumes that motor driver calls return promptly. If the driver fails to carry out a stop, the stop stays pending until a retry succeeds.

```mermaid
stateDiagram-v2
    [*] --> Disarmed
    Disarmed --> Armed: session_active
    state Armed {
        [*] --> Idle
        Idle --> Moving: motion command<br/>with the current epoch
        Moving --> Idle: stop command
        Moving --> Idle: safety stop, epoch + 1<br/>lease expired, User lost<br/>or driver error
        Moving --> StopPending: the driver's stop call fails
        StopPending --> Idle: a retry succeeds
    }
    Armed --> Disarmed: disarm, epoch + 1<br/>session closed, control lost<br/>or shutdown
    Disarmed: Disarmed
    Disarmed: refuses every motion command
    Idle: Idle
    Idle: motion needs the current epoch
    Moving: Moving
    Moving: each renewal of this motion restarts the lease
    StopPending: Stop pending
    StopPending: reported as moving, fault stop_failed
    StopPending: refuses motion, retries every 50 ms
    classDef off fill:#f1f5f9,stroke:#64748b,color:#0f172a
    classDef safe fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef moving fill:#dbeafe,stroke:#2563eb,color:#1e3a8a
    classDef fault fill:#fee2e2,stroke:#dc2626,color:#7f1d1d
    class Disarmed off
    class Idle safe
    class Moving moving
    class StopPending fault
```

The picture leaves out some cases. A safety stop while idle also raises the epoch, and an ordinary `stop` command leaves it unchanged. A stop can fail in any state, also during a disarm: the guard then reports `moving` with `fault: stop_failed` and refuses motion until a retry succeeds.

- **Motion lease**: each accepted motion command lets the robot move for `command_ttl`, 3 s by default. While the operator wants motion, the client renews the lease every `command_ttl / 3`. A renewal only extends the same motion while it runs, so a resend can never start the robot.
- **First command**: the client sends a motion command only after a recent status says that the robot is armed and hears the operator. It stops renewing when the robot's status stops arriving, also while sensor data still flows.
- **Epoch**: every safety stop raises the robot's epoch, also when the robot is idle. A delayed command from before the stop carries an old epoch and fails with `stale_epoch`, so the robot never resumes by itself. Moving again takes a new command from the operator.
- **Watchdog thread**: a thread inside `MotionGuard` checks the lease every 50 ms, apart from the event loop. A robot whose event loop is stuck still stops its motors, unless it is stuck inside a motor driver call. The Robot writes its log from a thread of its own, so a terminal or pipe that takes no output cannot hold the guard's lock.
- **Stop time**: once renewals stop arriving, the motors stop within `command_ttl` plus one 50 ms watchdog tick, provided the watchdog thread runs and the driver's stop call returns. A crashed or suspended robot process stops nothing, so real hardware also needs a motor controller watchdog ([docs/DESIGN.md, section 7.3](docs/DESIGN.md#73-watchdog-thread)).
- **Confirmed stop**: `stop` needs no lease, epoch or arming. The client repeats it until the robot confirms that it executed this stop. It gives up after 3 s, or earlier when the session closes or the stop cannot be sent. An `idle` status alone confirms nothing, because the robot may have sent it before the motion began. Without a confirmation the CLI prints `STOP NOT CONFIRMED` and the time the lease can still run.
- **A stop in doubt**: a motion without a confirmed stop is remembered. When the operator leaves or presses Ctrl+C, the client sends a stop once more, and the CLI exits with code 4 if that one stays unconfirmed too.
- **Driver stop faults**: if the motor driver raises during a stop, the robot reports `moving` with `fault: stop_failed` and calls the driver again every 50 ms until it succeeds. Until then the status keeps the command and motor values of the last motion, because the wheels may still run them. A robot program that shuts down keeps calling the driver for 2 s more. If the driver never confirms, the program says that the motors may still be running and exits with code 4.
- **Upper limit of the lease**: the robot refuses a session whose `command_ttl` is longer than its own `--max-command-ttl`, 10 s by default.
- **Triggers**: a safety stop follows when the lease expires, the User goes silent or says goodbye, the Cloud Service closes the session, the control connection drops, the driver raises during a motion, or the robot program shuts down. When the operator's process exits, its WebSocket closes and the Cloud Service ends the session at once: in the measured runs the robot stopped about 5 ms after the kill. The full rules are in [docs/DESIGN.md, section 7](docs/DESIGN.md#7-safety).

One possible order of events when the operator's link drops silently while the robot drives. The lease check and the peer check run independently. Here the lease runs out first, and the peer check then causes a second safety stop. Every safety stop raises the epoch, so this run raises it twice. With other timing the order and the number of stops can differ:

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
        loop every second by default, while the operator holds forward
            U->>R: forward, epoch 3 (renews the 3 s lease)
        end
    end
    rect rgba(220, 38, 38, 0.12)
        Note over U,M: The link drops. Two independent checks stop the motors
        U-xR: forward, epoch 3 (lost)
        W->>W: no renewal for 3 s, the lease expires
        W->>M: stop
        Note over R,W: safety stop lease_expired, epoch 4
        R->>R: no message from the User for 3 s (peer_timeout)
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

## Failure handling and resource management

What happens when any component or link fails during an active session (setup and registration edge cases are listed under [Requirement traceability](#requirement-traceability); full invariants are in [docs/DESIGN.md, section 8](docs/DESIGN.md#8-failure-handling)):

```mermaid
flowchart TB
    subgraph M["A member is lost"]
        direction LR
        FR(["<b>Robot's control connection drops<br/>or its heartbeats time out</b>"]):::robot --> R2["<b>Robot reconnects</b><br/>exponential backoff and jitter"]:::robot
        FR --> SC["<b>Cloud Service<br/>ends the session</b>"]:::cloud
        FU(["<b>User exits or its<br/>control connection drops</b>"]):::user --> SC
        FP(["<b>Player crashes</b>"]):::player --> SC
        SC --> R1["<b>Robot disarms</b><br/>and requests a stop"]:::robot
        SC --> P1["<b>Player exits</b><br/>if still running"]:::player
        SC --> U1["<b>Members still reachable</b><br/>are told"]:::all
    end
    subgraph D["The Cloud Service dies"]
        direction LR
        FC(["<b>Cloud Service dies</b><br/>including kill -9"]):::cloud --> P2["<b>Player exits</b><br/>its lifeline pipe closes"]:::player
        FC --> R3["<b>Robot requests a stop</b><br/>and reconnects"]:::robot
        FC --> U2["<b>User CLI exits</b><br/>exit code 3"]:::user
    end
    subgraph L["One direct link fails"]
        direction LR
        FL(["<b>One direct link fails</b><br/>control plane still up"]):::all --> L1["<b>The receiver marks</b><br/>its peer lost"]:::all
        L1 --> L3["<b>Robot requests a safety stop</b><br/>if it lost the User"]:::robot
        L1 --> L2["<b>ZeroMQ redials</b><br/>heartbeats restore the peer"]:::all
    end
    M ~~~ D ~~~ L
    classDef cloud fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#78350f
    classDef robot fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d
    classDef user fill:#dbeafe,stroke:#2563eb,stroke-width:2px,color:#1e3a8a
    classDef player fill:#ede9fe,stroke:#7c3aed,stroke-width:2px,color:#4c1d95
    classDef all fill:#f1f5f9,stroke:#64748b,stroke-width:2px,color:#0f172a
    style M fill:transparent,stroke:#cbd5e1
    style D fill:transparent,stroke:#cbd5e1
    style L fill:transparent,stroke:#cbd5e1
```

A stop succeeds only when the motor driver carries it out. A failed stop stays pending, and the motion guard retries it every 50 ms. When a member is lost during setup, only the members that were already offered the session get a closing notice.

Resource rules:

- **Cleanup**: every component that holds resources has a `close()` that is safe to call more than once. Background loops belong to a `TaskSet` that cancels and awaits them. A cleanup that has begun runs to its end even when its caller is cancelled, so a Ctrl+C in the middle of a session setup still releases every socket, thread and Player process ([docs/DESIGN.md, section 9.1](docs/DESIGN.md#91-shutdown-rules)).
- **Timeouts and reservation**: every setup step has a timeout. Robot reservation happens synchronously before the first `await` so concurrent connects cannot both win, and teardown releases the reservation before notifying anyone.
- **Isolated nodes**: each node owns a ZeroMQ context on an ephemeral port. A test opens and closes sessions in a loop and compares thread counts.
- **Capacity and message caps**: `--max-sessions` (16 default) caps sessions and Players, `--max-connections` (256 default) caps robots and users, and total connections cap at their sum. Queues cap at 100 messages per link; control messages and data frames cap at 64 KiB each.
- **Open files**: at startup the Cloud Service raises its open file limit to match both caps, warning and naming the hard limit if the OS refuses (macOS starts at 256).
- **Player lifeline**: the Player's stdin is a pipe that carries no data. Closing it tells the Player to stop, the same way on Windows and Linux, and the operating system closes it when the Cloud Service dies, also after `kill -9`. The supervisor follows with `terminate` and `kill` after timeouts. If its own shutdown takes more than 2 s, the Player forces its exit ([docs/DESIGN.md, section 9.2](docs/DESIGN.md#92-the-player-process)).

<details>
<summary>Cloud Service error codes</summary>

Errors returned to callers: `ROBOT_NOT_FOUND`, `ROBOT_OFFLINE`, `ROBOT_BUSY`, `USER_BUSY`, `DUPLICATE_ROBOT_ID`, `PLAYER_SPAWN_FAILED`, `PEER_SETUP_FAILED`, `SESSION_SETUP_TIMEOUT`, `CAPACITY_EXCEEDED`, `SERVER_SHUTDOWN`, `UNAUTHORIZED`, `BAD_REQUEST`. The full list (including `UNSUPPORTED_VERSION`, `SESSION_NOT_FOUND`, and `INTERNAL_ERROR`) is in [docs/DESIGN.md, section 5](docs/DESIGN.md#5-control-plane-protocol).

</details>

## Design decisions

Each entry states the decision, the reason, and the cost.

- **Two planes**: setting up a session needs request and response, server push and an audit trail, at a few messages per second. Topic data needs the shortest path. Splitting the two keeps data volume off the Cloud Service and keeps the control plane simple. Cost: two protocols.
- **ZeroMQ for the data plane**: it needs no broker, so each member really runs its own pub/sub server and the triangle is literal: three publishing sockets and six subscriptions. CURVE adds encryption and mutual authentication with no certificate authority, and `pip` installs it on every OS. Cost: delivery is best effort, there is no discovery, and every member needs a reachable address. Alternatives considered:
  - *Zenoh*: the closest alternative and the first one I would evaluate for production. It adds discovery, routing and quality of service controls, and it hides the mesh formation that this exercise asks me to design.
  - *Three NATS servers in a cluster*: they match how the assignment describes three connected pub/sub servers, and they need an external server binary on every member.
  - *MQTT brokers bridged in a triangle*: the bridges loop messages.
  - *Redis or any single broker*: all traffic passes one central server, which breaks the requirement that the members talk directly.
- **One SUB socket per peer**: the receiving socket plus CURVE proves the sender unforgeably. The Robot accepts `command` only from the User's key, blocking a compromised Player from injecting motion commands.
- **One Player process per session, which dials back**: a crash or a stuck loop in one Player cannot touch another session or the Cloud Service, and the operating system reclaims everything when it exits. The Player speaks the same control protocol as the Robot and the User, so one handshake serves all three, and the `PlayerLauncher` interface can start containers later. Cost: one interpreter start per connect. On Windows a session takes 394 ms to set up (median), and about 257 ms of that is starting Python with the Player's imports. A warm pool of started Players behind the same interface would do that work before the connect ([Benchmarks](#benchmarks)).
- **Player spawned when a user connects**: the assignment's overview spawns it when the robot turns on, and its functional requirements spawn it when a user connects. I followed the functional requirements: one session, one Player, one lifetime, and no process idles for a robot that nobody operates.
- **Keys installed before the address is shared**: each node starts listening with both peer keys already installed, and only then reports its address. A short experiment (a spike) showed why: libzmq does not retry a connection whose CURVE handshake was rejected, so a subscriber that dials too early stays silent forever. With this order, no peer can dial a node before its key is allowed there.
- **Every directed link proven before the session starts**: a ZeroMQ publisher drops messages for a subscriber that has not finished subscribing (the slow joiner problem). Each node publishes which peers it hears, and the Cloud Service activates the session only when all six directed links carry traffic. A node sets all its subscriptions on a link before it connects, and libzmq sends the status subscription last, so a received status heartbeat shows that the link's other subscriptions are in place. Delivery stays best effort after that ([docs/DESIGN.md, section 4](docs/DESIGN.md#4-session-setup)).
- **Robot enforces freshness itself**: best effort pub/sub can drop `stop` or delay `forward`, so motion uses a renewed lease and every safety stop raises the epoch ([Safety when the link drops](#safety-when-the-link-drops)).
- **Control plane owns session membership**: losing a control link ends the session and stops the robot, which is the safe default for teleoperation. Sessions surviving a control plane restart are future work.
- **Per identity tokens from one secret**: `HMAC-SHA256(secret, "role:id")` avoids a token table and prevents one robot's token from registering another id.
- **Seams for testing**: transport, control channel, Player launcher, and clock have in memory implementations, letting full system failure tests run deterministically in milliseconds.
- **asyncio, with a few threads on purpose**: each process runs one event loop for its network I/O, so most application code needs no locks. Work that must go on when the loop or the terminal is stuck runs on threads of its own: the motion watchdog, the Player's lifeline watcher, the Robot's log writer and the operator CLI's terminal reader. `MotionGuard` holds the one lock, which it shares with its watchdog. Two blocking calls of a shutdown run on the default executor, and pyzmq runs threads of its own.
- **Shutdown is a tested path**: a cleanup runs once and to its end, even when its caller is cancelled. Every timeout passes a cancellation on. A task that outlives its cancellation is named in the log and cancelled again, and a future that nothing awaits any more is cancelled or read. Each rule comes from a failure that the Python version matrix or a review found: `asyncio.wait_for` can lose a cancellation before Python 3.12, and Python 3.10 cancels every task at once on Ctrl+C ([docs/DESIGN.md, section 9.1](docs/DESIGN.md#91-shutdown-rules)).

## Security

- **Data plane**: CurveZMQ encrypts and mutually authenticates every link. Secret keys never leave their process, allowlists accept only the two session keys, and subscribers pin publisher keys.
- **Control plane tokens**: each robot and user uses an HMAC token read from the environment only; tokens are excluded from CLI flags, logs, and `repr`. The server requires a secret of at least 32 characters unless `--dev` is given (loopback only, never alongside a secret).
- **TLS**: non loopback servers require `--tls-cert` and `--tls-key`, and remote robots or users require `wss://`, unless `--allow-insecure` is given. Passing `--tls-ca` with `ws://` is an error.
- **Player isolation**: each Player receives a random one time token in its environment and deletes it once read. Of the Cloud Service's own `MESH_*` variables, only the three Player settings pass, keeping the server secret out of Player processes.
- **Browser blocking**: WebSocket handshakes carrying an `Origin` header are refused, blocking web pages in a browser.
- **Authorization**: each node checks the topic matrix on receive using the link's unforgeable sender key. Control messages are checked against the sender's role, and users can close only their own session.
- **Input validation** ([docs/DESIGN.md, section 10](docs/DESIGN.md#10-security)):
  - Robot and user ids must match `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`, which keeps them safe inside topic names.
  - An advertised endpoint must be `tcp://<host>:<port>` with a concrete host. A loopback or link local endpoint is accepted only when all three members connect from the Cloud Service's own host.
  - Numbers in control messages must be finite. Control messages and data frames are capped at 64 KiB each, and JSON may nest at most 32 levels deep.
  - Text from a peer is printed on one line, with its control characters escaped.
- **Stated limits**: all three session members can read that session's traffic, the Cloud Service is the trust anchor, and any authenticated user may connect to any idle robot. Denial of service, token expiry, and per robot authorization are out of scope. Sender authentication relies on each member keeping its secret key private and on the Cloud Service handing out the right public keys.

<details>
<summary>Commands for running with authentication and TLS</summary>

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

With a private certificate authority, pass `--tls-ca ca.pem` to all three programs. The Robot and User verify the Cloud Service with it, and the Cloud Service hands it to its Players, which dial back over the same `wss://` URL.

The commands are for a POSIX shell. In PowerShell, `export NAME="value"` is `$env:NAME = "value"`, and each command goes on one line.

</details>

## Scaling to many robots and users

- **Isolated sessions**: separate Player process, ephemeral ports, CURVE allowlists, and `robot_id` topic namespace (verified by a two session concurrency test).
- **Light control plane, direct data plane**: one asyncio process holds idle WebSockets at a few messages per second per robot and carries zero topic traffic. Each session costs six TCP connections.
- **Main cost**: one Player process per active session (about 36 MB working set), bounded by `--max-sessions`.
- **Measured at 8 concurrent sessions** (20 Hz sensor per robot, separate Player processes): sensor to processed latency is 0.48 ms median and 0.71 ms p99 on Linux, and 0.99 ms and 1.94 ms on Windows, with all 800 samples delivered. 8 simultaneous connects activate in 0.22 s on Linux and 0.69 s on Windows ([Benchmarks](#benchmarks)).

Next steps for a real fleet:

- Run Players as containers behind `PlayerLauncher` (they already dial back over the network; keep a pipe open to stdin as `docker run -i` does, or supply another lifeline).
- Keep the registry and the sessions in a shared store, as records that expire unless they are renewed (TTL leases), so several Cloud Service replicas can serve the fleet. A robot and its operator can then reach different replicas, so the replicas also need a message bus between them, and each replica gives its Players its own dial back URL.
- Add a read only observer role for multiple viewers while motion stays with one operator.
- Add NAT traversal: Robot and User dial out to the Player for the two cloud edges, plus an overlay network or relay for the Robot to User edge ([docs/DESIGN.md, section 14](docs/DESIGN.md#14-limits-and-next-steps)).

## Benchmarks

```bash
python -m benchmarks.latency
```

Measured in one run on each of two systems on the same machine, an Intel Core i5-14600KF with 6 performance and 8 efficiency cores, with libzmq 4.3.5 on loopback. Linux is Ubuntu 24.04 under WSL2 with Python 3.12.3 and pyzmq 27.3.0. Windows is Windows 11 with Python 3.13.5 and pyzmq 27.1.0, pinned to the performance cores. Latencies are in milliseconds. The full results below say which scenarios lost no messages:

- **One hop, Robot to User (CURVE on)**: Linux p50 0.19, p99 0.40; Windows p50 0.26, p99 0.53.
- **Command round trip through `MotionGuard`**: Linux p50 0.31, p99 0.53; Windows p50 0.43, p99 0.71.
- **Sensor to processed through a real Player process (20 Hz)**: 1 session Linux p50 0.57 / p99 0.71, Windows p50 0.73 / p99 0.91; 8 sessions Linux p50 0.48 / p99 0.71, Windows p50 0.99 / p99 1.94.
- **Session setup (`connect_robot` to `session_active`)**: Linux p50 179 (max 182 over 10 sessions); Windows p50 394 (max 407). On Windows, Python startup with Player imports takes 257 ms (bare interpreter: 29 ms).
- **Safety stop and memory (measured by hand on Windows)**: about 5 ms after operator kill (5, 5, and 4 ms); 3.05, 3.01, and 3.01 s after freezing the operator (`lease_expired`; Cloud Service closes the session at 10.4 to 10.6 s). Working set: Cloud Service 29 MB, Player 36 MB, Robot 37 MB, User 37 MB.

<details>
<summary>Full benchmark results and how they were measured</summary>

Data plane (three nodes in one process, 2000 messages at 200 Hz per scenario, latencies in ms):

- **One hop, Robot to User, CURVE on**: Linux p50 0.19, p95 0.32, p99 0.40. Windows p50 0.26, p95 0.41, p99 0.53. No loss.
- **One hop, CURVE off**: Linux p50 0.15, p95 0.28, p99 0.35. Windows p50 0.26, p95 0.39, p99 0.44. The gap to CURVE on is within run to run noise.
- **Sensor to processed at the User, two hops through the Player**: Linux p50 0.28, p95 0.46, p99 0.54. Windows p50 0.49, p95 0.70, p99 0.81.
- **Command round trip, User to Robot to User, through the real `MotionGuard`**: Linux p50 0.31, p95 0.46, p99 0.53. Windows p50 0.43, p95 0.63, p99 0.71.
- **Unpaced burst of 5000 messages on one hop**: Linux delivers 11557 messages per second (p50 0.20, p99 0.38); Windows delivers 7775 per second (p50 0.23, p99 0.50). No loss on either.

Whole system, with real Player processes:

- **Session setup, `connect_robot` to `session_active`, one at a time**: Linux p50 179, max 182 over 10 sessions. Windows p50 394, max 407.
- **Concurrent setup**: Linux 4 sessions active after 0.19 s, 8 sessions after 0.22 s. Windows after 0.53 s and 0.69 s.
- **Sensor to processed through a Player in its own process, 20 Hz per robot**: Linux p50 0.57 / p99 0.71 (1 session), 0.55 / 0.82 (4 sessions), 0.48 / 0.71 (8 sessions). Windows p50 0.73 / p99 0.91 (1), 0.84 / 1.30 (4), 0.99 / 1.94 (8). No loss in any run.

Measured by hand on the three running programs on Windows:

- **Stop after operator kill**: about 5 ms after the kill call (runs: 5, 5, and 4 ms). The Cloud Service sees the socket close and ends the session at once.
- **Stop after operator freeze**: operator frozen with `psutil.Process(pid).suspend()` while driving (sockets stay open). Robot stopped by itself 3.05, 3.01, and 3.01 s after the freeze (`lease_expired`). Cloud Service closed the session 10.4 to 10.6 s after the freeze when WebSocket keepalive gave up. The robot stops at most `command_ttl` plus one 50 ms watchdog tick after the last renewal it received.
- **Interpreter start**: 29 ms bare interpreter, 257 ms with Player imports (median of 15 starts of `python -c "import cloud_service.player.__main__"`).
- **Memory per process (working set)**: Cloud Service 29 MB, Player 36 MB, Robot 37 MB, User 37 MB.

How to read the numbers:

- **Windows pinning**: run with `cmd /c "start /b /wait /affinity FFF python -m benchmarks.latency"` (`FFF` selects performance cores and Players inherit it). Left unpinned in a shell without a visible window, Windows moved the benchmark to efficiency cores about a second after start. Recording the processor number of the event loop thread at every publish showed the move, with 99% of the later samples on efficiency cores. Medians then doubled (one hop 0.50, pipeline 1.20), and the burst dropped to 2366 messages per second with up to 26 of 5000 messages lost at the queue limit of 100. A run pinned to efficiency cores matched those numbers. Linux runs unpinned.
- **Variance and Windows loop**: between runs medians moved by up to 0.04 ms on Linux and about 0.1 ms on Windows with pinning. On Windows every benchmark socket event passes through pyzmq's selector thread ([docs/DESIGN.md, section 9.3](docs/DESIGN.md#93-windows)); the three programs run a selector loop and have no such thread.
- **Loopback upper bound**: in the first group all three nodes share one event loop, so every sample includes Python scheduling for both ends. Read those numbers as an upper bound for the loopback path. A real network adds its own latency on top.
- **Accounting**: "Sent" counts where messages are produced and "delivered" where the last hop ends, both reading one monotonic clock. Warmup messages are discarded, and percentiles print only with enough samples. Rate for link, pipeline, and command scenarios is messages delivered divided by time from first publish to last delivery (end to end throughput for the burst). Scale divides by its measured window; setup reports sessions and time until all are active.
- **Flags and open files**: `--help` lists options and `--json results.json` writes raw results. The 8 session scale scenario opens 368 files on Linux (two nodes per session in the benchmark process). The benchmark raises its open file limit first and exits with a message if the OS refuses, avoiding a libzmq abort on macOS (default limit 256).

</details>

## Testing

```bash
python -m pip install -r requirements-dev.txt
python -m pytest                      # everything
python -m pytest tests/unit           # no sockets, about 30 s
python -m pytest tests/integration    # real sockets and processes
python -m pytest --cov                # with coverage
```

1319 tests in three layers (about 80 s total). Unawaited coroutines and lost thread or finalizer exceptions fail the test that caused them:

- **Unit (no sockets)**: topic matrix, protocol codec, registry and `MotionGuard` on fake clocks, session state machine, Player classifier, user client and CLI, shutdown rules, and one transport contract suite for both transports (in memory skips endpoint checks and reconnects, queuing up to 1000 messages per link).
- **System (in one process)**: real `CloudServer`, `RobotAgent`, `UserClient`, and Player runtime on in memory channels, covering the demo and failure cases deterministically in milliseconds.
- **Integration (real sockets and processes)**: CURVE auth, full triangle with real Players, killed Player, spawn failures, cloud shutdown with orphan check, repeated sessions with thread leak check, concurrent sessions, TLS with tokens, benchmark pass, and CLI end to end including killed Cloud Service.
- **CI**: `ruff` checks formatting and lint on Ubuntu, and the full suite runs on Linux, Windows and macOS ([.github/workflows/ci.yml](.github/workflows/ci.yml)). I developed on Windows and Linux, so macOS is covered by CI only.
- **Coverage**: counts lines and branches, including the programs that the tests start as processes. CI combines the coverage of all its test jobs and fails below 100%. A local `python -m pytest --cov` gives 100% on Windows with Python 3.13, and 99.5% on Linux, which skips the 30 lines that run only on Windows. Three `pragma: no cover` comments mark code that runs only on Linux and macOS or only on Python 3.10, and each names its platform.

## Requirement traceability

Functional requirements:

1. **Robot pings cloud at start and sends heartbeats**: `RobotAgent._register` sends `register` and waits for `registered`; `RobotAgent._heartbeat` sends heartbeats at the server's interval and treats a missing `heartbeat_ack` as a lost connection.
2. **Cloud maintains connection and status of each robot**: `RobotRegistry` records every robot with the age of its last heartbeat. A robot counts as online while it is connected and that age is at most `heartbeat_timeout`. The robot list and `connect_robot` apply this one rule, so they agree at every instant. `CloudServer._sweep` then marks a silent robot offline, closes its connection and ends its session.
3. **User lists connected robots and connects to one**: `python -m user list` and `python -m user connect <robot_id>`, served by `list_robots` and `connect_robot` in `CloudServer._dispatch`.
4. **Cloud spawns a pub/sub server on connect, then directs User and Robot to spawn theirs with its info**: `SessionManager._bring_up` spawns the Player first and sends offers to Robot and User only after the Player reports its endpoint.
5. **Three pub/sub servers form a triangle, publishing and subscribing directly**: `MeshParticipant` starts one `PubSubNode` per entity and connects it to both peers; `MeshSession` verifies all six directed links before activation; `status` prints all six links.

Named edge cases:

- **Robot not found**: returns `ROBOT_NOT_FOUND`. A known robot disconnected within `--offline-retention` (30 s) returns `ROBOT_OFFLINE`.
- **Duplicate registration**: a second live process with the same id gets `DUPLICATE_ROBOT_ID` (retries 5 s, then exits with code 3). The same process reconnecting replaces its stale connection.
- **Player spawn failure**: the process cannot start, exits early, or never connects back or reports its pub/sub server. The user gets `PLAYER_SPAWN_FAILED`, the robot's reservation is released, and the next connect works.
- **Connection failure**: any member can vanish during setup or during a session. The Cloud Service ends the session, releases the reservation and tells the members that are still reachable and were offered the session. The Robot disarms and requests a stop, and the Player process exits ([Failure handling and resource management](#failure-handling-and-resource-management)).

Bonus topics:

1. Security: [Security](#security)
2. Scalability: [Scaling to many robots and users](#scaling-to-many-robots-and-users)
3. Error handling and resource management: [Failure handling and resource management](#failure-handling-and-resource-management)
4. Latency benchmark: [Benchmarks](#benchmarks)
5. Testing: [Testing](#testing)

## Configuration and exit codes

Settings follow one order: CLI flag, then `MESH_<NAME>` environment variable, then default (`--help` lists all flags, variables, and defaults). Secrets (`MESH_AUTH_SECRET`, `MESH_TOKEN`) come from the environment only.

Exit codes of the operator CLI and the robot (Player codes are in [docs/DESIGN.md, section 9.2](docs/DESIGN.md#92-the-player-process)):

- `0`: success.
- `1`: Cloud Service refused the request, did not answer within `MESH_REQUEST_TIMEOUT`, or sent a reply of the wrong kind.
- `2`: bad configuration.
- `3`: connection lost or registration rejected.
- `4`: unconfirmed stop (operator left or pressed Ctrl+C before confirmation, or the robot's motor driver never confirmed the last shutdown stop).
- `130`: interrupted with no stop in doubt.

<details>
<summary>All flags, environment variables, and precedence rules</summary>

A variable is read only when its flag is absent; a malformed variable without its flag exits with code 2 and names the variable. Each boolean flag with a variable has a `--no-` form (`--no-dev`, `--no-allow-insecure`, `--no-quiet`). Three flags break the `MESH_<FLAG_NAME>` rule: `--quiet` maps to `MESH_QUIET_HEARTBEATS`, and `--script` and `--json` describe one run and have no variable.

- `python -m cloud_service`: `--host`, `--port` (8765), `--log-level`, `--dev`, `--allow-insecure`, `--tls-cert`, `--tls-key`, `--tls-ca`, `--max-sessions` (16), `--max-connections` (256), timing flags (`--heartbeat-interval`, `--heartbeat-timeout`, `--offline-retention`, `--auth-timeout`, `--session-setup-timeout`, `--player-start-timeout`, `--player-stop-timeout`, `--status-interval`, `--handshake-interval`, `--peer-timeout`, `--command-ttl`), and Player placement flags (`--player-bind-host`, `--player-advertise-host`, `--player-cloud-url`). Variables only, forwarded to every Player: `MESH_PLAYER_WARNING_THRESHOLD` (30), `MESH_PLAYER_CRITICAL_THRESHOLD` (40), and `MESH_QUIET_HEARTBEATS`.
- `python -m robot`: `--robot-id` (required), `--cloud-url`, `--bind-host`, `--advertise-host`, `--tls-ca`, `--allow-insecure`, `--log-level`, `--sensor-interval`, `--sensor-value`, `--sensor-noise`, `--default-speed`, `--max-command-ttl`, `--duplicate-grace`, `--quiet`.
- `python -m user`: `--user-id`, `--cloud-url`, `--bind-host`, `--advertise-host`, `--tls-ca`, `--allow-insecure`, `--log-level`, then `list [--json]` or `connect <robot_id> [--script "..."] [--quiet]`. Variables only: `MESH_REQUEST_TIMEOUT`, `MESH_CONNECT_TIMEOUT`, `MESH_ARM_WAIT_TIMEOUT`, `MESH_STOP_RETRY_INTERVAL`, and `MESH_STOP_CONFIRM_TIMEOUT`.
- **Secrets**: `MESH_AUTH_SECRET` for the server and `MESH_TOKEN` for a robot or user. Generate them with `python -m cloud_service.tokens secret`, `python -m cloud_service.tokens robot <id>`, or `user <id>`.

</details>

## Assumptions and limits

Limits:

- **NAT traversal**: every node binds a port, so every edge needs one inbound connection per direction.
- **Control plane availability**: the registry is in memory. A restart ends sessions, and robots register again within one backoff interval.
- **Delivery**: pub/sub is best effort; a disconnected subscriber gets no replay.
- **Authorization**: any authenticated user may connect to any idle robot.
- **Player placement**: Players run on the Cloud Service host.
- **TLS proxy placement**: a TLS terminating proxy on the Cloud Service host makes every connection look local, breaking the loopback endpoint rule. Terminate TLS in the Cloud Service (`--tls-cert`) or run the proxy on another host.

Key assumptions (each is also stated in the code and in [docs/DESIGN.md, section 13](docs/DESIGN.md#13-assumptions)):

- The Player spawns on `connect_robot` and lives as long as the session; one operator per robot at a time.
- Only the User sends `command` (following the topic table); User to Player data uses `status` via `say <text>`.
- Motion commands carry an `epoch` and run as a 3 s lease (`--command-ttl`) renewed by the client; `{"command": "stop"}` travels unchanged.
- Sensor `state` is one scalar reading classified against two Cloud Service settings as `normal` (below 30), `warning` (from 30), `critical` (from 40), or `invalid` (missing or non finite, showing the pipeline is alive).

<details>
<summary>More assignment and design assumptions</summary>

Additional assignment choices left open:

- The ping that the robot sends to the cloud at start is `register` and its answer, followed by heartbeats.
- The list of connected robots also shows a robot that went offline less than 30 s ago (`--offline-retention`), marked `offline`; connecting gets `ROBOT_OFFLINE`. After 30 s the Cloud Service forgets it and connecting gets `ROBOT_NOT_FOUND`.
- Robot and User start their pub/sub servers inside their own process. Only the cloud side starts a new process (the Player), so the Cloud Service carries no topic data.
- The assignment goal section mentions sending and receiving commands between User, Player, and Robot, and the topic table names only the User as publisher of `command`. The code follows the table; the Robot hears the Player on `status`.
- Each entity prints everything it receives, one log line per message. Player lines appear on the Cloud Service's output.
- All three hosts can reach each other's advertised addresses (one machine, LAN, or VPN). Hosts are names or IPv4 addresses. A wildcard bind host (`0.0.0.0`, `::`, `*`, or empty) binds every IPv4 interface and needs an advertise host. All three programs check their hosts at startup.
- The evaluation criteria ask the README to cover five points listed earlier in the assignment. They are read as both the five functional requirements and the five bonus topics, answered under [Requirement traceability](#requirement-traceability).

Design assumptions:

- Tokens do not expire. Rotation means changing the secret.
- A robot id belongs to one process at a time. The same process may reconnect, and a second live process with that id gets `DUPLICATE_ROBOT_ID`.
- Motor driver calls return promptly. `MotionGuard` holds its lock while calling the driver, so a call that never returns blocks it.

</details>

## AI assistance

The written brief says nothing about AI tools. On the screening call I was told that I need not write the code myself, as long as I understand every design decision and how it works. I used AI tools throughout: Claude Code as the lead, with Codex and Antigravity as workers and reviewers. The design document came first and every module was written against it. Every decision above is one I made or accepted on purpose, and I can explain each of them.
