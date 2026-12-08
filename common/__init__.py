"""Code shared by the robot, the user client, the cloud service and the Player.

Layers, lowest first:

- ``topics``, ``errors``, ``protocol``: plain data and rules. No I/O.
- ``pubsub``: the transport interface and its ZeroMQ and in-memory implementations.
- ``control``: the control plane channel (WebSocket or in-memory).
- ``mesh``: one entity's membership in a session mesh, on top of ``pubsub``.
- ``participant``: the entity side of the session handshake, on top of ``mesh``.

Design reference: docs/DESIGN.md.
"""
