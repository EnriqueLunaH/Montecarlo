"""
Messaging abstractions on top of pika and RabbitMQ.

This module hides the low-level channel and connection handling and provides
helpers for declaring the messaging topology and publishing JSON messages.
"""

from __future__ import annotations

import json
from typing import Any, Callable, Optional

import pika

from config import RabbitMQConfig


class RabbitMQClient:
    """
    Thin wrapper around pika's BlockingConnection with a predefined topology.

    All applications (producer, consumers, dashboard) reuse this class to
    ensure consistent declaration of exchanges and queues.
    """

    def __init__(self, config: Optional[RabbitMQConfig] = None) -> None:
        self._config: RabbitMQConfig = config or RabbitMQConfig()
        self._connection: Optional[pika.BlockingConnection] = None
        self._channel: Optional[pika.channel.Channel] = None

    def connect(self) -> None:
        """
        Establish the connection and create the main channel if not already open.
        """
        if self._connection and self._connection.is_open:
            return

        credentials = pika.PlainCredentials(
            username=self._config.username,
            password=self._config.password,
        )
        parameters = pika.ConnectionParameters(
            host=self._config.host,
            port=self._config.port,
            credentials=credentials,
        )
        self._connection = pika.BlockingConnection(parameters)
        self._channel = self._connection.channel()
        self._declare_topology()

    def _declare_topology(self) -> None:
        """
        Declare the exchanges and queues required by the system.

        This method is idempotent and safe to call multiple times.
        """
        assert self._channel is not None, "Channel must be initialized."

        # Exchange for broadcasting the model to all consumers (pub/sub).
        self._channel.exchange_declare(
            exchange=self._config.model_exchange,
            exchange_type="fanout",
            durable=True,
        )

        # Queue for distributing scenarios among consumers (competing workers).
        self._channel.queue_declare(
            queue=self._config.scenario_queue,
            durable=True,
        )

        # Queue for collecting simulation results from consumers.
        self._channel.queue_declare(
            queue=self._config.result_queue,
            durable=True,
        )

        # Exchange for statistics messages (producer + consumers).
        self._channel.exchange_declare(
            exchange=self._config.stats_exchange,
            exchange_type="topic",
            durable=False,
        )

    @property
    def channel(self) -> pika.channel.Channel:
        """
        Access the underlying channel after a successful connect().
        """
        if self._channel is None:
            raise RuntimeError("RabbitMQ channel is not initialized. Call connect() first.")
        return self._channel

    def close(self) -> None:
        """
        Close the connection if it is open.
        """
        if self._connection and self._connection.is_open:
            self._connection.close()

    def publish_json(
        self,
        exchange: str,
        routing_key: str,
        body: Any,
        persistent: bool = True,
        expiration_ms: Optional[int] = None,
    ) -> None:
        """
        Publish a JSON-encoded message to the given exchange and routing key.

        Parameters
        ----------
        exchange:
            Name of the exchange. Use "" to publish directly to a queue.
        routing_key:
            Routing key or queue name, depending on the exchange.
        body:
            Any JSON-serializable Python object.
        persistent:
            If True, messages are published as persistent (delivery_mode=2).
        expiration_ms:
            Optional per-message time to live in milliseconds.
        """
        properties = pika.BasicProperties(
            delivery_mode=2 if persistent else 1,
        )
        if expiration_ms is not None:
            # RabbitMQ expects this value as a string.
            properties.expiration = str(expiration_ms)

        json_body = json.dumps(body, ensure_ascii=False)
        self.channel.basic_publish(
            exchange=exchange,
            routing_key=routing_key,
            body=json_body,
            properties=properties,
        )

    def publish_to_queue(
        self,
        queue: str,
        body: Any,
        persistent: bool = True,
    ) -> None:
        """
        Convenience wrapper to publish a JSON message directly to a queue.
        """
        self.publish_json(
            exchange="",
            routing_key=queue,
            body=body,
            persistent=persistent,
        )

    def create_ephemeral_queue(
        self,
        bind_exchange: str,
        routing_key: str = "",
        message_ttl_ms: Optional[int] = None,
    ) -> str:
        """
        Create a non-durable, exclusive queue bound to the given exchange.

        This is typically used by consumers and the dashboard to receive
        broadcast statistics or model definitions.

        Returns
        -------
        The name of the created queue.
        """
        arguments = {}
        if message_ttl_ms is not None:
            arguments["x-message-ttl"] = int(message_ttl_ms)

        result = self.channel.queue_declare(
            queue="",
            durable=False,
            exclusive=True,
            auto_delete=True,
            arguments=arguments or None,
        )
        queue_name = result.method.queue
        self.channel.queue_bind(
            exchange=bind_exchange,
            queue=queue_name,
            routing_key=routing_key,
        )
        return queue_name

    def start_consuming(
        self,
        queue: str,
        on_message_callback: Callable[[pika.channel.Channel, pika.spec.Basic.Deliver, pika.spec.BasicProperties, bytes], None],
        prefetch_count: int = 1,
    ) -> None:
        """
        Start consuming messages from the given queue using the provided callback.

        This method uses basic_qos to enforce a fair dispatch among workers.
        """
        self.channel.basic_qos(prefetch_count=prefetch_count)
        self.channel.basic_consume(
            queue=queue,
            on_message_callback=on_message_callback,
            auto_ack=False,
        )
        self.channel.start_consuming()
