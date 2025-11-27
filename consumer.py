"""
Consumer application for the distributed Monte Carlo simulation.

Each consumer process is responsible for:
- Receiving the model once from the model exchange.
- Receiving scenarios from the scenario queue.
- Evaluating the model expression for each scenario.
- Publishing the result to the result queue.
- Publishing consumer statistics for the real-time dashboard.

In the project time estimation use case, the evaluated expression represents
the total project completion time for a given scenario. The consumer also
marks whether the scenario meets the project deadline, if the model defines
one, so the dashboard can estimate the probability of finishing on time.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import time
import uuid
from typing import Any, Dict, Optional

from config import RabbitMQConfig
from messaging import RabbitMQClient
from model import ModelDefinition


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)


class ExpressionEvaluator:
    """
    Safely evaluates the model expression for each scenario.
    """

    def __init__(self, expression: str) -> None:
        self._expression = expression
        self._compiled = compile(expression, "<model_expression>", "eval")

        # Restrict the available global names to math functions and a few builtins.
        allowed_math_names = {
            name: getattr(math, name)
            for name in dir(math)
            if not name.startswith("_")
        }
        self._globals: Dict[str, Any] = {"__builtins__": {}}
        self._globals.update(allowed_math_names)
        self._globals.update({"max": max, "min": min, "abs": abs})

    def evaluate(self, variables: Dict[str, float]) -> float:
        """
        Evaluate the expression with the given variable bindings.

        For project time estimation, the returned value is interpreted as
        the total project duration in the chosen time unit.
        """
        result = eval(self._compiled, self._globals, variables)
        return float(result)


class ConsumerWorker:
    """
    Worker that consumes scenarios, evaluates the model, and publishes results.
    """

    def __init__(
        self,
        rabbitmq_host: str,
        consumer_id: Optional[str] = None,
        model_ttl_ms: int = 300_000,
    ) -> None:
        self._config = RabbitMQConfig(host=rabbitmq_host)
        self._client = RabbitMQClient(self._config)
        self._consumer_id = consumer_id or str(uuid.uuid4())
        self._model_ttl_ms = model_ttl_ms

        self._model: Optional[ModelDefinition] = None
        self._evaluator: Optional[ExpressionEvaluator] = None
        self._processed_scenarios: int = 0

    def _receive_model(self) -> None:
        """
        Connect to RabbitMQ and receive the model once via the fanout exchange.

        The consumer creates an ephemeral exclusive queue bound to the model
        exchange and waits for a single model message, respecting the TTL.
        """
        self._client.connect()
        queue_name = self._client.create_ephemeral_queue(
            bind_exchange=self._config.model_exchange,
            routing_key="",
            message_ttl_ms=self._model_ttl_ms,
        )

        channel = self._client.channel

        logging.info(
            "Consumer %s waiting for model on queue %s",
            self._consumer_id,
            queue_name,
        )

        # Use basic_get in a loop to implement a simple polling with timeout.
        start_time = time.time()
        while True:
            method_frame, properties, body = channel.basic_get(
                queue=queue_name,
                auto_ack=True,
            )
            if method_frame:
                raw_model = json.loads(body.decode("utf-8"))
                self._model = ModelDefinition.from_dict(raw_model)
                self._evaluator = ExpressionEvaluator(self._model.expression)
                logging.info(
                    "Consumer %s received model '%s' (%s) with deadline=%s",
                    self._consumer_id,
                    self._model.model_name,
                    self._model.model_id,
                    getattr(self._model, "deadline", None),
                )
                break

            if (time.time() - start_time) * 1000.0 > self._model_ttl_ms:
                raise TimeoutError(
                    "Timed out waiting for model message. "
                    "Ensure the producer is running and the model TTL is sufficient.",
                )

            time.sleep(0.5)

        assert self._model is not None
        assert self._evaluator is not None

    def _publish_stats(self) -> None:
        """
        Publish consumer statistics to the stats exchange.
        """
        assert self._model is not None

        stats_message = {
            "type": "consumer_stats",
            "consumer_id": self._consumer_id,
            "model_id": self._model.model_id,
            "processed_scenarios": self._processed_scenarios,
            "timestamp": time.time(),
        }
        self._client.publish_json(
            exchange=self._config.stats_exchange,
            routing_key=f"consumer.{self._consumer_id}.stats",
            body=stats_message,
            persistent=False,
        )

    def _on_scenario_message(
        self,
        channel,
        method,
        properties,
        body: bytes,
    ) -> None:
        """
        Callback invoked for each scenario message consumed.
        """
        assert self._evaluator is not None
        assert self._model is not None

        start_time = time.time()
        message = json.loads(body.decode("utf-8"))

        if message.get("type") != "scenario":
            logging.warning(
                "Consumer %s received non-scenario message. Ignoring.",
                self._consumer_id,
            )
            channel.basic_ack(delivery_tag=method.delivery_tag)
            return

        scenario_id = message["scenario_id"]
        variables = message["variables"]

        result_value = self._evaluator.evaluate(variables)

        # For project time estimation, determine whether the deadline is met.
        deadline = self._model.deadline
        meets_deadline = False
        if deadline is not None:
            meets_deadline = result_value <= float(deadline)

        processing_time_ms = (time.time() - start_time) * 1000.0

        result_message = {
            "type": "result",
            "consumer_id": self._consumer_id,
            "model_id": self._model.model_id,
            "scenario_id": scenario_id,
            "value": result_value,
            "meets_deadline": meets_deadline,
            "processing_time_ms": processing_time_ms,
            "timestamp": time.time(),
        }

        # Publish the result and update local statistics.
        self._client.publish_to_queue(
            queue=self._config.result_queue,
            body=result_message,
            persistent=True,
        )
        self._processed_scenarios += 1
        self._publish_stats()

        channel.basic_ack(delivery_tag=method.delivery_tag)

    def run(self) -> None:
        """
        Main loop for the consumer: receive model, then process scenarios.
        """
        self._receive_model()

        logging.info(
            "Consumer %s starting to process scenarios from queue '%s'",
            self._consumer_id,
            self._config.scenario_queue,
        )

        self._client.start_consuming(
            queue=self._config.scenario_queue,
            on_message_callback=self._on_scenario_message,
            prefetch_count=1,
        )


def parse_arguments() -> argparse.Namespace:
    """
    Parse command-line arguments for the consumer application.
    """
    parser = argparse.ArgumentParser(
        description="Distributed Monte Carlo consumer using RabbitMQ.",
    )
    parser.add_argument(
        "--rabbitmq-host",
        required=True,
        help="Hostname or IP address of the RabbitMQ broker.",
    )
    parser.add_argument(
        "--consumer-id",
        required=False,
        help="Optional identifier for this consumer instance.",
    )
    parser.add_argument(
        "--model-ttl-ms",
        type=int,
        default=300_000,
        help="Maximum time in milliseconds to wait for the model message.",
    )
    return parser.parse_args()


def main() -> None:
    """
    Main entry point for the consumer CLI.
    """
    args = parse_arguments()
    worker = ConsumerWorker(
        rabbitmq_host=args.rabbitmq_host,
        consumer_id=args.consumer_id,
        model_ttl_ms=args.model_ttl_ms,
    )
    worker.run()


if __name__ == "__main__":
    main()
