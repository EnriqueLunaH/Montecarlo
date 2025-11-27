"""
Producer application for the distributed Monte Carlo simulation.

This script is responsible for:
- Loading the model definition from a JSON file.
- Broadcasting the model to consumers via a fanout exchange.
- Generating random scenarios and publishing them to the scenario queue.
- Publishing producer statistics messages for the real-time dashboard.

In the project time estimation use case, each scenario corresponds to a
possible realization of task durations, and the model expression computes
the total project completion time. The optional model deadline is included
in the statistics so the dashboard can estimate the probability of
finishing the project on time.
"""

from __future__ import annotations

import argparse
import json
import time
import uuid
from typing import Any, Dict

import random

from config import RabbitMQConfig
from messaging import RabbitMQClient
from model import ModelDefinition, VariableDefinition


class ScenarioGenerator:
    """
    Generates random scenarios for a given Monte Carlo model definition.

    For project time estimation, each scenario corresponds to a set of
    sampled task durations.
    """

    def __init__(self, model: ModelDefinition, seed: int | None = None) -> None:
        self._model = model
        if seed is not None:
            random.seed(seed)

    @staticmethod
    def _sample_uniform(parameters: Dict[str, Any]) -> float:
        return random.uniform(float(parameters["min"]), float(parameters["max"]))

    @staticmethod
    def _sample_normal(parameters: Dict[str, Any]) -> float:
        return random.gauss(float(parameters["mu"]), float(parameters["sigma"]))

    @staticmethod
    def _sample_exponential(parameters: Dict[str, Any]) -> float:
        # Parameters use the mean, convert to the lambda expected by expovariate.
        mean_value = float(parameters["mean"])
        if mean_value <= 0.0:
            raise ValueError("Exponential distribution mean must be positive.")
        rate = 1.0 / mean_value
        return random.expovariate(rate)

    @staticmethod
    def _sample_triangular(parameters: Dict[str, Any]) -> float:
        return random.triangular(
            float(parameters["low"]),
            float(parameters["high"]),
            float(parameters["mode"]),
        )

    @staticmethod
    def _sample_constant(parameters: Dict[str, Any]) -> float:
        return float(parameters["value"])

    def _sample_variable(self, variable: VariableDefinition) -> float:
        distribution = variable.distribution.lower()
        if distribution == "uniform":
            return self._sample_uniform(variable.parameters)
        if distribution == "normal":
            return self._sample_normal(variable.parameters)
        if distribution == "exponential":
            return self._sample_exponential(variable.parameters)
        if distribution == "triangular":
            return self._sample_triangular(variable.parameters)
        if distribution == "constant":
            return self._sample_constant(variable.parameters)
        raise ValueError(f"Unsupported distribution: {variable.distribution}")

    def generate_scenario_values(self) -> Dict[str, float]:
        """
        Generate a complete mapping of variable names to sampled values.

        In the project time estimation context, keys are task names and
        values are sampled task durations in the chosen time unit.
        """
        values: Dict[str, float] = {}
        for variable in self._model.variables:
            values[variable.name] = self._sample_variable(variable)
        return values


class ProducerApp:
    """
    Coordinates the publishing of the model and the generation of scenarios.
    """

    def __init__(
        self,
        rabbitmq_host: str,
        model_file_path: str,
        scenario_count: int,
        model_ttl_ms: int,
        stats_interval: float = 1.0,
    ) -> None:
        self._config = RabbitMQConfig(host=rabbitmq_host)
        self._client = RabbitMQClient(self._config)
        self._model_file_path = model_file_path
        self._scenario_count = scenario_count
        self._model_ttl_ms = model_ttl_ms
        self._stats_interval = stats_interval

    def _load_model(self) -> ModelDefinition:
        """
        Load the model definition from the JSON file and attach a fresh model_id.
        """
        with open(self._model_file_path, "r", encoding="utf-8") as file:
            raw_data = json.load(file)

        # Ensure required keys exist. Attach a unique model_id if not provided.
        if "model_id" not in raw_data:
            raw_data["model_id"] = str(uuid.uuid4())
        if "model_name" not in raw_data:
            raw_data["model_name"] = "monte_carlo_model"

        return ModelDefinition.from_dict(raw_data)

    def _publish_model(self, model: ModelDefinition) -> None:
        """
        Broadcast the model definition to all consumers via the fanout exchange.

        The per-message expiration enforces a time-out delivery policy.
        """
        payload = model.to_dict()
        self._client.publish_json(
            exchange=self._config.model_exchange,
            routing_key="",
            body=payload,
            persistent=True,
            expiration_ms=self._model_ttl_ms,
        )

    def _publish_stats(self, model: ModelDefinition, scenarios_published: int) -> None:
        """
        Publish producer statistics for consumption by the dashboard.

        Includes the model deadline (if any) so the dashboard can compute
        the probability of meeting the project deadline.
        """
        stats_message = {
            "type": "producer_stats",
            "model_id": model.model_id,
            "model_name": model.model_name,
            "scenarios_published": scenarios_published,
            "deadline": model.deadline,
            "timestamp": time.time(),
        }
        self._client.publish_json(
            exchange=self._config.stats_exchange,
            routing_key="producer.stats",
            body=stats_message,
            persistent=False,
        )

    def run(self) -> None:
        """
        Entry point for running the producer workflow.
        """
        self._client.connect()
        model = self._load_model()
        generator = ScenarioGenerator(model)

        # Broadcast the model once with TTL for time-out delivery semantics.
        self._publish_model(model)

        scenarios_published = 0
        last_stats_time = time.time()

        for _ in range(self._scenario_count):
            scenario_id = str(uuid.uuid4())
            variable_values = generator.generate_scenario_values()
            scenario_message = {
                "type": "scenario",
                "model_id": model.model_id,
                "scenario_id": scenario_id,
                "variables": variable_values,
                "timestamp": time.time(),
            }
            self._client.publish_to_queue(
                queue=self._config.scenario_queue,
                body=scenario_message,
                persistent=True,
            )
            scenarios_published += 1

            current_time = time.time()
            if (current_time - last_stats_time) >= self._stats_interval:
                self._publish_stats(model, scenarios_published)
                last_stats_time = current_time

        # Final statistics update after all scenarios have been published.
        self._publish_stats(model, scenarios_published)
        self._client.close()


def parse_arguments() -> argparse.Namespace:
    """
    Parse command-line arguments for the producer application.
    """
    parser = argparse.ArgumentParser(
        description="Distributed Monte Carlo producer using RabbitMQ.",
    )
    parser.add_argument(
        "--rabbitmq-host",
        required=True,
        help="Hostname or IP address of the RabbitMQ broker.",
    )
    parser.add_argument(
        "--model-file",
        required=True,
        help="Path to the JSON file containing the model definition.",
    )
    parser.add_argument(
        "--scenario-count",
        type=int,
        default=1000,
        help="Number of scenarios to generate and publish.",
    )
    parser.add_argument(
        "--model-ttl-ms",
        type=int,
        default=300_000,
        help=(
            "Time to live for the model message in milliseconds "
            "(time-out delivery policy)."
        ),
    )
    return parser.parse_args()


def main() -> None:
    """
    Main entry point for the producer CLI.
    """
    args = parse_arguments()
    app = ProducerApp(
        rabbitmq_host=args.rabbitmq_host,
        model_file_path=args.model_file,
        scenario_count=args.scenario_count,
        model_ttl_ms=args.model_ttl_ms,
    )
    app.run()


if __name__ == "__main__":
    main()
