"""
Dashboard application for monitoring the distributed Monte Carlo simulation.

The dashboard subscribes to statistics messages published by the producer and
each consumer and displays the progress of the simulation in real time using
matplotlib-based visualizations.

In the project time estimation scenario, the dashboard also consumes the
result messages to:
- Visualize the distribution of total project completion times.
- Plot the empirical cumulative distribution function (CDF).
- Estimate and display the probability of meeting the project deadline.
"""

from __future__ import annotations

import argparse
import json
import math
import threading
import time
from typing import Dict, List, Any

import matplotlib.pyplot as plt

from config import RabbitMQConfig
from messaging import RabbitMQClient


class DashboardState:
    """
    Mutable state shared between the RabbitMQ consumer threads and the
    matplotlib visualization loop.

    This state now tracks:
    - Producer statistics (model id, name, deadline, scenarios published).
    - Per-consumer processed scenario counts.
    - Result values (project completion times) and the probability of
      meeting the project deadline.
    """

    def __init__(self) -> None:
        self.model_id: str | None = None
        self.model_name: str | None = None
        self.deadline: float | None = None
        self.scenarios_published: int = 0
        self.consumer_processed: Dict[str, int] = {}

        self.total_results: int = 0
        self.meets_deadline_count: int = 0
        self.completion_times: List[float] = []
        self._max_results_stored: int = 10_000

        self._lock = threading.Lock()

    def update_producer_stats(self, message: Dict[str, Any]) -> None:
        """
        Update overall producer-side statistics, including the deadline
        when provided by the model.
        """
        with self._lock:
            self.model_id = message.get("model_id", self.model_id)
            self.model_name = message.get("model_name", self.model_name)
            self.scenarios_published = message.get(
                "scenarios_published",
                self.scenarios_published,
            )
            if "deadline" in message and message["deadline"] is not None:
                self.deadline = float(message["deadline"])

    def update_consumer_stats(self, message: Dict[str, Any]) -> None:
        """
        Update the processed scenario count for a given consumer.
        """
        consumer_id = message["consumer_id"]
        processed = int(message["processed_scenarios"])
        with self._lock:
            self.consumer_processed[consumer_id] = processed

    def update_results(self, completion_time: float, meets_deadline: bool) -> None:
        """
        Update the aggregate statistics based on a new result message.

        Parameters
        ----------
        completion_time:
            The total project duration for a scenario.
        meets_deadline:
            True if the scenario finished before or at the model deadline.
        """
        with self._lock:
            self.total_results += 1
            if meets_deadline:
                self.meets_deadline_count += 1

            self.completion_times.append(completion_time)
            if len(self.completion_times) > self._max_results_stored:
                # Keep memory bounded by discarding the oldest values.
                self.completion_times.pop(0)

    def snapshot(self) -> Dict[str, Any]:
        """
        Take a consistent snapshot of the current dashboard state.
        """
        with self._lock:
            if self.total_results > 0 and self.deadline is not None:
                probability_on_time = self.meets_deadline_count / self.total_results
            else:
                probability_on_time = None

            return {
                "model_id": self.model_id,
                "model_name": self.model_name,
                "deadline": self.deadline,
                "scenarios_published": self.scenarios_published,
                "consumer_processed": dict(self.consumer_processed),
                "total_results": self.total_results,
                "completion_times": list(self.completion_times),
                "probability_on_time": probability_on_time,
            }


class DashboardApp:
    """
    Orchestrates subscription to statistics and result messages and drives
    a multi-chart visualization:

    - Bar chart: scenarios processed per consumer.
    - Histogram: distribution of total project completion time.
    - CDF: empirical cumulative distribution of completion time.
    - KPI panel: deadline, probability of on-time completion and percentiles.
    """

    def __init__(self, rabbitmq_host: str) -> None:
        self._config = RabbitMQConfig(host=rabbitmq_host)
        self._stats_client = RabbitMQClient(self._config)
        self._results_client = RabbitMQClient(self._config)
        self._state = DashboardState()

    @staticmethod
    def _compute_percentile(values: List[float], percentile: float) -> float | None:
        """
        Compute a percentile for a list of numeric values using linear
        interpolation between closest ranks.

        Returns None if the input list is empty.
        """
        if not values:
            return None

        sorted_values = sorted(values)
        if len(sorted_values) == 1:
            return sorted_values[0]

        rank = (len(sorted_values) - 1) * percentile / 100.0
        low_index = int(math.floor(rank))
        high_index = int(math.ceil(rank))

        if low_index == high_index:
            return sorted_values[low_index]

        low_value = sorted_values[low_index]
        high_value = sorted_values[high_index]
        fraction = rank - low_index
        return low_value + (high_value - low_value) * fraction

    def _consume_stats_forever(self) -> None:
        """
        Run in a dedicated thread to consume statistics messages from RabbitMQ.
        """
        self._stats_client.connect()
        queue_name = self._stats_client.create_ephemeral_queue(
            bind_exchange=self._config.stats_exchange,
            routing_key="#",
            message_ttl_ms=None,
        )

        def on_message(channel, method, properties, body: bytes) -> None:
            message = json.loads(body.decode("utf-8"))
            message_type = message.get("type", "")

            if message_type == "producer_stats":
                self._state.update_producer_stats(message)
            elif message_type == "consumer_stats":
                self._state.update_consumer_stats(message)

            channel.basic_ack(delivery_tag=method.delivery_tag)

        self._stats_client.start_consuming(
            queue=queue_name,
            on_message_callback=on_message,
            prefetch_count=10,
        )

    def _consume_results_forever(self) -> None:
        """
        Run in a dedicated thread to consume result messages from RabbitMQ.

        This reader consumes from the shared result queue and updates the
        empirical distribution of project completion times.
        """
        self._results_client.connect()
        queue_name = self._config.result_queue

        def on_message(channel, method, properties, body: bytes) -> None:
            message = json.loads(body.decode("utf-8"))
            if message.get("type") != "result":
                channel.basic_ack(delivery_tag=method.delivery_tag)
                return

            completion_time = float(message["value"])
            meets_deadline = bool(message.get("meets_deadline", False))
            self._state.update_results(completion_time, meets_deadline)

            channel.basic_ack(delivery_tag=method.delivery_tag)

        self._results_client.start_consuming(
            queue=queue_name,
            on_message_callback=on_message,
            prefetch_count=50,
        )

    def _start_consumer_threads(self) -> None:
        """
        Start background threads to consume statistics and result messages.
        """
        stats_thread = threading.Thread(
            target=self._consume_stats_forever,
            name="stats-consumer-thread",
            daemon=True,
        )
        results_thread = threading.Thread(
            target=self._consume_results_forever,
            name="results-consumer-thread",
            daemon=True,
        )
        stats_thread.start()
        results_thread.start()

    def _run_visualization_loop(self) -> None:
        """
        Periodically refresh the matplotlib figure with the latest statistics,
        using several charts to show relevant information for project time
        estimation.
        """
        plt.ion()
        figure, axes_grid = plt.subplots(2, 2, figsize=(10, 8))
        axes = axes_grid.ravel()

        try:
            figure.canvas.manager.set_window_title(
                "Distributed Project Time Estimation Dashboard",
            )
        except Exception:
            # Not all backends support setting the window title.
            pass

        while True:
            snapshot = self._state.snapshot()

            model_name = snapshot["model_name"] or "No model yet"
            scenarios_published = snapshot["scenarios_published"]
            deadline = snapshot["deadline"]
            consumer_processed = snapshot["consumer_processed"]
            completion_times = snapshot["completion_times"]
            total_results = snapshot["total_results"]
            probability_on_time = snapshot["probability_on_time"]

            super_title = (
                f"Modelo: {model_name}  |  Escenarios publicados: {scenarios_published}"
            )
            if deadline is not None:
                super_title += f"  |  Fecha límite: {deadline:.2f} (unidades de tiempo)"
            figure.suptitle(super_title)

            # Unpack axes for clarity
            axis_consumers = axes[0]
            axis_histogram = axes[1]
            axis_cdf = axes[2]
            axis_kpi = axes[3]

            # ------------------------------------------------------------------
            # Chart 1: Escenarios procesados por consumidor (bar chart)
            # ------------------------------------------------------------------
            axis_consumers.clear()
            axis_consumers.set_title("Escenarios procesados por consumidor")
            axis_consumers.set_ylabel("Escenarios procesados")
            axis_consumers.set_xlabel("ID de consumidor")

            if consumer_processed:
                consumer_ids = list(consumer_processed.keys())
                processed_values = [consumer_processed[cid] for cid in consumer_ids]
                axis_consumers.bar(consumer_ids, processed_values)
                axis_consumers.set_ylim(bottom=0)
                axis_consumers.grid(axis="y", linestyle="--", linewidth=0.5)
            else:
                axis_consumers.text(
                    0.5,
                    0.5,
                    "Esperando estadísticas de consumidores...",
                    ha="center",
                    va="center",
                    transform=axis_consumers.transAxes,
                )

            # ------------------------------------------------------------------
            # Chart 2: Histograma del tiempo total de proyecto
            # ------------------------------------------------------------------
            axis_histogram.clear()
            axis_histogram.set_title("Distribución de tiempo total del proyecto")
            axis_histogram.set_xlabel("Duración del proyecto")
            axis_histogram.set_ylabel("Frecuencia")

            if completion_times:
                n = len(completion_times)
                # Regla simple para número de bins: entre 5 y 20
                bins = max(5, min(20, int(math.sqrt(n))))
                axis_histogram.hist(completion_times, bins=bins)

                if deadline is not None:
                    y_max = axis_histogram.get_ylim()[1]
                    axis_histogram.axvline(deadline, linestyle="--")
                    axis_histogram.text(
                        deadline,
                        y_max * 0.9,
                        "Fecha límite",
                        rotation=90,
                        va="top",
                    )
            else:
                axis_histogram.text(
                    0.5,
                    0.5,
                    "Sin resultados aún...",
                    ha="center",
                    va="center",
                    transform=axis_histogram.transAxes,
                )

            # ------------------------------------------------------------------
            # Chart 3: CDF (función de distribución acumulada)
            # ------------------------------------------------------------------
            axis_cdf.clear()
            axis_cdf.set_title("CDF de tiempo de finalización")
            axis_cdf.set_xlabel("Duración del proyecto")
            axis_cdf.set_ylabel("Probabilidad acumulada")

            if completion_times:
                sorted_times = sorted(completion_times)
                n = len(sorted_times)
                cumulative_probs = [(index + 1) / n for index in range(n)]
                axis_cdf.plot(sorted_times, cumulative_probs, marker=".", linestyle="-")

                if deadline is not None:
                    axis_cdf.axvline(deadline, linestyle="--")
            else:
                axis_cdf.text(
                    0.5,
                    0.5,
                    "Sin resultados aún...",
                    ha="center",
                    va="center",
                    transform=axis_cdf.transAxes,
                )

            # ------------------------------------------------------------------
            # Chart 4: Panel de KPI (probabilidad, media, percentiles)
            # ------------------------------------------------------------------
            axis_kpi.clear()
            axis_kpi.set_title("Indicadores clave del proyecto")
            axis_kpi.axis("off")

            lines: List[str] = []
            lines.append(f"Escenarios con resultado: {total_results}")

            if probability_on_time is not None:
                lines.append(
                    f"Probabilidad de terminar antes de la fecha límite: "
                    f"{probability_on_time * 100.0:.2f} %",
                )
            else:
                lines.append(
                    "Probabilidad de terminar antes de la fecha límite: N/D",
                )

            if completion_times:
                mean_value = sum(completion_times) / len(completion_times)
                p50 = self._compute_percentile(completion_times, 50.0)
                p80 = self._compute_percentile(completion_times, 80.0)
                p95 = self._compute_percentile(completion_times, 95.0)

                lines.append(f"Duración media estimada: {mean_value:.2f}")
                if p50 is not None:
                    lines.append(f"P50 (mediana): {p50:.2f}")
                if p80 is not None:
                    lines.append(f"P80: {p80:.2f}")
                if p95 is not None:
                    lines.append(f"P95: {p95:.2f}")
            else:
                lines.append("Aún no hay suficientes datos para estadísticas.")

            axis_kpi.text(
                0.01,
                0.95,
                "\n".join(lines),
                ha="left",
                va="top",
                transform=axis_kpi.transAxes,
            )

            figure.tight_layout(rect=[0, 0.03, 1, 0.95])
            plt.draw()
            plt.pause(1.0)

    def run(self) -> None:
        """
        Entry point for the dashboard workflow.
        """
        self._start_consumer_threads()
        self._run_visualization_loop()


def parse_arguments() -> argparse.Namespace:
    """
    Parse command-line arguments for the dashboard application.
    """
    parser = argparse.ArgumentParser(
        description="Real-time dashboard for the distributed Monte Carlo simulation.",
    )
    parser.add_argument(
        "--rabbitmq-host",
        required=True,
        help="Hostname or IP address of the RabbitMQ broker.",
    )
    return parser.parse_args()


def main() -> None:
    """
    Main entry point for the dashboard CLI.
    """
    args = parse_arguments()
    app = DashboardApp(rabbitmq_host=args.rabbitmq_host)
    app.run()


if __name__ == "__main__":
    main()
