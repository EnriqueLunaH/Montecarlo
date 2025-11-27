"""
Configuration module for RabbitMQ connection and messaging topology.

This module centralizes configuration so it can be reused by producer, consumers,
and the dashboard processes.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class RabbitMQConfig:
    """
    Immutable configuration for connecting to a RabbitMQ broker and for
    declaring the messaging topology used by the Monte Carlo system.
    """

    host: str = os.getenv("RABBITMQ_HOST", "localhost")
    port: int = int(os.getenv("RABBITMQ_PORT", "5672"))
    username: str = os.getenv("RABBITMQ_USER", "mc_user")
    password: str = os.getenv("RABBITMQ_PASSWORD", "mc_password")

    model_exchange: str = "mc_model_exchange"
    scenario_queue: str = "mc_scenario_queue"
    result_queue: str = "mc_result_queue"
    stats_exchange: str = "mc_stats_exchange"
