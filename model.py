"""
Model definition entities for the distributed Monte Carlo simulation.

This module provides data classes to represent the probabilistic model and
its variables as loaded from a JSON file. For the project time estimation
use case, the model includes an optional project deadline expressed in the
same time units as the task durations (por ejemplo, días).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List


@dataclass
class VariableDefinition:
    """
    Represents a single stochastic variable in the Monte Carlo model.

    In the project time estimation context, each variable typically
    represents the uncertain duration of a project task.
    """

    name: str
    distribution: str
    parameters: Dict[str, Any]


@dataclass
class ModelDefinition:
    """
    Represents the full Monte Carlo model, including its variables and the
    expression to be evaluated by consumers for each scenario.

    For project time estimation:
    - The expression usually aggregates task durations (e.g. a sum).
    - The optional `deadline` field represents the target completion time
      used to estimate the probability of finishing the project on time.
    """

    model_id: str
    model_name: str
    expression: str
    variables: List[VariableDefinition]
    deadline: float | None = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ModelDefinition":
        """
        Build a ModelDefinition instance from a plain dictionary.

        The input dictionary is expected to have the keys:
        - model_id
        - model_name
        - expression
        - variables: list of dicts compatible with VariableDefinition
        - deadline: optional float representing the project deadline
        """
        variables = [
            VariableDefinition(
                name=var_data["name"],
                distribution=var_data["distribution"],
                parameters=var_data["parameters"],
            )
            for var_data in data["variables"]
        ]
        return cls(
            model_id=data["model_id"],
            model_name=data["model_name"],
            expression=data["expression"],
            variables=variables,
            deadline=data.get("deadline"),
        )

    def to_dict(self) -> Dict[str, Any]:
        """
        Serialize this ModelDefinition into a dictionary that can be encoded
        as JSON for transport over RabbitMQ.
        """
        return {
            "model_id": self.model_id,
            "model_name": self.model_name,
            "expression": self.expression,
            "variables": [
                {
                    "name": variable.name,
                    "distribution": variable.distribution,
                    "parameters": variable.parameters,
                }
                for variable in self.variables
            ],
            "deadline": self.deadline,
        }
