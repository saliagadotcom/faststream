from dataclasses import dataclass


@dataclass
class Settings:
    endpoint_url: str = "http://localhost:4566"
    region_name: str = "us-east-1"
