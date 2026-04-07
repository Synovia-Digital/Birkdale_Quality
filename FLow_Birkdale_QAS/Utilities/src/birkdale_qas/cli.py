from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config_loader import load_config
from .logging_utils import setup_logging
from .pipeline import Pipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="Birkdale packing list QAS scaffold runner")
    parser.add_argument("--config", required=True, help="Path to birkdale_qas_config.json")
    args = parser.parse_args()

    config = load_config(args.config)
    log_dir = Path(config["paths"]["output_root"]) / config["paths"]["queue_names"]["logs"]
    log_path = log_dir / config["logging"].get("file_name", "birkdale_qas.log")
    setup_logging(log_path, config["logging"].get("level", "INFO"))

    result = Pipeline(config).run()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
