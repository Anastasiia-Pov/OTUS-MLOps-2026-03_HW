"""Validate the model before starting Java or building a deployable image."""

import argparse
from pathlib import Path

from serving.model_bundle import resolve_model


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_dir", nargs="?", default=str(Path(__file__).parent / "model"))
    args = parser.parse_args(argv)
    try:
        _artifact, model_format, metadata = resolve_model(args.model_dir)
        model_name = metadata["model_name"]
        model_version = metadata["model_version"]
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"Invalid model: {error}\n")
    print(f"Validated {model_name} version {model_version} ({model_format})")


if __name__ == "__main__":
    main()
