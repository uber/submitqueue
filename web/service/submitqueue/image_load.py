"""Build the reference host image from the Bazel-provided Docker context."""

import subprocess
from pathlib import Path

from python.runfiles import runfiles


def main() -> None:
    directory = runfiles.Create().Rlocation("_main/web/service/submitqueue/image_context")
    if not directory:
        raise RuntimeError("SubmitQueue web image context was not found")
    context = Path(directory).resolve()
    subprocess.run(
        [
            "docker",
            "build",
            "--platform", "linux/amd64",
            "--file", str(context / "web/service/submitqueue/Dockerfile"),
            "--tag", "submitqueue-web-service:latest",
            str(context),
        ],
        check=True,
    )


if __name__ == "__main__":
    main()
