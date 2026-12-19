import os
import secrets
from pathlib import Path

path = Path(".env.minio")
if not path.exists():
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
        f.write(f"MINIO_ROOT_USER={secrets.token_hex(8)}\n")
        f.write(f"MINIO_ROOT_PASSWORD={secrets.token_hex(24)}\n")
