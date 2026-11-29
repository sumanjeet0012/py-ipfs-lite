import json
import os
import tempfile
from contextlib import suppress
from pathlib import Path

from libp2p.bitswap.cid import parse_cid

from py_ipfs_lite.exceptions import PinError, PinNotFoundError


class PinStore:
    def __init__(self, path: str | None = None) -> None:
        self.path = path
        self._pins: dict[str, str] = {}  # cid_str -> "direct" | "recursive"
        self._load()

    def _load(self) -> None:
        if not self.path:
            return
        pin_file = Path(self.path)
        try:
            with pin_file.open(encoding="utf-8") as f:
                raw_pins = json.load(f)["pins"]
            if not isinstance(raw_pins, dict):
                raise ValueError("Expected a mapping of CIDs to pin types")
            for cid, pin_type in raw_pins.items():
                if isinstance(pin_type, bool):
                    pin_type = "recursive" if pin_type else "direct"
                if pin_type not in ("direct", "recursive"):
                    raise ValueError(f"Invalid pin type for {cid}")
                self._pins[cid] = pin_type
        except FileNotFoundError:
            return
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise PinError(f"Failed to load pins from {pin_file}: {exc}") from exc

    def _save(self, pins: dict[str, str]) -> None:
        if not self.path:
            return

        pin_file = Path(self.path)
        tmp_file = None
        try:
            pin_file.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=pin_file.parent,
                prefix=f".{pin_file.name}.",
                delete=False,
            ) as f:
                tmp_file = Path(f.name)
                json.dump({"pins": pins}, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_file, pin_file)
        except OSError as exc:
            raise PinError(f"Failed to save pins to {pin_file}: {exc}") from exc
        finally:
            if tmp_file is not None:
                with suppress(OSError):
                    tmp_file.unlink(missing_ok=True)

    def add_pin(self, cid_str: str, pin_type: str = "recursive") -> None:
        if not isinstance(cid_str, str):
            raise TypeError(f"cid_str must be a string, got {type(cid_str).__name__}")

        parse_cid(cid_str)

        if pin_type not in ("direct", "recursive"):
            raise ValueError(f"Invalid pin type: {pin_type}")

        if cid_str in self._pins:
            existing = self._pins[cid_str]
            if existing == pin_type:
                return
            if existing == "recursive" and pin_type == "direct":
                raise PinError(f"'{cid_str}' already pinned recursively")

        pins = self._pins.copy() if self.path else self._pins
        pins[cid_str] = pin_type
        self._save(pins)
        self._pins = pins

    def remove_pin(self, cid_str: str) -> None:
        if not isinstance(cid_str, str):
            raise TypeError(f"cid_str must be a string, got {type(cid_str).__name__}")

        if cid_str not in self._pins:
            raise PinNotFoundError(f"not pinned or pinned indirectly: {cid_str}")
        pins = self._pins.copy() if self.path else self._pins
        del pins[cid_str]
        self._save(pins)
        self._pins = pins

    def is_pinned(self, cid_str: str) -> bool:
        if not isinstance(cid_str, str):
            raise TypeError(f"cid_str must be a string, got {type(cid_str).__name__}")
        return cid_str in self._pins

    def get_pin_type(self, cid_str: str) -> str | None:
        if not isinstance(cid_str, str):
            raise TypeError(f"cid_str must be a string, got {type(cid_str).__name__}")
        return self._pins.get(cid_str)

    def get_pins(self, type_filter: str = "all") -> dict[str, str]:
        if type_filter == "all":
            return self._pins.copy()
        if type_filter in ("direct", "recursive"):
            return {k: v for k, v in self._pins.items() if v == type_filter}
        return {}
