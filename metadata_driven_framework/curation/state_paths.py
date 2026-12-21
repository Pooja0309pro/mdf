from pathlib import PurePosixPath
import re


class AutoLoaderStatePathResolver:
    """Resolve Auto Loader state outside the landing volume.

    For Unity Catalog volume paths, the default state root is a dedicated
    volume: /Volumes/<catalog>/_system/autoloader_state.
    A caller may supply an explicit state_root for environment-specific layouts.
    """

    @staticmethod
    def _safe_name(value):
        return re.sub(r"[^A-Za-z0-9_.-]+", "_", value).strip("_")

    @classmethod
    def default_root(cls, source_path):
        if not source_path:
            raise ValueError("sourcePath is required to derive the state root.")

        parts = PurePosixPath(source_path.rstrip("/")).parts
        # UC volume path: /Volumes/<catalog>/<schema>/<volume>/...
        if len(parts) < 5 or parts[1] != "Volumes":
            raise ValueError(
                "Cannot infer an external state root from this source path. "
                "Pass state_root to IngestionOrchestrator, for example "
                "'/Volumes/<catalog>/_system/autoloader_state'."
            )

        catalog = parts[2]
        return f"/Volumes/{catalog}/_system/autoloader_state"

    @classmethod
    def resolve(cls, source_path, target_table, state_root=None):
        root = (state_root or cls.default_root(source_path)).rstrip("/")
        safe_target = cls._safe_name(target_table)
        if not safe_target:
            raise ValueError("target_table must contain a valid path component.")

        target_root = PurePosixPath(root) / safe_target
        return {
            "schema_location": str(target_root / "schema"),
            "checkpoint_location": str(target_root / "checkpoint"),
        }
