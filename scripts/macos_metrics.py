"""Host metadata available to local macOS diagnostics."""
import subprocess


def cpu_model() -> str | None:
    try:
        value = subprocess.check_output(
            ["/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string"], text=True, timeout=5
        )
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None
    return value.strip() or None
