import hashlib
import re
from dataclasses import dataclass

UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
ISO_TS_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?\b"
)
HEX_ADDR_RE = re.compile(r"\b0x[0-9a-fA-F]+\b")
IP_ADDR_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
LINE_NUM_RE = re.compile(r"(line\s+)\d+", re.IGNORECASE)
INT_RE = re.compile(r"\b\d+\b")
WHITESPACE_RE = re.compile(r"\s+")

PY_FRAME_RE = re.compile(r'File\s+"([^"]+)",\s+line\s+\d+,\s+in\s+([^\s]+)')


@dataclass(slots=True)
class IncidentSignature:
    fingerprint: str
    error_type: str
    title: str


def is_incident_event(event: dict) -> bool:
    status_code = int(event.get("status_code", 200))
    level = str(event.get("level", "INFO")).upper()
    return (
        status_code >= 500
        or level in {"ERROR", "CRITICAL"}
        or bool(event.get("error_type"))
        or bool(event.get("stack_trace"))
    )


def normalize_text(text: str) -> str:
    cleaned = UUID_RE.sub("<UUID>", text)
    cleaned = ISO_TS_RE.sub("<TIMESTAMP>", cleaned)
    cleaned = HEX_ADDR_RE.sub("<HEX>", cleaned)
    cleaned = IP_ADDR_RE.sub("<IP>", cleaned)
    cleaned = LINE_NUM_RE.sub(r"\1<LINE>", cleaned)
    cleaned = INT_RE.sub("<INT>", cleaned)
    cleaned = WHITESPACE_RE.sub(" ", cleaned).strip()
    return cleaned


def extract_top_frame(stack_trace: str | None) -> str:
    if not stack_trace:
        return ""

    matches = PY_FRAME_RE.findall(stack_trace)
    if matches:
        # Prefer the deepest application frame (skip site-packages / stdlib when possible)
        app_frames = [
            (path, fn)
            for path, fn in matches
            if "site-packages" not in path and "/usr/lib/" not in path
        ]
        file_path, func_name = app_frames[-1] if app_frames else matches[-1]
        short_file = file_path.replace("\\", "/").split("/")[-1]
        return f"{short_file}:{func_name}"

    # Fallback for non-Python stack traces (JS/Java/Go): first meaningful frame line
    lines = [line.strip() for line in stack_trace.splitlines() if line.strip()]
    for line in lines[1:]:
        if line.startswith("at ") or ":" in line:
            return normalize_text(line)[:160]
    return normalize_text(lines[-1])[:160] if lines else ""


def compute_incident_signature(project_id: str, event: dict) -> IncidentSignature:
    status_code = int(event.get("status_code", 500))
    raw_error_type = (event.get("error_type") or "").strip()
    error_type = raw_error_type or (f"HTTP{status_code}Error" if status_code >= 500 else "ApplicationError")

    endpoint = str(event.get("endpoint") or "/").strip()
    normalized_message = normalize_text(str(event.get("message") or ""))
    top_frame = extract_top_frame(event.get("stack_trace"))

    basis = top_frame or normalized_message[:160] or f"status:{status_code}"
    raw_key = f"{project_id}:{error_type}:{endpoint}:{basis}"
    fingerprint = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()

    if normalized_message:
        title = f"{error_type}: {normalized_message}"
    else:
        title = f"{error_type} on {endpoint}"

    return IncidentSignature(
        fingerprint=fingerprint,
        error_type=error_type[:120],
        title=title[:255],
    )