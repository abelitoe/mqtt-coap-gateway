"""Pembuat payload acak. Memakai packet generator scapy bila tersedia
(sesuai ketentuan tugas); jika tidak, jatuh ke `secrets`."""
import base64
import secrets


def make_base_payload(size):
    """Return (teks_payload_dasar, nama_generator), panjang minimal `size` karakter."""
    need = max(size, 64)
    raw_len = need * 3 // 4 + 4
    generator = "secrets"
    raw = b""
    try:
        from scapy.volatile import RandString  # type: ignore
        r = RandString(raw_len)._fix()
        raw = r if isinstance(r, (bytes, bytearray)) else str(r).encode("latin-1", "ignore")
        if len(raw) >= raw_len:
            generator = "scapy"
        else:
            raw = b""
    except Exception:
        raw = b""
    if not raw:
        raw = secrets.token_bytes(raw_len)
    return base64.b64encode(raw).decode("ascii")[:need], generator
