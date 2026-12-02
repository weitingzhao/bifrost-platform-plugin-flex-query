from __future__ import annotations

from fastapi import APIRouter

from bifrost_flex_query.api.deps import get_write_token

router = APIRouter()


@router.get("/health")
def health() -> dict[str, object]:
    # write_auth says whether write routes check a token ("armed") or let any
    # caller through ("open", no FLEX_QUERY_WRITE_TOKEN). Never the token.
    return {
        "ok": True,
        "service": "flex-query",
        "write_auth": "armed" if get_write_token() else "open",
    }
