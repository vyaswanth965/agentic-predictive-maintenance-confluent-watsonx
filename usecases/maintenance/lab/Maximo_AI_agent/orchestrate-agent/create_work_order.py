"""Create work orders in IBM Maximo."""

import base64
import json
import requests
import logging
import time

from ibm_watsonx_orchestrate.agent_builder.tools import tool, ToolPermission

logger = logging.getLogger(__name__)


@tool(
    name="create_maximo_workorder_v1",
    description="Create a Maximo Work Order. Returns work order number and details.",
    permission=ToolPermission.ADMIN,
)
def create_maximo_workorder(
    description: str,
    assetnum: str = "PLANT1",
    siteid: str = "BEDFORD",
    location: str = ""
) -> dict:
    """
    Creates a Maximo work order and returns WONUM + SITEID.

    Args:
      description: Work order description (short summary)
      assetnum: Asset number (default: PLANT1)
      siteid: Maximo site (default: BEDFORD)
      location: Location code (optional)
    """

    # ======================================================
    # HARDCODED CREDENTIALS
    # ======================================================
    mas_host = "https://YOUR_MAXIMO_HOST"
    api_key = "YOUR_MAXIMO_API_KEY"

    create_url = (
        f"{mas_host.rstrip('/')}/maximo/api/os/mxapiwo"
        f"?lean=1&oslc.select=wonum,siteid"
    )

    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "apikey": api_key
    }

    # ======================================================
    # PAYLOAD - Create without longdescription first
    # ======================================================
    payload = {
        "description": description,
        "assetnum": assetnum,
        "siteid": siteid
    }
    
    # Add location if provided
    if location:
        payload["location"] = location

    logger.info(
        "Creating Maximo work order (siteid=%s, assetnum=%s, location=%s)",
        siteid, assetnum, location or "None"
    )

    # ======================================================
    # 1) CREATE WORK ORDER
    # ======================================================
    resp = requests.post(
        create_url,
        headers=headers,
        json=payload,
        timeout=30
    )
    resp.raise_for_status()

    # ======================================================
    # 2) EXTRACT WONUM FROM RESPONSE
    # ======================================================
    wonum = None
    wo_href = resp.headers.get("Location")
    
    # Try response body first
    try:
        if resp.text and resp.headers.get("Content-Type", "").startswith("application/json"):
            body = resp.json()
            wonum = body.get("wonum")
            if not siteid:
                siteid = body.get("siteid", "BEDFORD")
            logger.info(f"Got wonum from response body: {wonum}")
    except Exception as e:
        logger.warning(f"Could not parse response body: {e}")
    
    # If no wonum, decode from Location header
    if not wonum and wo_href:
        try:
            # Location format: .../mxapiwo/_QkVERk9SRC8xMjEx
            encoded_part = wo_href.split("/")[-1]
            if encoded_part.startswith("_"):
                encoded_part = encoded_part[1:]
            decoded = base64.b64decode(encoded_part).decode('utf-8')
            # Format: SITEID/WONUM
            if "/" in decoded:
                parts = decoded.split("/")
                siteid = parts[0]
                wonum = parts[1]
                logger.info(f"Decoded from Location: {siteid}/{wonum}")
        except Exception as e:
            logger.warning(f"Could not decode Location: {e}")

    # ======================================================
    # 4) PREPARE RESULT
    # ======================================================
    if not wonum:
        raise RuntimeError("Work order created but WONUM could not be resolved")

    result = {
        "ok": True,
        "wonum": wonum,
        "siteid": siteid,
        "assetnum": assetnum,
        "description": description,
        "href": wo_href
    }
    
    # Add location to result if it was provided
    if location:
        result["location"] = location

    # ======================================================
    # 3) RETURN RESULT
    # ======================================================
    return result


# Made with Bob